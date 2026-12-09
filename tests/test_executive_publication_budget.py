"""Bounded bulk publication: real derived pages, rotation, clocks and rollback."""
import json
import time

import pytest
from sqlalchemy import event,func,select,text,update

from app import main,console_read_models as rm,console_executive_readiness as ready
from app import console_inventory_generations as inv,console_executive_publication as bulk
from app import console_read_scope as scope,executive_summary_automation as automation
from test_executive_round_robin import rotation_db,seed
from test_cost_pricing_reads_postgres import pricing_postgres
from test_executive_preparation_quantum import quantum_db
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime


@pytest.fixture
def model(rotation_db,monkeypatch):
    db,current=rotation_db
    with db.begin() as c:
        rm.control.create(c)
        c.execute(rm.control.insert().values(id=1,updated_at=rm.now(),**current))
        for source in (1,2):
            seed(c,current,source,count=100,done=True)
            c.execute(inv.live.insert(),[dict(tenant_id=current['tenant_id'],source_id=source,object_id=source*1000+i,
                payload_json=rm.dumps(dict(s=source,b=10,k='STANDARD',t='TRANSFERRED',i=str(i)))) for i in range(100)])
    monkeypatch.setattr(rm,'_publish',lambda *_a,**_k:None)
    monkeypatch.setattr(rm,'_publish_projects',lambda *_a,**_k:None)
    monkeypatch.setattr(rm.panels,'publish',lambda *_a,**_k:None)
    return db,current


def unit(model,*,size=4,seconds=10,clock=None):
    db,current=model
    with rm.projection_transaction(db) as c:
        assert rm._lock(c)
        c.info['console_projection_budget']=(c.get_transaction(),(time.monotonic() if clock is None else clock)+seconds)
        return bulk.advance(c,rm.state(c),size)


def state(db):
    with db.connect() as c:
        return [list(c.execute(select(t).order_by(*t.primary_key.columns))) for t in
            (rm.control,scope.cursors,inv.heads,inv.generations,inv.members)]


def test_multiple_real_pages_rotate_sources_with_bounded_physical_work(model,monkeypatch):
    now=time.monotonic();monkeypatch.setattr(bulk,'_clock',lambda:now)
    called=[];original=ready.advance_inventory
    def tracked(c,s,limit):
        result=original(c,s,limit);called.append((limit,result['touched']));return result
    monkeypatch.setattr(ready,'advance_inventory',tracked)
    result=unit(model,clock=now)
    assert result['preparation_lane']=='PUBLICATION' and result['pending_checks_deferred']
    assert result['processed']==0 and result['publication_pages']==16
    assert result['publication_copied_objects']==result['inventory_processed']==64
    assert result['publication_row_limit']==64
    assert [ids for _,ids in called]==[{1},{2}]*8 and all(limit==4 for limit,_ in called)
    with model[0].connect() as c:
        current=rm.state(c)
        assert current['version']==2 and not current['baseline_complete'] and current['state']=='BUILDING'
        summaries=[json.loads(raw) for raw in c.scalars(select(inv.generations.c.summary_json))]
        assert all(s['totals']['objects']==32 and s['totals']['confirmed_bytes']==320 for s in summaries)


def test_soft_time_slice_stops_starting_pages_without_discarding_committed_work(model,monkeypatch):
    clock=[time.monotonic()];original=ready.advance_inventory
    monkeypatch.setattr(bulk,'_clock',lambda:clock[0])
    def slower(*a):
        value=original(*a);clock[0]+=.3;return value
    monkeypatch.setattr(ready,'advance_inventory',slower)
    result=unit(model,clock=clock[0])
    assert result['publication_pages']==3 and result['publication_copied_objects']==12
    assert result['publication_seconds']==pytest.approx(.9)


def test_hard_deadline_after_actual_copy_rolls_back_the_entire_unit(model,monkeypatch):
    before=state(model[0]);clock=[time.monotonic()];original=ready.advance_inventory
    monkeypatch.setattr(bulk,'_clock',lambda:clock[0])
    def late(*a):
        value=original(*a);clock[0]+=3.;return value
    monkeypatch.setattr(ready,'advance_inventory',late)
    with pytest.raises(rm.ProjectionUnavailable):unit(model,seconds=2,clock=clock[0])
    assert state(model[0])==before


def test_failure_after_project_snapshot_publication_rolls_back_all_pages(model,monkeypatch):
    before=state(model[0])
    def fail(*a,**k):raise RuntimeError('project snapshot failed')
    monkeypatch.setattr(rm,'_publish_projects',fail)
    with pytest.raises(RuntimeError):unit(model)
    assert state(model[0])==before


def test_control_acknowledgement_cannot_commit_after_the_root_deadline(model,monkeypatch):
    before=state(model[0]);clock=[time.monotonic()]
    monkeypatch.setattr(bulk,'_clock',lambda:clock[0])
    def late(*_a,**_k):clock[0]+=3.
    monkeypatch.setattr(rm.panels,'publish',late)
    with pytest.raises(rm.ProjectionUnavailable):unit(model,seconds=2,clock=clock[0])
    assert state(model[0])==before


def test_empty_opportunity_donates_without_claiming_a_complete_baseline(model):
    db,_=model
    with db.begin() as c:c.execute(update(inv.heads).values(paused=True))
    assert unit(model) is None
    with db.connect() as c:assert rm.state(c)['version']==1 and not rm.state(c)['baseline_complete']


def test_row_and_source_caps_are_independent_of_domain_packet_count(model,monkeypatch):
    now=time.monotonic();monkeypatch.setattr(bulk,'_clock',lambda:now)
    monkeypatch.setattr(bulk,'MAX_ROWS',11)
    result=unit(model,size=4,clock=now)
    assert result['inventory_processed']==11 and result['publication_copied_objects']==11
    assert result['publication_pages']==3 and result['publication_row_limit']==11


def test_eight_source_limit_preserves_the_persistent_rotation_for_next_turn(model,monkeypatch):
    db,current=model;now=time.monotonic();monkeypatch.setattr(bulk,'_clock',lambda:now)
    with db.begin() as c:
        for source in range(3,11):
            seed(c,current,source,count=100,done=True)
            c.execute(inv.live.insert(),[dict(tenant_id=current['tenant_id'],source_id=source,object_id=source*1000+i,
                payload_json=rm.dumps(dict(s=source,b=10,k='STANDARD',t='TRANSFERRED',i=str(i)))) for i in range(100)])
    result=unit(model,clock=now)
    assert result['publication_pages']==result['published']==8
    seen=[];original=ready.advance_inventory
    def tracked(*a):
        value=original(*a);seen.extend(sorted(value['touched']));return value
    monkeypatch.setattr(ready,'advance_inventory',tracked)
    assert unit(model,clock=now)['published']==8
    assert seen[:2]==[9,10]


@pytest.mark.parametrize('rotation_db',['postgresql'],indirect=True)
def test_locked_source_is_preserved_while_other_source_publishes(model,rotation_db):
    db,current=model
    with db.connect() as writer:
        tx=writer.begin();writer.execute(text('SELECT id FROM sources WHERE id=1 FOR UPDATE'))
        try:
            with db.connect() as c:
                before=dict(c.execute(select(inv.heads).where(inv.heads.c.source_id==1)).mappings().one())
            result=unit(model)
            assert result['publication_copied_objects']>0 and result['published']==1
            with db.connect() as c:
                after=dict(c.execute(select(inv.heads).where(inv.heads.c.source_id==1)).mappings().one())
                # checked_at is scheduling metadata, not a reset/rebuild.
                assert {k:v for k,v in before.items() if k!='checked_at'}=={k:v for k,v in after.items() if k!='checked_at'}
                assert not c.execute(select(inv.generations).where(inv.generations.c.source_id==1)).first()
                assert c.scalar(select(inv.heads.c.building_generation).where(inv.heads.c.source_id==2)) is not None
        finally:tx.rollback()


def test_foreign_or_unpaid_or_already_complete_root_cannot_publish(model):
    db,current=model
    with db.begin() as c:
        with pytest.raises(RuntimeError):bulk.advance(c,current,4)
    with db.begin() as c:c.execute(update(rm.control).values(baseline_complete=True))
    with pytest.raises(rm.ProjectionUnavailable):unit(model)
    with db.begin() as c:
        c.execute(update(rm.control).values(baseline_complete=False,capture_enabled=False))
    with pytest.raises(rm.ProjectionUnavailable):unit(model)


@pytest.mark.parametrize('field,value',[('generation','b'*32),('tenant_id','other'),('version',0)])
def test_other_namespace_or_old_root_version_never_relabels_a_publication(model,field,value):
    db,current=model;before=state(db)
    with rm.projection_transaction(db) as c:
        assert rm._lock(c)
        c.info['console_projection_budget']=(c.get_transaction(),time.monotonic()+2)
        with pytest.raises(rm.ProjectionUnavailable):bulk.advance(c,dict(current,**{field:value}),4)
    assert state(db)==before


def test_bulk_copy_reads_no_original_objects_or_queue(model,monkeypatch):
    now=time.monotonic();monkeypatch.setattr(bulk,'_clock',lambda:now);sql=[]
    def record(_c,_cursor,statement,parameters,*_a):
        sql.append(statement.lower())
        if 'offset ' in statement.lower():assert parameters[-1]==0  # SQLite renders OFFSET0 for LIMIT.
    event.listen(model[0],'before_cursor_execute',record)
    try:result=unit(model,clock=now)
    finally:event.remove(model[0],'before_cursor_execute',record)
    assert result['publication_copied_objects']==64
    assert all(' from objects' not in q and ' join objects' not in q and 'from transfer_queue_items' not in q for q in sql)


def test_delivery_delta_keeps_the_existing_generation_without_recopying(model):
    db,current=model
    first=unit(model,size=100)
    assert first['publication_copied_objects']==200
    with db.begin() as c:
        before=dict(c.execute(select(inv.heads.c.source_id,inv.heads.c.active_generation)).all())
        assert all(before.values())
        inv.sync_objects(c,current['tenant_id'],{1000:dict(s=1,b=10,k='STANDARD',t='READY',c=True,i='0')})
        gen=c.execute(select(inv.generations).where(inv.generations.c.generation==before[1])).mappings().one()
        assert json.loads(gen['summary_json'])['totals']['confirmed_objects']==99
    assert unit(model,size=100) is None
    with db.connect() as c:
        assert dict(c.execute(select(inv.heads.c.source_id,inv.heads.c.active_generation)).all())==before
        assert len(list(c.execute(select(inv.generations.c.generation))))==2


def prepare_full(db,monkeypatch):
    automation.prepare(db)
    original=ready.advance_inventory
    original_copy=inv.advance
    monkeypatch.setattr(ready,'advance_inventory',lambda *_a,**_k:dict(processed=0,touched=set()))
    monkeypatch.setattr(inv,'advance',lambda *_a,**_k:dict(processed=0,touched=set()))
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:1)
    for _ in range(30):
        rm.consume(db,batch_size=200)
        with db.connect() as c:
            current=rm.state(c)
            if all(ready.covered(c,current,ready._source(c,i)) for i in (1,17)):break
    else:pytest.fail('Source input setup did not reach its publication boundary')
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:2)
    for _ in range(20):
        with db.connect() as c:
            current=rm.state(c)
            pending=[i for i in (1,17) if ready.pending(c,current,i)]
        if not pending:break
        rm.consume(db,batch_size=200)
    else:pytest.fail('Setup still has real source outbox changes')
    # Source-only setup intentionally deferred shared catalog import. Complete
    # the REAL retained-transfer timestamp dependency, without bypassing it.
    with rm.projection_transaction(db) as c:
        assert rm._lock(c)
        current=rm.state(c)
        for _ in range(8):
            rm.transfer_evidence.advance(c,current,100)
            if rm.transfer_evidence.ready(c,current):break
        assert rm.transfer_evidence.ready(c,current)
        assert not current['baseline_complete']
        assert ready.enabled(c,current)
        assert all(ready.covered(c,current,ready._source(c,i)) for i in (1,17))
        assert all(value is None for value in c.scalars(select(inv.heads.c.active_generation)))
    monkeypatch.setattr(ready,'advance_inventory',original)
    monkeypatch.setattr(inv,'advance',original_copy)
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:0)


def test_actual_root_publishes_multiple_pages_without_shared_catalogs_or_false_eof(quantum_db,monkeypatch):
    db,_client=quantum_db;prepare_full(db,monkeypatch)
    def forbidden(*_a,**_k):pytest.fail('Shared catalog visited during reserved publication')
    monkeypatch.setattr(rm,'_enumerate',forbidden)
    monkeypatch.setattr(rm.batch_driver,'work_pending',forbidden)
    monkeypatch.setattr(rm.source_series_driver,'work_pending',forbidden)
    monkeypatch.setattr(rm.cost_units,'pending',forbidden)
    result=rm.consume(db,batch_size=100,budget_seconds=10)
    assert result['preparation_lane']=='PUBLICATION' and result['publication_pages']>1
    assert result['processed']==0 and result['pending_checks_deferred']
    assert result['inventory_processed']<=1600 and result['publication_copied_objects']<=1600
    assert 'inventory_pending' not in result
    with db.connect() as c:
        current=rm.state(c)
        assert c.scalar(select(rm.snapshots.c.version).where(rm.snapshots.c.scope_type=='executive',
            rm.snapshots.c.scope_id==1,rm.snapshots.c.tenant_id==current['tenant_id']))<=result['version']
        assert not current['baseline_complete']
        source=rm.read_snapshot(c,'source',1,allow_building=True)['payload']
        assert source is not None
        active=c.scalar(select(inv.heads.c.active_generation).where(inv.heads.c.source_id==1))
        assert source['managerial']['inventory_generation']==active
        if active:
            assert source['managerial']['totals']['objects']==1000
        else:
            assert source['managerial']['inventory_observed'] is False


def test_default_two_second_root_budget_resumes_publication_without_restart(quantum_db,monkeypatch):
    db,_client=quantum_db;prepare_full(db,monkeypatch)
    with rm.projection_transaction(db) as c:
        assert rm._lock(c)
        first=inv.advance(c,rm.state(c)['tenant_id'],25,source_id=1,covered_bootstrap=True)
        assert first['copied_objects']==25
        generation=c.scalar(select(inv.heads.c.building_generation).where(inv.heads.c.source_id==1))
        assert generation
    copied=0
    for _ in range(12):
        result=rm.consume(db,batch_size=100)  # Production's default two-second budget.
        assert result['preparation_lane']=='PUBLICATION'
        copied+=result['publication_copied_objects']
        with db.connect() as c:
            head=c.execute(select(inv.heads).where(inv.heads.c.source_id==1)).mappings().one()
            assert (head['active_generation'] or head['building_generation'])==generation
            if head['active_generation']:
                assert inv.published(c,rm.state(c)['tenant_id'],1)['totals']['objects']==1000
                break
    else:pytest.fail('Default-budget publication did not complete its existing checkpoint')
    assert 975<=copied<=977  # Source one remainder plus the other two members.


def test_actual_root_publication_snapshot_failure_preserves_last_generation(quantum_db,monkeypatch):
    db,_client=quantum_db;prepare_full(db,monkeypatch)
    with db.connect() as c:
        before=[list(c.execute(select(t))) for t in (inv.heads,inv.generations,inv.members,rm.snapshots,scope.cursors)]
    original=rm._publish_projects
    def fail(*a,**k):
        original(*a,**k);raise RuntimeError('failure after real executive snapshot')
    monkeypatch.setattr(rm,'_publish_projects',fail)
    with pytest.raises(RuntimeError):rm.consume(db,batch_size=100,budget_seconds=10)
    with db.connect() as c:
        after=[list(c.execute(select(t))) for t in (inv.heads,inv.generations,inv.members,rm.snapshots,scope.cursors)]
    assert before==after


def test_rebuild_reserved_unit_does_not_take_the_bulk_copy_budget(quantum_db,monkeypatch):
    db,_client=quantum_db;prepare_full(db,monkeypatch)
    def forbidden(*_a,**_k):pytest.fail('Bulk row allowance leaked into a rebuild allocation')
    monkeypatch.setattr(bulk,'advance',forbidden)
    result=rm._consume(db,batch_size=100,budget_seconds=10,_scheduled=True)
    assert result['preparation_lane']!='PUBLICATION' and 'publication_copied_objects' not in result


def test_real_root_amortizes_sql_per_copied_member_against_previous_shared_turn(quantum_db,monkeypatch,record_testsuite_property):
    db,_client=quantum_db;prepare_full(db,monkeypatch);original=bulk.advance;evidence={}
    with rm.projection_transaction(db) as c:
        assert rm._lock(c)
        for label,advance in (('previous',lambda *_a,**_k:None),('publication',original)):
            savepoint=c.begin_nested();sql=[]
            before=c.scalar(select(func.count()).select_from(inv.members))
            def track(_c,_cursor,statement,*_a):sql.append(statement)
            monkeypatch.setattr(bulk,'advance',advance)
            event.listen(c,'before_cursor_execute',track)
            try:
                started=time.perf_counter()
                result=rm._consume(db,batch_size=100,budget_seconds=10,_connection=c)
                seconds=time.perf_counter()-started
            finally:event.remove(c,'before_cursor_execute',track)
            copied=c.scalar(select(func.count()).select_from(inv.members))-before
            evidence[label]=dict(copied=copied,seconds=seconds,statements=len(sql),lane=result['preparation_lane'])
            savepoint.rollback()
    record_testsuite_property('publication_amortization_'+db.dialect.name,rm.dumps(evidence))
    assert evidence['publication']['lane']=='PUBLICATION'
    assert evidence['previous']['copied']>0
    assert evidence['publication']['copied']>evidence['previous']['copied']
    assert evidence['publication']['statements']/evidence['publication']['copied'] < evidence['previous']['statements']/evidence['previous']['copied']
