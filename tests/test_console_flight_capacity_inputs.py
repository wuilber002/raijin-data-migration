"""Sparse capacity inputs: positive seeks, current ownership, independent replay."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import create_engine,delete,event,select,text,update

from app import main,console_read_models as rm,console_flight_capacity_inputs as inputs
from test_console_flight_lane_inputs import AT
from test_console_flight_lane_builds import unit
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from test_console_flight_capacity_inputs_migration import remove_runtime_capture


def sample(identity,rate,source=None,at=0,kind=None):
    kind=kind or (inputs.RUNTIME if source is None else inputs.SOURCE)
    raw=dict(id=identity,source_id=source,observed_at=AT+timedelta(seconds=at),aggregate_mbps=rate,
        token='private-do-not-copy',sample_progress_json='private-do-not-copy')
    return dict(s=source,**inputs.encode(kind,raw))


def owner(identity,project):
    return dict(p=project,**inputs.encode('sources',dict(id=identity,migration_project_id=project)))


@pytest.fixture(params=['sqlite','postgres'])
def model(request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    with engine.begin() as c:
        for table in (rm.control,rm.ledger,rm.changes,rm.bootstrap,rm.facts.panel_jobs):table.create(c)
        rm.scopes.metadata.create_all(c);inputs.install(c)
        c.execute(rm.control.insert().values(id=1,tenant_id='capacity',generation='a'*32,capture_enabled=True,
            baseline_complete=True,state='SHADOW',version=9,updated_at=AT))
        c.execute(rm.bootstrap.insert().values(tenant_id='capacity',entity_type=inputs.RUNTIME,cursor_id=0,enumerated=True))
        inputs.prepare(c,rm.state(c),fresh=True)
    yield engine
    if request.param=='sqlite':engine.dispose()


def replace(engine,changes):
    return unit(engine,lambda c,s:inputs.sync(c,s,changes))


def page(engine,kind,**params):
    return unit(engine,lambda c,s:inputs.page(c,s,kind,**params))


def test_sparse_pages_ignore_zeros_keep_tied_order_and_never_copy_private_fields(model):
    changes={(inputs.RUNTIME,i):sample(i,rate,at=i//2) for i,rate in enumerate((0,1,-2,3,4,0,6,7,8,9),1)}
    changes.update({(inputs.SOURCE,21):sample(21,99,1), (inputs.SOURCE,22):sample(22,100,2)})
    replace(model,changes)
    ids=[];after=None
    for _ in range(10):
        result=page(model,inputs.RUNTIME,after=after,limit=2)
        ids.extend(x['id'] for x in result['items']);after=result['next']
        if after is None:break
    assert ids==[10,9,8,7,5,4,2]
    assert [p['id'] for p in page(model,inputs.SOURCE,source_id=1)['items']]==[21]
    with model.connect() as c:
        rows=list(c.execute(select(inputs.observations)).mappings())
        assert len(rows)==9 and all(r['mbps']>0 for r in rows)
        assert 'private-do-not-copy' not in repr(rows)
    replace(model,{(inputs.RUNTIME,10):sample(10,0),(inputs.RUNTIME,9):None,(inputs.SOURCE,21):sample(21,7,2)})
    assert [p['id'] for p in page(model,inputs.RUNTIME)['items']]==[8,7,5,4,2]
    assert page(model,inputs.SOURCE,source_id=1)['items']==[]


def test_project_moves_replace_one_owner_without_rewriting_old_measurements(model):
    replace(model,{('sources',1):owner(1,7),('sources',2):owner(2,7),
        (inputs.SOURCE,20):sample(20,100,1),(inputs.SOURCE,21):sample(21,200,2)})
    before=unit(model,lambda c,s:list(c.execute(select(inputs.observations))))
    replace(model,{('sources',1):owner(1,8)})
    assert unit(model,lambda c,s:inputs.project_sources(c,s,7))==dict(items=[2],next=None)
    assert unit(model,lambda c,s:inputs.project_sources(c,s,8,limit=1))==dict(items=[1],next=1)
    assert unit(model,lambda c,s:list(c.execute(select(inputs.observations))))==before
    replace(model,{('sources',2):None})
    assert unit(model,lambda c,s:inputs.project_sources(c,s,7))['items']==[]


@pytest.mark.parametrize('damage',['missing','future','nan','foreign'])
def test_unknown_measurements_are_quarantined_not_invented_as_zero(model,damage):
    value=sample(1,100)
    if damage=='missing':value.pop('capacity_input_version')
    elif damage=='future':value['capacity_input_version']=99
    elif damage=='nan':value['capacity_input']['mbps']=float('nan')
    else:value['capacity_input']['id']=2
    replace(model,{(inputs.RUNTIME,1):value})
    with pytest.raises(rm.ProjectionUnavailable):page(model,inputs.RUNTIME)
    replace(model,{(inputs.RUNTIME,1):sample(1,0)})
    assert page(model,inputs.RUNTIME)['items']==[]


def test_unknown_owner_and_partial_project_cohort_cannot_certify_project_membership(model):
    replace(model,{('sources',1):dict(p=7)})
    with pytest.raises(rm.ProjectionUnavailable):unit(model,lambda c,s:inputs.project_sources(c,s,7))
    replace(model,{('sources',1):owner(1,7)})
    with model.begin() as c:c.execute(rm.scopes.activation.insert().values(tenant_id='capacity',kind='SOURCE',identity=1))
    with pytest.raises(rm.ProjectionUnavailable):unit(model,lambda c,s:inputs.project_sources(c,s,7))


def test_replay_only_queues_metadata_ids_waits_for_ack_and_resumes_without_original_reads(model):
    with model.begin() as c:
        c.execute(update(inputs.replays).values(done=False,eof=False))
        for kind,identities in (('sources',[1,8]),(inputs.SOURCE,[2,9]),(inputs.RUNTIME,[3,10])):
            c.execute(rm.ledger.insert(),[dict(tenant_id='capacity',entity_type=kind,entity_id=i,payload_json='not fetched') for i in identities])
    def advance(c,s):
        def guard(_c,_cursor,sql,*_args):
            sql=' '.join(sql.lower().split())
            assert 'payload_json' not in sql
            assert not any('from '+t+' ' in sql or 'join '+t+' ' in sql for t in ('objects','sources',inputs.RUNTIME,inputs.SOURCE))
        event.listen(c,'before_cursor_execute',guard)
        try:return inputs.advance(c,s,1)
        finally:event.remove(c,'before_cursor_execute',guard)
    assert unit(model,advance)==(1,False)
    before=unit(model,lambda c,s:list(c.execute(select(inputs.replays))))
    assert unit(model,advance)==(1,False)
    assert unit(model,lambda c,s:list(c.execute(select(inputs.replays))))==before
    requested=[]
    for _ in range(30):
        with model.begin() as c:
            requested.extend(c.execute(select(rm.changes.c.entity_type,rm.changes.c.entity_id)).all())
            c.execute(delete(rm.changes))
        used,done=unit(model,advance)
        assert used==1
        if done:break
    else:raise AssertionError('Capacity replay did not reach EOF')
    assert set(requested)=={(kind,i) for kind,ids in (('sources',[1,8]),(inputs.SOURCE,[2,9]),(inputs.RUNTIME,[3,10])) for i in ids}
    assert len(requested)==6


def test_runtime_own_capture_gate_and_readonly_index_pages_never_read_legacy_history(model):
    replace(model,{(inputs.RUNTIME,1):sample(1,100)})
    with model.begin() as c:c.execute(update(rm.bootstrap).values(enumerated=False))
    with pytest.raises(rm.ProjectionUnavailable):page(model,inputs.RUNTIME)
    with model.begin() as c:
        c.execute(update(rm.bootstrap).values(enumerated=True))
        c.execute(rm.changes.insert().values(tenant_id='capacity',entity_type=inputs.RUNTIME,entity_id=2,bootstrap=True,queued_at=AT,changed_at=AT))
    with pytest.raises(rm.ProjectionUnavailable):page(model,inputs.RUNTIME)
    with model.begin() as c:c.execute(delete(rm.changes))
    def read(c,s):
        if c.dialect.name=='postgresql':c.exec_driver_sql('SET TRANSACTION READ ONLY')
        def guard(_c,_cursor,sql,*_args):
            sql=' '.join(sql.lower().split())
            assert sql.startswith('select ') and not any(t in sql for t in ('count(', 'sum(', 'group by'))
            assert not any('from '+t+' ' in sql or 'join '+t+' ' in sql for t in ('objects',inputs.RUNTIME,inputs.SOURCE,'sources','console_read_contributions'))
        event.listen(c,'before_cursor_execute',guard)
        try:return inputs.page(c,s,inputs.RUNTIME)
        finally:event.remove(c,'before_cursor_execute',guard)
    assert unit(model,read)['items'][0]['mbps']==100


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_real_root_captures_runtime_corrections_and_source_project_moves(request,backend):
    engine,factory,project,source=request.getfixturevalue(backend)
    with factory() as session:
        other=main.MigrationProject(name='capacity-other');session.add(other);session.flush();other_id=other.id
        sample_row=main.RuntimeLaneMeasurement(observed_at=AT,aggregate_mbps=8000,active_workers=0)
        session.add(sample_row);session.commit();identity=sample_row.id
    settle(engine)
    assert page(engine,inputs.RUNTIME)['items'][0]['mbps']==8000
    assert unit(engine,lambda c,s:inputs.project_sources(c,s,project))['items']==[source]
    with factory() as session:
        session.get(main.Source,source).migration_project_id=other_id
        session.get(main.RuntimeLaneMeasurement,identity).aggregate_mbps=0;session.commit()
    settle(engine)
    assert page(engine,inputs.RUNTIME)['items']==[]
    assert unit(engine,lambda c,s:inputs.project_sources(c,s,project))['items']==[]
    assert unit(engine,lambda c,s:inputs.project_sources(c,s,other_id))['items']==[source]


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_runtime_upgrade_stays_shadow_and_preserves_panel_progress_during_bounded_capture(request,backend):
    engine,factory,project,source=request.getfixturevalue(backend)
    with engine.begin() as c:
        remove_runtime_capture(c)
        c.execute(delete(rm.bootstrap).where(rm.bootstrap.c.entity_type==inputs.RUNTIME))
        c.execute(delete(rm.facts.checkpoint).where(rm.facts.checkpoint.c.entity_type==inputs.RUNTIME))
        c.execute(delete(inputs.replays).where(inputs.replays.c.entity_type==inputs.RUNTIME))
        c.execute(delete(inputs.observations).where(inputs.observations.c.entity_type==inputs.RUNTIME))
        c.execute(delete(rm.ledger).where(rm.ledger.c.entity_type==inputs.RUNTIME))
        for n in range(1,26):
            c.execute(text("INSERT INTO runtime_lane_measurements (observed_at,aggregate_mbps,active_workers) VALUES(:at,:rate,1)"),
                dict(at=AT+timedelta(seconds=n),rate=n))
        c.execute(update(rm.facts.panel_bootstrap).values(board_cursor=7654322,board_attempt_cursor=321,
            board_lane_cursor=456,board_queue_cursor=789))
        panels=list(c.execute(select(rm.facts.panel_bootstrap)))
        control=list(c.execute(select(rm.control)))
        rm.install(c,entities=inputs.INDEPENDENT)
        assert list(c.execute(select(rm.facts.panel_bootstrap)))==panels
        assert list(c.execute(select(rm.control)))==control
    with pytest.raises(rm.ProjectionUnavailable):page(engine,inputs.RUNTIME)
    for _ in range(120):
        result=rm.consume(engine,batch_size=2,budget_seconds=2)
        assert result['state']=='SHADOW'
        with engine.connect() as c:
            current=rm.state(c);assert current['baseline_complete']
            assert c.scalar(select(rm.facts.panel_bootstrap.c.board_cursor))==7654322
            row=c.execute(select(inputs.replays).where(inputs.replays.c.entity_type==inputs.RUNTIME)).mappings().one()
            original=c.scalar(select(rm.bootstrap.c.enumerated).where(rm.bootstrap.c.entity_type==inputs.RUNTIME))
            if original and row['done']:break
    else:raise AssertionError('Independent runtime capture did not finish within bounded turns')
    assert page(engine,inputs.RUNTIME)['items'][0]['mbps']==25


def test_runtime_encoder_quarantines_nonfinite_rates_without_poisoning_root_json():
    for value in (float('nan'),float('inf'),-float('inf')):
        payload=rm._encode_payload(inputs.RUNTIME,dict(id=1,observed_at=AT,aggregate_mbps=value))
        assert payload['capacity_input'] is None
        assert 'aggregate_mbps' not in payload and json.loads(rm.dumps(payload))==payload


def test_replay_page_and_outbox_rollback_together_when_caller_catches_the_error(model,monkeypatch):
    with model.begin() as c:
        c.execute(update(inputs.replays).where(inputs.replays.c.entity_type=='sources').values(done=False,eof=False))
        c.execute(rm.ledger.insert().values(tenant_id='capacity',entity_type='sources',entity_id=1,payload_json='not read'))
        before=list(c.execute(select(inputs.replays)))
    original=rm._upsert
    def fail(c,*args,**kwargs):
        original(c,*args,**kwargs);raise RuntimeError('failure after outbox write')
    monkeypatch.setattr(rm,'_upsert',fail)
    def attempt(c,current):
        with pytest.raises(RuntimeError):inputs.advance(c,current,1)
        assert list(c.execute(select(inputs.replays)))==before
        assert c.execute(select(rm.changes)).first() is None
    unit(model,attempt)
    monkeypatch.setattr(rm,'_upsert',original)
    assert unit(model,lambda c,s:inputs.advance(c,s,1))==(1,False)


def test_gc_pages_sparse_inputs_and_replay_ack_cursors_without_touching_active_namespace(model):
    from app import console_generation_cleanup as gc
    replace(model,{('sources',1):owner(1,7),(inputs.RUNTIME,2):sample(2,100),(inputs.SOURCE,3):sample(3,20,1)})
    for table in inputs.metadata.sorted_tables:
        with model.begin() as c:
            active=list(c.execute(select(table)).mappings())
            c.execute(table.insert(),[dict(r,tenant_id='retired') for r in active])
        cursor=[];removed=0
        for _ in range(10):
            with model.begin() as c:rows,cursor=gc._page(c,gc._table(table.name),'retired',cursor,1)
            removed+=len(rows)
            if not rows:break
        else:raise AssertionError('Capacity inputs GC did not reach EOF')
        with model.connect() as c:
            assert list(c.execute(select(table)).mappings())==active
        assert removed==len(active)
