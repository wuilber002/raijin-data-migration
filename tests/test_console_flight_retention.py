"""Paid point collection with supersession, leases and no foreign adoption."""
from datetime import timedelta
import json
import time

import pytest
from sqlalchemy import event, select, update
from sqlalchemy.exc import OperationalError

from app import main, console_read_models as rm, console_flight_retention as gc
from test_console_flight_capacity_builds import model as capacity_model
from test_console_flight_lane_builds import coherent_model, unit, start, complete
from test_console_flight_idle_builds import model as idle_model, start as start_idle, finish as finish_idle
from test_console_flight_queue_frames import frozen_queue
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models_integration import fixture
from test_console_read_models import settle


def prepare(engine):
    from app import console_completion_contexts as ctx, console_completion_frames as frames
    from app import console_source_completion_builds as source, console_source_series_inputs as inputs
    from app import console_source_series as series, console_flight_source_capacity as calibration
    cap,idle,queue=gc._components()
    with engine.begin() as c:
        for owner in (gc,cap,idle,queue): owner.metadata.create_all(c)
        for t in (ctx.jobs,frames.frames,source.jobs,inputs.jobs,series.jobs,calibration.jobs,
                ctx.copies,frames.copies,source.queues,idle.links.rows): t.create(c,checkfirst=True)


def test_retirement_rejects_shared_timeline_lane(idle_model):
    from test_console_flight_idle_builds import basis, queue_frames, idle
    prepare(idle_model)

    def begin(connection, current):
        point = queue_frames.begin(connection, current, [2, 3], basis(current))
        idle.begin_attached(connection, current, point)
        return point

    point = unit(idle_model, begin)
    with pytest.raises(rm.ProjectionUnavailable, match='timeline'):
        unit(idle_model, lambda c, s: gc._describe(c, s, point))


@pytest.fixture
def model(capacity_model,monkeypatch):
    prepare(capacity_model)
    clock=[rm.now()]
    monkeypatch.setattr(rm,'now',lambda:clock[0])
    return capacity_model,clock


def pair(model):
    engine,_clock=model
    old=start(engine);complete(engine,limit=8)
    new=start(engine);complete(engine,limit=8)
    return old,new


def collect(engine,point,limit=8):
    for _ in range(400):
        used=unit(engine,lambda c,s:gc.advance(c,s,limit))
        assert 0<=used<=limit
        with engine.connect() as c:
            row=c.execute(select(gc.retired).where(gc.retired.c.generation==point)).mappings().first()
        if row is None:return
        assert row['state']!='BLOCKED',dict(row)
    pytest.fail('Retirement did not finish')


@pytest.mark.parametrize('limit',[1,8])
def test_superseded_point_is_collected_by_paid_pages_while_replacement_survives(model,limit):
    engine,clock=model;old,new=pair(model)
    before=unit(engine,lambda c,s:gc.lane.page(c,s,new))
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    assert unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))==due
    assert unit(engine,lambda c,s:gc.advance(c,s,limit))==0
    with pytest.raises(rm.ProjectionUnavailable): unit(engine,lambda c,s:gc.lane.page(c,s,old))
    clock[0]=due+timedelta(seconds=1)
    collect(engine,old,limit)
    assert unit(engine,lambda c,s:gc.lane.page(c,s,new))==before
    with engine.connect() as c:
        for table in gc._tables():
            assert not c.execute(select(table).where(table.c.tenant_id=='coherent',table.c.generation==old)).first()


def test_last_valid_result_and_active_or_incompatible_points_cannot_be_retired(model):
    engine,_clock=model
    active=start(engine)
    with pytest.raises(rm.ProjectionUnavailable): unit(engine,lambda c,s:gc.retire(c,s,active))
    complete(engine,limit=8)
    with pytest.raises(rm.ProjectionUnavailable): unit(engine,lambda c,s:gc.retire(c,s,active))
    other=start(engine,waves=(2,));complete(engine,limit=8)
    with pytest.raises(rm.ProjectionUnavailable): unit(engine,lambda c,s:gc.retire(c,s,active,replacement=other))
    with engine.connect() as c: assert c.execute(select(gc.retired)).first() is None


def test_existing_lease_survives_retirement_but_cannot_be_extended_or_newly_issued(model,monkeypatch):
    engine,clock=model;old,new=pair(model);token='b'*32
    monkeypatch.setattr(gc,'GRACE_SECONDS',0)
    expiry=unit(engine,lambda c,s:gc.pin(c,s,old,token,seconds=90))
    expected=unit(engine,lambda c,s:gc.lane.page(c,s,old,lease_id=token))
    unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    assert unit(engine,lambda c,s:gc.pin(c,s,old,token,seconds=3600))==expiry
    with pytest.raises(rm.ProjectionUnavailable): unit(engine,lambda c,s:gc.pin(c,s,old,'c'*32))
    assert unit(engine,lambda c,s:gc.advance(c,s,8))==1
    assert unit(engine,lambda c,s:gc.lane.page(c,s,old,lease_id=token))==expected
    clock[0]=expiry+timedelta(seconds=1)
    collect(engine,old)
    with pytest.raises(rm.ProjectionUnavailable): unit(engine,lambda c,s:gc.lane.page(c,s,old,lease_id=token))


def test_successor_is_protected_until_its_predecessor_finishes_collection(model):
    engine,clock=model;old,new=pair(model)
    third=start(engine);complete(engine,limit=8)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    with pytest.raises(rm.ProjectionUnavailable): unit(engine,lambda c,s:gc.retire(c,s,new,replacement=third))
    clock[0]=due+timedelta(seconds=1);collect(engine,old)
    unit(engine,lambda c,s:gc.retire(c,s,new,replacement=third))


@pytest.mark.parametrize('damage',['protocol','manifest','cursor','root','replacement'])
def test_unknown_contracts_and_lost_successors_preserve_the_page_and_quarantine(model,damage):
    engine,clock=model;old,new=pair(model)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    with engine.begin() as c:
        if damage=='replacement':c.execute(gc.lane.jobs.delete().where(gc.lane.jobs.c.generation==new))
        else:
            values={'protocol':dict(protocol=99),'manifest':dict(manifest_json='{}'),
                'cursor':dict(cursor_json='[true]'),'root':dict(root_generation='f'*32)}[damage]
            c.execute(update(gc.retired).values(**values))
        before=list(c.execute(select(gc.lane.copies).where(gc.lane.copies.c.generation==old)))
    used=unit(engine,lambda c,s:gc.advance(c,s,8))
    assert used in (0,1)
    with engine.connect() as c:
        assert list(c.execute(select(gc.lane.copies).where(gc.lane.copies.c.generation==old)))==before
        row=c.execute(select(gc.retired)).mappings().one()
        assert row['state']=='BLOCKED' if damage not in ('root','protocol') else row['state']=='WORKING'


def test_partial_page_and_late_budget_failure_do_not_commit_even_when_caller_catches(model,monkeypatch):
    engine,clock=model;old,new=pair(model)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    with engine.connect() as c:
        before=list(c.execute(select(gc.lane.copies).where(gc.lane.copies.c.generation==old)))
    original=gc._page
    def late(c,s,row,table,limit):
        result=original(c,s,row,table,limit)
        c.info['console_projection_budget']=(c.get_transaction(),time.monotonic()-1)
        return result
    monkeypatch.setattr(gc,'_page',late)
    def caught(c,s):
        with pytest.raises(rm.ProjectionUnavailable):gc.advance(c,s,8)
        c.execute(update(rm.control).values(version=s['version']+1))
    unit(engine,caught)
    with engine.connect() as c:
        assert list(c.execute(select(gc.lane.copies).where(gc.lane.copies.c.generation==old)))==before
        row=c.execute(select(gc.retired)).mappings().one()
        assert row['table_index']==0 and row['cursor_json']=='[]' and row['state']=='WORKING'


def test_foreign_source_producer_live_keys_and_future_leases_are_never_adopted(model):
    from app import console_source_series as series
    engine,clock=model;old,new=pair(model)
    with engine.begin() as c:
        c.execute(series.jobs.insert().values(tenant_id='coherent',generation=old,resolution=60,protocol=1,
            root_generation='a'*32,source_id=1,phase='DONE',control_json='{}'))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    with pytest.raises(ValueError):unit(engine,lambda c,s:gc.retire(c,s,gc._components()[1].links.LIVE))
    with engine.connect() as c: assert c.execute(select(gc.retired)).first() is None


def test_snapshot_read_is_only_select_and_does_not_create_a_lease(model):
    engine,_clock=model;old,_new=pair(model);statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(sql.lstrip().lower())
    def read(c,s):
        if c.dialect.name=='postgresql':c.exec_driver_sql('SET TRANSACTION READ ONLY')
        event.listen(c,'before_cursor_execute',record)
        try:return gc.lane.page(c,s,old)
        finally:event.remove(c,'before_cursor_execute',record)
    unit(engine,read)
    assert statements and all(sql.startswith('select') for sql in statements)
    with engine.connect() as c:assert c.execute(select(gc.leases)).first() is None


def test_expired_leases_are_paid_and_bounded_without_retiring_the_live_point(model,monkeypatch):
    engine,clock=model;old,_new=pair(model)
    monkeypatch.setattr(gc,'MAX_POINT_LEASES',1)
    expiry=unit(engine,lambda c,s:gc.pin(c,s,old,'1'*32,seconds=1))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.pin(c,s,old,'2'*32))
    assert unit(engine,lambda c,s:gc.advance(c,s,1))==0
    clock[0]=expiry+timedelta(seconds=1)
    assert unit(engine,lambda c,s:gc.advance(c,s,1))==1
    with engine.connect() as c:assert c.execute(select(gc.leases)).first() is None
    assert unit(engine,lambda c,s:gc.lane.page(c,s,old))


def test_future_lease_is_not_expired_by_this_protocol_and_protects_the_point(model):
    engine,clock=model;old,new=pair(model)
    with engine.begin() as c:
        c.execute(gc.leases.insert().values(tenant_id='coherent',generation=old,lease_id='1'*32,
            protocol=99,root_generation='a'*32,expires_at=clock[0]-timedelta(seconds=1)))
    assert unit(engine,lambda c,s:gc.advance(c,s,8))==0
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    with engine.connect() as c:
        assert c.execute(select(gc.leases)).first()
        assert c.execute(select(gc.retired)).first() is None


def test_database_conflict_retries_three_times_after_rollback_then_requires_explicit_retry(model,monkeypatch):
    engine,clock=model;old,new=pair(model)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    with engine.connect() as c:before=list(c.execute(select(gc.lane.copies).where(gc.lane.copies.c.generation==old)))
    original=gc._page
    def conflict(*args):
        original(*args)
        raise OperationalError('injected local conflict',{},Exception('not persisted'))
    monkeypatch.setattr(gc,'_page',conflict)
    for attempt in range(1,4):
        assert unit(engine,lambda c,s:gc.advance(c,s,8))==1
        with engine.connect() as c:
            row=c.execute(select(gc.retired)).mappings().one()
            assert row['failures']==attempt and row['table_index']==0 and row['cursor_json']=='[]'
            assert row['state']==('BLOCKED' if attempt==3 else 'WORKING')
            assert list(c.execute(select(gc.lane.copies).where(gc.lane.copies.c.generation==old)))==before
        clock[0]+=timedelta(seconds=31)
    assert unit(engine,lambda c,s:gc.advance(c,s,8))==0
    monkeypatch.setattr(gc,'_page',original)
    unit(engine,lambda c,s:gc.retry(c,s,old))
    collect(engine,old)
    assert unit(engine,lambda c,s:gc.lane.page(c,s,new))


def test_capacity_results_use_the_same_lease_and_collection_frees_its_namespace_slot(model):
    from test_console_flight_capacity_builds import start as start_cap, finish as finish_cap
    engine,clock=model;cap,_idle,_queue=gc._components()
    old=start_cap(engine);expected,_=finish_cap(engine,old,8);complete(engine,limit=8)
    new=start_cap(engine);finish_cap(engine,new,8);complete(engine,limit=8)
    token='d'*32
    unit(engine,lambda c,s:gc.pin(c,s,old,token,seconds=90))
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    assert unit(engine,lambda c,s:cap.result(c,s,old,lease_id=token))==expected
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:cap.result(c,s,old))
    clock[0]=due+timedelta(seconds=1);collect(engine,old)
    with engine.connect() as c:
        assert list(c.scalars(select(cap.jobs.c.generation)))==[new]
    assert unit(engine,lambda c,s:cap.result(c,s,new))['profile']==expected['profile']


def test_aborted_capacity_can_retire_with_an_observed_successor_without_inventing_a_profile(model,monkeypatch):
    from test_console_flight_capacity_builds import start as start_cap
    engine,clock=model;cap,_idle,_queue=gc._components()
    old=start_cap(engine);monkeypatch.setattr(cap,'MAX_ROWS',1)
    unit(engine,lambda c,s:cap.advance(c,s,8));complete(engine,limit=8)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:cap.result(c,s,old))
    new=start(engine);complete(engine,limit=8)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    clock[0]=due+timedelta(seconds=1);collect(engine,old)
    assert unit(engine,lambda c,s:gc.lane.page(c,s,new))


def test_idle_collection_removes_only_its_shared_journals_never_live_or_successor_inputs(idle_model,monkeypatch):
    engine=idle_model;prepare(engine);clock=[rm.now()];monkeypatch.setattr(rm,'now',lambda:clock[0])
    _cap,idle,_queue=gc._components()
    old=start_idle(engine);finish_idle(engine,old,8)
    new=start_idle(engine);finish_idle(engine,new,8)
    expected=unit(engine,lambda c,s:idle.result(c,s,new))
    with engine.connect() as c:live=list(c.execute(select(idle.links.rows).where(idle.links.rows.c.generation==idle.links.LIVE)))
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    collect(engine,old)
    assert unit(engine,lambda c,s:idle.result(c,s,new))==expected
    with engine.connect() as c:
        assert list(c.execute(select(idle.links.rows).where(idle.links.rows.c.generation==idle.links.LIVE)))==live


def test_forecast_points_keep_their_own_header_and_lease_contract(frozen_queue,monkeypatch):
    from test_console_flight_queue_frames import start as forecast
    engine=frozen_queue;prepare(engine);clock=[rm.now()];monkeypatch.setattr(rm,'now',lambda:clock[0])
    _cap,_idle,queue=gc._components()
    old=forecast(engine);complete(engine,limit=8)
    new=forecast(engine);complete(engine,limit=8)
    token='e'*32;unit(engine,lambda c,s:gc.pin(c,s,old,token,seconds=90))
    expected=unit(engine,lambda c,s:queue.page(c,s,new))
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    assert unit(engine,lambda c,s:queue.page(c,s,old,lease_id=token))['items']==expected['items']
    clock[0]=due+timedelta(seconds=1);collect(engine,old)
    assert unit(engine,lambda c,s:queue.page(c,s,new))==expected


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_actual_root_drives_retirement_on_its_existing_queue_without_domain_mutation(request,backend,monkeypatch):
    engine,factory,_project,source=request.getfixturevalue(backend)
    monkeypatch.setattr(gc,'GRACE_SECONDS',0)
    with factory() as s:
        wave=main.Wave(source_id=source,name='retirement-root',planner_mode='DYNAMIC',status='RESTORING',
            restore_tier='BULK',restore_days=3,max_bytes=100)
        s.add(wave);s.commit();identity=wave.id
    settle(engine)
    def done(point):
        for _ in range(100):
            rm.consume(engine,batch_size=100)
            with engine.connect() as c:
                if c.scalar(select(gc.lane.jobs.c.state).where(gc.lane.jobs.c.generation==point))=='DONE':return
        pytest.fail('Root lane did not finish')
    old=unit(engine,lambda c,s:gc.lane.begin(c,s,[identity]));done(old)
    new=unit(engine,lambda c,s:gc.lane.begin(c,s,[identity]));done(new)
    unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    for _ in range(100):
        rm.consume(engine,batch_size=100)
        with engine.connect() as c:
            if c.execute(select(gc.retired)).first() is None:break
    else:pytest.fail('Root never collected the retired point')
    with engine.connect() as c:
        assert c.scalar(select(gc.lane.jobs.c.state).where(gc.lane.jobs.c.generation==new))=='DONE'
        assert rm.state(c)['consecutive_failures']==0
        assert c.execute(select(gc.lane.jobs).where(gc.lane.jobs.c.generation==old)).first() is None
    with factory() as s:assert s.get(main.Wave,identity).status=='RESTORING'


@pytest.mark.parametrize('field,bad',[
    ('sampled_at',None),('sampled_at',{}),('sampled_at','x'*65),
    ('protocol',True),('source_version',True),('source_version',-1),
    ('source_id',True),('source_id',0),('source_id','1'),
    ('scope','UNKNOWN'),('project_id',True),('project_id',0),
    ('configured_mbps',True),('configured_mbps',-1),('configured_mbps','1'),
    ('configured_mbps',float('inf')),('configured_mbps',float('nan')),
    ('successor',{}),
])
def test_manifest_scalars_never_adopt_bool_unknown_or_nested_successor(field,bad):
    from copy import deepcopy
    from test_console_flight_lane_inputs import AT
    base=dict(protocol=1,root_generation='a'*32,source_version=1,sampled_at=AT.isoformat(),state='DONE')
    point=dict(contract=gc._contract(),lane=base,capacity=dict(base,scope='PROJECT',project_id=1,configured_mbps=10),
        idle=dict(base,source_id=1),cohort='f'*64,valid=True)
    manifest=dict(point,successor=deepcopy(point))
    current=dict(tenant_id='coherent',generation='a'*32,version=1)
    row=dict(generation='b'*32,replacement='c'*32,protocol=1,root_generation='a'*32,
        state='WORKING',table_index=0,failures=0,manifest_json=json.dumps(manifest))
    assert gc._record(row,current)==manifest
    if field=='successor':manifest['successor']['successor']=bad
    else:
        component='idle' if field=='source_id' else 'capacity' if field in ('scope','project_id','configured_mbps') else 'lane'
        manifest['successor'][component][field]=bad
    row['manifest_json']=json.dumps(manifest)
    with pytest.raises((rm.ProjectionUnavailable,ValueError,TypeError)):
        gc._record(row,current)


def test_diagnostics_are_bounded_select_headers_without_payloads_or_reference_tokens(model):
    engine,_clock=model;old,new=pair(model)
    unit(engine,lambda c,s:gc.pin(c,s,old,'b'*32))
    unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    with engine.begin() as c:
        template=dict(c.execute(select(gc.retired)).mappings().one())
        reference=dict(c.execute(select(gc.leases)).mappings().one())
        for number in range(12):
            point=f'{number:032x}'
            c.execute(gc.retired.insert().values(**dict(template,generation=point,manifest_json='not read')))
            c.execute(gc.leases.insert().values(**dict(reference,generation=point)))
        statements=[]
        def record(_c,_cursor,sql,*_args):statements.append(sql.lstrip().lower())
        event.listen(c,'before_cursor_execute',record)
        result=gc.diagnostics(c,rm.state(c))
        assert result['installed'] and result['more'] and result['leases_more']
        assert len(result['points'])==len(result['leases'])==10
        assert all('lease_id' not in r for r in result['leases'])
        assert all('manifest_json' not in r and 'cursor_json' not in r for r in result['points'])
        assert all(sql.startswith('select') for sql in statements)
        assert not any('count(' in sql or 'manifest_json' in sql or 'payload_json' in sql for sql in statements)


def test_aborted_only_point_can_be_collected_without_losing_any_valid_result(model):
    engine,clock=model;point=start(engine)
    with engine.begin() as c:
        c.execute(update(gc.lane.jobs).where(gc.lane.jobs.c.generation==point).values(state='ABORTED'))
        c.execute(update(gc.lane.heads).values(generation=None))
    due=unit(engine,lambda c,s:gc.retire(c,s,point))
    clock[0]=due+timedelta(seconds=1)
    collect(engine,point,1)
    with engine.connect() as c:assert not c.execute(select(gc.lane.jobs)).first()


def test_namespace_reference_and_retirement_limits_preserve_existing_admissions(model,monkeypatch):
    engine,_clock=model;old,new=pair(model)
    monkeypatch.setattr(gc,'MAX_NAMESPACE_LEASES',1)
    unit(engine,lambda c,s:gc.pin(c,s,old,'b'*32))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.pin(c,s,new,'c'*32))
    monkeypatch.setattr(gc,'MAX_RETIREMENTS',1)
    unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    third=start(engine);complete(engine,limit=8)
    fourth=start(engine);complete(engine,limit=8)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,third,replacement=fourth))
    with engine.connect() as c:
        assert list(c.scalars(select(gc.leases.c.generation)))==[old]
        assert list(c.scalars(select(gc.retired.c.generation)))==[old]


def test_future_child_protocol_preserves_the_entire_delete_page(model):
    engine,clock=model;old,new=pair(model)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    clock[0]=due+timedelta(seconds=1)
    with engine.begin() as c:
        c.execute(update(gc.lane.copies).where(gc.lane.copies.c.generation==old).values(protocol=99))
        before=list(c.execute(select(gc.lane.copies).where(gc.lane.copies.c.generation==old)))
        assert before
    assert unit(engine,lambda c,s:gc.advance(c,s,8))==1
    with engine.connect() as c:
        assert list(c.execute(select(gc.lane.copies).where(gc.lane.copies.c.generation==old)))==before
        row=c.execute(select(gc.retired)).mappings().one()
        assert row['state']=='BLOCKED' and row['table_index']==0 and row['cursor_json']=='[]'
