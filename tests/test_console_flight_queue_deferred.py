"""Same-point async capacity: durable waiting, coadmission and frozen queue."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import delete, event, select, update

from app import console_read_models as rm, console_flight_capacity_builds as capacity
from app import console_flight_queue_frames as frames, console_flight_lane_builds as lane
from test_console_flight_capacity_builds import model, finish as finish_capacity, replace as replace_capacity
from test_console_flight_capacity_inputs import sample
from test_console_flight_queue_frames import frozen_queue, payload, basis
from test_console_flight_lane_builds import coherent_model, unit, complete, replace
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_inputs import AT
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from app import main


@pytest.fixture
def deferred(model, frozen_queue):
    assert model is frozen_queue
    return model


def start(engine):
    return unit(engine,lambda c,s:frames.begin_runtime(c,s,[2,3],waves=basis(s)['waves'],configured_mbps=25))


def to_wait(engine,point):
    for _ in range(100):
        job=unit(engine,lambda c,s:lane._get(c,s,point))
        if job['phase']=='WAIT_CAPACITY':return job
        unit(engine,lambda c,s:lane.advance(c,s,8))
    pytest.fail('Lane did not seal inputs and reach capacity dependency')


def finish(engine,point):
    finish_capacity(engine,point,limit=1)
    complete(engine,limit=1)
    return unit(engine,lambda c,s:frames.page(c,s,point))


def test_deferred_retirement_preserves_pinned_reader_and_successor(deferred,monkeypatch):
    from app import console_flight_retention as gc
    from test_console_flight_retention import prepare,collect
    prepare(deferred)
    clock=[rm.now()]
    monkeypatch.setattr(rm,'now',lambda:clock[0])
    old=start(deferred)
    previous=finish(deferred,old)
    with pytest.raises(rm.ProjectionUnavailable):
        unit(deferred,lambda c,s:gc.retire(c,s,old))
    new=start(deferred)
    expected=finish(deferred,new)
    token='d'*32
    expiry=unit(deferred,lambda c,s:gc.pin(c,s,old,token,seconds=90))
    due=unit(deferred,lambda c,s:gc.retire(c,s,old,replacement=new))
    with pytest.raises(rm.ProjectionUnavailable):
        unit(deferred,lambda c,s:frames.page(c,s,old))
    assert unit(deferred,lambda c,s:frames.page(c,s,old,lease_id=token))==previous
    clock[0]=max(due,expiry)+timedelta(seconds=1)
    collect(deferred,old)
    assert unit(deferred,lambda c,s:frames.page(c,s,new))==expected
    with deferred.connect() as c:
        for table in gc._tables():
            assert not c.execute(select(table.c.generation).where(table.c.generation==old)).first()


def test_defers_forecast_without_dummy_rates_and_keeps_every_checkpoint(deferred):
    engine=deferred;point=start(engine);job=to_wait(engine,point)
    assert job['protocol']==3 and job['cursor']['forecast'] is None
    assert job['cursor']['queue_ready']==4 and job['cursor']['queue_seen']==0
    assert unit(engine,lambda c,s:lane.waiting(c,s))
    for _ in range(3):
        assert unit(engine,lambda c,s:lane.advance(c,s,1))==(1,False)
        assert unit(engine,lambda c,s:lane._get(c,s,point))==job
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:frames.page(c,s,point))
    value=finish(engine,point)
    assert sum(r['bytes_transferred'] for r in value['items'])==14
    assert [r['wave_name'] for r in value['items']]==['one','two','one']
    assert not unit(engine,lambda c,s:lane.waiting(c,s))


def test_admission_freezes_both_inputs_before_mutations_and_clock_moves(deferred,monkeypatch):
    engine=deferred;point=start(engine)
    replace_capacity(engine,{(capacity.inputs.RUNTIME,1):sample(1,9999),
        (capacity.inputs.RUNTIME,3):None,(capacity.inputs.RUNTIME,7):None})
    replace(engine,{(frames.inputs.KIND,1):None,(frames.inputs.KIND,2):payload(2,3,size_bytes=9999),
        (frames.inputs.KIND,99):payload(99,2,size_bytes=10000)})
    monkeypatch.setattr(rm,'now',lambda:AT+timedelta(days=2))
    value=finish(engine,point)
    job=unit(engine,lambda c,s:lane._get(c,s,point))
    assert value['sampled_at']==AT+timedelta(seconds=200)
    assert sum(r['bytes_transferred'] for r in value['items'])==14
    source=job['cursor']['forecast']['sources'][0]
    assert source[:2]==[1,1250000.0] and source[3]=='RUNTIME_LANE_MEASUREMENTS'
    assert job['source_version']==10


def test_cow_continues_during_queue_capture_without_capacity_being_ready(deferred):
    engine=deferred;point=start(engine)
    while unit(engine,lambda c,s:lane._get(c,s,point)['phase'])!='CAPTURE_QUEUE':
        unit(engine,lambda c,s:lane.advance(c,s,8))
    replace(engine,{(frames.inputs.KIND,1):None,(frames.inputs.KIND,4):payload(4,2,size_bytes=9999)})
    to_wait(engine,point)
    assert sum(r['bytes_transferred'] for r in finish(engine,point)['items'])==14


@pytest.mark.parametrize('field,value',[('root_generation','b'*32),('source_version',9),
    ('sampled_at',AT+timedelta(seconds=1)),('configured_mbps',123)])
def test_rejects_cross_point_capacity_and_preserves_waiting_queue(deferred,field,value):
    engine=deferred;point=start(engine);before=to_wait(engine,point)
    with engine.begin() as c:
        selection=json.loads(c.scalar(select(capacity.jobs.c.selection_json)))
        selection['context'][field]=value.isoformat() if field=='sampled_at' else value
        c.execute(update(capacity.jobs).where(capacity.jobs.c.generation==point).values(
            **{field:value},selection_json=rm.dumps(selection)))
    if field!='root_generation':
        # Internally valid producer, but not the lane's frozen point. Do not
        # merely test the producer's pre-existing corrupt-header rejection.
        unit(engine,lambda c,s:capacity._get(c,s,point))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:lane.advance(c,s,8))
    assert unit(engine,lambda c,s:lane._get(c,s,point))==before


def test_empty_or_aborted_capacity_never_falls_back_to_current_or_configured_rate(deferred):
    engine=deferred
    with engine.begin() as c:c.execute(delete(capacity.inputs.observations))
    point=start(engine);before=to_wait(engine,point)
    finish_capacity(engine,point)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:lane.advance(c,s,1))
    assert unit(engine,lambda c,s:lane._get(c,s,point))==before
    with engine.begin() as c:c.execute(update(capacity.jobs).values(state='ABORTED',error_code='test'))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:lane.advance(c,s,1))
    assert unit(engine,lambda c,s:lane._get(c,s,point))==before


def test_old_committed_lane_cannot_be_given_a_new_capacity_capture(deferred):
    engine=deferred
    point=unit(engine,lambda c,s:lane.begin(c,s,[2,3]))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:capacity.begin(c,s,[2,3],
        scope='RUNTIME',project_id=None,configured_mbps=25,lane_generation=point))
    with engine.connect() as c:assert not c.execute(select(capacity.jobs)).first()


def test_wrong_cohort_cannot_attach_even_inside_the_admission_transaction(deferred):
    def reject(c,s):
        point=lane.begin(c,s,[2,3])
        with pytest.raises(rm.ProjectionUnavailable):capacity.begin(c,s,[2],scope='RUNTIME',project_id=None,
            configured_mbps=25,lane_generation=point)
        assert not c.execute(select(capacity.jobs)).first()
    unit(deferred,reject)


def test_progressed_lane_cannot_receive_capacity_even_before_commit(deferred):
    def reject(c,s):
        point=lane.begin(c,s,[2,3]);lane.advance(c,s,1)
        assert lane._get(c,s,point)['phase']=='CAPTURE'
        with pytest.raises(rm.ProjectionUnavailable):capacity.begin(c,s,[2,3],scope='RUNTIME',project_id=None,
            configured_mbps=25,lane_generation=point)
        assert not c.execute(select(capacity.jobs)).first()
    unit(deferred,reject)


@pytest.mark.parametrize('damage',['cohort','input','quota'])
def test_failed_admission_leaves_no_lane_capacity_or_intent(deferred,monkeypatch,damage):
    engine=deferred
    if damage=='input':
        with engine.begin() as c:c.execute(update(capacity.inputs.replays).values(done=False))
    if damage=='quota':monkeypatch.setattr(capacity,'MAX_RETAINED_BUILDS',0)
    def reject(c,s):
        with pytest.raises((ValueError,rm.ProjectionUnavailable)):
            frames.begin_runtime(c,s,[2,3],waves=[[2,1,'one']] if damage=='cohort' else basis(s)['waves'],configured_mbps=25)
        for table in (lane.jobs,capacity.jobs,rm.facts.panel_jobs):assert not c.execute(select(table)).first()
    unit(engine,reject)


def test_capacity_attachment_and_forecast_output_roll_back_on_late_failure(deferred,monkeypatch):
    engine=deferred;point=start(engine);before=to_wait(engine,point);finish_capacity(engine,point)
    original=lane._check;calls=[0]
    def expired(c,s):
        calls[0]+=1
        if calls[0]==4:raise rm.ProjectionUnavailable('late dependency deadline')
        return original(c,s)
    monkeypatch.setattr(lane,'_check',expired)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:lane.advance(c,s,8))
    monkeypatch.setattr(lane,'_check',original)
    assert unit(engine,lambda c,s:lane._get(c,s,point))==before
    complete(engine,limit=8)
    assert unit(engine,lambda c,s:frames.page(c,s,point))['items']


def test_deferred_point_corruption_is_rejected_readonly(deferred):
    engine=deferred;point=start(engine)
    for field,value in [('point','c'*32),('tenant','other'),('source_version',False)]:
        with engine.begin() as c:
            raw=c.scalar(select(lane.jobs.c.cursor_json));cursor=json.loads(raw)
            cursor['capacity'][field]=value;c.execute(update(lane.jobs).values(cursor_json=rm.dumps(cursor)))
        with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:lane._get(c,s,point))
        with engine.begin() as c:c.execute(update(lane.jobs).values(cursor_json=raw))


@pytest.mark.parametrize('damage',['rate','configured'])
def test_projection_v2_rechecks_frozen_source_rate_and_link_limit(deferred,damage):
    point=start(deferred)
    finish(deferred,point)
    with deferred.begin() as c:
        owner=lane.jobs.c.generation==point
        cursor=json.loads(c.scalar(select(lane.jobs.c.cursor_json).where(owner)))
        if damage=='rate':
            cursor['forecast']['sources'][0][1]+=1
        else:
            cursor['capacity']['configured_mbps']+=1
        c.execute(update(lane.jobs).where(owner).values(cursor_json=rm.dumps(cursor)))
    with pytest.raises(rm.ProjectionUnavailable):
        unit(deferred,lambda c,s:frames.page(c,s,point))


def test_completed_read_uses_only_bounded_frozen_families(deferred):
    engine=deferred;point=start(engine);expected=finish(engine,point);sql=[]
    def record(_c,_cursor,statement,_parameters,_context,_many):sql.append(statement.lower())
    event.listen(engine,'before_cursor_execute',record)
    try:assert unit(engine,lambda c,s:frames.page(c,s,point))==expected
    finally:event.remove(engine,'before_cursor_execute',record)
    reads=[s for s in sql if s.lstrip().startswith('select')]
    assert all('runtime_lane_measurements' not in s and 'transfer_lane_measurements' not in s
        and 'console_flight_capacity_samples' not in s and ' from objects' not in s
        and ' from transfer_queue_items' not in s for s in reads)


def test_late_admission_failure_rolls_back_both_captures_and_intents(deferred,monkeypatch):
    original=capacity.begin
    def fail(*args,**kwargs):
        original(*args,**kwargs)
        raise RuntimeError('failure after both admissions')
    monkeypatch.setattr(capacity,'begin',fail)
    with pytest.raises(RuntimeError):start(deferred)
    with deferred.connect() as c:
        for table in (lane.jobs,capacity.jobs,rm.facts.panel_jobs):assert not c.execute(select(table)).first()


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_real_root_wait_yields_and_other_applied_changes_still_progress(request,backend,monkeypatch):
    engine,factory,project,source=request.getfixturevalue(backend)
    clock=[AT+timedelta(seconds=200)]
    monkeypatch.setattr(rm,'now',lambda:clock[0])
    with factory() as s:
        wave=main.Wave(source_id=source,name='deferred-wait',planner_mode='DYNAMIC',status='RESTORED',
            max_bytes=100,restore_days=3,restore_tier='BULK')
        s.add(wave);s.add(main.RuntimeLaneMeasurement(observed_at=AT,aggregate_mbps=10.,active_workers=1))
        s.commit();wave_id=wave.id
    settle(engine)
    point=unit(engine,lambda c,s:frames.begin_runtime(c,s,[wave_id],waves=[[wave_id,source,'deferred-wait']],configured_mbps=25))
    with engine.begin() as c:
        intent=dict(c.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==capacity.FAMILY)).mappings().one())
        c.execute(delete(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==capacity.FAMILY))
    for _ in range(30):
        clock[0]+=timedelta(seconds=1);rm.consume(engine,batch_size=32)
        if unit(engine,lambda c,s:lane._get(c,s,point)['phase'])=='WAIT_CAPACITY':break
    else:pytest.fail('Actual Root did not reach deferred capacity wait')
    clock[0]+=timedelta(seconds=1);rm.consume(engine,batch_size=32)
    with engine.connect() as c:
        scheduled=c.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==lane.FAMILY)).mappings().one()
        assert lane.timestamp(scheduled['due_at'])==clock[0]+timedelta(seconds=1)
        assert scheduled['attempts']==0 and scheduled['error_code'] is None
    with factory() as s:
        s.get(main.Source,source).name='changed while queue waits'
        s.get(main.Source,source).migration_project_id=None;s.commit()
    clock[0]+=timedelta(seconds=1);rm.consume(engine,batch_size=32)
    with engine.connect() as c:
        assert rm.state(c)['consecutive_failures']==0
        assert json.loads(c.scalar(select(rm.ledger.c.payload_json).where(
            rm.ledger.c.entity_type=='sources',rm.ledger.c.entity_id==source)))['p'] is None
    with engine.begin() as c:c.execute(rm.facts.panel_jobs.insert().values(**dict(intent,due_at=clock[0])))
    for _ in range(50):
        clock[0]+=timedelta(seconds=1);rm.consume(engine,batch_size=32)
        if unit(engine,lambda c,s:lane._get(c,s,point)['state'])=='DONE':break
    else:pytest.fail('Actual Root did not resume capacity producer')
    answer=unit(engine,lambda c,s:frames.page(c,s,point))
    assert answer['items']==[] and answer['sampled_at']==AT+timedelta(seconds=200)
