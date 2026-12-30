"""One observed/idle point, full-source queues, foreign links, bounded Root."""
from copy import deepcopy
from datetime import timedelta
import json

import pytest
from sqlalchemy import delete,event,select,update

from app import console_read_models as rm,console_flight_idle_builds as idle
from app import console_flight_queue_frames as queue_frames
from app import console_completion_geometry as geometry
from test_console_flight_queue_frames import frozen_queue,coherent_model,payload,basis
from test_console_flight_lane_builds import unit,segment,AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from app import main


def decision(identity,start,source_id=1,**changes):
    raw=dict(source_id=source_id,wave_id=None,started_at=AT+timedelta(seconds=start),worker_target=1,
        observed_lane_mbps=0.,observed_per_raiju_mbps=0.,host_capacity_factor=1.,marginal_gain_mbps=0.,
        completion_throttle_retry=False,completion_marginal_gain=False)
    raw.update(changes)
    return dict(s=source_id,w=None,**rm.completion_inputs.encode(idle.BATCH,raw))


def link(identity,value,generation=idle.links.LIVE):
    if value is None:return None
    p=rm.completion_inputs.packet(idle.SEGMENT,value)
    return dict(tenant_id='coherent',generation=generation,segment_id=identity,protocol=1,present=True,valid=True,
        queue_id=p['queue_item_id'],started_at=idle.lane.timestamp(p['started_at']),root_generation=None,ceiling_id=None)


@pytest.fixture
def model(frozen_queue):
    engine=frozen_queue
    with engine.begin() as c:
        for metadata in (idle.metadata,idle.contexts.metadata,idle.frames.metadata,idle.links.metadata,geometry.metadata,idle.source.metadata):
            metadata.create_all(c)
        c.execute(rm.ledger.insert().values(tenant_id='coherent',entity_type='sources',entity_id=1,payload_json='{}'))
        for kind in geometry.KINDS:
            c.execute(geometry.replays.insert().values(tenant_id='coherent',entity_type=kind,protocol=geometry.REPLAY_VERSION,
                root_generation='a'*32,cursor_id=12,ceiling_id=12,enumerated=True,done=True,waiting_json='[]'))
        c.execute(idle.links.replays.insert().values(tenant_id='coherent',protocol=1,root_generation='a'*32,
            cursor_id=12,ceiling_id=12,done=True))
        changes={(idle.SEGMENT,1):segment(2,1,0,1,10),(idle.SEGMENT,2):segment(3,2,4,5,20),
            (idle.SEGMENT,4):segment(2,2,8,9,40),(idle.SEGMENT,9):segment(2,1,12,13,30)}
        foreign=segment(20,9,20,None,0);foreign['s']=2;foreign['completion_input']['source_id']=2
        changes[idle.SEGMENT,12]=foreign
        changes.update({(idle.QUEUE,1):payload(1,2,available_at=AT+timedelta(seconds=100)),
            (idle.QUEUE,2):payload(2,2,available_at=AT+timedelta(seconds=100)),
            (idle.QUEUE,7):payload(7,3,available_at=AT-timedelta(seconds=3)),
            (idle.QUEUE,9):payload(9,20,state='PAUSED')})
        changes.update({(idle.BATCH,10):decision(10,4,worker_target=0,completion_throttle_retry=True),
            (idle.BATCH,11):decision(11,8,completion_throttle_retry=True),
            (idle.BATCH,12):decision(12,12,host_capacity_factor=.5),
            (idle.BATCH,99):decision(99,-20,source_id=2)})
        for (kind,identity),value in changes.items():
            rm._upsert(c,rm.ledger,dict(tenant_id='coherent',entity_type=kind,entity_id=identity,payload_json=rm.dumps(value)),
                ('tenant_id','entity_type','entity_id'),('payload_json',))
        idle.membership.sync(c,rm.state(c),changes)
        for identity,raw in c.execute(select(rm.ledger.c.entity_id,rm.ledger.c.payload_json).where(rm.ledger.c.entity_type==idle.SEGMENT)):
            value=json.loads(raw);c.execute(idle.links.rows.insert().values(**link(identity,value)))
        c.execute(rm.cells.insert().values(tenant_id='coherent',scope_type='source',scope_id=1,
            dimension='report:'+idle.BATCH,metrics_json='{"objects":3}'))
    return engine


def start(engine,waves=(2,3)):
    return unit(engine,lambda c,s:idle.begin(c,s,1,list(waves)))


def finish(engine,generation,limit=1):
    phases=set()
    for _ in range(250):
        def advance(c,current):
            job=idle._get(c,current,generation);phases.add(job['phase'])
            if job['state']=='DONE':return True
            used,_=idle.lane.advance(c,current,limit)
            assert 1<=used<=limit
            used,_=idle.advance(c,current,limit)
            assert 1<=used<=limit
            return False
        if unit(engine,advance):return phases
    raise AssertionError('Idle companion did not make finite progress')


def result(engine,generation):
    return unit(engine,lambda c,s:idle.result(c,s,generation))


EXPECTED=dict(initial_restore_wait_seconds=3,awaiting_restore_seconds=0,dispatch_or_lease_seconds=0,
    worker_unavailable_seconds=3,throttle_retry_seconds=3,capacity_limited_seconds=3,unknown_seconds=0)


@pytest.mark.parametrize('finish_lane', [False, True])
def test_replacing_stale_scope_releases_its_private_companion(model, monkeypatch, finish_lane):
    from app import console_flight_scope_builds as scopes, console_flight_scope_labels as labels
    members = [dict(wave_id=i, source_id=1) for i in (2, 3)]
    monkeypatch.setattr(scopes, '_members', lambda *a, **kw: (members, False))
    monkeypatch.setattr(scopes, '_lane_basis', lambda c, s, j: (basis(s), rm.dumps(basis(s))))

    def prepare(c, s):
        owner = scopes.begin(c, s)['generation']
        c.execute(update(scopes.member_rows).where(scopes.member_rows.c.generation == owner)
                  .values(execution_id='b'*32, state='READY', phase='DONE'))
        c.execute(update(scopes.source_rows).where(scopes.source_rows.c.generation == owner)
                  .values(capacity_generation='c'*32, state='READY', phase='DONE',
                          configured_mbps=0., effective_mbps=.00008,
                          basis='DURABLE_LANE_HISTORY', sampled_at=AT))
        c.execute(update(scopes.builds).where(scopes.builds.c.generation == owner).values(phase='LANE'))
        step = scopes.lane_turn(c, s, owner, 8)
        assert step['phase'] == 'LANE_STARTED'
        return owner, step['lane_generation']

    with model.begin() as c:
        labels.install(c)
        scopes.install(c)
    owner, lane_id = unit(model, prepare)
    child = idle.attached_generation(lane_id, 1)
    if finish_lane:
        for _ in range(100):
            if unit(model, lambda c, s: idle.lane.advance(c, s, 8))[1]:
                break
        else:
            pytest.fail('lane did not finish')
    with model.begin() as c:
        c.execute(update(rm.control).values(version=11))
    def foreign_child(c, s):
        c.execute(update(idle.jobs).where(idle.jobs.c.generation == child).values(source_id=2))
        scopes.begin(c, s)

    with pytest.raises(scopes.raw.Unavailable, match='OWNERSHIP_CONFLICT'):
        unit(model, foreign_child)

    def interrupt(c, s):
        scopes.begin(c, s)
        assert idle.attached_admission_available(c, s)
        raise InterruptedError

    with pytest.raises(InterruptedError):
        unit(model, interrupt)
    assert unit(model, lambda c, s: scopes.current(c, s)['generation']) == owner
    assert not unit(model, idle.attached_admission_available)
    new_owner, new_lane = unit(model, prepare)
    assert new_owner != owner and new_lane != lane_id
    assert unit(model, lambda c, s: idle._get(c, s, child)['state']) == 'ABORTED'
    assert unit(model, lambda c, s: idle.lane._get(c, s, lane_id)['state']) == (
        'DONE' if finish_lane else 'ABORTED')
    assert unit(model, lambda c, s: scopes.worker_turn(c, s, owner, 8))['phase'] == 'INACTIVE'


def test_attached_idle_selection_rotates_by_persisted_turn():
    candidates=[dict(protocol=idle.ATTACHED_VERSION,generation=value,
                     control=dict(turn=0)) for value in ('a'*32,'b'*32)]
    first=idle._select_active(candidates)
    assert first['generation']=='a'*32
    first['control']['turn']+=1
    assert idle._select_active(candidates)['generation']=='b'*32
    candidates[1]['control']['turn']+=1
    assert idle._select_active(candidates)['generation']=='a'*32
    with pytest.raises(ValueError,match='cannot share'):
        idle._select_active([candidates[0],dict(protocol=idle.VERSION,
                                                generation='c'*32,
                                                control={})])


def test_attached_admission_waits_for_existing_idle_work(model):
    assert unit(model,lambda connection,current:
                idle.attached_admission_available(connection,current)) is True
    generation=start(model)
    assert unit(model,lambda connection,current:
                idle.attached_admission_available(connection,current)) is False
    finish(model,generation,limit=8)
    assert unit(model,lambda connection,current:
                idle.attached_admission_available(connection,current)) is True


def test_attached_idle_companion_reuses_the_exact_shared_forecast_lane(model):
    def begin(connection,current):
        lane_generation=queue_frames.begin(connection,current,[2,3],basis(current))
        attached=idle.begin_attached(connection,current,lane_generation)
        return lane_generation,attached
    lane_generation,attached=unit(model,begin)
    generation=attached[1]
    assert generation==idle.attached_generation(lane_generation,1)
    assert generation!=lane_generation
    phases=set()
    for _ in range(300):
        def advance(connection,current):
            parent=idle.lane._get(connection,current,lane_generation)
            if parent['state']!='DONE':
                idle.lane.advance(connection,current,8)
            job=idle._get(connection,current,generation);phases.add(job['phase'])
            if job['state']!='DONE':idle.advance(connection,current,8)
            return (idle.lane._get(connection,current,lane_generation)['state']=='DONE'
                    and idle._get(connection,current,generation)['state']=='DONE')
        if unit(model,advance):break
    else:raise AssertionError('Attached idle companion did not finish')
    assert phases>={'CAPTURE_QUEUES','CAPTURE_BATCHES','CAPTURE_LINKS',
                    'PREFIX','WAIT_LANE','WINDOWS'}
    values=unit(model,lambda c,s:idle.attached_results(c,s,lane_generation))
    assert len(values)==1
    assert values[0]['idle_breakdown']==EXPECTED
    assert values[0]['source_version']==10 and values[0]['source_id']==1
    assert values[0]['sampled_at']==idle.lane.timestamp(unit(
        model,lambda c,s:idle.lane._get(c,s,lane_generation)['sampled_at']))


@pytest.mark.parametrize('limit',[1,8])
def test_exact_idle_companion_resumes_all_phases_with_foreign_paused_unselected_work(model,limit):
    generation=start(model)
    with pytest.raises(rm.ProjectionUnavailable):result(model,generation)
    phases=finish(model,generation,limit)
    assert phases>={'CAPTURE_QUEUES','CAPTURE_BATCHES','CAPTURE_LINKS','PREFIX','WAIT_LANE','WINDOWS','DONE'}
    value=result(model,generation)
    assert value['idle_breakdown']==EXPECTED and value['source_id']==1 and value['source_version']==10
    with model.begin() as c:
        assert c.execute(select(idle.contexts.jobs)).first() is None
        assert c.execute(select(idle.frames.frames)).first() is None
        c.execute(delete(rm.ledger));c.execute(delete(idle.contexts.copies));c.execute(delete(idle.frames.copies))
        c.execute(delete(idle.links.rows));c.execute(delete(idle.source.queues))
    assert result(model,generation)==value


def replace(engine,changes):
    def mutate(c,current):
        old={(kind,identity):raw for kind,identity,raw in c.execute(select(
            rm.ledger.c.entity_type,rm.ledger.c.entity_id,rm.ledger.c.payload_json)
            .where(rm.entity_predicate(rm.ledger,changes)))}
        idle.lane.observe(c,current,changes,old);idle.observe(c,current,changes,old)
        for (kind,identity),value in changes.items():
            key=dict(tenant_id='coherent',entity_type=kind,entity_id=identity)
            if value is None:c.execute(delete(rm.ledger).where(*(rm.ledger.c[k]==v for k,v in key.items())))
            else:rm._upsert(c,rm.ledger,dict(key,payload_json=rm.dumps(value)),tuple(key),('payload_json',))
            if kind==idle.SEGMENT:
                c.execute(delete(idle.links.rows).where(*idle.links._key(current,idle.links.LIVE),idle.links.rows.c.segment_id==identity))
                if value:c.execute(idle.links.rows.insert().values(**link(identity,value)))
        idle.membership.sync(c,current,changes)
    unit(engine,mutate)


def test_cow_keeps_deleted_queues_moved_links_decisions_and_low_id_insertions_at_one_point(model):
    generation=start(model)
    replace(model,{(idle.QUEUE,7):None,(idle.QUEUE,5):payload(5,2,available_at=AT-timedelta(days=9)),
        (idle.QUEUE,10):payload(10,2,available_at=AT-timedelta(days=9)),
        (idle.BATCH,10):None,(idle.BATCH,11):decision(11,8,worker_target=0),
        (idle.BATCH,99):decision(99,-100), (idle.SEGMENT,12):segment(20,999,-100,None,0),
        (idle.SEGMENT,2):segment(3,2,4,999,20)})
    finish(model,generation)
    assert result(model,generation)['idle_breakdown']==EXPECTED


def test_expired_input_capture_aborts_only_idle_before_ordinary_metadata_replacement(model):
    generation=start(model)
    def expired(c,current):
        c.info['console_projection_budget']=(c.get_transaction(),0)
        idle.observe(c,current,{(idle.BATCH,10):None},{})
        c.execute(delete(rm.ledger).where(rm.ledger.c.entity_type==idle.BATCH,rm.ledger.c.entity_id==10))
    unit(model,expired)
    with model.connect() as c:
        assert c.scalar(select(idle.jobs.c.state))=='ABORTED'
        assert c.scalar(select(idle.lane.jobs.c.state))=='BUILDING'
        assert c.execute(select(rm.ledger).where(rm.ledger.c.entity_type==idle.BATCH,rm.ledger.c.entity_id==10)).first() is None
    with pytest.raises(rm.ProjectionUnavailable):result(model,generation)


def test_capture_writes_and_progress_rollback_together_if_caller_catches_failure(model,monkeypatch):
    generation=start(model)
    before=unit(model,lambda c,s:deepcopy(idle._get(c,s,generation)))
    original=idle._save
    def fail(*_args,**_kwargs):raise RuntimeError('lost response after capture write')
    monkeypatch.setattr(idle,'_save',fail)
    def attempt(c,current):
        with pytest.raises(RuntimeError):idle.advance(c,current,1)
        assert idle._get(c,current,generation)==before
        assert c.execute(select(idle.source.queues)).first() is None
    unit(model,attempt)
    monkeypatch.setattr(idle,'_save',original);finish(model,generation)
    assert result(model,generation)['idle_breakdown']==EXPECTED


def test_pausing_preserves_the_same_generation_and_readonly_done_reads_no_input_history(model):
    generation=start(model);unit(model,lambda c,s:idle.advance(c,s,1))
    before=unit(model,lambda c,s:idle._get(c,s,generation)['control_json'])
    with model.begin() as c:c.execute(update(rm.control).values(state='SUSPENDED'))
    with pytest.raises(rm.ProjectionUnavailable):unit(model,lambda c,s:idle.advance(c,s,1))
    with model.begin() as c:
        assert c.scalar(select(idle.jobs.c.control_json))==before
        c.execute(update(rm.control).values(state='SHADOW'))
    finish(model,generation)
    def read(c,current):
        if c.dialect.name=='postgresql':c.exec_driver_sql('SET TRANSACTION READ ONLY')
        def guard(_c,_cursor,sql,*_args):
            sql=' '.join(sql.lower().split())
            if sql == "select 1 from sqlite_master where type='table' and name=? limit 1":
                assert _args[0][0] in ('console_flight_points_retired','raijin_schema_revisions')
                return
            assert sql.startswith('select ') and not any(x in sql for x in ('count(', 'sum(', 'group by'))
            assert ('from console_read_control' in sql or 'from console_flight_idle_builds' in sql
                    or ('from console_flight_points_retired' in sql and 'where ' in sql
                        and 'console_flight_points_retired.generation =' in sql))
        event.listen(c,'before_cursor_execute',guard)
        try:return idle.result(c,current,generation)
        finally:event.remove(c,'before_cursor_execute',guard)
    assert unit(model,read)['idle_breakdown']==EXPECTED


def test_missing_capture_member_is_not_silently_treated_as_zero(model):
    generation=start(model)
    # Simulate a lost first-image without invoking operational COW. The frozen
    # source counter must reject the shortened membership at EOF.
    with model.begin() as c:
        c.execute(delete(idle.membership.rows).where(idle.membership.rows.c.entity_type==idle.QUEUE,
            idle.membership.rows.c.entity_id==7))
    with pytest.raises(ValueError,match='membership incomplete'):finish(model,generation)
    with pytest.raises(rm.ProjectionUnavailable):result(model,generation)


def test_missing_observed_window_is_rejected_before_publishing_idle(model):
    generation=start(model)
    for _ in range(200):
        if unit(model,lambda c,s:idle._get(c,s,generation)['phase'])=='WINDOWS':break
        unit(model,lambda c,s:idle.lane.advance(c,s,8))
        unit(model,lambda c,s:idle.advance(c,s,8))
    else:raise AssertionError('Idle never reached observed windows')
    with model.begin() as c:
        c.execute(delete(idle.lane.intervals).where(idle.lane.intervals.c.generation==generation,
            idle.lane.intervals.c.kind=='MERGED',idle.lane.intervals.c.entity_id==2))
    with pytest.raises(ValueError,match='not contiguous'):unit(model,lambda c,s:idle.advance(c,s,8))
    with pytest.raises(rm.ProjectionUnavailable):result(model,generation)


def test_unknown_protocol_and_unrelated_object_traffic_preserve_private_work(model):
    generation=start(model)
    before=unit(model,lambda c,s:idle._get(c,s,generation)['control_json'])
    def unrelated(c,current):
        c.info['console_projection_budget']=(c.get_transaction(),0)
        idle.observe(c,current,{('objects',123):None},{})
    unit(model,unrelated)
    with model.begin() as c:
        assert c.scalar(select(idle.jobs.c.control_json))==before
        assert c.scalar(select(idle.jobs.c.state))=='CAPTURING'
        c.execute(update(idle.jobs).values(protocol=999))
    unit(model,lambda c,s:idle.observe(c,s,{(idle.BATCH,10):None},{}))
    with pytest.raises(ValueError,match='Unknown idle work'):unit(model,lambda c,s:idle.advance(c,s,8))
    with model.connect() as c:
        assert c.scalar(select(idle.jobs.c.protocol))==999
        assert c.scalar(select(idle.jobs.c.control_json))==before


def test_cross_source_admission_rolls_back_parent_and_intents(model):
    with model.begin() as c:
        c.execute(update(rm.facts.facts).where(rm.facts.facts.c.entity_type=='waves',rm.facts.facts.c.entity_id==3)
            .values(source_id=2))
        raw=json.loads(c.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_id==3)))
        raw['source_id']=2
        c.execute(update(rm.snapshots).where(rm.snapshots.c.scope_id==3).values(payload_json=rm.dumps(raw)))
        before=list(c.execute(select(rm.facts.panel_jobs)))
    with pytest.raises(ValueError,match='exactly one selected source'):start(model)
    with model.connect() as c:
        assert c.execute(select(idle.jobs)).first() is None
        assert c.execute(select(idle.lane.jobs)).first() is None
        assert list(c.execute(select(rm.facts.panel_jobs)))==before


def test_cow_stays_active_while_global_dependencies_are_being_captured(model):
    generation=start(model)
    for _ in range(100):
        if unit(model,lambda c,s:idle._get(c,s,generation)['phase'])=='CAPTURE_LINKS':break
        unit(model,lambda c,s:idle.advance(c,s,1))
    else:raise AssertionError('Idle never reached reverse dependencies')
    unit(model,lambda c,s:idle.advance(c,s,1))
    assert unit(model,lambda c,s:idle._get(c,s,generation)['state'])=='CAPTURING'
    replace(model,{(idle.SEGMENT,12):segment(20,999,-100,None,0),
        (idle.SEGMENT,1):segment(2,1,0,999,10),(idle.QUEUE,7):None,(idle.BATCH,10):None})
    finish(model,generation)
    assert result(model,generation)['idle_breakdown']==EXPECTED


def test_empty_observed_selection_does_not_capture_source_history(model):
    with model.begin() as c:
        for wave in (2,3):
            raw=json.loads(c.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_id==wave)))
            raw['lane_candidates']['segments']=0
            c.execute(update(rm.snapshots).where(rm.snapshots.c.scope_id==wave).values(payload_json=rm.dumps(raw)))
        c.execute(delete(rm.cells).where(rm.cells.c.scope_type=='wave',rm.cells.c.dimension==idle.lane.lane.EXPIRY_DIMENSION))
        c.execute(delete(idle.membership.rows).where(idle.membership.rows.c.entity_type==idle.SEGMENT))
        c.execute(delete(idle.links.replays))
    generation=start(model)
    with pytest.raises(rm.ProjectionUnavailable):result(model,generation)
    finish(model,generation)
    assert result(model,generation)['idle_breakdown']==dict.fromkeys(EXPECTED,0)
    with model.connect() as c:
        assert c.execute(select(idle.source.queues)).first() is None
        assert c.execute(select(idle.contexts.copies)).first() is None


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_actual_root_captures_idle_at_original_point_before_concurrent_mutations(request,backend,monkeypatch):
    engine,factory,project,source_id=request.getfixturevalue(backend)
    now=AT+timedelta(seconds=200)
    monkeypatch.setattr(rm,'now',lambda:now);monkeypatch.setattr(main,'utcnow',lambda:now)
    with factory() as session:
        other=main.Source(name='idle-foreign',s3_bucket='foreign',aws_region='sa-east-1',
            destination_bucket='foreign',migration_project_id=project,status='DISCOVERED')
        session.add(other);session.flush()
        waves=[main.Wave(source_id=owner,name='idle-'+str(n),planner_mode='DYNAMIC',status='TRANSFERRING',
            max_bytes=100,restore_days=3,restore_tier='BULK') for n,owner in enumerate((source_id,other.id))]
        session.add_all(waves);session.flush()
        objects=[main.ObjectRecord(source_id=source_id,wave_id=waves[0].id,object_key='idle-'+str(n),
            size_bytes=10,state='RESTORED') for n in range(2)]
        session.add_all(objects);session.flush()
        queues=[main.TransferQueueItem(source_id=source_id,wave_id=waves[0].id,object_id=obj.id,size_bytes=10,
            state='TRANSFERRED' if n==0 else 'PAUSED',available_at=AT+timedelta(seconds=100 if n==0 else -3))
            for n,obj in enumerate(objects)]
        session.add_all(queues);session.flush()
        segments=[main.TransferLaneSegment(source_id=source_id,wave_id=waves[0].id,queue_item_id=queues[0].id,
            started_at=AT+timedelta(seconds=start),completed_at=AT+timedelta(seconds=start+1),bytes_transferred=10)
            for start in (0,4,8,12)]
        foreign=main.TransferLaneSegment(source_id=other.id,wave_id=waves[1].id,queue_item_id=queues[1].id,
            started_at=AT+timedelta(seconds=20),bytes_transferred=0)
        batches=[main.TransferDispatchBatch(source_id=source_id,started_at=AT+timedelta(seconds=start),
            worker_target=workers,reason=reason,host_capacity_factor=factor)
            for start,workers,reason,factor in ((4,0,'retry',1),(8,1,'retry',1),(12,1,'guard',.5))]
        session.add_all(segments+[foreign]+batches);session.commit()
        wave_id=waves[0].id;queue_id=queues[1].id;foreign_id=foreign.id;batch_id=batches[0].id;segment_id=segments[1].id
    settle(engine)
    # This producer deliberately requires the explicitly prepared geometry
    # coverage. A normal bootstrap does not silently certify an old journal.
    for kind in geometry.KINDS:
        unit(engine,lambda c,s:geometry.request_replay(c,s,kind,limit=8))
    settle(engine)
    assert unit(engine,lambda c,s:idle.links.ready(c,s))
    with factory() as session:
        original=main.flight_board(source_id=source_id,run_id=None,project_id=None,session=session)
    expected=original['transfer_lane']['idle_breakdown']
    assert expected==EXPECTED
    generation=unit(engine,lambda c,s:idle.begin(c,s,source_id,[wave_id]))
    with factory() as session:
        session.get(main.TransferQueueItem,queue_id).available_at=now+timedelta(days=9)
        session.delete(session.get(main.TransferDispatchBatch,batch_id))
        session.get(main.TransferLaneSegment,foreign_id).started_at=AT-timedelta(days=9)
        session.get(main.TransferLaneSegment,segment_id).completed_at=now
        session.commit()
    settle(engine)
    answer=result(engine,generation)
    assert answer['idle_breakdown']==expected and answer['sampled_at']==now
    with engine.connect() as c:
        assert c.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==idle.FAMILY)).first() is None
        assert c.scalar(select(idle.jobs.c.state).where(idle.jobs.c.generation==generation))=='DONE'
