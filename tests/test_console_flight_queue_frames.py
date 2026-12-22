"""Same-point frozen queue membership, ordering and fair Root continuation."""
from collections import defaultdict
from copy import deepcopy
from datetime import timedelta,timezone
import json
import time

import pytest
from sqlalchemy import delete,event,func,select,text,update

from app import main,console_read_models as rm,console_flight_lane_builds as builds
from app import console_flight_queue_frames as frames,console_flight_queue_inputs as inputs
from app import console_flight_queue_projection as projection
from test_console_flight_lane_builds import coherent_model,unit,complete,replace
from test_console_flight_lane_inputs import AT
from test_console_flight_queue_projection import item
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle


def payload(identity,wave,**changes):
    value=item(identity,wave,**changes)
    value.update(source_id=1,object_id=identity)
    return dict(s=1,w=wave,t=value['state'],b=value['size_bytes'],
        **rm.completion_inputs.encode(inputs.KIND,dict(value,attempts=0)),**inputs.encode(inputs.KIND,value))


@pytest.fixture
def frozen_queue(coherent_model):
    engine=coherent_model
    with engine.begin() as connection:
        frames.install(connection)
        connection.execute(delete(rm.ledger).where(rm.ledger.c.entity_type==inputs.KIND))
        connection.execute(delete(builds.membership.rows).where(builds.membership.rows.c.entity_type==inputs.KIND))
        values={(inputs.KIND,i):payload(i,w,state=s,priority_score=p,size_bytes=n,retry_at=retry)
            for i,w,s,p,n,retry in ((1,2,'AVAILABLE',9,1,None),(2,2,'READY',8,1,None),
                (3,3,'MULTIPART_RESUME',7,1,None),(4,2,'RETRY_WAIT',6,11,AT+timedelta(seconds=200)),
                (6,2,'RETRY_WAIT',5,100,AT+timedelta(seconds=201)),(7,3,'FAILED',4,100,None),
                (8,3,'TRANSFERRED',3,100,None),(9,20,'READY',100,1000,None))}
        counters=defaultdict(lambda:defaultdict(int))
        for (kind,identity),value in values.items():
            connection.execute(rm.ledger.insert().values(tenant_id='coherent',entity_type=kind,entity_id=identity,payload_json=rm.dumps(value)))
            for key,metrics in rm._contributions(kind,value).items():
                for name,number in metrics.items():counters[key][name]+=number
        builds.membership.sync(connection,rm.state(connection),values)
        for (scope,identity,dimension),metrics in counters.items():
            connection.execute(rm.cells.insert().values(tenant_id='coherent',scope_type=scope,scope_id=identity,
                dimension=dimension,metrics_json=rm.dumps(dict(metrics))))
    return engine


def basis(current):
    return dict(tenant=current['tenant_id'],generation=current['generation'],version=current['version'],configured_mbps=0,
        waves=[[2,1,'one'],[3,1,'two']],rates=[[1,.00008,'DURABLE_LANE_HISTORY']])


def start(engine):return unit(engine,lambda c,s:frames.begin(c,s,[2,3],basis(s)))


def final(engine,generation):return unit(engine,lambda c,s:frames.page(c,s,generation))


def test_frozen_queue_projects_only_due_members_and_keeps_adjacent_wave_runs(frozen_queue):
    engine=frozen_queue;generation=start(engine)
    with pytest.raises(rm.ProjectionUnavailable):final(engine,generation)
    phases=complete(engine,limit=1)
    assert phases=={'CAPTURE','CAPTURE_QUEUE','FIRST','RESOLVE','UNION','FORECAST'}
    value=final(engine,generation);runs=value['items']
    assert [p['wave_id'] for p in runs]==[2,3,2]
    assert [p['object_count'] for p in runs]==[2,1,1]
    assert [p['expected_seconds'] for p in runs]==[2,1,2]
    assert [p['bytes_transferred'] for p in runs]==[2,1,11]
    assert runs[0]['start_at']==(AT+timedelta(seconds=200)).isoformat()
    assert runs[-1]['end_at']==(AT+timedelta(seconds=205)).isoformat()
    assert len(value['wave_bounds'])==2 and value['next'] is None
    before=deepcopy(value)
    with engine.begin() as connection:connection.execute(delete(rm.ledger));connection.execute(delete(builds.membership.rows))
    assert final(engine,generation)==before


def test_copy_on_write_remains_active_during_the_queue_capture_phase(frozen_queue):
    engine=frozen_queue;generation=start(engine)
    while unit(engine,lambda c,s:builds._get(c,s,generation)['phase'])!='CAPTURE_QUEUE':
        unit(engine,lambda c,s:builds.advance(c,s,1))
    replace(engine,{(inputs.KIND,1):None,(inputs.KIND,2):payload(2,3,priority_score=200,size_bytes=999),
        (inputs.KIND,5):payload(5,2,priority_score=300,size_bytes=888),
        (inputs.KIND,10):payload(10,2,priority_score=400,size_bytes=777)})
    complete(engine,limit=2)
    runs=final(engine,generation)['items']
    assert [r['wave_id'] for r in runs]==[2,3,2] and sum(r['bytes_transferred'] for r in runs)==14


def test_unrelated_object_traffic_during_queue_capture_cannot_abort_for_a_spent_budget(frozen_queue):
    engine=frozen_queue;generation=start(engine)
    while unit(engine,lambda c,s:builds._get(c,s,generation)['phase'])!='CAPTURE_QUEUE':
        unit(engine,lambda c,s:builds.advance(c,s,8))
    def spent(connection,current):
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()-1)
        builds.observe(connection,current,{('objects',1):None},{('objects',1):None})
    unit(engine,spent)
    assert unit(engine,lambda c,s:builds._get(c,s,generation)['state'])=='BUILDING'
    complete(engine,limit=8)
    assert sum(p['bytes_transferred'] for p in final(engine,generation)['items'])==14


def test_missing_rate_or_metadata_never_falls_back_or_leaves_an_intent(frozen_queue):
    engine=frozen_queue
    def reject(connection,current):
        for field,value in (('rates',[]),('generation','b'*32),('version',current['version']+1),('waves',[[2,1,'one']])):
            invalid=dict(basis(current),**{field:value})
            with pytest.raises(ValueError):frames.begin(connection,current,[2,3],invalid)
            assert connection.execute(select(builds.jobs)).first() is None
        connection.execute(delete(rm.cells).where(rm.cells.c.dimension==inputs.DIMENSION))
        with pytest.raises(rm.flight_board_inputs.InputsPending):frames.begin(connection,current,[2,3],basis(current))
        assert connection.execute(select(builds.jobs)).first() is None
    unit(engine,reject)


def test_page_and_cursor_roll_back_together_after_a_forecast_output_failure(frozen_queue,monkeypatch):
    engine=frozen_queue;generation=start(engine)
    while unit(engine,lambda c,s:builds._get(c,s,generation)['phase'])!='FORECAST':
        unit(engine,lambda c,s:builds.advance(c,s,8))
    before=unit(engine,lambda c,s:builds._get(c,s,generation)['cursor'])
    original=builds._save
    def fail(*_args,**_kwargs):raise RuntimeError('response lost after output write')
    monkeypatch.setattr(builds,'_save',fail)
    with pytest.raises(RuntimeError):unit(engine,lambda c,s:builds.advance(c,s,8))
    assert unit(engine,lambda c,s:builds._get(c,s,generation)['cursor'])==before
    with engine.connect() as connection:
        assert connection.execute(select(builds.intervals).where(builds.intervals.c.kind=='FORECAST')).first() is None
    monkeypatch.setattr(builds,'_save',original);complete(engine,limit=8)
    assert final(engine,generation)['items'][-1]['end_at']==(AT+timedelta(seconds=205)).isoformat()


def test_frozen_priority_damage_and_final_gaps_cannot_be_reported_as_success(frozen_queue):
    engine=frozen_queue;generation=start(engine)
    while unit(engine,lambda c,s:builds._get(c,s,generation)['phase'])!='FORECAST':
        unit(engine,lambda c,s:builds.advance(c,s,8))
    with engine.begin() as connection:
        connection.execute(update(frames.rows).where(frames.rows.c.entity_id==1).values(priority_order=-1000))
    with pytest.raises(ValueError):unit(engine,lambda c,s:builds.advance(c,s,8))
    with engine.begin() as connection:
        connection.execute(update(frames.rows).where(frames.rows.c.entity_id==1).values(priority_order=-9))
    complete(engine,limit=8)
    with engine.begin() as connection:connection.execute(delete(builds.intervals).where(builds.intervals.c.kind=='FORECAST',builds.intervals.c.entity_id==2))
    with pytest.raises(rm.ProjectionUnavailable):final(engine,generation)


def test_lost_eligible_row_cannot_certify_an_empty_or_short_forecast(frozen_queue):
    engine=frozen_queue;generation=start(engine)
    while unit(engine,lambda c,s:builds._get(c,s,generation)['phase'])!='FORECAST':
        unit(engine,lambda c,s:builds.advance(c,s,8))
    with engine.begin() as connection:
        connection.execute(update(frames.rows).where(frames.rows.c.entity_id==1).values(projectable=False))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:builds.advance(c,s,8))
    with pytest.raises(rm.ProjectionUnavailable):final(engine,generation)


def test_final_page_is_readonly_and_never_reloads_queue_or_capacity_history(frozen_queue):
    engine=frozen_queue;generation=start(engine);complete(engine,limit=8)
    with engine.begin() as connection:
        if connection.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        def guard(_c,_cursor,sql,*_args):
            sql=' '.join(sql.lower().split())
            assert sql.startswith('select ') and not any(token in sql for token in ('count(', 'sum(', 'group by'))
            assert not any('from '+table+' ' in sql or 'join '+table+' ' in sql for table in (
                'objects','transfer_queue_items','transfer_lane_segments','runtime_lane_measurements',
                'transfer_lane_measurements','console_read_contributions','console_flight_queue_frames'))
        event.listen(connection,'before_cursor_execute',guard)
        try:assert frames.page(connection,rm.state(connection),generation)['items'][0]['object_count']==2
        finally:event.remove(connection,'before_cursor_execute',guard)


def test_queue_metadata_replay_resumes_without_resetting_other_input_cursors(frozen_queue):
    from app import console_flight_board_inputs as board
    engine=frozen_queue
    with engine.begin() as c:
        rm.facts.panel_bootstrap.create(c);rm.changes.create(c)
        c.execute(rm.facts.panel_bootstrap.insert().values(tenant_id='coherent',
            source_cursor=1,project_cursor=2,sources_done=True,projects_done=True,board_cursor=7654322,
            board_done=True,board_attempt_cursor=321,board_attempt_done=True,board_lane_cursor=456,board_lane_done=True))
        for identity in (1,3):
            raw=c.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type==inputs.KIND,rm.ledger.c.entity_id==identity))
            value=json.loads(raw);value.pop('board_queue_version');value.pop('board_queue_input')
            c.execute(update(rm.ledger).where(rm.ledger.c.entity_type==inputs.KIND,rm.ledger.c.entity_id==identity)
                .values(payload_json=rm.dumps(value)))
        board.prepare_upgrade(c,kind=inputs.KIND)
    def bounded(c,s):
        def guard(_c,_cursor,sql,*_args):
            sql=' '.join(sql.lower().split())
            assert not any('from '+table+' ' in sql or 'join '+table+' ' in sql
                for table in ('objects','transfer_queue_items','transfer_lane_segments'))
        event.listen(c,'before_cursor_execute',guard)
        try:return board.advance(c,s,1,kind=inputs.KIND)
        finally:event.remove(c,'before_cursor_execute',guard)
    assert unit(engine,bounded)==(1,False)
    with engine.connect() as c:assert c.scalar(select(rm.facts.panel_bootstrap.c.board_queue_cursor))==1
    for _ in range(12):
        used,done=unit(engine,bounded)
        assert used==1
        if done:break
    else:raise AssertionError('Queue replay did not finish')
    with engine.connect() as c:
        assert list(c.scalars(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type==inputs.KIND).order_by(rm.changes.c.entity_id)))==[1,3]
        row=c.execute(select(rm.facts.panel_bootstrap)).mappings().one()
        assert (row['board_cursor'],row['board_attempt_cursor'],row['board_lane_cursor'],row['board_queue_cursor'])==(7654322,321,456,9)
        assert row['board_done'] and row['board_attempt_done'] and row['board_lane_done'] and row['board_queue_done']
    assert unit(engine,bounded)==(1,True)


def test_forecast_suspension_keeps_the_same_queue_phase_and_cursor(frozen_queue):
    engine=frozen_queue;generation=start(engine)
    while unit(engine,lambda c,s:builds._get(c,s,generation)['phase'])!='CAPTURE_QUEUE':
        unit(engine,lambda c,s:builds.advance(c,s,8))
    unit(engine,lambda c,s:builds.advance(c,s,1))
    before=unit(engine,lambda c,s:builds._get(c,s,generation)['cursor'])
    with engine.begin() as c:c.execute(update(rm.control).values(state='SUSPENDED'))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:builds.advance(c,s,1))
    with engine.begin() as c:
        assert json.loads(c.scalar(select(builds.jobs.c.cursor_json)))==before
        assert c.scalar(select(builds.jobs.c.phase))=='CAPTURE_QUEUE'
        c.execute(update(rm.control).values(state='SHADOW'))
    complete(engine,limit=8)
    assert sum(r['bytes_transferred'] for r in final(engine,generation)['items'])==14


def test_queue_frames_cleanup_seeks_all_composite_keys_and_preserves_active_forecasts(frozen_queue):
    from app import console_generation_cleanup as gc
    engine=frozen_queue;generation=start(engine);complete(engine,limit=8)
    with engine.begin() as c:
        active=[dict(row) for row in c.execute(select(frames.rows)).mappings()]
        c.execute(frames.rows.insert(),[dict(row,tenant_id='retired',generation=g) for row in active for g in ('b'*32,'c'*32)])
    cursor=[];removed=[]
    for _ in range(50):
        with engine.begin() as c:rows,cursor=gc._page(c,gc._table(frames.rows.name),'retired',cursor,1)
        if not rows:break
        assert len(rows)==1
        removed.extend(rows)
    else:raise AssertionError('Queue cleanup did not reach EOF')
    assert len(removed)==len(active)*2
    with engine.connect() as c:
        assert c.execute(select(frames.rows).where(frames.rows.c.tenant_id=='retired')).first() is None
        assert [dict(row) for row in c.execute(select(frames.rows)).mappings()]==active
    assert sum(r['bytes_transferred'] for r in final(engine,generation)['items'])==14


def test_postgres_priority_and_membership_pages_seek_through_large_competing_ranges(pricing_postgres,record_testsuite_property):
    engine=pricing_postgres;t=frames.rows
    with engine.begin() as c:
        frames.install(c);rm.cells.create(c)
        for wave,offset,ready in ((2,0,True),(3,20000,False)):
            c.execute(text('''INSERT INTO console_flight_queue_frames
                (tenant_id,generation,entity_id,protocol,present,wave_id,projectable,priority_order,expires_unknown,
                 expires_order_at,available_unknown,available_order_at,payload_json)
                SELECT 'coherent',:generation,n+:offset,1,true,:wave,:ready,0,true,
                    TIMESTAMPTZ '1970-01-01 00:00:00+00',true,TIMESTAMPTZ '1970-01-01 00:00:00+00','{}'
                    FROM generate_series(1,20000)n'''),dict(generation='b'*32,offset=offset,wave=wave,ready=ready))
        c.execute(text('''INSERT INTO console_read_cells (tenant_id,scope_type,scope_id,dimension,metrics_json)
            SELECT 'coherent','wave',2,'attempt:'||n,:metrics FROM generate_series(1,20000)n'''),
            dict(metrics=rm.dumps(dict(objects=1))))
        c.execute(rm.cells.insert(),[dict(tenant_id='coherent',scope_type='wave',scope_id=2,dimension='queue:'+state,
            metrics_json='{"objects":1}') for state in ('AVAILABLE','READY','RETRY_WAIT')])
        c.exec_driver_sql('ANALYZE console_flight_queue_frames');c.exec_driver_sql('ANALYZE console_read_cells')
        from sqlalchemy import tuple_
        queries=[('priority',select(t.c.entity_id).where(t.c.tenant_id=='coherent',t.c.generation=='b'*32,t.c.projectable.is_(True),
            tuple_(t.c.priority_order,t.c.expires_unknown,t.c.expires_order_at,t.c.available_unknown,t.c.available_order_at,t.c.entity_id)>
                tuple_(0,True,frames.EPOCH,True,frames.EPOCH,19000)).order_by(t.c.priority_order,t.c.expires_unknown,
                    t.c.expires_order_at,t.c.available_unknown,t.c.available_order_at,t.c.entity_id).limit(8),'ix_flight_queue_priority'),
            ('membership',select(t.c.entity_id).where(t.c.tenant_id=='coherent',t.c.generation=='b'*32,t.c.wave_id==2,t.c.entity_id>19000)
                .order_by(t.c.entity_id).limit(8),'ix_flight_queue_wave'),
            ('counts',select(func.substr(rm.cells.c.dimension,1,97),func.substr(rm.cells.c.metrics_json,1,inputs.MAX_PACKET+1))
                .where(rm.cells.c.tenant_id=='coherent',rm.cells.c.scope_type=='wave',rm.cells.c.scope_id==2,
                    rm.cells.c.dimension>='queue',rm.cells.c.dimension<'queuf').order_by(rm.cells.c.dimension).limit(65),
                'console_read_cells_pkey')]
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        for name,query,index in queries:
            sql=str(query.compile(dialect=c.dialect,compile_kwargs={'literal_binds':True}))
            plan=c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            assert any(n.get('Index Name')==index for n in nodes(plan)),(name,plan)
            assert not any(n['Node Type'] in ('Seq Scan','Sort','Incremental Sort') or n.get('Rows Removed by Filter',0) for n in nodes(plan)),(name,plan)
            assert sum(plan.get(key,0) for key in ('Shared Hit Blocks','Shared Read Blocks'))<64,(name,plan)
            record_testsuite_property('flight_queue_'+name,json.dumps(plan,sort_keys=True))


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
@pytest.mark.parametrize('automatic',[False,True])
def test_real_root_forecast_matches_original_with_frozen_explicit_capacity_basis(request,backend,monkeypatch,automatic):
    engine,factory,project,source=request.getfixturevalue(backend)
    with factory() as session:
        other=main.Source(name='queue-other',s3_bucket='dummy',destination_bucket='dummy',aws_region='us-east-1',migration_project_id=project)
        session.add(other);session.flush()
        waves=[main.Wave(source_id=other.id if n==2 else source,name='ready-'+str(n),planner_mode='DYNAMIC',status='RESTORED',
            max_bytes=100,restore_days=3,restore_tier='BULK') for n in range(3)]
        session.add_all(waves);session.flush();values=[]
        session.add(main.RuntimeLaneMeasurement(observed_at=AT,aggregate_mbps=.00008,active_workers=1))
        for n,(w,state,size) in enumerate(((0,'AVAILABLE',1),(0,'READY',1),(2,'MULTIPART_RESUME',1),(1,'RETRY_WAIT',11),
                (0,'RETRY_WAIT',100),(1,'FAILED',100))):
            obj=main.ObjectRecord(source_id=waves[w].source_id,wave_id=waves[w].id,object_key='ready-'+str(n),size_bytes=size,state='RESTORED')
            session.add(obj);session.flush()
            queued=main.TransferQueueItem(source_id=waves[w].source_id,wave_id=waves[w].id,object_id=obj.id,size_bytes=size,state=state,
                priority_score=100-n,available_at=AT,retry_at=AT+timedelta(seconds=201 if n==4 else 200) if state=='RETRY_WAIT' else None,
                restore_expires_at=AT+timedelta(days=3) if n%2 else None)
            session.add(queued);session.flush();values.append(queued.id)
        session.commit();wave_ids=[w.id for w in waves];description=[[w.id,w.source_id,w.name] for w in waves];sources=[source,other.id]
    settle(engine);now=AT+timedelta(seconds=200)
    monkeypatch.setattr(rm,'now',lambda:now);monkeypatch.setattr(main,'utcnow',lambda:now)
    with factory() as session:
        original=main.flight_board(source_id=None,run_id=None,project_id=project,session=session)
        settings=main.runtime_settings(session)
        rates=[[s,main.hierarchical_lane_capacity_profile(session,s,settings.max_throughput_mbps)['effective_mbps'],
            'RUNTIME_LANE_MEASUREMENTS'] for s in sources]
        configured=settings.max_throughput_mbps
    def admit(connection,current):
        if automatic:
            return frames.begin_runtime(connection,current,wave_ids,waves=description,configured_mbps=configured)
        frozen=dict(tenant=current['tenant_id'],generation=current['generation'],version=current['version'],
            configured_mbps=configured,waves=description,rates=rates)
        return frames.begin(connection,current,wave_ids,frozen)
    generation=unit(engine,admit)
    with factory() as session:
        session.get(main.TransferQueueItem,values[0]).priority_score=999
        session.get(main.TransferQueueItem,values[1]).state='FAILED'
        session.get(main.TransferQueueItem,values[-1]).state='READY'
        session.add(main.RuntimeLaneMeasurement(observed_at=now,aggregate_mbps=900,active_workers=5))
        session.commit()
    if automatic:
        # A durable dependency wait is deliberately due in a future second.
        # Advance the test clock, not the frozen point, as a real Root would.
        clock=[now]
        monkeypatch.setattr(rm,'now',lambda:clock[0])
        for _ in range(200):
            clock[0]+=timedelta(seconds=1);rm.consume(engine,batch_size=32)
            if unit(engine,lambda c,s:builds._get(c,s,generation)['state'])=='DONE':break
        else:pytest.fail('Automatic same-point queue did not complete')
    else:settle(engine)
    result=unit(engine,lambda c,s:frames.page(c,s,generation))['items']
    result.sort(key=lambda p:(p['start_at'],p['end_at'],p['planned']))
    from fastapi.encoders import jsonable_encoder
    expected=jsonable_encoder([p for p in original['transfer_lane']['phases'] if p['planned']])
    if engine.dialect.name=='sqlite':
        for p in expected:
            if p['nearest_expiry_at'] is not None:p['nearest_expiry_at']=main.datetime.fromisoformat(p['nearest_expiry_at']).replace(tzinfo=timezone.utc).isoformat()
    assert result==expected
    if automatic:
        from app import console_flight_retention as gc
        # A new lane format is not adopted by an older immutable GC decoder.
        # Until its own retirement contract exists, keep the bounded private
        # namespace protected instead of enqueueing a destructive intent.
        with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,generation))
        with engine.connect() as c:assert not c.execute(select(gc.retired).where(gc.retired.c.generation==generation)).first()
