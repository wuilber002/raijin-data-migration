"""Coherent observed lanes, including changes between committed Root units."""
from copy import deepcopy
from datetime import timedelta
import json
import time

import pytest
from sqlalchemy import create_engine, delete, event, func, select, text, update

from app import console_read_models as rm, console_flight_board_inputs as board
from app import console_flight_lane_builds as build, console_flight_lane_inputs as lane
from app import console_completion_membership as membership
from test_console_flight_lane_inputs import AT
from test_console_flight_lane_windows import queue, obj
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from app import main


def segment(wave,queue_id,start,end,size):
    row=dict(source_id=1,wave_id=wave,queue_item_id=queue_id,started_at=AT+timedelta(seconds=start),
        completed_at=AT+timedelta(seconds=end) if end is not None else None,bytes_transferred=size,
        nearest_expiry_at=AT+timedelta(seconds=1000))
    return dict(s=1,w=wave,**rm.completion_inputs.encode(lane.KIND,row),**lane.encode(lane.KIND,row))


def packet(kind,value):
    return dict(value,s=value['completion_input']['source_id'],w=value['completion_input']['wave_id'])


# The board credits only the last positive segment by (started_at, id):
# queue 1 uses segment 9, not segment 2; queue 2 uses segment 4.
COHERENT_BYTES = 30 + 40


@pytest.fixture(params=['sqlite','postgres'])
def coherent_model(request,monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    monkeypatch.setattr(rm,'now',lambda:AT+timedelta(seconds=200))
    with engine.begin() as connection:
        for table in (rm.control,rm.ledger,rm.cells,rm.snapshots,rm.facts.facts,rm.facts.panel_jobs,
                rm.scopes.activation,rm.scopes.members):table.create(connection)
        membership.metadata.create_all(connection);build.install(connection)
        connection.execute(rm.control.insert().values(id=1,tenant_id='coherent',capture_enabled=True,
            baseline_complete=True,state='SHADOW',generation='a'*32,version=10,updated_at=AT))
        connection.execute(membership.replays.insert(),[dict(tenant_id='coherent',entity_type=kind,protocol=1,
            root_generation='a'*32,cursor_id=0,ceiling_id=0,done=True) for kind in membership.KINDS])
        values={(lane.KIND,1):segment(2,1,0,0,10),(lane.KIND,2):segment(3,1,1,2,20),
            (lane.KIND,3):segment(3,99,-10,400,1000),(lane.KIND,4):segment(2,2,20,None,40),
            (lane.KIND,9):segment(2,1,100,110,30),
            ('transfer_queue_items',1):packet('transfer_queue_items',queue(object_id=1)),
            ('transfer_queue_items',2):packet('transfer_queue_items',queue(object_id=999)),
            ('objects',1):packet('objects',obj(elapsed=3.25))}
        for (kind,identity),value in values.items():
            connection.execute(rm.ledger.insert().values(tenant_id='coherent',entity_type=kind,entity_id=identity,
                payload_json=rm.dumps(value)))
        membership.sync(connection,rm.state(connection),values)
        for wave,count in ((2,3),(3,2)):
            connection.execute(rm.cells.insert().values(tenant_id='coherent',scope_type='wave',scope_id=wave,
                dimension=lane.EXPIRY_DIMENSION,metrics_json=rm.dumps(dict(objects=count))))
            connection.execute(rm.facts.facts.insert().values(tenant_id='coherent',entity_type='waves',entity_id=wave,
                source_id=1,wave_id=None,state='TRANSFERRING',attempted=False,pending=False,scheduled=False,expiry_accounted=True))
            value=dict(protocol=board.VERSION,wave_id=wave,source_id=1,
                object_times=dict(transfer_completed_at=(AT+timedelta(seconds=150)).isoformat() if wave==2 else None),
                restore_attempt_count=0,lane_candidates=dict(segments=count))
            connection.execute(rm.snapshots.insert().values(tenant_id='coherent',scope_type=board.SCOPE,scope_id=wave,
                contract_version=rm.CONTRACT_VERSION,generation='a'*32,version=10,payload_json=rm.dumps(value),computed_at=AT))
    yield engine
    if request.param=='sqlite':engine.dispose()


def unit(engine,fn,*,seconds=30):
    # Functional tests constrain work by row count, not runner speed.
    # Deadline tests explicitly install an expired transaction budget.
    with rm.projection_transaction(engine) as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+seconds)
        return fn(connection,rm.state(connection))


def start(engine,waves=(2,3)):
    return unit(engine,lambda c,s:build.begin(c,s,list(waves)))


def complete(engine,*,limit=1):
    phases=set()
    for _ in range(100):
        def step(connection,current):
            row=connection.execute(select(build.heads.c.generation)).scalar_one()
            if row:phases.add(build._get(connection,current,row)['phase'])
            return build.advance(connection,current,limit)
        used,done=unit(engine,step)
        assert 1<=used<=limit
        if done:return phases
    raise AssertionError('Bounded lane did not make finite progress')


def final(engine,generation):
    return unit(engine,lambda c,s:build.page(c,s,generation))


def test_expiry_packet_is_independent_of_object_or_lane_coverage_protocol():
    value=segment(2,1,0,None,1)
    assert lane.known(value) and lane.expiry_known(value)
    assert lane.expiry(value)==AT+timedelta(seconds=1000)
    assert board.OBJECT_VERSION==board.ATTEMPT_VERSION==lane.VERSION==1
    for raw in (None,True,False,0,2,'1'):
        with pytest.raises(ValueError):lane.expiry(dict(value,board_lane_expiry_version=raw))
    assert lane.expiry(lane.encode(lane.KIND,dict(nearest_expiry_at=None))) is None
    for raw in (True,'invalid',10):
        with pytest.raises(ValueError):lane.expiry(lane.encode(lane.KIND,dict(nearest_expiry_at=raw)))
    assert not lane.expiry_known(lane.encode('objects',{}))
    assert lane.contributions(value)[('wave',2,lane.EXPIRY_DIMENSION)]==dict(objects=1)
    bad=dict(value,board_lane_expiry=None)
    assert lane.contributions(bad)[('wave',2,lane.EXPIRY_DIMENSION)]==dict(objects=1,invalid_objects=1)


def test_coherent_build_resumes_all_phases_and_only_exposes_final_windows(coherent_model):
    engine=coherent_model;generation=start(engine)
    with pytest.raises(rm.ProjectionUnavailable):final(engine,generation)
    assert complete(engine)=={'CAPTURE','FIRST','RESOLVE','UNION'}
    value=final(engine,generation)
    assert value['next'] is None and value['sampled_at']==AT+timedelta(seconds=200) and value['source_version']==10
    assert value['items']==[dict(source_id=1,start_at=AT.isoformat(),end_at=(AT+timedelta(seconds=150)).isoformat(),
        wave_ids=[2,3],bytes_transferred=COHERENT_BYTES,object_count=2,nearest_expiry_at=(AT+timedelta(seconds=1000)).isoformat(),segment_count=4)]
    with engine.begin() as connection:
        connection.execute(delete(rm.ledger));connection.execute(delete(membership.rows));connection.execute(delete(rm.snapshots))
    assert final(engine,generation)==value  # No later live dependency fallback.


def replace(engine,changes):
    def change(connection,current):
        previous={(kind,identity):raw for kind,identity,raw in connection.execute(select(
            rm.ledger.c.entity_type,rm.ledger.c.entity_id,rm.ledger.c.payload_json).where(
                rm.ledger.c.tenant_id=='coherent',rm.entity_predicate(rm.ledger,changes)))}
        build.observe(connection,current,changes,previous)
        for (kind,identity),value in changes.items():
            key=dict(tenant_id='coherent',entity_type=kind,entity_id=identity)
            if value is None:connection.execute(delete(rm.ledger).where(*(rm.ledger.c[k]==v for k,v in key.items())))
            else:rm._upsert(connection,rm.ledger,dict(key,payload_json=rm.dumps(value)),tuple(key),('payload_json',))
        membership.sync(connection,current,changes)
    unit(engine,change)


def test_before_images_preserve_deleted_reparented_corrected_and_late_low_ids(coherent_model):
    engine=coherent_model;generation=start(engine)
    replace(engine,{(lane.KIND,1):None,(lane.KIND,9):segment(3,1,500,600,100),
        (lane.KIND,2):segment(2,2,501,700,101),(lane.KIND,5):segment(2,1,-100,900,102),
        (lane.KIND,10):segment(2,1,-200,1000,103),
        ('transfer_queue_items',1):packet('transfer_queue_items',queue(object_id=999)),
        ('objects',1):None})
    complete(engine,limit=2)
    value=final(engine,generation)['items']
    assert len(value)==1 and value[0]['bytes_transferred']==COHERENT_BYTES and value[0]['segment_count']==4
    assert value[0]['start_at']==AT.isoformat() and value[0]['end_at']==(AT+timedelta(seconds=150)).isoformat()


def test_failure_after_output_write_rolls_back_page_and_cursor_together(coherent_model,monkeypatch):
    engine=coherent_model;generation=start(engine)
    while unit(engine,lambda c,s:build._get(c,s,generation)['phase'])!='UNION':
        unit(engine,lambda c,s:build.advance(c,s,8))
    before=unit(engine,lambda c,s:build._get(c,s,generation)['cursor'])
    original=build._put_window
    def fail(*args,**kwargs):original(*args,**kwargs);raise RuntimeError('lost response before commit')
    monkeypatch.setattr(build,'_put_window',fail)
    with pytest.raises(RuntimeError):unit(engine,lambda c,s:build.advance(c,s,8))
    assert unit(engine,lambda c,s:build._get(c,s,generation)['cursor'])==before
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(build.intervals).where(build.intervals.c.kind=='MERGED'))==0
    monkeypatch.setattr(build,'_put_window',original)
    complete(engine,limit=8)
    assert final(engine,generation)['items'][0]['bytes_transferred']==COHERENT_BYTES


def test_expired_capture_aborts_before_apply_and_never_claims_success(coherent_model):
    engine=coherent_model;generation=start(engine)
    def expired(connection,current):
        old=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type=='objects'))
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()-1)
        build.observe(connection,current,{('objects',1):None},{('objects',1):old})
        connection.execute(delete(rm.ledger).where(rm.ledger.c.entity_type=='objects'))
    unit(engine,expired)
    with engine.connect() as connection:
        assert connection.scalar(select(build.jobs.c.state))=='ABORTED'
        assert connection.scalar(select(build.heads.c.generation)) is None
        assert connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.entity_type=='objects')) is None
    with pytest.raises(rm.ProjectionUnavailable):final(engine,generation)


def test_missing_membership_or_pending_point_cannot_start_or_certify_empty(coherent_model):
    engine=coherent_model
    with engine.begin() as connection:
        connection.execute(rm.facts.panel_jobs.insert().values(tenant_id='coherent',family=board.FAMILY,scope_id=2,
            queued_at=AT,due_at=AT,attempts=0,requested_version=10))
    with pytest.raises(rm.ProjectionUnavailable):start(engine)
    with engine.begin() as connection:
        assert connection.execute(select(build.jobs)).first() is None
        connection.execute(delete(rm.facts.panel_jobs))
        connection.execute(delete(membership.rows).where(membership.rows.c.entity_type==lane.KIND,membership.rows.c.entity_id==1))
    generation=start(engine)
    with pytest.raises(rm.ProjectionUnavailable):complete(engine)
    with pytest.raises(rm.ProjectionUnavailable):final(engine,generation)


def test_old_or_invalid_expiry_coverage_blocks_admission_without_creating_a_frame(coherent_model):
    engine=coherent_model
    for invalid in (None,dict(objects=1),dict(objects=3,invalid_objects=1),dict(objects=True)):
        with engine.begin() as connection:
            connection.execute(delete(rm.cells).where(rm.cells.c.scope_id==2))
            if invalid is not None:
                connection.execute(rm.cells.insert().values(tenant_id='coherent',scope_type='wave',scope_id=2,
                    dimension=lane.EXPIRY_DIMENSION,metrics_json=rm.dumps(invalid)))
        with pytest.raises(rm.ProjectionUnavailable):start(engine)
        with engine.connect() as connection:assert connection.execute(select(build.jobs)).first() is None


def test_foreign_or_future_state_and_unadmitted_work_are_not_repaired(coherent_model):
    engine=coherent_model;generation=start(engine)
    with pytest.raises(rm.ProjectionUnavailable):start(engine)
    with engine.begin() as connection:
        connection.info.pop('console_projection_budget',None)
        with pytest.raises(RuntimeError):build.advance(connection,rm.state(connection),1)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:build.advance(c,dict(s,tenant_id='foreign'),1))
    with engine.begin() as connection:
        connection.execute(update(build.jobs).values(protocol=99))
    replace(engine,{('objects',1):None})
    with engine.connect() as connection:
        assert connection.execute(select(build.jobs.c.protocol,build.jobs.c.state)).one()==(99,'BUILDING')
        assert connection.execute(select(build.copies)).first() is None
    with pytest.raises(rm.ProjectionUnavailable):final(engine,generation)


def test_readonly_final_page_has_no_ledger_membership_or_domain_queries(coherent_model):
    engine=coherent_model;generation=start(engine);complete(engine,limit=8)
    with engine.begin() as connection:
        if connection.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        def guard(_c,_cursor,sql,*_args):
            sql=' '.join(sql.lower().split())
            assert sql.startswith('select ')
            assert not any(word in sql for word in ('count(', 'sum(', 'group by'))
            assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql for name in (
                'objects','transfer_queue_items','transfer_lane_segments','console_read_contributions','console_completion_membership'))
        event.listen(connection,'before_cursor_execute',guard)
        try:assert build.page(connection,rm.state(connection),generation)['items'][0]['bytes_transferred']==COHERENT_BYTES
        finally:event.remove(connection,'before_cursor_execute',guard)


def test_empty_selection_has_a_real_finite_eof_not_an_incomplete_default(coherent_model):
    engine=coherent_model;generation=start(engine,[]);complete(engine,limit=8)
    assert final(engine,generation)['items']==[]


@pytest.mark.parametrize('damage',['missing-window','future-window','bad-window-order','premature-done','bad-version'])
def test_bad_final_headers_and_missing_windows_never_expose_partial_success(coherent_model,damage):
    engine=coherent_model;generation=start(engine)
    if damage!='premature-done':complete(engine,limit=8)
    with engine.begin() as connection:
        if damage=='missing-window':connection.execute(delete(build.intervals).where(build.intervals.c.kind=='MERGED'))
        elif damage=='future-window':connection.execute(update(build.intervals).where(build.intervals.c.kind=='MERGED').values(protocol=99))
        elif damage=='bad-window-order':connection.execute(update(build.intervals).where(build.intervals.c.kind=='MERGED').values(source_id=99))
        elif damage=='premature-done':connection.execute(update(build.jobs).values(phase='DONE',state='DONE'))
        elif damage=='bad-version':connection.execute(update(build.jobs).values(source_version=-1))
    with pytest.raises(rm.ProjectionUnavailable):final(engine,generation)


def test_admission_failure_rolls_back_even_when_caller_catches_it(coherent_model,monkeypatch):
    def fail(*_args,**_kwargs):raise RuntimeError('deadline after intent')
    monkeypatch.setattr(build,'_get',fail)
    def call(connection,current):
        with pytest.raises(RuntimeError):build.begin(connection,current,[2,3])
        assert connection.execute(select(build.jobs)).first() is None
        assert connection.execute(select(build.heads)).first() is None
        assert connection.execute(select(rm.facts.panel_jobs)).first() is None
    unit(coherent_model,call)


def test_suspension_preserves_generation_and_exact_phase_cursor_until_resume(coherent_model):
    engine=coherent_model;generation=start(engine)
    unit(engine,lambda c,s:build.advance(c,s,1))
    before=unit(engine,lambda c,s:build._get(c,s,generation)['cursor'])
    with engine.begin() as connection:connection.execute(update(rm.control).values(state='SUSPENDED'))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:build.advance(c,s,1))
    with engine.begin() as connection:
        assert json.loads(connection.scalar(select(build.jobs.c.cursor_json)))==before
        connection.execute(update(rm.control).values(state='SHADOW'))
    complete(engine,limit=8)
    assert final(engine,generation)['items'][0]['bytes_transferred']==COHERENT_BYTES


def test_expiry_upgrade_queues_only_legacy_segment_metadata_not_object_inventory(coherent_model):
    engine=coherent_model
    with engine.begin() as connection:
        rm.facts.panel_bootstrap.create(connection);rm.changes.create(connection)
        connection.execute(rm.facts.panel_bootstrap.insert().values(tenant_id='coherent',source_cursor=1,project_cursor=2,
            sources_done=True,projects_done=True,wave_cursor=3,waves_done=True,
            board_cursor=7654322,board_done=True,board_attempt_cursor=321,board_attempt_done=True))
        rows=list(connection.execute(select(rm.ledger.c.entity_id,rm.ledger.c.payload_json).where(rm.ledger.c.entity_type==lane.KIND)))
        for identity,raw in rows:
            value=json.loads(raw);value.pop('board_lane_expiry_version');value.pop('board_lane_expiry')
            connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type==lane.KIND,rm.ledger.c.entity_id==identity)
                .values(payload_json=rm.dumps(value)))
        board.prepare_upgrade(connection,kind=lane.KIND)
    for _ in range(10):
        _used,done=unit(engine,lambda c,s:board.advance(c,s,1,kind=lane.KIND))
        if done:break
    else:raise AssertionError('Expiry metadata replay did not end')
    with engine.connect() as connection:
        assert list(connection.scalars(select(rm.changes.c.entity_type)))==[lane.KIND]*5
        row=connection.execute(select(rm.facts.panel_bootstrap)).mappings().one()
        assert (row['board_cursor'],row['board_attempt_cursor'],row['board_lane_cursor'])==(7654322,321,9)
        assert row['board_done'] and row['board_attempt_done'] and row['board_lane_done']


def test_gc_pages_all_new_tables_by_composite_key_without_touching_active_data(coherent_model):
    from app import console_generation_cleanup as gc
    engine=coherent_model;generation=start(engine);complete(engine,limit=8)
    with engine.begin() as connection:
        for table in build.metadata.sorted_tables:
            values=[dict(row,tenant_id='retired') for row in connection.execute(select(table)).mappings()]
            if values:connection.execute(table.insert(),values)
    for table in build.metadata.sorted_tables:
        assert gc._table(table.name) is table
        cursor=[]
        for _ in range(50):
            with engine.begin() as connection:rows,cursor=gc._page(connection,table,'retired',cursor,1)
            if not rows:break
        else:raise AssertionError('GC did not reach EOF')
        with engine.connect() as connection:
            assert connection.execute(select(table).where(table.c.tenant_id=='retired')).first() is None
            assert connection.execute(select(table).where(table.c.tenant_id=='coherent')).first() is not None
    assert final(engine,generation)['items'][0]['bytes_transferred']==COHERENT_BYTES


def test_postgres_frozen_pages_and_union_seek_without_history_sort(pricing_postgres,record_testsuite_property):
    engine=pricing_postgres
    with engine.begin() as connection:
        build.install(connection)
        for wave,offset in ((2,0),(3,20000)):
            connection.execute(text('''INSERT INTO console_flight_lane_inputs
                (tenant_id,generation,entity_type,entity_id,parent_id,protocol,present,wave_id,queue_id,started_at,joined,payload_json)
                SELECT 'coherent',:generation,'transfer_lane_segments',n+:offset,0,1,true,:wave,7,
                    TIMESTAMPTZ '2026-10-01 00:00:00+00',true,'{}' FROM generate_series(1,20000)n'''),
                dict(generation='b'*32,offset=offset,wave=wave))
            connection.execute(text('''INSERT INTO console_flight_lane_windows
                (tenant_id,generation,kind,entity_id,protocol,source_id,started_at,completed_at,payload_json)
                SELECT 'coherent',:generation,'RAW',n+:offset,1,:source,TIMESTAMPTZ '2026-10-01 00:00:00+00',
                    TIMESTAMPTZ '2026-10-01 00:00:01+00','{}' FROM generate_series(1,20000)n'''),
                dict(generation='b'*32,offset=offset,source=wave-1))
        connection.execute(text('''INSERT INTO console_flight_lane_inputs
            (tenant_id,generation,entity_type,entity_id,parent_id,protocol,present,wave_id,joined,payload_json)
            SELECT 'coherent',:generation,'positive_heads',7,n,1,true,n,false,'{}' FROM generate_series(1,500)n'''),
            dict(generation='b'*32))
        connection.exec_driver_sql('ANALYZE console_flight_lane_inputs')
        connection.exec_driver_sql('ANALYZE console_flight_lane_windows')
        t=build.copies;w=build.intervals
        from sqlalchemy import tuple_
        queries=[('first',select(t.c.started_at,t.c.entity_id).where(t.c.tenant_id=='coherent',t.c.generation=='b'*32,
            t.c.entity_type==lane.KIND,t.c.wave_id==2,t.c.joined.is_(True)).order_by(t.c.started_at,t.c.entity_id).limit(1),
            'ix_flight_lane_joined_first'),
            ('membership',select(t.c.entity_id).where(t.c.tenant_id=='coherent',t.c.generation=='b'*32,
                t.c.entity_type==lane.KIND,t.c.wave_id==2,t.c.entity_id>19000).order_by(t.c.entity_id).limit(8),
                'ix_flight_lane_input_wave'),
            ('positive',select(t.c.parent_id,t.c.payload_json,t.c.protocol).where(t.c.tenant_id=='coherent',t.c.generation=='b'*32,
                t.c.entity_type=='positive_heads',t.c.entity_id==7).order_by(t.c.parent_id).limit(501),
                'console_flight_lane_inputs_pkey'),
            ('union',select(w.c.entity_id,w.c.source_id,w.c.started_at,w.c.completed_at,func.substr(w.c.payload_json,1,build.MAX_STATE+1),w.c.protocol)
                .where(w.c.tenant_id=='coherent',w.c.generation=='b'*32,w.c.kind=='RAW',
                    tuple_(w.c.source_id,w.c.started_at,w.c.completed_at,w.c.entity_id)>
                    tuple_(1,AT.replace(hour=0,minute=0,second=0,microsecond=0),AT.replace(hour=0,minute=0,second=1,microsecond=0),19000))
                .order_by(w.c.source_id,w.c.started_at,w.c.completed_at,w.c.entity_id).limit(8),'ix_flight_lane_window_order')]
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        for name,query,index in queries:
            sql=str(query.compile(dialect=connection.dialect,compile_kwargs={'literal_binds':True}))
            plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            assert any(n.get('Index Name')==index for n in nodes(plan)),(name,plan)
            assert not any(n['Node Type'] in ('Seq Scan','Sort','Incremental Sort') or n.get('Rows Removed by Filter',0) for n in nodes(plan)),(name,plan)
            assert sum(plan.get(key,0) for key in ('Shared Hit Blocks','Shared Read Blocks'))<64,(name,plan)
            record_testsuite_property('flight_frozen_'+name,json.dumps(plan,sort_keys=True))


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_normal_root_queue_owns_capture_concurrent_apply_and_exact_original_lane(request,backend,monkeypatch):
    engine,factory,project,source=request.getfixturevalue(backend)
    with factory() as session:
        waves=[main.Wave(source_id=source,name='coherent-'+str(n),planner_mode='DYNAMIC',status='TRANSFERRING',
            max_bytes=100,restore_days=3,restore_tier='BULK') for n in range(2)]
        session.add_all(waves);session.flush()
        objects=[main.ObjectRecord(source_id=source,wave_id=w.id,object_key='coherent-'+str(n),size_bytes=10,
            state='RESTORED',restored_at=AT,transfer_elapsed_seconds=3.25 if n==0 else None) for n,w in enumerate(waves)]
        session.add_all(objects);session.flush()
        queues=[main.TransferQueueItem(source_id=source,wave_id=w.id,object_id=o.id,size_bytes=10,state='TRANSFERRED')
            for w,o in zip(waves,objects)]
        session.add_all(queues);session.flush()
        segments=[main.TransferLaneSegment(source_id=source,wave_id=waves[w].id,queue_item_id=queues[q].id,
            started_at=AT+timedelta(seconds=start),completed_at=AT+timedelta(seconds=end) if end is not None else None,
            bytes_transferred=size,nearest_expiry_at=AT+timedelta(seconds=1000))
            for w,q,start,end,size in ((0,0,100,110,10),(1,0,1,2,20),(0,0,0,0,30),(1,1,10,None,40))]
        session.add_all(segments);session.commit()
        wave_ids=[w.id for w in waves];names={w.id:w.name for w in waves}
        object_id=objects[0].id;queue_id=queues[0].id;other_object=objects[1].id;segment_id=segments[1].id
    settle(engine)
    now=AT+timedelta(seconds=200)
    monkeypatch.setattr(rm,'now',lambda:now);monkeypatch.setattr(main,'utcnow',lambda:now)
    with factory() as session:
        original=main.flight_board(source_id=None,run_id=None,project_id=project,session=session)
    generation=unit(engine,lambda c,s:build.begin(c,s,wave_ids))
    # Real operational writes and normal Root acknowledgement, not direct
    # calls to the capture observer or private advance() helper.
    with factory() as session:
        session.get(main.ObjectRecord,object_id).transfer_elapsed_seconds=600
        session.get(main.TransferQueueItem,queue_id).object_id=other_object
        session.get(main.TransferLaneSegment,segment_id).completed_at=AT+timedelta(seconds=500)
        session.commit()
    settle(engine)
    result=unit(engine,lambda c,s:build.page(c,s,generation))
    phases=[build.windows.phase(window,names) for window in result['items']]
    phases.sort(key=lambda p:(p['start_at'],p['end_at'],bool(p['planned'])))
    expected=[p for p in original['transfer_lane']['phases'] if not p['planned']]
    if engine.dialect.name=='sqlite':
        expected=[dict(p,nearest_expiry_at=p['nearest_expiry_at'].replace(tzinfo=AT.tzinfo)) for p in expected]
    assert phases==expected
    with engine.connect() as connection:
        assert connection.scalar(select(build.jobs.c.state).where(build.jobs.c.generation==generation))=='DONE'
        assert connection.scalar(select(rm.facts.panel_jobs.c.family).where(rm.facts.panel_jobs.c.family==build.FAMILY)) is None
