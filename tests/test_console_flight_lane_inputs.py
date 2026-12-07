"""Sparse typed lane selection, with separate physical-plan and Root proofs."""
from datetime import datetime, timedelta, timezone
import json
import time

import pytest
from sqlalchemy import create_engine, delete, event, select, text, update

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_flight_board_inputs as board, console_flight_lane_inputs as lane
from app import console_generation_cleanup as cleanup
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres

AT = datetime(2026, 10, 1, 1, 2, 3, 456789, tzinfo=timezone.utc)


def packet(*, wave=2, queue=3, stamp=AT, size=10):
    row = dict(source_id=1, wave_id=wave, queue_item_id=queue,
        started_at=stamp, completed_at=None, bytes_transferred=size)
    return dict(s=1, w=wave, **rm.completion_inputs.encode(lane.KIND, row),
        **lane.encode(lane.KIND, row))


@pytest.mark.parametrize('version', [None, True, False, 0, 2, '1'])
def test_unknown_protocol_never_claims_covered_zero(version):
    value=packet();value['board_lane_version']=version
    assert lane.contributions(value)=={}


@pytest.mark.parametrize('damage', ['missing', 'owner', 'queue', 'start', 'bytes'])
def test_known_malformed_packet_is_compensably_unknown(damage):
    value=packet()
    if damage=='missing': value.pop('completion_input')
    if damage=='owner': value['completion_input']['wave_id']=9
    if damage=='queue': value['completion_input']['queue_item_id']=None
    if damage=='start': value['completion_input']['started_at']='invalid'
    if damage=='bytes': value['completion_input']['bytes_transferred']=-1
    assert lane.contributions(value)=={('wave',2,lane.DIMENSION):dict(objects=1,invalid_objects=1)}


def test_zero_bytes_are_known_nonpositive_and_object_protocol_does_not_change():
    assert lane.contributions(packet(size=0))=={('wave',2,lane.DIMENSION):dict(objects=1,positive_segments=0)}
    assert lane.encode('objects', {})=={} and board.OBJECT_VERSION==board.ATTEMPT_VERSION==1
    assert lane.contributions(None)=={} and lane.contributions(packet(wave=None))=={}


@pytest.fixture(params=['sqlite','postgres'])
def selector_model(request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    with engine.begin() as connection:
        for table in (rm.control,rm.cells,rm.ledger,rm.bootstrap,rm.facts.checkpoint,rm.facts.facts,rm.scopes.activation,rm.scopes.members):
            table.create(connection)
        lane.install(connection)
        connection.execute(rm.control.insert().values(id=1,tenant_id='selector',capture_enabled=True,
            baseline_complete=True,state='SHADOW',generation='a'*32,version=1,updated_at=AT))
        for table,done in ((rm.bootstrap,'enumerated'),(rm.facts.checkpoint,'done')):
            connection.execute(table.insert().values(tenant_id='selector',entity_type=lane.KIND,cursor_id=0,**{done:True}))
        connection.execute(rm.ledger.insert(),[dict(tenant_id='selector',entity_type='waves',entity_id=wave,
            payload_json=rm.dumps(dict(s=1))) for wave in (2,3)])
    yield engine
    if request.param=='sqlite':engine.dispose()


def counters(connection, wave, total, positive):
    for dimension,value in (('report:'+lane.KIND,dict(objects=total)),
            (lane.DIMENSION,dict(objects=total,positive_segments=positive))):
        key=dict(tenant_id='selector',scope_type='wave',scope_id=wave,dimension=dimension)
        if total:
            rm._upsert(connection,rm.cells,dict(key,metrics_json=rm.dumps(value)),tuple(key),('metrics_json',))
        else:
            connection.execute(delete(rm.cells).where(*(rm.cells.c[name]==value for name,value in key.items())))


def head(engine, wave=2, queue=3):
    with engine.begin() as connection:
        if connection.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        def readonly(_c,_cursor,statement,*_args):
            sql=' '.join(statement.lower().split())
            assert not sql.startswith(('insert ','update ','delete ','create ','alter '))
            assert not any(word in sql for word in ('count(', 'sum(', 'group by'))
            assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql
                for name in ('objects','transfer_queue_items','transfer_lane_segments'))
            if 'from console_flight_positive_segments ' in sql:
                assert 'order by' in sql and 'limit' in sql and 'queue_id =' in sql and 'wave_id =' in sql
        event.listen(connection,'before_cursor_execute',readonly)
        try:
            with panels.building(connection,'selector') as view:return lane.head(view,wave,queue)
        finally:event.remove(connection,'before_cursor_execute',readonly)


def test_sparse_replacement_matches_date_id_not_latest_surrogate_and_isolates_wave(selector_model):
    engine=selector_model
    with engine.begin() as connection:
        current=rm.state(connection)
        lane.sync(connection,current,{(lane.KIND,identity):value for identity,value in (
            (1,packet(stamp=AT+timedelta(days=1))), (2,packet(stamp=AT+timedelta(days=1))),
            (3,packet(stamp=AT)),(4,packet(stamp=AT+timedelta(days=3),size=0)),
            (5,packet(wave=3,stamp=AT+timedelta(days=2))))})
        counters(connection,2,4,3);counters(connection,3,1,1)
        assert connection.scalar(select(lane.positives.c.entity_id).where(lane.positives.c.entity_id==4)) is None
    assert head(engine)==dict(id=2,started_at=AT+timedelta(days=1))
    assert head(engine,3)==dict(id=5,started_at=AT+timedelta(days=2))
    assert head(engine,queue=99) is None
    with engine.begin() as connection:
        current=rm.state(connection)
        lane.sync(connection,current,{(lane.KIND,2):packet(wave=3),(lane.KIND,1):None,
            (lane.KIND,3):packet(queue=9)})
        counters(connection,2,2,1);counters(connection,3,2,2)
    assert head(engine) is None
    assert head(engine,queue=9)['id']==3
    assert head(engine,3)['id']==5
    with engine.begin() as connection:
        lane.sync(connection,rm.state(connection),{(lane.KIND,5):packet(wave=3,size=0)})
        counters(connection,3,2,1)
    assert head(engine,3)['id']==2


def test_unknown_coverage_and_expired_or_foreign_context_are_not_an_empty_head(selector_model):
    engine=selector_model
    assert head(engine,3) is None  # Complete, genuinely empty derived history.
    with engine.begin() as connection:
        connection.execute(rm.facts.facts.insert().values(tenant_id='selector',entity_type=lane.KIND,
            entity_id=100,source_id=1,wave_id=3,attempted=False,pending=False,scheduled=False,expiry_accounted=True))
        with panels.building(connection,'selector') as view:
            with pytest.raises(board.InputsPending) as raised:lane.head(view,3,3)
            assert raised.value.kind==lane.KIND
        counters(connection,2,1,1)
        connection.execute(delete(rm.cells).where(rm.cells.c.dimension==lane.DIMENSION))
        with panels.building(connection,'selector') as view:
            with pytest.raises(board.InputsPending) as raised:lane.head(view,2,3)
            assert raised.value.kind==lane.KIND
            view.deadline=time.monotonic()-1
            with pytest.raises(rm.ProjectionUnavailable):lane.head(view,2,3)
        with panels.building(connection,'foreign') as view:
            with pytest.raises(rm.ProjectionUnavailable):lane.head(view,2,3)
        with panels.building(connection,'selector') as view:
            with pytest.raises(ValueError):lane.head(view,True,3)
            with pytest.raises(ValueError):lane.head(view,2,False)


def test_segment_replay_resumes_only_its_own_cursor_and_never_reads_originals(selector_model):
    engine=selector_model;table=rm.facts.panel_bootstrap
    with engine.begin() as connection:
        for owner in (table,rm.facts.panel_jobs,rm.changes):owner.create(connection)
        current=rm.state(connection)
        connection.execute(table.insert().values(tenant_id='selector',source_cursor=10,project_cursor=11,
            sources_done=True,projects_done=True,wave_cursor=12,waves_done=True,
            board_cursor=7654322,board_done=True,board_attempt_cursor=321,board_attempt_done=True))
        for identity in (1,2,3):
            value=packet();value.pop('board_lane_version')
            connection.execute(rm.ledger.insert().values(tenant_id='selector',entity_type=lane.KIND,
                entity_id=identity,payload_json=rm.dumps(value)))
        before=list(connection.execute(select(rm.facts.checkpoint)))
        board.prepare_upgrade(connection,kind=lane.KIND)
        assert list(connection.execute(select(rm.facts.checkpoint)))==before
        assert connection.execute(select(table.c.board_cursor,table.c.board_done,
            table.c.board_attempt_cursor,table.c.board_attempt_done)).one()==(7654322,True,321,True)
        assert list(connection.scalars(select(rm.facts.panel_jobs.c.family)))==[board.REPLAYS[lane.KIND][2]]
    for expected in (1,2,3,3):
        with rm.projection_transaction(engine) as connection:
            assert rm._lock(connection)
            def guard(_c,_cursor,statement,*_args):
                sql=' '.join(statement.lower().split())
                assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql
                    for name in ('objects','transfer_lane_segments','transfer_queue_items'))
            event.listen(connection,'before_cursor_execute',guard)
            try: used,done=board.advance(connection,rm.state(connection),1,kind=lane.KIND)
            finally:event.remove(connection,'before_cursor_execute',guard)
            assert used==1
        with engine.connect() as connection:
            row=connection.execute(select(table)).mappings().one()
            assert row['board_lane_cursor']==expected
            assert row['board_cursor']==7654322 and row['board_attempt_cursor']==321
    assert done is True
    with engine.connect() as connection:
        assert list(connection.scalars(select(rm.changes.c.entity_type).order_by(rm.changes.c.entity_id)))==[lane.KIND]*3


def test_gc_pages_delete_only_retired_selector_rows_and_resume_by_identity(selector_model):
    engine=selector_model
    with engine.begin() as connection:
        base=dict(source_id=1,wave_id=2,queue_id=3,started_at=AT)
        connection.execute(lane.positives.insert(),[dict(base,tenant_id=tenant,entity_id=identity)
            for tenant,identity in (('retired',1),('retired',2),('selector',1))])
        table=cleanup._table(lane.positives.name)
        page,cursor=cleanup._page(connection,table,'retired',[],1)
        assert len(page)==1 and cursor==[1]
    with engine.begin() as connection:
        page,cursor=cleanup._page(connection,lane.positives,'retired',cursor,1)
        assert len(page)==1 and cursor==[2]
        assert list(connection.scalars(select(lane.positives.c.tenant_id)))==['selector']
        page,position=cleanup._page(connection,lane.positives,'retired',cursor,1)
        assert page==[] and position==[]  # EOF resets the cursor for the next GC table.


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_root_replaces_sparse_entries_and_counts_atomically_without_duplicating_history(request,backend):
    engine,factory,_project,source=request.getfixturevalue(backend)
    with factory() as session:
        wave=main.Wave(source_id=source,name='positive-inputs',status='TRANSFERRING',max_bytes=10,
            restore_days=3,restore_tier='BULK')
        session.add(wave);session.flush()
        obj=main.ObjectRecord(source_id=source,wave_id=wave.id,object_key='positive-input',size_bytes=10,state='RESTORED')
        session.add(obj);session.flush()
        queue=main.TransferQueueItem(source_id=source,wave_id=wave.id,object_id=obj.id,state='TRANSFERRED',size_bytes=10)
        session.add(queue);session.flush()
        segments=[main.TransferLaneSegment(source_id=source,wave_id=wave.id,queue_item_id=queue.id,
            started_at=stamp,completed_at=stamp,bytes_transferred=size)
            for stamp,size in ((AT+timedelta(days=1),10),(AT,20),(AT+timedelta(days=2),0))]
        session.add_all(segments);session.commit();wave_id=wave.id;queue_id=queue.id;ids=[row.id for row in segments]
    settle(engine)
    with engine.connect() as connection:
        value=rm.published_payload(connection,board.SCOPE,wave_id)
        assert value['lane_candidates']==dict(segments=3,positive_segments=2)
    with engine.begin() as connection,panels.building(connection,rm.state(connection)['tenant_id']) as view:
        assert lane.head(view,wave_id,queue_id)['id']==ids[0]
    with factory() as session:
        session.get(main.TransferLaneSegment,ids[0]).bytes_transferred=0
        session.get(main.TransferLaneSegment,ids[2]).bytes_transferred=30
        session.commit()
    settle(engine)
    with engine.begin() as connection,panels.building(connection,rm.state(connection)['tenant_id']) as view:
        assert lane.head(view,wave_id,queue_id)['id']==ids[2]
    with factory() as session:
        session.delete(session.get(main.TransferLaneSegment,ids[2]));session.commit()
    settle(engine)
    with engine.begin() as connection,panels.building(connection,rm.state(connection)['tenant_id']) as view:
        assert lane.head(view,wave_id,queue_id)['id']==ids[1]
        assert lane.counts(view,wave_id)==dict(segments=2,positive_segments=1)
    if backend=='fixture':
        # Full acknowledgement/compensation is exercised here. The separate
        # minimal two-backend replay contract proves SQL cursor persistence.
        with engine.begin() as connection:
            current=rm.state(connection)
            previous=rm.published_payload(connection,board.SCOPE,wave_id)
            connection.execute(delete(lane.positives).where(lane.positives.c.tenant_id==current['tenant_id']))
            connection.execute(delete(rm.cells).where(rm.cells.c.tenant_id==current['tenant_id'],
                rm.cells.c.dimension==lane.DIMENSION))
            records=list(connection.execute(select(rm.ledger.c.entity_id,rm.ledger.c.payload_json).where(
                rm.ledger.c.tenant_id==current['tenant_id'],rm.ledger.c.entity_type==lane.KIND)))
            for identity,raw in records:
                value=json.loads(raw);value.pop('board_lane_version')
                connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id==current['tenant_id'],
                    rm.ledger.c.entity_type==lane.KIND,rm.ledger.c.entity_id==identity).values(payload_json=rm.dumps(value)))
            board.prepare_upgrade(connection,kind=lane.KIND)
            with panels.building(connection,current['tenant_id']) as view:
                with pytest.raises(board.InputsPending):lane.counts(view,wave_id)
            assert rm.published_payload(connection,board.SCOPE,wave_id)==previous
        with rm.projection_transaction(engine) as connection:
            assert rm._lock(connection)
            assert board.advance(connection,rm.state(connection),1,kind=lane.KIND)==(1,False)
        settle(engine)
        with engine.connect() as connection:assert rm.published_payload(connection,board.SCOPE,wave_id)==previous
        with engine.begin() as connection:board.prepare_upgrade(connection,kind=lane.KIND)
        settle(engine)
        with engine.connect() as connection:assert rm.published_payload(connection,board.SCOPE,wave_id)==previous


def test_postgres_sparse_head_seek_with_twenty_thousand_ties_and_competing_queues(pricing_postgres,record_testsuite_property):
    engine=pricing_postgres
    with engine.begin() as connection:
        lane.install(connection)
        connection.execute(text('''INSERT INTO console_flight_positive_segments
            (tenant_id,entity_id,source_id,wave_id,queue_id,started_at)
            SELECT 'selector',n,1,2,3,TIMESTAMPTZ '2026-10-01 00:00:00+00'
            FROM generate_series(1,20000) n'''))
        connection.execute(text('''INSERT INTO console_flight_positive_segments
            (tenant_id,entity_id,source_id,wave_id,queue_id,started_at)
            SELECT 'selector',20000+n,1,2,4,TIMESTAMPTZ '2026-10-01 00:00:00+00'
            FROM generate_series(1,20000) n'''))
        connection.exec_driver_sql('ANALYZE console_flight_positive_segments')
        table=lane.positives
        query=select(table.c.entity_id,table.c.started_at).where(table.c.tenant_id=='selector',
            table.c.wave_id==2,table.c.queue_id==3).order_by(table.c.started_at.desc(),table.c.entity_id.desc()).limit(1)
        sql=str(query.compile(dialect=connection.dialect,compile_kwargs={'literal_binds':True}))
        plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        assert any(node.get('Index Name')=='ix_flight_positive_wave_queue' for node in nodes(plan)),json.dumps(plan)
        assert not any(node['Node Type'] in ('Seq Scan','Sort','Incremental Sort') or node.get('Rows Removed by Filter',0) for node in nodes(plan))
        assert sum(plan.get(key,0) for key in ('Shared Hit Blocks','Shared Read Blocks'))<64
        record_testsuite_property('flight_positive_head',json.dumps(plan,sort_keys=True))
