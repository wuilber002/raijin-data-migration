"""Private board retry boundaries without historical task/attempt hydration."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import delete, event, func, select, text, update

from app import main, console_flight_board_inputs as board, console_read_models as rm
from app import console_read_panels as panels, console_report_records as records
from test_console_flight_board_inputs import seed, point
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


def metadata_seed(factory, wave, at):
    with factory() as session:
        tasks = [main.Task(wave_id=wave, kind='TRANSFER_CONTINUOUS', state=state,
            created_at=at-timedelta(days=index), error='not-a-timeline-body'*10000)
            for index, state in enumerate(('FAILED', 'READY', 'RUNNING'))]
        attempts = [main.RestoreAttempt(wave_id=wave, aws_region='us-east-1', created_at=stamp,
            failure_summary='not-a-timeline-body'*10000) for stamp in (at, at+timedelta(days=1), at+timedelta(days=1), at-timedelta(days=1))]
        session.add_all(tasks+attempts); session.commit()
        return [row.id for row in tasks], [row.id for row in attempts]


def build(engine, wave):
    with engine.begin() as connection:
        if connection.dialect.name == 'postgresql':
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        current = rm.state(connection)
        with panels.building(connection, current['tenant_id']) as view:
            return board.build(view, wave)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_compensated_heads_match_distinct_original_orders_and_keep_retry_boundary(request, backend):
    engine, factory, _project, source = request.getfixturevalue('fixture' if backend=='sqlite' else 'pipeline_postgres')
    waves, _objects, at = seed(factory, source)
    tasks, attempts = metadata_seed(factory, waves[0], at); settle(engine)
    value = point(engine, waves[0])[0]
    assert value['latest_task_id'] == tasks[-1] and value['latest_task_state'] == 'RUNNING'
    assert value['restore_attempt_count'] == 4
    assert value['latest_restore_attempt'] == dict(id=attempts[2], created_at=(at+timedelta(days=1)).isoformat())
    assert point(engine, waves[1])[0]['restore_attempt_count'] == 0
    assert point(engine, waves[1])[0]['latest_task_state'] is None
    # Public attempt history is still descending ID, NOT the board's date order.
    with engine.connect() as connection:
        history = records._page_rows(connection, rm.state(connection), waves[0], 'restore_attempts', limit=2)
        assert [row.id for row in history['items']] == attempts[::-1][:2]
        assert history['next'] == dict(id=attempts[2])
    with factory() as session:
        session.get(main.Task, tasks[-1]).wave_id = waves[1]
        session.get(main.RestoreAttempt, attempts[2]).wave_id = waves[1]
        session.delete(session.get(main.RestoreAttempt, attempts[0]))
        session.get(main.RestoreAttempt, attempts[-1]).created_at = at+timedelta(days=3)
        session.commit()
    settle(engine)
    assert point(engine, waves[0])[0]['latest_task_id'] == tasks[1]
    assert point(engine, waves[0])[0]['restore_attempt_count'] == 2
    assert point(engine, waves[0])[0]['latest_restore_attempt']['id'] == attempts[-1]
    assert point(engine, waves[1])[0]['restore_attempt_count'] == 1
    assert point(engine, waves[1])[0]['latest_restore_attempt']['id'] == attempts[2]
    with factory() as session:
        session.delete(session.get(main.Task, tasks[1]))
        session.get(main.Task, tasks[0]).state = 'COMPLETED'
        session.delete(session.get(main.RestoreAttempt, attempts[-1])); session.commit()
    settle(engine)
    assert point(engine, waves[0])[0]['latest_task_state'] == 'COMPLETED'
    assert point(engine, waves[0])[0]['restore_attempt_count'] == 1
    assert point(engine, waves[0])[0]['latest_restore_attempt']['id'] == attempts[1]


def test_unrelated_invalid_report_counters_do_not_hide_valid_creation_metadata(fixture):
    engine, factory, _project, source = fixture
    waves, _objects, at = seed(factory, source)
    with factory() as session:
        row = main.RestoreAttempt(wave_id=waves[0], aws_region='us-east-1', created_at=at,
            batch_describe_requests=-1, failure_summary='large'*10000)
        session.add(row); session.commit(); identity = row.id
    # Some report readers correctly quarantine the unrelated negative counter;
    # consume until the independent board publishes instead of settling them.
    for _ in range(100):
        rm.consume(engine, batch_size=10)
        with engine.connect() as connection:
            value = rm.read_snapshot(connection, board.SCOPE, waves[0])['payload']
        if value and value['restore_attempt_count'] == 1: break
    else: pytest.fail('Independent board did not publish')
    assert value['latest_restore_attempt'] == dict(id=identity, created_at=at.isoformat())
    assert build(engine, waves[0])['restore_attempt_count'] == 1


@pytest.mark.parametrize('mode', ['missing', 'invalid', 'boolean', 'excess', 'oversized'])
def test_missing_or_corrupt_attempt_coverage_does_not_invent_no_retries(fixture, mode):
    engine, factory, _project, source = fixture
    waves, _objects, at = seed(factory, source)
    metadata_seed(factory, waves[0], at); settle(engine)
    previous = point(engine, waves[0])[0]
    with engine.begin() as connection:
        key = (rm.cells.c.tenant_id==rm.state(connection)['tenant_id'], rm.cells.c.scope_type=='wave',
            rm.cells.c.scope_id==waves[0], rm.cells.c.dimension==board.ATTEMPT_DIMENSION)
        if mode=='missing': connection.execute(delete(rm.cells).where(*key))
        else:
            value = dict(objects=4)
            if mode=='invalid': value['invalid_objects']=1
            if mode=='boolean': value['objects']=True
            if mode=='excess': value['objects']=5
            raw = 'x'*(board.MAX_POINT+1) if mode=='oversized' else rm.dumps(value)
            connection.execute(update(rm.cells).where(*key).values(metrics_json=raw))
        with panels.building(connection, rm.state(connection)['tenant_id']) as view:
            with pytest.raises(board.InputsPending if mode=='missing' else rm.ProjectionUnavailable) as raised:
                board.build(view, waves[0])
            if mode=='missing': assert raised.value.kind == 'restore_attempts'
    assert point(engine, waves[0])[0] == previous


def test_attempt_upgrade_replay_resumes_without_replaying_objects_or_global_facts(fixture):
    engine, factory, _project, source = fixture
    waves, _objects, at = seed(factory, source)
    metadata_seed(factory, waves[0], at); settle(engine)
    previous = point(engine, waves[0])[0]
    with engine.begin() as connection:
        current = rm.state(connection)
        table = rm.facts.panel_bootstrap
        connection.execute(update(table).where(table.c.tenant_id==current['tenant_id']).values(board_cursor=987, board_done=True))
        checkpoints = list(connection.execute(select(rm.facts.checkpoint)))
        connection.execute(delete(rm.cells).where(rm.cells.c.dimension==board.ATTEMPT_DIMENSION))
        for identity, raw in connection.execute(select(rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(
                rm.ledger.c.tenant_id==current['tenant_id'], rm.ledger.c.entity_type=='restore_attempts')).all():
            value=json.loads(raw)
            for field in ('board_attempt_version', 'board_attempt_created_at'): value.pop(field, None)
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id==current['tenant_id'],
                rm.ledger.c.entity_type=='restore_attempts', rm.ledger.c.entity_id==identity).values(payload_json=rm.dumps(value)))
        connection.execute(update(records.records).where(records.records.c.entity_type=='restore_attempts').values(order_at=records.EPOCH))
        board.prepare_upgrade(connection, kind='restore_attempts')
        assert list(connection.execute(select(rm.facts.checkpoint))) == checkpoints
        assert connection.execute(select(table.c.board_cursor, table.c.board_done)).one() == (987, True)
        assert not connection.scalar(select(rm.facts.panel_jobs.c.family).where(rm.facts.panel_jobs.c.family==board.REPLAY))
        assert rm.facts.ready(connection, current['tenant_id'])
    with rm.projection_transaction(engine) as connection:
        assert rm._lock(connection)
        assert board.advance(connection, rm.state(connection), 1, kind='restore_attempts') == (1, False)
    with engine.connect() as connection:
        assert connection.scalar(select(table.c.board_attempt_cursor)) > 0
    settle(engine)
    assert point(engine, waves[0])[0] == previous
    with engine.begin() as connection: board.prepare_upgrade(connection, kind='restore_attempts')
    settle(engine)
    assert point(engine, waves[0])[0] == previous


@pytest.mark.parametrize('version', [None, True, False, 0, 2, '1'])
def test_attempt_protocol_is_independent_and_unknown_is_not_zero(version):
    value = dict(w=2, board_attempt_version=version, board_attempt_created_at='2026-10-01T00:00:00+00:00')
    assert board.attempt_contributions(value) == {}
    assert board.OBJECT_VERSION == 1 and board.VERSION == 2


@pytest.mark.parametrize('stamp', [None, '', 'not-a-date', 'x'*65, True])
def test_invalid_known_attempt_creation_metadata_is_compensably_quarantined(stamp):
    value = dict(w=2, board_attempt_version=board.ATTEMPT_VERSION, board_attempt_created_at=stamp)
    assert board.attempt_contributions(value) == {('wave', 2, board.ATTEMPT_DIMENSION):dict(objects=1, invalid_objects=1)}


def test_postgres_latest_heads_use_natural_indexes_even_with_twenty_thousand_timestamp_ties(pricing_postgres, record_testsuite_property):
    # This proves physical query plans, not Root admission/capture (covered by
    # the separate full-model readonly and compensated-head contracts). Avoid
    # rebuilding every unrelated projection merely to populate these indexes.
    engine = pricing_postgres
    with engine.begin() as connection:
        rm.facts.metadata.create_all(connection, tables=[rm.facts.facts])
        records.metadata.create_all(connection)
    waves = (1, 2)
    with engine.connect() as connection:
        transaction = connection.begin()
        try:
            tenant = 'board-head-plan'
            connection.execute(text('''INSERT INTO console_report_records
                (tenant_id,entity_type,entity_id,wave_id,order_at,payload_json)
                SELECT :tenant,'restore_attempts',1000000+n,:wave,TIMESTAMPTZ '2026-10-01 00:00:00+00','null'
                FROM generate_series(1,20000) AS n'''),dict(tenant=tenant,wave=waves[0]))
            connection.execute(text('''INSERT INTO console_read_facts
                (tenant_id,entity_type,entity_id,wave_id,state,attempted,pending,scheduled,expiry_accounted)
                SELECT :tenant,'tasks',1000000+n,:wave,'RUNNING',false,false,false,true
                FROM generate_series(1,20000) AS n'''),dict(tenant=tenant,wave=waves[0]))
            # Newer identities belonging to another wave prevent a PK scan
            # from looking accidentally bounded in a single-wave fixture.
            connection.execute(text('''INSERT INTO console_read_facts
                (tenant_id,entity_type,entity_id,wave_id,state,attempted,pending,scheduled,expiry_accounted)
                SELECT :tenant,'tasks',2000000+n,:wave,'RUNNING',false,false,false,true
                FROM generate_series(1,20000) AS n'''),dict(tenant=tenant,wave=waves[1]))
            connection.execute(text('''INSERT INTO console_report_records
                (tenant_id,entity_type,entity_id,wave_id,order_at,payload_json)
                SELECT :tenant,'restore_attempts',2000000+n,:wave,TIMESTAMPTZ '2026-10-01 00:00:00+00','null'
                FROM generate_series(1,20000) AS n'''),dict(tenant=tenant,wave=waves[1]))
            connection.exec_driver_sql('ANALYZE console_report_records')
            connection.exec_driver_sql('ANALYZE console_read_facts')
            for table,kind,columns,order,index in (
                    (records.records,'restore_attempts',(records.records.c.entity_id,records.records.c.order_at),
                        (records.records.c.order_at.desc(),records.records.c.entity_id.desc()),'ix_console_report_records_wave_time'),
                    (rm.facts.facts,'tasks',(rm.facts.facts.c.entity_id,func.substr(rm.facts.facts.c.state,1,81)),
                        (rm.facts.facts.c.entity_id.desc(),),'ix_console_facts_wave_recent')):
                query=select(*columns).where(table.c.tenant_id==tenant,table.c.entity_type==kind,
                    table.c.wave_id==waves[0]).order_by(*order).limit(1)
                sql=str(query.compile(dialect=connection.dialect,compile_kwargs={'literal_binds':True}))
                plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
                def nodes(node):
                    yield node
                    for child in node.get('Plans',[]):yield from nodes(child)
                assert plan['Node Type']=='Limit' and plan['Actual Rows']==1
                assert any(node.get('Index Name')==index for node in nodes(plan)), json.dumps(plan)
                assert not any(node.get('Rows Removed by Filter', 0) for node in nodes(plan)), json.dumps(plan)
                assert not any(node['Node Type'] in ('Seq Scan','Sort','Incremental Sort') for node in nodes(plan))
                assert sum(plan.get(key,0) for key in ('Shared Hit Blocks','Shared Read Blocks'))<64
                record_testsuite_property('board_head_'+kind,json.dumps(plan,sort_keys=True))
        finally: transaction.rollback()
