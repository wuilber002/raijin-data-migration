"""Sample dependency repair, including legacy cross-source objects and deletes."""

import time

import pytest
from sqlalchemy import delete, event, insert, select, text, update

from app import main, console_batch_capture as capture, console_batch_recovery as recovery
from app import console_batch_reasons as reasons, console_batch_results as results
from app import console_read_models as rm, console_generation_context as context
from test_console_batch_capture import packet
from test_console_batch_driver import prepared, finish, isolated_database_advisory_key
from test_console_batch_results import counter_values
from test_restored_transfer_priority import session


def setup(session):
    value = prepared(session)
    with value.engine.begin() as connection:
        capture.install_objects(connection)
    return value


def reason_page(connection, value):
    return reasons.page(connection, value.tenant, 1)['items']


def test_cross_source_object_key_change_refreshes_committed_sample_via_root(session):
    value = setup(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), dict(packet(100), object_id=2,
            task_status='FAILED', error_code='AccessDenied', http_status=403))
    finish(value)
    with value.engine.begin() as connection:
        before = counter_values(connection, value.tenant)
        assert reason_page(connection, value)[0]['sample_keys'] == ['private-key-2']
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 2).values(object_key='renamed-outside-source'))
        rows = list(connection.execute(select(rm.changes).where(rm.changes.c.entity_type == capture.OBJECT_HINT)).mappings())
        assert [row['entity_id'] for row in rows] == [2]
        assert 'renamed' not in repr(rows)
        # Reads stay static until the writer commits its bounded replacement.
        assert reason_page(connection, value)[0]['sample_keys'] == ['private-key-2']
    finish(value, size=1)
    with value.engine.connect() as connection:
        assert reason_page(connection, value)[0]['sample_keys'] == ['renamed-outside-source']
        assert counter_values(connection, value.tenant) == before


def test_progress_and_unchanged_key_do_not_emit_sample_hints(session):
    value = setup(session)
    with value.engine.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(
            transfer_progress_bytes=50, transfer_rate_mbps=1000))
        connection.execute(text('UPDATE objects SET object_key=object_key WHERE id=1'))
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == capture.OBJECT_HINT)).first() is None


def test_object_change_and_hint_rollback_together(session):
    value = setup(session)
    with pytest.raises(RuntimeError):
        with value.engine.begin() as connection:
            connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 2).values(object_key='rolled-back'))
            assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == capture.OBJECT_HINT)).first()
            raise RuntimeError('rollback')
    with value.engine.connect() as connection:
        assert connection.scalar(select(main.ObjectRecord.object_key).where(main.ObjectRecord.id == 2)) == 'private-key-2'
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == capture.OBJECT_HINT)).first() is None


def test_off_install_stays_disabled_and_candidate_cannot_install_dependency_trigger(session):
    value = prepared(session)
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql)
    with value.engine.begin() as connection:
        event.listen(connection, 'before_cursor_execute', record)
        with context.candidate(), pytest.raises(ValueError, match='active projection context'):
            capture.install_objects(connection)
        assert statements == []
    with value.engine.begin() as connection:
        connection.execute(update(rm.control).values(capture_enabled=False))
        capture.install_objects(connection)
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(object_key='off-rename'))
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == capture.OBJECT_HINT)).first() is None


def test_outside_object_without_applied_batch_refs_never_enumerates_raw_results(session):
    value = setup(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(i, 2) for i in range(100,1100)])
        connection.execute(delete(rm.changes))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 2).values(object_key='outside-key'))
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(' '.join(sql.lower().split()))
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        result = rm.consume(value.engine, batch_size=1, budget_seconds=30)
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert result['processed'] == 1
    assert not any(' from restore_object_results' in sql for sql in statements)
    with value.engine.connect() as connection:
        assert connection.execute(select(recovery.jobs).where(recovery.jobs.c.owner_type == 'object')).first() is None


@pytest.mark.parametrize('count', [7,600])
def test_deleting_raw_results_and_object_does_not_deadlock_the_first_repair_page(session, count):
    value = setup(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [dict(packet(i), task_status='FAILED', error_code='AccessDenied')
            for i in range(100,100+count)])
    finish(value, size=1000)
    with value.engine.begin() as connection:
        assert reason_page(connection, value)[0]['count'] == count
        connection.execute(delete(main.RestoreObjectResult).where(main.RestoreObjectResult.attempt_id == 1))
        connection.execute(delete(main.ObjectRecord).where(main.ObjectRecord.id == 1))
    # Root may first spend its reserved lane on owner control, not on a
    # result replacement. Observe the first *committed replacement* rather
    # than depending on its current fair scheduling/version alignment.
    for _ in range(16):
        result = rm.consume(value.engine, batch_size=2 if count == 7 else 512, budget_seconds=30)
        assert result['processed']+result['inventory_processed'] <= (2 if count == 7 else 512)
        with value.engine.connect() as connection:
            if counter_values(connection, value.tenant)['objects'] < count:
                break
    else:
        pytest.fail('Root did not commit the first bounded deletion replacement')
    with value.engine.connect() as connection:
        assert connection.scalar(select(reasons.groups.c.samples_json)) == 'null'
        with pytest.raises(results.BatchInputPending, match='awaiting object reconciliation'):
            reason_page(connection, value)
        assert counter_values(connection, value.tenant)['objects'] < count
    finish(value, size=2 if count == 7 else 512)
    with value.engine.connect() as connection:
        assert reason_page(connection, value) == []
        assert counter_values(connection, value.tenant)['objects'] == 0
        assert connection.execute(select(recovery.references).limit(1)).first() is None


def test_repeated_object_hints_preserve_live_cursor_and_repeat_a_derived_only_pass(session):
    value = setup(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(i) for i in range(100,107)])
    finish(value, size=1000)
    with value.engine.begin() as connection:
        current = rm.state(connection)
        recovery.request(connection, current, 'object', 1, rm.now())
        assert recovery.advance(connection, current, rm.now(), 2, deadline=time.monotonic()+30) == 2
        before = dict(connection.execute(select(recovery.jobs)).mappings().one())
        recovery.request(connection, current, 'object', 1, rm.now())
        row = dict(connection.execute(select(recovery.jobs)).mappings().one())
        assert row['cursor_id'] == before['cursor_id'] and row['phase'] == 'derived'
        assert row['requested_version'] == 2
        for _ in range(3):
            recovery.advance(connection, current, rm.now(), 2, deadline=time.monotonic()+30)
        row = dict(connection.execute(select(recovery.jobs)).mappings().one())
        assert row['processing_version'] == 2 and row['phase'] == 'derived' and row['cursor_id'] == 0


def test_existing_derived_table_does_not_build_missing_index_during_install(session):
    value = prepared(session)
    with value.engine.begin() as connection:
        connection.execute(text('DROP INDEX ix_console_batch_ref_object'))
        rm.install(connection)
        assert not recovery.index_policy.matching(connection, recovery.references.name,
            ['tenant_id','object_id','result_id'])
        with pytest.raises(ValueError, match='approved reference object/ID index'):
            recovery.request(connection, rm.state(connection), 'object', 1, rm.now())
        assert connection.execute(select(recovery.jobs).limit(1)).first() is None


@pytest.mark.parametrize('dense_first', [False, True])
@pytest.mark.parametrize('sparse_distinct', [False, True])
def test_dense_object_reference_seek_uses_bounded_index_in_read_only_postgres(session, dense_first, sparse_distinct):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Natural PostgreSQL query plan')
    value = prepared(session)
    with value.engine.begin() as connection:
        sparse_start, dense_start = (5001,1) if dense_first else (1,20001)
        connection.execute(insert(recovery.references), [dict(tenant_id=value.tenant, result_id=i,
            attempt_id=1, wave_id=1, source_id=1, object_id=i+1 if sparse_distinct else 2)
            for i in range(sparse_start,sparse_start+20000)] +
            [dict(tenant_id=value.tenant, result_id=i, attempt_id=1, wave_id=1, source_id=1, object_id=1)
             for i in range(dense_start,dense_start+5000)])
        connection.execute(text('ANALYZE console_batch_result_references'))
    queries = []
    def record(_c,_cu,sql,params,*_):
        if sql.lstrip().upper().startswith(('SELECT', 'WITH')) and 'console_batch_result_references.result_id' in sql:
            queries.append((sql,params))
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        with value.engine.begin() as connection:
            recovery.request(connection, rm.state(connection), 'object', 1, rm.now())
            recovery.advance(connection, rm.state(connection), rm.now(), 2, deadline=time.monotonic()+30)
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert queries
    with value.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        for query, parameters in queries:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+query, parameters).scalar()[0]['Plan']
            def nodes(node):
                yield node
                for child in node.get('Plans',[]):
                    yield from nodes(child)
            scans = [node for node in nodes(plan) if node.get('Relation Name') == recovery.references.name]
            assert len(scans) == 1 and scans[0].get('Index Name') == 'ix_console_batch_ref_object', (query, plan)
            assert scans[0]['Actual Rows'] <= 2 and scans[0].get('Rows Removed by Filter',0) == 0
            assert plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0) < 100
