"""Dedicated native snapshot boundary, real local PostgreSQL only; no cloud."""

from dataclasses import replace
import re
from threading import Event

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine
from sqlalchemy import delete, event, func, insert, select, text, update

from app import maintenance, console_export_pg_snapshot as native
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture
def database(pricing_postgres):
    engine = pricing_postgres
    maintenance.metadata.create_all(engine)
    records = Table('detailed_snapshot_fixture', MetaData(),
        Column('id', Integer, primary_key=True), Column('body', String))
    records.create(engine)
    with engine.begin() as connection:
        maintenance.locked_control(connection)
        connection.execute(insert(records), [{'id': i, 'body': f'before-{i}'} for i in range(1, 8)])
    return engine, records


def operations(engine):
    with engine.connect() as connection:
        return list(connection.execute(select(maintenance.operations)).mappings())


def rows(snapshot, statement):
    return [tuple(row) for batch in snapshot.batches(statement) for row in batch]


def test_repeatable_snapshot_survives_concurrent_commits_with_explicit_native_provenance(database):
    engine, records = database
    baseline = engine.pool.checkedout()
    with native.Snapshot(engine, limits=native.Limits(batch_rows=2)) as snapshot:
        registered = operations(engine)
        assert len(registered) == 1
        assert registered[0]['component'] == native.COMPONENT
        assert registered[0]['id'] == snapshot.operation_id
        point = snapshot.provenance.document()
        assert point['producer'] == 'postgresql-repeatable-read' and point['protocol'] == 1
        assert point['isolation_level'] == 'REPEATABLE READ' and point['read_only'] is True
        assert not any('root' in name.lower() for name in point)
        assert re.fullmatch('[a-f0-9]{64}', point['snapshot_sha256'])
        assert re.fullmatch('[a-f0-9]{32}', point['attempt_id'])
        assert point['backend_started_at'] and point['sampled_at']
        with engine.begin() as writer:
            writer.execute(update(records).values(body='after'))
            writer.execute(insert(records).values(id=8, body='new'))
        batches = list(snapshot.batches(select(records).order_by(records.c.id)))
        assert [len(batch) for batch in batches] == [2, 2, 2, 1]
        assert [tuple(row) for batch in batches for row in batch] == [(i, f'before-{i}') for i in range(1, 8)]
        assert rows(snapshot, select(func.count()).select_from(records)) == [(7,)]
        assert snapshot.provenance.document() == point
        assert engine.pool.checkedout() == baseline + 1
    assert snapshot.acknowledged and operations(engine) == []
    assert engine.pool.checkedout() == baseline
    # New attempts deliberately acquire another snapshot, never an old cursor.
    with native.Snapshot(engine) as newer:
        assert newer.provenance.attempt_id != point['attempt_id']
        assert newer.provenance.snapshot_sha256 != point['snapshot_sha256']
        assert rows(newer, select(func.count()).select_from(records)) == [(8,)]


def test_snapshot_has_local_limits_readonly_no_parallel_query_and_no_pooled_setting_leak(database):
    engine, _records = database
    with native.Snapshot(engine, limits=native.Limits(statement_timeout_ms=1200,
            lock_timeout_ms=100, idle_timeout_ms=8000)) as snapshot:
        values = rows(snapshot, select(*[func.current_setting(name) for name in (
            'transaction_read_only', 'transaction_isolation', 'idle_in_transaction_session_timeout',
            'max_parallel_workers_per_gather', 'work_mem', 'statement_timeout', 'lock_timeout')]))[0]
        assert values == ('on', 'repeatable read', '8s', '0', '4MB', '1200ms', '100ms')
    with engine.begin() as writer:
        assert writer.scalar(text('SHOW transaction_read_only')) == 'off'
        # A regular write still succeeds on pooled connections after rollback.
        writer.execute(update(maintenance.control).values(state='NORMAL'))


def test_permanent_table_dml_inside_a_select_cte_is_rejected_by_postgres(database):
    engine, records = database
    malicious = update(records).values(body='changed').returning(records.c.id).cte('modified')
    with native.Snapshot(engine) as snapshot:
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_READ_FAILED$'):
            rows(snapshot, select(malicious.c.id))
    assert snapshot.acknowledged and operations(engine) == []
    with engine.connect() as connection:
        assert connection.scalar(select(records.c.body).where(records.c.id == 1)) == 'before-1'


def test_only_select_objects_are_accepted_and_only_one_live_cursor_is_allowed(database):
    engine, records = database
    with native.Snapshot(engine, limits=native.Limits(batch_rows=1)) as snapshot:
        for statement in (text('SELECT 1'), update(records).values(body='no'), 'SELECT 1'):
            with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_SELECT_REQUIRED$'):
                list(snapshot.batches(statement))
        stream = snapshot.batches(select(records).order_by(records.c.id))
        assert tuple(next(stream)[0]) == (1, 'before-1')
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_CURSOR_BUSY$'):
            list(snapshot.batches(select(records)))
        stream.close()
        assert rows(snapshot, select(func.count()).select_from(records)) == [(7,)]
    with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_SINGLE_USE$'):
        with snapshot:
            pass
    with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_CLOSED$'):
        rows(snapshot, select(records))
    snapshot.close()  # Acknowledgement is idempotent, not a second DELETE.


def test_provider_batch_cap_can_reduce_but_never_enlarge_snapshot_budget(database):
    engine, records = database
    with native.Snapshot(engine, limits=native.Limits(batch_rows=3)) as snapshot:
        assert [len(batch) for batch in snapshot.batches(select(records), batch_rows=2)] == [2, 2, 2, 1]
        assert [len(batch) for batch in snapshot.batches(select(records), batch_rows=10000)] == [3, 3, 1]
        for invalid in (True, False, 0, -1, 1.5, '2'):
            with pytest.raises(native.Unavailable, match='EXPORT_SNAPSHOT_BATCH_INVALID'):
                list(snapshot.batches(select(records), batch_rows=invalid))


@pytest.mark.parametrize('mode', ['active', 'missing', 'generation'])
def test_maintenance_is_observed_outside_data_snapshot_and_fences_between_batches(database, mode):
    engine, records = database
    with native.Snapshot(engine, limits=native.Limits(batch_rows=1)) as snapshot:
        stream = snapshot.batches(select(records).order_by(records.c.id))
        assert len(next(stream)) == 1
        with engine.begin() as connection:
            if mode == 'missing':
                connection.execute(delete(maintenance.control))
            else:
                connection.execute(update(maintenance.control).values(
                    active=(mode == 'active'), generation=maintenance.control.c.generation + 1))
        code = 'MAINTENANCE_UNKNOWN' if mode == 'missing' else 'MAINTENANCE'
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_' + code + '$'):
            next(stream)
        assert len(operations(engine)) == 1  # Still blocks until rollback.
        if mode == 'missing':
            with engine.begin() as connection:
                maintenance.locked_control(connection)
    assert snapshot.acknowledged and operations(engine) == []


@pytest.mark.parametrize('mode', ['active', 'missing'])
def test_no_admission_under_maintenance_or_missing_evidence_and_no_implicit_repair(database, mode):
    engine, _records = database
    with engine.begin() as connection:
        if mode == 'active':
            connection.execute(update(maintenance.control).values(active=True))
        else:
            connection.execute(delete(maintenance.control))
    with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_MAINTENANCE'):
        with native.Snapshot(engine):
            pytest.fail('Admitted during maintenance')
    assert operations(engine) == []
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(maintenance.control)) == (mode == 'active')


def test_host_stop_and_deadline_interrupt_without_using_root_budget(database):
    engine, records = database
    stop = Event()
    clock = [0.0]
    with native.Snapshot(engine, limits=native.Limits(batch_rows=1, lifetime_seconds=1),
            stop=stop.is_set, clock=lambda: clock[0]) as snapshot:
        stream = snapshot.batches(select(records))
        next(stream)
        stop.set()
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_STOPPED$'):
            next(stream)
    assert snapshot.acknowledged
    stop.clear()
    with native.Snapshot(engine, limits=native.Limits(lifetime_seconds=1), clock=lambda: clock[0]) as snapshot:
        clock[0] = 1.01
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_DEADLINE$'):
            rows(snapshot, select(records))
    assert snapshot.acknowledged and operations(engine) == []


def test_statement_and_lock_waits_are_bounded_and_errors_do_not_leak_sql(database):
    engine, records = database
    with native.Snapshot(engine, limits=native.Limits(statement_timeout_ms=80,
            lock_timeout_ms=40)) as snapshot:
        started = native.time.monotonic()
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_READ_FAILED$') as failure:
            rows(snapshot, select(func.pg_sleep(3)))
        assert native.time.monotonic() - started < 2
        assert 'pg_sleep' not in str(failure.value)
    with engine.begin() as blocker:
        blocker.execute(text('LOCK TABLE detailed_snapshot_fixture IN ACCESS EXCLUSIVE MODE'))
        with native.Snapshot(engine, limits=native.Limits(statement_timeout_ms=800,
                lock_timeout_ms=40)) as snapshot:
            started = native.time.monotonic()
            with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_READ_FAILED$'):
                rows(snapshot, select(records))
            assert native.time.monotonic() - started < 2
    assert operations(engine) == []


def test_abandoned_generator_is_closed_before_ack_and_no_connection_spans_context(database):
    engine, records = database
    baseline = engine.pool.checkedout()
    with native.Snapshot(engine, limits=native.Limits(batch_rows=1)) as snapshot:
        stream = snapshot.batches(select(records))
        assert len(next(stream)) == 1
    assert snapshot.acknowledged and operations(engine) == []
    assert engine.pool.checkedout() == baseline
    with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_CLOSED$'):
        next(stream)
    stream.close()


def test_unconfirmed_connection_death_never_reconnects_or_acknowledges_by_heartbeat(database):
    engine, records = database
    baseline = engine.pool.checkedout()
    snapshot = native.Snapshot(engine)
    with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_BACKEND_UNCONFIRMED$'):
        with snapshot:
            with engine.begin() as killer:
                assert killer.scalar(select(func.pg_terminate_backend(snapshot.provenance.backend_pid)))
            with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_READ_FAILED$'):
                rows(snapshot, select(records))
    assert not snapshot.acknowledged and len(operations(engine)) == 1
    assert engine.pool.checkedout() == baseline
    assert snapshot.operation_id == operations(engine)[0]['id']


def test_snapshot_connection_never_emits_dml_or_commit_and_does_not_touch_root(database):
    engine, records = database
    statements = []
    commits = []
    def record(connection, _cursor, sql, *_args):
        # Retain the actual objects: id() can be reused for a later short
        # control connection after the earlier object is garbage-collected.
        statements.append((connection, ' '.join(sql.lower().split())))
    def committed(connection):
        commits.append(connection)
    event.listen(engine, 'before_cursor_execute', record)
    event.listen(engine, 'commit', committed)
    try:
        with native.Snapshot(engine) as snapshot:
            identity = snapshot._connection
            assert rows(snapshot, select(records.c.id).where(records.c.id == 1)) == [(1,)]
    finally:
        event.remove(engine, 'before_cursor_execute', record)
        event.remove(engine, 'commit', committed)
    data = [sql for connection, sql in statements if connection is identity]
    assert data and all(sql.startswith(('select ', 'declare ', 'fetch ', 'close ')) for sql in data)
    assert all(connection is not identity for connection in commits)
    assert not any('console_read_' in sql or 'console_export_jobs' in sql for _, sql in statements)


def test_registration_lock_wait_is_bounded_and_leaves_no_operation(database):
    engine, _records = database
    with engine.begin() as blocker:
        blocker.execute(select(maintenance.control).with_for_update()).first()
        started = native.time.monotonic()
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_OPEN_FAILED$'):
            with native.Snapshot(engine, limits=native.Limits(lock_timeout_ms=40)):
                pytest.fail('Ignored maintenance admission row lock')
        assert native.time.monotonic() - started < 2
    assert operations(engine) == []


def test_ack_lock_timeout_keeps_operation_registered_after_data_transaction_closed(database):
    engine, records = database
    snapshot = native.Snapshot(engine, limits=native.Limits(lock_timeout_ms=40))
    baseline = engine.pool.checkedout()
    with engine.begin() as blocker:
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_ACK_PENDING$'):
            with snapshot:
                rows(snapshot, select(records))
                blocker.execute(select(maintenance.control).with_for_update()).first()
        assert not snapshot.acknowledged and snapshot._connection is None
        assert len(operations(engine)) == 1
    assert engine.pool.checkedout() == baseline


def test_exception_in_consumer_rolls_back_and_acknowledges_before_propagation(database):
    engine, records = database
    with pytest.raises(RuntimeError, match='Consumer failed'):
        with native.Snapshot(engine) as snapshot:
            next(snapshot.batches(select(records)))
            raise RuntimeError('Consumer failed')
    assert snapshot.acknowledged and operations(engine) == []


def test_failure_while_applying_driver_options_closes_checked_out_handle(database, monkeypatch):
    from sqlalchemy.engine import Connection
    from sqlalchemy.exc import OperationalError
    engine, _records = database
    apply = Connection.execution_options
    def fail(connection, **options):
        if options.get('postgresql_readonly'):
            raise OperationalError('driver setup', {}, RuntimeError('local failure'))
        return apply(connection, **options)
    baseline = engine.pool.checkedout()
    monkeypatch.setattr(Connection, 'execution_options', fail)
    with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_OPEN_FAILED$'):
        with native.Snapshot(engine):
            pytest.fail('Failed driver setup opened a snapshot')
    assert engine.pool.checkedout() == baseline and operations(engine) == []


@pytest.mark.parametrize('overrides', [
    {'batch_rows': True}, {'batch_rows': 0}, {'batch_rows': 8193},
    {'statement_timeout_ms': '10'}, {'statement_timeout_ms': 0},
    {'lock_timeout_ms': 2001}, {'idle_timeout_ms': 0},
    {'lifetime_seconds': float('inf')}, {'lifetime_seconds': float('nan')},
    {'lifetime_seconds': True}, {'lifetime_seconds': 86401},
])
def test_invalid_limits_fail_before_admission(overrides):
    with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_LIMITS_INVALID$'):
        replace(native.Limits(), **overrides)


def test_no_sqlite_fallback_or_silent_isolation_downgrade():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    try:
        with pytest.raises(native.Unavailable, match='^EXPORT_SNAPSHOT_POSTGRES_REQUIRED$'):
            native.Snapshot(engine)
    finally:
        engine.dispose()
