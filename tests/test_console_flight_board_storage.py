"""The private board envelope installs empty and never repairs partial state."""
import re
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import BigInteger, create_engine, event, inspect
from sqlalchemy.ext.compiler import compiles

from app import console_flight_board_storage as storage
from app import console_flight_board_control as control
from app import console_flight_board_requests as requests
from app import console_source_raw_epochs as raw
from test_cost_pricing_reads_postgres import pricing_postgres


@compiles(BigInteger, 'sqlite')
def sqlite_big_integer(_type, _compiler, **_kwargs):
    return 'INTEGER'


@pytest.fixture(params=['sqlite', 'postgres'])
def database(request):
    engine = (create_engine('sqlite+pysqlite:///:memory:')
              if request.param == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    yield engine
    if request.param == 'sqlite':
        engine.dispose()


def test_inactive_envelope_is_empty_idempotent_and_never_reads_domain(database):
    statements = []
    def record(_connection, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
    event.listen(database, 'before_cursor_execute', record)
    try:
        with database.begin() as connection:
            assert storage.install_inactive(connection) is True
            assert storage.empty(connection) is True
        first_ddl = [sql for sql in statements if sql.startswith('create ')]
        with database.begin() as connection:
            assert storage.install_inactive(connection) is False
            assert storage.empty(connection) is True
    finally:
        event.remove(database, 'before_cursor_execute', record)
    created_tables = [sql for sql in first_ddl if sql.startswith('create table ')]
    assert len(created_tables) == len(storage.TABLES)
    assert all(sum(('create table ' + table.name) in sql
                   for sql in created_tables) == 1
               for table in storage.TABLES)
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
                             r'(?:objects|tasks|waves|sources|restore_attempts)\b', sql)
                   for sql in statements)


def test_partial_envelope_is_preserved_and_rejected(database):
    with database.begin() as connection:
        storage.TABLES[0].create(connection)
        with pytest.raises(raw.Unavailable,
                           match='BOARD_PRIVATE_STORAGE_INCOMPATIBLE'):
            storage.install_inactive(connection)
        assert inspect(connection).has_table(storage.TABLES[0].name)
        assert not inspect(connection).has_table(storage.TABLES[-1].name)


def _request(identity, *, phase='OBJECTS', state='WORKING', seconds=0):
    at = datetime(2026, 12, 19, tzinfo=timezone.utc)
    return dict(tenant_id='tenant', source_id=identity, wave_id=1000 + identity,
        protocol=requests.PROTOCOL, generation='a' * 32,
        execution_id=f'{identity:032x}', phase=phase, state=state,
        capacity_generation=None, lane_generation=None, yield_version=None,
        cohort_waits=0, basis_json=None, created_at=at,
        updated_at=at + timedelta(seconds=seconds))


def test_disable_drains_existing_work_and_metrics_remain_bounded(database):
    at = datetime(2026, 12, 19, tzinfo=timezone.utc)
    with database.begin() as connection:
        storage.install_inactive(connection)
        assert not control.permits_admission(connection)
        assert not control.permits_work(connection)
        active = control.configure(connection, enabled=True,
            interval_seconds=5, work_budget=30, budget_milliseconds=750,
            actor=7)
        assert active['mode'] == 'ACTIVE'
        connection.execute(requests.requests.insert(), [
            _request(identity, phase='CAPTURE_BUILD' if identity % 2 else 'OBJECTS',
                     seconds=identity)
            for identity in range(1, 102)])
        status = control.status(connection, 'tenant', 'a' * 32,
            observed_at=at + timedelta(seconds=200))
        assert status['queue_depth'] == control.MAX_STATUS_ROWS
        assert status['queue_depth_at_least'] is True
        assert sum(status['phase_counts'].values()) == control.MAX_STATUS_ROWS
        assert status['oldest_duration_seconds'] == 200
        assert status['longest_wait_seconds'] == 199
        draining = control.configure(connection, enabled=False,
            interval_seconds=5, work_budget=30, budget_milliseconds=750,
            actor=7)
        assert draining['mode'] == 'DRAINING'
        assert not control.permits_admission(connection)
        assert control.permits_work(connection)
        assert control.reconcile_drain(connection)['mode'] == 'DRAINING'
        connection.execute(requests.requests.update().values(
            phase='DONE', state='DONE', updated_at=at + timedelta(seconds=250)))
        assert control.reconcile_drain(connection)['mode'] == 'DISABLED'
        assert not control.permits_work(connection)
        completed = control.status(connection, 'tenant', 'a' * 32,
            observed_at=at + timedelta(seconds=300))
        assert completed['queue_depth'] == 0
        assert completed['last_completed_duration_seconds'] == 250


def test_request_queue_indexes_are_mandatory(database):
    with database.begin() as connection:
        storage.install_inactive(connection)
        connection.exec_driver_sql(
            'DROP INDEX ix_console_board_requests_work')
        with pytest.raises(raw.Unavailable,
                           match='BOARD_REQUEST_SCHEMA_INCOMPATIBLE'):
            storage.preflight(connection, mandatory=True)


def test_managed_admission_is_closed_until_active(database, monkeypatch):
    calls = []
    monkeypatch.setattr(requests, 'request',
        lambda _connection, _current, source, wave:
            calls.append((source, wave)) or {'state': 'WORKING'})
    with database.begin() as connection:
        storage.install_inactive(connection)
        with pytest.raises(raw.Unavailable,
                           match='BOARD_PRIVATE_ADMISSION_DISABLED'):
            control.admit(connection, {}, 1, 2)
        assert calls == []
        control.configure(connection, enabled=True, interval_seconds=30,
            work_budget=40, budget_milliseconds=2000, actor=1)
        assert control.admit(connection, {}, 1, 2) == {'state': 'WORKING'}
        assert calls == [(1, 2)]
        control.configure(connection, enabled=False, interval_seconds=30,
            work_budget=40, budget_milliseconds=2000, actor=1)
        with pytest.raises(raw.Unavailable,
                           match='BOARD_PRIVATE_ADMISSION_DISABLED'):
            control.admit(connection, {}, 3, 4)
        assert calls == [(1, 2)]
