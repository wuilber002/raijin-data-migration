"""Real local PG proof: live snapshot vs crash, without heartbeat expiry."""
import json
import os
import subprocess
import sys
import time
import tracemalloc
import uuid

import pytest
from fastapi import HTTPException
from sqlalchemy import event, insert, select, text, update
from sqlalchemy.exc import DBAPIError, OperationalError

from app import maintenance as m, inventory_csv as export
from test_maintenance_postgres import postgres


@pytest.fixture
def database(postgres, monkeypatch):
    # Advisory slots are database-wide, unlike the isolated test schemas.
    monkeypatch.setattr(export, 'SLOT_KEY', uuid.uuid4().int % (2**63))
    with postgres.begin() as connection:
        connection.exec_driver_sql('CREATE TABLE events (id BIGSERIAL PRIMARY KEY, kind TEXT, message TEXT, created_at TIMESTAMPTZ)')
        connection.exec_driver_sql('CREATE TABLE inventory_fence_fixture (id INTEGER PRIMARY KEY, body TEXT)')
        connection.exec_driver_sql("INSERT INTO inventory_fence_fixture VALUES (1, 'before')")
    return postgres


def held(engine):
    state = m.enter(engine, actor='local-test', reason='inventory fence')
    for component in m.COMPONENTS:
        assert m.admit(engine, component, worker=True) is None
    return state


def active(engine):
    with engine.connect() as connection:
        return connection.execute(select(m.operations)).mappings().all()


def test_snapshot_is_repeatable_read_and_uses_the_same_transaction_guard(database):
    baseline = database.pool.checkedout()
    with export.snapshot(database) as connection:
        operation, = active(database)
        assert operation['component'] == export.COMPONENT
        assert connection.scalar(text('SHOW transaction_read_only')) == 'on'
        assert connection.scalar(text('SHOW transaction_isolation')) == 'repeatable read'
        assert connection.scalar(text('SELECT body FROM inventory_fence_fixture')) == 'before'
        with database.begin() as writer:
            writer.exec_driver_sql("UPDATE inventory_fence_fixture SET body='after'")
            assert writer.scalar(text('SELECT pg_try_advisory_xact_lock(:key)'),
                                 {'key': export.lock_key(operation['id'])}) is False
        assert connection.scalar(text('SELECT body FROM inventory_fence_fixture')) == 'before'
    assert not active(database)
    assert database.pool.checkedout() == baseline


def test_snapshot_cannot_mutate_operational_data_or_reconnect(database):
    with export.snapshot(database) as connection:
        with pytest.raises(DBAPIError):
            connection.exec_driver_sql("UPDATE inventory_fence_fixture SET body='forbidden'")
        with pytest.raises(DBAPIError):
            connection.exec_driver_sql('SELECT 1')
    with database.connect() as connection:
        assert connection.scalar(text('SELECT body FROM inventory_fence_fixture')) == 'before'
    assert not active(database)


def test_old_but_live_read_is_never_reaped_and_maintenance_cancels_at_checkpoint(database):
    with export.snapshot(database):
        operation, = active(database)
        with database.begin() as connection:
            connection.execute(update(m.operations).values(started_at=m.now().replace(year=2000)))
        held(database)
        for _ in range(2):
            state = m.status(database, inspect_work=False)
            assert not state['quiescent']
            assert 'recovered_http_exports' not in state
            assert active(database)[0]['id'] == operation['id']
        with pytest.raises(HTTPException) as raised:
            export._check(database, time.monotonic() + 10)
        assert raised.value.status_code == 423
    assert m.status(database, inspect_work=False)['quiescent']


def test_only_one_snapshot_builds_at_a_time(database):
    with export.snapshot(database):
        with pytest.raises(HTTPException) as raised:
            with export.snapshot(database):
                pytest.fail('Second snapshot was admitted')
        assert raised.value.status_code == 429
        assert len(active(database)) == 1
    assert not active(database)


def test_crashed_process_is_reconciled_automatically_with_durable_evidence(database):
    with database.connect() as connection:
        schema = connection.scalar(text('SELECT current_schema()'))
    script = '''
import os
from sqlalchemy import create_engine
from app import inventory_csv
inventory_csv.SLOT_KEY = int(os.environ['LOCAL_FIXTURE_SLOT'])
engine = create_engine(os.environ['LOCAL_FIXTURE_URL'], connect_args={"options": "-c search_path=" + os.environ['LOCAL_FIXTURE_SCHEMA']})
with inventory_csv.snapshot(engine):
    os._exit(0)  # Emulate SIGKILL/OOM: no Python finally or acknowledgement.
'''
    environment = dict(os.environ, LOCAL_FIXTURE_URL=database.url.render_as_string(hide_password=False),
                       LOCAL_FIXTURE_SCHEMA=schema, LOCAL_FIXTURE_SLOT=str(export.SLOT_KEY))
    subprocess.run([sys.executable, '-c', script], env=environment, check=True, timeout=10,
                   stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    operation, = active(database)
    entered = held(database)
    for _ in range(20):
        state = m.status(database, inspect_work=False)
        if state['quiescent']:
            break
        time.sleep(.05)
    assert state['quiescent'] and state['active'] and state['state'] == 'QUIESCENT'
    assert state['execution_id'] == entered['execution_id']
    assert state['recovered_http_exports'][0]['operation_id'] == operation['id']
    assert not active(database)
    with database.connect() as connection:
        audit, = connection.execute(text("SELECT message FROM events WHERE kind='HTTP_INVENTORY_EXPORT_RECOVERED'")).scalars()
        assert json.loads(audit)['evidence'] == 'readonly-snapshot-transaction-ended'
        assert connection.scalar(text('SELECT continuous_transfer_drain_requested FROM runtime_settings')) is True
    assert 'recovered_http_exports' not in m.status(database, inspect_work=False)
    with database.connect() as connection:
        assert connection.scalar(text('SELECT count(*) FROM events')) == 1


def test_lost_connection_with_live_python_process_is_fenced_and_safe_to_reconcile(database, monkeypatch):
    original_owner = m.PROCESS_ID
    def missing_ack(*args):
        raise OperationalError('ack unavailable', {}, Exception('test'))
    monkeypatch.setattr(export, '_finish', missing_ack)
    with export.snapshot(database) as connection:
        pid = connection.scalar(text('SELECT pg_backend_pid()'))
        with database.begin() as admin:
            assert admin.scalar(text('SELECT pg_terminate_backend(:pid)'), {'pid': pid})
        with pytest.raises(DBAPIError):
            connection.exec_driver_sql('SELECT 1')
    assert len(active(database)) == 1
    held(database)
    assert m.status(database, inspect_work=False)['quiescent']
    assert original_owner == m.PROCESS_ID


@pytest.mark.parametrize('scenario', ['legacy', 'worker', 'other-http', 'future-generation',
                                     'updating', 'invalid-token', 'unknown-state'])
def test_unproven_or_non_protocol_operations_are_preserved(database, scenario):
    entered = held(database)
    component = {'legacy': export.LEGACY_COMPONENT, 'worker': 'raiju',
                 'other-http': 'HTTP GET /api/other.csv'}.get(scenario, export.COMPONENT)
    identity = 'not-a-v1-token' if scenario == 'invalid-token' else uuid.uuid4().hex
    with database.begin() as connection:
        connection.execute(insert(m.operations).values(id=identity, component=component,
            process_id=uuid.uuid4().hex, started_at=m.now().replace(year=2000),
            generation=entered['generation'] + (1 if scenario == 'future-generation' else 0)))
    if scenario == 'updating':
        m.mark(database, 'UPDATING', execution_id=entered['execution_id'])
    elif scenario == 'unknown-state':
        with database.begin() as connection:
            connection.execute(update(m.control).values(state='UNKNOWN'))
    state = m.status(database, inspect_work=False)
    assert not state['quiescent'] and active(database)[0]['id'] == identity
    assert 'recovered_http_exports' not in state


def test_recovery_and_audit_are_atomic_and_database_errors_fail_closed(database):
    held(database)
    identity = uuid.uuid4().hex
    with database.begin() as connection:
        connection.execute(insert(m.operations).values(id=identity, component=export.COMPONENT,
            process_id=uuid.uuid4().hex, started_at=m.now(), generation=0))
    def fail_audit(_connection, _cursor, statement, _params, _context, _many):
        if statement.startswith('INSERT INTO events'):
            raise OperationalError('audit failed', {}, Exception('test'))
    event.listen(database, 'before_cursor_execute', fail_audit)
    try:
        with pytest.raises(OperationalError):
            m.status(database, inspect_work=False)
    finally:
        event.remove(database, 'before_cursor_execute', fail_audit)
    assert active(database)[0]['id'] == identity
    assert m.status(database, inspect_work=False)['quiescent']


def test_large_inventory_is_spooled_with_bounded_python_memory(database):
    # Model/route import is startup cost, not memory retained per export.
    from app import main
    assert main.ObjectRecord.__tablename__ == 'objects'
    # Real DB-side payload generation: do not allocate a Python seed inventory.
    with database.begin() as connection:
        connection.exec_driver_sql('CREATE TABLE sources (id BIGINT PRIMARY KEY)')
        connection.exec_driver_sql('INSERT INTO sources VALUES (1)')
        connection.exec_driver_sql('''CREATE TABLE objects (
            id BIGSERIAL PRIMARY KEY, source_id BIGINT, object_key VARCHAR(2048),
            destination_object_key VARCHAR(2048), version_id VARCHAR(1024), size_bytes BIGINT,
            etag VARCHAR(128), storage_class VARCHAR(64), archive_status VARCHAR(32),
            last_modified TIMESTAMPTZ, state TEXT, delivery_integrity_status TEXT,
            delivery_integrity_verified_at TIMESTAMPTZ, wave_id BIGINT, metadata_json TEXT,
            tags_json TEXT, is_current_revision BOOLEAN)''')
        connection.exec_driver_sql('CREATE INDEX ON objects (source_id, object_key, id)')
        connection.exec_driver_sql('''INSERT INTO objects (source_id,object_key,size_bytes,state,
            metadata_json,tags_json,is_current_revision)
            SELECT 1, lpad(i::text, 8, '0'), 1, 'DISCOVERED', repeat('x', 1024), '{}', true
            FROM generate_series(1, 16000) i''')
    response = None
    tracemalloc.start()
    try:
        response = export.export(database, 1)
        _, peak = tracemalloc.get_traced_memory()
        assert int(response.headers['content-length']) > 16 * 1024**2
        assert peak < 8 * 1024**2, peak
        assert not active(database)
        assert database.pool.checkedout() == 0
        print(f'inventory CSV: bytes={response.headers["content-length"]}, Python peak={peak}')
    finally:
        tracemalloc.stop()
        if response is not None:
            response.close()
