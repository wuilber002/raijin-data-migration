"""Bounded inventory compatibility download; synthetic local fixtures only."""
import asyncio
import csv
from datetime import datetime
import io
import threading
import tracemalloc

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import event, insert, select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from test_maintenance_http import http_runtime, client_for
from app import main, maintenance as m, inventory_csv as csv_export


@pytest.fixture
def inventory(http_runtime, monkeypatch):
    engine, _ = http_runtime
    monkeypatch.setattr('app.console_export_http.legacy_detailed_redirect', lambda *args: None)
    monkeypatch.setattr(csv_export, '_slots', threading.BoundedSemaphore(2))
    monkeypatch.setattr(csv_export, 'BATCH_ROWS', 3)
    with engine.begin() as connection:
        m.locked_control(connection)
        source_id = connection.execute(insert(main.Source).values(name='csv', s3_bucket='local',
            aws_region='us-east-1', destination_bucket='local').returning(main.Source.id)).scalar_one()
        for index in range(12):
            connection.execute(insert(main.ObjectRecord).values(source_id=source_id,
                object_key=f'files/{index // 2:02d},"á\n', size_bytes=index,
                destination_object_key='destination' if index % 2 else '',
                version_id='v1' if index % 2 else None,
                last_modified=datetime(2026, 12, 8, 12, 0),
                delivery_integrity_status='VERIFIED' if index % 2 else None,
                delivery_integrity_verified_at=datetime(2026, 12, 8, 12, 1) if index % 2 else None,
                metadata_json='{"unicode":"á,\\n"}', tags_json='{}',
                is_current_revision=index != 10))
    return engine, source_id


def legacy_bytes(engine, source_id):
    output = io.StringIO(newline='')
    writer = csv.writer(output, lineterminator='\n')
    writer.writerow(csv_export.HEADER)
    with Session(engine) as session:
        for obj in session.scalars(select(main.ObjectRecord).where(
                main.ObjectRecord.source_id == source_id, main.ObjectRecord.is_current_revision.is_(True)
                ).order_by(main.ObjectRecord.object_key, main.ObjectRecord.id)):
            writer.writerow([obj.object_key, main.object_destination_key(obj), obj.version_id or '',
                obj.size_bytes, obj.etag or '', obj.storage_class or '', obj.archive_status or '',
                obj.last_modified.isoformat() if obj.last_modified else '', obj.state,
                obj.delivery_integrity_status or '',
                obj.delivery_integrity_verified_at.isoformat() if obj.delivery_integrity_verified_at else '',
                obj.wave_id or '', obj.metadata_json, obj.tags_json])
    return output.getvalue().encode()


def assert_clean(engine):
    with engine.connect() as connection:
        assert not connection.execute(select(m.operations)).all()
    assert csv_export._slots.acquire(blocking=False)
    assert csv_export._slots.acquire(blocking=False)
    csv_export._slots.release()
    csv_export._slots.release()


def test_exact_legacy_csv_bytes_bounded_indexed_queries_and_no_orm_hydration(inventory):
    engine, identity = inventory
    expected = legacy_bytes(engine, identity)
    statements = []
    def capture(_conn, _cursor, statement, _params, _context, _many):
        if 'FROM objects' in statement:
            statements.append(statement)
            assert 'LIMIT' in statement and 'OFFSET' not in statement.replace('LIMIT ? OFFSET ?', 'LIMIT ?')
            assert 'substr(objects.metadata_json' in statement and 'substr(objects.tags_json' in statement
            assert 'objects.multipart_parts_json' not in statement
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        response = client_for('VIEWER').get(f'/api/sources/{identity}/inventory.csv')
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert response.status_code == 200
    assert response.content == expected
    assert int(response.headers['content-length']) == len(expected)
    assert 'no-store' in response.headers['cache-control']
    assert len(statements) == 4
    assert_clean(engine)


def test_authentication_is_not_bypassed_by_special_admission(inventory):
    engine, identity = inventory
    assert TestClient(main.app).get(f'/api/sources/{identity}/inventory.csv').status_code == 401
    assert_clean(engine)


def test_generic_policy_still_guards_csvs_without_the_fenced_route_handler():
    assert m.request_requires_admission('/api/sources/34/inventory.csv', 'GET')
    for path, method in [('/api/sources/34/inventory.csv', 'POST'),
                         ('/api/sources/34/inventory.csv/extra', 'POST'),
                         ('/api/sources/34/inventory.csv', 'HEAD'),
                         ('/api/migration-projects/1/inventory.csv', 'GET'),
                         ('/api/tasks.csv', 'GET')]:
        assert m.request_requires_admission(path, method)


@pytest.mark.parametrize('spelling', ['{}', '+{}', '0{}'])
def test_inventory_route_has_exactly_one_fenced_admission_even_with_integer_aliases(inventory, monkeypatch, spelling):
    engine, identity = inventory
    def duplicate_guard(*args, **kwargs):
        raise AssertionError('Generic HTTP admission duplicated the read-only fence')
    monkeypatch.setattr(m, 'admit', duplicate_guard)
    assert client_for('VIEWER').get(f'/api/sources/{spelling.format(identity)}/inventory.csv').status_code == 200
    assert_clean(engine)


def test_maintenance_blocks_before_file_is_published(inventory):
    engine, identity = inventory
    m.enter(engine, actor='test', reason='block CSV')
    response = client_for('VIEWER').get(f'/api/sources/{identity}/inventory.csv')
    assert response.status_code == 423 and 'content-disposition' not in response.headers
    assert_clean(engine)


def test_maintenance_entering_between_pages_cancels_build_preserving_policy(inventory, monkeypatch):
    engine, identity = inventory
    check = csv_export._check
    calls = []
    def enter(engine, deadline):
        calls.append(1)
        if len(calls) == 2:
            m.enter(engine, actor='test', reason='checkpoint')
        check(engine, deadline)
    monkeypatch.setattr(csv_export, '_check', enter)
    response = client_for('VIEWER').get(f'/api/sources/{identity}/inventory.csv')
    assert response.status_code == 423 and 'content-disposition' not in response.headers
    with engine.connect() as connection:
        assert connection.scalar(select(m.control.c.active)) is True
        assert connection.scalar(select(main.RuntimeSettings.continuous_transfer_drain_requested)) is True
    assert_clean(engine)


@pytest.mark.parametrize('scenario', ['size', 'timeout', 'sql', 'disk', 'metadata', 'tags', 'missing'])
def test_failures_return_no_partial_file_and_release_resources(inventory, monkeypatch, scenario):
    engine, identity = inventory
    if scenario == 'size':
        monkeypatch.setenv('RAIJIN_INVENTORY_CSV_MAX_BYTES', '1024')
    elif scenario == 'timeout':
        monkeypatch.setenv('RAIJIN_INVENTORY_CSV_SECONDS', '1')
        clock = iter([0, 2])
        monkeypatch.setattr(csv_export, '_clock', lambda: next(clock, 2))
    elif scenario in {'metadata', 'tags'}:
        with engine.begin() as connection:
            column = main.ObjectRecord.metadata_json if scenario == 'metadata' else main.ObjectRecord.tags_json
            connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.source_id == identity)
                .values({column: 'x' * (csv_export.CELL_CHARS + 1)}))
    elif scenario == 'sql':
        def failure(*_args):
            raise OperationalError('private SQL must not leak', {}, Exception('secret'))
        monkeypatch.setattr(csv_export, '_check', failure)
    elif scenario == 'disk':
        monkeypatch.setattr(csv_export.tempfile, 'TemporaryFile', lambda **kwargs: (_ for _ in ()).throw(OSError('disk')))
    elif scenario == 'missing':
        identity = 99999
    response = client_for('VIEWER').get(f'/api/sources/{identity}/inventory.csv')
    assert response.status_code == (413 if scenario in {'size', 'metadata', 'tags'} else 404 if scenario == 'missing' else 503)
    assert 'content-disposition' not in response.headers
    assert 'private SQL' not in response.text and 'secret' not in response.text
    assert_clean(engine)


@pytest.mark.parametrize('value', ['nan', '0', '-1', '601', '99999999999999999999'])
def test_invalid_limits_fail_closed(inventory, monkeypatch, value):
    engine, identity = inventory
    monkeypatch.setenv('RAIJIN_INVENTORY_CSV_SECONDS', value)
    assert client_for('VIEWER').get(f'/api/sources/{identity}/inventory.csv').status_code == 503
    assert_clean(engine)


def test_concurrency_is_bounded(inventory):
    engine, identity = inventory
    csv_export._slots.acquire()
    csv_export._slots.acquire()
    try:
        assert client_for('VIEWER').get(f'/api/sources/{identity}/inventory.csv').status_code == 429
    finally:
        csv_export._slots.release()
        csv_export._slots.release()
    assert_clean(engine)


def test_oversized_database_cell_is_not_loaded_into_python(inventory, monkeypatch):
    engine, identity = inventory
    with engine.begin() as connection:
        connection.execute(update(main.ObjectRecord).values(metadata_json='x' * (8 * 1024**2)))
    tracemalloc.start()
    try:
        with pytest.raises(HTTPException) as raised:
            csv_export.export(engine, identity)
        assert raised.value.status_code == 413
        _, peak = tracemalloc.get_traced_memory()
        assert peak < 3 * 1024**2
    finally:
        tracemalloc.stop()
    assert_clean(engine)


def test_disconnect_before_first_body_chunk_closes_file_and_releases_slot(inventory):
    engine, identity = inventory
    response = csv_export.export(engine, identity)
    async def send(_message):
        raise RuntimeError('client disconnected')
    async def receive():
        await asyncio.sleep(10)
    with pytest.raises(Exception) as raised:
        asyncio.run(response({'type': 'http', 'asgi': {'spec_version': '2.4'}}, receive, send))
    def disconnected(error):
        return (isinstance(error, RuntimeError) and str(error) == 'client disconnected'
                or any(disconnected(child) for child in getattr(error, 'exceptions', ())))
    assert disconnected(raised.value)
    assert response.file.closed
    assert_clean(engine)


def test_download_has_no_database_blocker_or_snapshot(inventory):
    engine, identity = inventory
    response = csv_export.export(engine, identity)
    with engine.connect() as connection:
        assert not connection.execute(select(m.operations)).all()
    assert engine.pool.checkedout() == 0
    m.enter(engine, actor='test', reason='download already prepared')
    for component in m.COMPONENTS:
        m.admit(engine, component, worker=True)
    assert m.status(engine)['quiescent']
    response.close()


def test_internal_body_iteration_without_asgi_still_closes_file(monkeypatch):
    monkeypatch.setattr(csv_export, '_slots', threading.BoundedSemaphore(1))
    csv_export._slots.acquire()
    file = io.BytesIO(b'complete\n')
    response = csv_export.Download(file, 9, 1, 1)
    async def content():
        return b''.join([body async for body in response.body_iterator])
    assert asyncio.run(content()) == b'complete\n'
    assert file.closed and csv_export._slots.acquire(blocking=False)
    # ASGI finally may run after the generator finally; release exactly once.
    response.close()
    assert not csv_export._slots.acquire(blocking=False)


def test_slow_download_timeout_releases_file_without_waiting_indefinitely(monkeypatch):
    monkeypatch.setattr(csv_export, '_slots', threading.BoundedSemaphore(1))
    csv_export._slots.acquire()
    file = io.BytesIO(b'complete\n')
    response = csv_export.Download(file, 9, 1, .01)
    async def send(message):
        if message['type'] == 'http.response.body':
            await asyncio.sleep(10)
    async def receive():
        await asyncio.sleep(10)
    with pytest.raises(TimeoutError):
        asyncio.run(response({'type': 'http', 'asgi': {'spec_version': '2.4'}}, receive, send))
    assert file.closed and csv_export._slots.acquire(blocking=False)
