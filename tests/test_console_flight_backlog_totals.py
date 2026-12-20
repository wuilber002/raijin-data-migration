import json

import pytest
from sqlalchemy import create_engine, select

from app import console_flight_backlog_totals as backlog
from app import console_queue_index as queue
from app import console_read_models as rm
from app import console_source_raw_epochs as raw


CURRENT = {'tenant_id': 'tenant-a', 'generation': 'a' * 32, 'version': 1}


def payload(source, wave, size, progress):
    return json.dumps({'panel_version': 1, 's': source, 'w': wave,
                       'b': size, 'p': progress, 't': 'TRANSFERRING'},
                      sort_keys=True, separators=(',', ':'))


def setup():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        backlog.metadata.create_all(connection)
        queue.positions.create(connection)
        rm.ledger.create(connection)
        connection.execute(queue.positions.insert(), [dict(
            tenant_id='tenant-a', entity_id=identity, source_id=source,
            wave_id=wave, object_id=obj, project_id=None, state=state,
            size_bytes=size, priority_score=1, priority_band='NORMAL',
            available_at=None, expires_at=None, expires_unknown=True,
            retry_at=None, eligible=True)
            for identity, source, wave, obj, state, size in (
                (1, 10, 100, 1000, 'READY', 100),
                (2, 10, 100, 1001, 'LEASED', 200),
                (3, 20, 200, 2000, 'MULTIPART_RESUME', 300))])
        connection.execute(rm.ledger.insert(), [dict(
            tenant_id='tenant-a', entity_type='objects', entity_id=identity,
            payload_json=payload(source, wave, size, progress))
            for identity, source, wave, size, progress in (
                (1000, 10, 100, 100, 0),
                (1001, 10, 100, 200, 50),
                (2000, 20, 200, 300, 125))])
        backlog.request(connection, CURRENT)
    return engine


def test_root_reuses_catalog_check_only_inside_its_turn(monkeypatch):
    engine = setup()
    with engine.begin() as connection:
        backlog.preflight(connection, mandatory=True)
        calls = []
        monkeypatch.setattr(backlog, 'preflight',
                            lambda conn, *, mandatory: calls.append(mandatory))
        assert backlog._pending_checked(connection, CURRENT)
        assert backlog._sync_checked(connection, CURRENT, [('objects', 1000)]) == 1
        assert not calls
        assert backlog.work_pending(connection, CURRENT)
        assert backlog.sync(connection, CURRENT, []) == 0
        assert calls == [True, True]


def test_replay_is_paged_and_totals_exact_remaining_bytes():
    engine = setup()
    with engine.begin() as connection:
        assert backlog.advance(connection, CURRENT, 2) == 2
        with pytest.raises(raw.Unavailable, match='NOT_READY'):
            backlog.source_total(connection, CURRENT, 10)
    with engine.begin() as connection:
        assert backlog.advance(connection, CURRENT, 2) == 1
        assert backlog.advance(connection, CURRENT, 2) == 0
        assert backlog.source_total(connection, CURRENT, 10) == {
            'object_count': 2, 'size_bytes': 300,
            'progress_bytes': 50, 'remaining_bytes': 250}
        assert backlog.source_total(connection, CURRENT, 20) == {
            'object_count': 1, 'size_bytes': 300,
            'progress_bytes': 125, 'remaining_bytes': 175}


def test_object_progress_and_queue_removal_compensate_same_totals():
    engine = setup()
    with engine.begin() as connection:
        while backlog.work_pending(connection, CURRENT):
            backlog.advance(connection, CURRENT, 100)
        connection.execute(rm.ledger.update().where(
            rm.ledger.c.entity_type == 'objects',
            rm.ledger.c.entity_id == 1001).values(
                payload_json=payload(10, 100, 200, 120)))
        backlog.sync(connection, CURRENT, {('objects', 1001): True})
        assert backlog.source_total(connection, CURRENT, 10)['remaining_bytes'] == 180
        connection.execute(queue.positions.delete().where(
            queue.positions.c.entity_id == 1))
        backlog.sync(connection, CURRENT, {('transfer_queue_items', 1): None})
        assert backlog.source_total(connection, CURRENT, 10) == {
            'object_count': 1, 'size_bytes': 200,
            'progress_bytes': 120, 'remaining_bytes': 80}


def test_invalid_object_owner_is_preserved_and_blocks_reader():
    engine = setup()
    with engine.begin() as connection:
        connection.execute(rm.ledger.update().where(
            rm.ledger.c.entity_type == 'objects',
            rm.ledger.c.entity_id == 1000).values(
                payload_json=payload(99, 100, 100, 0)))
        while backlog.work_pending(connection, CURRENT):
            backlog.advance(connection, CURRENT, 100)
        with pytest.raises(raw.Unavailable, match='INPUT_INCOMPATIBLE'):
            backlog.source_total(connection, CURRENT, 10)
        assert connection.scalar(select(backlog.items.c.valid).where(
            backlog.items.c.queue_id == 1)) is False


def test_partial_storage_fails_closed_without_repair():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        backlog.items.create(connection)
        with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
            backlog.preflight(connection)
