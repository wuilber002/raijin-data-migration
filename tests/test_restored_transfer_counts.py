"""Restore release accounting against real local DBs, without provider calls."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from sqlalchemy import event, func, select
from sqlalchemy.orm import sessionmaker

from app import main
from test_restored_transfer_priority import queued, session


def restored_wave(session, count=3):
    source, wave, _, item = queued(session, 'restore-counts', restored=True, expires=True)
    session.delete(item)
    session.add_all([main.ObjectRecord(source_id=source.id, wave_id=wave.id,
        object_key=f'restored-{index}', size_bytes=10, storage_class='DEEP_ARCHIVE',
        state=main.ObjectState.RESTORED) for index in range(count-1)])
    main.runtime_settings(session)
    session.commit()
    return wave


def test_release_count_is_exact_positive_and_idempotent(session):
    wave = restored_wave(session)
    assert main.enqueue_available_transfer_objects(session, wave) == 3
    assert main.enqueue_available_transfer_objects(session, wave) == 0
    assert session.scalar(select(func.count(main.TransferQueueItem.id))) == 3
    messages = list(session.scalars(select(main.Event.message).where(
        main.Event.kind == 'CONTINUOUS_TRANSFER_ITEMS_READY')))
    assert messages == ['Raikou released 3 restored object(s) to the continuous transfer lane']


def test_pg_release_never_uses_indeterminate_driver_rowcount(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL ON CONFLICT/RETURNING driver contract')
    wave = restored_wave(session)
    execute = session.execute
    class IndeterminateCount:
        rowcount = -1
        def __init__(self, actual):
            self.actual = actual
        def scalar_one_or_none(self):
            return self.actual.scalar_one_or_none()
    def wrapped(statement, *args, **kwargs):
        value = execute(statement, *args, **kwargs)
        if getattr(statement, 'is_insert', False) and statement.table.name == 'transfer_queue_items':
            assert statement._returning, 'Only actually inserted identities prove the release count'
            return IndeterminateCount(value)
        return value
    monkeypatch.setattr(session, 'execute', wrapped)
    assert main.enqueue_available_transfer_objects(session, wave) == 3
    assert main.enqueue_available_transfer_objects(session, wave) == 0


def test_cancelled_identity_reactivation_is_counted_once(session):
    source, wave, obj, item = queued(session, 'reactivate', restored=True, expires=True)
    identity = item.id
    item.state = main.TransferQueueState.CANCELLED
    session.commit()
    assert main.enqueue_available_transfer_objects(session, wave) == 1
    assert main.enqueue_available_transfer_objects(session, wave) == 0
    assert session.scalar(select(main.TransferQueueItem.id)) == identity
    assert session.get(main.TransferQueueItem, identity).state == main.TransferQueueState.READY


def test_release_keeps_the_bounded_admission_page(session):
    wave = restored_wave(session, count=1001)
    assert main.enqueue_available_transfer_objects(session, wave) == 1000
    assert main.enqueue_available_transfer_objects(session, wave) == 1
    assert main.enqueue_available_transfer_objects(session, wave) == 0


def test_concurrent_pg_release_counts_only_the_winning_inserts(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL concurrent uniqueness and ON CONFLICT contract')
    wave = restored_wave(session)
    identity, engine = wave.id, session.get_bind()
    barrier = Barrier(2, timeout=15)
    def after_select(_connection, _cursor, sql, _parameters, _context, _many):
        if 'FROM objects LEFT OUTER JOIN transfer_queue_items AS' in sql:
            barrier.wait()
    def release():
        with sessionmaker(bind=engine)() as other:
            value = main.enqueue_available_transfer_objects(other, other.get(main.Wave, identity))
            other.commit()
            return value
    event.listen(engine, 'after_cursor_execute', after_select)
    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(release) for _ in range(2)]
            counts = [future.result(timeout=30) for future in futures]
    finally:
        event.remove(engine, 'after_cursor_execute', after_select)
    assert sorted(counts) == [0, 3]
    assert session.scalar(select(func.count(main.TransferQueueItem.id))) == 3
    assert list(session.scalars(select(main.Event.message).where(
        main.Event.kind == 'CONTINUOUS_TRANSFER_ITEMS_READY'))) == [
            'Raikou released 3 restored object(s) to the continuous transfer lane']
