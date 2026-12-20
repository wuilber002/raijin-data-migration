from dataclasses import replace
from threading import Event

import pytest
from sqlalchemy.exc import OperationalError

from app import main, real_worker, transfer_finalizer as finalizer
from app.transfer_timing import TransferTiming
from test_restored_transfer_priority import queued, session


def test_atomic_fenced_completions_and_replay(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip("production finalizer requires PostgreSQL")
    source, wave, obj, item = queued(session, "first")
    _, _, other, second = queued(session, "second", source=source)
    batch = main.TransferDispatchBatch(source_id=source.id)
    session.add(batch)
    session.flush()
    entries = []
    for record, row in ((obj, item), (other, second)):
        row.dispatch_batch_id = batch.id
        row.state, row.lease_token = 'LEASED', 'original'
        record.state, record.transferred_at = 'TRANSFERRED', main.utcnow()
        record.delivery_integrity_status = 'OCI_ACCEPTED'
        seg = main.TransferLaneSegment(queue_item_id=row.id, source_id=source.id, wave_id=row.wave_id)
        session.add(seg)
        session.flush()
        entries.append(finalizer.Completion(row.id, row.lease_token, seg.id,
            finalizer.Delivery(record.id, record.size_bytes, record.transferred_at), main.utcnow()))
    other.delivery_integrity_status = None
    session.commit()
    with pytest.raises(RuntimeError, match='durable delivery'):
        finalizer.finalize_batch(session.bind, entries)
    session.expire_all()
    assert item.state == 'LEASED'
    other.delivery_integrity_status = 'OCI_ACCEPTED'
    second.lease_token = 'new'
    session.commit()
    with finalizer.LaneFinalizer(session.bind, TransferTiming(source.id, enabled=False)) as lane:
        lane.submit(entries)
    session.expire_all()
    assert item.state == 'TRANSFERRED' and item.lease_token is None
    assert second.lease_token == 'new' and seg.completed_at is None
    assert batch.completed_at is None
    assert real_worker._continuous_global_leased_count(session, [(second.id, 'original')]) == 1
    entries[1] = replace(entries[1], token='new')
    finalizer.finalize_batch(session.bind, entries)
    session.expire_all()
    assert second.state == 'TRANSFERRED' and seg.bytes_transferred == 1
    assert batch.state == 'COMPLETED'
    finished = batch.completed_at
    finalizer.finalize_batch(session.bind, entries)
    session.expire_all()
    assert batch.completed_at == finished


def test_async_submission_drain_and_retry_limit(monkeypatch):
    started, release = Event(), Event()
    attempts = []

    def slow(engine, entries):
        attempts.append(entries)
        started.set()
        assert release.wait(5)
        raise OperationalError(None, None, Exception("simulated disconnect"))

    monkeypatch.setattr(finalizer, 'finalize_batch', slow)
    with pytest.raises(OperationalError):
        with finalizer.LaneFinalizer(None, TransferTiming(1)) as lane:
            lane.submit([finalizer.Completion(1, 'lease', 2, None, main.utcnow())])
            assert started.wait(5)
            assert not lane.pending.done()
            release.set()
    assert len(attempts) == 2
