from datetime import timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from app import express_admission, express_priority as priority, express_window_reservation as windows
from app import main, maintenance, real_worker as worker
from test_express_priority import prepare, snapshot
from test_restored_transfer_priority import queued, session


@pytest.fixture
def dispatch(session, monkeypatch):
    source, wave, obj, item, run, config = prepare(session, 'p0-dispatch')
    priority.freeze(session, wave, run, config, source)
    obj.etag = 'source'
    obj.size_bytes = item.size_bytes = 20 * 1024**2
    item.state = 'READY'
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    session.add_all([task, main.RuntimeLaneControlState(id=1, approved_workers=4, effective_worker_cap=4)])
    settings = main.runtime_settings(session)
    session.commit()
    windows.metadata.create_all(session.bind)
    sessions = sessionmaker(bind=session.bind)
    monkeypatch.setattr(worker, 'SessionLocal', sessions)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    point = snapshot(main.utcnow())
    monkeypatch.setattr(priority, 'published', lambda *_, **__: point)
    monkeypatch.setattr(express_admission, 'awaiting_capture', lambda *_: False)
    assert worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1) == [item]
    session.commit()
    gate = worker.express_dispatch_options(session, item, source)['express_window']
    session.rollback()
    return sessions, source, item, gate, point


@pytest.mark.parametrize('change, reason', [
    ('scope', 'SCOPE_CHANGED'), ('revision', 'SCOPE_CHANGED'), ('lease', 'LEASE_LOST'), ('maintenance', 'MAINTENANCE_ACTIVE'),
    ('pressure', 'RESTORE_RISK'), ('stale', 'UNKNOWN_VERSION'),
])
def test_each_dispatch_window_revalidates_after_a_durable_batch(dispatch, monkeypatch, change, reason):
    sessions, source, item, gate, point = dispatch
    gate.check_unresolved()
    with gate.admit((1024**2,)):
        with sessions() as db:
            assert db.scalar(select(windows.reservation.c.item_id)) == item.id
    with sessions.begin() as db:
        assert db.scalar(select(windows.reservation.c.id)) is None
        if change == 'scope':
            db.get(main.Source, source.id).destination_bucket = 'changed'
        if change == 'revision':
            db.get(main.ObjectRecord, item.object_id).etag = 'replacement'
        if change == 'lease':
            db.get(main.TransferQueueItem, item.id).lease_token = 'replaced'
    if change == 'maintenance':
        maintenance.enter(sessions.kw['bind'], actor='fixture', reason='test pause')
    if change == 'pressure':
        monkeypatch.setattr(priority, 'risk_pending', lambda *_: True)
    if change == 'stale':
        point['payload']['valid_until'] = point['computed_at'] - timedelta(seconds=1)
    with pytest.raises(windows.WindowUnavailable, match=reason):
        with gate.admit(()):
            pytest.fail('commit started after a veto')
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.id)) is None


def test_uncertain_dispatch_blocks_only_express_and_cannot_regrant(dispatch):
    sessions, source, item, gate, _ = dispatch
    with pytest.raises(TimeoutError):
        with gate.admit((1024**2,)):
            raise TimeoutError('outcome unknown')
    with sessions() as db:
        _, _, _, normal = queued(db, 'normal')
        assert worker.express_dispatch_options(db, normal, db.get(main.Source, normal.source_id)) == {}
        assert db.scalar(select(windows.reservation.c.item_id)) == item.id
        parked = db.get(main.TransferQueueItem, item.id)
        parked.state, parked.lease_token = 'MULTIPART_RESUME', None
        db.flush()
        assert priority.candidate(db, {source.id}, main.utcnow(), claim=True) is None
        db.commit()
    with pytest.raises(windows.WindowUnavailable, match='WINDOW_ALREADY_RESERVED'):
        gate.check_unresolved()
