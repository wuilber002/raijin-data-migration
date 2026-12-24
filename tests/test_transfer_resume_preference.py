from datetime import timedelta

import pytest
from sqlalchemy import select

from app import express_window_reservation, transfer_resume_preference as preference
from test_restored_transfer_priority import main, queued, session, worker


def task_for(session, wave):
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    session.add(task)
    session.commit()
    return task


def test_checkpoint_wins_once_then_fresh_work_gets_a_turn(session):
    source, wave, _, fresh = queued(session, 'fresh', score=100)
    _, _, _, retry = queued(session, 'ordinary-retry', source=source, score=90)
    _, _, obj, resume = queued(session, 'checkpoint', source=source, score=1)
    retry.state = 'RETRY_WAIT'
    resume.state = 'MULTIPART_RESUME'
    obj.multipart_upload_id = 'upload'
    session.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1, etag='part',
        size_bytes=1, checksum_sha256='receipt'))
    task = task_for(session, wave)
    settings = main.runtime_settings(session)
    select_next = lambda: main.select_global_transfer_lane_candidate(session, {source.id}, record_decision=False)
    assert select_next().id == resume.id
    assert not preference.fresh_due(session)
    assert worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1) == [resume]
    session.commit()
    assert preference.fresh_due(session)
    assert select_next().id == fresh.id
    assert worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1) == [fresh]
    session.commit()
    assert not preference.fresh_due(session)
    assert select_next().id == retry.id


@pytest.mark.parametrize('case', ('safe-restore', 'urgent-restore', 'future-retry', 'paused-wave', 'uncertain-window'))
def test_global_preference_keeps_transfer_safety_gates(session, case):
    source, _, _, restore = queued(session, 'restored', restored=True, expires=True)
    recovery, wave, _, retry = queued(session, 'retry')
    retry.state = 'RETRY_WAIT'
    restore.predicted_transfer_seconds = 60
    now = main.utcnow()
    restore.restore_expires_at = now + timedelta(hours=12)
    if case == 'urgent-restore':
        restore.restore_expires_at = now + timedelta(minutes=15)
    if case == 'future-retry':
        retry.retry_at = now + timedelta(seconds=120)
    if case == 'paused-wave':
        wave.status = 'PAUSED'
    if case == 'uncertain-window':
        session.execute(express_window_reservation.reservation.insert().values(
            id=1, token='c'*32, item_id=retry.id, lease_token='old', part_count=0,
            reserved_bytes=0, valid_until=now - timedelta(minutes=1)))
    main.runtime_settings(session)
    session.commit()
    winner = main.select_global_transfer_lane_candidate(session, {source.id, recovery.id}, now)
    assert winner.id == (retry.id if case == 'safe-restore' else restore.id)
    if case == 'safe-restore':
        assert session.scalar(select(main.TransferLaneDecision.reason)).startswith(preference.REASON)
        assert preference.spend(session)
        session.commit()
        assert main.select_global_transfer_lane_candidate(session, {source.id, recovery.id}, now).id == restore.id
    assert retry.state == 'RETRY_WAIT'


def test_resume_only_backlog_can_keep_workers_busy(session):
    source, wave, _, first = queued(session, 'first-review')
    _, _, _, second = queued(session, 'next-review', source=source)
    first.state = second.state = 'RETRY_WAIT'
    task = task_for(session, wave)
    settings = main.runtime_settings(session)
    assert preference.spend(session)
    session.commit()
    assert worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=2) == [first, second]
    assert preference.fresh_due(session)


def test_urgent_only_does_not_claim_safe_restore_as_urgent(session):
    source, _, _, item = queued(session, 'restore-check', restored=True, expires=True)
    now = main.utcnow()
    item.predicted_transfer_seconds = 60
    item.restore_expires_at = now + timedelta(hours=12)
    main.runtime_settings(session)
    select_urgent = lambda: main.select_global_transfer_lane_candidate(
        session, {source.id}, now, restored_only=True, urgent_only=True, record_decision=False)
    assert select_urgent() is None
    item.restore_expires_at = now + timedelta(minutes=15)
    session.flush()
    assert select_urgent().id == item.id


def test_checkpoint_is_preferred_across_sources(session):
    source, _, _, retry = queued(session, 'retry-first', score=99)
    other, _, obj, resumed = queued(session, 'checkpoint-second', score=1)
    retry.state, resumed.state, obj.multipart_upload_id = 'RETRY_WAIT', 'MULTIPART_RESUME', 'upload'
    session.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1, etag='part',
        size_bytes=1, checksum_sha256='receipt'))
    session.commit()
    assert main.select_global_transfer_lane_candidate(
        session, {source.id, other.id}, record_decision=False).id == resumed.id
