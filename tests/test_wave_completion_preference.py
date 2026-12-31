"""Completion preference never replaces eligibility, expiry risk or safe claims."""
from datetime import timedelta

import pytest
from sqlalchemy import event, select

from app import source_wave_statistics as stats, wave_completion_preference as completion
from test_restored_transfer_priority import main, queued, session, worker


def point(session, wave, **changes):
    now = main.utcnow()
    values = dict(source_id=wave.source_id, created_at=wave.created_at, status=wave.status,
        observed_at=now, next_check=now+timedelta(seconds=30), failures=0,
        metrics=dict(objects=100, bytes=1000, transferred_objects=99, transferred_bytes=990))
    values.update(changes)
    session.execute(stats.points.insert().values(wave_id=wave.id, **values))
    session.commit()
    return now


@pytest.mark.parametrize("files,size,expected", [
    (1, 1, True), (4, 49, True), (5, 1, False), (1, 50, False),
    (0, 0, False), (1, 0, True), (99, 1, False), (1, 990, False),
])
def test_both_thresholds_are_strict(files, size, expected):
    assert completion.nearly_finished(dict(objects=100, bytes=1000,
        transferred_objects=100-files, transferred_bytes=1000-size)) is expected


@pytest.mark.parametrize("metrics", [None, [], {}, {"objects": True}, dict(objects=10,
    bytes=10, transferred_objects=11, transferred_bytes=10), dict(objects=100,
    bytes=100, transferred_objects=99, transferred_bytes=101)])
def test_untrusted_counts_do_not_grant_preference(metrics):
    assert not completion.nearly_finished(metrics)


def test_global_and_local_selection_prefer_safe_restore_before_standard_tail(session):
    owner, wave, _, tail = queued(session, "finishing", score=1)
    _, _, _, safe = queued(session, "safe-restore", source=owner, restored=True, expires=True, score=89)
    safe.predicted_transfer_seconds = 60
    other, _, _, competing = queued(session, "other-safe", restored=True, expires=True, score=89)
    competing.predicted_transfer_seconds = 60
    point(session, wave)
    settings = main.runtime_settings(session)
    task = main.Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state="RUNNING")
    session.add(task)
    session.commit()
    selected = main.select_global_transfer_lane_candidate(session, {owner.id, other.id})
    assert selected.id == safe.id
    session.flush()
    decision = session.scalars(select(main.TransferLaneDecision).order_by(main.TransferLaneDecision.id.desc())).first()
    assert 'RESTORE_DEADLINE' in decision.candidates_json
    claims = worker.claim_continuous_transfer_batch(session, owner, settings, task, max_items=1)
    assert claims == [safe] and tail.state == "READY"
    batch = session.get(main.TransferDispatchBatch, safe.dispatch_batch_id)
    assert batch.reason.startswith(worker.transfer_resume_preference.DEADLINE_REASON)


@pytest.mark.parametrize("unknown", [False, True])
def test_expiry_risk_still_wins_globally_and_locally(session, unknown):
    owner, wave, _, tail = queued(session, "finishing-urgent")
    _, urgent_wave, _, urgent = queued(session, "urgent", source=owner, restored=True, expires=True)
    urgent.restore_expires_at = main.utcnow()+timedelta(minutes=15)
    urgent.predicted_transfer_seconds = 0 if unknown else 600
    point(session, wave)
    settings = main.runtime_settings(session)
    task = main.Task(wave_id=urgent_wave.id, kind="TRANSFER_CONTINUOUS", state="RUNNING")
    session.add(task)
    session.commit()
    assert main.select_global_transfer_lane_candidate(session, {owner.id}, completion_only=True) is None
    assert main.select_global_transfer_lane_candidate(session, {owner.id}, record_decision=False).id == urgent.id
    assert worker.claim_continuous_transfer_batch(session, owner, settings, task, max_items=1) == [urgent]
    assert tail.state == "READY"


def test_finishing_source_yields_to_safe_and_urgent_deadlines(session):
    owner, wave, _, tail = queued(session, "current-tail")
    other, other_wave, _, candidate = queued(session, "next-safe", restored=True, expires=True)
    candidate.predicted_transfer_seconds = 60
    session.add(main.Task(wave_id=other_wave.id, kind="TRANSFER_CONTINUOUS", state="READY"))
    point(session, wave)
    main.runtime_settings(session)
    session.commit()
    assert worker.global_lane_should_yield_after_fill(session, owner.id, 1000, 4, elapsed_seconds=1000)
    candidate.restore_expires_at = main.utcnow()+timedelta(minutes=15)
    candidate.predicted_transfer_seconds = 600
    session.commit()
    assert worker.global_lane_should_yield_after_fill(session, owner.id, 1000, 4, elapsed_seconds=1000)


def test_real_background_counts_enable_preference_without_inventory_reads_in_scheduler(session):
    source, wave, _, _ = queued(session, "actual-progress")
    session.add_all([main.ObjectRecord(source_id=source.id, wave_id=wave.id,
        object_key=f"copied-{index}", size_bytes=1, state="TRANSFERRED",
        storage_class="STANDARD") for index in range(99)])
    session.commit()
    now = main.utcnow()
    assert stats.advance(session.bind, now=now) == "UPDATED"
    statements = []
    def capture(_connection, _cursor, sql, *_args):
        statements.append(sql.lower())
    event.listen(session.bind, "before_cursor_execute", capture)
    try:
        assert completion.wave_ids(session, {source.id}, now+timedelta(seconds=1)) == {wave.id}
    finally:
        event.remove(session.bind, "before_cursor_execute", capture)
    assert len(statements) == 1 and "from objects" not in statements[0]


def test_handoff_probe_is_readonly_and_guest_does_not_take_finishing_capacity(session):
    owner, wave, _, tail = queued(session, "owner-finish")
    guest, _, _, safe = queued(session, "guest-safe", restored=True, expires=True)
    safe.predicted_transfer_seconds = 60
    main.runtime_settings(session)
    point(session, wave)
    assert not worker.running_guest_needs_spare_slots(session, owner.id, guest.id,
        main.utcnow(), guest_has_active_copy=True)
    assert main.select_global_transfer_lane_candidate(session, {owner.id, guest.id},
        record_decision=False, resume_only=True).id == safe.id
    assert session.scalar(select(main.TransferLaneDecision.id).limit(1)) is None
    assert session.scalar(select(main.ProjectSchedulerState.project_id).limit(1)) is None


def test_live_finishing_wave_retains_its_slot_over_another_finishing_wave(session):
    owner, wave, _, tail = queued(session, "already-finishing", score=1)
    _, _, copying_object, copying = queued(session, "live-copy", source=owner)
    copying_object.wave_id = wave.id
    copying.wave_id = wave.id
    copying.state = "LEASED"
    copying.lease_expires_at = main.utcnow()+timedelta(minutes=10)
    other, other_wave, _, _ = queued(session, "another-finisher", score=100)
    point(session, wave)
    point(session, other_wave)
    assert main.select_global_transfer_lane_candidate(session, {owner.id, other.id},
        record_decision=False).id == tail.id


@pytest.mark.parametrize("block", ["pause", "retry", "expired", "drain", "reservation"])
def test_unavailable_tail_never_holds_a_slot(session, block):
    owner, wave, _, tail = queued(session, "blocked-tail")
    other, _, _, ready = queued(session, "available")
    point(session, wave)
    if block == "pause":
        wave.status = "PAUSED"
    elif block == "retry":
        tail.state, tail.retry_at = "RETRY_WAIT", main.utcnow()+timedelta(hours=1)
    elif block == "expired":
        tail.restore_expires_at = main.utcnow()-timedelta(seconds=1)
    elif block == "drain":
        owner.continuous_transfer_drain_requested = True
    else:
        from app.express_window_reservation import reservation
        session.execute(reservation.insert().values(id=1, item_id=tail.id, token="r"*32,
            lease_token="lease", part_count=1, reserved_bytes=1,
            valid_until=main.utcnow()+timedelta(hours=1)))
    session.commit()
    assert main.select_global_transfer_lane_candidate(session, {owner.id, other.id}, record_decision=False).id == ready.id


@pytest.mark.parametrize("invalid", ["stale", "failed", "future", "identity", "corrupt", "oversized"])
def test_only_bounded_fresh_same_identity_evidence_is_used(session, invalid):
    source, wave, _, _ = queued(session, "evidence")
    changes = {}
    if invalid == "stale":
        changes["observed_at"] = main.utcnow()-timedelta(seconds=91)
    elif invalid == "future":
        changes["observed_at"] = main.utcnow()+timedelta(hours=1)
    elif invalid == "failed":
        changes["failures"] = 1
    elif invalid == "identity":
        changes["created_at"] = wave.created_at-timedelta(days=1)
    elif invalid == "corrupt":
        changes["metrics"] = "not an object"
    else:
        changes["metrics"] = {"padding": "x"*9000}
    point(session, wave, **changes)
    statements = []
    def capture(_connection, _cursor, sql, *_args):
        statements.append(sql.lower())
    event.listen(session.bind, "before_cursor_execute", capture)
    try:
        assert completion.wave_ids(session, {source.id}, main.utcnow()) == set()
    finally:
        event.remove(session.bind, "before_cursor_execute", capture)
    assert len(statements) == 1 and "limit" in statements[0]
    assert "from objects" not in statements[0] and "transfer_queue_items" not in statements[0]
