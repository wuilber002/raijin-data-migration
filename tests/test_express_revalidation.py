from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app import real_worker as worker, transfer_retry_report as report
from app.express_window_reservation import WindowUnavailable


@pytest.mark.parametrize('reason', ['NO_PART_FITS', 'NO_COMMIT_WINDOW', 'LEASE_BUSY', 'CONTROLLER_UNAVAILABLE'])
def test_revalidate_short_window(monkeypatch, reason):
    wait = Mock()
    monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', wait)
    operation = Mock(side_effect=[WindowUnavailable(reason), 'admitted'])
    assert worker.revalidate_express(operation, Mock()) == 'admitted'
    assert wait.call_count == 1


@pytest.mark.parametrize('match, expected', [(123, 'LEASE_BUSY'), (None, 'LEASE_LOST')])
def test_skipped_lease_never_grants_window(monkeypatch, match, expected):
    from app import express_window_reservation as windows
    monkeypatch.setattr(windows, '_lock_lane', lambda db: True)
    db = Mock()
    db.scalar.side_effect = [None, match]
    db.execute.return_value.first.return_value = None
    observe = Mock()
    grant = windows.reserve(db, 123, 'owner', (1,), observe=observe,
                            clock=worker.utcnow, checkpoint_guard_seconds=4, import_run_id=76)
    assert grant.reason == expected and not grant.token
    observe.assert_not_called()


def test_inflight_allowance_resets_only_on_durable_progress(monkeypatch):
    wait = Mock()
    monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', wait)
    receipts = []

    def transfer():
        if len(receipts) == 24:
            return 'done'
        receipts.append(len(receipts) + 1)
        raise worker.ExpressMultipartWindowClosed('NEW_INPUT')

    assert worker.revalidate_express(transfer, Mock(), progress=lambda: len(receipts)) == 'done'
    assert wait.call_count == 24


def test_occupancy_refresh_bounded_and_revocation_final(monkeypatch):
    wait = Mock()
    monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', wait)
    operation = Mock(side_effect=WindowUnavailable('OCCUPANCY_UNCERTAIN'))
    with pytest.raises(WindowUnavailable, match='OCCUPANCY_UNCERTAIN'):
        worker.revalidate_express(operation, Mock(), progress=lambda: 3)
    assert 1 <= wait.call_count <= 15
    operation = Mock(side_effect=[WindowUnavailable('APPROVAL_BUSY'),
                                  WindowUnavailable('DISPATCH_PAUSED'), 'unsafe'])
    with pytest.raises(WindowUnavailable, match='DISPATCH_PAUSED'):
        worker.revalidate_express(operation, Mock(), progress=lambda: 3)
    assert operation.call_count == 2


def test_refresh_rechecks_without_replaying_a_hard_veto(monkeypatch):
    wait = Mock()
    monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', wait)
    check = Mock()
    operation = Mock(side_effect=[worker.ExpressMultipartWindowClosed('NEW_INPUT'),
                                  WindowUnavailable('RESTORE_CAPTURE_PENDING'), 'admitted'])
    assert worker.revalidate_express(operation, check) == 'admitted'
    assert wait.call_count == 2 and check.call_count == 4
    for reason in ('RESTORE_RISK', 'DISPATCH_PAUSED', 'EXPRESS_OUTCOME_UNCONFIRMED', 'LEASE_LOST'):
        operation = Mock(side_effect=WindowUnavailable(reason))
        with pytest.raises(WindowUnavailable, match=reason):
            worker.revalidate_express(operation, check)
        assert operation.call_count == 1


def test_renewal_reuses_executor_without_holding_part_slots(monkeypatch):
    from app import raiju_multipart as mp
    import threading
    threads = []
    saved = []
    def copy(number):
        threads.append(threading.current_thread())
        if len(threads) == 1:
            raise WindowUnavailable('MEASUREMENT_WINDOW_SHORT')
        return b'x', number, {}

    def check_wait(seconds):
        assert mp.snapshot()['occupied'] == mp.snapshot()['participants'] == 0

    monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', check_wait)
    capacity = SimpleNamespace(memory_available_bytes=8 << 30, memory_total_bytes=12 << 30,
                               effective_cap=4, factor=1)
    with mp.part_pool() as executor:
        def run():
            mp.run([1], 1, lambda _: capacity, Mock(), copy, lambda n, _: saved.append(n),
                   None, Mock(), executor=executor)
        worker.revalidate_express(run, Mock(), progress=lambda: len(saved))
    assert saved == [1] and threads[0] is threads[1]


def test_wait_breakdown_sums_actual_backoff_without_exposing_errors(monkeypatch):
    from app import transfer_timing
    emitted = []
    monkeypatch.setattr(transfer_timing, '_emit_console', lambda data, **kw: emitted.append(data))
    trace = transfer_timing.ExpressTiming(7, 8, 9)
    for reason, delay in [('RESTORE_CAPTURE_PENDING', 2), ('NEW_INPUT', .25),
                          ('RESTORE_CAPTURE_PENDING', 1.5), ('private detail', .01)]:
        trace.interrupted(reason)
        trace.waited(delay)
    trace.interrupted('LEASE_LOST')
    trace.finish()
    point = emitted[-1]['express_transfer']
    assert point['wait_ms_by_reason'] == {'RESTORE_CAPTURE_PENDING': 3500, 'NEW_INPUT': 250, 'OTHER': 10}
    assert sum(point['wait_ms_by_reason'].values()) == point['wait_ms'] == 3760
    assert 'private detail' not in str(point)


def test_dispatch_renews_on_recovery_but_stops_on_risk(monkeypatch):
    from app import transfer_timing
    emitted = []
    monkeypatch.setattr(transfer_timing, '_emit_console', lambda data, **kw: emitted.append(data))
    monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', Mock())
    trace = transfer_timing.ExpressTiming(7, 8, 9)
    from app.express_window_reservation import Grant
    trace.admission((64, 64), Grant('RESERVED', token='private-token', part_count=1,
                                  reserved_bytes=64), extra=42)
    trace.checkpoint(64)
    calls = Mock(side_effect=[WindowUnavailable(code) for code in
                             ('RECOVERING', 'MEASUREMENT_WINDOW_SHORT', 'INSUFFICIENT_SLACK')])
    with pytest.raises(WindowUnavailable, match='INSUFFICIENT_SLACK'):
        worker.revalidate_express(calls, Mock(), progress=lambda: 1, renewal_trace=trace)
    trace.interrupted('private message')
    trace.finish()
    point = emitted[-1]['express_transfer']
    assert point['checkpoint_bytes'] == 64 and point['final'] and point['object_id'] == 7
    assert point['interruptions'] == dict(RECOVERING=1, MEASUREMENT_WINDOW_SHORT=1,
                                          INSUFFICIENT_SLACK=1, OTHER=1)
    assert 'private message' not in str(emitted)
    assert 'private-token' not in str(emitted)
    assert point['reduced_batches'] == 1 and point['admissions'] == 1
    assert point['recent_holds'][0]['last_admission']['competing_bytes'] == 42


def test_capture_can_bridge_two_publications_without_extending_grants(monkeypatch):
    wait = Mock()
    monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', wait)
    calls = Mock(side_effect=[WindowUnavailable('RESTORE_CAPTURE_PENDING')] * 16 +
                 [WindowUnavailable('RECOVERING'), 'fresh'])
    assert worker.revalidate_express(calls, Mock(), progress=lambda: 1) == 'fresh'
    assert wait.call_count == 17
    calls = Mock(side_effect=WindowUnavailable('RESTORE_CAPTURE_PENDING'))
    with pytest.raises(WindowUnavailable):
        worker.revalidate_express(calls, Mock(), progress=lambda: 1)
    assert calls.call_count == 34


def test_contention_retains_session_but_never_replays_unresolved_writes(monkeypatch):
    from app.express_window_reservation import reservation_hold
    db = Mock()
    db.scalar.side_effect = [1, 22, 1, 11]
    assert reservation_hold(db, 11, 76) == 'PEER_WINDOW_BUSY'
    assert reservation_hold(db, 11, 76) == 'WINDOW_ALREADY_RESERVED'
    wait = Mock()
    monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', wait)
    op = Mock(side_effect=[WindowUnavailable('CONTROLLER_UNAVAILABLE')] * 35 +
              [WindowUnavailable('PEER_WINDOW_BUSY'), 'fresh'])
    assert worker.revalidate_express(op, Mock(), progress=lambda: 52) == 'fresh'
    assert wait.call_count == 36
    op = Mock(side_effect=WindowUnavailable('WINDOW_ALREADY_RESERVED'))
    with pytest.raises(WindowUnavailable):
        worker.revalidate_express(op, Mock(), progress=lambda: 52)
    assert op.call_count == 1
    op = Mock(side_effect=WindowUnavailable('PEER_WINDOW_BUSY'))
    with pytest.raises(WindowUnavailable):
        worker.revalidate_express(op, Mock(), progress=lambda: 52)
    assert op.call_count == 61


def test_inflight_publication_retry_backs_off_and_stops_on_risk(monkeypatch):
    wait = Mock()
    monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', wait)
    check = Mock()
    op = Mock(side_effect=[WindowUnavailable('UNAVAILABLE')] * 4 +
              [WindowUnavailable('RESTORE_RISK'), 'unsafe'])
    with pytest.raises(WindowUnavailable, match='RESTORE_RISK'):
        worker.revalidate_express(op, check, progress=lambda: 2)
    assert [c.args[0] for c in wait.call_args_list] == [.25, .5, 1, 2]
    assert check.call_count == 8 and op.call_count == 5


def test_refresh_exhaustion_schedules_durable_retry(monkeypatch):
    wait = Mock()
    monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', wait)
    operation = Mock(side_effect=WindowUnavailable('UNAVAILABLE'))
    with pytest.raises(WindowUnavailable):
        worker.revalidate_express(operation, Mock())
    assert wait.call_count == 4 and operation.call_count == 5
    now = worker.utcnow()
    monkeypatch.setattr(worker, 'utcnow', lambda: now)
    item = SimpleNamespace(attempts=1, priority_details_json='{}')
    obj = SimpleNamespace(multipart_upload_id='kept', multipart_upload_marker=None, state='TRANSFERRING')
    worker.release_express_window_at_checkpoint(item, obj, 'NEW_INPUT')
    assert item.state == 'MULTIPART_RESUME' and item.attempts == 0
    assert item.retry_at == now + timedelta(seconds=5)
    assert report.reason_for(item.state, item.priority_details_json, item.decision_reason) == 'NEW_INPUT'
    assert obj.multipart_upload_id == 'kept'
