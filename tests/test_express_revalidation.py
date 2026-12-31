from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app import real_worker as worker, transfer_retry_report as report
from app.express_window_reservation import WindowUnavailable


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
