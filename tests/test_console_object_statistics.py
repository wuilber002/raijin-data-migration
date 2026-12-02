"""Console audit metrics are compensated per object, never recomputed by GET."""

from datetime import datetime, timezone

from app import console_object_statistics as stats


def test_audit_metrics_keep_progress_and_do_not_treat_live_rate_as_delivered_bytes():
    at = datetime(2026, 12, 2, tzinfo=timezone.utc)
    extra = stats.encode({"audit_started_at": at, "audit_progress_bytes": 150,
        "audit_rate_mbps": 12.5, "restore_attempt_id": 15})
    payload = {"s": 1, "w": 64, "t": "TRANSFERRED", "b": 100, **extra}
    assert stats.metrics(payload) == {"audit_progress_bytes": 100, "audit_live_mbps": 12.5}
    assert stats.audit_fact(payload) == dict(s=1, w=64, t="TRANSFERRED",
        fact_started_at=at.isoformat(), fact_completed_at=None, expiry_accounted=True)
    payload["fact_verified_at"] = at.isoformat()
    assert stats.metrics(payload) == {"audit_checked_objects": 1, "audit_progress_bytes": 100}


def test_error_evidence_is_boolean_and_completion_does_not_require_an_audit_start():
    extra = stats.encode({"integrity_error": "PRIVATE_PROVIDER_ERROR_OR_KEY"})
    assert extra == {"detail_version": stats.DETAIL_VERSION, "audit_error": True}
    assert "PRIVATE" not in str(extra)
    assert stats.metrics({"b": 100, **extra}) == {"audit_checked_objects": 1, "audit_failed_objects": 1}
    assert stats.audit_fact({"s": 1, "b": 100, **extra})["fact_started_at"] is None
    assert stats.audit_fact({"s": 1, "b": 100}) is None


def test_old_ledger_timestamps_cannot_subtract_counters_that_never_existed():
    legacy = {"s": 1, "b": 100, "fact_verified_at": "2026-12-02T10:00:00Z"}
    assert stats.metrics(legacy) == {}
    assert stats.audit_fact(legacy) is None
    upgraded = {**legacy, "detail_version": stats.DETAIL_VERSION}
    assert stats.metrics(upgraded) == {"audit_checked_objects": 1}
