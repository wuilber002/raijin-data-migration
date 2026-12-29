from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from app.aws_restore_semantics import s3_restore_expiry


def test_restore_expiry_adds_retention_then_rounds_to_next_utc_midnight():
    assert s3_restore_expiry(
        datetime(2026, 9, 15, 10, 30, tzinfo=timezone.utc), 3
    ) == datetime(2026, 9, 19, 0, 0, tzinfo=timezone.utc)


def test_restores_completed_on_same_utc_day_share_expiry():
    early = s3_restore_expiry(datetime(2026, 9, 12, 0, 1, tzinfo=timezone.utc), 3)
    late = s3_restore_expiry(datetime(2026, 9, 12, 23, 59, tzinfo=timezone.utc), 3)
    assert early == late == datetime(2026, 9, 16, 0, 0, tzinfo=timezone.utc)


def test_restore_window_crossing_utc_midnight_produces_two_expiry_groups():
    before = s3_restore_expiry(datetime(2026, 9, 12, 23, 59, tzinfo=timezone.utc), 3)
    after = s3_restore_expiry(datetime(2026, 9, 13, 0, 1, tzinfo=timezone.utc), 3)
    assert before == datetime(2026, 9, 16, 0, 0, tzinfo=timezone.utc)
    assert after == datetime(2026, 9, 17, 0, 0, tzinfo=timezone.utc)


def test_restore_expiry_interprets_legacy_naive_timestamp_as_utc():
    assert s3_restore_expiry(datetime(2026, 9, 15, 10, 30), 1) == datetime(
        2026, 9, 17, 0, 0, tzinfo=timezone.utc
    )


def test_restore_expiry_rejects_zero_retention():
    with pytest.raises(ValueError, match="at least one day"):
        s3_restore_expiry(datetime.now(timezone.utc), 0)


def test_preflight_forecasts_from_availability_in_utc_but_keeps_its_safety_reserve(monkeypatch):
    from app import main
    monkeypatch.setattr(main, 'global_continuous_lane_forecast',
                        lambda *args, **kw: dict(rate_mbps=8, total_remaining_bytes=0, basis='test'))
    now = datetime(2026, 12, 31, 20, 30, tzinfo=timezone(timedelta(hours=-3)))
    plan = main.global_restore_expiry_preflight(None, SimpleNamespace(restore_days=1),
        now=now, restore_lead_seconds=3600, candidate_bytes=24*3600*1_000_000)
    assert plan['expiry_at'] == datetime(2027, 1, 3, tzinfo=timezone.utc)
    assert plan['guard_at'] == datetime(2027, 1, 2, 0, 30, tzinfo=timezone.utc)
    assert plan['projected_complete_at'] == plan['guard_at']
    assert not plan['safe']
