"""Recent failure/retry semantics before wiring the shared consumer."""

from datetime import datetime, timedelta, timezone

import pytest

from app import console_event_statistics as stats

AT = datetime(2026, 12, 2, 20, 30, 0, 123456, tzinfo=timezone.utc)


def test_latest_nonfailed_task_recovers_only_earlier_failures_and_not_equal_timestamp():
    row = {"kind": "SUBMIT_BATCH_RESTORE_FAILED", "created_at": AT, "message": "private credential, error or object key"}
    for head in (None, {"t": "FAILED", "created_at": (AT+timedelta(seconds=1)).isoformat()},
                 {"t": "READY", "created_at": AT.isoformat()}):
        payload = stats.encode(row, AT, head)
        assert stats.contributions(payload)[("global", 0, "event-window")]["events_failures_24h"] == 1
    head = {"task_id": 200, "t": "READY", "created_at": (AT+timedelta(microseconds=1)).isoformat()}
    recovered = stats.encode(row, AT, head)
    assert stats.contributions(recovered) == {("global", 0, "event-window"): {"objects": 1}}
    assert stats.recent_failure_fact({"s": 34, "w": 64, **recovered}) == {
        "s": 34, "w": 64, "fact_observed_at": AT.isoformat(), "expiry_accounted": True}
    assert "private" not in str(recovered)
    # A poll's normal READY/RUNNING/SUCCEEDED cycle does not alter recovery.
    assert stats.recovery_signature(head) == stats.recovery_signature({**head, "t": "RUNNING", "task_id": 201})


def test_24h_boundary_is_inclusive_then_compensates_to_no_contribution():
    row = {"kind": "TASK_FAILED", "created_at": AT-timedelta(hours=24)}
    before = stats.encode(row, AT)
    assert stats.clock(before)["fact_expires_at"] == (AT+timedelta(microseconds=1)).isoformat()
    assert stats.contributions(before)[("global", 0, "event-window")]["events_failures_24h"] == 1
    after = {**before, **stats.refresh(before, None, AT+timedelta(microseconds=1))}
    assert stats.contributions(after) == {}
    assert stats.clock(after) is None
    assert stats.recent_failure_fact(after) is None


@pytest.mark.parametrize("category", stats.CATEGORIES)
def test_retry_categories_are_a_closed_prefix_enum_not_copied_provider_messages(category):
    payload = stats.encode({"kind": "TASK_RETRY_QUEUED", "created_at": AT,
        "message": category+": sensitive provider details"}, AT)
    assert payload["event_retry_category"] == category
    assert stats.contributions(payload)[("global", 0, "event-window")]["events_retry_"+category] == 1
    assert "sensitive" not in str(payload)
    assert stats.contributions(stats.encode({"kind": "SOMETHING_ELSE", "created_at": AT,
        "message": category+": anything"}, AT)) == {}


def test_unclassified_text_is_not_fabricated_into_a_retry_category_and_missing_dates_match_null_predicate():
    for row in ({"kind": "TASK_RETRY_QUEUED", "created_at": AT, "message": "unknown: private detail"},
                {"kind": "TASK_FAILED", "created_at": None}, {"kind": "TASK_SUCCEEDED", "created_at": AT}):
        result = stats.encode(row, AT)
        assert stats.contributions(result) == {}
        assert stats.clock(result) is None
    assert stats.contributions({"event_recent": True, "event_values": {"failures_24h": 1}}) == {}
    assert stats.encode({"kind": "OBJECT_TRANSFERRED", "created_at": AT, "message": "large-unrelated-history"}, AT) == {
        "event_version": stats.VERSION}


def test_future_timestamp_and_null_source_follow_global_lower_bound_without_owner_assumptions():
    result = stats.encode({"kind": "TASK_FAILED", "created_at": AT+timedelta(days=1)}, AT)
    assert stats.contributions({"s": None, "w": None, **result})[("global", 0, "event-window")]["events_failures_24h"] == 1
    assert stats.recent_failure_fact(result)["w"] is None
