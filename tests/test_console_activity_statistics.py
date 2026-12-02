"""Pure window codec; integration/promotion require the shared consumer."""

from datetime import datetime, timedelta, timezone

import pytest

from app import console_activity_statistics as activity

AT = datetime(2026, 12, 2, 12, 30, 0, 123456, tzinfo=timezone.utc)


def test_completion_window_keeps_exact_large_bytes_and_does_not_require_a_done_state():
    row = {"size_bytes": 10**20+3, "transferred_at": AT-timedelta(seconds=300), "state": "FAILED"}
    encoded = activity.encode(row, AT)
    assert activity.metrics(encoded) == {"activity_transfer_files_300": 1, "activity_transfer_bytes_300": 10**20+3}
    assert encoded["activity_expires_at"] == (AT+timedelta(microseconds=1)).isoformat()
    assert activity.metrics(activity.encode(row, AT+timedelta(microseconds=1))) == {}
    assert activity.clock({"s": 1, "w": 64, "t": "FAILED", **encoded}) == {
        "s": 1, "w": 64, "t": "FAILED", "fact_expires_at": encoded["activity_expires_at"], "expiry_accounted": False}


def test_small_completion_and_live_sample_expire_independently_without_inventing_delivered_bytes():
    row = {"size_bytes": activity.SMALL_OBJECT_BYTES, "transferred_at": AT-timedelta(seconds=15),
           "state": "TRANSFERRING", "transfer_progress_at": AT-timedelta(seconds=120), "transfer_rate_mbps": 4.5}
    first = activity.encode(row, AT)
    assert activity.metrics(first) == {"activity_transfer_files_300": 1,
        "activity_transfer_bytes_300": activity.SMALL_OBJECT_BYTES, "activity_small_bytes_15": activity.SMALL_OBJECT_BYTES,
        "activity_live_mbps_120": 4.5}
    second = activity.encode(row, AT+timedelta(microseconds=1))
    assert activity.metrics(second) == {"activity_transfer_files_300": 1, "activity_transfer_bytes_300": activity.SMALL_OBJECT_BYTES}
    assert second["activity_expires_at"] == (AT+timedelta(seconds=285, microseconds=1)).isoformat()
    row["size_bytes"] += 1
    assert "activity_small_bytes_15" not in activity.metrics(activity.encode(row, AT))
    row["state"] = "TRANSFERRED"
    assert "activity_live_mbps_120" not in activity.metrics(activity.encode(row, AT))


@pytest.mark.parametrize("tier,subtier,expected", [
    ("STANDARD", None, False), ("GLACIER", None, True), ("DEEP_ARCHIVE", None, True),
    ("INTELLIGENT_TIERING_ARCHIVE_ACCESS", None, True),
    ("INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS", None, True),
    ("INTELLIGENT_TIERING", "ARCHIVE_ACCESS", True),
    ("INTELLIGENT_TIERING", "DEEP_ARCHIVE_ACCESS", True),
    ("INTELLIGENT_TIERING", "UNOBSERVED", False), ("glacier", None, False),
])
def test_restore_window_matches_sql_archive_predicate_even_without_request_timestamp(tier, subtier, expected):
    row = {"storage_class": tier, "archive_status": subtier, "restored_at": AT-timedelta(seconds=300)}
    assert activity.metrics(activity.encode(row, AT)) == ({"activity_restored_files_300": 1} if expected else {})
    assert activity.metrics(activity.encode(row, AT+timedelta(microseconds=1))) == {}


def test_multipart_is_only_presence_and_old_or_missing_codec_never_subtracts_new_counters():
    encoded = activity.encode({"multipart_upload_id": "sensitive-provider-checkpoint"}, AT)
    assert activity.metrics(encoded) == {"activity_multipart_objects": 1}
    assert "sensitive-provider-checkpoint" not in str(encoded)
    assert activity.metrics(activity.encode({"multipart_upload_id": ""}, AT)) == {"activity_multipart_objects": 1}
    assert activity.metrics(activity.encode({}, AT)) == {}
    assert activity.metrics({"activity_values": {"multipart_objects": 1}}) == {}
    assert activity.metrics({**encoded, "activity_version": 0}) == {}
    assert activity.clock(encoded) is None


def test_future_evidence_matches_existing_lower_bound_and_naive_utc_is_normalized():
    row = {"size_bytes": 1, "transferred_at": (AT+timedelta(hours=1)).replace(tzinfo=None)}
    encoded = activity.encode(row, AT)
    assert activity.metrics(encoded)["activity_transfer_files_300"] == 1
    assert encoded["activity_expires_at"] == (AT+timedelta(hours=1, seconds=15, microseconds=1)).isoformat()
