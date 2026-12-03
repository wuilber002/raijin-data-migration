"""Pure security observation codec; integration/promotion is a separate step."""

from datetime import datetime, timedelta, timezone

import pytest

from app import console_auth_statistics as stats

AT = datetime(2026, 12, 2, 21, tzinfo=timezone.utc)


def test_audit_predicates_are_independent_and_include_window_equality_without_messages():
    row = {"event_type": "CSRF_REJECTED", "result": "SUCCEEDED", "created_at": AT-timedelta(minutes=15),
        "actor_username": "operator-secret", "detail_json": "private-evidence", "origin_hash": "private-origin"}
    payload = stats.encode("console_auth_audit_events", row, AT, "tenant")
    assert payload["auth_values"] == {"csrf_rejections_900": 1, "authorization_denied": 1}
    assert payload["auth_expires_at"] == (AT+timedelta(microseconds=1)).isoformat()
    assert not any(value in str(payload) for value in ("operator-secret", "private-evidence", "private-origin"))
    assert stats.encode("console_auth_audit_events", row, AT+timedelta(microseconds=1), "tenant") == {"auth_version": 1}


@pytest.mark.parametrize("updates,active", [({}, True), ({"idle_expires_at": AT}, False),
    ({"expires_at": AT}, False), ({"revoked_at": AT}, False), ({"idle_expires_at": None}, False)])
def test_session_validity_ends_at_equality_and_never_copies_tokens(updates, active):
    row = {"idle_expires_at": AT+timedelta(minutes=1), "expires_at": AT+timedelta(hours=2),
        "revoked_at": None, "token_hash": "private-token", "csrf_hash": "private-csrf", **updates}
    payload = stats.encode("console_sessions", row, AT, "tenant")
    assert bool(payload.get("auth_values", {}).get("active_sessions")) is active
    assert "private" not in str(payload)
    if active:
        assert stats.clock(payload)["fact_expires_at"] == row["idle_expires_at"].isoformat()


def test_attempt_group_is_stable_tenant_separated_and_windows_expire_independently():
    row = {"identity_hash": "original-identity", "succeeded": False, "created_at": AT-timedelta(seconds=60)}
    first = stats.encode("console_login_attempts", row, AT, "tenant")
    assert first["auth_values"] == {"hard_window_failures": 1, "soft_window_failures": 1}
    assert "original-identity" not in str(first)
    second = stats.encode("console_login_attempts", row, AT+timedelta(microseconds=1), "tenant")
    assert second["auth_identity"] == first["auth_identity"]
    assert second["auth_values"] == {"hard_window_failures": 1}
    assert second["auth_identity"] != stats.encode("console_login_attempts", row, AT, "other")["auth_identity"]
    assert stats.encode("console_login_attempts", {**row, "succeeded": True}, AT, "tenant") == {"auth_version": 1}
    assert stats.encode("console_login_attempts", {**row, "succeeded": None}, AT, "tenant") == {"auth_version": 1}
    assert next(iter(stats.contributions(first)))[2].startswith("auth-attempt:")


def test_ready_admin_predicates_and_no_expiration_clock():
    row = {"role": "ADMIN", "enabled": True, "must_change_password": False, "password_hash": "never-copy"}
    payload = stats.encode("console_users", row, AT, "tenant")
    assert payload["auth_values"] == {"ready_admins": 1}
    assert stats.clock(payload) is None and "never-copy" not in str(payload)
    for change in ({"role": "VIEWER"}, {"enabled": False}, {"must_change_password": True}):
        assert stats.encode("console_users", {**row, **change}, AT, "tenant") == {"auth_version": 1}


def test_monitoring_window_does_not_silently_follow_a_different_security_alert_window():
    row = {"event_type": "LOGIN_FAILED", "result": "DENIED", "created_at": AT-timedelta(minutes=16)}
    payload = stats.encode("console_auth_audit_events", row, AT, "tenant", alert_seconds=1200)
    assert payload["auth_values"] == {"failed_logins": 1}
    assert payload["auth_expires_at"] == (AT+timedelta(minutes=4, microseconds=1)).isoformat()


def test_invalid_windows_unknown_kind_and_missing_identity_are_not_silent_zero():
    with pytest.raises(ValueError):
        stats.encode("console_login_attempts", {}, AT, "tenant", soft_seconds=901)
    with pytest.raises(ValueError):
        stats.encode("wrong", {}, AT, "tenant")
    with pytest.raises(ValueError):
        stats.encode("console_login_attempts", {"succeeded": False, "created_at": AT}, AT, "tenant")
    assert stats.contributions({"auth_version": 0, "auth_values": {"active_sessions": 1}}) == {}


def test_threshold_crossings_are_compensated_once_not_once_for_every_failed_attempt():
    before = {"hard_window_failures": 9, "soft_window_failures": 4}
    after = {"hard_window_failures": 10, "soft_window_failures": 5}
    assert stats.threshold_delta(before, after) == {"objects": 2, "hard_lockouts": 1, "soft_lockouts": 1}
    assert stats.threshold_delta(after, {"hard_window_failures": 20, "soft_window_failures": 12}) == {"objects": 0, "hard_lockouts": 0, "soft_lockouts": 0}
    assert stats.threshold_delta(after, before) == {"objects": -2, "hard_lockouts": -1, "soft_lockouts": -1}
