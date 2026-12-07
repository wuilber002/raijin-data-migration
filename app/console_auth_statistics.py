"""Anonymous numeric inputs for console-security projections.

This is observational only. Login throttling, session authorization and CSRF
validation must continue reading authoritative records. No username, audit
message, credential, session token/hash or original identity hash is encoded.
"""

from datetime import timedelta
import hashlib
import json

from sqlalchemy import select

from app.console_read_facts import timestamp

VERSION = 1
KINDS = ("console_auth_audit_events", "console_sessions", "console_users", "console_login_attempts")
CLOCKS = {"console_auth_audit_events": "auth_audit_clocks", "console_sessions": "auth_session_clocks",
          "console_login_attempts": "auth_attempt_clocks"}
FIELDS = {"console_auth_audit_events": ("event_type", "result", "created_at"),
          "console_sessions": ("idle_expires_at", "expires_at", "revoked_at", "issued_at", "last_seen_at"),
          "console_users": ("role", "enabled", "must_change_password"),
          "console_login_attempts": ("succeeded", "created_at", "identity_hash")}


def encode(kind, row, at, tenant, *, alert_seconds=900, soft_seconds=60):
    if not 1 <= soft_seconds <= alert_seconds:
        raise ValueError("Invalid authentication observation windows")
    at = timestamp(at)
    result, values, deadlines = {"auth_version": VERSION}, {}, []

    def inside(seconds):
        created = timestamp(row.get("created_at"))
        if created is None or created < at-timedelta(seconds=seconds):
            return False
        deadlines.append(created+timedelta(seconds=seconds, microseconds=1))
        return True

    if kind == "console_auth_audit_events":
        monitoring = {"denied_events_900": row.get("result") == "DENIED",
            "csrf_rejections_900": row.get("event_type") == "CSRF_REJECTED"}
        flags = {"failed_logins": row.get("event_type") in {"LOGIN_FAILED", "LOGIN_RATE_LIMITED"},
            "rate_limited": row.get("event_type") == "LOGIN_RATE_LIMITED",
            "authorization_denied": row.get("event_type") in {"AUTHORIZATION_DENIED", "CSRF_REJECTED"}}
        # Prometheus has a fixed 15-minute contract; the security summary's
        # named alert window need not remain equal to it in a future release.
        if any(monitoring.values()) and inside(900):
            values.update({key: 1 for key, selected in monitoring.items() if selected})
        if any(flags.values()) and inside(alert_seconds):
            values.update({key: 1 for key, selected in flags.items() if selected})
    elif kind == "console_sessions":
        expiry = min((timestamp(row[name]) for name in ("idle_expires_at", "expires_at") if row.get(name) is not None), default=None)
        # Both fields are mandatory evidence; absence is never an active session.
        if row.get("idle_expires_at") is not None and row.get("expires_at") is not None and row.get("revoked_at") is None and expiry > at:
            values["active_sessions"] = 1
            deadlines.append(expiry)  # Session validity is strict '> now', not inclusive.
        if row.get('issued_at') is not None and row.get('last_seen_at') is not None:
            # Observational only: no token, user ID, username or revoke reason.
            # A separate marker lets existing v1 packets compensate normally
            # while their bounded metadata replay fills the new navigation.
            historical=bool(row.get('revoked_at') is not None
                or row.get('idle_expires_at') is not None and timestamp(row['idle_expires_at'])<=at
                or row.get('expires_at') is not None and timestamp(row['expires_at'])<=at)
            result.update(session_nav_version=1,session_history=historical,
                session_active=bool(values.get('active_sessions')),
                session_issued_at=timestamp(row['issued_at']).isoformat(),session_seen_at=timestamp(row['last_seen_at']).isoformat())
            values.update(session_total=1,historical_sessions=int(historical))
    elif kind == "console_users":
        if row.get("role") == "ADMIN" and row.get("enabled") and row.get("must_change_password") is not None and not row["must_change_password"]:
            values["ready_admins"] = 1
    elif kind == "console_login_attempts":
        if row.get("succeeded") is not None and not row["succeeded"]:
            for seconds, name in ((alert_seconds, "hard_window_failures"), (soft_seconds, "soft_window_failures")):
                if inside(seconds):
                    values[name] = 1
            if values:
                if not row.get("identity_hash"):
                    raise ValueError("Authentication attempt has no anonymous grouping evidence")
                result["auth_identity"] = hashlib.sha256((tenant+"\0"+str(row["identity_hash"])).encode()).hexdigest()
    else:
        raise ValueError("Unknown authentication observation kind")
    if values:
        result["auth_values"] = values
    if deadlines:
        result["auth_expires_at"] = min(deadlines).isoformat()
    return result


def contributions(payload):
    if not payload or payload.get("auth_version") != VERSION or not payload.get("auth_values"):
        return {}
    identity = payload.get("auth_identity")
    dimension = "auth-attempt:"+identity if identity else "auth-window"
    return {("global", 0, dimension): {"objects": 1, **payload["auth_values"]}}


def clock(payload):
    if not payload or payload.get("auth_version") != VERSION or not payload.get("auth_expires_at"):
        return None
    return {"fact_expires_at": payload["auth_expires_at"], "expiry_accounted": False}


def threshold_delta(before, after, *, hard=10, soft=5):
    """Compensate only threshold crossings of one anonymous identity group."""
    hard_delta = int(after.get("hard_window_failures", 0) >= hard)-int(before.get("hard_window_failures", 0) >= hard)
    soft_delta = int(after.get("soft_window_failures", 0) >= soft)-int(before.get("soft_window_failures", 0) >= soft)
    return {"objects": hard_delta+soft_delta, "hard_lockouts": hard_delta, "soft_lockouts": soft_delta}


def build(view):
    from app import main, console_read_models as models, console_read_facts as facts
    if not facts.ready(view.connection, view.tenant):
        raise models.ProjectionUnavailable("Indicadores de autenticação ainda em preparação.")
    # Seek exactly two aggregate cells, never enumerate anonymous identity
    # dimensions or GROUP BY the growing login-attempt/audit history.
    rows = dict(view.connection.execute(select(models.cells.c.dimension, models.cells.c.metrics_json).where(
        models.cells.c.tenant_id == view.tenant, models.cells.c.scope_type == "global", models.cells.c.scope_id == 0,
        models.cells.c.dimension.in_(["auth-window", "auth-thresholds"]))).all())
    values = json.loads(rows.get("auth-window", "{}"))
    groups = json.loads(rows.get("auth-thresholds", "{}"))
    admins = int(values.get("ready_admins", 0))
    return {"generated_at": main.utcnow(), "security": {
        "window_seconds": main.CONSOLE_AUTH_ALERT_WINDOW_SECONDS,
        "ready_admins": admins, "failed_logins": int(values.get("failed_logins", 0)),
        "rate_limited": int(values.get("rate_limited", 0)),
        # Preserve the legacy max(hard,soft), not union/sum of the identities.
        "active_lockouts": max(int(groups.get("hard_lockouts", 0)), int(groups.get("soft_lockouts", 0))),
        "authorization_denied": int(values.get("authorization_denied", 0)),
        "denied_alert_threshold": main.CONSOLE_AUTH_DENIED_ALERT_THRESHOLD},
        "metrics": {"active_console_sessions": int(values.get("active_sessions", 0)),
            "denied_console_events": int(values.get("denied_events_900", 0)),
            "csrf_rejections": int(values.get("csrf_rejections_900", 0))}}


def summary(payload):
    from app import main
    data = {"generated_at": payload["generated_at"], **payload["security"]}
    data["bootstrap_required"] = bool(main.web_auth_settings.enabled and (
        main.web_auth_settings.bootstrap_required or data["ready_admins"] == 0))
    if "read_model" in payload:
        data["read_model"] = payload["read_model"]
    return data
