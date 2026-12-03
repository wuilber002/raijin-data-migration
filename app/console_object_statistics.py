"""Small per-object evidence used by console-only incremental statistics.

This module performs no queries and makes no operational decisions. Error text,
object keys, tags and credentials are deliberately absent from this contract.
"""

from app.console_read_facts import timestamp
from app.console_report_quantities import encode_hint

DETAIL_VERSION = 1


def encode(row):
    result = {"detail_version": DETAIL_VERSION}
    result.update(encode_hint(row))
    for field, name in (("audit_started_at", "audit_started_at"),
                        ("transfer_progress_at", "last_progress_at")):
        if row.get(field) is not None:
            result[name] = timestamp(row[field]).isoformat()
    for field, name in (("audit_progress_bytes", "audit_bytes"),
                        ("audit_rate_mbps", "audit_mbps"),
                        ("restore_attempt_id", "restore_attempt_id")):
        if row.get(field):
            result[name] = row[field]
    if row.get("integrity_error"):
        result["audit_error"] = True
    return result


def metrics(payload):
    if payload.get("detail_version") != DETAIL_VERSION:
        return {}  # Older ledgers never contributed these metrics.
    size = int(payload.get("b") or 0)
    checked = bool(payload.get("fact_verified_at") or payload.get("audit_error"))
    active = bool(payload.get("audit_started_at") and not checked)
    result = {
        "audit_checked_objects": int(checked),
        "audit_failed_objects": int(bool(payload.get("audit_error"))),
        "audit_progress_bytes": min(size, int(payload.get("audit_bytes") or 0)),
        "audit_live_mbps": float(payload.get("audit_mbps") or 0) if active else 0,
    }
    return {key: value for key, value in result.items() if value}


def audit_fact(payload):
    if not payload or payload.get("detail_version") != DETAIL_VERSION or not (
            payload.get("audit_started_at") or payload.get("fact_verified_at") or payload.get("audit_error")):
        return None
    return dict(s=payload.get("s"), w=payload.get("w"), t=payload.get("t"),
                fact_started_at=payload.get("audit_started_at"),
                fact_completed_at=payload.get("fact_verified_at"), expiry_accounted=True)
