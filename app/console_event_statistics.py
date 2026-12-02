"""Numeric recent-event evidence; messages never enter the projection ledger.

Recovery follows the latest applied task's creation time, not the event ID or
the order in which concurrent transactions committed. Re-evaluating an event
always replaces its old contribution; it is not an increment-only counter.
"""

from datetime import timedelta

from app.console_read_facts import timestamp

VERSION = 1
CATEGORIES = ("RESTORE_AVAILABILITY", "TRANSFER_TRANSIENT",
              "CONTROL_PLANE_TRANSIENT", "UNCLASSIFIED_TRANSIENT")
CATEGORY_PREFIX_LENGTH = max(map(len, CATEGORIES))+1


def recovery_signature(head):
    if not head or head.get("t") in {None, "FAILED"}:
        return None
    created = timestamp(head.get("created_at"))
    return created.isoformat() if created else None


def refresh(payload, head, at):
    """Recompute only this identity against an applied head and one clock."""
    created, at = timestamp(payload.get("event_created_at")), timestamp(at)
    relevant = bool(payload.get("event_failure") or payload.get("event_retry_category") in CATEGORIES)
    recent = bool(relevant and created is not None and created >= at-timedelta(hours=24))
    cutoff = timestamp(recovery_signature(head))
    recovered = bool(created and cutoff and cutoff > created)
    values = {}
    if recent and payload.get("event_failure") and not recovered:
        values["failures_24h"] = 1
    category = payload.get("event_retry_category")
    if recent and category in CATEGORIES:
        values["retry_"+category] = 1
    return {"event_recent": recent, "event_recent_failure": bool(recent and payload.get("event_failure")),
            "event_values": values,
            "event_expires_at": (created+timedelta(hours=24, microseconds=1)).isoformat() if recent else None}


def encode(row, at, head=None):
    created = timestamp(row.get("created_at"))
    kind, message = row.get("kind") or "", row.get("message") or ""
    category = next((value for value in CATEGORIES if kind == "TASK_RETRY_QUEUED"
                     and message.startswith(value+":")), None)
    if "FAILED" not in kind and category is None:
        return {"event_version": VERSION}  # Do not bloat unrelated transfer/discovery history.
    result = {"event_version": VERSION, "event_created_at": created.isoformat() if created else None,
              "event_failure": "FAILED" in kind, "event_retry_category": category}
    result.update(refresh(result, head, at))
    return result


def contributions(payload):
    if not payload or payload.get("event_version") != VERSION or not payload.get("event_recent"):
        return {}
    allowed = {"failures_24h"} | {"retry_"+value for value in CATEGORIES}
    values = {"objects": 1, **{"events_"+name: value for name, value in payload.get("event_values", {}).items()
        if name in allowed and value}}
    return {("global", 0, "event-window"): values}


def clock(payload):
    if not payload or payload.get("event_version") != VERSION or not payload.get("event_expires_at"):
        return None
    return {"s": payload.get("s"), "w": payload.get("w"),
            "fact_expires_at": payload["event_expires_at"], "expiry_accounted": False}


def recent_failure_fact(payload):
    if not payload or payload.get("event_version") != VERSION or not payload.get("event_recent_failure"):
        return None
    # Recovered recent events stay in this sparse index: deleting a later task
    # can make them actionable again. Expired history leaves it automatically.
    return {"s": payload.get("s"), "w": payload.get("w"),
            "fact_observed_at": payload["event_created_at"], "expiry_accounted": True}


def values(view):
    """Builder-only complete global signals, never a request-time rebuild."""
    from app import console_event_recovery as recovery, console_read_facts as facts, console_read_scope as scopes
    from app.console_read_models import ProjectionUnavailable
    if not facts.ready(view.connection, view.tenant) or scopes.configuration(view.connection)["source_ids"] is not None:
        raise ProjectionUnavailable("Eventos globais ainda sem cobertura completa.")
    recovery.require_ready(view.connection, view.tenant)
    counters = view.groups("global", 0).get("event-window", {})
    return {"failures_last_24h": int(counters.get("events_failures_24h", 0)),
            "retry_categories_last_24h": {category: int(counters.get("events_retry_"+category, 0)) for category in CATEGORIES}}
