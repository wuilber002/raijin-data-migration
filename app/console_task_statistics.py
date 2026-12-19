"""Compensable task signals; only the latest applied task can require action.

No error text is persisted. Task-head identities use the contribution ledger's
private namespace and never enter the operational task queue or capture outbox.
"""

from datetime import timedelta
from collections import defaultdict
import json

from sqlalchemy import and_, func, select

from app import console_read_facts as facts

VERSION = 1


def encode(row, at):
    result = {"task_version": VERSION, "failure_count": int(row.get("failure_count") or 0),
              "has_error": bool(row.get("error"))}
    if row.get("created_at") is not None:
        result["task_created_at"] = facts.timestamp(row["created_at"]).isoformat()
    deadline = facts.timestamp(row.get("lease_expires_at")) if row.get("state") == "RUNNING" else None
    if deadline is not None:
        # The legacy predicate is strict '< now'. Wake at the first representable
        # instant after equality, so a frozen/equal clock cannot lose the wakeup.
        result["fact_expires_at"] = (deadline+timedelta(microseconds=1)).isoformat()
    result["stale_lease"] = bool(deadline and deadline < facts.timestamp(at))
    return result


def metrics(payload):
    if payload.get("task_version") != VERSION:
        return {}
    return {"stale_leases": int(bool(payload.get("stale_lease"))),
            "retrying_tasks": int(payload.get("t") == "READY" and payload.get("kind") != "POLL_RESTORE"
                                  and payload.get("failure_count", 0) > 0 and bool(payload.get("has_error")))}


def head_contributions(payload):
    if not payload:
        return {}
    actionable = payload["wave_active"]
    values = {"objects": 1,
              "latest_failed_tasks": int(actionable and payload["t"] == "FAILED"),
              "repeated_failure_tasks": int(actionable and payload["t"] in {"READY", "FAILED"}
                  and payload["kind"] != "POLL_RESTORE" and payload["failure_count"] >= 3 and payload["has_error"])}
    values.update(payload.get("counts", {}))
    return {(scope, payload[key], "latest-task"): values for scope, key in (("source", "s"), ("wave", "w"))}


def sync_heads(connection, current, changes, previous):
    from app import console_read_models as models
    from app import console_panel_routing as routing
    wave_ids = {identity for (kind, identity) in changes if kind == "waves"}
    for (kind, identity), payload in changes.items():
        if kind != "tasks":
            continue
        before = json.loads(previous[(kind, identity)]) if previous.get((kind, identity)) else None
        # Facts already rescheduled the lease. No head field depends on a
        # healthy deadline; changes to status, counts or ownership still win.
        if routing.transfer_heartbeat(before, payload):
            continue
        wave_ids.update(value["w"] for value in (before, payload) if value and value.get("w") is not None)
    if not wave_ids:
        return set()
    ledger, tenant = models.ledger, current["tenant_id"]
    wave_ledger = ledger.alias("applied_wave")
    latest_task = select(facts.facts.c.entity_id).where(facts.facts.c.tenant_id == tenant,
        facts.facts.c.entity_type == "tasks", facts.facts.c.wave_id == wave_ledger.c.entity_id
        ).order_by(facts.facts.c.entity_id.desc()).limit(1).correlate(wave_ledger).scalar_subquery()
    waves = list(connection.execute(select(wave_ledger.c.entity_id, wave_ledger.c.payload_json, latest_task).where(
        wave_ledger.c.tenant_id == tenant, wave_ledger.c.entity_type == "waves", wave_ledger.c.entity_id.in_(wave_ids))))
    task_ids = {identity for _wave, _raw, identity in waves if identity is not None}
    tasks = {identity: json.loads(raw) for identity, raw in connection.execute(select(
        ledger.c.entity_id, ledger.c.payload_json).where(ledger.c.tenant_id == tenant,
            ledger.c.entity_type == "tasks", ledger.c.entity_id.in_(task_ids)))} if task_ids else {}
    counts = defaultdict(lambda: defaultdict(int))
    for identity, dimension, raw in connection.execute(select(models.cells.c.scope_id, models.cells.c.dimension,
            models.cells.c.metrics_json).where(models.cells.c.tenant_id == tenant,
                models.cells.c.scope_type == "wave", models.cells.c.scope_id.in_(wave_ids),
                models.cells.c.dimension.like("meta:tasks:%"))):
        _meta, _tasks, state, kind = dimension.split(":", 3)
        values = json.loads(raw)
        counts[identity]["task_"+state] += values.get("objects", 0)
        counts[identity]["stale_leases"] += values.get("stale_leases", 0)
        counts[identity]["retrying_tasks"] += values.get("retrying_tasks", 0)
        if state == "RUNNING":
            if kind in {"POLL_RESTORE", "SUBMIT_BATCH_RESTORE"}:
                counts[identity]["restore_busy"] += values.get("objects", 0)
            elif kind == "VERIFY_WAVE":
                counts[identity]["audit_busy"] += values.get("objects", 0)
    after = {}
    for identity, raw, task_id in waves:
        wave, task = json.loads(raw), tasks.get(task_id)
        if task_id is not None and task is None:
            raise models.ProjectionUnavailable("Identidade da tarefa ainda sem contribuição aplicada.")
        if not task or task.get("task_version") != VERSION or wave.get("s") is None:
            continue
        after[identity] = {"s": wave["s"], "w": identity, "task_id": task_id, "t": task["t"],
            "attempts": task.get('attempts', 0),
            "kind": task.get("kind"), "failure_count": task["failure_count"], "has_error": task["has_error"],
            "created_at": task.get("task_created_at"), "wave_active": wave.get("t") not in {"COMPLETED", "SUPERSEDED"},
            "counts": dict(counts[identity])}
    old = {("task_heads", identity): raw for identity, raw in connection.execute(select(
        ledger.c.entity_id, ledger.c.payload_json).where(ledger.c.tenant_id == tenant,
            ledger.c.entity_type == "task_heads", ledger.c.entity_id.in_(wave_ids)))}
    batch = {"previous": old, "deltas": {}, "ledger": {}, "history": {}}
    touched = set()
    for identity in wave_ids:
        touched.update(models._apply(connection, current, "task_heads", identity, after.get(identity), batch))
    models._flush(connection, current, batch)
    from app import console_event_recovery
    console_event_recovery.schedule(connection, tenant, old, after, models.now())
    return touched


def alerts(view):
    from app import main, console_queue_index as queue
    identities = list(view.session.scalars(select(main.Source.id).where(main.Source.archived_at.is_(None))))
    failed = stale = 0
    for identity in identities:
        groups = view.groups("source", identity)
        failed += groups.get("latest-task", {}).get("latest_failed_tasks", 0)
        stale += groups.get("latest-task", {}).get("stale_leases", 0)
    # Both sides are sparse derived execution indexes. Count leases (not object
    # samples) and use the object's owner, exactly like the legacy ticker join.
    stalled = view.connection.scalar(select(func.count()).select_from(queue.positions.join(facts.facts, and_(
        facts.facts.c.tenant_id == queue.positions.c.tenant_id,
        facts.facts.c.entity_type == "transfer_stall_clocks", facts.facts.c.entity_id == queue.positions.c.object_id
    ))).where(queue.positions.c.tenant_id == view.tenant, queue.positions.c.state == "LEASED",
        facts.facts.c.source_id.in_(identities), facts.facts.c.expires_at < main.utcnow())) if identities else 0
    return {"tasks": {"failed": int(failed), "stale_leases": int(stale)}, "transfers": {"stalled": int(stalled or 0)}}
