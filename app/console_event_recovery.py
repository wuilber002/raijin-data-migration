"""Bounded re-evaluation of recent failure events when a task cutoff changes.

Jobs, enrolment marks, event contributions and acknowledgements share the
consolidator transaction. These tables never contain event/provider messages.
"""

import json
from datetime import timedelta

from sqlalchemy import BigInteger, Column, DateTime, Index, MetaData, String, Table, delete, literal, select, union_all, update

from app import console_read_facts as facts, console_event_statistics as statistics

metadata = MetaData()


class RecoveryPending(RuntimeError):
    """Keep the last complete consumer snapshot during a recovery replay."""


jobs = Table("console_event_recovery_jobs", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("wave_id", BigInteger, primary_key=True),
    Column("cursor_id", BigInteger, nullable=False),
    Column("queued_at", DateTime(timezone=True), nullable=False),
    Column("last_served_at", DateTime(timezone=True), nullable=False),
    Column("recovered_after", DateTime(timezone=True)),
    Index("ix_console_event_recovery_age", "tenant_id", "queued_at", "wave_id"),
    Index("ix_console_event_recovery_turn", "tenant_id", "last_served_at", "wave_id"))
marks = Table("console_event_recovery_pending", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("event_id", BigInteger, primary_key=True),
    Column("wave_id", BigInteger, nullable=False),
    Index("ix_console_event_recovery_wave", "tenant_id", "wave_id", "event_id"))


def refresh_payloads(connection, tenant, payloads, at):
    from app.console_read_models import ledger
    identities = {value["w"] for (kind, _), value in payloads.items()
                  if kind == "events" and value.get("event_failure") and value.get("w") is not None}
    heads = {identity: json.loads(raw) for identity, raw in connection.execute(select(
        ledger.c.entity_id, ledger.c.payload_json).where(ledger.c.tenant_id == tenant,
            ledger.c.entity_type == "task_heads", ledger.c.entity_id.in_(identities)))} if identities else {}
    for (kind, _), value in payloads.items():
        if kind == "events" and (value.get("event_failure") or value.get("event_retry_category")):
            value.update(statistics.refresh(value, heads.get(value.get("w")), at))


def schedule(connection, tenant, before, after, at):
    from app.console_read_models import _upsert
    changed = {}
    for identity in {key[1] for key in before} | set(after):
        old = json.loads(before[("task_heads", identity)]) if before.get(("task_heads", identity)) else None
        cutoff = statistics.recovery_signature(after.get(identity))
        if statistics.recovery_signature(old) != cutoff:
            changed[identity] = facts.timestamp(cutoff)
    if not changed:
        return
    # Seek only sparse, still-relevant failures for affected waves. If an event
    # arrives later, its own outbox application sees the new head directly.
    affected, identities = set(), sorted(changed)
    for offset in range(0, len(identities), 256):
        candidates = union_all(*(select(literal(identity).label("wave_id"))
            for identity in identities[offset:offset+256])).subquery("recovery_candidates")
        exists = select(literal(1)).select_from(facts.facts).where(facts.facts.c.tenant_id == tenant,
            facts.facts.c.entity_type == "recent_failure_events", facts.facts.c.wave_id == candidates.c.wave_id
            ).correlate(candidates).exists()
        affected.update(connection.scalars(select(candidates.c.wave_id).where(exists)))
    if affected:
        _upsert(connection, jobs, [dict(tenant_id=tenant, wave_id=identity, cursor_id=0,
            queued_at=at, last_served_at=at, recovered_after=changed[identity]) for identity in affected],
            ("tenant_id", "wave_id"), ("cursor_id", "recovered_after"), bulk_parameters=True)


def pending(connection, tenant):
    from app import console_capture_namespace
    return (connection.execute(select(jobs.c.wave_id).where(jobs.c.tenant_id == tenant).limit(1)).first() is not None
            or connection.execute(select(marks.c.event_id).where(marks.c.tenant_id == tenant).limit(1)).first() is not None
            or console_capture_namespace.pending(connection, tenant, entity_type='tasks'))


def require_ready(connection, tenant):
    if pending(connection, tenant):
        raise RecoveryPending("Eventos recentes em consolidação; preserve o último resumo completo.")


def advance(connection, tenant, at, limit):
    from app.console_read_models import changes, _upsert
    if limit <= 0:
        return 0
    job = connection.execute(select(jobs).where(jobs.c.tenant_id == tenant)
        .order_by(jobs.c.last_served_at, jobs.c.wave_id).limit(1)).mappings().first()
    if job is None:
        return 0
    page = list(connection.execute(select(facts.facts.c.entity_id, facts.facts.c.source_id).where(
        facts.facts.c.tenant_id == tenant, facts.facts.c.entity_type == "recent_failure_events",
        facts.facts.c.wave_id == job["wave_id"], facts.facts.c.entity_id > job["cursor_id"])
        .order_by(facts.facts.c.entity_id).limit(limit)))
    condition = (jobs.c.tenant_id == tenant, jobs.c.wave_id == job["wave_id"])
    if not page:
        connection.execute(delete(jobs).where(*condition))
        return 1
    _upsert(connection, changes, [dict(tenant_id=tenant, entity_type="events", entity_id=identity,
        source_id=source, bootstrap=False, queued_at=at, changed_at=at) for identity, source in page],
        ("tenant_id", "entity_type", "entity_id"), ("changed_at",))
    _upsert(connection, marks, [dict(tenant_id=tenant, event_id=identity, wave_id=job["wave_id"])
        for identity, _source in page], ("tenant_id", "event_id"), ("wave_id",), bulk_parameters=True)
    connection.execute(update(jobs).where(*condition).values(cursor_id=page[-1][0],
        last_served_at=max(facts.timestamp(at), facts.timestamp(job["last_served_at"])+timedelta(microseconds=1))))
    return len(page)


def acknowledge(connection, tenant, consumed):
    identities = [identity for kind, identity in consumed if kind == "events"]
    if identities:
        connection.execute(delete(marks).where(marks.c.tenant_id == tenant, marks.c.event_id.in_(identities)))


def diagnostics(connection, tenant):
    from app.console_read_models import changes
    from app import console_capture_namespace
    work = [dict(row) for row in connection.execute(select(jobs).where(jobs.c.tenant_id == tenant)
                .order_by(jobs.c.queued_at, jobs.c.wave_id).limit(21)).mappings()]
    enrolled = [dict(row) for row in connection.execute(select(marks).where(marks.c.tenant_id == tenant)
                .order_by(marks.c.event_id).limit(21)).mappings()]
    cutoffs = sorted([dict(row) for owner in console_capture_namespace.for_tenant(connection, tenant)
        for row in connection.execute(select(changes.c.entity_id, changes.c.source_id, changes.c.queued_at)
        .where(changes.c.tenant_id == owner, changes.c.entity_type == "tasks")
        .order_by(changes.c.entity_id).limit(21)).mappings()], key=lambda row: row['entity_id'])[:21]
    # Keep diagnostics sampled, never count a growing event history.
    return {key: {"count_lower_bound": len(rows), "more": len(rows) > 20, "items": rows[:20]}
            for key, rows in (("jobs", work), ("pending_events", enrolled), ("task_cutoffs", cutoffs))}
