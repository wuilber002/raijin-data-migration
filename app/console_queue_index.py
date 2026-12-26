"""Incremental numeric queue positions for console projections only.

This is not an admission/dispatch queue. Its eligibility flag reproduces the
dashboard's retry-time filter and never grants a lease. Candidate and boundary
lookups seek derived indexes; they do not sort or recount the durable backlog.
No object key, lease token, credential or provider error is copied here.
"""

from sqlalchemy import BigInteger, Boolean, Column, DateTime, Index, MetaData, String, Table, delete, select, update

from app.console_read_facts import timestamp

VERSION = 1
ACTIVE = {"AVAILABLE", "READY", "LEASED", "MULTIPART_RESUME", "RETRY_WAIT", "FAILED"}
WAITING = {"AVAILABLE", "READY", "MULTIPART_RESUME", "RETRY_WAIT"}
TIER_REPLAY = "lane-tier-v1"
CANDIDATES = {"READY", "MULTIPART_RESUME", "RETRY_WAIT"}
metadata = MetaData()


def live_leases(view):
    """One row per lease, including repeated object IDs. Never truncate."""
    from app.console_read_facts import LIVE_TRANSFER_LIMIT
    rows = view.connection.execute(select(positions.c.wave_id, positions.c.object_id)
        .where(positions.c.tenant_id == view.tenant, positions.c.state == "LEASED")
        .order_by(positions.c.entity_id).limit(LIVE_TRANSFER_LIMIT + 1)).all()
    if len(rows) > LIVE_TRANSFER_LIMIT:
        from app.console_read_models import ProjectionUnavailable
        raise ProjectionUnavailable("Excesso de reservas ativas; preservado o último painel completo.")
    return rows


positions = Table("console_queue_positions", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("entity_id", BigInteger, primary_key=True),
    Column("source_id", BigInteger, nullable=False),
    Column("wave_id", BigInteger, nullable=False),
    Column("object_id", BigInteger, nullable=False),
    Column("project_id", BigInteger),
    Column("state", String(32), nullable=False),
    Column("size_bytes", BigInteger, nullable=False),
    Column("priority_score", BigInteger, nullable=False),
    Column("priority_band", String(32), nullable=False),
    Column("available_at", DateTime(timezone=True)),
    Column("expires_at", DateTime(timezone=True)),
    Column("expires_unknown", Boolean, nullable=False),
    Column("retry_at", DateTime(timezone=True)),
    Column("eligible", Boolean, nullable=False),
    Index("ix_console_queue_object", "tenant_id", "object_id", "entity_id"),
    Index("ix_console_queue_source_state", "tenant_id", "source_id", "state", "entity_id"),
    Index("ix_console_queue_state", "tenant_id", "state", "entity_id"),
    Index("ix_console_queue_due", "tenant_id", "eligible", "retry_at", "entity_id"),
)
Index("ix_console_queue_candidate", positions.c.tenant_id, positions.c.wave_id,
      positions.c.eligible, positions.c.priority_score.desc(), positions.c.expires_unknown, positions.c.expires_at,
      positions.c.available_at, positions.c.entity_id)
for scope in ("source_id", "wave_id"):
    for field in ("available_at", "expires_at"):
        Index("ix_console_queue_" + scope + "_" + field,
              positions.c.tenant_id, positions.c[scope], positions.c.state, positions.c[field], positions.c.entity_id)


def encode(row):
    # Optional columns keep small isolated adapters compatible; a production
    # queue row always owns an object, wave and source.
    result = {"queue_version": VERSION}
    for name in ("object_id", "project_id", "priority_score", "priority_band", "dispatch_batch_id"):
        if row.get(name) is not None:
            result[name] = row[name]
    for name in ("available_at", "retry_at", "last_dispatched_at", "lease_expires_at"):
        if row.get(name) is not None:
            result[name] = timestamp(row[name]).isoformat()
    if row.get("preemption_successor_item_id") is not None:
        result["handoff"] = True
    return result


def extra_contributions(payload):
    if payload.get("queue_version") != VERSION:
        return {}
    result = {}
    state = str(payload["t"])
    if state in WAITING and payload.get("w") and payload.get("lane_tier"):
        result[("wave", payload["w"], "lane-tier:" + state + ":" + payload["lane_tier"])] = {
            "objects": 1, "bytes": int(payload.get("b") or 0)}
    values = {"objects": 1, "bytes": int(payload.get("b") or 0),
              "handoff": int(bool(payload.get("handoff")))}
    for scope, identity in (("source", payload.get("s")), ("wave", payload.get("w"))):
        if identity is not None and state in ACTIVE - {"FAILED"}:
            result[(scope, identity, "priority:" + str(payload.get("priority_band") or "NORMAL"))] = {"objects": 1}
    if payload.get("project_id") is not None:
        result[("queue-project", payload["project_id"], "queue:" + state)] = values
    return result


def replay_tiers(connection, tenant, cursor, limit):
    """Upgrade only live positions, in PK order, through normal Root capture."""
    from app import console_read_models as rm
    rows = connection.execute(select(positions.c.entity_id, positions.c.source_id, positions.c.state)
        .where(positions.c.tenant_id == tenant, positions.c.entity_id > cursor)
        .order_by(positions.c.entity_id).limit(limit)).all()
    enqueue_tiers(connection, tenant, [(r.entity_id, r.source_id) for r in rows if r.state in WAITING])
    connection.execute(update(rm.facts.checkpoint).where(rm.facts.checkpoint.c.tenant_id == tenant,
        rm.facts.checkpoint.c.entity_type == TIER_REPLAY).values(
            cursor_id=rows[-1].entity_id if rows else cursor, done=not rows))
    return max(1, len(rows))


def enqueue_tiers(connection, tenant, entries):
    if not entries:
        return
    from app import console_read_models as rm
    stamp = rm.now()
    rm._upsert(connection, rm.changes, [dict(tenant_id=tenant, entity_type="transfer_queue_items",
        entity_id=identity, source_id=source, bootstrap=False, queued_at=stamp, changed_at=stamp)
        for identity, source in entries], ("tenant_id", "entity_type", "entity_id"), ("changed_at",))


def sync(connection, tenant, changes, at):
    from app.console_read_models import _upsert
    rows, removed = [], []
    for (kind, identity), payload in changes.items():
        if kind != "transfer_queue_items":
            continue
        if not payload or payload.get("queue_version") != VERSION or payload.get("t") not in ACTIVE or not payload.get("object_id"):
            removed.append(identity)
            continue
        state = str(payload["t"])
        retry = timestamp(payload.get("retry_at")) if state in CANDIDATES else None
        rows.append(dict(tenant_id=tenant, entity_id=identity, source_id=payload["s"],
            wave_id=payload["w"], object_id=payload["object_id"], project_id=payload.get("project_id"),
            state=state, size_bytes=int(payload.get("b") or 0),
            priority_score=int(payload.get("priority_score") or 0),
            priority_band=payload.get("priority_band") or "NORMAL",
            available_at=timestamp(payload.get("available_at")), expires_at=timestamp(payload.get("fact_expires_at")),
            expires_unknown=payload.get("fact_expires_at") is None,
            retry_at=retry, eligible=state in CANDIDATES and (retry is None or retry <= timestamp(at))))
    if rows:
        _upsert(connection, positions, rows, ("tenant_id", "entity_id"),
                tuple(name for name in rows[0] if name not in {"tenant_id", "entity_id"}), bulk_parameters=True)
    if removed:
        connection.execute(delete(positions).where(positions.c.tenant_id == tenant, positions.c.entity_id.in_(removed)))


def advance_due(connection, tenant, at, limit):
    """Clock-only changes share the consolidator budget and invalidate readers."""
    if limit <= 0:
        return []
    rows = list(connection.execute(select(positions.c.entity_id, positions.c.source_id).where(
        positions.c.tenant_id == tenant, positions.c.eligible.is_(False), positions.c.retry_at <= at)
        .order_by(positions.c.retry_at, positions.c.entity_id).limit(limit)))
    if rows:
        connection.execute(update(positions).where(positions.c.tenant_id == tenant,
            positions.c.entity_id.in_([row.entity_id for row in rows])).values(eligible=True))
    return rows


def oldest_due_query(tenant, at):
    return (select(positions.c.retry_at).where(
        positions.c.tenant_id == tenant, positions.c.eligible.is_(False), positions.c.retry_at <= at)
        .order_by(positions.c.retry_at, positions.c.entity_id).limit(1))


def oldest_due(connection, tenant, at):
    return timestamp(connection.scalar(oldest_due_query(tenant, at)))


def candidate_statement(tenant, wave_id):
    return (select(positions).where(positions.c.tenant_id == tenant,
        positions.c.wave_id == wave_id, positions.c.eligible.is_(True))
        .order_by(positions.c.priority_score.desc(), positions.c.expires_unknown, positions.c.expires_at,
                  positions.c.available_at, positions.c.entity_id).limit(1))


def candidate(connection, tenant, wave_id):
    return connection.execute(candidate_statement(tenant, wave_id)).mappings().first()


def boundary(connection, tenant, scope, identity, field, states):
    if scope not in {"source", "wave"} or field not in {"available_at", "expires_at"}:
        raise ValueError("Invalid queue boundary")
    # Each seek fixes the indexed state prefix. A single IN + ORDER BY can
    # force a sort of a million-row range on PostgreSQL.
    values = []
    for state in states:
        value = connection.execute(select(positions.c[field]).where(positions.c.tenant_id == tenant,
            positions.c[scope + "_id"] == identity, positions.c.state == state,
            positions.c[field].is_not(None)).order_by(positions.c[field], positions.c.entity_id).limit(1)).scalar_one_or_none()
        if value is not None:
            values.append(timestamp(value))
    return min(values) if values else None
