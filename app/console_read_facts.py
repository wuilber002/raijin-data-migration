"""Indexed projection facts for bounded extrema and recent metadata lookups.

No inventory aggregates run here. One compact row replaces unbounded per-wave
MIN/MAX/history reads. These indexes belong to the derived model, so installing
the empty schema never builds an index over the production object inventory.
"""

from datetime import datetime, timedelta, timezone
import json

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, MetaData,
                        String, Table, delete, inspect, or_, select, text, update)

metadata = MetaData()
LIVE_TRANSFER_LIMIT = 4096


def live_transfer_ids(view, kind, *, sources=None, before=None):
    """Seek one sparse PK range before filtering owners or deadlines.

    PostgreSQL can mistake rare fact kinds for common ones, especially with
    generic plans. Never join the historical relation to the queue or publish
    a partial count when the bounded live set overflows.
    """
    if kind not in {"transferring_objects", "transfer_stall_clocks"}:
        raise ValueError("Expected a sparse transfer fact")
    rows = view.connection.execute(select(facts.c.entity_id, facts.c.source_id, facts.c.expires_at)
        .where(facts.c.tenant_id == view.tenant, facts.c.entity_type == kind)
        .order_by(facts.c.entity_id).limit(LIVE_TRANSFER_LIMIT + 1)).all()
    if len(rows) > LIVE_TRANSFER_LIMIT:
        from app.console_read_models import ProjectionUnavailable
        raise ProjectionUnavailable("Excesso de transferências ativas; preservado o último painel completo.")
    owners = None if sources is None else set(sources)
    return {identity for identity, source, deadline in rows
            if (owners is None or source in owners)
            and (before is None or (deadline is not None and timestamp(deadline) < before))}


TIMES = ("started_at", "completed_at", "requested_at", "restored_at", "expires_at", "verified_at", "observed_at", "available_requested_at")
facts = Table("console_read_facts", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("entity_type", String(64), primary_key=True),
    Column("entity_id", BigInteger, primary_key=True),
    Column("source_id", BigInteger), Column("wave_id", BigInteger),
    Column("state", String(80)), Column("kind", String(80)),
    Column("attempted", Boolean, nullable=False),
    Column("pending", Boolean, nullable=False),
    Column("scheduled", Boolean, nullable=False),
    Column("expiry_accounted", Boolean, nullable=False),
    *(Column(name, DateTime(timezone=True)) for name in TIMES),
    Index("ix_console_facts_source_recent", "tenant_id", "entity_type", "source_id", "entity_id"),
    Index("ix_console_facts_wave_recent", "tenant_id", "entity_type", "wave_id", "entity_id"),
    Index("ix_console_facts_source_state", "tenant_id", "entity_type", "source_id", "state", "entity_id"),
    Index("ix_console_facts_wave_state", "tenant_id", "entity_type", "wave_id", "state", "entity_id"),
    Index("ix_console_facts_due", "tenant_id", "expiry_accounted", "expires_at", "entity_id"),
)
Index("ix_console_facts_pending_change", facts.c.tenant_id, facts.c.entity_type, facts.c.source_id, facts.c.observed_at,
      postgresql_where=facts.c.pending.is_(True), sqlite_where=facts.c.pending.is_(True))
Index("ix_console_facts_pending_recent", facts.c.tenant_id, facts.c.entity_type, facts.c.source_id, facts.c.entity_id,
      postgresql_where=facts.c.pending.is_(True), sqlite_where=facts.c.pending.is_(True))
checkpoint = Table("console_read_facts_bootstrap", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("entity_type", String(64), primary_key=True),
    Column("cursor_id", BigInteger, nullable=False),
    Column("done", Boolean, nullable=False),
)
panel_jobs = Table("console_read_panel_jobs", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("family", String(32), primary_key=True),
    Column("scope_id", BigInteger, primary_key=True),
    Column("queued_at", DateTime(timezone=True), nullable=False),
    Column("due_at", DateTime(timezone=True), nullable=False),
    Column("attempts", BigInteger, nullable=False),
    Column("error_code", String(80)),
    Column("requested_version", BigInteger, nullable=False),
    Column('first_requested_version', BigInteger),
    Index("ix_console_panel_jobs_due", "tenant_id", "due_at", "queued_at"),
    Index("ix_console_panel_jobs_age", "tenant_id", "queued_at", "family", "scope_id"),
    Index('ix_console_panel_jobs_family_due', 'tenant_id', 'family', 'due_at', 'scope_id'),
)
Index('ix_console_cost_ready_jobs', panel_jobs.c.tenant_id, panel_jobs.c.family,
    panel_jobs.c.first_requested_version, panel_jobs.c.scope_id,
    postgresql_where=panel_jobs.c.attempts == 0, sqlite_where=panel_jobs.c.attempts == 0)
Index('ix_console_cost_retry_jobs', panel_jobs.c.tenant_id, panel_jobs.c.family, panel_jobs.c.due_at,
    panel_jobs.c.first_requested_version, panel_jobs.c.scope_id,
    postgresql_where=panel_jobs.c.attempts > 0, sqlite_where=panel_jobs.c.attempts > 0)
panel_bootstrap = Table("console_read_panel_bootstrap", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("source_cursor", BigInteger, nullable=False),
    Column("project_cursor", BigInteger, nullable=False),
    Column("sources_done", Boolean, nullable=False),
    Column("projects_done", Boolean, nullable=False),
    Column('wave_cursor', BigInteger, nullable=False, server_default=text('0')),
    Column('waves_done', Boolean, nullable=False, server_default=text('false')),
    Column('board_cursor', BigInteger, nullable=False, server_default=text('0')),
    Column('board_done', Boolean, nullable=False, server_default=text('true')),
    Column('board_attempt_cursor', BigInteger, nullable=False, server_default=text('0')),
    Column('board_attempt_done', Boolean, nullable=False, server_default=text('true')),
    Column('board_lane_cursor', BigInteger, nullable=False, server_default=text('0')),
    Column('board_lane_done', Boolean, nullable=False, server_default=text('true')),
    Column('board_queue_cursor', BigInteger, nullable=False, server_default=text('0')),
    Column('board_queue_done', Boolean, nullable=False, server_default=text('true')),
)
for name in TIMES:
    Index("ix_console_facts_wave_" + name, facts.c.tenant_id, facts.c.entity_type, facts.c.wave_id, facts.c[name],
          postgresql_where=facts.c[name].is_not(None), sqlite_where=facts.c[name].is_not(None))
# Source completion reports need these two boundaries; the remaining extrema
# roll up from the wave snapshots, not from a second source inventory scan.
for name in ("started_at", "completed_at", "observed_at"):
    Index("ix_console_facts_source_" + name, facts.c.tenant_id, facts.c.entity_type, facts.c.source_id, facts.c[name],
          postgresql_where=facts.c[name].is_not(None), sqlite_where=facts.c[name].is_not(None))


def timestamp(value):
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime):
        value = datetime.fromtimestamp(value, timezone.utc)
    return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc)


def sync(connection, tenant, changes, failures=0):
    from app.console_read_models import _upsert, entity_predicate, now
    from app.console_object_statistics import audit_fact
    from app.console_activity_statistics import clock as activity_clock
    from app import console_event_statistics as event_statistics
    from app import console_restore_risk as restore_risk
    from app import console_auth_statistics as auth_statistics
    from app import console_report_timeline as report_timeline
    from app.console_transfer_read_model import TRANSFER_KINDS, WAVE_EVENT_STATES
    from app import console_restore_monitor, console_flight_board_inputs
    rows, removed = [], []
    expanded = dict(changes)
    for (kind, identity), payload in changes.items():
        expanded.update({(alias, identity): value for alias, value in console_restore_monitor.aliases(kind, payload).items()})
        expanded.update({(alias, identity): value for alias, value in report_timeline.aliases(kind, payload).items()})
        expanded.update({(alias, identity): value for alias, value in console_flight_board_inputs.aliases(kind, payload).items()})
        if kind == 'restore_object_results':
            # Applied owner references / reason indexes own this growing
            # history. Do not duplicate every Batch result as a timestamp-free
            # row in the general recent-metadata index.
            expanded[(kind, identity)] = None
        elif kind=='runtime_lane_measurements':
            # Sparse capacity observations own this metadata; do not copy
            # the zero-valued runtime history into the generic time index.
            expanded[(kind,identity)]=None
        elif kind in auth_statistics.KINDS:
            if kind in auth_statistics.CLOCKS:
                expanded[(auth_statistics.CLOCKS[kind], identity)] = auth_statistics.clock(payload)
            # These entities need only a sparse due clock, not a second copy
            # of every login/session/audit identity with null timestamps.
            expanded[(kind, identity)] = None
        elif kind == "objects":
            expanded[("audit_objects", identity)] = audit_fact(payload)
            expanded[("activity_clocks", identity)] = activity_clock(payload)
            expanded[("restore_risk_objects", identity)] = restore_risk.fact(payload)
            expanded[("transferring_objects", identity)] = ({**payload, "expiry_accounted": True}
                if payload and payload.get("t") == "TRANSFERRING" else None)
            deadline = (timestamp(payload["last_progress_at"])+timedelta(minutes=10)
                        if payload and payload.get("t") == "TRANSFERRING" and payload.get("last_progress_at") else None)
            expanded[("transfer_stall_clocks", identity)] = (dict(s=payload.get("s"), w=payload.get("w"),
                t=payload.get("t"), fact_expires_at=deadline.isoformat(), expiry_accounted=deadline < now())
                if deadline else None)
        elif kind == "waves":
            expanded[(restore_risk.DEADLINE_CLOCK, identity)] = restore_risk.deadline_clock(payload, identity, now())
        elif kind == "tasks":
            # Only the original task owns its deadline. Sparse lookup aliases
            # are not operational entity types and must never enter the outbox.
            reference = {**payload, "fact_expires_at": None, "expiry_accounted": True} if payload else None
            expanded[("verify_tasks", identity)] = reference if payload and payload.get("kind") == "VERIFY_WAVE" else None
            expanded[("running_tasks", identity)] = reference if payload and payload.get("t") == "RUNNING" else None
            for suffix in ("running_transfer", "running", "ready"):
                selected = bool(payload and payload.get("kind") in TRANSFER_KINDS and (
                    suffix == "running_transfer" and payload.get("t") == "RUNNING" and payload.get("kind") == "TRANSFER_CONTINUOUS"
                    or suffix == "running" and payload.get("t") == "RUNNING"
                    or suffix == "ready" and payload.get("t") == "READY"))
                expanded[("queue_tasks_"+suffix, identity)] = reference if selected else None
        elif kind == "discovery_jobs":
            expanded[("running_discovery_jobs", identity)] = payload if payload and payload.get("t") == "RUNNING" else None
        elif kind == "events":
            expanded[("event_clocks", identity)] = event_statistics.clock(payload)
            expanded[("recent_failure_events", identity)] = event_statistics.recent_failure_fact(payload)
            expanded[("audit_completion_events", identity)] = (payload if payload and payload.get("kind") in
                {"INTEGRITY_VERIFICATION_COMPLETED", ""} else None)
            expanded[("source_events", identity)] = payload if payload and payload.get("w") is None else None
            expanded[("wave_state_events", identity)] = payload if payload and payload.get("kind") in WAVE_EVENT_STATES else None
        elif kind == "transfer_lane_measurements":
            expanded[("positive_lane_measurements", identity)] = payload if payload and payload.get("aggregate_mbps", 0) > 0 else None
    for (kind, identity), payload in expanded.items():
        # Totals/state membership already live in cells. The timestamp index
        # need not duplicate millions of untouched discovered objects with no
        # timestamp. Metadata recent lookups and active object detail remain.
        temporal = payload and any(payload.get("fact_" + name) is not None for name in TIMES)
        if not payload or (kind == "objects" and not temporal and payload.get("t") != "TRANSFERRING"):
            removed.append((kind, identity))
            continue
        row = dict(tenant_id=tenant, entity_type=kind, entity_id=identity,
            source_id=payload.get("s"), wave_id=payload.get("w"),
            state=payload.get("t"), kind=payload.get("kind"),
            attempted=bool(payload.get("attempts")), pending=bool(payload.get("pending")),
            scheduled=bool(payload.get("scheduled")), expiry_accounted=bool(payload.get("expiry_accounted", True)))
        row.update({name: timestamp(payload.get("fact_" + name)) for name in TIMES})
        rows.append(row)
    if rows:
        _upsert(connection, facts, rows, ("tenant_id", "entity_type", "entity_id"),
                tuple(name for name in rows[0] if name not in {"tenant_id", "entity_type", "entity_id"}),
                bulk_parameters=True, skip_unchanged=True)
    if removed:
        from app import console_fact_write_pages
        # One ledger entry can fan out into many sparse aliases. Never send
        # an oversized PostgreSQL packet back to a single expanded OR delete.
        pg = connection.dialect.name == 'postgresql'
        limit = console_fact_write_pages.MAX_IDENTITIES if pg else len(removed)
        for start in range(0, len(removed), limit):
            packet = removed[start:start+limit]
            if console_fact_write_pages.delete_entities(connection, facts, tenant, packet, failures):
                continue
            fallback = console_fact_write_pages.page_size(failures) if pg else len(packet)
            for offset in range(0, len(packet), fallback):
                connection.execute(delete(facts).where(facts.c.tenant_id == tenant,
                    entity_predicate(facts, packet[offset:offset+fallback])))


def recent(connection, tenant, kind, scope, identity, *, states=None, exclude_states=None, pending=None, scheduled=None, limit=1):
    if scope not in {"source", "wave"} or not 1 <= limit <= 200:
        raise ValueError("Invalid fact lookup")
    query = select(facts.c.entity_id).where(facts.c.tenant_id == tenant, facts.c.entity_type == kind,
                                           facts.c[scope + "_id"] == identity)
    if states is not None:
        query = query.where(facts.c.state.in_(states))
    if exclude_states is not None:
        query = query.where(facts.c.state.not_in(exclude_states))
    if pending is not None:
        query = query.where(facts.c.pending.is_(pending))
    if scheduled is not None:
        query = query.where(facts.c.scheduled == scheduled)
    return list(connection.execute(query.order_by(facts.c.entity_id.desc()).limit(limit)).scalars())


def edge(connection, tenant, kind, scope, identity, field, *, last=False, pending=None):
    if field not in TIMES or scope not in {"source", "wave"}:
        raise ValueError("Invalid projection edge")
    column = facts.c[field]
    query = select(column).where(facts.c.tenant_id == tenant,
        facts.c.entity_type == kind, facts.c[scope + "_id"] == identity, column.is_not(None))
    if pending is not None:
        query = query.where(facts.c.pending.is_(pending))
    value = connection.execute(query.order_by(column.desc() if last else column.asc()).limit(1)).scalar_one_or_none()
    return timestamp(value)


def wave_edges(connection, tenant, identities):
    """Batch indexed first/last probes, never group the underlying inventory."""
    from app import main
    if not 1 <= len(identities) <= 100:
        raise ValueError('Invalid wave edge batch')
    wave = main.Wave.__table__
    fields = (('started_at', False), ('completed_at', True), ('requested_at', False),
              ('restored_at', False), ('restored_at', True), ('expires_at', False),
              ('expires_at', True), ('available_requested_at', False))
    probes = []
    for field, last in fields:
        column = facts.c[field]
        probes.append(select(column).where(
            facts.c.tenant_id == tenant, facts.c.entity_type == 'objects',
            facts.c.wave_id == wave.c.id, column.is_not(None)
        ).order_by(column.desc() if last else column.asc()).limit(1).correlate(wave).scalar_subquery())
    query = select(wave.c.id, *probes).where(wave.c.id.in_(identities))
    return {row[0]: {key: timestamp(value) for key, value in zip(fields, row[1:])}
            for row in connection.execute(query)}


def latest_timed_id(connection, tenant, kind, scope, identity, field, *, since=None):
    if field not in TIMES or scope not in {"source", "wave"}:
        raise ValueError("Invalid projection time lookup")
    column = facts.c[field]
    query = select(facts.c.entity_id).where(facts.c.tenant_id == tenant, facts.c.entity_type == kind,
        facts.c[scope + "_id"] == identity, column.is_not(None))
    if since is not None:
        query = query.where(column >= timestamp(since))
    return connection.execute(query.order_by(column.desc(), facts.c.entity_id.desc()).limit(1)).scalar_one_or_none()


def oldest_due_query(tenant, at):
    return (select(facts.c.expires_at).where(facts.c.tenant_id == tenant,
        facts.c.expiry_accounted.is_(False), facts.c.expires_at <= at)
        .order_by(facts.c.expires_at).limit(1))


def oldest_due(connection, tenant, at):
    return timestamp(connection.scalar(oldest_due_query(tenant, at)))


def prepare(connection, tenant, *, fresh=False):
    from app.console_read_models import ENTITY_TABLES, _upsert,flight_capacity_inputs
    present = set(inspect(connection).get_table_names())
    existing = set(connection.execute(select(checkpoint.c.entity_type).where(checkpoint.c.tenant_id == tenant)).scalars())
    rows = [dict(tenant_id=tenant, entity_type=kind, cursor_id=0, done=fresh or kind in flight_capacity_inputs.INDEPENDENT)
            for kind in ENTITY_TABLES if kind in present and kind not in existing]
    if rows:
        _upsert(connection, checkpoint, rows, ("tenant_id", "entity_type"), ("cursor_id", "done"))


def replay(connection, tenant, limit):
    """Existing ledgers upgrade through the same outbox, never a raw scan."""
    from app.console_read_models import changes, ledger, _upsert, now, cost_inputs, cost_wave_metadata, report_statistics, report_timeline, report_records
    from app import console_export_report_values as export_values
    from app import console_source_report_metadata as report_metadata, console_restore_monitor, console_pipeline_statistics, console_pipeline_history
    from app import console_flight_dto_inputs as flight_dto_inputs
    prepare(connection, tenant)
    job = connection.execute(select(checkpoint).where(checkpoint.c.tenant_id == tenant, checkpoint.c.done.is_(False))
        .order_by(checkpoint.c.entity_type).limit(1)).mappings().first()
    if job is None or limit <= 0:
        return 0
    from app import console_queue_index
    if job["entity_type"] == console_queue_index.TIER_REPLAY:
        return console_queue_index.replay_tiers(connection, tenant, job["cursor_id"], limit)
    # Do not declare the upgrade complete while the previous page is still
    # awaiting the ordinary transactional contribution/ack path.
    if connection.execute(select(changes.c.entity_id).where(changes.c.tenant_id == tenant,
        changes.c.entity_type == job["entity_type"]).limit(1)).first():
        return 0
    page = list(connection.execute(select(ledger.c.entity_id, ledger.c.payload_json).where(
        ledger.c.tenant_id == tenant, ledger.c.entity_type == job["entity_type"], ledger.c.entity_id > job["cursor_id"])
        .order_by(ledger.c.entity_id).limit(limit)))
    stamp = now()
    rows = []
    for identity, raw in page:
        payload = json.loads(raw)
        if (payload.get("panel_version") != 1
                or (job['entity_type'] == 'console_sessions' and payload.get('session_nav_version') != 1)
                or (job['entity_type'] in console_restore_monitor.NAV_KINDS and payload.get('monitor_nav_version') != console_restore_monitor.NAV_VERSION)
                or (job['entity_type'] in cost_inputs.FIELDS and payload.get('cost_input_version') != cost_inputs.VERSION)
                or (job['entity_type'] in {'sources','waves'} and (
                    type(payload.get('source_report_metadata_version')) is not int
                    or payload['source_report_metadata_version'] != export_values.VERSION))
                or (job["entity_type"] == "tasks" and payload.get("task_version") != 1)
                or (job["entity_type"] == "events" and payload.get("event_version") != 1)
                or (job["entity_type"] == "objects" and payload.get("activity_version") != 1)
                or (job["entity_type"] == "objects" and payload.get("forecast_version") != 1)
                or (job["entity_type"] == "waves" and payload.get("deadline_version") != 1)
                or (job["entity_type"] == "waves" and cost_wave_metadata.needs_replay(payload))
                or (job['entity_type'] == 'waves' and report_metadata.needs_replay(payload))
                or (job['entity_type'] == 'waves'
                    and payload.get('pipeline_statistics_version') != console_pipeline_statistics.VERSION)
                or (job['entity_type'] == 'dynamic_pipeline_runs'
                    and payload.get('pipeline_history_metadata_version') != console_pipeline_history.VERSION)
                or flight_dto_inputs.needs_replay(payload, job['entity_type'])
                or (job['entity_type'] in report_statistics.KINDS
                    and payload.get('report_statistics_version') != report_statistics.VERSION)
                or (job['entity_type'] in report_timeline.KINDS
                    and payload.get('report_timeline_version') != report_timeline.VERSION)
                or (job['entity_type'] in report_records.KINDS
                    and payload.get('report_record_version') != report_records.VERSION)
                or (job["entity_type"] in {"objects", "tasks", "events", "discovery_jobs"}
                and payload.get("detail_version") != 1) or (job["entity_type"] in {
                    "objects", "tasks", "events", "transfer_queue_items"} and payload.get("queue_version") != 1)):
            rows.append(dict(tenant_id=tenant, entity_type=job["entity_type"], entity_id=identity,
                bootstrap=False, queued_at=stamp, changed_at=stamp, source_id=payload.get("s")))
    if rows:
        _upsert(connection, changes, rows, ("tenant_id", "entity_type", "entity_id"), ("changed_at",))
    connection.execute(update(checkpoint).where(checkpoint.c.tenant_id == tenant,
        checkpoint.c.entity_type == job["entity_type"]).values(
            cursor_id=page[-1][0] if page else job["cursor_id"], done=not page))
    return max(1, len(page))


def ready_expression(tenant):
    enrolled = select(checkpoint.c.entity_type).where(checkpoint.c.tenant_id == tenant)
    return enrolled.exists() & ~enrolled.where(checkpoint.c.done.is_(False)).exists()


def ready(connection, tenant):
    return connection.scalar(select(ready_expression(tenant)))


def expire_due(connection, tenant, at, limit):
    from app.console_read_models import changes, _upsert
    from app.console_restore_risk import RISK_CLOCK, DEADLINE_CLOCK
    from app.console_auth_statistics import CLOCKS
    auth_owners = {alias: kind for kind, alias in CLOCKS.items()}
    rows = list(connection.execute(select(facts.c.entity_type, facts.c.entity_id, facts.c.source_id).where(
        facts.c.tenant_id == tenant, facts.c.expiry_accounted.is_(False), facts.c.expires_at <= at)
        .where(or_(facts.c.entity_type != "transfer_stall_clocks", facts.c.expires_at < at))
        .order_by(facts.c.expires_at, facts.c.entity_id).limit(limit)))
    if rows:
        # Multiple derived deadlines may point to the same operational entity
        # in this batch. PostgreSQL ON CONFLICT cannot update a row twice.
        identities = {("objects" if kind in {"transfer_stall_clocks", "activity_clocks"} else "events" if kind == "event_clocks"
                      else "waves" if kind in {RISK_CLOCK, DEADLINE_CLOCK} else auth_owners.get(kind, kind), identity): source
                      for kind, identity, source in rows}
        _upsert(connection, changes, [dict(tenant_id=tenant, entity_type=kind, entity_id=identity, source_id=source,
            bootstrap=False, queued_at=at, changed_at=at) for (kind, identity), source in identities.items()],
            ("tenant_id", "entity_type", "entity_id"), ("changed_at",))
        # Forecast boundaries are builder-owned, unlike object/task clocks.
        # The durable wave outbox is now their delivery guarantee. Mark them
        # once here so a waiting panel cannot continually enqueue the same due
        # boundary before its next successful build replaces it.
        one_shot = [identity for kind, identity, _source in rows if kind == RISK_CLOCK]
        if one_shot:
            connection.execute(update(facts).where(facts.c.tenant_id == tenant,
                facts.c.entity_type == RISK_CLOCK, facts.c.entity_id.in_(one_shot)).values(expiry_accounted=True))
    return len(rows)
