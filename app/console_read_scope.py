"""Explicit, frozen bootstrap cohort for an isolated small-project pilot.

The cohort restricts inventory capture physically, not by querying a flag from
an old writer snapshot. Readers cannot promote an aggregate lacking coverage.
No source is silently enrolled because it later moves into the pilot project.
"""

from sqlalchemy import (BigInteger, Boolean, Column, MetaData, String, Table,
                        Text, inspect, select, text, update)
from app import console_generation_context as generation_context

metadata = MetaData()
activation = Table("console_read_activation", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("kind", String(16), nullable=False),
    Column("identity", BigInteger),
)
members = Table("console_read_activation_sources", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("source_id", BigInteger, primary_key=True),
)
cursors = Table("console_read_scope_cursors", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("entity_type", String(64), primary_key=True),
    Column("owner_id", BigInteger, primary_key=True),
    Column("cursor_key", Text, nullable=False),
    Column("cursor_id", BigInteger, nullable=False),
    Column("done", Boolean, nullable=False),
)


def configuration(connection):
    # SQLAlchemy's pooled connection.info survives checkout. Bind the cache to
    # the actual transaction, never to the process or the pooled connection.
    transaction = connection.get_transaction()
    slot = generation_context.slot()
    previous = connection.info.get("console_activation_scope")
    if transaction is not None and previous is not None and previous[0] is transaction and previous[2] == slot:
        return previous[1]
    # A single snapshot covers both the activation and its frozen sources.
    # ALL can still have retained members while a pilot is expanding.
    rows = connection.execute(select(activation, members.c.source_id).select_from(
        activation.outerjoin(members, members.c.tenant_id == activation.c.tenant_id)
    ).where(activation.c.tenant_id == text(f"(SELECT tenant_id FROM console_read_control WHERE id={slot})")))
    result = {"kind": "ALL", "identity": None}
    known_sources = set()
    for tenant, kind, identity, source_id in rows:
        if "tenant_id" not in result:
            result.update(tenant_id=tenant, kind=kind, identity=identity)
        if source_id is not None:
            known_sources.add(source_id)
    result["source_ids"] = known_sources if result["kind"] != "ALL" else None
    result["retained_source_ids"] = known_sources if result["kind"] == "ALL" else set()
    # The first statement may have autobegun a transaction. Never cache None.
    connection.info["console_activation_scope"] = (connection.get_transaction(), result, slot)
    return result


def configure(connection, tenant, *, project_id=None, source_id=None):
    if project_id is not None and source_id is not None:
        raise ValueError("Choose one bootstrap scope")
    if any(value is not None and value <= 0 for value in (project_id, source_id)):
        raise ValueError("Scope IDs must be positive")
    if connection.execute(select(activation.c.kind).where(activation.c.tenant_id == tenant)).first() is not None:
        raise ValueError("The activation cohort is already configured")
    kind, identity, identities = "ALL", None, None
    if source_id is not None:
        identities = set(connection.execute(text("SELECT id FROM sources WHERE id=:id"), {"id": source_id}).scalars())
        kind, identity = "SOURCE", source_id
    elif project_id is not None:
        if connection.execute(text("SELECT id FROM migration_projects WHERE id=:id"), {"id": project_id}).first() is None:
            raise ValueError("Project not found")
        identities = set(connection.execute(text("SELECT id FROM sources WHERE migration_project_id=:id ORDER BY id LIMIT 1001"),
                                             {"id": project_id}).scalars())
        kind, identity = "PROJECT", project_id
    if identities is not None and not identities:
        raise ValueError("A scoped bootstrap requires at least one existing source")
    if identities is not None and len(identities) > 1000:
        raise ValueError("The pilot cohort exceeds 1000 sources; choose a smaller scope")
    if identities is not None:
        for table, prefix in (("objects", ["source_id", "object_key", "id"]),
                              ("transfer_queue_items", ["wave_id", "state", "id"])):
            if not any(index["column_names"][:len(prefix)] == prefix for index in inspect(connection).get_indexes(table)):
                raise ValueError(f"Scoped bootstrap requires the existing {table} cursor index; no index was built")
    connection.execute(activation.insert().values(tenant_id=tenant, kind=kind, identity=identity))
    if identities:
        connection.execute(members.insert(), [dict(tenant_id=tenant, source_id=value) for value in sorted(identities)])
    connection.info.pop("console_activation_scope", None)
    return configuration(connection)


def source_allowed(connection, identity):
    cohort = configuration(connection)["source_ids"]
    return cohort is None or identity in cohort


def _covers_sources(connection, cohort, project_id=None):
    # Source PKs are distinct. One more row than the frozen cohort proves
    # incomplete coverage, even when every preceding source belongs to it.
    query = "SELECT id FROM sources"
    params = {"bound": len(cohort) + 1}
    if project_id is not None:
        query += " WHERE migration_project_id=:project_id"
        params["project_id"] = project_id
    current = set(connection.execute(text(query + " LIMIT :bound"), params).scalars())
    return (project_id is None or bool(current)) and current <= cohort


def covers_project(connection, project_id):
    cohort = configuration(connection)["source_ids"]
    if cohort is None:
        return True
    return project_id is not None and _covers_sources(connection, cohort, project_id)


def covers_reader(connection, family, identity):
    cohort = configuration(connection)["source_ids"]
    if cohort is None:
        return True
    if family in {"transfer-queue", "operations", "observability", "console-security", "restore-monitor"}:
        # Drain controls count the queue's durable project_id, which may
        # deliberately differ from the source's current project. A frozen
        # source-only pilot does not capture every such cross-owner row.
        # Require the complete capture, never publish an incomplete zero.
        return False
    if family in {"source", "source-summary", "source-summary-light", "source-report", "waves",'source-throughput','pipeline-history'}:
        return identity in cohort
    if family=='pipeline-run':
        return connection.scalar(text('SELECT source_id FROM dynamic_pipeline_runs WHERE id=:id'),dict(id=identity)) in cohort
    if family in {'wave', 'wave-cost', 'wave-report', 'source-report-wave', 'restore-monitor-wave', 'pipeline-wave','flight-board-wave'}:
        source = connection.execute(text("SELECT source_id FROM waves WHERE id=:id"), {"id": identity}).scalar_one_or_none()
        return source in cohort
    if family in {"project", "project-summary", "executive", "discovery-queue", "deep-audits", "active-operations", "transfer-queue", "operations"} and identity:
        return covers_project(connection, identity)
    # Global catalogs and queues must not manufacture zeros for other sources.
    return _covers_sources(connection, cohort)


def retain_during_expansion(connection, scope, identity):
    cohort = configuration(connection)["retained_source_ids"]
    if not cohort:
        return False
    family = scope[3:] if scope.startswith("ui/") else scope
    if family in {"source", "source-summary", "source-summary-light", "source-report", "waves",'source-throughput','pipeline-history'}:
        return identity in cohort
    if family=='pipeline-run':
        return connection.scalar(text('SELECT source_id FROM dynamic_pipeline_runs WHERE id=:id'),dict(id=identity)) in cohort
    if family in {'wave', 'wave-cost', 'wave-report', 'source-report-wave', 'restore-monitor-wave', 'pipeline-wave','flight-board-wave'}:
        source = connection.execute(text("SELECT source_id FROM waves WHERE id=:id"), {"id": identity}).scalar_one_or_none()
        return source in cohort
    if family in {"project", "project-summary", "executive", "discovery-queue", "deep-audits", "active-operations", "transfer-queue", "operations"} and identity:
        return _covers_sources(connection, cohort, identity)
    return _covers_sources(connection, cohort)


def capture_predicate(connection, source_column, row, *, allow_unknown=False):
    cohort = configuration(connection)["source_ids"]
    if source_column is None or cohort is None:
        return "true"
    # IDs come from validated integer PKs. Constants are intentional: a
    # REPEATABLE READ writer begun before activation cannot see a new scope
    # table, but must still capture its later changes below a bootstrap cursor.
    values = ",".join(str(int(identity)) for identity in sorted(cohort))
    predicate = f"{row}.{source_column} IN ({values})" if values else "false"
    # A nullable source with a wave reference (for example an Event) is
    # resolved by the consumer's committed wave PK. Capture unknown owners
    # conservatively; an old snapshot must not discard that evidence.
    return f"({predicate}) OR {row}.{source_column} IS NULL" if allow_unknown else predicate


def payload_allowed(connection, kind, identity, payload):
    cohort = configuration(connection)["source_ids"]
    if cohort is None or not payload:
        return True
    source = identity if kind == "sources" else payload.get("s")
    return source is None or source in cohort


def enumeration_predicate(connection, name, names):
    cohort = configuration(connection)["source_ids"]
    if cohort is None:
        return "true"
    values = ",".join(str(int(identity)) for identity in sorted(cohort)) or "NULL"
    if name == "sources":
        return f"id IN ({values})"
    if "source_id" in names:
        owned = f"source_id IN ({values})"
        if "wave_id" in names:
            owned += f" OR (source_id IS NULL AND wave_id IN (SELECT id FROM waves WHERE source_id IN ({values})))"
        return owned
    if "wave_id" in names:
        return f"wave_id IN (SELECT id FROM waves WHERE source_id IN ({values}))"
    return "true"  # Small global configuration/identity metadata.


def enumerate_inventory(connection, control, kind, limit):
    """Seek existing production indexes, not a filtered tenant-wide PK scan.

    Objects: (source_id, object_key, id). Queue: (wave_id, state, id).
    Cursors, notifications and initial capture commit together. Membership is
    frozen; concurrent inserts/reassignments are handled by the durable outbox.
    """
    tenant = control["tenant_id"]
    if kind not in {"objects", "transfer_queue_items"}:
        raise ValueError("Unknown inventory traversal")
    where = (cursors.c.tenant_id == tenant, cursors.c.entity_type == kind)
    if connection.execute(select(cursors.c.owner_id).where(*where).limit(1)).first() is None:
        cohort = configuration(connection)["source_ids"]
        if cohort is None:
            raise ValueError("Scoped traversal requires a cohort")
        owners = sorted(cohort)
        if kind == "transfer_queue_items":
            values = ",".join(str(int(identity)) for identity in owners) or "NULL"
            owners = list(connection.execute(text(f"SELECT id FROM waves WHERE source_id IN ({values}) ORDER BY id")).scalars())
        if owners:
            connection.execute(cursors.insert(), [dict(tenant_id=tenant, entity_type=kind, owner_id=owner,
                cursor_key="", cursor_id=0, done=False) for owner in owners])
    job = connection.execute(select(cursors).where(*where, cursors.c.done.is_(False))
        .order_by(cursors.c.owner_id).limit(1)).mappings().first()
    if job is None:
        return [], True
    owner, key = ("source_id", "object_key") if kind == "objects" else ("wave_id", "state")
    rows = list(connection.execute(text(f"SELECT id,{key} AS cursor_key FROM {kind} WHERE {owner}=:owner "
        f"AND ({key},id)>(:key,:id) ORDER BY {key},id LIMIT :limit"),
        {"owner": job["owner_id"], "key": job["cursor_key"], "id": job["cursor_id"], "limit": limit}).mappings())
    connection.execute(update(cursors).where(*where, cursors.c.owner_id == job["owner_id"]).values(
        cursor_key=rows[-1]["cursor_key"] if rows else job["cursor_key"],
        cursor_id=rows[-1]["id"] if rows else job["cursor_id"], done=len(rows) < limit))
    done = connection.execute(select(cursors.c.owner_id).where(*where, cursors.c.done.is_(False)).limit(1)).first() is None
    return [row["id"] for row in rows], done
