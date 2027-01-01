"""Durable guard against publishing a partially applied wave denominator.

Rows are identities only, not another inventory. Object membership/size changes
mark a source until the ordinary contribution/ack transaction applies them.
Progress-only updates must not postpone a denominator indefinitely. The upgrade
enrols existing outbox identities in bounded pages; it never scans objects.
"""

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, MetaData, String,
                        Table, case, column, delete, select, table, true, update)

metadata = MetaData()
pending = Table("console_membership_pending", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("entity_id", BigInteger, primary_key=True),
    Column("source_id", BigInteger),
    Column("previous_source_id", BigInteger),
    Column("queued_at", DateTime(timezone=True), nullable=False),
    Index("ix_console_membership_source", "tenant_id", "source_id", "entity_id"),
    Index("ix_console_membership_previous", "tenant_id", "previous_source_id", "entity_id"),
)
checkpoint = Table("console_membership_bootstrap", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("cursor_id", BigInteger, nullable=False),
    Column("ready", Boolean, nullable=False),
)


class MembershipPending(RuntimeError):
    """Expected consolidation state; preserve the last complete panel."""


def panel_blocked(connection, tenant, family, identity):
    if family in {'source-report-wave','restore-monitor-wave','flight-board-wave'}:
        from app.console_read_facts import facts
        source=connection.scalar(select(facts.c.source_id).where(facts.c.tenant_id==tenant,
            facts.c.entity_type=='waves',facts.c.entity_id==identity))
        return blocked(connection,tenant,[source]) if source is not None else False
    if family in {"waves", "source-report"}:
        return blocked(connection, tenant, [identity])
    if family not in {"transfer-queue", "deep-audits", "operations", "observability"}:
        return False
    from app import console_capture_namespace
    sources = table('sources', column('id'), column('migration_project_id'))
    complete = ready_expression(tenant)
    for owner in console_capture_namespace.for_tenant(connection, tenant):
        marks = select(pending.c.entity_id).where(pending.c.tenant_id == owner)
        if family == "transfer-queue" and not identity:
            # Even the removal of a source changes the global queue.
            complete = complete & ~marks.exists()
            continue
        # Do not fetch all source IDs or issue two round trips per source.
        # A correlated LIMIT keeps both index prefixes fixed even with a
        # large pending backlog for another project. Unknown owners block all.
        def probe(field):
            return (marks.where(field == sources.c.id).correlate(sources)
                    .order_by(pending.c.entity_id).limit(1).scalar_subquery().is_not(None))
        affected = select(sources.c.id).where(
            probe(pending.c.source_id) | probe(pending.c.previous_source_id))
        if identity:
            affected = affected.where(sources.c.migration_project_id == identity)
        clear = ~marks.where(pending.c.source_id.is_(None)).exists() & ~affected.exists()
        # In the usual empty case, do not even visit the source catalog.
        complete = complete & case((marks.exists(), clear), else_=true())
    return not connection.scalar(select(complete))


def prepare(connection, tenant):
    if connection.execute(select(checkpoint.c.tenant_id).where(checkpoint.c.tenant_id == tenant)).first() is None:
        connection.execute(checkpoint.insert().values(tenant_id=tenant, cursor_id=0, ready=False))


def ready_expression(tenant):
    return select(checkpoint.c.ready).where(
        checkpoint.c.tenant_id == tenant, checkpoint.c.ready.is_(True)).exists()


def ready(connection, tenant):
    return connection.scalar(select(ready_expression(tenant)))


def advance(connection, tenant, limit):
    """Enrol old changes before any new denominator is trusted after upgrade.

    Trigger writes after installation mark their membership directly, including
    identities below this cursor. A late commit therefore cannot escape it.
    Existing marks win over enrollment: they retain the first previous owner.
    """
    from app.console_read_models import changes
    if limit <= 0:
        return 0
    prepare(connection, tenant)
    row = connection.execute(select(checkpoint).where(checkpoint.c.tenant_id == tenant)).mappings().one()
    if row["ready"]:
        return 0
    page = list(connection.execute(select(changes.c.entity_id, changes.c.source_id,
        changes.c.previous_source_id, changes.c.queued_at).where(changes.c.tenant_id == tenant,
            changes.c.entity_type == "objects", changes.c.entity_id > row["cursor_id"])
        .order_by(changes.c.entity_id).limit(limit)).mappings())
    if page:
        if connection.dialect.name == "postgresql":
            from sqlalchemy.dialects.postgresql import insert
        elif connection.dialect.name == "sqlite":
            from sqlalchemy.dialects.sqlite import insert
        else:
            raise ValueError("Unsupported membership barrier database")
        connection.execute(insert(pending).values([dict(tenant_id=tenant, **item) for item in page])
            .on_conflict_do_nothing(index_elements=["tenant_id", "entity_id"]))
    connection.execute(update(checkpoint).where(checkpoint.c.tenant_id == tenant).values(
        cursor_id=page[-1]["entity_id"] if page else row["cursor_id"], ready=len(page) < limit))
    return max(1, len(page))


def acknowledge(connection, tenant, identities):
    identities = list({identity for kind, identity in identities if kind == "objects"})
    if identities:
        connection.execute(delete(pending).where(pending.c.tenant_id == tenant, pending.c.entity_id.in_(identities)))


def blocked(connection, tenant, source_ids, *, affected=None):
    if not ready(connection, tenant):
        return True
    from app import console_capture_namespace
    # Separate seeks fix every index prefix. An OR/IN over a busy source can
    # make the planner materialize an enormous bitmap just to answer LIMIT 1.
    for owner in console_capture_namespace.for_tenant(connection, tenant):
        if connection.execute(select(pending.c.entity_id).where(pending.c.tenant_id == owner).limit(1)).first() is None:
            continue
        for identity in set(source_ids):
            for column in (pending.c.source_id, pending.c.previous_source_id):
                if connection.execute(select(pending.c.entity_id).where(pending.c.tenant_id == owner,
                    column == identity).order_by(pending.c.entity_id).limit(1)).first() is not None:
                    if affected is None:
                        return True
                    affected.add(identity)
                    break
        if connection.execute(select(pending.c.entity_id).where(pending.c.tenant_id == owner,
            pending.c.source_id.is_(None)).order_by(pending.c.entity_id).limit(1)).first() is not None:
            return True
    # Historical outbox rows without a captured source must be applied before
    # any scope can claim it has an exact wave denominator.
    return False


def postgres_trigger(names):
    """Fixed object identifiers only; included after the original outbox lock."""
    if not {"id", "source_id", "wave_id", "size_bytes"} <= names:
        return ""
    different = " OR ".join(f"OLD.{name} IS DISTINCT FROM NEW.{name}" for name in ("id", "source_id", "wave_id", "size_bytes"))
    def mark(identity, source, previous):
        return f"""INSERT INTO console_membership_pending (tenant_id,entity_id,source_id,previous_source_id,queued_at)
          VALUES(owner_tenant,{identity},{source},{previous},clock_timestamp())
          ON CONFLICT(tenant_id,entity_id) DO UPDATE SET source_id=excluded.source_id,
            previous_source_id=COALESCE(console_membership_pending.previous_source_id,
              console_membership_pending.source_id,excluded.previous_source_id);"""
    return f"""IF TG_OP='INSERT' THEN
          IF NEW.wave_id IS NOT NULL THEN {mark('NEW.id','owner_source','NULL')} END IF;
        ELSIF TG_OP='DELETE' THEN
          IF OLD.wave_id IS NOT NULL THEN {mark('OLD.id','owner_source','NULL')} END IF;
        ELSIF (OLD.wave_id IS NOT NULL OR NEW.wave_id IS NOT NULL) AND ({different}) THEN
          {mark('NEW.id','owner_source','old_owner')}
          IF OLD.id IS DISTINCT FROM NEW.id THEN {mark('OLD.id','old_owner','NULL')} END IF;
        END IF;"""


def sqlite_trigger(names, operation):
    if not {"id", "source_id", "wave_id", "size_bytes"} <= names:
        return ""
    if operation not in {"INSERT", "UPDATE", "DELETE"}:
        raise ValueError("Invalid membership operation")
    different = " OR ".join(f"OLD.{name} IS NOT NEW.{name}" for name in ("id", "source_id", "wave_id", "size_bytes"))
    predicate = (f"(OLD.wave_id IS NOT NULL OR NEW.wave_id IS NOT NULL) AND ({different})"
                 if operation == "UPDATE" else ("OLD" if operation == "DELETE" else "NEW")+".wave_id IS NOT NULL")
    def mark(row, previous, condition):
        return f"""INSERT INTO console_membership_pending (tenant_id,entity_id,source_id,previous_source_id,queued_at)
          SELECT COALESCE(capture_tenant_id,tenant_id),{row}.id,{row}.source_id,{previous},CURRENT_TIMESTAMP
          FROM console_read_control WHERE id=1 AND ({condition})
          ON CONFLICT(tenant_id,entity_id) DO UPDATE SET source_id=excluded.source_id,
            previous_source_id=COALESCE(console_membership_pending.previous_source_id,
              console_membership_pending.source_id,excluded.previous_source_id);"""
    result = mark("OLD" if operation == "DELETE" else "NEW", "OLD.source_id" if operation == "UPDATE" else "NULL", predicate)
    if operation == "UPDATE":
        result += mark("OLD", "NULL", f"({predicate}) AND OLD.id IS NOT NEW.id")
    return result
