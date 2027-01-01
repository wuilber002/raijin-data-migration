"""Versioned, incremental console projections; never rebuilt by an HTTP read.

The outbox coalesces entity identities, not sequence-number watermarks. A
consumer replaces a compact contribution from the entity's *committed current
state*, subtracting its previously applied contribution in the same transaction.
This also makes a keyset bootstrap safe with concurrent updates and deletes.
Only the explicitly enabled local single-tenant adapter uses database triggers;
the projection inputs/outputs remain serializable versioned contracts.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import json
import time
import uuid
import hashlib
import math
from contextlib import contextmanager, nullcontext

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer, MetaData, bindparam,
                        String, Table, Text, and_, delete, func, inspect, insert,
                        select, text, tuple_, update)

from app.console_read_contracts import CONTRACT_VERSION, source_contract, executive_contract
from app import console_inventory_generations as inventory
from app import console_executive_readiness as executive_readiness
from app import console_read_facts as facts
from app import console_read_panels as panels
from app import console_export_report_values as export_report_values
from app import console_source_report_metadata as source_report_metadata
from app import console_read_scope as scopes
from app import console_object_statistics as object_statistics
from app import console_queue_index as queue_index
from app import console_membership_barrier as membership
from app import console_panel_routing as panel_routing
from app import console_task_statistics as task_statistics
from app import console_activity_statistics as activity_statistics
from app import console_event_statistics as event_statistics
from app import console_event_recovery as event_recovery
from app import console_restore_risk as restore_risk
from app import console_auth_statistics as auth_statistics
from app import console_generation_context as generation_context
from app import console_capture_namespace as capture_namespace
from app import console_transfer_evidence as transfer_evidence
from app import console_generation_rebuild as generation_rebuild
from app import cost_quantities
from app import console_cost_units as cost_units
from app import console_cost_inputs as cost_inputs
from app import console_cost_publications as cost_publications
from app import console_cost_parent_builds as cost_parent_builds
from app import console_cost_frames as cost_frames
from app import cost_wave_metadata
from app import console_completion_inputs as completion_inputs
from app import console_cost_wave_frames as cost_wave_frames
from app import console_cost_parent_state as cost_parents
from app import console_cost_parent_driver as cost_parent_driver
from app import console_report_statistics as report_statistics
from app import console_pipeline_statistics as pipeline_statistics
from app import console_pipeline_history as pipeline_history
from app import console_flight_board_inputs as flight_board_inputs
from app import console_flight_dto_inputs as flight_dto_inputs
from app import console_flight_lane_inputs as flight_lane_inputs
from app import console_observability_navigation as observability_navigation
from app import console_report_vectors as report_vectors
from app import console_export_jobs as export_jobs
from app import console_export_inputs as export_inputs
from app import console_export_original_versions as export_originals
from app import console_export_inventory_snapshot as export_inventory
from app import console_export_resources as export_resources
from app import console_export_lifecycle as export_lifecycle
from app import console_export_runtime as export_runtime
from app import console_batch_results as batch_results
from app import console_batch_recovery as batch_recovery
from app import console_batch_reasons as batch_reasons
from app import console_batch_validation as batch_validation
from app import console_batch_driver as batch_driver
from app import console_batch_activation as batch_activation
from app import console_report_timeline as report_timeline
from app import console_report_page_tokens as report_page_tokens
from app import console_report_records as report_records
from app import console_report_history_pages as report_history_pages
from app import console_batch_diagnostics as batch_diagnostics
from app import console_recovery_fragments as recovery_fragments
from app import console_archive_index as archive_index
from app import console_failure_artifacts as failure_artifacts
from app import console_completion_texts as completion_texts
from app import console_completion_events as completion_events
from app import console_source_completion_driver as source_completion_driver
from app import console_flight_lane_builds as flight_lane_builds
from app import console_flight_queue_inputs as flight_queue_inputs, console_flight_queue_frames as flight_queue_frames
from app import console_flight_source_capacity as flight_source_capacity
from app import console_flight_capacity_inputs as flight_capacity_inputs
from app import console_flight_idle_builds as flight_idle_builds
from app import console_flight_retention as flight_retention
from app import console_flight_live_inputs as flight_live_inputs
from app import console_flight_capacity_basis as flight_capacity_basis
from app import console_flight_capacity_hierarchy as flight_capacity_hierarchy
from app import console_flight_capacity_builds as flight_capacity_builds
from app import console_source_series_driver as source_series_driver
from app import console_source_series_reference as source_series_reference
from app import console_source_raw_replay as source_raw_replay
from app import console_failure_groups as failure_groups
from app import console_wave_report_frames as wave_report_frames
from app import console_preparation_timing as preparation_timing


LOCK_ID = 818001605
metadata = MetaData()
control = Table("console_read_control", metadata,
    Column("id", Integer, primary_key=True),
    Column("tenant_id", String(64), nullable=False),
    Column("capture_tenant_id", String(64)),
    Column("capture_enabled", Boolean, nullable=False, default=False),
    Column("baseline_complete", Boolean, nullable=False, server_default=text("false")),
    Column("state", String(24), nullable=False, default="OFF"),
    Column("generation", String(32), nullable=False),
    Column("version", BigInteger, nullable=False, default=0),
    Column("updated_at", DateTime(timezone=True), nullable=False),
    Column("last_error_code", String(80), nullable=True),
    Column("last_error_at", DateTime(timezone=True), nullable=True),
    Column("consecutive_failures", Integer, nullable=False, server_default="0"),
)
changes = Table("console_read_changes", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("entity_type", String(64), primary_key=True),
    Column("entity_id", BigInteger, primary_key=True),
    Column("bootstrap", Boolean, nullable=False, default=False, index=True),
    Column("queued_at", DateTime(timezone=True), nullable=False, index=True),
    Column("changed_at", DateTime(timezone=True), nullable=False),
    Column("source_id", BigInteger, nullable=True),
    Column("previous_source_id", BigInteger, nullable=True),
    Index("ix_console_read_changes_tenant_age", "tenant_id", "queued_at"),
    Index("ix_console_read_changes_tenant_bootstrap", "tenant_id", "bootstrap"),
    Index("ix_console_read_changes_tenant_source", "tenant_id", "source_id"),
    Index("ix_console_read_changes_tenant_previous_source", "tenant_id", "previous_source_id"),
)
ledger = Table("console_read_contributions", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("entity_type", String(64), primary_key=True),
    Column("entity_id", BigInteger, primary_key=True),
    Column("payload_json", Text, nullable=False),
)
cells = Table("console_read_cells", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("scope_type", String(16), primary_key=True),
    Column("scope_id", BigInteger, primary_key=True),
    Column("dimension", String(256), primary_key=True),
    Column("metrics_json", Text, nullable=False),
)
RESTORE_CELL_FILTER = text("scope_type = 'wave' AND (substr(dimension, 1, 12) IN "
                           "('all:RESTORE_', 'all:RESTORIN') OR dimension = 'restore-risk')")
restore_cells_index = Index('ix_console_wave_restore_cells', cells.c.tenant_id, cells.c.scope_id,
                            postgresql_where=RESTORE_CELL_FILTER, sqlite_where=RESTORE_CELL_FILTER)
snapshots = Table("console_read_snapshots", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("scope_type", String(32), primary_key=True),
    Column("scope_id", BigInteger, primary_key=True),
    Column("contract_version", Integer, nullable=False),
    Column("generation", String(32), nullable=False),
    Column("version", BigInteger, nullable=False),
    Column("payload_json", Text, nullable=False),
    Column("computed_at", DateTime(timezone=True), nullable=False),
)
bootstrap = Table("console_read_bootstrap", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("entity_type", String(64), primary_key=True),
    Column("cursor_id", BigInteger, nullable=False, default=0),
    Column("enumerated", Boolean, nullable=False, default=False),
)
history = Table("console_read_source_history", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("source_id", BigInteger, primary_key=True),
    Column("last_transfer_unix", BigInteger, nullable=False),
)
routes = Table("console_read_routes", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("route", String(32), primary_key=True),
    Column("scope_id", BigInteger, primary_key=True),
    Column("enabled", Boolean, nullable=False),
    Column("verified_version", BigInteger, nullable=False),
    Column("verified_at", DateTime(timezone=True), nullable=False),
)

# Fixed allowlist: identifiers never come from an API/CLI parameter unchecked.
ENTITY_TABLES = (
    "sources", "source_prefixes", "waves", "migration_projects", "aws_connections",
    "objects", "transfer_queue_items", "tasks", "discovery_jobs",
    "discovery_changes", "dynamic_pipeline_runs", "restore_attempts",
    "destination_validation_findings", "runtime_settings",
    "aws_connection_regions", "project_scheduler_states", "wave_recovery_snapshots",
    "transfer_lane_segments",
    "events",
    "transfer_dispatch_batches", "transfer_autoscale_states", "transfer_lane_measurements",
    "runtime_lane_control_states", "project_restore_admission_states",
    *flight_capacity_inputs.INDEPENDENT,
    *auth_statistics.KINDS,
    *transfer_evidence.KINDS,
    *cost_inputs.KINDS,
)
PANEL_CAPTURE_TABLES = ("aws_connection_regions", "project_scheduler_states", "wave_recovery_snapshots")
REPORT_CAPTURE_TABLES = ("transfer_lane_segments",)
AUDIT_CAPTURE_TABLES = ("events",)
QUEUE_CAPTURE_TABLES = ("transfer_dispatch_batches", "transfer_autoscale_states", "transfer_lane_measurements",
                        "runtime_lane_control_states", "project_restore_admission_states")
PK_NAMES = {"destination_validation_findings": "object_id", "project_scheduler_states": "project_id",
            "wave_recovery_snapshots": "wave_id", transfer_evidence.HISTORY: 'source_id'}
OBJECT_FIELDS = {
    "source_id": "s", "wave_id": "w", "size_bytes": "b", "state": "t",
    "is_current_revision": "c", "storage_class": "k", "archive_status": "a",
    "delivery_integrity_status": "d", "transferred_at": "x",
    "restored_at": "r", "restore_requested_at": "q",
    "transfer_progress_bytes": "p", "transfer_rate_mbps": "v",
    "transfer_elapsed_seconds": "e",
}
QUEUE_FIELDS = {"source_id": "s", "wave_id": "w", "size_bytes": "b", "state": "t"}
DONE = {"TRANSFERRED", "VERIFIED"}
CONFIRMED = DONE | {"PRESENT_IN_DESTINATION"}
RESTORED = DONE | {"RESTORED", "TRANSFERRING"}


def now():
    return datetime.now(timezone.utc)


def dumps(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str, allow_nan=False)


def _finite_json_float(value):
    result = float(value)
    if not math.isfinite(result):
        raise ValueError("Invalid non-finite projection number")
    return result


def _reject_json_constant(_value):
    raise ValueError("Invalid non-finite projection number")


def register_tables(target):
    for table in metadata.sorted_tables:
        table.to_metadata(target)
    for table in inventory.metadata.sorted_tables:
        table.to_metadata(target)
    for table in facts.metadata.sorted_tables:
        table.to_metadata(target)
    for table in scopes.metadata.sorted_tables:
        table.to_metadata(target)
    for table in queue_index.metadata.sorted_tables:
        table.to_metadata(target)
    for table in membership.metadata.sorted_tables:
        table.to_metadata(target)
    for table in cost_units.metadata.sorted_tables:
        table.to_metadata(target)
    for table in cost_publications.metadata.sorted_tables:
        table.to_metadata(target)
    for owner in (cost_parent_builds.metadata, cost_frames.metadata, cost_wave_frames.metadata,
            cost_parents.metadata, cost_parents.comparison_metadata, report_vectors.metadata, export_jobs.metadata,
            export_inputs.metadata, export_resources.metadata, export_lifecycle.metadata,pipeline_history.metadata,
            observability_navigation.metadata):
        for table in owner.sorted_tables:
            table.to_metadata(target)


def _upsert(connection, table, values, keys, updates, *, bulk_parameters=False,
            skip_unchanged=False, newer_version_only=False):
    if connection.dialect.name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert as dialect_insert
    elif connection.dialect.name == "sqlite":
        from sqlalchemy.dialects.sqlite import insert as dialect_insert
    else:
        raise ValueError("Unsupported projection database")
    statement = dialect_insert(table)
    if not bulk_parameters:
        statement = statement.values(values)
    # Opt-in only for derived rows with no update-trigger side effects. Keep
    # conflict locking and NULL-safe equality, without generating a replacement
    # heap tuple and its update/index work for exactly the same values. Conflict
    # locks themselves may still dirty pages and generate WAL.
    from sqlalchemy import or_
    changed = (or_(*(table.c[name].is_distinct_from(statement.excluded[name])
                    for name in updates)) if skip_unchanged else None)
    if newer_version_only:
        if table is not facts.panel_jobs or updates != ('requested_version',) or skip_unchanged:
            raise ValueError('Invalid monotonic panel job update')
        changed = table.c.requested_version < statement.excluded.requested_version
    statement = statement.on_conflict_do_update(
        index_elements=keys, set_={name: statement.excluded[name] for name in updates},
        where=changed)
    if bulk_parameters:
        connection.execute(statement, values)
    else:
        connection.execute(statement)


def entity_predicate(table, identities):
    """Keep the entity-type prefix constant for indexed batch point reads.

    A thousand composite IN pairs can make PostgreSQL plan a thousand ORs;
    grouping by type keeps one PK prefix and a bounded list of numeric IDs.
    """
    from sqlalchemy import or_
    grouped = defaultdict(list)
    for kind, identity in identities:
        grouped[kind].append(identity)
    return or_(*(and_(table.c.entity_type == kind, table.c.entity_id.in_(ids))
                 for kind, ids in grouped.items()))


def install(connection, *, entities=None):
    """DDL only. Capture and bootstrap stay disabled until explicit approval."""
    generation_context.require_active()
    metadata.create_all(connection)
    capture_namespace.ensure_column(connection)
    inventory.metadata.create_all(connection)
    facts.metadata.create_all(connection)
    flight_lane_inputs.install(connection)
    flight_lane_builds.install(connection)
    flight_queue_frames.install(connection)
    flight_source_capacity.install(connection)
    flight_capacity_inputs.install(connection)
    flight_idle_builds.install(connection)
    flight_retention.install(connection)
    flight_live_inputs.install(connection)
    flight_capacity_basis.install(connection)
    flight_capacity_hierarchy.install(connection)
    flight_capacity_builds.install(connection)
    pipeline_history.metadata.create_all(connection)
    observability_navigation.install(connection)
    scopes.metadata.create_all(connection)
    queue_index.metadata.create_all(connection)
    membership.metadata.create_all(connection)
    event_recovery.metadata.create_all(connection)
    transfer_evidence.metadata.create_all(connection)
    generation_rebuild.metadata.create_all(connection)
    from app import console_generation_cleanup
    console_generation_cleanup.metadata.create_all(connection)
    cost_units.metadata.create_all(connection)
    cost_publications.metadata.create_all(connection)
    cost_parent_builds.metadata.create_all(connection)
    cost_frames.metadata.create_all(connection)
    cost_wave_frames.metadata.create_all(connection)
    cost_parents.metadata.create_all(connection)
    cost_parents.comparison_metadata.create_all(connection)
    report_vectors.metadata.create_all(connection)
    batch_recovery.metadata.create_all(connection)
    batch_reasons.metadata.create_all(connection)
    batch_activation.metadata.create_all(connection)
    batch_activation.ensure_columns(connection)
    from app import console_generation_validation
    console_generation_validation.install(connection)
    batch_validation.install(connection)
    report_page_tokens.install(connection)
    report_records.metadata.create_all(connection)
    from app import console_completion_geometry
    console_completion_geometry.install(connection)
    from app import console_completion_frames
    console_completion_frames.metadata.create_all(connection)
    from app import console_completion_contexts
    console_completion_contexts.metadata.create_all(connection)
    from app import console_completion_membership
    console_completion_membership.metadata.create_all(connection)
    from app import console_source_completion_builds
    console_source_completion_builds.install(connection)
    from app import console_completion_queue_links
    console_completion_queue_links.metadata.create_all(connection)
    from app import console_completion_link_snapshots
    console_completion_link_snapshots.metadata.create_all(connection)
    from app import console_source_completion_replay
    console_source_completion_replay.metadata.create_all(connection)
    from app import console_source_series
    console_source_series.install(connection)
    from app import console_source_series_inputs
    console_source_series_inputs.install(connection)
    from app import console_source_series_replay
    console_source_series_replay.metadata.create_all(connection)
    source_series_driver.install(connection)
    from app import console_source_series_generation
    console_source_series_generation.metadata.create_all(connection)
    from app import console_source_completion_curve
    console_source_completion_curve.metadata.create_all(connection)
    from app import console_source_completion_document
    console_source_completion_document.metadata.create_all(connection)
    report_history_pages.install(connection)
    batch_diagnostics.install(connection)
    recovery_fragments.install(connection)
    failure_artifacts.install(connection)
    completion_texts.install(connection)
    completion_events.metadata.create_all(connection)
    source_completion_driver.metadata.create_all(connection)
    source_completion_driver.retention.metadata.create_all(connection)
    source_completion_driver.watch.metadata.create_all(connection)
    source_raw_replay.raw.install_metadata(connection)
    failure_groups.metadata.create_all(connection)
    wave_report_frames.metadata.create_all(connection)
    archive_index.metadata.create_all(connection)
    export_inputs.install(connection)
    export_resources.metadata.create_all(connection)
    export_lifecycle.metadata.create_all(connection)
    from app import console_report_validation_tracking
    console_report_validation_tracking.install(connection)
    from app import console_source_generation
    console_source_generation.install(connection)
    from app import console_source_series_validation
    console_source_series_validation.install(connection)
    source_series_reference.install(connection)
    connection.execute(text(
        "INSERT INTO console_read_control "
        "(id,tenant_id,capture_tenant_id,capture_enabled,baseline_complete,state,generation,version,updated_at,consecutive_failures) "
        "VALUES (1,:tenant,:tenant,false,false,'OFF',:generation,0,CURRENT_TIMESTAMP,0) "
        "ON CONFLICT (id) DO NOTHING"
    ), {"tenant": "local-" + uuid.uuid4().hex, "generation": uuid.uuid4().hex})
    capture_namespace.install_guard(connection)
    install_capture(connection,entities=entities,reconcile=True)


def install_capture(connection,*,entities,reconcile=False):
    """Install only requested capture hooks; metadata must already be migrated.

    Independent metadata upgrades must not reinstall unrelated namespace or
    Batch guards. Full installation retains its existing reconciliation path.
    """
    present = set(inspect(connection).get_table_names())
    if entities is not None and not set(entities) <= set(ENTITY_TABLES):
        raise ValueError("Unknown capture table")
    for name in ENTITY_TABLES if entities is None else entities:
        if name not in present:
            continue
        pk = PK_NAMES.get(name, "id")
        columns = inspect(connection).get_columns(name)
        names = {column["name"] for column in columns}
        if pk not in names:
            continue
        source_column = pk if name == "sources" else "source_id" if "source_id" in names else None
        new_source = f"NEW.{source_column}" if source_column else "NULL"
        old_source = f"OLD.{source_column}" if source_column else "NULL"
        unknown_owner = source_column is not None and "wave_id" in names and next(
            (column["nullable"] for column in columns if column["name"] == source_column), False)
        new_scope = scopes.capture_predicate(connection, source_column, "NEW", allow_unknown=unknown_owner)
        old_scope = scopes.capture_predicate(connection, source_column, "OLD", allow_unknown=unknown_owner)
        pg_scope = (f"({new_scope.replace(new_source, 'owner_source')}) OR "
                    f"(TG_OP='UPDATE' AND ({old_scope.replace(old_source, 'old_owner')}))") if source_column else "true"
        if connection.dialect.name == "postgresql":
            membership_sql = membership.postgres_trigger(names) if name == "objects" else ""
            receipt_sql = transfer_evidence.postgres_trigger(names, new_scope, old_scope) if name == 'objects' else ''
            # No payload is logged: keys/credentials/object names never enter
            # the outbox. ON CONFLICT serializes a producer with the consumer's
            # DELETE: a change blocked on that row is reinserted after commit.
            connection.execute(text(f"""
                CREATE OR REPLACE FUNCTION console_capture_{name}() RETURNS trigger
                LANGUAGE plpgsql AS $body$
                DECLARE owner_tenant text; identity_id bigint; owner_source bigint; old_owner bigint;
                BEGIN
                  -- Physical trigger activation and bootstrap are atomic.
                  -- Do not read capture_enabled here: an older REPEATABLE
                  -- READ writer could otherwise see OFF after activation.
                  SELECT COALESCE(capture_tenant_id,tenant_id) INTO owner_tenant FROM console_read_control WHERE id=1;
                  IF owner_tenant IS NOT NULL THEN
                    IF TG_OP='DELETE' THEN identity_id:=OLD.{pk}; owner_source:={old_source};
                    ELSE identity_id:=NEW.{pk}; owner_source:={new_source}; END IF;
                    IF TG_OP='UPDATE' THEN old_owner:={old_source}; END IF;
                    IF NOT COALESCE(({pg_scope}), false) THEN RETURN NULL; END IF;
                    INSERT INTO console_read_changes
                      (tenant_id,entity_type,entity_id,bootstrap,queued_at,changed_at,source_id,previous_source_id)
                      VALUES(owner_tenant,'{name}',identity_id,false,clock_timestamp(),clock_timestamp(),owner_source,old_owner)
                      ON CONFLICT(tenant_id,entity_type,entity_id)
                      DO UPDATE SET changed_at=excluded.changed_at,source_id=excluded.source_id,
                        previous_source_id=COALESCE(console_read_changes.previous_source_id,
                          console_read_changes.source_id,excluded.previous_source_id);
                    IF TG_OP='UPDATE' AND OLD.{pk} IS DISTINCT FROM NEW.{pk} THEN
                      INSERT INTO console_read_changes
                        (tenant_id,entity_type,entity_id,bootstrap,queued_at,changed_at,source_id)
                        VALUES(owner_tenant,'{name}',OLD.{pk},false,clock_timestamp(),clock_timestamp(),{old_source})
                        ON CONFLICT(tenant_id,entity_type,entity_id)
                        DO UPDATE SET changed_at=excluded.changed_at;
                    END IF;
                    {membership_sql}
                    {receipt_sql}
                  END IF;
                  RETURN NULL;
                END $body$;
            """))
            connection.execute(text(f"DROP TRIGGER IF EXISTS console_capture ON {name}"))
            connection.execute(text(f"CREATE TRIGGER console_capture AFTER INSERT OR UPDATE OR DELETE "
                                    f"ON {name} FOR EACH ROW EXECUTE FUNCTION console_capture_{name}()"))
            # OFF must impose no per-object SELECT cost on existing producers.
            if not state(connection)["capture_enabled"]:
                connection.execute(text(f"ALTER TABLE {name} DISABLE TRIGGER console_capture"))
        elif connection.dialect.name == "sqlite":
            for operation, row in (("INSERT", "NEW"), ("UPDATE", "NEW"), ("DELETE", "OLD")):
                membership_sql = membership.sqlite_trigger(names, operation) if name == "objects" else ""
                receipt_sql = transfer_evidence.sqlite_trigger(names, operation, new_scope, old_scope) if name == 'objects' else ''
                scoped = f"({new_scope}) OR ({old_scope})" if operation == "UPDATE" else new_scope if row == "NEW" else old_scope
                connection.execute(text(f"DROP TRIGGER IF EXISTS console_capture_{name}_{operation.lower()}"))
                connection.execute(text(f"""
                    CREATE TRIGGER IF NOT EXISTS console_capture_{name}_{operation.lower()}
                    AFTER {operation} ON {name}
                    WHEN (SELECT capture_enabled FROM console_read_control WHERE id=1)=1 AND ({scoped})
                    BEGIN
                      INSERT INTO console_read_changes
                        (tenant_id,entity_type,entity_id,bootstrap,queued_at,changed_at,source_id,previous_source_id)
                        SELECT COALESCE(capture_tenant_id,tenant_id),'{name}',{row}.{pk},0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,
                          {new_source if row == 'NEW' else old_source},{old_source if operation == 'UPDATE' else 'NULL'}
                        FROM console_read_control WHERE id=1
                        ON CONFLICT(tenant_id,entity_type,entity_id)
                        DO UPDATE SET changed_at=excluded.changed_at,source_id=excluded.source_id,
                          previous_source_id=COALESCE(console_read_changes.previous_source_id,
                            console_read_changes.source_id,excluded.previous_source_id);
                      {membership_sql}
                      {receipt_sql}
                    END
                """))
            connection.execute(text(f"DROP TRIGGER IF EXISTS console_capture_{name}_old_identity"))
            connection.execute(text(f"""
                CREATE TRIGGER IF NOT EXISTS console_capture_{name}_old_identity
                AFTER UPDATE ON {name}
                WHEN OLD.{pk} != NEW.{pk} AND (SELECT capture_enabled FROM console_read_control WHERE id=1)=1
                  AND (({new_scope}) OR ({old_scope}))
                BEGIN
                  INSERT INTO console_read_changes
                    (tenant_id,entity_type,entity_id,bootstrap,queued_at,changed_at,source_id)
                    SELECT COALESCE(capture_tenant_id,tenant_id),'{name}',OLD.{pk},0,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,{old_source}
                    FROM console_read_control WHERE id=1
                    ON CONFLICT(tenant_id,entity_type,entity_id) DO UPDATE SET changed_at=excluded.changed_at;
                END
            """))
    if reconcile:batch_activation.reconcile_install(connection)
    current = state(connection)
    if current["capture_enabled"]:
        transfer_evidence.prepare(connection, current)
        membership.prepare(connection, current["tenant_id"])
        # An EXPAND migration only registers checkpoints. The admitted worker
        # enumerates the new table later, in bounded pages; startup does not
        # backfill it. Existing checkpoints/progress are never reset.
        captured = set(connection.execute(select(bootstrap.c.entity_type).where(
            bootstrap.c.tenant_id == current["tenant_id"])).scalars())
        added = [name for name in (ENTITY_TABLES if entities is None else entities)
                 if name in present and name not in captured]
        for name in added:
            connection.execute(insert(bootstrap).values(tenant_id=current["tenant_id"],
                entity_type=name, cursor_id=0, enumerated=False))
        if added and not set(added)<=set(flight_capacity_inputs.INDEPENDENT):
            facts.prepare(connection, current["tenant_id"])
            connection.execute(delete(facts.panel_bootstrap).where(
                facts.panel_bootstrap.c.tenant_id == current["tenant_id"]))
        elif added:
            flight_capacity_inputs.prepare_independent_facts(connection,current)
        flight_capacity_inputs.prepare(connection,current)


def state(connection):
    slot = generation_context.slot()
    current = dict(connection.execute(select(control).where(control.c.id == slot)).mappings().one())
    connection.info['console_generation_control'] = (connection.get_transaction(), slot, current)
    return current


def _lock(connection):
    # Production permits one consolidator transaction, independently of the
    # number of browsers/processes. No lease-expiry guess can release the lock.
    if connection.dialect.name == "postgresql":
        return bool(connection.execute(text("SELECT pg_try_advisory_xact_lock(:key)"), {"key": LOCK_ID}).scalar())
    return True


def start_bootstrap(engine, *, project_id=None, source_id=None):
    """Explicit initial activation; never invoked by an HTTP read or startup."""
    generation_context.require_active()
    if project_id is not None and source_id is not None:
        raise ValueError("Choose one bootstrap scope")
    if any(value is not None and value <= 0 for value in (project_id, source_id)):
        raise ValueError("Scope IDs must be positive")
    with projection_transaction(engine) as connection:
        if connection.dialect.name == 'postgresql':
            connection.exec_driver_sql("SET LOCAL statement_timeout='3000ms'")
        if not _lock(connection):
            raise RuntimeError("Consolidator is already running")
        current = state(connection)
        if current["state"] != "OFF":
            configured = scopes.configuration(connection)
            kind, identity = ("PROJECT", project_id) if project_id is not None else ("SOURCE", source_id) if source_id is not None else ("ALL", None)
            if (configured["kind"], configured["identity"]) != (kind, identity):
                raise ValueError("A different bootstrap cohort is already active; use explicit expansion")
            return current  # Idempotent; never erase a live projection.
        present = set(inspect(connection).get_table_names())
        tables = [name for name in ENTITY_TABLES if name in present]
        if connection.dialect.name == "postgresql" and tables:
            connection.execute(text("SET LOCAL lock_timeout='1s'"))
            # A short, explicit activation barrier waits for earlier writers
            # before enabling capture. It never waits through a busy workload
            # indefinitely; timeout rolls back flags, triggers and checkpoints.
            connection.execute(text("LOCK TABLE " + ",".join(sorted(tables)) + " IN SHARE ROW EXCLUSIVE MODE"))
        scopes.configure(connection, current["tenant_id"], project_id=project_id, source_id=source_id)
        if scopes.configuration(connection)["source_ids"] is not None:
            # Install constant cohort predicates under the activation barrier,
            # before enabling the triggers. No old writer can observe a gap.
            install(connection)
        if connection.dialect.name == "postgresql":
            for name in tables:
                connection.execute(text(f"ALTER TABLE {name} ENABLE TRIGGER console_capture"))
        connection.execute(update(control).where(control.c.id == 1).values(
            capture_enabled=True, state="BUILDING", updated_at=now()))
        for name in tables:
            connection.execute(insert(bootstrap).values(
                tenant_id=current["tenant_id"], entity_type=name, cursor_id=0, enumerated=False))
        inventory.prepare_initial_capture(connection, current["tenant_id"])
        facts.prepare(connection, current["tenant_id"], fresh=True)
        membership.prepare(connection, current["tenant_id"])
        transfer_evidence.prepare(connection, state(connection))
        from app import console_completion_membership
        console_completion_membership.prepare_empty(connection, state(connection))
        from app import console_completion_queue_links
        console_completion_queue_links.prepare_empty(connection, state(connection))
        completion_events.prepare_empty(connection, state(connection))
        flight_capacity_inputs.prepare(connection,state(connection),fresh=True)
        flight_live_inputs.prepare(connection,state(connection),fresh=True)
        return state(connection)


def expand_bootstrap(engine):
    """Explicitly widen a pilot to the tenant, preserving applied evidence.

    The worker re-enumerates keys in bounded pages; existing contributions are
    replaced idempotently. Readers preserve the old published data as stale
    until the expanded baseline is available. No inventory is scanned here.
    """
    generation_context.require_active()
    from app.console_generation_admin import admitted
    with admitted(engine), projection_transaction(engine) as connection:
        if not _lock(connection):
            raise ProjectionUnavailable("Consolidação ocupada; tente novamente.")
        current = state(connection)
        generation_rebuild.require_idle(connection)
        if current["state"] in {"OFF", "SUSPENDED"}:
            raise ProjectionUnavailable("Expansão exige captura ativa, não suspensa.")
        if scopes.configuration(connection)["kind"] == "ALL":
            return current
        tables = [name for name in ENTITY_TABLES if connection.dialect.has_table(connection, name)]
        if connection.dialect.name == "postgresql":
            connection.execute(text("SET LOCAL lock_timeout='1s'"))
            batch = batch_activation.state(connection)
            locked = set(tables) | ({'restore_object_results'} if batch and batch['enabled'] else set())
            connection.execute(text("LOCK TABLE " + ",".join(sorted(locked)) + " IN SHARE ROW EXCLUSIVE MODE"))
        connection.execute(update(scopes.activation).where(scopes.activation.c.tenant_id == current["tenant_id"])
            .values(kind="ALL", identity=None))
        # Retain the former cohort as a coverage witness while widening. Only
        # previously covered scopes may serve their old data during BUILDING.
        connection.execute(delete(scopes.cursors).where(scopes.cursors.c.tenant_id == current["tenant_id"]))
        connection.info.pop("console_activation_scope", None)
        batch_activation.expanding(connection, current)
        _upsert(connection, bootstrap, [dict(tenant_id=current["tenant_id"], entity_type=name,
            cursor_id=0, enumerated=False) for name in tables],
            ("tenant_id", "entity_type"), ("cursor_id", "enumerated"))
        connection.execute(delete(facts.panel_bootstrap).where(facts.panel_bootstrap.c.tenant_id == current["tenant_id"]))
        connection.execute(update(inventory.checkpoint).where(inventory.checkpoint.c.tenant_id == current["tenant_id"])
            .values(source_cursor=0, sources_done=False))
        install(connection)
        connection.execute(update(control).where(control.c.id == 1).values(
            baseline_complete=False, state="BUILDING", updated_at=now()))
        return state(connection)


def enqueue(connection, current, entity_type, entity_id, *, initial=False):
    if entity_type not in ENTITY_TABLES:
        raise ValueError("Unknown projection entity")
    keys = ("tenant_id", "entity_type", "entity_id")
    # A normal change must not clear a still-unconsumed bootstrap marker.
    values = dict(tenant_id=current["tenant_id"], entity_type=entity_type,
                  entity_id=entity_id, bootstrap=initial, queued_at=now(), changed_at=now())
    _upsert(connection, changes, values, keys, ("changed_at", "bootstrap") if initial else ("changed_at",))


def _enumerate(connection, current, batch_size):
    tenant = current["tenant_id"]
    backlog = list(connection.execute(select(changes.c.entity_id).where(
        changes.c.tenant_id == tenant).limit(batch_size * 2)))
    if len(backlog) >= batch_size * 2:
        return 0  # Do not let enumeration outpace its bounded consumer.
    job = connection.execute(select(bootstrap).where(
        bootstrap.c.tenant_id == tenant, bootstrap.c.enumerated.is_(False)
    ).order_by(bootstrap.c.entity_type).limit(1)).mappings().first()
    if not job:
        return 0
    name = job["entity_type"]
    if name not in ENTITY_TABLES:
        raise ValueError("Unknown bootstrap entity")
    pk = PK_NAMES.get(name, "id")
    scoped = scopes.configuration(connection)["source_ids"] is not None
    if scoped and name in {"objects", "transfer_queue_items"}:
        ids, complete = scopes.enumerate_inventory(connection, current, name, batch_size)
    else:
        # Only scoped enumeration needs to resolve ownership columns. Avoid
        # catalog locks and a second scope lookup on every global batch.
        predicate = "true"
        if scoped:
            names = {column["name"] for column in inspect(connection).get_columns(name)}
            predicate = scopes.enumeration_predicate(connection, name, names)
        ids = connection.execute(text(f"SELECT {pk} FROM {name} WHERE {pk}>:cursor AND ({predicate}) "
                                      f"ORDER BY {pk} LIMIT :limit"),
                                 {"cursor": job["cursor_id"], "limit": batch_size}).scalars().all()
        complete = len(ids) < batch_size
    if ids:
        stamp = now()
        rows = [dict(tenant_id=tenant, entity_type=name, entity_id=identity,
                     bootstrap=True, queued_at=stamp, changed_at=stamp) for identity in ids]
        _upsert(connection, changes, rows, ("tenant_id", "entity_type", "entity_id"), ("bootstrap", "changed_at"), bulk_parameters=True)
    connection.execute(update(bootstrap).where(
        bootstrap.c.tenant_id == tenant, bootstrap.c.entity_type == name
    ).values(cursor_id=ids[-1] if ids else job["cursor_id"], enumerated=complete))
    return len(ids)


def _epoch(value):
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if isinstance(value, datetime):
        return int(value.replace(tzinfo=value.tzinfo or timezone.utc).timestamp())
    return int(value)


def object_revision_digest(row):
    """Shared bounded point-evidence identity; never sum mutable revisions."""
    modified = row.get('last_modified')
    if modified is not None:
        if isinstance(modified, str):
            modified = datetime.fromisoformat(modified.replace('Z', '+00:00'))
        modified = modified.replace(tzinfo=modified.tzinfo or timezone.utc).astimezone(timezone.utc).isoformat()
    return hashlib.sha256(dumps([row.get('size_bytes'), row.get('etag'), row.get('version_id'),
        modified, row.get('object_key'), row.get('destination_object_key')]).encode()).hexdigest()


def _encode_payload(entity_type, row):
    fields = OBJECT_FIELDS if entity_type == "objects" else QUEUE_FIELDS if entity_type == "transfer_queue_items" else {}
    if not row:
        return None
    from app import console_restore_monitor
    if entity_type in transfer_evidence.KINDS:
        return transfer_evidence.encode(entity_type, row)
    if entity_type in auth_statistics.KINDS:
        return auth_statistics.encode(entity_type, row, now(), row["projection_tenant"])
    if not fields:
        # Ownership only, never settings/PAR/credential payloads. The remaining
        # public metadata is read from small tables at publication time.
        result = {key: row[name] for name, key in (
            ("source_id", "s"), ("wave_id", "w"), ("migration_project_id", "p")
        ) if name in row}
        result.update(t=row.get("state", row.get("status", row.get("change_type"))),
            kind=row.get("kind", row.get("change_type")), attempts=int(row.get("attempts") or 0),
            scheduled=bool(row.get("scheduled_restores")),
            pending=bool(row.get("change_type") == "MODIFIED" and row.get("reprocessed_object_id") is None))
        if entity_type == "discovery_jobs" and row.get("mode") == "INCREMENTAL_PREFIX":
            result["kind"] = "INCREMENTAL_PREFIX"
        if entity_type == "dynamic_pipeline_runs":
            result["pending"] = bool(row.get("scheduled_restores") and row.get("status") not in {"COMPLETED", "HISTORICAL"})
    else:
        result = {alias: row[name] for name, alias in fields.items()}
    result["panel_version"] = 1
    result.update(export_originals.root_packet(entity_type,row))
    if entity_type in cost_inputs.FIELDS:
        result.update(cost_inputs.encode(entity_type, row))
    if entity_type == 'waves':
        result.update(cost_wave_metadata.encode(row))
    result.update(export_report_values.encode(entity_type,row))
    result.update(source_report_metadata.encode(entity_type,row))
    if entity_type == 'sources':
        stamp = facts.timestamp(row.get('discovery_completed_at'))
        result['report_discovery_completed_at'] = stamp.isoformat() if stamp is not None else None
    result.update(report_statistics.encode(entity_type, row))
    result.update(pipeline_statistics.encode(entity_type, row))
    if entity_type == 'dynamic_pipeline_runs':
        result['pipeline_history_metadata_version'] = pipeline_history.VERSION
    result.update(report_timeline.encode(entity_type, row))
    result.update(report_records.encode(entity_type, row))
    result.update(completion_inputs.encode(entity_type, row))
    result.update(flight_board_inputs.encode(entity_type, row))
    result.update(flight_dto_inputs.encode(entity_type, row))
    result.update(flight_lane_inputs.encode(entity_type, row))
    result.update(flight_queue_inputs.encode(entity_type,row))
    result.update(flight_capacity_inputs.encode(entity_type,row))
    result["detail_version"] = object_statistics.DETAIL_VERSION
    if entity_type in {"objects", "tasks", "events", "transfer_queue_items"}:
        result["queue_version"] = queue_index.VERSION
    if entity_type == "transfer_queue_items":
        result.update(queue_index.encode(row))
        if "lane_tier" in row and row["state"] in queue_index.WAITING:
            result["lane_tier"] = row["lane_tier"] or "UNKNOWN"
    if entity_type == "tasks" and row.get("available_at") is not None:
        result["fact_requested_at"] = facts.timestamp(row["available_at"]).isoformat()
    # Runtime observations live only in the bounded capacity packet. Copying
    # their raw float here would bypass quarantine for NaN/infinity and abort
    # unrelated Root contributions during JSON serialization.
    if entity_type in {"transfer_dispatch_batches", "transfer_lane_measurements"}:
        stamp = row.get("started_at") if entity_type == "transfer_dispatch_batches" else row.get("observed_at")
        if stamp is not None:
            result["fact_observed_at"] = facts.timestamp(stamp).isoformat()
        if row.get("aggregate_mbps") is not None:
            result["aggregate_mbps"] = row["aggregate_mbps"]
    for original, alias in (("transfer_started_at", "started_at"), ("transferred_at", "completed_at"),
        ("restore_requested_at", "requested_at"), ("restored_at", "restored_at"),
        ("restore_expires_at", "expires_at"), ("integrity_verified_at", "verified_at"), ("detected_at", "observed_at")):
        value = row.get(original)
        if alias == "started_at" and value is None:
            value = row.get("started_at")
        if alias == "completed_at" and value is None:
            value = row.get("completed_at")
        if entity_type == "events" and alias == "observed_at":
            value = row.get("created_at")
        # Restore availability extrema exclude records without a restore
        # request, exactly like the public restore_timing contract.
        if entity_type == "objects" and alias in {"restored_at", "expires_at"} and row.get("restore_requested_at") is None:
            value = None
        if entity_type == "transfer_lane_segments" and not (row.get("bytes_transferred") or 0) > 0:
            # Source reports use the payload-bearing interval, not empty
            # reservations. Null extrema keep seeks sparse and index-bounded.
            value = None
        if value is not None:
            result["fact_" + alias] = facts.timestamp(value).isoformat()
    result.update(console_restore_monitor.encode(entity_type, row))
    if entity_type == "tasks":
        result.update(task_statistics.encode(row, now()))
    if entity_type == "events":
        if (row.get('kind') == 'P0_SLOT_DECISION'
                and (row.get('message') or '').startswith('{"refresh":true,')):
            result['capacity_refresh'] = True
        result.update(completion_events.encode(entity_type, row))
        result.update(event_statistics.encode(row, now()))
    if entity_type == "waves":
        result["deadline_version"] = restore_risk.VERSION
        if row.get("restore_submission_deadline_at") is not None:
            result["restore_submission_deadline"] = facts.timestamp(row["restore_submission_deadline_at"]).isoformat()
    expiry = facts.timestamp(result.get("fact_expires_at"))
    result["expiry_accounted"] = expiry is None or expiry <= now()
    result["expired"] = bool(expiry and expiry <= now() and result.get("t") not in DONE)
    if result.get("fact_restored_at") is not None and result.get("fact_requested_at") is not None:
        result["fact_available_requested_at"] = result["fact_requested_at"]
    if entity_type == "objects":
        result.update(object_statistics.encode(row))
        result.update(activity_statistics.encode(row, now()))
        result.update(restore_risk.encode(row))
        result.update(cost_quantities.encode_legacy_timing(row))
        # Hash revision evidence; never duplicate object names, ETags or routes
        # into projection membership. Object ID alone cannot detect an in-place
        # rediscovery update of a not-yet-assigned revision.
        result["i"] = object_revision_digest(row)
    for name in ("x", "r", "q"):
        if name in result:
            result[name] = _epoch(result[name])
    return result


def _payloads(connection, work):
    from sqlalchemy import bindparam
    grouped = defaultdict(list)
    for item in work:
        grouped[item["entity_type"]].append(item["entity_id"])
    result = {}
    for kind, identities in grouped.items():
        if kind in batch_driver.HINTS:
            # Identity-only control work; no provider body, ledger packet or
            # enumeration of a parent's complete result history in this read.
            continue
        if kind == batch_results.capture.RESULTS:
            # Physical capture is not registered for this staged type yet.
            # Explicitly prepared recovery shares Root's packet path,
            # with bounded parent resolution and provider text at SQL source.
            ordered = sorted(set(identities))
            for offset in range(0, len(ordered), batch_results.MAX_PAGE):
                result.update({(kind, identity): payload for identity, payload in
                    batch_results.payloads(connection, state(connection),
                        ordered[offset:offset+batch_results.MAX_PAGE]).items()})
            continue
        if kind not in ENTITY_TABLES:
            raise ValueError("Unknown projection entity")
        pk = PK_NAMES.get(kind, "id")
        if kind in transfer_evidence.KINDS:
            columns = ','.join(dict.fromkeys((pk, *transfer_evidence.FIELDS[kind])))
            query = text(f'SELECT {columns} FROM {kind} WHERE {pk} IN :ids').bindparams(bindparam('ids', expanding=True))
            for row in connection.execute(query, {'ids': identities}).mappings():
                result[(kind, row[pk])] = transfer_evidence.encode(kind, row)
            continue
        if kind in auth_statistics.KINDS:
            columns = ",".join((pk, *auth_statistics.FIELDS[kind]))
            query = text(f"SELECT {columns} FROM {kind} WHERE {pk} IN :ids").bindparams(bindparam("ids", expanding=True))
            tenant = state(connection)["tenant_id"]
            for row in connection.execute(query, {"ids": identities}).mappings():
                result[(kind, row[pk])] = _encode_payload(kind, {**row, "projection_tenant": tenant})
            continue
        if kind in cost_inputs.KINDS:
            # Prices are small metadata, but never use SELECT * or retain
            # their text/settings in the applied ledger. Corrupt oversized
            # public payloads become unknown versions, not a giant fetch.
            columns = [pk]+[('CASE WHEN length('+field+')<=65536 THEN '+field+' ELSE NULL END AS '+field)
                if field in {'rates_json', 'error'} else field for field in cost_inputs.FIELDS[kind]]
            if kind == 'global_aws_pricing':
                columns.append('COALESCE(length(rates_json)>65536 OR length(error)>65536,false) AS cost_input_truncated')
            query = text('SELECT '+','.join(columns)+f' FROM {kind} WHERE {pk} IN :ids').bindparams(bindparam('ids', expanding=True))
            for row in connection.execute(query, {'ids': identities}).mappings():
                result[(kind, row[pk])] = _encode_payload(kind, row)
            continue
        fields = OBJECT_FIELDS if kind == "objects" else QUEUE_FIELDS if kind == "transfer_queue_items" else {}
        if fields:
            columns = pk + "," + ",".join(fields)
            if kind == "objects":
                available = {column["name"] for column in inspect(connection).get_columns(kind)}
                columns += "".join("," + name for name in (
                    "etag", "version_id", "last_modified", "object_key", "destination_object_key",
                    "transfer_started_at", "restore_expires_at", "integrity_verified_at") if name in available)
                columns += "".join("," + name for name in ("audit_started_at", "audit_progress_bytes", "audit_rate_mbps",
                    "integrity_error", "transfer_progress_at", "restore_attempt_id", "multipart_upload_id") if name in available)
            else:
                available = {column["name"] for column in inspect(connection).get_columns(kind)}
                columns += "".join("," + name for name in ("object_id", "project_id", "priority_score", "priority_band",
                    "available_at", "retry_at", "restore_expires_at", "lease_expires_at", "last_dispatched_at",
                    "preemption_successor_item_id", "dispatch_batch_id") if name in available)
        else:
            available = {column["name"] for column in inspect(connection).get_columns(kind)}
            columns = ",".join([pk] + [name for name in (
                "source_id", "wave_id", "migration_project_id", "state", "status", "kind", "attempts",
                "change_type", "reprocessed_object_id", "scheduled_restores", "detected_at", "started_at", "completed_at",
                "bytes_transferred", "created_at", "available_at", "observed_at", "aggregate_mbps", "restore_submission_deadline_at",
                "queue_item_id", "pipeline_run_id"
                ) if name in available and name != pk and name not in report_records.FIELDS.get(kind, ())])
            if kind in report_records.KINDS:
                columns += ''.join(','+field for field in report_records.columns(kind, available))
            if kind == 'discovery_jobs' and 'mode' in available:
                columns += ',mode'
            if kind == 'sources' and 'discovery_completed_at' in available:
                columns += ',discovery_completed_at'
            if kind == 'restore_attempts':
                if 'manifest_key' in available:
                    columns += ",CASE WHEN manifest_key IS NOT NULL AND manifest_key<>'' THEN true ELSE false END AS report_manifest_present"
            if kind in cost_inputs.FIELDS:
                selected = set(columns.split(','))
                columns += ''.join(','+field for field in cost_inputs.FIELDS[kind] if field in available and field not in selected)
            if kind in report_statistics.FIELDS:
                selected = set(columns.split(','))
                columns += ''.join(','+field for field in report_statistics.FIELDS[kind]
                    if field in available and field not in selected)
            if kind == "tasks":
                columns += "".join("," + name for name in ("failure_count", "lease_expires_at") if name in available)
            if kind == "events" and "message" in available:
                columns += f",substr(message,1,{event_statistics.CATEGORY_PREFIX_LENGTH}) AS message"
        if kind in {'sources','waves'}:
            columns += ''.join(','+field for field in export_report_values.columns(kind,available))
        columns += ''.join(','+field for field in source_report_metadata.columns(kind,available))
        selected = set(columns.split(','))
        columns += ''.join(','+field for field in flight_dto_inputs.columns(kind, available, selected))
        if kind in completion_inputs.FIELDS:
            selected = set(columns.split(','))
            columns += ''.join(','+field for field in completion_inputs.columns(kind, available, selected))
        text_capture = kind == 'transfer_dispatch_batches' and completion_texts.ready(connection)
        if text_capture:
            # The opaque text revision and numbers must share a SQL snapshot.
            # A later canonical head must never be attached to an older batch.
            columns += ','+','.join(completion_texts.columns())
        revision_columns=export_originals.root_columns(connection,kind)
        if revision_columns:
            columns += ','+','.join(revision_columns)
        if kind == "transfer_queue_items" and "object_id" in available:
            # One indexed lookup per changed waiting item, never on dashboard GET.
            columns += (",CASE WHEN state IN ('AVAILABLE','READY','RETRY_WAIT','MULTIPART_RESUME') "
                        "THEN (SELECT o.storage_class FROM objects o WHERE o.id=transfer_queue_items.object_id "
                        "AND o.source_id=transfer_queue_items.source_id) END AS lane_tier")
        query = text(f"SELECT {columns} FROM {kind} WHERE {pk} IN :ids").bindparams(bindparam("ids", expanding=True))
        rows = connection.execute(query, {"ids": identities}).mappings()
        if text_capture:
            rows = list(rows)  # Bounded Root page, reused for one metadata seek.
        for row in rows:
            result[(kind, row[pk])] = _encode_payload(kind, row)
        if text_capture:
            for identity, packet in completion_texts.packets(connection, rows).items():
                result[(kind, identity)].update(packet)
    # Error-only updates must remain observable even when all numeric Queue
    # fields are equal. Carry only the opaque metadata revision, never Texts.
    failed = [identity for (kind, identity), payload in result.items()
        if kind == 'transfer_queue_items' and payload.get('t') == 'FAILED']
    if failed:
        failure_epochs = dict(connection.execute(select(failure_artifacts.epochs.c.item_id,
            failure_artifacts.epochs.c.revision).where(failure_artifacts.epochs.c.item_id.in_(failed))).all())
        tracking = connection.scalar(select(failure_artifacts.control.c.tracking).where(failure_artifacts.control.c.id == 1))
        for identity in failed:
            result[('transfer_queue_items', identity)]['failure_revision'] = str(tracking)+':'+failure_epochs.get(identity, failure_artifacts.ZERO)
    # Resolve task/attempt ownership through a bounded PK lookup, not a history
    # join at every reader. Wave ownership itself remains domain metadata.
    wave_ids = {value["w"] for (kind, _identity), value in result.items() if value.get("w") is not None
                and (value.get("s") is None or kind == "transfer_queue_items")}
    if wave_ids and "source_id" in {column["name"] for column in inspect(connection).get_columns("waves")}:
        query = text("SELECT id,source_id FROM waves WHERE id IN :ids").bindparams(bindparam("ids", expanding=True))
        owners = dict(connection.execute(query, {"ids": list(wave_ids)}).all())
        for (kind, _identity), value in result.items():
            if value.get("w") in owners and value.get("s") is None:
                value["s"] = owners[value["w"]]
            if kind == "transfer_queue_items" and value.get("w") in owners and value.get("s") != owners[value["w"]]:
                value["queue_owner_mismatch"] = True
    if "events" in grouped:
        event_recovery.refresh_payloads(connection, state(connection)["tenant_id"], result, now())
    return {key: value for key, value in result.items() if scopes.payload_allowed(connection, key[0], key[1], value)}


def _metrics(payload):
    size, status = int(payload.get("b") or 0), payload.get("t")
    result = {"objects": 1, "bytes": size}
    for name, yes in (
        ("transferred", status in DONE), ("confirmed", status in CONFIRMED),
        ("adopted", status == "PRESENT_IN_DESTINATION"), ("verified", status == "VERIFIED"),
        ("failed", status == "FAILED"), ("restored", status in RESTORED),
        ("restore_requested", payload.get("q") is not None),
        ("restore_available", payload.get("r") is not None and payload.get("q") is not None),
        ("delivery_accepted", payload.get("d") == "OCI_ACCEPTED"),
        ("expired", payload.get("expired")),
    ):
        if yes:
            result[name + "_objects"] = 1
            result[name + "_bytes"] = size
    if status == "TRANSFERRING":
        result["in_flight_objects"] = 1
        result["in_flight_bytes"] = int(payload.get("p") or 0)
        result["rate_mbps"] = float(payload.get("v") or 0)
    result["elapsed_seconds"] = float(payload.get("e") or 0)
    result.update(object_statistics.metrics(payload))
    return {name: value for name, value in result.items() if value}


def _contributions(entity_type, payload):
    if not payload:
        return {}
    if entity_type == 'waves':
        return pipeline_statistics.contributions(payload)
    if entity_type=='dynamic_pipeline_runs':
        return pipeline_history.run_contributions(payload)
    if entity_type == batch_results.capture.RESULTS:
        return batch_results.contributions(payload)
    if entity_type in auth_statistics.KINDS:
        return auth_statistics.contributions(payload)
    if entity_type == "task_heads":
        return task_statistics.head_contributions(payload)
    if entity_type == "events":
        return event_statistics.contributions(payload)
    if entity_type in report_statistics.KINDS:
        result = report_statistics.contributions(entity_type, payload)
        if entity_type == 'restore_attempts':
            result.update(flight_board_inputs.attempt_contributions(payload))
        elif entity_type == flight_lane_inputs.KIND:
            result.update(flight_lane_inputs.contributions(payload))
        return result
    if entity_type not in {"objects", "transfer_queue_items"}:
        if payload.get("panel_version") != 1:
            return {}
        if entity_type not in {"tasks", "discovery_jobs", "discovery_changes"}:
            return {}
        dimension = ":".join(("meta", entity_type, str(payload.get("t") or "UNKNOWN"), str(payload.get("kind") or "UNKNOWN")))
        values = {"objects": 1, "attempted": int(bool(payload.get("attempts"))), "pending": int(bool(payload.get("pending")))}
        if entity_type == "tasks":
            values.update(task_statistics.metrics(payload))
        return {(scope, identity, dimension): values for scope, identity in
                (("source", payload.get("s")), ("wave", payload.get("w"))) if identity is not None}
    result = {}
    if entity_type == "objects":
        result.update(flight_board_inputs.contributions(payload))
        result.update(activity_statistics.contributions(payload))
        result.update(restore_risk.contributions(payload))
    if entity_type == "transfer_queue_items":
        result.update(queue_index.extra_contributions(payload))
        result.update(flight_queue_inputs.contributions(payload))
    for scope, identity in (("source", payload["s"]), ("wave", payload.get("w"))):
        if identity is None:
            continue
        if entity_type == "transfer_queue_items":
            result[(scope, identity, "queue:" + str(payload["t"]))] = {"objects": 1, "bytes": int(payload["b"] or 0)}
            if payload.get("queue_version") == queue_index.VERSION and payload.get("handoff"):
                result[(scope, identity, "queue:" + str(payload["t"]))]["handoff"] = 1
            if (payload.get("queue_version") == queue_index.VERSION and payload.get("queue_owner_mismatch")
                    and payload.get("t") in queue_index.ACTIVE):
                result[(scope, identity, "queue:" + str(payload["t"]))]["owner_mismatches"] = 1
        else:
            dimension = ":".join((str(payload["t"]), str(payload.get("k") or "UNKNOWN")))
            result[(scope, identity, "all:" + dimension)] = _metrics(payload)
            if payload.get("c"):
                result[(scope, identity, "current:" + dimension)] = _metrics(payload)
            if scope == "wave" and payload.get("restore_attempt_id") is not None:
                result[(scope, identity, "attempt:" + str(payload["restore_attempt_id"]))] = {"objects": 1}
    return result


def _apply(connection, current, entity_type, identity, payload, batch=None):
    if entity_type in batch_driver.HINTS:
        batch_driver.request_hint(connection, current, entity_type, identity, now())
        return set()
    if entity_type == transfer_evidence.RECEIPTS:
        if not payload:
            return set()
        if batch is None:
            unit = {'history': {}, 'transfer_receipts': {identity: payload}}
            transfer_evidence.fold(connection, current, unit)
        else:
            batch.setdefault('transfer_receipts', {})[identity] = payload
        touched = {('source', int(payload['s']))}
        if batch is not None and 'panel_scopes' in batch:
            batch['panel_scopes'].setdefault(None, set()).update(touched)
        return touched  # Receipt identities never become retained ledger/fact rows.
    if (entity_type in auth_statistics.KINDS or entity_type in report_records.KINDS
            or entity_type == batch_results.capture.RESULTS) and batch is None:
        # Keep the internal single-entity adapter equivalent to the normal
        # batch, including security thresholds / Batch owner refs in one TX.
        raw = connection.scalar(select(ledger.c.payload_json).where(ledger.c.tenant_id == current["tenant_id"],
            ledger.c.entity_type == entity_type, ledger.c.entity_id == identity))
        unit = {"previous": {(entity_type, identity): raw}, "deltas": {}, "ledger": {}, "history": {}}
        touched = _apply(connection, current, entity_type, identity, payload, unit)
        _flush(connection, current, unit)
        return touched
    tenant = current["tenant_id"]
    predicate = and_(ledger.c.tenant_id == tenant, ledger.c.entity_type == entity_type, ledger.c.entity_id == identity)
    old = (batch["previous"].get((entity_type, identity)) if batch is not None else
           connection.execute(select(ledger.c.payload_json).where(predicate)).scalar_one_or_none())
    previous = json.loads(old) if old is not None else None
    if (batch is not None and entity_type == 'tasks' and payload
            and payload.get('kind') == 'SUBMIT_BATCH_RESTORE' and payload.get('t') == 'SUCCEEDED'
            and (not previous or previous.get('t') != 'SUCCEEDED')):
        # Request one private publication per capture batch, never per object.
        # This schedules recomputation; it does not certify the task's coverage.
        batch['restore_completed'] = True
    if (batch is not None and entity_type == "objects" and previous and payload
            and previous.get("k") != payload.get("k") and payload.get("w")):
        batch.setdefault("tier_changes", set()).add((payload["w"], identity))
    before, after = _contributions(entity_type, previous), _contributions(entity_type, payload)
    touched = set()
    for scope, scope_id, dimension in before.keys() | after.keys():
        key = dict(tenant_id=tenant, scope_type=scope, scope_id=scope_id, dimension=dimension)
        old_values, new_values = before.get((scope, scope_id, dimension), {}), after.get((scope, scope_id, dimension), {})
        if batch is not None:
            delta = batch["deltas"].setdefault((scope, scope_id, dimension), defaultdict(int))
            for name in old_values.keys() | new_values.keys():
                delta[name] += new_values.get(name, 0) - old_values.get(name, 0)
            touched.add((scope, int(scope_id)))
            continue
        condition = and_(*(cells.c[name] == value for name, value in key.items()))
        raw = connection.execute(select(cells.c.metrics_json).where(condition)).scalar_one_or_none()
        values = json.loads(raw) if raw else {}
        for name in old_values.keys() | new_values.keys():
            values[name] = values.get(name, 0) - old_values.get(name, 0) + new_values.get(name, 0)
            if name != "rate_mbps" and values[name] < -1e-8:
                raise RuntimeError("Projection contribution invariant violated")
        # Delete empty dimensions; don't grow with historical combinations.
        if not values.get("objects"):
            connection.execute(delete(cells).where(condition))
        else:
            _upsert(connection, cells, {**key, "metrics_json": dumps(values)}, tuple(key), ("metrics_json",))
        touched.add((scope, int(scope_id)))
    if batch is not None:
        batch["ledger"][(entity_type, identity)] = payload
    elif payload is None or not payload:
        connection.execute(delete(ledger).where(predicate))
    else:
        _upsert(connection, ledger, dict(tenant_id=tenant, entity_type=entity_type, entity_id=identity,
                                       payload_json=dumps(report_records.ledger_payload(payload))), ("tenant_id", "entity_type", "entity_id"), ("payload_json",))
    if (entity_type == "objects" and payload and payload.get("x") is not None
            and (not previous or payload.get("x") != previous.get("x") or payload.get("s") != previous.get("s"))):
        # A historical success stays known after reprocessing/deleting an
        # inventory revision. Adoption alone never invents a transfer time.
        if batch is not None:
            previous_time = batch["history"].get(payload["s"], int(payload["x"]))
            batch["history"][payload["s"]] = max(previous_time, int(payload["x"]))
        else:
            condition = and_(history.c.tenant_id == tenant, history.c.source_id == payload["s"])
            latest = connection.execute(select(history.c.last_transfer_unix).where(condition)).scalar_one_or_none()
            _upsert(connection, history, dict(tenant_id=tenant, source_id=payload["s"],
                                            last_transfer_unix=max(int(payload["x"]), int(latest) if latest is not None else int(payload["x"]))),
                    ("tenant_id", "source_id"), ("last_transfer_unix",))
    if entity_type == "sources":
        touched.add(("source", int(identity)))
    if entity_type == "waves":
        touched.add(("wave", int(identity)))
    if entity_type == 'dynamic_pipeline_runs':
        touched.add(('pipeline-run',int(identity)))
    if entity_type == "transfer_queue_items":
        touched.update(("project", int(data["project_id"])) for data in (previous, payload)
                       if data and data.get("project_id") is not None)
    if entity_type not in {"objects", "transfer_queue_items", "task_heads", batch_results.capture.RESULTS}:
        for data in (previous, payload):
            if data:
                touched.update((scope, int(data[key])) for scope, key in
                               (("source", "s"), ("wave", "w"), ("project", "p"))
                               if data.get(key) is not None)
        if entity_type == "migration_projects":
            touched.add(("project", int(identity)))
        if entity_type == "project_scheduler_states":
            touched.add(("project", int(identity)))
        if entity_type == "wave_recovery_snapshots":
            touched.add(("wave", int(identity)))
        if entity_type in {"aws_connection_regions", "runtime_settings", "runtime_lane_control_states"}:
            # Both an explicit regional FK and legacy connection/region
            # resolution affect the catalog. Invalidate small metadata scopes,
            # including deletion before this region ever entered the ledger.
            touched.update(("source", int(value)) for value in connection.execute(text("SELECT id FROM sources")).scalars())
        if entity_type == "aws_connections":
            touched.update(("source", int(value)) for value in connection.execute(text(
                "SELECT id FROM sources WHERE aws_connection_id=:id"), {"id": identity}).scalars())
        for scope, wave_id in list(touched):
            if scope == "wave":
                # Some minimal test adapters do not have ownership metadata.
                row = connection.execute(text("SELECT * FROM waves WHERE id=:id"), {"id": wave_id}).mappings().first()
                if row and row.get("source_id") is not None:
                    touched.add(("source", int(row["source_id"])))
    if (entity_type == flight_queue_inputs.KIND and batch is not None
            and (entity_type, identity) in batch.get('identical_ready', ())):
        # Mixed private handoff: keep the ledger and acknowledgments for
        # the full packet, but don't invalidate every panel for a no-op.
        return set()
    if batch is not None and "panel_scopes" in batch:
        mode = panel_routing.progress_mode(entity_type, previous, payload)
        batch["panel_scopes"].setdefault(mode, set()).update(touched)
        if mode == 'cost':
            # One coalesced financial invalidation, not a synchronous fanout
            # through every source's inventory snapshots. Price ownership is
            # retained in the applied packet for the bounded cost publisher.
            batch['panel_scopes'][mode].add(('global', 0))
        if entity_type == "objects" and panel_routing.inventory_signature(previous) != panel_routing.inventory_signature(payload):
            batch["inventory_changes"][identity] = payload
    return touched


def _flush_cells(connection, tenant, deltas):
    """One delta per cell, including security threshold cross-dimensions."""
    threshold_key = ("global", 0, "auth-thresholds")
    if any(key[0] == "global" and key[1] == 0 and key[2].startswith("auth-attempt:") for key in deltas):
        deltas.setdefault(threshold_key, defaultdict(int))
    dimensions = list(deltas)
    existing = {(scope, identity, dimension): json.loads(raw)
                for scope, identity, dimension, raw in connection.execute(select(
                    cells.c.scope_type, cells.c.scope_id, cells.c.dimension, cells.c.metrics_json
                ).where(cells.c.tenant_id == tenant,
                        tuple_(cells.c.scope_type, cells.c.scope_id, cells.c.dimension).in_(dimensions)))} if dimensions else {}
    rows, empty = [], []
    for key, delta in deltas.items():
        values = existing.get(key, {})
        previous_auth = dict(values) if key[0] == "global" and key[1] == 0 and key[2].startswith("auth-attempt:") else None
        for name, increment in delta.items():
            values[name] = values.get(name, 0) + increment
            if name != "rate_mbps" and values[name] < -1e-8:
                raise RuntimeError("Projection contribution invariant violated")
        if previous_auth is not None:
            for name, increment in auth_statistics.threshold_delta(previous_auth, values).items():
                deltas[threshold_key][name] += increment
        if not values.get("objects"):
            empty.append(key)
        else:
            rows.append(dict(tenant_id=tenant, scope_type=key[0], scope_id=key[1],
                             dimension=key[2], metrics_json=dumps(values)))
    if rows:
        _upsert(connection, cells, rows, ("tenant_id", "scope_type", "scope_id", "dimension"),
                ("metrics_json",), bulk_parameters=True)
    if empty:
        connection.execute(delete(cells).where(cells.c.tenant_id == tenant,
            tuple_(cells.c.scope_type, cells.c.scope_id, cells.c.dimension).in_(empty)))


def _flush_ledger(connection, tenant, changes):
    rows, empty = [], []
    for (kind, identity), payload in changes.items():
        if payload:
            rows.append(dict(tenant_id=tenant, entity_type=kind, entity_id=identity,
                payload_json=dumps(report_records.ledger_payload(payload))))
        else:
            empty.append((kind, identity))
    if rows:
        _upsert(connection, ledger, rows, ("tenant_id", "entity_type", "entity_id"),
                ("payload_json",), bulk_parameters=True, skip_unchanged=True)
    if empty:
        connection.execute(delete(ledger).where(ledger.c.tenant_id == tenant,
            entity_predicate(ledger, empty)))


def _flush(connection, current, batch):
    """Observe before-images before applying one bounded atomic write packet."""
    detail = preparation_timing.detail_call
    # Capture must precede cells/ledger/facts even for identical packets.
    detail('flush_capture', export_runtime.observe_root, connection, current, batch)
    detail('flush_capture', export_inventory.observe_root, connection, current, batch)
    detail('flush_capture', flight_lane_builds.observe, connection,current,batch['ledger'],batch.get('previous',{}))
    detail('flush_capture', flight_idle_builds.observe, connection,current,batch['ledger'],batch.get('previous',{}))
    detail('flush_capture', flight_capacity_builds.observe, connection, current, batch['ledger'])
    from app import console_completion_contexts, console_source_series_inputs, console_completion_membership
    detail('flush_capture', console_completion_contexts.observe, connection, current, batch['ledger'], batch.get('previous', {}))
    detail('flush_capture', console_source_series_inputs.observe, connection,current,batch['ledger'],batch.get('previous',{}))
    detail('flush_membership', console_completion_membership.sync, connection, current, batch['ledger'])
    tenant = current['tenant_id']
    if batch.get("tier_changes"):
        # Rare reclassification without a queue transition. The unique
        # (wave_id, object_id) index bounds this lookup to the changed batch.
        from app.main import TransferQueueItem as item
        entries = connection.execute(select(item.id, item.source_id).where(
            tuple_(item.wave_id, item.object_id).in_(batch["tier_changes"]),
            item.state.in_(queue_index.WAITING))).all()
        queue_index.enqueue_tiers(connection, tenant, [
            (identity, source) for identity, source in entries
            if ("transfer_queue_items", identity) not in batch["ledger"]])
    detail('flush_cells', _flush_cells, connection, tenant, batch['deltas'])
    detail('flush_ledger', _flush_ledger, connection, tenant, batch['ledger'])
    detail('flush_auxiliary', _flush_auxiliary, connection, current, batch)


def _flush_auxiliary(connection, current, batch):
    tenant = current['tenant_id']
    report_records.sync(connection, tenant, batch['ledger'])
    observability_navigation.observe(connection, current, batch['ledger'])
    from app import console_completion_geometry
    console_completion_geometry.sync(connection, current, batch['ledger'])
    from app import console_completion_queue_links
    console_completion_queue_links.sync(connection, current, batch['ledger'])
    flight_lane_inputs.sync(connection, current, batch['ledger'])
    flight_capacity_inputs.sync(connection,current,batch['ledger'])
    flight_live_inputs.sync(connection,current,batch['ledger'])
    completion_events.sync(connection, current, batch['ledger'])
    source_completion_driver.record_applied(connection,current,batch['ledger'])
    source_completion_driver.watch.notify(connection,current,batch['ledger'],batch.get('previous',{}))
    source_series_driver.notify(connection,current,batch['ledger'],batch.get('previous',{}))
    if batch["history"]:
        previous = dict(connection.execute(select(history.c.source_id, history.c.last_transfer_unix).where(
            history.c.tenant_id == tenant, history.c.source_id.in_(batch["history"]))).all())
        rows = [dict(tenant_id=tenant, source_id=identity, last_transfer_unix=max(value, previous.get(identity, value)))
                for identity, value in batch["history"].items()]
        _upsert(connection, history, rows, ("tenant_id", "source_id"), ("last_transfer_unix",), bulk_parameters=True)
    transfer_evidence.fold(connection, current, batch)
    batch_results.sync_references(connection, current, batch['ledger'])
    _sync_flight_membership(connection, current, batch['ledger'])


def _sync_flight_membership(connection, current, changes):
    # Root already checks the schema at admission. Recheck here only for
    # projections this packet can write, including tombstones.
    kinds = {kind for kind, _ in changes}
    if not kinds.intersection(('sources', 'waves')):
        return
    from app import console_flight_run_waves
    if 'waves' in kinds and console_flight_run_waves.preflight(connection):
        console_flight_run_waves.sync(connection, current, changes)
    from app import console_flight_scope_waves
    if console_flight_scope_waves.preflight(connection):
        console_flight_scope_waves.sync(connection, current, changes)


def _publish(connection, current, scope, identity, version):
    payload = scope_payload(connection, current, scope, identity, observe=True)
    if payload is not None:
        _store(connection, current, scope, identity, version, payload)


def scope_payload(connection, current, scope, identity, *, observe=False):
    """Build from persisted cells/evidence; observation is a writer-only option.

    Validation uses the pure default, never repairing inventory heads as a side
    effect of comparing a candidate. Normal publication retains its observation.
    """
    if scope in {"global", batch_results.SCOPE, 'pipeline-run'}:
        return  # Private global counters are consumed by their panel builders.
    if scope == "source" and not scopes.source_allowed(connection, identity):
        return
    totals = defaultdict(int)
    classes, states, queue = {}, {}, {}
    all_totals, all_states, metadata_metrics = defaultdict(int), {}, {}
    for dimension, raw in connection.execute(select(cells.c.dimension, cells.c.metrics_json).where(
        cells.c.tenant_id == current["tenant_id"], cells.c.scope_type == scope, cells.c.scope_id == identity)):
        values = json.loads(raw)
        if dimension.startswith("queue:"):
            queue[dimension.split(":", 1)[1]] = values
        elif dimension.startswith("meta:"):
            metadata_metrics[dimension[5:]] = values
        elif dimension.startswith("all:"):
            _, status, _tier = dimension.split(":", 2)
            all_states[status] = all_states.get(status, 0) + int(values.get("objects", 0))
            for name, value in values.items():
                all_totals[name] += value
        elif dimension.startswith("current:"):
            _, status, storage_class = dimension.split(":", 2)
            states[status] = states.get(status, 0) + int(values.get("objects", 0))
            entry = classes.setdefault(storage_class, {"objects": 0, "bytes": 0})
            entry["objects"] += int(values.get("objects", 0))
            entry["bytes"] += int(values.get("bytes", 0))
            for name, value in values.items():
                totals[name] += value
    # Counts/bytes remain integers, never sums through floating-point.
    payload = {"totals": {name: int(value) if name not in {"rate_mbps", "elapsed_seconds", "audit_live_mbps"} else value
                          for name, value in totals.items()},
               "storage_classes": classes, "object_states": states, "queue": queue,
               "all_totals": dict(all_totals), "all_object_states": all_states, "metadata_metrics": metadata_metrics}
    if scope == "source":
        payload['last_transfer_unix'] = transfer_evidence.latest(connection, current, identity)
        source = connection.execute(text("SELECT * FROM sources WHERE id=:id"), {"id": identity}).mappings().first()
        if source:
            account = None
            if source.get("aws_connection_id") is not None:
                account = connection.execute(text("SELECT aws_account_id FROM aws_connections WHERE id=:id"),
                                             {"id": source["aws_connection_id"]}).scalar_one_or_none()
            payload = source_contract(source, payload, aws_account_id=account)
            pending = capture_namespace.pending(connection, current['tenant_id'], source_id=identity)
            payload["pending_changes"] = bool(pending)
            if pending:
                payload["inventory_complete"] = False
                if payload["inventory_observed"]:
                    payload["inventory_status"] = "PARTIAL"
            if observe:
                inventory.observe_source(connection, current["tenant_id"], source)
            payload["managerial"] = inventory.published(connection, current["tenant_id"], identity)
            payload["partial_inventory"] = {
                "status": payload["inventory_status"], "totals": payload["totals"],
                "discovery_generation": payload["discovery_generation"],
                "pages_completed": source.get("discovery_pages_completed"),
                "objects_observed": source.get("discovery_objects_inserted"),
                "source_status": source.get("status"),
                "last_complete_available": payload["managerial"]["inventory_observed"],
                "consolidation_paused": payload["managerial"].get("consolidation_paused", False),
                "awaiting_publication": bool(payload["managerial"].get("rebuilding") or (
                    inventory.completion(source) and inventory.completion(source) !=
                    payload["managerial"].get("completion_token"))),
                "is_rediscovery": payload["managerial"]["inventory_observed"] and source.get("status") in {
                    "DISCOVERY_QUEUED", "DISCOVERING", "DISCOVERY_FAILED"},
            }
        elif observe:
            inventory.remove_source(connection, current["tenant_id"], identity)
    return payload


def _store(connection, current, scope, identity, version, payload, *, computed_at=None):
    old_payload=snapshots.c.payload_json
    compare_wave_digest = scope == 'ui/waves' and connection.dialect.name == 'postgresql'
    if scope in {'ui/source-report','ui/source-report-wave','ui/restore-monitor-wave','ui/observability',pipeline_statistics.SCOPE,pipeline_history.SCOPE,'ui/pipeline-history',flight_board_inputs.SCOPE}:
        from app import console_source_report_pages
        if scope=='ui/observability':
            from app import console_observability_details
            maximum=console_observability_details.MAX_PARENT
        elif scope==flight_board_inputs.SCOPE:
            maximum=flight_board_inputs.MAX_POINT
        elif scope in {pipeline_statistics.SCOPE,pipeline_history.SCOPE,'ui/pipeline-history'}:
            maximum=pipeline_statistics.MAX_POINT
        elif scope=='ui/restore-monitor-wave':
            from app import console_restore_monitor
            maximum=console_restore_monitor.MAX_ROW
        else:
            maximum=console_source_report_pages.MAX_HEADER if scope=='ui/source-report' else console_source_report_pages.MAX_ROW
        serialized=console_source_report_pages._json(payload,maximum)
        old_payload=func.substr(old_payload,1,maximum+1)
    elif scope == 'ui/waves':
        from app import console_wave_list_pages
        serialized, offsets = console_wave_list_pages.encode(payload)
        if compare_wave_digest:
            # A worker already holds the newly serialized list. Do not also
            # transfer the entire previous JSON across the database connection.
            old_payload = func.sha256(func.convert_to(old_payload, 'UTF8'))
    else:
        serialized=dumps(payload)
    previous = connection.execute(select(old_payload, snapshots.c.generation,
        snapshots.c.contract_version, snapshots.c.version, snapshots.c.computed_at).where(
        snapshots.c.tenant_id == current["tenant_id"], snapshots.c.scope_type == scope,
        snapshots.c.scope_id == identity)).first()
    reusable = bool(previous and previous[1] == current['generation'] and previous[2] == CONTRACT_VERSION
        and 0 <= previous[3] <= max(int(current['version']), int(version)))
    if reusable and scope in {"ui/operations", "ui/observability", "ui/console-security"}:
        try:
            old = json.loads(previous[0])
        except (ValueError, TypeError):
            old = None  # A damaged prior cache must not prevent its repair.
        clock = "time" if scope == "ui/operations" else "generated_at"
        if isinstance(old, dict) and {key: value for key, value in old.items() if key != clock} == {key: value for key, value in payload.items() if key != clock}:
            return  # A later heartbeat alone must not republish identical metrics.
    if reusable and previous[0] == (hashlib.sha256(serialized.encode('utf-8')).digest()
                                    if compare_wave_digest else serialized):
        if scope == 'ui/waves' and offsets:
            # Backfill pre-upgrade snapshots only in the worker, without
            # changing the parent version, ETag or emitting another SSE event.
            console_wave_list_pages.ensure(connection, dict(tenant_id=current['tenant_id'],
                scope_id=identity, generation=previous[1], contract_version=previous[2],
                version=previous[3], computed_at=previous[4]), offsets)
        return  # No timestamp/ETag churn when a duplicate changes nothing.
    values = dict(tenant_id=current["tenant_id"], scope_type=scope, scope_id=identity,
                  contract_version=CONTRACT_VERSION, generation=current["generation"], version=version,
                  payload_json=serialized, computed_at=computed_at or now())
    _upsert(connection, snapshots, values, ("tenant_id", "scope_type", "scope_id"),
            ("contract_version", "generation", "version", "payload_json", "computed_at"))
    if scope == 'ui/waves':
        console_wave_list_pages.publish(connection, values, offsets)
    _notify_publication(connection, scope, identity, version)


def _notify_publication(connection, scope, identity, version):
    """The existing listener sees only committed, promoted publications.

    A rollback emits nothing (PostgreSQL's transactional NOTIFY semantics).
    No object keys, evidence, SQL, PAR, or serialized snapshot goes to SSE.
    """
    if generation_context.slot() != 1 or connection.dialect.name != "postgresql":
        return
    family = scope[3:] if scope.startswith("ui/") else "executive" if scope == "executive" else None
    if family == 'restore-monitor-wave':
        project=connection.execute(text('SELECT s.migration_project_id FROM waves w '
            'JOIN sources s ON s.id=w.source_id WHERE w.id=:id'),dict(id=identity)).first()
        if project is None:
            return
        from app import console_restore_monitor
        for target, project_id in console_restore_monitor.publication_targets(
                connection, state(connection), project[0] or 0):
            payload = dumps(dict(kind="CONSOLE_PROJECTION_PUBLISHED", family=target,
                version=version, source_id=None, wave_id=None,
                migration_project_id=project_id, topics=['queue']))
            connection.execute(text("SELECT pg_notify(:channel,:payload)"),
                               {"channel": "raijin_console_change", "payload": payload})
        return
    if family == 'source-report-wave':
        source=connection.scalar(select(facts.facts.c.source_id).where(facts.facts.c.tenant_id==state(connection)['tenant_id'],
            facts.facts.c.entity_type=='waves',facts.facts.c.entity_id==identity))
        if source is None:
            return
        family,identity='source-report',source
    if family=='pipeline-run':
        source=connection.scalar(text('SELECT source_id FROM dynamic_pipeline_runs WHERE id=:id'),dict(id=identity))
        if source is None:return
        family,identity='pipeline-history',source
    if family == "console-security":
        # ADMIN telemetry, including its publication cadence, is not a public
        # operational hint. Its existing ADMIN-only timer reads this snapshot.
        return
    if family is None or (family != 'source-summary-light' and not route_enabled(connection, family, identity, fallback_global=True)):
        return
    topics = {"sources": ["sources"], "projects": ["sources"],
        "source-summary": ["sources"], "source-summary-light": ["sources"], "project-summary": ["sources"],
        "waves": ["waves"], "discovery-queue": ["discovery"],
        "source-report": ["sources"], "executive": ["sources"], "deep-audits": ["queue"],
        "active-operations": ["operations"], "transfer-queue": ["queue"],
        "operational-alerts": ["operations"], "operations": ["operations"], 'wave-cost': ['cost'],
        'source-cost': ['cost'], 'project-cost': ['cost'], 'wave-report': ['waves'], 'source-completion':['sources'],
        'source-throughput':['sources'],'pipeline-history':['waves']}.get(family, ["operations"])
    wave_id = identity if family in {'wave-cost', 'wave-report'} else None
    source_id = identity if family in {"source-summary", "source-summary-light", "source-report", "waves", 'source-cost','source-completion','source-throughput','pipeline-history'} else None
    if wave_id:
        source_id = connection.execute(text('SELECT source_id FROM waves WHERE id=:id'), {'id': wave_id}).scalar_one_or_none()
    project_id = identity if family in {"project-summary", "executive", "discovery-queue", "deep-audits", "active-operations", "transfer-queue", "operations", 'project-cost'} and identity else None
    if source_id and "migration_project_id" in {
            column["name"] for column in inspect(connection).get_columns("sources")}:
        project_id = connection.execute(text("SELECT migration_project_id FROM sources WHERE id=:id"),
                                        {"id": source_id}).scalar_one_or_none()
    provenance = {}
    if family in {'wave-report','source-completion','source-throughput'}:
        provenance['generation'] = state(connection)['generation']
    if family in {'source-cost', 'project-cost'}:
        current = state(connection)
        scope = 'source' if family == 'source-cost' else 'project'
        document_version = connection.scalar(select(cost_parents.documents.c.version).where(
            cost_parents.key(cost_parents.documents, current['tenant_id'], scope, identity)))
        if document_version is None:
            return
        # Financial modals compare document-scoped versions. A replacement
        # namespace can legitimately restart at one, so carry its generation.
        version = document_version
        provenance['generation'] = current['generation']
    payload = dumps(dict(kind="CONSOLE_PROJECTION_PUBLISHED", family=family, version=version,
        source_id=source_id, wave_id=wave_id, migration_project_id=project_id, topics=topics, **provenance))
    connection.execute(text("SELECT pg_notify(:channel,:payload)"),
                       {"channel": "raijin_console_change", "payload": payload})


def _publish_projects(connection, current, touched, version, *, force=False):
    # Only small metadata and already-published source projections are read.
    # No second source of truth, GROUP BY objects, or recomputation per browser.
    if not force and not any(scope in {'source', 'project'} for scope, _ in (touched or ())):
        return  # No touched identity can affect an executive project inventory.
    if not (touched or force) or not connection.dialect.has_table(connection, "migration_projects"):
        return
    affected = {identity for scope, identity in touched if scope == 'project'}
    changed_sources = {identity for scope, identity in touched if scope == 'source'}
    if force:
        # Auxiliary work used to deserialize/recompose every executive point
        # on every turn. It only needs to seed missing projects. Actual source
        # changes (including inventory publication/history import) are explicit.
        present = select(snapshots.c.scope_id).where(snapshots.c.tenant_id == current['tenant_id'],
            snapshots.c.scope_type == 'executive', snapshots.c.generation == current['generation'],
            snapshots.c.contract_version == CONTRACT_VERSION)
        existing = set(connection.scalars(present))
        affected.update(identity for identity in connection.scalars(text('SELECT id FROM migration_projects'))
            if identity not in existing)
    if not affected and not changed_sources:
        return
    # Resolve changed owners and read their membership in a single statement,
    # so a concurrent source move cannot split these two reads across snapshots.
    members = dict(connection.execute(text('SELECT id,migration_project_id FROM sources '
        'WHERE migration_project_id IN (SELECT id FROM migration_projects WHERE id IN :projects '
        'UNION SELECT migration_project_id FROM sources WHERE id IN :sources)')
        .bindparams(bindparam('projects', expanding=True), bindparam('sources', expanding=True)),
        dict(projects=sorted(affected), sources=sorted(changed_sources))).all())
    affected.update(members[identity] for identity in changed_sources if members.get(identity) is not None)
    if not affected:
        return
    projects = list(connection.execute(text('SELECT id,name FROM migration_projects WHERE id IN :ids')
        .bindparams(bindparam('ids', expanding=True)), dict(ids=sorted(affected))).mappings())
    source_ids = [identity for identity, project_id in members.items() if project_id in affected]
    payloads = [json.loads(raw) for raw in connection.execute(select(snapshots.c.payload_json).where(
        snapshots.c.tenant_id == current["tenant_id"], snapshots.c.scope_type == "source",
        snapshots.c.contract_version == CONTRACT_VERSION,
        snapshots.c.generation == current["generation"], snapshots.c.scope_id.in_(source_ids))).scalars()]
    by_project = defaultdict(list)
    for payload in payloads:
        source = payload.get("source")
        if source and members.get(source["id"]) is not None:
            by_project[members[source["id"]]].append(payload)
    for project in projects:
        if not scopes.covers_project(connection, project["id"]):
            continue
        required = {identity for identity, project_id in members.items() if project_id == project["id"]}
        available = {item["source"]["id"] for item in by_project[project["id"]]}
        payload = executive_contract(project, by_project[project["id"]])
        # Membership is explicit even before a source's first point. The
        # reader verifies each member independently; unknown is never zero.
        from app.console_executive_partial import placeholder
        payload['sources'].extend(placeholder(dict(id=identity, name=None))
            for identity in sorted(required - available))
        payload['source_count'] = len(payload['sources'])
        if required - available:
            payload['inventory_available'] = False
            for name in ('total_files', 'total_size_bytes', 'total_oci_files',
                         'total_oci_size_bytes', 'total_copied_percentage'):
                payload[name] = None
        _store(connection, current, "executive", project["id"], version, payload)


def safe_error_code(error):
    """Useful database diagnostics without SQL, parameters or exception text."""
    original = getattr(error, 'orig', None)
    sqlstate = getattr(original, 'sqlstate', None) or getattr(original, 'pgcode', None)
    if (not sqlstate and isinstance(error, source_raw_replay.raw.Unavailable)
            and len(error.args) == 1 and type(error.args[0]) is str
            and error.args[0] in {'RAW_EPOCH_TIME_BUDGET', 'RAW_EPOCH_PENDING',
                                  'RAW_EPOCH_ACK_CHANGED', 'RAW_CLOSURE_CAPTURE_CHANGED',
                                  'RAW_CLOSURE_TRACKING_CHANGED'}):
        return error.args[0]
    return {'55P03': 'LOCK_NOT_AVAILABLE', '57014': 'STATEMENT_CANCELED',
        '40P01': 'DEADLOCK_DETECTED', '40001': 'SERIALIZATION_FAILURE'}.get(sqlstate, type(error).__name__[:80])


def consume(engine, *, batch_size=200, budget_seconds=2.0, defer_pending_diagnostics=False,
            _board_target=None, _board_requests=False, _board_finalize=True,
            _flight_scope=None, _flight_handoff=False, _flight_refresh=False, _flight_renew=False):
    """One admitted, bounded statistics unit; production is owned by Kei."""
    from app import maintenance
    admission_started = time.monotonic()
    if type(_board_finalize) is not bool:
        raise ValueError('Invalid private board finalization mode')
    if type(_flight_refresh) is not bool or (_flight_refresh and _flight_scope is None):
        raise ValueError('Refresh requires an explicit private timeline')
    if type(_flight_renew) is not bool or (_flight_renew and not _flight_refresh):
        raise ValueError('Renewal requires explicit private refresh')
    token = maintenance.admit(engine, "console-consolidator")
    admission_seconds = time.monotonic()-admission_started
    if token is None:
        return {"state": "PAUSED", "processed": 0, "maintenance_admission_seconds": admission_seconds}
    trace = None
    try:
        processing_started = time.monotonic()
        with preparation_timing.capture() as trace:
            result = _consume(engine, batch_size=batch_size, budget_seconds=budget_seconds,
                defer_pending_diagnostics=defer_pending_diagnostics,
                **({} if _board_target is None else {'_board_target': _board_target}),
                **({} if _flight_scope is None else {'_flight_scope': _flight_scope}),
                **({'_flight_refresh': True} if _flight_refresh is True else {}),
                **({'_flight_renew': True} if _flight_renew else {}),
                **({'_flight_handoff': _flight_handoff} if _flight_handoff is not False else {}),
                _board_requests=_board_requests)
            if _board_requests and _board_finalize:
                from app import console_flight_board_requests as board_requests
                from app import console_source_raw_epochs as board_raw
                try:
                    finalized = board_requests.finalize_pending(engine,
                        budget_seconds=budget_seconds)
                except board_raw.Unavailable as error:
                    code = str(error)
                    if code not in {'BOARD_COMPOSITION_FENCE_BUSY',
                                    'BOARD_COMPOSITION_ROOT_BUSY'}:
                        raise
                    finalized = dict(state='RETRY', reason_code=code,
                        coverage_verified=False, reader_approved=False)
                if finalized is not None:
                    result['board_finalization'] = finalized
            result['preparation_timing'] = trace.snapshot()
        result['processing_seconds'] = time.monotonic()-processing_started
    except Exception as error:
        if trace is not None:
            # Optional bounded numeric metadata, never exception/SQL text.
            try:error.console_preparation_timing = trace.snapshot(outcome='FAILED')
            except (AttributeError,TypeError):pass
        # This diagnostic write is covered by the same maintenance token.
        # Never persist SQL, bind parameters, credentials or provider details.
        try:
            with engine.begin() as connection:
                if connection.dialect.name == "postgresql":
                    connection.execute(text("SET LOCAL statement_timeout='3s'"))
                    connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(update(control).where(control.c.id == generation_context.slot()).values(
                    last_error_code=safe_error_code(error), last_error_at=now(),
                    consecutive_failures=control.c.consecutive_failures + 1))
        except Exception:
            pass  # A failed diagnostic must not replace the original error.
        raise
    finally:
        finishing_started = time.monotonic()
        maintenance.finish(engine, token, "console-consolidator")
    result.update(maintenance_admission_seconds=admission_seconds,
        maintenance_finish_seconds=time.monotonic()-finishing_started)
    return result


@contextmanager
def projection_transaction(engine):
    """Only derived writers require fresh metadata after the advisory lock.

    Do not change the caller's/domain engine: old RR object producers remain
    supported by stable physical capture. A derived RR snapshot established
    before lock acquisition could otherwise miss a newly requested rebuild.
    """
    try:
        with engine.connect() as connection:
            if connection.dialect.name == 'postgresql':
                connection = connection.execution_options(isolation_level='READ COMMITTED')
            with connection.begin():
                if (connection.dialect.name == 'sqlite'
                        and not connection.connection.driver_connection.in_transaction):
                    # pysqlite's legacy transaction mode defers BEGIN past SELECT
                    # and SAVEPOINT. Releasing our first savepoint must not commit
                    # a private publication before the enclosing unit can roll back.
                    connection.exec_driver_sql('BEGIN')
                with preparation_timing.observe(connection):
                    try:yield connection
                    finally:preparation_timing.phase('transaction_finish')
    finally:
        preparation_timing.capture_lock_released()


def _defer_initial_pending_checks(preparation_input,local_bootstrap,scheduled,next_state):
    # These are RETURN diagnostics, never admission/publication proofs. Shared
    # initial turns are already known BUILDING; do not probe every family again
    # after checkpointing. The baseline-closing/private paths retain all checks.
    return next_state!='SHADOW' and (preparation_input or local_bootstrap and not scheduled)


def _unchanged_ready(item, payload, previous):
    """Only same-owner update signals with a complete, identical Root packet."""
    if (item['entity_type'] != flight_queue_inputs.KIND or item['bootstrap']
            or not payload or payload.get('t') != 'READY'
            or payload.get('retry_at') or payload.get('queue_owner_mismatch')
            or not item['source_id'] or item['source_id'] != item['previous_source_id']
            or item['source_id'] != payload.get('s')
            or not flight_queue_inputs.known(payload)):
        return False
    identity = item['entity_id']
    try:
        flight_queue_inputs.packet(payload, identity)
    except (ValueError, TypeError, KeyError, OverflowError):
        return False
    return dumps(payload) == previous.get((item['entity_type'], identity))


def _flight_pending_cost(connection, current, limit):
    """Read-only admission hint, never a receipt or permission to publish.

    Inspect only a short, complete page. The shared producer still owns all
    acknowledgments and the publication fence still rejects pending changes.
    """
    rows = []
    for tenant in capture_namespace.input_tenants(current):
        rows.extend(connection.execute(select(changes).where(
            changes.c.tenant_id == tenant).limit(limit + 1 - len(rows))).mappings())
        if len(rows) > limit:
            return None
    if not rows:
        return 0
    if any(row['entity_type'] != flight_queue_inputs.KIND or row['bootstrap']
           for row in rows):
        return None
    identities = [(row['entity_type'], row['entity_id']) for row in rows]
    if len(set(identities)) != len(rows):
        return None
    payloads = _payloads(connection, rows)
    previous = {(kind, identity): value for kind, identity, value in connection.execute(
        select(ledger.c.entity_type, ledger.c.entity_id, ledger.c.payload_json)
        .where(ledger.c.tenant_id == current['tenant_id'], entity_predicate(ledger, identities)))}
    if all(_unchanged_ready(row, payloads.get(key), previous)
           for row, key in zip(rows, identities)):
        return len(rows)
    return None


def _consume(engine, *, batch_size=200, budget_seconds=2.0, defer_pending_diagnostics=False,
             _connection=None, _started=None, _scheduled=False, _board_target=None,
             _board_requests=False, _flight_scope=None, _flight_handoff=False, _flight_refresh=False,
             _flight_renew=False):
    from app import console_completion_geometry as completion_geometry
    from app import console_completion_membership as completion_membership
    from app import console_completion_queue_links as completion_queue_links
    if not 1 <= batch_size <= 1000 or not 0 < budget_seconds <= 30:
        raise ValueError("Invalid projection budget")
    handoff_owner = (type(_flight_handoff) is str and len(_flight_handoff) == 32
        and all(c in '0123456789abcdef' for c in _flight_handoff))
    if (type(_flight_handoff) is not bool and not handoff_owner) or (_flight_handoff and (
            _board_requests or _board_target is not None or _flight_scope is not None)):
        raise ValueError('Invalid private timeline handoff')
    if _flight_scope is not None and (
            _board_requests or _board_target is not None
            or type(_flight_scope) is not str or len(_flight_scope) != 32
            or any(c not in '0123456789abcdef' for c in _flight_scope)):
        raise ValueError('Invalid private flight scope scheduling mode')
    if type(_board_requests) is not bool or (_board_requests and _board_target is not None):
        raise ValueError('Invalid private board scheduling mode')
    started = time.monotonic() if _started is None else _started
    with (projection_transaction(engine) if _connection is None else nullcontext(_connection)) as connection:
        connection.info['console_projection_budget'] = (connection.get_transaction(), started+budget_seconds)
        if generation_context.slot() == 1:
            connection.info['console_export_copy_work'] = (connection.get_transaction(),0)
            connection.info.pop('console_export_capture_boundary',None)
        if _connection is None and not _lock(connection):
            return {"state": "BUSY", "processed": 0}
        current = state(connection)
        if not current["capture_enabled"] or current["state"] == "SUSPENDED":
            return {"state": current["state"], "processed": 0}
        if connection.dialect.name == "postgresql":
            connection.execute(text("SET LOCAL statement_timeout = '3000ms'"))
            connection.execute(text("SET LOCAL lock_timeout = '500ms'"))
            # Pin the publication row BEFORE taking any inbox locks. Never
            # wait for an operational writer while holding its outbox row.
            if connection.scalar(select(control.c.id).where(
                    control.c.id == generation_context.slot()).with_for_update(
                        key_share=True, skip_locked=True)) is None:
                return {"state": "BUSY", "processed": 0}
        if not _scheduled and generation_context.slot() == 1:
            preparation_timing.phase('scheduling')
            scheduled = generation_rebuild.consume_lanes(connection, current, batch_size, budget_seconds, started,
                lambda size: _consume(engine, batch_size=size, budget_seconds=budget_seconds,
                    defer_pending_diagnostics=defer_pending_diagnostics,
                    _connection=connection, _started=started, _scheduled=True,
                    _board_requests=_board_requests))
            if scheduled is not None:
                return scheduled
        # Explicit private worker only. A residual-only attempt can starve:
        # ordinary panel bookkeeping may bump the version on every turn.
        # Use one admitted transaction, never a loop or a heartbeat substitute.
        if (_flight_scope is not None and not _scheduled and batch_size >= 2
                and generation_context.slot() == 1 and current['state'] == 'SHADOW'
                and current['baseline_complete'] and connection.dialect.name == 'postgresql'
                and time.monotonic()-started < budget_seconds):
            from app import console_flight_scope_builds as scopes
            preparation_timing.phase('flight_scope')
            cost = _flight_pending_cost(connection, current, min(4, batch_size - 2))
            # Refresh must use an acknowledged point, even for identical
            # READY signals. Let the shared producer acknowledge them first.
            if cost is None or (_flight_refresh and cost) or time.monotonic() - started >= budget_seconds:
                unit = dict(used=0, phase='ROOT_PENDING', done=False)
            else:
                unit = scopes.worker_turn(connection, current, _flight_scope, batch_size - cost,
                                          refresh=_flight_refresh is True,
                                          renew=_flight_renew is True)
                if cost:
                    unit = dict(unit, equivalent_pending=cost, used=unit['used'] + cost)
            return dict(state=current['state'], processed=0, inventory_processed=0,
                        published=0, version=current['version'], scan_only=False,
                        pending_checks_deferred=True, flight_scope=unit)
        # Exact private capacity/lane work cannot share a commit with any
        # versioned Root unit.  When explicitly enabled, give one bounded page the same
        # writer lock, transaction, deadline and entity budget, then checkpoint
        # without changing the public revision.  Production never reaches this
        # branch: the private request table is not installed and the flag
        # defaults to false.
        if (_board_requests and not _scheduled and batch_size >= 2
                and generation_context.slot() == 1
                and current['state'] == 'SHADOW' and current['baseline_complete']
                and connection.dialect.name == 'postgresql'):
            from app import console_flight_board_requests as board_requests
            if board_requests.composition_work_pending(connection, current):
                # Commit this no-op Root point before the finalizer opens its
                # separately fenced transaction.  Ordinary work here would
                # invalidate the exact lane immediately before composition.
                preparation_timing.phase('checkpoint')
                connection.execute(update(control).where(
                    control.c.id == generation_context.slot()).values(
                    updated_at=now(), consecutive_failures=0))
                return dict(state=current['state'], processed=0,
                    inventory_processed=0, published=0,
                    version=current['version'], scan_only=False,
                    pending_checks_deferred=True,
                    board_composition_ready=True)
            if board_requests.lane_work_pending(connection, current):
                preparation_timing.phase('private_lane')
                board = board_requests.advance(connection, current, batch_size,
                                               stable_root=True, dedicated=True)
                if not board['used']:
                    raise ProjectionUnavailable('Private lane made no bounded progress')
                preparation_timing.phase('checkpoint')
                connection.execute(update(control).where(
                    control.c.id == generation_context.slot()).values(
                    updated_at=now(), consecutive_failures=0))
                return dict(state=current['state'], processed=0,
                    inventory_processed=0, published=0,
                    version=current['version'], scan_only=False,
                    pending_checks_deferred=True,
                    board_composition_processed=board['used'],
                    board_request=board)
            from app import console_flight_private_dto_builds as board_dto
            from app import console_flight_backlog_totals as board_backlog
            from app import console_flight_run_waves as board_run_waves
            board_run_waves_ready = (not board_run_waves.preflight(connection)
                                     or board_run_waves.ready(connection, current))
            if (not board_run_waves_ready
                    and board_run_waves.work_pending(connection, current)):
                preparation_timing.phase('private_board_run_waves')
                prepared_run_waves = board_run_waves.advance(connection, current)
                if not prepared_run_waves:
                    raise ProjectionUnavailable(
                        'Private board run ownership is waiting for bounded wave replay')
                preparation_timing.phase('checkpoint')
                connection.execute(update(control).where(
                    control.c.id == generation_context.slot()).values(
                    updated_at=now(), consecutive_failures=0))
                return dict(state=current['state'], processed=0,
                    inventory_processed=0, published=0,
                    version=current['version'], scan_only=False,
                    pending_checks_deferred=True,
                    board_run_waves_processed=prepared_run_waves)
            if (board_backlog.preflight(connection)
                    and board_backlog.work_pending(connection, current)):
                preparation_timing.phase('private_board_backlog')
                prepared_backlog = board_backlog.advance(
                    connection, current, min(batch_size, 1000))
                if not prepared_backlog:
                    raise ProjectionUnavailable(
                        'Private board backlog made no bounded progress')
                preparation_timing.phase('checkpoint')
                connection.execute(update(control).where(
                    control.c.id == generation_context.slot()).values(
                    updated_at=now(), consecutive_failures=0))
                return dict(state=current['state'], processed=0,
                    inventory_processed=0, published=0,
                    version=current['version'], scan_only=False,
                    pending_checks_deferred=True,
                    board_backlog_processed=prepared_backlog)
            if (board_run_waves_ready
                    and board_dto.work_pending(connection, current)):
                preparation_timing.phase('private_board_dto')
                prepared = board_dto.advance_next(connection, current)
                if not prepared['used']:
                    raise ProjectionUnavailable(
                        'Private board DTO made no bounded progress')
                preparation_timing.phase('checkpoint')
                connection.execute(update(control).where(
                    control.c.id == generation_context.slot()).values(
                    updated_at=now(), consecutive_failures=0))
                return dict(state=current['state'], processed=0,
                    inventory_processed=0, published=0,
                    version=current['version'], scan_only=False,
                    pending_checks_deferred=True,
                    board_dto_processed=prepared['used'],
                    board_dto=prepared)
            from app import console_flight_private_dto_verifications as board_verification
            if (board_run_waves_ready
                    and board_verification.work_pending(connection, current)):
                preparation_timing.phase('private_board_dto_verification')
                verified = board_verification.advance_next(connection, current)
                if not verified['used']:
                    raise ProjectionUnavailable(
                        'Private board DTO verification made no bounded progress')
                preparation_timing.phase('checkpoint')
                connection.execute(update(control).where(
                    control.c.id == generation_context.slot()).values(
                    updated_at=now(), consecutive_failures=0))
                return dict(state=current['state'], processed=0,
                    inventory_processed=0, published=0,
                    version=current['version'], scan_only=False,
                    pending_checks_deferred=True,
                    board_dto_verification_processed=verified['used'],
                    board_dto_verification=verified)
        # Adding security history cannot invalidate already complete inventory
        # denominators. Inspect only the small checkpoint catalog *before*
        # enumeration: an original-domain page must lower completeness even
        # when its final IDs have just been enumerated but not yet applied.
        # BUILDING+complete is the durable continuation of this metadata-only
        # upgrade; cohort expansion explicitly clears completeness separately.
        retain_metadata_baseline = False
        if current["baseline_complete"]:
            kinds = set(connection.scalars(select(bootstrap.c.entity_type).where(
                bootstrap.c.tenant_id == current["tenant_id"], bootstrap.c.enumerated.is_(False))))
            retain_metadata_baseline = kinds <= (set(auth_statistics.KINDS) | set(transfer_evidence.KINDS) | set(cost_inputs.KINDS)
                | set(flight_capacity_inputs.INDEPENDENT)) and (bool(kinds) or current["state"] == "BUILDING")
        preparation_timing.phase('source_selection')
        local_bootstrap = executive_readiness.enabled(connection, current)
        early_inventory = dict(processed=0,touched=set())
        local_turn = executive_readiness.preparation_turn(connection,current) if local_bootstrap else None
        if local_bootstrap and not _scheduled and local_turn%4==0:
            from app import console_executive_publication
            publication=preparation_timing.call('inventory_copy',
                console_executive_publication.advance,connection,current,batch_size)
            if publication is not None:return publication
        # Alternate a complete source-local input quantum with an ordinary
        # shared turn. Do not make every small inventory page pay all pending
        # catalogs, global enumeration and auxiliary scheduling. Both use the
        # SAME writer, deadline, apply/flush, capture receipts and entity cap.
        preparation_input = local_bootstrap and local_turn % 2 == 1
        preparation_started = time.monotonic()
        priority = executive_readiness.page(connection,current,batch_size) if preparation_input else None
        if preparation_input and not (priority['work'] or priority['overhead']):
            # Completed/temporarily busy source lanes donate the opportunity
            # immediately; never add a five-second idle poll to real backlog.
            preparation_input = False
        shared_turn = not preparation_input
        early_publication = local_bootstrap and local_turn % 2 == 0
        if early_publication and time.monotonic()-started < budget_seconds:
            # A reserved entity share AFTER flush is not a reserved time share:
            # expensive inputs could otherwise starve every already-read small
            # source. Alternate a publication opportunity BEFORE that work.
            early_inventory = preparation_timing.call('inventory_copy',
                executive_readiness.advance_inventory,connection,current,max(1,batch_size//2))
        preparation_timing.phase('catalog_probes')
        if shared_turn:
            _enumerate(connection, current, batch_size)
        # Reserve a share for a pending generation even under continuous
        # object traffic. Both lanes still share the same per-unit entity cap.
        batch_pending = shared_turn and (batch_driver.work_pending(connection, current)
            or batch_diagnostics.work_pending(connection, current, now()))
        archive_pending = shared_turn and archive_index.work_pending(connection, current, now())
        export_pending = shared_turn and export_runtime.work_pending(connection, current, now())
        failure_pending = shared_turn and failure_groups.work_pending(connection, current, now())
        geometry_pending = shared_turn and completion_geometry.work_pending(connection, current)
        completion_membership_pending = shared_turn and completion_membership.work_pending(connection, current)
        completion_queue_pending = shared_turn and completion_queue_links.work_pending(connection, current)
        completion_event_pending = shared_turn and completion_events.work_pending(connection, current)
        from app import console_flight_backlog_totals as flight_backlog
        from app import console_flight_run_waves as flight_run_waves
        from app import console_flight_scope_waves as flight_scope_waves
        from app import console_flight_catalog
        flight_backlog_enabled, flight_run_waves_enabled, flight_scope_waves_enabled = (
            console_flight_catalog.check(connection,
                (flight_backlog.metadata, flight_backlog.STORAGE_ERROR),
                (flight_run_waves.metadata, flight_run_waves.STORAGE_ERROR),
                (flight_scope_waves.metadata, flight_scope_waves.STORAGE_ERROR)))
        flight_backlog_pending = (shared_turn and flight_backlog_enabled
                                  and flight_backlog._pending_checked(connection, current))
        flight_run_waves_pending = (shared_turn and flight_run_waves_enabled
                                    and not flight_run_waves.ready(connection, current)
                                    and flight_run_waves.work_pending(connection, current))
        flight_scope_waves_pending = (shared_turn and flight_scope_waves_enabled
            and not flight_scope_waves.ready(connection, current)
            and flight_scope_waves.work_pending(connection, current))
        source_series_pending=shared_turn and source_series_driver.work_pending(connection,current)
        source_completion_pending = shared_turn and (source_completion_driver.work_pending(connection,current) or source_series_pending)
        source_series_reserved=(source_series_pending and int(current['version'])%8==0
            and source_series_driver.reserve_source_turn(connection,current))
        reserve = min(max(1, batch_size // 4), batch_size - 1) if (
            batch_pending or archive_pending or export_pending or failure_pending or geometry_pending or completion_membership_pending or completion_queue_pending or completion_event_pending or flight_backlog_pending or flight_run_waves_pending or flight_scope_waves_pending or source_completion_pending or current["baseline_complete"] and (inventory.pending(connection, current["tenant_id"])
                                             or not facts.ready(connection, current["tenant_id"])
                                             or panels.pending(connection, current["tenant_id"])
                                             or not membership.ready(connection, current["tenant_id"])
                                             or not transfer_evidence.ready(connection, current)
                                             or generation_rebuild.work(connection, current)
                                             or cost_units.work_pending(connection, current, now())
                                             or cost_publications.work_pending(connection, current, now())
                                             or cost_parent_driver.work_pending(connection, current, now())
                                             or report_vectors.work_pending(connection, current, now())
                                             or event_recovery.pending(connection, current["tenant_id"])
                                             or queue_index.oldest_due(connection, current["tenant_id"], now()) is not None)) else 0
        # Even a one-entity budget must eventually rebuild cost quantities
        # under continuous producer traffic. Cost readiness excludes retry
        # backoff, so this reserved turn cannot stick on a future retry.
        if (batch_size == 1 and current['baseline_complete'] and int(current['version']) % 4 == 3
                and (cost_units.work_pending(connection, current, now()) or cost_publications.work_pending(connection, current, now())
                     or cost_publications.panel_due(connection, current, now()))):
            reserve = 1
        if (batch_size == 1 and current['baseline_complete'] and int(current['version']) % 4 == 1
                and cost_parent_driver.work_pending(connection, current, now())):
            reserve = 1
        if (batch_size == 1 and current['baseline_complete'] and int(current['version']) % 4 == 2
                and report_vectors.work_pending(connection, current, now())):
            reserve = 1
        if batch_size == 1 and batch_pending and int(current['version']) % 8 == 4:
            reserve = 1
        if batch_size == 1 and archive_pending and int(current['version']) % 16 == 8:
            reserve = 1
        if batch_size == 1 and export_pending and int(current['version']) % 32 == 24:
            reserve = 1
        if batch_size == 1 and failure_pending and int(current['version']) % 32 == 16:
            reserve = 1
        if batch_size == 1 and geometry_pending and int(current['version']) % 64 == 32:
            reserve = 1
        if batch_size == 1 and completion_membership_pending and int(current['version']) % 128 == 64:
            reserve = 1
        if batch_size == 1 and completion_queue_pending and int(current['version']) % 256 == 128:
            reserve = 1
        if batch_size == 1 and completion_event_pending and int(current['version']) % 512 == 256:
            reserve = 1
        if batch_size == 1 and flight_backlog_pending and int(current['version']) % 8 == 6:
            reserve = 1
        if batch_size == 1 and flight_run_waves_pending and int(current['version']) % 8 == 7:
            reserve = 1
        if batch_size == 1 and flight_scope_waves_pending and int(current['version']) % 16 == 15:
            reserve = 1
        if batch_size == 1 and source_completion_pending and int(current['version']) % 1024 == 512:
            reserve = 1
        if batch_size==1 and source_series_reserved:reserve=1
        if shared_turn and batch_size == 1 and source_raw_replay.one_entity_turn(connection,current):
            reserve = 0
        if (export_pending and int(current['version']) % 32 == 24
                and export_runtime.quiet_turn_pending(connection, current, now())):
            # Start a new frozen point even under continuous object traffic.
            # Other units keep the usual fair shares; this one has no applied
            # domain batch before its export phase.
            reserve = batch_size
        if local_bootstrap and shared_turn:
            # Same unit, same deadline and entity cap. Reserve inventory member
            # publication as well as live input/ordinary global progress.
            if batch_size > 1:
                reserve = max(reserve,max(1,batch_size//4))
            elif local_turn % 2 == 1:
                # Unit budgets need durable INPUT opportunities too. A slow
                # reserved no-op cannot pin version%4 and block a real delta
                # that publication is correctly waiting to acknowledge.
                reserve = 0
        available = batch_size-early_inventory['processed']
        reserve = min(reserve,available)
        priority_limit = min(max(1, batch_size//2), available-reserve) if (
            local_bootstrap and (batch_size > 1 or local_turn == 1)) else 0
        if preparation_input:
            reserve, priority_limit = 0, batch_size
        preparation_timing.phase('input_fetch')
        if priority is None:
            priority = executive_readiness.page(connection, current, priority_limit)
        donate_idle = (handoff_owner and not _scheduled and shared_turn and not local_bootstrap
                       and current['baseline_complete'] and current['state'] == 'SHADOW'
                       and not priority['work'])
        source_raw_inputs=source_raw_replay.fetch(connection,current,
            0 if preparation_input else available-reserve-len(priority['work'])-priority['overhead'],
            **({'flight_handoff': True} if donate_idle else {}))
        selected=priority['selected']+source_raw_inputs['selected']
        work=capture_namespace.compact(priority['work']+source_raw_inputs['work'])
        priority_objects = {row['id'] for row in priority['rows']}
        payloads = _payloads(connection, work)
        identities = [(item["entity_type"], item["entity_id"]) for item in work]
        previous = {(kind, identity): raw for kind, identity, raw in connection.execute(select(
            ledger.c.entity_type, ledger.c.entity_id, ledger.c.payload_json
        ).where(ledger.c.tenant_id == current["tenant_id"],
                entity_predicate(ledger, identities)))} if identities else {}
        batch = {"previous": previous, "deltas": {}, "ledger": {}, "history": {}, "panel_scopes": {}, "inventory_changes": {}}
        touched, processed = {('source',identity) for identity in early_inventory['touched']}, 0
        consumed = []
        preparation_timing.phase('input_apply')
        # A Raiju reason-only update still owns a locked capture row. Charge,
        # mirror and acknowledge it normally; never coalesce replay or raw work.
        queue_handoff = (_flight_handoff and not _scheduled and shared_turn
            and not local_bootstrap and current['baseline_complete']
            and current['state'] == 'SHADOW' and not priority['work']
            and not source_raw_inputs['held']
            and source_raw_inputs['state'] == 'ACTIVE'
            and 0 < len(work) == len(selected))
        identical = {key for item, key in zip(work, identities)
                     if _unchanged_ready(item, payloads.get(key), previous)} if queue_handoff else set()
        unchanged_queue = (queue_handoff and not source_raw_inputs['receipts']
                           and len(identical) == len(work))
        if handoff_owner and identical:
            batch['identical_ready'] = identical
        for item in work:
            if processed and time.monotonic() - started >= budget_seconds:
                break
            payload = payloads.get((item["entity_type"], item["entity_id"]))
            if not unchanged_queue:
                touched.update(_apply(connection, current, item["entity_type"], item["entity_id"], payload, batch))
            if item['entity_type'] == 'objects' and item['entity_id'] in priority_objects:
                # An older ledger may predate live inventory mirroring. A
                # duplicate contribution is still exact/idempotent; coverage
                # certifies the live input as well, not just the main cells.
                batch['inventory_changes'][item['entity_id']] = payload
            consumed.append((item["entity_type"], item["entity_id"]))
            processed += 1
        preparation_timing.call('input_flush',_flush,connection, current, batch)
        preparation_timing.phase('input_indexes')
        archive_index.observe(connection, current, batch['ledger'], previous, now())
        detail = preparation_timing.detail_call
        detail('indexes_vectors', report_vectors.guarded_sync, connection, current, batch['ledger'], previous, now())
        detail('indexes_cost_units', cost_units.guarded_sync, connection, current, batch['ledger'], previous, now())
        detail('indexes_cost_frames', cost_wave_frames.observe, connection, current, batch['ledger'], previous)
        detail('indexes_cost_parents', cost_parents.observe, connection, current, batch['ledger'], previous, now())
        detail('indexes_cost_publications', cost_publications.observe, connection, current, batch['ledger'], previous)
        detail('indexes_facts', facts.sync, connection, current["tenant_id"], batch["ledger"],
               current["consecutive_failures"])
        detail('indexes_failures', failure_groups.observe, connection, current, batch['ledger'], previous, now())
        detail('indexes_reports', wave_report_frames.observe, connection, current, batch['ledger'], previous, now())
        head_touched = detail('indexes_tasks', task_statistics.sync_heads, connection, current, batch["ledger"], previous)
        touched.update(head_touched)
        detail('indexes_queue', queue_index.sync, connection, current["tenant_id"], batch["ledger"], now())
        if flight_backlog_enabled:
            detail('indexes_flight_backlog', flight_backlog._sync_checked,
                   connection, current, batch['ledger'])
        membership.acknowledge(connection, current["tenant_id"], consumed)
        event_recovery.acknowledge(connection, current["tenant_id"], consumed)
        general_touched = set(batch["panel_scopes"].get(None, ()))
        general_touched.update(('source',identity) for identity in early_inventory['touched'])
        general_touched.update(head_touched)
        inventory_touched = {("source", identity) for identity in preparation_timing.call(
            'input_inventory',inventory.sync_objects,connection, current["tenant_id"], batch["inventory_changes"])}
        for _, identity in inventory_touched:
            executive_readiness._progress(connection, current, identity)
        touched.update(inventory_touched)
        general_touched.update(inventory_touched)
        if consumed:
            capture_namespace.acknowledge(connection, current, selected, consumed)
        source_raw_processed=source_raw_replay.acknowledge(connection,current,source_raw_inputs,consumed)
        executive_readiness.acknowledge(connection, current, priority, consumed)
        input_seconds = time.monotonic()-preparation_started
        preparation_timing.phase('auxiliary_work')
        enumeration_query=select(bootstrap.c.entity_type).where(
            bootstrap.c.tenant_id==current["tenant_id"],bootstrap.c.enumerated.is_(False))
        baseline_query=select(changes.c.entity_id).where(changes.c.tenant_id==current["tenant_id"],changes.c.bootstrap.is_(True))
        if current['baseline_complete']:
            # Only these independent metadata additions may keep every other
            # panel running. Initial inventory/cohort expansion still blocks.
            enumeration_query=enumeration_query.where(bootstrap.c.entity_type.not_in(flight_capacity_inputs.INDEPENDENT))
            baseline_query=baseline_query.where(changes.c.entity_type.not_in(flight_capacity_inputs.INDEPENDENT))
        enumerating=connection.execute(enumeration_query.limit(1)).first()
        baseline_pending=connection.execute(baseline_query.limit(1)).first()
        next_state = "BUILDING" if enumerating or baseline_pending else "SHADOW"
        # Auxiliary membership shares the unit's object budget. It advances
        # only after the outbox's initial ledger is complete; no HTTP initiates
        # or assists this work, and no original inventory is scanned here.
        inventory_processed, cost_processed, cost_publication_processed = source_raw_inputs['overhead']+priority['overhead']+early_inventory['processed'], 0, 0
        publication_metrics = (dict(publication_metrics_scope='ALL_EXECUTIVE_PATHS_V1',
            publication_copied_objects=early_inventory.get('copied_objects',0),
            publication_pages=int(early_inventory['processed']>0))
            if local_bootstrap and not _scheduled else {})
        cost_parent_processed = 0
        report_vector_processed = 0
        batch_processed = 0
        batch_diagnostic_processed = 0
        archive_processed = 0
        failure_processed = 0
        geometry_processed = 0
        completion_membership_processed = 0
        completion_queue_processed = 0
        completion_event_processed = 0
        flight_backlog_processed = 0
        flight_run_waves_processed = 0
        flight_scope_waves_processed = 0
        source_completion_processed = 0
        source_series_processed = 0
        export_processed = 0
        export_attempted = False
        cost_attempted = False
        remaining = available - processed - source_raw_inputs['overhead'] - priority['overhead']
        if local_bootstrap and not early_publication and remaining > 0 and time.monotonic()-started < budget_seconds:
            advanced = preparation_timing.call('inventory_copy',executive_readiness.advance_inventory,
                connection, current, min(remaining, max(1, batch_size//2)))
            if publication_metrics:
                publication_metrics['publication_copied_objects']+=advanced.get('copied_objects',0)
                publication_metrics['publication_pages']+=int(advanced['processed']>0)
            inventory_processed += advanced['processed']
            remaining -= advanced['processed']
            touched.update(('source', identity) for identity in advanced['touched'])
            general_touched.update(('source', identity) for identity in advanced['touched'])
        if not processed and not batch['ledger'] and not batch['deltas'] and not source_raw_inputs['overhead']:
            connection.info['console_export_capture_boundary'] = connection.get_transaction()
        if (remaining > 0 and export_pending and int(current['version']) % 32 == 24
                and time.monotonic()-started < budget_seconds):
            export_attempted = True
            export_processed = export_runtime.guarded_advance(connection, current, now(), max(1, remaining//4),
                deadline=started+budget_seconds)
            inventory_processed += export_processed
            remaining -= export_processed
        if (remaining > 0 and source_completion_pending and (int(current['version']) % 1024 == 512 or source_series_reserved)
                and time.monotonic()-started < budget_seconds):
            source_completion_processed=source_series_driver.shared_source_turn(connection,current,max(1,remaining//4))
            if connection.info.get('console_source_work_family')==(connection.get_transaction(),'throughput'):
                source_series_processed+=source_completion_processed
            inventory_processed+=source_completion_processed
            remaining-=source_completion_processed
        if (remaining > 0 and completion_event_pending and int(current['version']) % 512 == 256
                and time.monotonic()-started < budget_seconds):
            completion_event_processed = completion_events.guarded_advance(connection,current,max(1,remaining//4))
            inventory_processed += completion_event_processed
            remaining -= completion_event_processed
        if (remaining > 0 and flight_backlog_pending
                and int(current['version']) % 8 == 6
                and time.monotonic()-started < budget_seconds):
            flight_backlog_processed = flight_backlog.advance(
                connection, current, min(remaining, 1000))
            inventory_processed += flight_backlog_processed
            remaining -= flight_backlog_processed
        if (remaining > 0 and flight_run_waves_pending
                and int(current['version']) % 8 == 7
                and time.monotonic()-started < budget_seconds):
            flight_run_waves_processed = flight_run_waves.advance(
                connection, current)
            inventory_processed += flight_run_waves_processed
            remaining -= flight_run_waves_processed
        if (remaining > 0 and flight_scope_waves_pending
                and int(current['version']) % 16 == 15
                and time.monotonic()-started < budget_seconds):
            flight_scope_waves_processed = flight_scope_waves.advance(
                connection, current)
            inventory_processed += flight_scope_waves_processed
            remaining -= flight_scope_waves_processed
        if (remaining > 0 and completion_queue_pending and int(current['version']) % 256 == 128
                and time.monotonic()-started < budget_seconds):
            completion_queue_processed = completion_queue_links.guarded_advance(connection, current, max(1, remaining//4))
            inventory_processed += completion_queue_processed
            remaining -= completion_queue_processed
        if (remaining > 0 and completion_membership_pending and int(current['version']) % 128 == 64
                and time.monotonic()-started < budget_seconds):
            completion_membership_processed = completion_membership.guarded_advance(connection, current, max(1, remaining//4))
            inventory_processed += completion_membership_processed
            remaining -= completion_membership_processed
        if (remaining > 0 and geometry_pending and int(current['version']) % 64 == 32
                and time.monotonic()-started < budget_seconds):
            geometry_processed = completion_geometry.guarded_advance(connection, current, max(1, remaining//4))
            inventory_processed += geometry_processed
            remaining -= geometry_processed
        if (remaining > 0 and failure_pending and (remaining > 1 or int(current['version']) % 32 == 16)
                and time.monotonic()-started < budget_seconds):
            failure_processed = failure_groups.guarded_advance(connection, current, now(), min(max(1, remaining//4), 512),
                deadline=started+budget_seconds)
            inventory_processed += failure_processed
            remaining -= failure_processed
        if (remaining > 0 and archive_pending and int(current['version']) % 16 == 8
                and time.monotonic()-started < budget_seconds):
            archive_processed = archive_index.guarded_advance(connection, current, now(), min(remaining, 512),
                deadline=started+budget_seconds)
            inventory_processed += archive_processed
            remaining -= archive_processed
        if (remaining > 0 and batch_pending and int(current['version']) % 8 == 4
                and time.monotonic()-started < budget_seconds):
            batch_processed = batch_driver.advance(connection, current, now(), min(remaining, batch_recovery.MAX_PAGE),
                deadline=started+budget_seconds)
            if not batch_processed:
                batch_diagnostic_processed = batch_diagnostics.advance(connection, current, now(),
                    min(remaining, batch_recovery.MAX_PAGE), deadline=started+budget_seconds)
            used = batch_processed + batch_diagnostic_processed
            inventory_processed += used
            remaining -= used
        if (shared_turn and remaining > 0 and int(current['version']) % 4 == 2
                and report_vectors.work_pending(connection, current, now())
                and time.monotonic()-started < budget_seconds):
            report_vector_processed = report_vectors.guarded_advance(connection, current, now(),
                max(1, remaining//4), deadline=started+budget_seconds)
            inventory_processed += report_vector_processed
            remaining -= report_vector_processed
        if shared_turn and remaining > 0 and time.monotonic() - started < budget_seconds:
            history_sources = set()
            imported = transfer_evidence.advance(connection, current, max(1, remaining//4), touched=history_sources) if remaining > 0 else 0
            touched.update(('source', identity) for identity in history_sources)
            general_touched.update(('source', identity) for identity in history_sources)
            inventory_processed += imported
            remaining -= imported
            if remaining > 0:
                prepared = generation_rebuild.advance_background(connection, current, max(1, remaining//4)) if generation_context.slot() == 1 else 0
                inventory_processed += prepared
                remaining -= prepared
            if remaining > 0 and next_state == "SHADOW" and not membership.ready(connection, current["tenant_id"]):
                enrolled = membership.advance(connection, current["tenant_id"], max(1, remaining // 2))
                inventory_processed += enrolled
                remaining -= enrolled
            if not facts.ready(connection, current["tenant_id"]):
                replayed = facts.replay(connection, current["tenant_id"], max(1, remaining // 2)) if remaining > 0 else 0
                inventory_processed += replayed
                remaining -= replayed
            if remaining > 0 and next_state == "SHADOW":
                recovered = event_recovery.advance(connection, current["tenant_id"], now(), max(1, remaining // 2))
                inventory_processed += recovered
                remaining -= recovered
            if (remaining > 0 and int(current['version']) % 4 == 1 and time.monotonic()-started < budget_seconds
                    and cost_parent_driver.work_pending(connection, current, now())):
                cost_parent_processed = cost_parent_driver.guarded_advance(connection, dict(current, version=int(current['version'])+1), now(),
                    max(1, remaining//4), deadline=started+budget_seconds)
                inventory_processed += cost_parent_processed
                remaining -= cost_parent_processed
            if (remaining > 0 and int(current['version']) % 4 == 3 and time.monotonic()-started < budget_seconds
                    and cost_units.work_pending(connection, current, now())):
                cost_attempted = True
                cost_processed = cost_units.guarded_advance(connection, current, now(), max(1, remaining//4))
                inventory_processed += cost_processed
                remaining -= cost_processed
            elif (remaining > 0 and int(current['version']) % 4 == 3 and time.monotonic()-started < budget_seconds
                    and cost_publications.work_pending(connection, current, now())):
                cost_publication_processed = cost_publications.advance(connection, current, now(), max(1, remaining//4))
                inventory_processed += cost_publication_processed
                remaining -= cost_publication_processed
            initial = (inventory.bootstrap_live(connection, current["tenant_id"], remaining) if remaining > 0
                       else {"processed": 0, "ready": False, "touched": set()})
            touched.update(("source", identity) for identity in initial["touched"])
            general_touched.update(("source", identity) for identity in initial["touched"])
            inventory_processed += initial["processed"]
            remaining -= initial["processed"]
            if initial["ready"] and next_state == "SHADOW" and remaining > 0:
                advanced = inventory.advance(connection, current["tenant_id"], remaining)
                for identity in advanced['touched']:
                    executive_readiness._progress(connection, current, identity)
                inventory_processed += advanced["processed"]
                remaining -= advanced["processed"]
                touched.update(("source", identity) for identity in advanced["touched"])
                general_touched.update(("source", identity) for identity in advanced["touched"])
            if remaining > 0:
                collected = inventory.collect(connection, current["tenant_id"], remaining)
                inventory_processed += collected
                remaining -= collected
            if remaining > 0:
                expired = facts.expire_due(connection, current["tenant_id"], now(), remaining)
                inventory_processed += expired
                remaining -= expired
            if remaining > 0:
                due_queue = queue_index.advance_due(connection, current["tenant_id"], now(), remaining)
                inventory_processed += len(due_queue)
                remaining -= len(due_queue)
                touched.update(("source", row.source_id) for row in due_queue)
                general_touched.update(("source", row.source_id) for row in due_queue)
            if (remaining > 0 and not cost_attempted and time.monotonic()-started < budget_seconds
                    and cost_units.work_pending(connection, current, now())):
                cost_processed = cost_units.guarded_advance(connection, current, now(), remaining)
                inventory_processed += cost_processed
                remaining -= cost_processed
            if (remaining > 0 and not cost_publication_processed and time.monotonic()-started < budget_seconds
                    and cost_publications.work_pending(connection, current, now())):
                cost_publication_processed = cost_publications.advance(connection, current, now(), remaining)
                inventory_processed += cost_publication_processed
                remaining -= cost_publication_processed
            if (remaining > 0 and not cost_parent_processed and time.monotonic()-started < budget_seconds
                    and cost_parent_driver.work_pending(connection, current, now())):
                cost_parent_processed = cost_parent_driver.guarded_advance(connection, dict(current, version=int(current['version'])+1), now(), remaining,
                    deadline=started+budget_seconds)
                inventory_processed += cost_parent_processed
                remaining -= cost_parent_processed
            if (remaining > 0 and not report_vector_processed and time.monotonic()-started < budget_seconds
                    and report_vectors.work_pending(connection, current, now())):
                report_vector_processed = report_vectors.guarded_advance(connection, current, now(), remaining,
                    deadline=started+budget_seconds)
                inventory_processed += report_vector_processed
                remaining -= report_vector_processed
        if (remaining > 0 and not batch_processed and not batch_diagnostic_processed and batch_pending
                and time.monotonic()-started < budget_seconds):
            batch_processed = batch_driver.advance(connection, current, now(), min(remaining, batch_recovery.MAX_PAGE),
                deadline=started+budget_seconds)
            if not batch_processed:
                batch_diagnostic_processed = batch_diagnostics.advance(connection, current, now(),
                    min(remaining, batch_recovery.MAX_PAGE), deadline=started+budget_seconds)
            used = batch_processed + batch_diagnostic_processed
            inventory_processed += used
            remaining -= used
        # Only the bounded shared intermission can keep the revision on an
        # empty raw rotation or identical queue page. Charge work and heartbeat.
        # Any subsequent work below still advances the revision as usual.
        cursor_only = (_flight_handoff and not _scheduled and shared_turn
            and not local_bootstrap and current['baseline_complete']
            and current['state'] == next_state == 'SHADOW'
            and not touched and ((not processed and not work and not selected)
                or (unchanged_queue and processed == len(work)))
            and not source_raw_inputs['held'] and not source_raw_inputs['receipts']
            and source_raw_inputs['state'] == 'ACTIVE'
            and inventory_processed == source_raw_inputs['overhead'] > 0
            and not capture_namespace.pending(connection, current['tenant_id'])
            and connection.execute(select(source_raw_replay.raw.changes.c.source_id)
                                   .limit(1)).first() is None)
        # Closure gets odd revisions. Freezing an empty even rotation while
        # coverage is due would prevent the very next closure page forever.
        coverage_pending = bool(handoff_owner and cursor_only
                                and source_raw_replay.closure.pending(connection, current))
        if coverage_pending:
            cursor_only = False
        version = int(current["version"]) + bool((processed or inventory_processed) and not cursor_only)
        if (remaining > 0 and not failure_processed and failure_pending and time.monotonic()-started < budget_seconds):
            failure_processed = failure_groups.guarded_advance(connection, current, now(), min(remaining, 512),
                deadline=started+budget_seconds)
            inventory_processed += failure_processed
            remaining -= failure_processed
            if failure_processed:
                version = int(current['version'])+1
        if (remaining > 0 and not archive_processed and archive_pending and time.monotonic()-started < budget_seconds):
            archive_processed = archive_index.guarded_advance(connection, current, now(), min(remaining, 512),
                deadline=started+budget_seconds)
            inventory_processed += archive_processed
            remaining -= archive_processed
            if archive_processed:
                version = int(current['version'])+1
        if (remaining > 0 and not geometry_processed and geometry_pending and time.monotonic()-started < budget_seconds):
            geometry_processed = completion_geometry.guarded_advance(connection, current, remaining)
            inventory_processed += geometry_processed
            remaining -= geometry_processed
            if geometry_processed:
                version = int(current['version'])+1
        if (remaining > 0 and not completion_membership_processed and completion_membership_pending
                and time.monotonic()-started < budget_seconds):
            completion_membership_processed = completion_membership.guarded_advance(connection, current, remaining)
            inventory_processed += completion_membership_processed
            remaining -= completion_membership_processed
            if completion_membership_processed:
                version = int(current['version'])+1
        if (remaining > 0 and not completion_queue_processed and completion_queue_pending
                and time.monotonic()-started < budget_seconds):
            completion_queue_processed = completion_queue_links.guarded_advance(connection, current, remaining)
            inventory_processed += completion_queue_processed
            remaining -= completion_queue_processed
            if completion_queue_processed: version = int(current['version'])+1
        if (remaining > 0 and not completion_event_processed and completion_event_pending
                and time.monotonic()-started < budget_seconds):
            completion_event_processed = completion_events.guarded_advance(connection,current,remaining)
            inventory_processed += completion_event_processed
            remaining -= completion_event_processed
            if completion_event_processed: version = int(current['version'])+1
        if (remaining > 0 and not source_completion_processed and source_completion_pending
                and time.monotonic()-started < budget_seconds):
            source_completion_processed=source_series_driver.shared_source_turn(connection,current,remaining)
            if connection.info.get('console_source_work_family')==(connection.get_transaction(),'throughput'):
                source_series_processed+=source_completion_processed
            inventory_processed+=source_completion_processed
            remaining-=source_completion_processed
            if source_completion_processed:version=int(current['version'])+1
        preparation_timing.phase('publication')
        for scope, identity in sorted(touched):
            _publish(connection, current, scope, identity, version)
        _publish_projects(connection, current, general_touched, version,
            force=bool(inventory_processed-source_raw_inputs['overhead']-cost_processed-cost_publication_processed-cost_parent_processed-report_vector_processed-batch_processed-batch_diagnostic_processed-archive_processed-export_processed-failure_processed-geometry_processed-completion_membership_processed-completion_queue_processed-completion_event_processed-source_completion_processed))
        panels.publish(connection, current, general_touched, version)
        # A physical lane sample has no source owner. Refresh the private
        # capacity budget even if no transfer object changed during this tick.
        refresh_requested = (bool(batch.get('restore_completed')) or
                             panels.capacity_requested(batch['ledger'], now()))
        private_turn = False
        if refresh_requested or any(kind == flight_capacity_inputs.RUNTIME for kind, _ in batch['ledger']):
            panels.publish(connection, current, {('global', 0)}, version, families={'observability'})
            if next_state == 'SHADOW' and remaining > 0 and time.monotonic()-started < budget_seconds:
                from app import express_operational
                private_turn = express_operational.publish(connection, current, version, now())
        for mode, dirty in batch["panel_scopes"].items():
            if mode is not None:
                panels.publish(connection, current, dirty, version, families=panels.PROGRESS_FAMILIES[mode])
        if (remaining > 0 and export_pending and not export_attempted and next_state == 'SHADOW'
                and time.monotonic()-started < budget_seconds):
            export_processed = export_runtime.guarded_advance(connection, current, now(), remaining, deadline=started+budget_seconds)
            inventory_processed += export_processed
            remaining -= export_processed
            if export_processed:
                version = int(current['version'])+1
        preparation_timing.phase('panel_work')
        panel_processed = 0
        # A captured job row is locked through commit. On selected
        # PostgreSQL turns leave expensive panel rendering to the next
        # transaction, after releasing the producer's checkpoint inbox.
        # Keep the normal scheduling path on other turns to bound deferral.
        release_checkpoint = (connection.dialect.name == 'postgresql'
            and version > int(current['version']) and int(current['version']) % 3 == 0
            and any(kind == 'discovery_jobs' for kind, _ in consumed))
        if shared_turn and remaining > 0 and next_state == "SHADOW" and time.monotonic() - started < budget_seconds:
            seeded = panels.seed(connection, current, int(current["version"]) + 1, remaining)
            inventory_processed += seeded
            remaining -= seeded
            if seeded:
                version = int(current["version"]) + 1
        if (not private_turn and not release_checkpoint and shared_turn and remaining > 0 and next_state == "SHADOW"
                and time.monotonic() - started < budget_seconds):
            panel_processed = (panels.tick(connection, current, int(current['version'])+1, preferred_family='wave-cost', max_units=remaining)
                if int(current['version']) % 4 == 3 and cost_publications.panel_due(connection, current, now())
                else panels.tick(connection, current, int(current["version"]) + 1, max_units=remaining,
                                 capacity_requested=refresh_requested))
            inventory_processed += panel_processed
            remaining -= panel_processed
            if panel_processed:
                version = int(current["version"]) + 1
        # Explicit durable private trial only.  The table is not installed by
        # startup and this branch is unreachable unless the laboratory caller
        # opts in.  Its units spend residual Root budget without publishing or
        # changing the shared projection revision.
        if (_board_requests and not _scheduled and shared_turn
                and generation_context.slot() == 1 and next_state == 'SHADOW'
                and current['state'] == 'SHADOW' and current['baseline_complete']
                and connection.dialect.name == 'postgresql' and remaining >= 2
                and time.monotonic()-started < budget_seconds):
            from app import console_flight_board_requests as board_requests
            board = board_requests.advance(connection, current, remaining,
                # ``version`` advances on any inventory unit, including raw
                # bookkeeping overhead.  An exact lane may therefore run only
                # on a truly mutation-free Root turn.
                stable_root=(not processed and inventory_processed == 0))
            if board['used']:
                remaining -= board['used']
                publication_metrics['board_composition_processed'] = board['used']
                publication_metrics['board_request'] = board
        # Explicit non-durable private trial only. Never forward the request into rebuild
        # lanes, reserve a turn ahead of normal work, or advertise publication.
        if (_board_target is not None and not _scheduled and shared_turn
                and generation_context.slot() == 1 and next_state == 'SHADOW'
                and current['state'] == 'SHADOW' and current['baseline_complete']
                and connection.dialect.name == 'postgresql' and remaining >= 2
                and time.monotonic()-started < budget_seconds):
            from app import console_flight_board_reference_jobs as board_jobs
            board = board_jobs.residual_turn(connection, current, _board_target, remaining)
            # Private comparison work spends the caller's residual Root budget,
            # but it does not mutate the shared projection or publish a public
            # point.  Charging it to ``inventory_processed`` would advance the
            # Root version and immediately make a lane sealed at the preceding
            # version unusable for exact composition.
            remaining -= board['used']
            publication_metrics['board_composition_processed'] = board['used']
            publication_metrics['board_reference'] = board
        preparation_timing.phase('checkpoint')
        if cursor_only and unchanged_queue and version == current['version']:
            publication_metrics['flight_unchanged_queue'] = processed
        if (handoff_owner and not _scheduled and shared_turn and not local_bootstrap
                and generation_context.slot() == 1 and connection.dialect.name == 'postgresql'
                and current['state'] == next_state == 'SHADOW' and current['baseline_complete']
                and version == current['version'] + 1 and processed == len(work) == len(selected)
                and (processed or panel_processed)
                and not priority['work'] and source_raw_inputs['state'] == 'ACTIVE'
                and not source_raw_inputs['held'] and source_raw_processed == len(source_raw_inputs['receipts'])
                and inventory_processed == source_raw_inputs['overhead'] + panel_processed
                and time.monotonic()-started < budget_seconds
                and not capture_namespace.pending(connection, current['tenant_id'])
                and connection.execute(select(source_raw_replay.raw.changes.c.source_id)
                                       .limit(1)).first() is None):
            from app import console_flight_scope_builds as scopes
            # A fully identical READY page skipped _apply, hence has no
            # ledger entries. A simultaneous panel tick still advances Root.
            # Treat it as panel-only only after all signals were consumed.
            panel_only = unchanged_queue and panel_processed and not batch['ledger']
            if scopes.follow_copy_progress(connection, current, _flight_handoff,
                                           [] if panel_only else selected, batch):
                publication_metrics['flight_progress_owner'] = _flight_handoff
                if panel_only:
                    publication_metrics['flight_unchanged_queue'] = processed
        connection.execute(update(control).where(control.c.id == generation_context.slot()).values(
            state=next_state, baseline_complete=retain_metadata_baseline or not (enumerating or baseline_pending),
            version=version, updated_at=now(), consecutive_failures=0))
        scan_only=not processed and inventory_processed==source_raw_inputs['overhead'] \
            and not source_raw_inputs['held'] and source_raw_inputs['state'] not in {'PREPARING','CLOSING'}
        if handoff_owner and source_raw_inputs['state'] == 'CLOSING':
            publication_metrics['flight_coverage_advanced'] = True
        if handoff_owner and scan_only and (coverage_pending or (
                not cursor_only and source_raw_replay.closure.pending(connection, current))):
            publication_metrics['flight_coverage_pending'] = True
        if defer_pending_diagnostics or _defer_initial_pending_checks(preparation_input,local_bootstrap,_scheduled,next_state):
            # Unvisited families are unknown, not falsely reported as idle.
            # The baseline-closing turn still returns the complete pending
            # contract: legacy tick clients must not mistake omission for EOF.
            return dict(state=next_state, processed=processed, inventory_processed=inventory_processed,
                published=len(touched), version=version,
                preparation_lane='SOURCE_INPUT' if preparation_input else 'SHARED' if local_bootstrap else None,
                pending_checks_deferred=True, scan_only=scan_only, input_seconds=input_seconds,
                cost_quantity_processed=cost_processed,cost_publication_processed=cost_publication_processed,
                cost_parent_processed=cost_parent_processed,report_vector_processed=report_vector_processed,
                batch_recovery_processed=batch_processed,batch_diagnostic_processed=batch_diagnostic_processed,
                archive_processed=archive_processed,export_processed=export_processed,
                export_cow_processed=(connection.info.get('console_export_copy_work',(None,0))[1]
                    if generation_context.slot()==1 and connection.info.get('console_export_copy_work',(None,0))[0]
                        is connection.get_transaction() else 0),
                failure_group_processed=failure_processed,completion_geometry_processed=geometry_processed,
                completion_membership_processed=completion_membership_processed,
                completion_queue_processed=completion_queue_processed,completion_event_processed=completion_event_processed,
                flight_backlog_processed=flight_backlog_processed,
                source_completion_processed=source_completion_processed-source_series_processed,
                source_series_processed=source_series_processed,source_raw_processed=source_raw_processed,
                source_raw_held=source_raw_inputs['held'],source_raw_state=source_raw_inputs['state'],
                publication_seconds=max(0.,time.monotonic()-preparation_started-input_seconds),**publication_metrics)
        preparation_timing.phase('pending_checks')
        return {"state": next_state, "processed": processed, "inventory_processed": inventory_processed,
                'input_seconds':input_seconds,
                'publication_seconds':max(0.,time.monotonic()-preparation_started-input_seconds),
                'preparation_lane':'SOURCE_INPUT' if preparation_input else 'SHARED' if local_bootstrap else None,
                'scan_only':scan_only,
                "inventory_pending": inventory.pending(connection, current["tenant_id"]),
                "facts_pending": not facts.ready(connection, current["tenant_id"]),
                "panels_pending": panels.pending(connection, current["tenant_id"]) or event_recovery.pending(connection, current["tenant_id"]),
                "event_recovery_pending": event_recovery.pending(connection, current["tenant_id"]),
                'transfer_history_pending': not transfer_evidence.ready(connection, current),
                'cost_quantity_pending': cost_units.pending(connection, current, now()),
                'cost_quantity_processed': cost_processed,
                'cost_publication_processed': cost_publication_processed,
                'cost_publication_pending': cost_publications.pending(connection, current, now()),
                'cost_parent_processed': cost_parent_processed,
                'cost_parent_pending': cost_parent_driver.work_pending(connection, current, now()),
                'report_vector_processed': report_vector_processed,
                'report_vector_pending': report_vectors.pending(connection, current, now()),
                'batch_recovery_processed': batch_processed,
                'batch_recovery_pending': batch_driver.pending(connection, current),
                'batch_diagnostic_processed': batch_diagnostic_processed,
                'batch_diagnostic_pending': batch_diagnostics.pending(connection, current),
                'batch_diagnostic_due': batch_diagnostics.work_pending(connection, current, now()),
                'archive_processed': archive_processed,
                'export_processed': export_processed,
                'export_cow_processed': (connection.info.get('console_export_copy_work', (None,0))[1]
                    if generation_context.slot()==1 and connection.info.get('console_export_copy_work', (None,0))[0] is connection.get_transaction() else 0),
                'export_due': export_runtime.work_pending(connection, current, now()),
                'archive_pending': archive_index.pending(connection, current),
                'failure_group_processed': failure_processed,
                'failure_group_due': failure_groups.work_pending(connection, current, now()),
                'completion_geometry_processed': geometry_processed,
                'completion_geometry_pending': completion_geometry.work_pending(connection, current),
                'completion_membership_processed': completion_membership_processed,
                'completion_membership_pending': completion_membership.work_pending(connection, current),
                'completion_queue_processed': completion_queue_processed,
                'completion_queue_pending': completion_queue_links.work_pending(connection, current),
                'completion_event_processed': completion_event_processed,
                'flight_backlog_processed': flight_backlog_processed,
                'flight_backlog_pending': (flight_backlog._pending_checked(connection, current)
                    if flight_backlog_enabled else False),
                'source_completion_processed':source_completion_processed-source_series_processed,
                'source_series_processed':source_series_processed,
                'source_raw_processed':source_raw_processed,
                'source_raw_held':source_raw_inputs['held'],
                'source_raw_state':source_raw_inputs['state'],
                'source_completion_pending':source_completion_driver.work_pending(connection,current),
                'source_series_pending':source_series_driver.work_pending(connection,current),
                'completion_event_pending': completion_events.work_pending(connection,current),
                "published": len(touched), "version": version, **publication_metrics}


def read_snapshot(connection, scope, identity, *, allow_building=False, max_bytes=None, executive_cutoff=None,
                  isolate_sources=False, wave_page=None):
    """Read only. Missing/stale projections never enqueue or call a fallback."""
    current = state(connection)
    bounded_pipeline=scope in {pipeline_statistics.SCOPE,pipeline_history.SCOPE,'ui/pipeline-history',flight_board_inputs.SCOPE}
    maximum=(flight_board_inputs.MAX_POINT if scope==flight_board_inputs.SCOPE else pipeline_history.MAX_POINT) if bounded_pipeline else None
    if max_bytes is not None:
        if type(max_bytes) is not int or not 1 <= max_bytes <= 16*1024**2:
            raise ProjectionUnavailable('EXECUTIVE_SNAPSHOT_BUDGET_INVALID')
        maximum = min(maximum, max_bytes) if maximum else max_bytes
    if scope=='ui/observability':
        from app import console_observability_details
        maximum=console_observability_details.MAX_PARENT
    columns=[func.substr(column,1,maximum+1).label(column.name)
        if column.name=='payload_json' else column for column in snapshots.c] if maximum else list(snapshots.c)
    if wave_page is not None:
        if scope != 'ui/waves' or maximum is not None:
            raise ValueError('Unexpected wave page')
        columns = [column for column in columns if column.name != 'payload_json']
    row = connection.execute(select(*columns).where(
        snapshots.c.tenant_id == current["tenant_id"], snapshots.c.scope_type == scope,
        snapshots.c.scope_id == identity)).mappings().first()
    retained = not current["baseline_complete"] and scopes.retain_during_expansion(connection, scope, identity)
    local_executive = scope == 'executive' and not current['baseline_complete'] and generation_context.slot() == 1
    if not row or (not current["baseline_complete"] and not allow_building and not retained and not local_executive):
        return {"availability": "PREPARING", "payload": None,
                "contract_version": CONTRACT_VERSION, "generation": current["generation"],
                "reason_codes": ["SNAPSHOT_MISSING" if not row else "BASELINE_NOT_COMPLETE"]}
    incompatible = []
    if max_bytes is not None and (len(row['payload_json']) > max_bytes or len(row['payload_json'].encode('utf-8')) > max_bytes):
        incompatible.append('OVERSIZED_EXECUTIVE_POINT')
    if bounded_pipeline and len(row['payload_json'])>maximum:
        incompatible.append('OVERSIZED_FLIGHT_BOARD_POINT' if scope==flight_board_inputs.SCOPE else 'OVERSIZED_PIPELINE_POINT')
    if scope=='ui/observability' and (len(row['payload_json'])>maximum or len(row['payload_json'].encode('utf-8'))>maximum):
        incompatible.append('OVERSIZED_OBSERVABILITY_POINT')
    if row["contract_version"] != CONTRACT_VERSION:
        incompatible.append("UNSUPPORTED_CONTRACT")
    if row["generation"] != current["generation"]:
        incompatible.append("GENERATION_MISMATCH")
    if row["version"] < 0 or row["version"] > current["version"]:
        incompatible.append("INVALID_REVISION")
    payload = None
    if not incompatible:
        try:
            if wave_page is not None:
                from app import console_wave_list_pages
                payload = console_wave_list_pages.read(connection, row, *wave_page)
            else:
                payload = json.loads(row["payload_json"], parse_float=_finite_json_float,
                                     parse_constant=_reject_json_constant)
            if not isinstance(payload, dict):
                incompatible.append("INVALID_PAYLOAD")
        except (ValueError, TypeError, KeyError, RecursionError):
            incompatible.append("INVALID_PAYLOAD")
    if incompatible:
        dashboard = scope.startswith('ui/') and scope[3:] in panels.GLOBAL_OPERATIONAL_PANELS
        if (dashboard or scope == 'ui/pipeline-history') and incompatible == ['INVALID_REVISION']:
            # A concurrent publisher may have committed after the control read.
            # Never retry a future version unless that same generation confirms it.
            latest = state(connection)
            if (current['version'] < row['version'] <= latest['version']
                    and (current['tenant_id'], current['generation']) ==
                        (latest['tenant_id'], latest['generation'])):
                if dashboard:
                    raise PublicationChanged('PANEL_PUBLICATION_CHANGED')
                raise PublicationChanged('O histórico avançou durante a consulta.')
        if wave_page is not None:
            # READ COMMITTED can observe a newer control, index or body on
            # successive statements. Only a proven change warrants a retry.
            latest = state(connection)
            if (latest['tenant_id'], latest['generation']) != (current['tenant_id'], current['generation']):
                raise PublicationChanged('A geração dos totais mudou durante a consulta.')
            if incompatible == ['INVALID_REVISION'] and current['version'] < row['version'] <= latest['version']:
                raise PublicationChanged('Os totais avançaram durante a consulta.')
            stamp = ('tenant_id', 'scope_type', 'scope_id', 'contract_version', 'generation', 'version', 'computed_at')
            if connection.scalar(select(snapshots.c.scope_id).where(
                    *(snapshots.c[name] == row[name] for name in stamp))) is None:
                raise PublicationChanged('A publicação dos totais mudou durante a consulta.')
        return {"availability": "ERROR", "payload": None, "reason_codes": incompatible,
                "contract_version": CONTRACT_VERSION, "generation": current["generation"]}
    isolated_executive = isolate_sources and scope == 'executive' and generation_context.slot() == 1
    if isolated_executive:
        from app.console_executive_partial import project_view
        payload = project_view(connection, current, identity, payload)
        if max_bytes is not None and len(dumps(payload).encode('utf-8')) > max_bytes:
            raise ProjectionUnavailable('EXECUTIVE_EXPORT_SIZE_LIMIT')
    locally_complete = isolated_executive or (local_executive
        and executive_readiness.project_complete(connection, current, identity, payload))
    if local_executive and not retained and not locally_complete:
        return {'availability': 'PREPARING', 'payload': None, 'contract_version': CONTRACT_VERSION,
                'generation': current['generation'], 'reason_codes': ['PROJECT_BASELINE_NOT_COMPLETE']}
    if scope == 'executive' and generation_context.slot() == 1:
        # Other projects' bootstrap, timing/queue indexes and inbox lag are not
        # this project's inventory coverage. Administrative/error/heartbeat
        # health still applies; relevant pending inputs make this point stale.
        health = _health(dict(current, baseline_complete=True,
            state='SHADOW' if current['state'] == 'BUILDING' else current['state']), None)
        health['lag_scope'] = 'project'
        if executive_readiness.project_pending(connection, current, identity, payload, before=executive_cutoff):
            health['availability'] = 'STALE'
            health['reason_codes'].append('PROJECT_CHANGES_PENDING')
    else:
        health = projection_health(connection, current)
    if health['reason_codes'] == ['TRANSFER_HISTORY_UPGRADE_PENDING'] and health['availability'] == 'STALE':
        from app import restore_slack
        if scope == restore_slack.SCOPE:
            health = dict(health, availability='AVAILABLE', reason_codes=[])
    if scope == "ui/observability" and event_recovery.pending(connection, current["tenant_id"]):
        health["availability"] = "STALE"
        health["reason_codes"].append("EVENT_RECOVERY_PENDING")
    if retained and not locally_complete:
        health["availability"] = "STALE"
    return {**health, "payload": payload,
            "contract_version": row["contract_version"], "generation": row["generation"],
            "version": row["version"], "computed_at": row["computed_at"],
            "age_seconds": _age(row["computed_at"])}


def _age(stamp):
    return max(0, (now() - stamp.replace(tzinfo=stamp.tzinfo or timezone.utc)).total_seconds())


def _health(current, oldest):
    lag = _age(oldest) if oldest else 0
    heartbeat_age = _age(current["updated_at"])
    reasons = []
    if current["baseline_complete"] and current["state"] == "BUILDING":
        reasons.append("CAPTURE_UPGRADE_PENDING")
    if not current["capture_enabled"]:
        reasons.append("CAPTURE_DISABLED")
    if not current["baseline_complete"]:
        reasons.append("BASELINE_NOT_COMPLETE")
    if current["state"] == "SUSPENDED":
        reasons.append("SUSPENDED")
    if current["consecutive_failures"]:
        reasons.append("CONSOLIDATION_ERROR")
    if lag > 15:
        reasons.append("CHANGE_LAG")
    if heartbeat_age > 60:
        reasons.append("HEARTBEAT_MISSING")
    return {"availability": "PREPARING" if not current["baseline_complete"] else "STALE" if reasons else "AVAILABLE",
            "reason_codes": reasons, "lag_seconds": lag, "lag_scope": "tenant",
            "heartbeat_age_seconds": heartbeat_age, "consolidator_seen_at": current["updated_at"],
            "last_error_code": current["last_error_code"], "last_error_at": current["last_error_at"]}


_READ_INBOX = object()


def projection_health(connection, current, oldest=_READ_INBOX):
    # Status reports already sampled the inbox. Explicit None means known empty.
    if not current["baseline_complete"]:
        if oldest is _READ_INBOX:
            oldest = capture_namespace.oldest(connection, current)
        return _health(current, oldest)
    # One consistent statement for the sparse clocks and bootstrap guards.
    # Keep the indexed LIMIT 1 / EXISTS probes independent of inventory size.
    tenant, at = current['tenant_id'], now()
    probes = capture_namespace.oldest_probes(current) if oldest is _READ_INBOX else ()
    due, queue_due, facts_ready, membership_ready, history_ready, *stamps = connection.execute(select(
        facts.oldest_due_query(tenant, at).scalar_subquery(),
        queue_index.oldest_due_query(tenant, at).scalar_subquery(),
        facts.ready_expression(tenant), membership.ready_expression(tenant),
        transfer_evidence.ready_expression(current), *probes)).one()
    if oldest is _READ_INBOX:
        oldest = min((stamp for stamp in stamps if stamp is not None), default=None)
    health = _health(current, oldest)
    due, queue_due = facts.timestamp(due), facts.timestamp(queue_due)
    if due and _age(due) > 15:
        health["availability"] = "STALE"
        health["reason_codes"].append("TIMING_LAG")
    if queue_due and _age(queue_due) > 15:
        health["availability"] = "STALE"
        health["reason_codes"].append("QUEUE_ELIGIBILITY_LAG")
    if not facts_ready:
        health["availability"] = "STALE"
        health["reason_codes"].append("FACTS_UPGRADE_PENDING")
    if not membership_ready:
        health["availability"] = "STALE"
        health["reason_codes"].append("MEMBERSHIP_UPGRADE_PENDING")
    if not history_ready:
        health['availability'] = 'STALE'
        health['reason_codes'].append('TRANSFER_HISTORY_UPGRADE_PENDING')
    return health


def status_report(connection):
    """Bounded diagnostics, not an inventory COUNT or a request to rebuild."""
    from app import console_completion_geometry as completion_geometry
    from app import console_completion_membership as completion_membership
    from app import console_completion_queue_links as completion_queue_links
    current = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    if not current:
        return {"state": "UNINITIALIZED", "availability": "PREPARING",
                "reason_codes": ["CONTROL_MISSING"], "contract_version": CONTRACT_VERSION}
    tenant = current["tenant_id"]
    queued = capture_namespace.sample(connection, current)
    jobs = list(connection.execute(select(bootstrap).where(
        bootstrap.c.tenant_id == tenant).order_by(bootstrap.c.entity_type).limit(65)).mappings())
    readers = list(connection.execute(select(routes).where(
        routes.c.tenant_id == route_owner(current)).order_by(routes.c.route, routes.c.scope_id).limit(51)).mappings())
    inventories = list(connection.execute(select(inventory.heads).where(
        inventory.heads.c.tenant_id == tenant).order_by(inventory.heads.c.source_id).limit(21)).mappings())
    inventory_checkpoint = connection.execute(select(inventory.checkpoint).where(
        inventory.checkpoint.c.tenant_id == tenant)).mappings().first()
    panel_work = list(connection.execute(select(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id == tenant)
        .order_by(facts.panel_jobs.c.queued_at, facts.panel_jobs.c.family, facts.panel_jobs.c.scope_id).limit(21)).mappings())
    fact_checkpoints = list(connection.execute(select(facts.checkpoint).where(facts.checkpoint.c.tenant_id == tenant)
        .order_by(facts.checkpoint.c.entity_type).limit(65)).mappings())
    structural_pending = list(connection.execute(select(membership.pending).where(membership.pending.c.tenant_id == tenant)
        .order_by(membership.pending.c.entity_id).limit(21)).mappings())
    membership_checkpoint = connection.execute(select(membership.checkpoint).where(
        membership.checkpoint.c.tenant_id == tenant)).mappings().first()
    cohort = scopes.configuration(connection)
    return {**dict(current), **projection_health(connection, current, queued[0]["queued_at"] if queued else None),
            "activation_scope": {"kind": cohort["kind"], "identity": cohort["identity"],
                "source_count": len(cohort["source_ids"]) if cohort["source_ids"] is not None else None},
            "executive_preparation": executive_readiness.diagnostics(connection, current),
            "contract_version": CONTRACT_VERSION,
            "pending": {"count_lower_bound": len(queued), "more": len(queued) > 20,
                        "items": [dict(row) for row in queued[:20]]},
            "bootstrap": [dict(row) for row in jobs[:64]], "bootstrap_more": len(jobs) > 64,
            "readers": [dict(row) for row in readers[:50]], "readers_more": len(readers) > 50,
            "inventories": [dict(row) for row in inventories[:20]], "inventories_more": len(inventories) > 20,
            "inventory_bootstrap": dict(inventory_checkpoint) if inventory_checkpoint else None,
            "panel_families": sorted(panels.FAMILIES),
            "membership_bootstrap": dict(membership_checkpoint) if membership_checkpoint else None,
            "event_recovery": event_recovery.diagnostics(connection, tenant),
            'observability_navigation': observability_navigation.diagnostics(connection,current),
            'batch_recovery': batch_driver.diagnostics(connection, current),
            'batch_diagnostics': batch_diagnostics.diagnostics(connection, current),
            'recovery_archives': archive_index.diagnostics(connection, current),
            'failure_artifacts': failure_artifacts.diagnostics(connection, current),
            'completion_text_artifacts': completion_texts.diagnostics(connection),
            'failure_groups': failure_groups.diagnostics(connection, current),
            'wave_report_frames': wave_report_frames.diagnostics(connection, current),
            'completion_geometry': completion_geometry.diagnostics(connection, current),
            'completion_membership': completion_membership.diagnostics(connection, current),
            'completion_queue_links': completion_queue_links.diagnostics(connection, current),
            'completion_events': completion_events.diagnostics(connection,current),
            'source_completion_jobs':source_completion_driver.diagnostics(connection,current),
            'source_throughput_jobs':source_series_driver.diagnostics(connection,current),
            'flight_point_retention':flight_retention.diagnostics(connection,current),
            'flight_live_inputs':flight_live_inputs.diagnostics(connection,current),
            'flight_capacity_bases':flight_capacity_basis.diagnostics(connection,current),
            'flight_capacity_hierarchies':flight_capacity_hierarchy.diagnostics(connection,current),
            'report_pagination': report_page_tokens.diagnostics(connection),
            "generation_rebuild": generation_rebuild.diagnostics(connection),
            "cost_quantities": cost_units.diagnostics(connection, current),
            'cost_publications': cost_publications.diagnostics(connection, current),
            'cost_documents': cost_parents.diagnostics(connection, current),
            'report_vectors': report_vectors.diagnostics(connection, current),
            "structural_objects_pending": {"count_lower_bound": len(structural_pending), "more": len(structural_pending) > 20,
                "items": [dict(row) for row in structural_pending[:20]]},
            "panel_work": {"count_lower_bound": len(panel_work), "more": len(panel_work) > 20,
                           "items": [dict(row) for row in panel_work[:20]]},
            "facts_bootstrap": [dict(row) for row in fact_checkpoints[:64]],
            "facts_bootstrap_more": len(fact_checkpoints) > 64}


class ProjectionUnavailable(RuntimeError):
    pass


class PublicationChanged(ProjectionUnavailable):
    """A reader observed two different publication identities."""


class ProjectionPreparing(ProjectionUnavailable):
    """No point yet; callers may show preparation without starting work."""

    def __init__(self, message, reason_codes):
        super().__init__(message)
        self.reason_codes = reason_codes


class ArchivePending(ProjectionUnavailable):
    """Recovery evidence awaits its bounded index, not a legacy blob fallback."""


def route_owner(current):
    """Rollout/rollback flags belong to the stable logical capture namespace."""
    return current.get('capture_tenant_id') or current['tenant_id']


def _migrate_route_owner_v37(connection):
    """One-time migration, not install/GET: preserve the old effective flags.

    Before v37 the physical namespace was authoritative. If an experimental
    replacement exists, replace stale logical flags with that effective set.
    The migration journal ensures this never runs after a supported cutover.
    """
    generation_context.require_active()
    current = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    if not current or route_owner(current) == current['tenant_id']:
        return
    if connection.dialect.name == 'postgresql':
        connection.execute(text("SET LOCAL lock_timeout='1s'"))
        connection.execute(text("SET LOCAL statement_timeout='3s'"))
        connection.execute(text('LOCK TABLE console_read_routes IN SHARE ROW EXCLUSIVE MODE'))
    canonical = route_owner(current)
    connection.execute(delete(routes).where(routes.c.tenant_id == canonical))
    connection.execute(text('INSERT INTO console_read_routes '
        '(tenant_id,route,scope_id,enabled,verified_version,verified_at) '
        'SELECT :canonical,route,scope_id,enabled,verified_version,verified_at '
        'FROM console_read_routes WHERE tenant_id=:physical'),
        {'canonical': canonical, 'physical': current['tenant_id']})


def _route_owner_sql():
    """SQL counterpart of route_owner, including pre-migration empty owners."""
    return func.coalesce(func.nullif(control.c.capture_tenant_id, ''), control.c.tenant_id)


def effective_route_flag(route, identity, *, fallback_global=False):
    """Scalar expression bound to the caller's control row, not a cached flag."""
    scope = routes.c.scope_id
    return select(routes.c.enabled).where(
        routes.c.tenant_id == _route_owner_sql(), routes.c.route == route,
        scope.in_([identity, 0]) if fallback_global else scope == identity
    ).order_by(scope.desc()).limit(1).correlate(control).scalar_subquery()


def enabled_wave_sources(connection, identities):
    """Negative prefilter only; the actual panel reader rechecks rollout."""
    if not identities:
        return set()
    flags = dict(connection.execute(select(routes.c.scope_id, routes.c.enabled).select_from(
        control.join(routes, routes.c.tenant_id == _route_owner_sql())).where(
        control.c.id == 1, routes.c.route == 'waves',
        routes.c.scope_id.in_([0, *identities]))).all())
    return {identity for identity in identities if flags.get(identity, flags.get(0, False))}


def route_enabled(connection, route, identity, *, fallback_global=False):
    # A route is switched only by an explicit, validated administrative action.
    # Missing payloads do not silently change the reader back to legacy SQL.
    if route == 'wave-report' and fallback_global:
        from app import console_wave_report_gate as gate
        current = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
        return gate.enabled(connection, current, identity) if current else False
    flag = effective_route_flag(route, identity, fallback_global=fallback_global)
    return bool(connection.scalar(select(flag).where(control.c.id == 1)))


def published_payload(connection, scope, identity, *, max_bytes=None, require_current_at=None, isolate_sources=False, wave_page=None):
    if require_current_at is not None and (scope != 'executive' or not isinstance(require_current_at, datetime)):
        raise ProjectionUnavailable('EXECUTIVE_SNAPSHOT_INVALID')
    family = scope[3:] if scope.startswith("ui/") else scope
    if not scopes.covers_reader(connection, family, identity):
        if scope == "executive":
            raise ProjectionPreparing(
                "Preparando cobertura persistida deste projeto; nenhum cálculo foi iniciado por esta leitura.",
                ["SCOPE_NOT_COVERED"])
        raise ProjectionUnavailable("Escopo fora da cobertura do piloto; leitura não promovida nem recalculada.")
    snapshot = read_snapshot(connection, scope, identity, max_bytes=max_bytes,
        **({'wave_page': wave_page} if wave_page is not None else {}),
        **({'isolate_sources': True} if isolate_sources else {}),
        **({'executive_cutoff': require_current_at} if require_current_at is not None else {}))
    if snapshot["payload"] is None:
        if snapshot["availability"] == "ERROR":
            raise ProjectionUnavailable("Resumo persistido incompatível ou inválido; necessária revisão administrativa.")
        raise ProjectionPreparing(
            "Preparando informações persistidas; nenhum cálculo foi iniciado por esta leitura.",
            snapshot["reason_codes"])
    if require_current_at is not None:
        if scope != 'executive':
            raise ProjectionUnavailable('EXECUTIVE_SNAPSHOT_INVALID')
        _executive_request_barrier(connection, identity, snapshot['payload'], require_current_at)
    return {**snapshot["payload"], "read_model": {name: snapshot[name] for name in
            ("availability", "contract_version", "generation", "version", "computed_at", "reason_codes")}}


def _executive_request_barrier(connection, project_id, payload, requested_at):
    """Bounded metadata/index seeks, never inventory validation/aggregation.

    Drain inputs preceding this request, not an ever-moving empty-queue target.
    Repeatable-read export transactions see membership/snapshot/inputs coherently.
    """
    if not isinstance(requested_at, datetime):
        raise ProjectionUnavailable('EXECUTIVE_SNAPSHOT_INVALID')
    if connection.execute(text('SELECT id FROM migration_projects WHERE id=:id'), {'id':project_id}).first() is None:
        raise ProjectionUnavailable('EXECUTIVE_SNAPSHOT_NOT_AVAILABLE')
    sources = list(connection.execute(text('SELECT id,aws_connection_id FROM sources '
        'WHERE migration_project_id=:id ORDER BY id LIMIT 5001'), {'id':project_id}))
    if len(sources) > 5000:
        raise ProjectionUnavailable('EXECUTIVE_EXPORT_SOURCE_LIMIT')
    ids = [row.id for row in sources]
    if set(ids) != {row.get('source_id') for row in payload.get('sources', [])}:
        raise ProjectionUnavailable('EXECUTIVE_SNAPSHOT_NOT_CURRENT')
    if payload.get('coverage'):
        ids = {row['source_id'] for row in payload['sources'] if row['summary']['state'] == 'AVAILABLE'}
    accounts = {row.aws_connection_id for row in sources if row.id in ids and row.aws_connection_id is not None}
    current = state(connection)
    for tenant in capture_namespace.input_tenants(current):
        base = select(changes.c.entity_id).where(changes.c.tenant_id == tenant,
            changes.c.queued_at <= requested_at)
        unknown = and_(changes.c.entity_type == 'objects', changes.c.source_id.is_(None))
        if not current['baseline_complete']:
            # read_snapshot proves each available member independently and
            # explicitly labels the others. Ignore only initial unowned pages,
            # never native/late/unknown-owner changes affecting current data.
            unknown = and_(unknown, changes.c.bootstrap.is_(False))
        predicates = [and_(changes.c.entity_type == 'migration_projects', changes.c.entity_id == project_id), unknown]
        if ids:
            predicates.extend((changes.c.source_id.in_(ids), changes.c.previous_source_id.in_(ids)))
        if accounts:
            predicates.append(and_(changes.c.entity_type == 'aws_connections', changes.c.entity_id.in_(accounts)))
        for predicate in predicates:
            if connection.execute(base.where(predicate).limit(1)).first() is not None:
                raise ProjectionUnavailable('EXECUTIVE_SNAPSHOT_NOT_CURRENT')


def validate_executive(connection, project_id):
    """Explicit comparison outside request paths; does not rebuild anything."""
    candidate = published_payload(connection, "executive", project_id)
    complete = candidate["inventory_available"] and all(
        row["inventory_status"] == "COMPLETE" and not row.get("partial_inventory", {}).get("is_rediscovery")
        and not row.get("partial_inventory", {}).get("awaiting_publication") for row in candidate["sources"])
    source_ids = [row["source_id"] for row in candidate["sources"]]
    if not source_ids:
        return {"matches": True, "complete": complete, "version": candidate["read_model"]["version"], "sources": 0}
    # This inventory scan exists ONLY behind the explicit validation command,
    # with a timeout and a controlled production window. It is never fallback.
    from sqlalchemy import bindparam
    query = text("""SELECT source_id, state, storage_class, count(*) AS files,
                    coalesce(sum(size_bytes),0) AS bytes
                  FROM objects WHERE source_id IN :ids AND is_current_revision=true
                  GROUP BY source_id,state,storage_class""").bindparams(bindparam("ids", expanding=True))
    expected = defaultdict(lambda: {"files": 0, "bytes": 0, "confirmed": 0, "confirmed_bytes": 0, "tiers": {}})
    for source, status, tier, files, size in connection.execute(query, {"ids": source_ids}):
        value = expected[source]
        value["files"] += int(files)
        value["bytes"] += int(size)
        group = value["tiers"].setdefault(str(tier or "UNKNOWN"), {"objects": 0, "bytes": 0})
        group["objects"] += int(files)
        group["bytes"] += int(size)
        if status in CONFIRMED:
            value["confirmed"] += int(files)
            value["confirmed_bytes"] += int(size)
    mismatches = []
    for row in candidate["sources"]:
        value = expected[row["source_id"]]
        actual = (row["aws"]["bucket_files"], row["aws"]["bucket_size_bytes"],
                  row["oci"]["bucket_files"], row["oci"]["bucket_size_bytes"])
        reference = (value["files"], value["bytes"], value["confirmed"], value["confirmed_bytes"])
        if actual != reference and not (row["inventory_status"] == "UNKNOWN" and not value["files"]):
            mismatches.append(row["source_id"])
        if row["aws"]["bucket_tier"] != (" / ".join(sorted(value["tiers"])) or "—"):
            mismatches.append(row["source_id"])
        if "tier_totals" in row["aws"] and row["aws"]["tier_totals"] != value["tiers"]:
            mismatches.append(row["source_id"])
    return {"matches": not mismatches, "complete": complete, "version": candidate["read_model"]["version"],
            "sources": len(source_ids), "mismatched_source_ids": sorted(set(mismatches))}


def promote_executive(engine, project_id):
    """Validate and promote one project; no automatic/global rollout."""
    generation_context.require_active()
    if engine.dialect.name == "postgresql":
        engine = engine.execution_options(isolation_level="REPEATABLE READ")
    with engine.begin() as connection:
        if not _lock(connection):
            raise ProjectionUnavailable("Aguarde a transação atual do consolidador.")
        current = state(connection)
        if current["state"] != "SHADOW":
            raise ProjectionUnavailable("A carga inicial ainda não foi concluída.")
        if capture_namespace.pending(connection, current['tenant_id']):
            raise ProjectionUnavailable("Existem mudanças pendentes; repetir a validação após consolidação.")
        if connection.dialect.name == "postgresql":
            connection.execute(text("SET LOCAL statement_timeout='30s'"))
            connection.execute(text("SET LOCAL max_parallel_workers_per_gather=0"))
        result = validate_executive(connection, project_id)
        if not result["matches"]:
            raise ProjectionUnavailable("Divergência entre projeção e referência; leitura não promovida.")
        if not result["complete"]:
            raise ProjectionUnavailable("Piloto exige inventários completos; não promover dados parciais/desconhecidos.")
        values = dict(tenant_id=route_owner(current), route="executive", scope_id=project_id,
                      enabled=True, verified_version=result["version"], verified_at=now())
        _upsert(connection, routes, values, ("tenant_id", "route", "scope_id"),
                ("enabled", "verified_version", "verified_at"))
        return result


def consume_if_enabled(engine, *, batch_size=200, budget_seconds=2.0, defer_pending_diagnostics=False):
    with engine.connect() as connection:
        current = state(connection)
    return consume(engine, batch_size=batch_size, budget_seconds=budget_seconds,
        defer_pending_diagnostics=defer_pending_diagnostics) if current["capture_enabled"] and current["state"] != "SUSPENDED" else {"state": current["state"], "processed": 0}


def suspend(engine, *, resume=False):
    """Stop consolidation, not capture; preserve every unconsumed change."""
    generation_context.require_active()
    with projection_transaction(engine) as connection:
        if not _lock(connection):
            raise ProjectionUnavailable("Aguarde a transação atual do consolidador.")
        current = state(connection)
        if current["state"] == "OFF":
            raise ProjectionUnavailable("Inicie a carga explicitamente antes de suspender/retomar.")
        building = connection.execute(select(bootstrap.c.entity_type).where(
            bootstrap.c.tenant_id == current["tenant_id"], bootstrap.c.enumerated.is_(False)).limit(1)).first()
        pending = connection.execute(select(changes.c.entity_id).where(
            changes.c.tenant_id == current["tenant_id"], changes.c.bootstrap.is_(True)).limit(1)).first()
        connection.execute(update(control).where(control.c.id == 1).values(
            state=("BUILDING" if building or pending else "SHADOW") if resume else "SUSPENDED", updated_at=now()))
        return state(connection)


def demote_executive(engine, project_id):
    """Explicit operational rollback; never automatically triggered by reads."""
    generation_context.require_active()
    with engine.begin() as connection:
        current = state(connection)
        connection.execute(update(routes).where(
            routes.c.tenant_id == route_owner(current), routes.c.route == "executive",
            routes.c.scope_id == project_id).values(enabled=False))
        return {"project_id": project_id, "enabled": False}
