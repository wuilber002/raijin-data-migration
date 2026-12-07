"""Explicit, locked migrations for the Raijin production control-plane schema."""

from __future__ import annotations

import hashlib

from sqlalchemy import MetaData, create_engine, inspect, text
from sqlalchemy.engine import Engine


PRODUCTION_SCHEMA_VERSION = 24
REVISION_TABLE = "raijin_schema_revisions"
MIGRATION_DESCRIPTIONS = {
    1: "Initial versioned Raijin production control-plane schema",
    2: "Add append-only production schema metadata",
    3: "Add immutable checksums to production schema revision history",
    4: "Add durable import-driven continuous pipeline items",
    5: "Store encrypted OCI diagnostic bundle PAR",
    6: "Store OCI diagnostic bundle PAR prefix",
    7: "Store S3 Intelligent-Tiering archive access status",
    8: "Store latest sanitized AWS permission report per migration project",
    9: "Add AWS connection regional profiles and persisted role configuration",
    10: "Allow discovery job modes longer than 32 characters",
    11: "Persist discovery checkpoint bytes and current prefix",
    12: "Persist targeted discovery candidate total and processing start for bounded ETA",
    13: "Count durable task failures separately from task claims",
    14: "Store object-level OCI reconciliation exceptions for current inventories",
    15: "Preserve immutable AWS permission report snapshots per validation execution",
    16: "Preserve failed import wave evidence and idempotent successor pipeline recovery",
    17: "Cache completed source inventory counts and storage-class totals for bounded console reads",
    18: "Run legacy destination routing and transfer project backfills once before API startup",
    19: "Add persistent maintenance barrier, executor acknowledgements and operation registry",
    20: "Persist scoped AWS STS authentication blocks with explicit validated administrative unlock",
    21: "Persist source wave configurations, serial pipeline admission and generation completion",
    22: "Persist manual dismissal of completed waves from restore monitoring",
    23: "Add exact-key import discovery drafts, per-key checkpoints and expiring inventory holds",
    24: "Persist missing import CSV reports, delivery evidence and explicit single-use exclusion consent",
}


class ProductionMigrationError(RuntimeError):
    pass


def current_revision(engine: Engine) -> int:
    with engine.connect() as connection:
        exists = connection.dialect.has_table(connection, REVISION_TABLE)
        if not exists:
            return 0
        value = connection.execute(text(
            f"SELECT max(version) FROM {REVISION_TABLE}"
        )).scalar_one_or_none()
        return int(value or 0)


def migration_checksum(version: int, description: str) -> str:
    """Return the stable audit digest for one append-only migration record."""
    return hashlib.sha256(f"raijin-schema-v{version}:{description}".encode("utf-8")).hexdigest()


def ensure_revision_checksums(connection) -> None:
    """Add and validate immutable migration evidence without rewriting history."""
    columns = {column["name"] for column in inspect(connection).get_columns(REVISION_TABLE)}
    if "checksum" not in columns:
        connection.execute(text(f"ALTER TABLE {REVISION_TABLE} ADD COLUMN checksum VARCHAR(64)"))
    for version, description in MIGRATION_DESCRIPTIONS.items():
        if version > PRODUCTION_SCHEMA_VERSION:
            continue
        checksum = migration_checksum(version, description)
        connection.execute(text(
            f"UPDATE {REVISION_TABLE} SET checksum = :checksum "
            "WHERE version = :version AND checksum IS NULL"
        ), {"checksum": checksum, "version": version})
    rows = connection.execute(text(
        f"SELECT version, description, checksum FROM {REVISION_TABLE} WHERE version <= :version"
    ), {"version": PRODUCTION_SCHEMA_VERSION}).mappings()
    for row in rows:
        version = int(row["version"])
        expected_description = MIGRATION_DESCRIPTIONS.get(version)
        if expected_description is None:
            continue
        if row["description"] != expected_description or row["checksum"] != migration_checksum(version, expected_description):
            raise ProductionMigrationError(f"Schema migration history checksum mismatch at revision {version}")


def migrate(engine: Engine, metadata: MetaData) -> int:
    """Install the append-only baseline under a database-wide transaction lock."""
    with engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.execute(text("SELECT pg_advisory_xact_lock(818001604)"))
        connection.execute(text(
            f"CREATE TABLE IF NOT EXISTS {REVISION_TABLE} ("
            "version INTEGER PRIMARY KEY, applied_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP, "
            "description TEXT NOT NULL)"
        ))
        revision = int(connection.execute(text(
            f"SELECT max(version) FROM {REVISION_TABLE}"
        )).scalar_one_or_none() or 0)
        if revision > PRODUCTION_SCHEMA_VERSION:
            raise ProductionMigrationError(
                f"Database revision {revision} is newer than supported revision {PRODUCTION_SCHEMA_VERSION}"
            )
        if revision == 0:
            metadata.create_all(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description) VALUES (1, :description)"
            ), {"description": MIGRATION_DESCRIPTIONS[1]})
            revision = 1
        # v2 is deliberately expansive: it introduces immutable migration
        # metadata without changing any control-plane table or application
        # read/write path. It is the first N/N+1 compatibility exercise.
        if revision < 2:
            connection.execute(text(
                "CREATE TABLE IF NOT EXISTS raijin_schema_metadata ("
                "key VARCHAR(128) PRIMARY KEY, value TEXT NOT NULL)"
            ))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description) VALUES (2, :description)"
            ), {"description": MIGRATION_DESCRIPTIONS[2]})
            revision = 2
        # v3 adds immutable audit evidence to the existing append-only
        # revision records. Older application versions ignore this new column,
        # so the migration remains safe for N/N+1 controlled rollouts.
        if revision < 3:
            ensure_revision_checksums(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (3, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[3],
                "checksum": migration_checksum(3, MIGRATION_DESCRIPTIONS[3]),
            })
            revision = 3
        # The file-import pipeline needs a durable membership list so the
        # scheduler can materialize only the accepted import objects while
        # leaving every other discovered object untouched for later work.
        if revision < 4:
            import_items = metadata.tables.get("import_pipeline_items")
            if import_items is not None:
                import_items.create(connection, checkfirst=True)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (4, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[4],
                "checksum": migration_checksum(4, MIGRATION_DESCRIPTIONS[4]),
            })
            revision = 4
        # The diagnostic-upload PAR is a bearer capability.  Keep the column
        # additive so existing installations can be upgraded without exposing
        # or rewriting any persisted operational evidence.
        if revision < 5:
            columns = ({column["name"] for column in inspect(connection).get_columns("runtime_settings")}
                       if connection.dialect.has_table(connection, "runtime_settings") else set())
            if columns and "diagnostic_par_encrypted" not in columns:
                connection.execute(text(
                    "ALTER TABLE runtime_settings ADD COLUMN diagnostic_par_encrypted TEXT"
                ))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (5, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[5],
                "checksum": migration_checksum(5, MIGRATION_DESCRIPTIONS[5]),
            })
            revision = 5
        if revision < 6:
            columns = ({column["name"] for column in inspect(connection).get_columns("runtime_settings")}
                       if connection.dialect.has_table(connection, "runtime_settings") else set())
            # Be defensive about a partially applied prior release: the v6
            # expansion must leave the complete diagnostic-PAR schema.
            if columns and "diagnostic_par_encrypted" not in columns:
                connection.execute(text(
                    "ALTER TABLE runtime_settings ADD COLUMN diagnostic_par_encrypted TEXT"
                ))
                columns.add("diagnostic_par_encrypted")
            if columns and "diagnostic_par_prefix" not in columns:
                connection.execute(text(
                    "ALTER TABLE runtime_settings ADD COLUMN diagnostic_par_prefix VARCHAR(1024)"
                ))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (6, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[6],
                "checksum": migration_checksum(6, MIGRATION_DESCRIPTIONS[6]),
            })
            revision = 6
        # ListObjectsV2 does not expose the active Intelligent-Tiering access
        # tier. This nullable, additive field stores the targeted HeadObject
        # observation used to decide whether a restore is necessary.
        if revision < 7:
            columns = ({column["name"] for column in inspect(connection).get_columns("objects")}
                       if connection.dialect.has_table(connection, "objects") else set())
            if columns and "archive_status" not in columns:
                connection.execute(text(
                    "ALTER TABLE objects ADD COLUMN archive_status VARCHAR(32)"
                ))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (7, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[7],
                "checksum": migration_checksum(7, MIGRATION_DESCRIPTIONS[7]),
            })
            revision = 7
        if revision < 8:
            connection.execute(text(
                "CREATE TABLE IF NOT EXISTS project_aws_permission_reports ("
                "project_id BIGINT PRIMARY KEY, report_json TEXT NOT NULL, "
                "generated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP, "
                "FOREIGN KEY(project_id) REFERENCES migration_projects(id))"
            ))
            connection.execute(text(
                "CREATE INDEX IF NOT EXISTS ix_project_aws_permission_reports_project_id "
                "ON project_aws_permission_reports (project_id)"
            ))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (8, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[8],
                "checksum": migration_checksum(8, MIGRATION_DESCRIPTIONS[8]),
            })
            revision = 8
        # Regional AWS configuration is additive.  Existing sources retain
        # their legacy routing until the application backfill associates them
        # with the profile matching their already persisted AWS region.
        if revision < 9:
            connection_columns = ({column["name"] for column in inspect(connection).get_columns("aws_connections")}
                                  if connection.dialect.has_table(connection, "aws_connections") else set())
            for column, sql_type in {
                "migration_role_arn": "VARCHAR(2048) NOT NULL DEFAULT ''",
                "batch_operations_role_arn": "VARCHAR(2048) NOT NULL DEFAULT ''",
            }.items():
                if connection_columns and column not in connection_columns:
                    connection.execute(text(f"ALTER TABLE aws_connections ADD COLUMN {column} {sql_type}"))
            source_columns = ({column["name"] for column in inspect(connection).get_columns("sources")}
                              if connection.dialect.has_table(connection, "sources") else set())
            if source_columns and "aws_connection_region_id" not in source_columns:
                connection.execute(text("ALTER TABLE sources ADD COLUMN aws_connection_region_id BIGINT"))
            regional_profiles = metadata.tables.get("aws_connection_regions")
            if regional_profiles is not None:
                regional_profiles.create(connection, checkfirst=True)
                connection.execute(text(
                    "CREATE INDEX IF NOT EXISTS ix_aws_connection_regions_connection_region "
                    "ON aws_connection_regions (aws_connection_id, aws_region)"
                ))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (9, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[9],
                "checksum": migration_checksum(9, MIGRATION_DESCRIPTIONS[9]),
            })
            revision = 9
        # The Intelligent-Tiering HeadObject probe uses a 33-character mode.
        # Widen the existing PostgreSQL columns before the first job is queued.
        if revision < 10:
            if connection.dialect.name == "postgresql":
                for table_name, column_name in (
                    ("discovery_jobs", "mode"),
                    ("sources", "last_discovery_mode"),
                ):
                    if (connection.dialect.has_table(connection, table_name)
                            and column_name in {column["name"] for column in inspect(connection).get_columns(table_name)}):
                        connection.execute(text(
                            f"ALTER TABLE {table_name} ALTER COLUMN {column_name} TYPE VARCHAR(64)"
                        ))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (10, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[10],
                "checksum": migration_checksum(10, MIGRATION_DESCRIPTIONS[10]),
            })
            revision = 10
        if revision < 11:
            columns = ({column["name"] for column in inspect(connection).get_columns("discovery_jobs")}
                       if connection.dialect.has_table(connection, "discovery_jobs") else set())
            for column, sql_type in {
                "checkpoint_bytes_observed": "BIGINT NOT NULL DEFAULT 0",
                "checkpoint_prefix": "VARCHAR(1024)",
            }.items():
                if columns and column not in columns:
                    connection.execute(text(f"ALTER TABLE discovery_jobs ADD COLUMN {column} {sql_type}"))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (11, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[11],
                "checksum": migration_checksum(11, MIGRATION_DESCRIPTIONS[11]),
            })
            revision = 11
        if revision < 12:
            columns = ({column["name"] for column in inspect(connection).get_columns("discovery_jobs")}
                       if connection.dialect.has_table(connection, "discovery_jobs") else set())
            for column, sql_type in {
                "checkpoint_target_objects": "BIGINT",
                "processing_started_at": "TIMESTAMP WITH TIME ZONE",
            }.items():
                if columns and column not in columns:
                    connection.execute(text(f"ALTER TABLE discovery_jobs ADD COLUMN {column} {sql_type}"))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (12, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[12],
                "checksum": migration_checksum(12, MIGRATION_DESCRIPTIONS[12]),
            })
            revision = 12
        if revision < 13:
            if connection.dialect.has_table(connection, "tasks"):
                columns = {column["name"] for column in inspect(connection).get_columns("tasks")}
                if "failure_count" not in columns:
                    connection.execute(text(
                        "ALTER TABLE tasks ADD COLUMN failure_count INTEGER NOT NULL DEFAULT 0"
                    ))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (13, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[13],
                "checksum": migration_checksum(13, MIGRATION_DESCRIPTIONS[13]),
            })
            revision = 13
        if revision < 14:
            if connection.dialect.has_table(connection, "sources"):
                columns = {column["name"] for column in inspect(connection).get_columns("sources")}
                if "destination_observation_at" not in columns:
                    connection.execute(text(
                        "ALTER TABLE sources ADD COLUMN destination_observation_at TIMESTAMP WITH TIME ZONE"
                    ))
            findings = metadata.tables.get("destination_validation_findings")
            if findings is not None:
                findings.create(connection, checkfirst=True)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (14, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[14],
                "checksum": migration_checksum(14, MIGRATION_DESCRIPTIONS[14]),
            })
            revision = 14
        if revision < 15:
            runs = metadata.tables.get("project_aws_permission_report_runs")
            if runs is not None:
                runs.create(connection, checkfirst=True)
                if connection.dialect.has_table(connection, "project_aws_permission_reports"):
                    connection.execute(text(
                        "INSERT INTO project_aws_permission_report_runs (project_id, report_json, generated_at) "
                        "SELECT project_id, report_json, generated_at FROM project_aws_permission_reports"
                    ))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (15, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[15],
                "checksum": migration_checksum(15, MIGRATION_DESCRIPTIONS[15]),
            })
            revision = 15
        if revision < 16:
            for table_name in ("pipeline_recoveries", "wave_recovery_snapshots"):
                table = metadata.tables.get(table_name)
                if table is not None:
                    table.create(connection, checkfirst=True)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (16, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[16],
                "checksum": migration_checksum(16, MIGRATION_DESCRIPTIONS[16]),
            })
            revision = 16
        if revision < 17:
            if connection.dialect.has_table(connection, "sources"):
                existing = {column["name"] for column in inspect(connection).get_columns("sources")}
                for column, sql_type in {
                    "discovery_inventory_objects": "BIGINT",
                    "discovery_storage_classes_json": "TEXT",
                }.items():
                    if column not in existing:
                        connection.execute(text(f"ALTER TABLE sources ADD COLUMN {column} {sql_type}"))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) "
                "VALUES (17, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[17],
                "checksum": migration_checksum(17, MIGRATION_DESCRIPTIONS[17]),
            })
            revision = 17
        if revision < 18:
            # These data repairs used to scan the largest runtime tables on
            # every API boot, exceeding its health deadline on cold storage.
            # The explicit migrator runs before that deadline starts and the
            # revision is committed atomically with the repairs.
            if connection.dialect.has_table(connection, "objects"):
                columns = {column["name"] for column in inspect(connection).get_columns("objects")}
                if "object_key" in columns:
                    if "destination_object_key" not in columns:
                        connection.execute(text(
                            "ALTER TABLE objects ADD COLUMN destination_object_key VARCHAR(2048) NOT NULL DEFAULT ''"
                        ))
                    connection.execute(text(
                        "UPDATE objects SET destination_object_key = object_key "
                        "WHERE destination_object_key IS NULL OR destination_object_key = ''"
                    ))
            if (connection.dialect.has_table(connection, "sources")
                    and connection.dialect.has_table(connection, "transfer_queue_items")):
                source_columns = {column["name"] for column in inspect(connection).get_columns("sources")}
                lane_columns = {column["name"] for column in inspect(connection).get_columns("transfer_queue_items")}
                if "source_id" in lane_columns:
                    if "migration_project_id" not in source_columns:
                        connection.execute(text("ALTER TABLE sources ADD COLUMN migration_project_id BIGINT"))
                    if "project_id" not in lane_columns:
                        connection.execute(text("ALTER TABLE transfer_queue_items ADD COLUMN project_id BIGINT"))
                    connection.execute(text("""
                        UPDATE transfer_queue_items
                        SET project_id = (
                            SELECT migration_project_id FROM sources
                            WHERE sources.id = transfer_queue_items.source_id
                        )
                        WHERE project_id IS NULL AND EXISTS (
                            SELECT 1 FROM sources
                            WHERE sources.id = transfer_queue_items.source_id
                              AND sources.migration_project_id IS NOT NULL
                        )
                    """))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) "
                "VALUES (18, :description, :checksum)"
            ), {
                "description": MIGRATION_DESCRIPTIONS[18],
                "checksum": migration_checksum(18, MIGRATION_DESCRIPTIONS[18]),
            })
            revision = 18
        if revision < 19:
            from app.maintenance import metadata as maintenance_metadata
            maintenance_metadata.create_all(connection)
            connection.execute(text(
                "INSERT INTO maintenance_control (id, active, generation, state, updated_at) "
                "VALUES (1, false, 0, 'NORMAL', CURRENT_TIMESTAMP) ON CONFLICT (id) DO NOTHING"
            ))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (19, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[19], "checksum": migration_checksum(19, MIGRATION_DESCRIPTIONS[19])})
            revision = 19
        if revision < 20:
            from app.aws_auth_blocker import metadata as aws_auth_block_metadata
            aws_auth_block_metadata.create_all(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (20, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[20], 'checksum': migration_checksum(20, MIGRATION_DESCRIPTIONS[20])})
            revision = 20
        if revision < 21:
            migrate_wave_configurations(connection, metadata)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (21, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[21], "checksum": migration_checksum(21, MIGRATION_DESCRIPTIONS[21])})
            revision = 21
        if revision < 22:
            if connection.dialect.has_table(connection, "waves"):
                columns = {column["name"] for column in inspect(connection).get_columns("waves")}
                if "restore_monitor_dismissed_at" not in columns:
                    connection.execute(text("ALTER TABLE waves ADD COLUMN restore_monitor_dismissed_at TIMESTAMP WITH TIME ZONE"))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (22, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[22], "checksum": migration_checksum(22, MIGRATION_DESCRIPTIONS[22])})
            revision = 22
        if revision < 23:
            from app.import_discovery import metadata as import_discovery_metadata
            import_discovery_metadata.create_all(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (23, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[23], 'checksum': migration_checksum(23,MIGRATION_DESCRIPTIONS[23])})
            revision=23
        if revision < 24:
            from app.import_missing_reports import metadata as missing_reports_metadata
            missing_reports_metadata.create_all(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (24, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[24], 'checksum': migration_checksum(24,MIGRATION_DESCRIPTIONS[24])})
            revision = 24
        if revision >= 3:
            ensure_revision_checksums(connection)
        if revision != PRODUCTION_SCHEMA_VERSION:
            raise ProductionMigrationError(f"No migration path from revision {revision}")
    return revision


def migrate_wave_configurations(connection, metadata):
    """Upgrade control-plane metadata only, without reading discovery objects."""
    import json
    from sqlalchemy import insert, select, update
    names = ("wave_creation_configurations", "dynamic_pipeline_runs", "waves")
    # Migration contract tests also exercise intentionally partial metadata.
    if any(name not in metadata.tables for name in names) or any(
        not connection.dialect.has_table(connection, name) for name in ("sources", "dynamic_pipeline_runs", "waves")
    ):
        return
    configurations, runs, waves = (metadata.tables[name] for name in names)
    configurations.create(connection, checkfirst=True)
    for table_name, column, sql_type in (
        ("dynamic_pipeline_runs", "generation_completed_at", "TIMESTAMP WITH TIME ZONE"),
        ("dynamic_pipeline_runs", "queue_position", "BIGINT NOT NULL DEFAULT 0"),
        ("waves", "creation_configuration_id", "BIGINT REFERENCES wave_creation_configurations(id)"),
    ):
        columns = {item["name"] for item in inspect(connection).get_columns(table_name)}
        if column not in columns:
            connection.execute(text(f"ALTER TABLE {table_name} ADD COLUMN {column} {sql_type}"))
    for index in waves.indexes:
        if index.name == "ix_waves_creation_configuration_id":
            index.create(connection, checkfirst=True)
    # Never fabricate an unrecorded automatic batch grouping in legacy data.
    for run in connection.execute(select(runs)).mappings():
        config_id = connection.execute(insert(configurations).values(
            source_id=run["source_id"], pipeline_run_id=run["id"],
            mode=("import-pipeline" if run["planner_version"] == "v5-import-list" else
                  "dynamic" if run["scheduled_restores"] else "legacy"),
            parameters_json="{}", size_unit="TB", revision=1, legacy=True,
            activated_at=run["created_at"], created_at=run["created_at"], updated_at=run["created_at"],
        ).returning(configurations.c.id)).scalar_one()
        connection.execute(update(waves).where(waves.c.pipeline_run_id == run["id"]).values(
            creation_configuration_id=config_id))
    for wave in connection.execute(select(waves).where(waves.c.pipeline_run_id.is_(None))).mappings():
        parameters = {key: wave[key] for key in (
            "name", "max_bytes", "restore_days", "restore_tier", "transfer_release_policy", "planner_mode")}
        config_id = connection.execute(insert(configurations).values(
            source_id=wave["source_id"], mode="legacy", parameters_json=json.dumps(parameters),
            size_unit="TB", revision=1, legacy=True, activated_at=wave["created_at"],
            created_at=wave["created_at"], updated_at=wave["created_at"],
        ).returning(configurations.c.id)).scalar_one()
        connection.execute(update(waves).where(waves.c.id == wave["id"]).values(creation_configuration_id=config_id))


def migrate_url(database_url: str, metadata: MetaData) -> int:
    engine = create_engine(database_url, pool_pre_ping=True)
    try:
        return migrate(engine, metadata)
    finally:
        engine.dispose()
