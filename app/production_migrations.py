"""Explicit, locked migrations for the Raijin production control-plane schema."""

from __future__ import annotations

import hashlib

from sqlalchemy import MetaData, create_engine, inspect, select, text
from sqlalchemy.engine import Engine


PRODUCTION_SCHEMA_VERSION = 181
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
    23: "Add bounded last-complete inventory membership and separate live partial projection",
    24: "Add indexed console facts, bounded timing refresh and shared navigation read panels",
    25: "Capture transfer lane interval changes for incremental source reports",
    26: "Add explicit console pilot cohorts and indexed scoped bootstrap checkpoints",
    27: "Add incremental audit progress evidence and captured completion event identities",
    28: "Add derived console queue positions and bounded transfer panel inputs",
    29: "Track wave membership changes before publishing exact console denominators",
    30: "Consolidate current task failures and lease deadlines for persisted operational alerts",
    31: "Maintain compensated object activity windows and sparse expiry clocks for console metrics",
    32: "Publish operational dashboard counters from persisted activity windows and task rollups",
    33: "Consolidate recent failure events with bounded durable task-recovery re-evaluation",
    34: "Publish observability and restore expiry risks from persisted forecast inputs and due clocks",
    35: "Capture anonymous console security windows, active sessions and compensated lockout thresholds",
    36: "Separate stable producer inbox ownership from replaceable console generation namespaces",
    37: "Retain transactional copy receipts and bounded per-source transfer completion evidence",
    38: "Prepare durable replacement generation mirroring and retained inventory membership pins",
    39: "Add bounded projection cleanup, cancellation and stable logical rollout flag ownership",
    40: "Capture durable generation validation invalidations and preserve versioned cleanup cursors",
    41: "Add versioned cost quantities, reversible restore clocks and bounded derived cleanup",
    42: "Capture versioned financial input invalidations without inventory backfill",
    43: "Publish wave cost snapshots with bounded invalidations, provenance and refresh clocks",
    44: "Freeze bounded parent cost inputs before concurrent quantity changes",
    45: "Preserve reversible wave policy and owner snapshots for parent cost frames",
    46: "Add opt-in scoped financial document jobs, manifests and bounded retirement",
    47: "Add durable same-point financial comparison reservations and pins",
    48: "Add bounded original-inventory financial reference checkpoints and input revisions",
    49: "Request bounded metadata-ledger upgrade for compensable report counters",
    50: "Add opt-in bounded report vector generations over the applied ledger",
    51: "Install inactive bounded Batch result indexes and versioned namespace cleanup",
    52: "Persist opt-in physical Batch capture and bounded orphan reference recovery checkpoints",
    53: "Request bounded Batch counter scope upgrade without rewriting applied history at startup",
    54: "Install bounded exact Batch generation comparison invalidations and versioned cleanup",
    55: "Request bounded metadata replay for sparse wave report timeline selectors",
    56: "Install attempt-local Batch pagination revisions and versioned namespace cleanup",
    57: "Add bounded applied wave report metadata pages and request four metadata ledger replays",
    58: "Install collection-local report history revisions and versioned namespace cleanup",
    59: "Add generation-bound wave object sample membership without startup inventory enumeration",
    60: "Persist bounded historical Batch diagnoses through admitted Root work and derived invalidations",
    61: "Capture immutable recovery fragments and budget their namespaced Root span indexes",
    62: "Track failed transfer evidence revisions and store resource-admitted immutable canonical fragments",
    63: "Build restartable pinned failure sample groups within the admitted Root budget",
    64: "Freeze bounded current wave report frames atomically with immutable failure sample generations",
    65: "Extend finite exact-key generation validation to report metadata histories",
    66: "Validate complete recovery index node keys before switching console generations",
    67: "Track complete report proofs and durably reset them after signing or capture policy repair",
    68: "Index source-owned completion geometry without report Texts and track its bounded replay",
    69: "Track exact finite replay receipts without waiting for unrelated transfer traffic",
    70: "Freeze source-owned temporal frames with bounded before-image capture and immutable time seeks",
    71: "Freeze source completion scalar contexts and bounded point dependencies in the Root transaction",
    72: "Persist bounded source object and per-wave restore folds without activating completion readers",
    73: "Index exact reverse queue dependencies and persist bounded idle classification prefixes",
    74: "Persist resumable immutable source throughput series without activating public readers",
    75: "Track decision text revisions and admit immutable full completion text artifacts without reader rollout",
    76: "Persist bounded resumable completion curves with frozen full-text references without activating readers",
    77: "Track direct-owner lifetime lease recovery counts with explicit receipted replay and no reader activation",
    78: "Persist sealed final source completion documents without enabling public readers or automatic work",
    79: "Persist explicit source completion Root jobs and admitted sampled text preparation without public rollout",
    80: "Retire superseded private source points in paid Root pages without deleting canonical texts or operational data",
    81: "Persist explicit source completion subscriptions and bounded relevant dependency invalidation without reader activation",
    82: "Persist opt-in paged original source reference capture and independent counters without reader approval",
    83: "Install inactive original capture metadata and indexed retired closure cleanup without operational hooks or enrollment",
    84: "Install immutable reverse input manifests and extend bounded source and namespace retention without recapturing legacy points",
    85: "Install inactive historical source input replay receipts and protected bounded candidate cleanup without reader activation",
    86: "Track source publication policy and schedule bounded historical generation comparisons without changing reader flags",
    87: "Install inactive throughput-only frozen source inputs and explicit series input protocols without reader activation",
    88: "Install explicit paid whole-source throughput subscriptions and shared frozen resolution inputs without public rollout",
    89: "Certify complete frozen throughput inputs in bounded pages and preserve legacy seal and retirement contracts without reader activation",
    90: "Install inactive paid historical throughput matrix pairs with exact source holds and bounded namespace cleanup without reader activation",
    91: "Track and schedule scoped historical throughput validation with bounded proof resets and metadata-only cutover fences",
    92: "Bind throughput parent metadata and bodies to Root signatures without reader enrollment or native comparison approval",
    93: "Install bounded original-journal throughput matrix comparisons and derived invalidation guards without reader enrollment or native capture activation",
    94: "Index sequential source pipeline metadata heads without changing admission or enrolling readers",
    95: "Install inactive generated export job journals and committed part intents without input admission or runtime enrollment",
    96: "Install inactive job-owned export input frames, fragments and indexes without copying published data or enrolling producers",
    97: "Install empty export resource quotas and fair work reservations without configuring runtime, admitting jobs or releasing physical storage",
    98: "Install empty export retirement and download pin journals and harden only the known input delete guard without configuring storage or deleting data",
    99: "Install guarded incremental source report export inputs and request bounded source wave metadata replay without admitting jobs or activating exports",
    100: "Prepare bounded per-wave source report publication and replay small planning metadata without reading inventories or enrolling readers",
    101: "Converge canonical main22 and known private projection history with bounded queue and paged restore monitor publication, preserving receipts and reader flags",
    102: "Replay bounded task and event navigation receipts for lifecycle-ordered five-wave monitoring without domain scans or reader promotion",
    103: "Install inactive native detailed CSV attempt journals and mandatory deployment receipt without enrollment, resource changes or reader promotion",
    104: "Request bounded wave metadata replay for compensable pipeline counts and paid per-wave history inputs without reader activation",
    105: "Install run-owned pipeline time edges, bounded dirty guards and namespace retirement without reader activation",
    106: "Install Root-owned sparse observability navigation and bounded visibility replay without reader activation",
    107: "Index anonymous session repair readiness and request bounded session navigation metadata replay",
    108: "Converge canonical main23 exact-key import discovery and private projection history without changing receipts or reader flags",
    109: "Add empty resumable inventory statistics receipts without scanning original inventories",
    110: "Request bounded applied object replay for exact private flight-board wave timing points",
    111: "Request independent bounded attempt metadata replay for exact private flight-board retry boundaries",
    112: "Install empty sparse positive lane selection and independent bounded segment replay without reader activation",
    113: "Install inactive coherent observed flight lane builds and replay only segment expiry metadata without reader activation",
    114: "Install empty frozen ready queue frames and independent bounded queue metadata replay without capacity fallback or reader activation",
    115: "Install inactive exact frozen source lane calibration without runtime project fallback or reader activation",
    116: "Install sparse applied capacity inputs and independent runtime metadata capture without resetting inventory or panel progress",
    117: "Install inactive same-point source idle companion reusing frozen journals without inventory replay or reader activation",
    118: "Converge canonical main24 missing import consent with known private projection history without rewriting receipts or enabling readers",
    119: "Persist bounded manual executive CSV jobs and PostgreSQL artifacts without scheduling, cloud calls or reader activation",
    120: "Configure automatic executive summary preparation and minimum CSV lifetime without inventory backfill during migration",
    121: "Add disabled executive cron and encrypted PAR publication metadata with bounded project work and stable object names",
    122: "Adopt ten-minute executive CSV lifetime only for the original system policy while preserving administrator settings",
    123: "Add bounded named multi-project executive CSV configurations, cron schedules and encrypted PAR destinations",
    124: "Install empty resumable Sei restore preparation receipts without scanning inventories or submitting AWS jobs",
    125: "Install empty versioned AWS region catalog without contacting AWS or changing sources",
    126: "Install empty OCI PostgreSQL backup configuration",
    127: "Install expiring AWS regional route health observations",
    128: "Install durable isolated AWS permission probe jobs",
    129: "Add optional Raiju dispatcher timing control",
    130: "Install inactive private timeline storage and disabled drain policy",
    131: "Replay bounded scalar flight-board DTO inputs without object inventory scans or reader activation",
    132: "Install empty resumable private flight-board DTO pages without reader activation",
    133: "Install empty resumable private flight-board DTO verification without reader activation",
    134: "Replay bounded restore-governance scalar inputs for the private flight-board DTO",
    135: "Install resumable exact source backlog totals without public reader activation",
    136: "Replay bounded wave ownership for exact private restore governance without reader activation",
    137: "Rebuild private flight DTOs with exact restore governance without reader activation",
    138: "Replay bounded flight-board scope membership without reader activation",
    139: "Install empty exact flight-board scope owners without scheduler or reader activation",
    140: "Install empty private flight-board comparison receipts without scheduler or reader activation",
    141: "Install frozen private flight-board scope labels without scheduler or reader activation",
    142: "Install protected private flight-board publication pointers without scheduler or reader activation",
    143: "Install native task and restore-attempt closure namespace without scheduler or reader activation",
    144: "Persist bounded last explicit cloud validation evidence without probing or enabling console readers",
    145: "Install board closure anchor storage without enabling hooks or readers",
    146: "Install private frozen capacity journals without replay or reader activation",
    147: "Add private flight point retirement and immutable read leases without activating readers",
    148: "Install private sparse live capacity inputs without starting replay or activating readers",
    149: "Install private automatic source capacity bases without reader activation",
    150: "Install private hierarchical capacity without reader activation",
    151: "Configure the active wave limit for the Queue timeline",
    152: "Refresh active transfer lane tier contributions in bounded pages",
    153: "Index pending and expiring restore cells for bounded lane observations",
    154: "Freeze explicit pipeline priorities on newly materialized waves",
    155: "Isolate incremental prefix discovery batches and staged S3 observations",
    156: "Persist incremental first-list scope and configuration summaries",
    157: "Record Express scheduling holds and reservations by wave",
    158: "Index incremental run ownership across successive discoveries",
    159: "Index incremental batch membership for active Express projections",
    160: "Store one durable Express multipart window reservation without enabling dispatch",
    161: "Store Express multipart upload identity and final commit evidence",
    162: "Store the physical lane retry and resume preference turn",
    163: "Persist one bounded global transfer planning rate for the Queue",
    164: "Install bounded executive copy estimate and calibration points",
    165: "Persist tracing evidence for reserved Express multipart part requests",
    166: "Persist independent S3 restore observations for incomplete Batch receipts",
    167: "Persist bounded Batch recheck points and single-object restore approvals",
    168: "Keep Raiju host capacity independent of current queue demand",
    169: "Bind Express commit recovery to the dispatched source revision and route",
    170: "Store a revocable single-file Express preparation grant",
    171: "Fence Express dispatch by revision, boot and maintenance generation",
    172: "Freeze one verified Express file for separate UI dispatch approval",
    173: "Reserve continuous P0 imports and track one global wave without seeding authority",
    174: "Persist compact operational statistics for source wave pages",
    175: "Persist rolling Raiju display samples separately from independent control windows",
    176: "Queue uncached configuration totals for background calculation",
    177: "Persist bounded P0 monitoring snapshots independently of transfer authority",
    178: "Retire single-file pilot grants without changing continuous P0 or delivery evidence",
    179: "Opt-in recurring P0 discovery schedules and isolated cycle checkpoints",
    180: "Audited P0 configuration revisions at safe wave boundaries",
    181: "Fence recurring discovery changes until the final authorized checkpoint",
}

# The exact pre-main22 feature receipt was published only on the development
# branch. Preserve it when upgrading those databases; never rewrite it to look
# like main's unrelated revision22. Canonical main23 is also recognized below;
# only these known lineages are accepted, without rewriting either receipt.
LEGACY_FEATURE_22_DESCRIPTION = "Add opt-in incremental console projections, coalesced transactional outbox and resumable bootstrap"
MAIN_23_DESCRIPTION = "Add exact-key import discovery drafts, per-key checkpoints and expiring inventory holds"
MAIN_24_DESCRIPTION = "Persist missing import CSV reports, delivery evidence and explicit single-use exclusion consent"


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


def _history_description(version, description):
    expected = MIGRATION_DESCRIPTIONS.get(version)
    if version == 22 and description == LEGACY_FEATURE_22_DESCRIPTION:
        return description
    if version == 23 and description == MAIN_23_DESCRIPTION:
        return description
    if version == 24 and description == MAIN_24_DESCRIPTION:
        return description
    return expected


def validate_existing_revision_history(connection) -> None:
    """Read-only preflight before DDL, including SQLite's legacy DDL mode.

    NULL/missing legacy checksums may still be populated by the existing v3
    normalization. A known non-NULL checksum or description must already match;
    discovering a fork at the END is too late on nontransactional DDL engines.
    """
    columns={column['name'] for column in inspect(connection).get_columns(REVISION_TABLE)}
    checksum='substr(checksum,1,65)' if 'checksum' in columns else 'NULL'
    rows=connection.execute(text(f'SELECT version,substr(description,1,8193) AS description,'
        f'{checksum} AS checksum FROM {REVISION_TABLE} WHERE version<=:latest'),
        {'latest':PRODUCTION_SCHEMA_VERSION}).mappings()
    lineage={}
    for row in rows:
        version=int(row['version']);description=_history_description(version,row['description'])
        if (description is None or row['description']!=description or row['checksum'] is not None
                and row['checksum']!=migration_checksum(version,description)):
            raise ProductionMigrationError(f'Schema migration history checksum mismatch at revision {version}')
        lineage[version]=description
    if lineage.get(23)==MAIN_23_DESCRIPTION and lineage.get(22)!=MIGRATION_DESCRIPTIONS[22]:
        raise ProductionMigrationError('Canonical main23 requires its canonical main22 receipt; mixed history was not adopted')
    if lineage.get(24)==MAIN_24_DESCRIPTION and lineage.get(23)!=MAIN_23_DESCRIPTION:
        raise ProductionMigrationError('Canonical main24 requires its canonical main23 receipt; mixed history was not adopted')
    if 147 in lineage and lineage.get(146) != MIGRATION_DESCRIPTIONS[146]:
        raise ProductionMigrationError('Flight retirement revision147 requires its revision146 receipt')
    if 148 in lineage and lineage.get(147) != MIGRATION_DESCRIPTIONS[147]:
        raise ProductionMigrationError('Live capacity revision148 requires its revision147 receipt')
    if 149 in lineage and lineage.get(148) != MIGRATION_DESCRIPTIONS[148]:
        raise ProductionMigrationError('Source basis revision149 requires its revision148 receipt')
    if 150 in lineage and lineage.get(149) != MIGRATION_DESCRIPTIONS[149]:
        raise ProductionMigrationError('Hierarchy revision150 requires its revision149 receipt')
    if 151 in lineage and lineage.get(150) != MIGRATION_DESCRIPTIONS[150]:
        raise ProductionMigrationError('Queue timeline revision151 requires its revision150 receipt')
    if 152 in lineage and lineage.get(151) != MIGRATION_DESCRIPTIONS[151]:
        raise ProductionMigrationError('Lane tiers revision152 requires its revision151 receipt')
    if 153 in lineage and lineage.get(152) != MIGRATION_DESCRIPTIONS[152]:
        raise ProductionMigrationError('Restore cells revision153 requires its revision152 receipt')
    if 159 in lineage and lineage.get(158) != MIGRATION_DESCRIPTIONS[158]:
        raise ProductionMigrationError('Batch membership revision159 requires its revision158 receipt')
    if 160 in lineage and lineage.get(159) != MIGRATION_DESCRIPTIONS[159]:
        raise ProductionMigrationError('Express reservations revision160 requires its revision159 receipt')
    if 158 in lineage and lineage.get(157) != MIGRATION_DESCRIPTIONS[157]:
        raise ProductionMigrationError('Incremental ownership revision158 requires its revision157 receipt')
    if 157 in lineage and lineage.get(156) != MIGRATION_DESCRIPTIONS[156]:
        raise ProductionMigrationError('Express decisions revision157 requires its revision156 receipt')
    if 156 in lineage and lineage.get(155) != MIGRATION_DESCRIPTIONS[155]:
        raise ProductionMigrationError('Incremental summaries revision156 requires its revision155 receipt')
    if 155 in lineage and lineage.get(154) != MIGRATION_DESCRIPTIONS[154]:
        raise ProductionMigrationError('Incremental discovery revision155 requires its revision154 receipt')
    if 154 in lineage and lineage.get(153) != MIGRATION_DESCRIPTIONS[153]:
        raise ProductionMigrationError('Wave priority revision154 requires its revision153 receipt')


def ensure_revision_checksums(connection) -> None:
    """Add and validate immutable migration evidence without rewriting history."""
    columns = {column["name"] for column in inspect(connection).get_columns(REVISION_TABLE)}
    if "checksum" not in columns:
        connection.execute(text(f"ALTER TABLE {REVISION_TABLE} ADD COLUMN checksum VARCHAR(64)"))
    # Validate BEFORE normalizing NULL legacy checksums. Each known lineage
    # hashes its OWN unchanged description; no UPDATE of descriptions or of a
    # non-NULL checksum is permitted, even at the collision revision.
    validate_existing_revision_history(connection)
    rows = list(connection.execute(text(
        f"SELECT version,description FROM {REVISION_TABLE} WHERE version <= :latest AND checksum IS NULL"
    ), {"latest": PRODUCTION_SCHEMA_VERSION}).mappings())
    for row in rows:
        version, description = row['version'], row['description']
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
        expected_description = _history_description(version,row['description'])
        if expected_description is None:
            continue
        if row["description"] != expected_description or row["checksum"] != migration_checksum(version, expected_description):
            raise ProductionMigrationError(f"Schema migration history checksum mismatch at revision {version}")


def migrate(engine: Engine, metadata: MetaData) -> int:
    """Install the append-only baseline under a database-wide transaction lock."""
    with engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.execute(text("SELECT pg_advisory_xact_lock(818001604)"))
        if not inspect(connection).has_table(REVISION_TABLE):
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
        validate_existing_revision_history(connection)
        from app import console_flight_board_inputs
        try:
            console_flight_board_inputs.preflight(connection,mandatory=revision>=110,attempts_mandatory=revision>=111,
                lane_mandatory=revision>=112,queue_mandatory=revision>=114)
        except ValueError:
            raise ProductionMigrationError('Flight board replay schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_lane_inputs
        try:
            console_flight_lane_inputs.preflight(connection, mandatory=revision>=112)
        except ValueError:
            raise ProductionMigrationError('Positive lane selector schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_lane_builds
        try:
            console_flight_lane_builds.preflight(connection,mandatory=revision>=113)
        except ValueError:
            raise ProductionMigrationError('Coherent flight lane schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_queue_frames
        try:
            console_flight_queue_frames.preflight(connection,mandatory=revision>=114)
        except ValueError:
            raise ProductionMigrationError('Frozen flight queue schema is absent or incompatible; no repair was attempted') from None
        from app import discovery_statistics
        from app import console_flight_source_capacity
        try:
            console_flight_source_capacity.preflight(connection,mandatory=revision>=115)
        except ValueError:
            raise ProductionMigrationError('Source flight capacity schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_capacity_inputs
        try:
            console_flight_capacity_inputs.preflight(connection,mandatory=revision>=116)
        except ValueError:
            raise ProductionMigrationError('Flight capacity input schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_idle_builds
        try:
            console_flight_idle_builds.preflight(connection,mandatory=revision>=117)
        except ValueError:
            raise ProductionMigrationError('Flight idle schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_private_dto_builds
        try:
            console_flight_private_dto_builds.preflight(
                connection, mandatory=revision>=132)
        except ValueError:
            raise ProductionMigrationError(
                'Private flight DTO schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_private_dto_verifications
        try:
            console_flight_private_dto_verifications.preflight(
                connection, mandatory=revision>=133)
        except ValueError:
            raise ProductionMigrationError(
                'Private flight DTO verification schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_backlog_totals
        try:
            console_flight_backlog_totals.preflight(
                connection, mandatory=revision>=135)
        except ValueError:
            raise ProductionMigrationError(
                'Flight backlog total schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_run_waves
        try:
            console_flight_run_waves.preflight(
                connection, mandatory=revision>=136)
        except ValueError:
            raise ProductionMigrationError(
                'Flight run ownership schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_scope_waves
        try:
            console_flight_scope_waves.preflight(
                connection, mandatory=revision>=138)
        except ValueError:
            raise ProductionMigrationError(
                'Flight scope schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_scope_builds
        try:
            console_flight_scope_builds.preflight(
                connection, mandatory=revision>=139)
        except ValueError:
            raise ProductionMigrationError(
                'Flight scope owner storage is absent or incompatible; no repair was attempted') from None
        from app import console_flight_private_comparisons
        try:
            console_flight_private_comparisons.preflight(
                connection, mandatory=revision>=140)
        except ValueError:
            raise ProductionMigrationError(
                'Private flight comparison storage is absent or incompatible; no repair was attempted') from None
        from app import console_flight_scope_labels
        try:
            console_flight_scope_labels.preflight(
                connection, mandatory=revision>=141)
        except ValueError:
            raise ProductionMigrationError(
                'Flight scope label storage is absent or incompatible; no repair was attempted') from None
        from app import console_flight_private_publications
        try:
            console_flight_private_publications.preflight(
                connection, mandatory=revision>=142)
        except ValueError:
            raise ProductionMigrationError(
                'Private flight publication storage is absent or incompatible; no repair was attempted') from None
        from app import console_source_raw_closure
        try:
            console_source_raw_closure.preflight(
                connection, mandatory=revision>=143)
        except ValueError:
            raise ProductionMigrationError(
                'Raw closure v2 storage is absent or incompatible; no repair was attempted') from None
        from app import console_validation_evidence
        try:
            console_validation_evidence.preflight(connection, mandatory=revision >= 144)
        except ValueError:
            raise ProductionMigrationError(
                'Validation evidence schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_board_epoch
        try:
            console_flight_board_epoch.preflight_anchor_storage(connection, mandatory=revision >= 145)
        except ValueError:
            raise ProductionMigrationError(
                'Board anchor schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_capacity_hierarchy as capacity_hierarchy
        try:
            present = capacity_hierarchy.preflight(connection, mandatory=revision >= 150)
            if present and revision < 150 and any(
                    connection.execute(select(table).limit(1)).first() is not None
                    for table in capacity_hierarchy.metadata.sorted_tables):
                raise ValueError('Unreceipted capacity_hierarchy data')
        except ValueError:
            raise ProductionMigrationError(
                'Private hierarchy schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_capacity_basis as capacity_basis
        try:
            present = capacity_basis.preflight(connection, mandatory=revision >= 149)
            if present and revision < 149 and any(
                    connection.execute(select(table).limit(1)).first() is not None
                    for table in capacity_basis.metadata.sorted_tables):
                raise ValueError('Unreceipted capacity_basis data')
        except ValueError:
            raise ProductionMigrationError(
                'Private capacity basis schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_live_inputs as live_inputs
        try:
            present = live_inputs.preflight(connection, mandatory=revision >= 148)
            if present and revision < 148 and any(
                    connection.execute(select(table).limit(1)).first() is not None
                    for table in live_inputs.metadata.sorted_tables):
                raise ValueError('Unreceipted live_inputs data')
        except ValueError:
            raise ProductionMigrationError(
                'Private live capacity schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_retention as retention
        try:
            present = retention.preflight(connection, mandatory=revision >= 147)
            if present and revision < 147 and any(
                    connection.execute(select(table).limit(1)).first() is not None
                    for table in retention.metadata.sorted_tables):
                raise ValueError('Unreceipted retention data')
        except ValueError:
            raise ProductionMigrationError(
                'Private flight retirement schema is absent or incompatible; no repair was attempted') from None
        from app import console_flight_capacity_builds as capacity
        try:
            present = capacity.preflight(connection, mandatory=revision >= 146)
            if present and revision < 146 and any(
                    connection.execute(select(table).limit(1)).first() is not None
                    for table in capacity.metadata.sorted_tables):
                raise ValueError('Unreceipted capacity rows')
        except ValueError:
            raise ProductionMigrationError(
                'Frozen capacity schema is absent or incompatible; no repair was attempted') from None
        try:
            discovery_statistics.preflight(connection, mandatory=revision >= 109)
        except ValueError:
            raise ProductionMigrationError('Discovery statistics schema is absent or incompatible; no repair was attempted') from None
        from app import import_discovery
        main23_receipt=connection.scalar(text(f'SELECT description FROM {REVISION_TABLE} WHERE version=23'))==MAIN_23_DESCRIPTION
        try:
            import_discovery.preflight_schema(connection,mandatory=main23_receipt or revision>=108)
        except ValueError:
            raise ProductionMigrationError('Exact-key import discovery schema is absent or incompatible; no repair was attempted') from None
        from app import import_missing_reports
        from app import executive_exports
        from app import executive_export_policy
        from app import executive_automation_store
        from app import executive_report_store
        try:
            executive_exports.preflight(connection, mandatory=revision>=119)
            executive_export_policy.preflight(connection, mandatory=revision>=120)
            executive_automation_store.preflight(connection, mandatory=revision>=121)
            executive_report_store.preflight(connection, mandatory=revision>=123)
        except ValueError:
            raise ProductionMigrationError('Executive export schema is absent or incompatible; no repair was attempted') from None
        from app import restore_submission_state
        try:
            restore_submission_state.preflight(connection, mandatory=revision>=124)
        except ValueError:
            raise ProductionMigrationError('Restore preparation schema is absent or incompatible; no repair was attempted') from None
        from app import aws_region_catalog_store
        try:
            aws_region_catalog_store.preflight(connection, mandatory=revision >= 125)
            if revision >= 125 and connection.execute(select(aws_region_catalog_store.catalog.c.id).where(
                    aws_region_catalog_store.catalog.c.id == 1)).first() is None:
                raise ValueError('Catalog singleton missing')
        except ValueError:
            raise ProductionMigrationError('AWS region catalog schema is absent or incompatible; no repair was attempted') from None
        from app import backup_config
        try:
            backup_config.preflight(connection, mandatory=revision >= 126)
        except ValueError:
            raise ProductionMigrationError('Backup configuration schema is absent or incompatible; no repair was attempted') from None
        from app import aws_route_health
        try:
            aws_route_health.preflight(connection, mandatory=revision >= 127)
        except ValueError:
            raise ProductionMigrationError('AWS route health schema is absent or incompatible; no repair was attempted') from None
        from app import aws_permission_jobs
        try:
            aws_permission_jobs.preflight(connection, mandatory=revision >= 128)
        except ValueError:
            raise ProductionMigrationError('AWS permission probe schema is absent or incompatible; no repair was attempted') from None
        main24_receipt=connection.scalar(text(f'SELECT description FROM {REVISION_TABLE} WHERE version=24'))==MAIN_24_DESCRIPTION
        try:
            import_missing_reports.preflight_schema(connection,mandatory=main24_receipt or revision>=118)
        except ValueError:
            raise ProductionMigrationError('Missing import report schema is absent or incompatible; no repair was attempted') from None
        from app import console_export_pg_attempts
        from app.console_export_jobs import Unavailable as ExportUnavailable
        try:
            console_export_pg_attempts.preflight(connection, mandatory=revision>=103)
        except ExportUnavailable:
            raise ProductionMigrationError('Native detailed export schema is absent or incompatible; no repair was attempted') from None
        from app import console_observability_navigation
        try:
            console_observability_navigation.preflight(connection,mandatory=revision>=106,pending_index_required=revision>=107)
        except ValueError:
            raise ProductionMigrationError('Evidence navigation schema is absent or incompatible; no repair was attempted') from None
        ensure_restore_monitor_column(connection, add=False)
        # Older migration steps import the current control-table model. Add
        # this one small nullable field before they select that model; no
        # original table is scanned and the enclosing migration is atomic.
        from app.console_capture_namespace import ensure_column as ensure_capture_namespace
        ensure_capture_namespace(connection)
        from app.console_batch_activation import ensure_columns as ensure_batch_checkpoints
        ensure_batch_checkpoints(connection)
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
            ensure_restore_monitor_column(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (22, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[22], "checksum": migration_checksum(22, MIGRATION_DESCRIPTIONS[22])})
            revision = 22
        if revision < 24 or revision == 24 and main24_receipt:
            # Canonical main23 already owns receipt23 for exact-key imports,
            # NOT the projection foundation. Install that missing foundation
            # before step24 without skipping it or relabelling its receipt.
            # Known private22/23 already have it; installation is idempotent.
            from app.console_read_models import install as install_console_read_models
            install_console_read_models(connection)
            from app.console_inventory_generations import metadata as inventory_metadata
            inventory_metadata.create_all(connection)
            if revision == 24 and main24_receipt:
                from app.console_read_models import PANEL_CAPTURE_TABLES
                install_console_read_models(connection, entities=PANEL_CAPTURE_TABLES)
        if revision < 23:
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (23, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[23], "checksum": migration_checksum(23, MIGRATION_DESCRIPTIONS[23])})
            revision = 23
        if revision < 24:
            from app.console_read_models import install as install_console_read_models, PANEL_CAPTURE_TABLES
            install_console_read_models(connection, entities=PANEL_CAPTURE_TABLES)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (24, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[24], "checksum": migration_checksum(24, MIGRATION_DESCRIPTIONS[24])})
            revision = 24
        if revision < 25:
            from app.console_read_models import install as install_console_read_models, REPORT_CAPTURE_TABLES
            install_console_read_models(connection, entities=REPORT_CAPTURE_TABLES)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (25, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[25], "checksum": migration_checksum(25, MIGRATION_DESCRIPTIONS[25])})
            revision = 25
        if revision < 26:
            from app.console_read_scope import metadata as scope_metadata
            scope_metadata.create_all(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (26, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[26], "checksum": migration_checksum(26, MIGRATION_DESCRIPTIONS[26])})
            revision = 26
        if revision < 27:
            from app.console_read_models import install as install_console_read_models, AUDIT_CAPTURE_TABLES, state as console_state
            install_console_read_models(connection, entities=AUDIT_CAPTURE_TABLES)
            if console_state(connection)["capture_enabled"]:
                # Register a resumable ledger upgrade only; the consolidator
                # refreshes identities in budgeted pages after startup.
                connection.execute(text("UPDATE console_read_facts_bootstrap SET cursor_id=0, done=false "
                    "WHERE entity_type IN ('objects','tasks','discovery_jobs') AND tenant_id=:tenant"),
                    {"tenant": console_state(connection)["tenant_id"]})
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (27, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[27], "checksum": migration_checksum(27, MIGRATION_DESCRIPTIONS[27])})
            revision = 27
        if revision < 28:
            from app.console_read_models import install as install_console_read_models, QUEUE_CAPTURE_TABLES, state as console_state
            install_console_read_models(connection, entities=QUEUE_CAPTURE_TABLES)
            if console_state(connection)["capture_enabled"]:
                connection.execute(text("UPDATE console_read_facts_bootstrap SET cursor_id=0, done=false "
                    "WHERE entity_type IN ('objects','tasks','events','transfer_queue_items') AND tenant_id=:tenant"),
                    {"tenant": console_state(connection)["tenant_id"]})
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (28, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[28], "checksum": migration_checksum(28, MIGRATION_DESCRIPTIONS[28])})
            revision = 28
        if revision < 29:
            from app.console_read_models import install as install_console_read_models
            if connection.dialect.name == "postgresql":
                connection.execute(text("SET LOCAL lock_timeout='1s'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            install_console_read_models(connection, entities=("objects",))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (29, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[29], "checksum": migration_checksum(29, MIGRATION_DESCRIPTIONS[29])})
            revision = 29
        if revision < 30:
            from app.console_read_models import state as console_state
            current = console_state(connection)
            if current["capture_enabled"]:
                # Resume through the applied ledger/outbox only, not a startup
                # scan of operational tasks or the object inventory.
                connection.execute(text("UPDATE console_read_facts_bootstrap SET cursor_id=0, done=false "
                    "WHERE entity_type='tasks' AND tenant_id=:tenant"), {"tenant": current["tenant_id"]})
                connection.execute(text("DELETE FROM console_read_panel_bootstrap WHERE tenant_id=:tenant"),
                    {"tenant": current["tenant_id"]})
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (30, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[30], "checksum": migration_checksum(30, MIGRATION_DESCRIPTIONS[30])})
            revision = 30
        if revision < 31:
            from app.console_read_models import state as console_state
            current = console_state(connection)
            if current["capture_enabled"]:
                connection.execute(text("UPDATE console_read_facts_bootstrap SET cursor_id=0, done=false "
                    "WHERE entity_type='objects' AND tenant_id=:tenant"), {"tenant": current["tenant_id"]})
                connection.execute(text("DELETE FROM console_read_panel_bootstrap WHERE tenant_id=:tenant"),
                    {"tenant": current["tenant_id"]})
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (31, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[31], "checksum": migration_checksum(31, MIGRATION_DESCRIPTIONS[31])})
            revision = 31
        if revision < 32:
            from app.console_read_models import state as console_state
            current = console_state(connection)
            if current["capture_enabled"]:
                connection.execute(text("DELETE FROM console_read_panel_bootstrap WHERE tenant_id=:tenant"),
                    {"tenant": current["tenant_id"]})
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (32, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[32], "checksum": migration_checksum(32, MIGRATION_DESCRIPTIONS[32])})
            revision = 32
        if revision < 33:
            from app.console_event_recovery import metadata as event_recovery_metadata
            event_recovery_metadata.create_all(connection)
            from app.console_read_models import state as console_state
            current = console_state(connection)
            if current["capture_enabled"]:
                connection.execute(text("UPDATE console_read_facts_bootstrap SET cursor_id=0, done=false "
                    "WHERE entity_type='events' AND tenant_id=:tenant"), {"tenant": current["tenant_id"]})
                connection.execute(text("DELETE FROM console_read_panel_bootstrap WHERE tenant_id=:tenant"),
                    {"tenant": current["tenant_id"]})
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (33, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[33], "checksum": migration_checksum(33, MIGRATION_DESCRIPTIONS[33])})
            revision = 33
        if revision < 34:
            from app.console_read_models import state as console_state
            current = console_state(connection)
            if current["capture_enabled"]:
                connection.execute(text("UPDATE console_read_facts_bootstrap SET cursor_id=0, done=false "
                    "WHERE entity_type IN ('objects','waves') AND tenant_id=:tenant"), {"tenant": current["tenant_id"]})
                connection.execute(text("DELETE FROM console_read_panel_bootstrap WHERE tenant_id=:tenant"),
                    {"tenant": current["tenant_id"]})
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (34, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[34], "checksum": migration_checksum(34, MIGRATION_DESCRIPTIONS[34])})
            revision = 34
        if revision < 35:
            from app.console_read_models import install as install_console_read_models
            from app.console_auth_statistics import KINDS as auth_tables
            if connection.dialect.name == "postgresql":
                connection.execute(text("SET LOCAL lock_timeout='1s'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            # Only install identity capture and resumable table checkpoints.
            # No session/audit/login-attempt history is read at startup.
            install_console_read_models(connection, entities=auth_tables)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (35, :description, :checksum)"
            ), {"description": MIGRATION_DESCRIPTIONS[35], "checksum": migration_checksum(35, MIGRATION_DESCRIPTIONS[35])})
            revision = 35
        if revision < 36:
            from app.console_read_models import install as install_console_read_models
            install_console_read_models(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (36, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[36], 'checksum': migration_checksum(36, MIGRATION_DESCRIPTIONS[36])})
            revision = 36
        if revision < 37:
            from app.console_read_models import install as install_console_read_models
            from app.console_transfer_evidence import KINDS as evidence_tables
            if connection.dialect.name == "postgresql":
                connection.execute(text("SET LOCAL lock_timeout='1s'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            # Install capture and small resumable metadata checkpoints only.
            # Never enumerate original objects or import history at startup.
            install_console_read_models(connection, entities=('objects', *evidence_tables))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (37, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[37], 'checksum': migration_checksum(37, MIGRATION_DESCRIPTIONS[37])})
            revision = 37
        if revision < 38:
            from app.console_generation_rebuild import metadata as rebuild_metadata
            # Empty control/checkpoint tables only; no rebuild is requested.
            rebuild_metadata.create_all(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (38, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[38], 'checksum': migration_checksum(38, MIGRATION_DESCRIPTIONS[38])})
            revision = 38
        if revision < 39:
            from app.console_generation_cleanup import metadata as cleanup_metadata
            cleanup_metadata.create_all(connection)
            from app.console_read_models import _migrate_route_owner_v37
            _migrate_route_owner_v37(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (39, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[39], 'checksum': migration_checksum(39, MIGRATION_DESCRIPTIONS[39])})
            revision = 39
        if revision < 40:
            from app.console_generation_validation import install as install_validation
            from app.console_generation_cleanup import migrate_v1_checkpoints
            install_validation(connection)
            migrate_v1_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (40, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[40], 'checksum': migration_checksum(40, MIGRATION_DESCRIPTIONS[40])})
            revision = 40
        if revision < 41:
            from app.console_cost_units import metadata as cost_metadata
            from app.console_generation_cleanup import migrate_v2_checkpoints
            cost_metadata.create_all(connection)
            migrate_v2_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (41, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[41], 'checksum': migration_checksum(41, MIGRATION_DESCRIPTIONS[41])})
            revision = 41
        if revision < 42:
            from app import console_read_models as read_models
            from app.console_cost_inputs import KINDS, prepare_upgrade
            read_models.install(connection, entities=KINDS)
            prepare_upgrade(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (42, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[42], 'checksum': migration_checksum(42, MIGRATION_DESCRIPTIONS[42])})
            revision = 42
        if revision < 43:
            from app.console_cost_publications import metadata as cost_publications_metadata
            from app.console_read_facts import panel_jobs
            from app.console_generation_cleanup import migrate_v3_checkpoints
            cost_publications_metadata.create_all(connection)
            if 'first_requested_version' not in {item['name'] for item in inspect(connection).get_columns('console_read_panel_jobs')}:
                connection.execute(text('ALTER TABLE console_read_panel_jobs ADD COLUMN first_requested_version BIGINT'))
            for index in panel_jobs.indexes:
                if index.name in {'ix_console_panel_jobs_family_due', 'ix_console_cost_ready_jobs', 'ix_console_cost_retry_jobs'}:
                    index.create(connection, checkfirst=True)
            migrate_v3_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (43, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[43], 'checksum': migration_checksum(43, MIGRATION_DESCRIPTIONS[43])})
            revision = 43
        if revision < 44:
            from app.console_cost_parent_builds import metadata as parent_metadata
            from app.console_cost_frames import metadata as frame_metadata
            from app.console_generation_cleanup import migrate_v4_checkpoints
            # Empty derived tables/checkpoints only, never start a frame or
            # enumerate inventory during migration or API health startup.
            parent_metadata.create_all(connection)
            frame_metadata.create_all(connection)
            migrate_v4_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (44, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[44], 'checksum': migration_checksum(44, MIGRATION_DESCRIPTIONS[44])})
            revision = 44
        if revision < 45:
            from app.console_cost_wave_frames import metadata as wave_frame_metadata, prepare_upgrade
            from app.console_generation_cleanup import migrate_v5_checkpoints
            columns = {item['name'] for item in inspect(connection).get_columns('console_cost_frames')}
            for name, kind in (('membership_version', 'INTEGER'), ('wave_frontier', 'BIGINT')):
                if name not in columns:
                    connection.execute(text(f'ALTER TABLE console_cost_frames ADD COLUMN {name} {kind}'))
            wave_frame_metadata.create_all(connection)
            prepare_upgrade(connection)
            migrate_v5_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (45, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[45], 'checksum': migration_checksum(45, MIGRATION_DESCRIPTIONS[45])})
            revision = 45
        if revision < 46:
            from app.console_cost_parent_state import metadata as parent_state_metadata
            from app.console_generation_cleanup import migrate_v6_checkpoints
            parent_state_metadata.create_all(connection)
            if 'row_hash' not in {item['name'] for item in inspect(connection).get_columns('console_cost_parent_parts')}:
                # Older private parts remain unknown, never repaired in GET
                # or backfilled during startup. New documents require proof.
                connection.execute(text('ALTER TABLE console_cost_parent_parts ADD COLUMN row_hash VARCHAR(64)'))
            migrate_v6_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (46, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[46], 'checksum': migration_checksum(46, MIGRATION_DESCRIPTIONS[46])})
            revision = 46
        if revision < 47:
            from app.console_cost_parent_state import comparisons
            comparisons.create(connection, checkfirst=True)
            if 'comparison_id' not in {item['name'] for item in inspect(connection).get_columns('console_cost_parent_control')}:
                connection.execute(text('ALTER TABLE console_cost_parent_control ADD COLUMN comparison_id VARCHAR(32)'))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (47, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[47], 'checksum': migration_checksum(47, MIGRATION_DESCRIPTIONS[47])})
            revision = 47
        if revision < 48:
            from app.console_cost_parent_state import references, reference_cells
            from app.console_generation_cleanup import migrate_v7_checkpoints
            references.create(connection, checkfirst=True)
            reference_cells.create(connection, checkfirst=True)
            for table in ('console_cost_parent_documents', 'console_cost_parent_jobs'):
                if 'input_revision' not in {item['name'] for item in inspect(connection).get_columns(table)}:
                    connection.execute(text(f'ALTER TABLE {table} ADD COLUMN input_revision BIGINT'))
            migrate_v7_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (48, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[48], 'checksum': migration_checksum(48, MIGRATION_DESCRIPTIONS[48])})
            revision = 48
        if revision < 49:
            from app.console_report_statistics import prepare_upgrade
            prepare_upgrade(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (49, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[49], 'checksum': migration_checksum(49, MIGRATION_DESCRIPTIONS[49])})
            revision = 49
        if revision < 50:
            from app.console_report_vectors import metadata as report_metadata
            from app.console_generation_cleanup import migrate_v8_checkpoints
            report_metadata.create_all(connection)
            migrate_v8_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (50, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[50], 'checksum': migration_checksum(50, MIGRATION_DESCRIPTIONS[50])})
            revision = 50
        if revision < 51:
            from app.console_batch_recovery import metadata as batch_owner_metadata
            from app.console_batch_reasons import metadata as batch_reason_metadata
            from app.console_generation_cleanup import migrate_v9_checkpoints
            # Derived tables/indexes only. Do not install capture, enumerate
            # results, reset baselines or create indexes on provider history.
            batch_owner_metadata.create_all(connection)
            batch_reason_metadata.create_all(connection)
            migrate_v9_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (51, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[51], 'checksum': migration_checksum(51, MIGRATION_DESCRIPTIONS[51])})
            revision = 51
        if revision < 52:
            from app.console_batch_activation import metadata as batch_capture_metadata
            batch_capture_metadata.create_all(connection)
            ensure_batch_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (52, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[52], 'checksum': migration_checksum(52, MIGRATION_DESCRIPTIONS[52])})
            revision = 52
        if revision < 53:
            # Only already opted-in namespace checkpoints are invalidated.
            # Root replays their applied owners later, under its ordinary
            # admission/budget, compensating old V1 cells before adding V2.
            connection.execute(text('UPDATE console_batch_owner_bootstrap SET references_cursor_id=0, '
                'references_ceiling_id=NULL, references_done=false'))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (53, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[53], 'checksum': migration_checksum(53, MIGRATION_DESCRIPTIONS[53])})
            revision = 53
        if revision < 54:
            from app.console_batch_validation import install as install_batch_validation
            from app.console_generation_cleanup import migrate_v10_checkpoints
            install_batch_validation(connection)
            migrate_v10_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (54, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[54], 'checksum': migration_checksum(54, MIGRATION_DESCRIPTIONS[54])})
            revision = 54
        if revision < 55:
            from app.console_report_timeline import prepare_upgrade as prepare_timeline_upgrade
            prepare_timeline_upgrade(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (55, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[55], 'checksum': migration_checksum(55, MIGRATION_DESCRIPTIONS[55])})
            revision = 55
        if revision < 56:
            from app.console_report_page_tokens import install as install_report_page_tokens
            from app.console_generation_cleanup import migrate_v11_checkpoints
            install_report_page_tokens(connection)
            migrate_v11_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (56, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[56], 'checksum': migration_checksum(56, MIGRATION_DESCRIPTIONS[56])})
            revision = 56
        if revision < 57:
            from app.console_report_records import metadata as report_records_metadata, prepare_upgrade as prepare_report_records
            from app.console_generation_cleanup import migrate_v12_checkpoints
            report_records_metadata.create_all(connection)
            prepare_report_records(connection)
            migrate_v12_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (57, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[57], 'checksum': migration_checksum(57, MIGRATION_DESCRIPTIONS[57])})
            revision = 57
        if revision < 58:
            from app.console_report_history_pages import install as install_report_histories
            from app.console_generation_cleanup import migrate_v13_checkpoints
            install_report_histories(connection)
            migrate_v13_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (58, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[58], 'checksum': migration_checksum(58, MIGRATION_DESCRIPTIONS[58])})
            revision = 58
        if revision < 59:
            from app.console_report_vectors import members as report_members
            from app.console_generation_cleanup import migrate_v14_checkpoints
            report_members.create(connection, checkfirst=True)
            migrate_v14_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (59, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[59], 'checksum': migration_checksum(59, MIGRATION_DESCRIPTIONS[59])})
            revision = 59
        if revision < 60:
            from app.console_batch_diagnostics import install as install_batch_diagnostics
            from app.console_generation_cleanup import migrate_v15_checkpoints
            install_batch_diagnostics(connection)
            migrate_v15_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (60, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[60], 'checksum': migration_checksum(60, MIGRATION_DESCRIPTIONS[60])})
            revision = 60
        if revision < 61:
            from app.console_recovery_fragments import install as install_recovery_fragments
            from app.console_archive_index import metadata as archive_index_metadata
            from app.console_generation_cleanup import migrate_v16_checkpoints
            install_recovery_fragments(connection)
            archive_index_metadata.create_all(connection)
            migrate_v16_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (61, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[61], 'checksum': migration_checksum(61, MIGRATION_DESCRIPTIONS[61])})
            revision = 61
        if revision < 62:
            from app.console_failure_artifacts import install as install_failure_artifacts
            install_failure_artifacts(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (62, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[62], 'checksum': migration_checksum(62, MIGRATION_DESCRIPTIONS[62])})
            revision = 62
        if revision < 63:
            from app.console_failure_groups import metadata as failure_group_metadata
            from app.console_generation_cleanup import migrate_v17_checkpoints
            failure_group_metadata.create_all(connection)
            migrate_v17_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (63, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[63], 'checksum': migration_checksum(63, MIGRATION_DESCRIPTIONS[63])})
            revision = 63
        if revision < 64:
            from app.console_wave_report_frames import metadata as wave_report_frame_metadata
            from app.console_generation_cleanup import migrate_v18_checkpoints
            wave_report_frame_metadata.create_all(connection)
            migrate_v18_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (64, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[64], 'checksum': migration_checksum(64, MIGRATION_DESCRIPTIONS[64])})
            revision = 64
        if revision < 65:
            from app.console_batch_validation import install as install_generation_key_validation
            install_generation_key_validation(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (65, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[65], 'checksum': migration_checksum(65, MIGRATION_DESCRIPTIONS[65])})
            revision = 65
        if revision < 66:
            from app.console_batch_validation import install as install_generation_archive_validation
            install_generation_archive_validation(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (66, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[66], 'checksum': migration_checksum(66, MIGRATION_DESCRIPTIONS[66])})
            revision = 66
        if revision < 67:
            from app.console_generation_validation import install as install_report_validation_checkpoints
            from app.console_report_validation_tracking import install as install_report_validation_tracking
            install_report_validation_checkpoints(connection)
            install_report_validation_tracking(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (67, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[67], 'checksum': migration_checksum(67, MIGRATION_DESCRIPTIONS[67])})
            revision = 67
        if revision < 68:
            from app.console_completion_geometry import metadata as completion_geometry_metadata
            from app.console_generation_cleanup import migrate_v19_checkpoints
            completion_geometry_metadata.create_all(connection)
            migrate_v19_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (68, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[68], 'checksum': migration_checksum(68, MIGRATION_DESCRIPTIONS[68])})
            revision = 68
        if revision < 69:
            from app.console_completion_geometry import install as install_completion_receipts
            install_completion_receipts(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (69, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[69], 'checksum': migration_checksum(69, MIGRATION_DESCRIPTIONS[69])})
            revision = 69
        if revision < 70:
            from app.console_completion_frames import metadata as completion_frame_metadata
            from app.console_generation_cleanup import migrate_v20_checkpoints
            completion_frame_metadata.create_all(connection)
            migrate_v20_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (70, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[70], 'checksum': migration_checksum(70, MIGRATION_DESCRIPTIONS[70])})
            revision = 70
        if revision < 71:
            from app.console_completion_contexts import metadata as completion_context_metadata
            from app.console_completion_membership import metadata as completion_membership_metadata
            from app.console_generation_cleanup import migrate_v21_checkpoints
            completion_context_metadata.create_all(connection)
            completion_membership_metadata.create_all(connection)
            migrate_v21_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (71, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[71], 'checksum': migration_checksum(71, MIGRATION_DESCRIPTIONS[71])})
            revision = 71
        if revision < 72:
            from app.console_source_completion_builds import metadata as source_completion_metadata
            from app.console_generation_cleanup import migrate_v22_checkpoints
            source_completion_metadata.create_all(connection)
            migrate_v22_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (72, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[72], 'checksum': migration_checksum(72, MIGRATION_DESCRIPTIONS[72])})
            revision = 72
        if revision < 73:
            from app.console_source_completion_builds import install as install_source_queue_folds
            from app.console_completion_queue_links import metadata as completion_queue_metadata
            from app.console_generation_cleanup import migrate_v23_checkpoints
            install_source_queue_folds(connection)
            completion_queue_metadata.create_all(connection)
            migrate_v23_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (73, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[73], 'checksum': migration_checksum(73, MIGRATION_DESCRIPTIONS[73])})
            revision = 73
        if revision < 74:
            from app.console_source_series import metadata as source_series_metadata
            from app.console_generation_cleanup import migrate_v24_checkpoints
            source_series_metadata.create_all(connection)
            migrate_v24_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (74, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[74], 'checksum': migration_checksum(74, MIGRATION_DESCRIPTIONS[74])})
            revision = 74
        if revision < 75:
            from app.console_completion_texts import install as install_completion_texts
            install_completion_texts(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (75, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[75], 'checksum': migration_checksum(75, MIGRATION_DESCRIPTIONS[75])})
            revision = 75
        if revision < 76:
            from app.console_source_completion_curve import metadata as completion_curve_metadata
            from app.console_generation_cleanup import migrate_v25_checkpoints
            completion_curve_metadata.create_all(connection)
            migrate_v25_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (76, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[76], 'checksum': migration_checksum(76, MIGRATION_DESCRIPTIONS[76])})
            revision = 76
        if revision < 77:
            from app.console_completion_events import metadata as completion_event_metadata
            from app.console_generation_cleanup import migrate_v26_checkpoints
            completion_event_metadata.create_all(connection)
            migrate_v26_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (77, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[77], 'checksum': migration_checksum(77, MIGRATION_DESCRIPTIONS[77])})
            revision = 77
        if revision < 78:
            from app.console_source_completion_document import metadata as completion_document_metadata
            from app.console_generation_cleanup import migrate_v27_checkpoints
            completion_document_metadata.create_all(connection)
            migrate_v27_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (78, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[78], 'checksum': migration_checksum(78, MIGRATION_DESCRIPTIONS[78])})
            revision = 78
        if revision < 79:
            from app.console_source_completion_driver import metadata as source_completion_driver_metadata
            from app.console_generation_cleanup import migrate_v28_checkpoints
            source_completion_driver_metadata.create_all(connection)
            migrate_v28_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (79, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[79], 'checksum': migration_checksum(79, MIGRATION_DESCRIPTIONS[79])})
            revision = 79
        if revision < 80:
            from app.console_source_completion_retention import metadata as source_retention_metadata
            from app.console_generation_cleanup import migrate_v29_checkpoints
            source_retention_metadata.create_all(connection)
            migrate_v29_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (80, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[80], 'checksum': migration_checksum(80, MIGRATION_DESCRIPTIONS[80])})
            revision = 80
        if revision < 81:
            from app.console_source_completion_watch import metadata as completion_watch_metadata
            from app.console_source_completion_retention import migrate_v1_checkpoints
            from app.console_generation_cleanup import migrate_v30_checkpoints
            completion_watch_metadata.create_all(connection)
            migrate_v1_checkpoints(connection)
            migrate_v30_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (81, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[81], 'checksum': migration_checksum(81, MIGRATION_DESCRIPTIONS[81])})
            revision = 81
        if revision < 82:
            from app.console_source_completion_reference import metadata as source_reference_metadata
            from app.console_generation_cleanup import migrate_v31_checkpoints
            source_reference_metadata.create_all(connection)
            migrate_v31_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (82, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[82], 'checksum': migration_checksum(82, MIGRATION_DESCRIPTIONS[82])})
            revision = 82
        if revision < 83:
            from app.console_source_raw_epochs import install_metadata as install_raw_metadata
            from app.console_generation_cleanup import migrate_v32_checkpoints
            install_raw_metadata(connection,upgrade_retirement_indexes=True)
            migrate_v32_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (83, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[83], 'checksum': migration_checksum(83, MIGRATION_DESCRIPTIONS[83])})
            revision = 83
        if revision < 84:
            from app.console_completion_link_snapshots import metadata as link_snapshot_metadata
            from app.console_generation_cleanup import migrate_v33_checkpoints
            from app.console_source_completion_retention import migrate_v2_checkpoints
            link_snapshot_metadata.create_all(connection)
            migrate_v33_checkpoints(connection)
            migrate_v2_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (84, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[84], 'checksum': migration_checksum(84, MIGRATION_DESCRIPTIONS[84])})
            revision = 84
        if revision < 85:
            from app.console_source_completion_replay import metadata as source_replay_metadata
            from app.console_generation_cleanup import migrate_v34_checkpoints
            source_replay_metadata.create_all(connection)
            migrate_v34_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (85, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[85], 'checksum': migration_checksum(85, MIGRATION_DESCRIPTIONS[85])})
            revision = 85
        if revision < 86:
            from app import console_source_generation as source_comparison
            from app.console_generation_cleanup import migrate_v35_checkpoints
            source_comparison.install(connection)
            migrate_v35_checkpoints(connection)
            connection.execute(text("UPDATE console_generation_validation_control SET seed_phase='SOURCE_WATCHES',"
                "cursor_scope='',cursor_id=0,state='SEEDING',ready_at=NULL,mutation_version=mutation_version+1 "
                "WHERE policy_version=1 AND seed_phase='DONE' AND execution_id IN "
                "(SELECT execution_id FROM console_generation_rebuild WHERE id=1 AND state IN "
                "('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY'))"))
            connection.execute(text("UPDATE console_generation_rebuild SET state='VALIDATING' WHERE id=1 AND state='READY' "
                "AND EXISTS(SELECT 1 FROM console_generation_validation_control v WHERE v.execution_id=console_generation_rebuild.execution_id "
                "AND v.policy_version=1 AND v.seed_phase='SOURCE_WATCHES')"))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (86, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[86], 'checksum': migration_checksum(86, MIGRATION_DESCRIPTIONS[86])})
            revision = 86
        if revision < 87:
            from app import console_source_series_inputs,console_source_series
            from app.console_generation_cleanup import migrate_v36_checkpoints
            console_source_series_inputs.metadata.create_all(connection)
            console_source_series.install(connection)
            migrate_v36_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (87, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[87], 'checksum': migration_checksum(87, MIGRATION_DESCRIPTIONS[87])})
            revision = 87
        if revision < 88:
            from app import console_source_series,console_source_series_driver
            from app.console_generation_cleanup import migrate_v37_checkpoints
            console_source_series.install(connection)
            console_source_series_driver.metadata.create_all(connection)
            migrate_v37_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (88, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[88], 'checksum': migration_checksum(88, MIGRATION_DESCRIPTIONS[88])})
            revision = 88
        if revision < 89:
            from app import console_source_series_inputs,console_source_series_driver,console_source_series_replay
            from app.console_generation_cleanup import migrate_v38_checkpoints
            console_source_series_inputs.install(connection)
            console_source_series_replay.metadata.create_all(connection)
            console_source_series_driver.migrate_retirement_v1(connection)
            migrate_v38_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (89, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[89], 'checksum': migration_checksum(89, MIGRATION_DESCRIPTIONS[89])})
            revision = 89
        if revision < 90:
            from app import console_source_series_generation,console_source_series_driver
            from app.console_generation_cleanup import migrate_v39_checkpoints
            console_source_series_generation.metadata.create_all(connection)
            console_source_series_driver.retry_index.create(connection,checkfirst=True)
            migrate_v39_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (90, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[90], 'checksum': migration_checksum(90, MIGRATION_DESCRIPTIONS[90])})
            revision = 90
        if revision < 91:
            from app import console_source_series_validation
            from app.console_generation_cleanup import migrate_v40_checkpoints
            console_source_series_validation.install(connection)
            migrate_v40_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (91, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[91], 'checksum': migration_checksum(91, MIGRATION_DESCRIPTIONS[91])})
            revision = 91
        if revision < 92:
            from app import console_source_series_driver,console_source_series_validation
            console_source_series_driver.install(connection)
            console_source_series_validation.install(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (92, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[92], 'checksum': migration_checksum(92, MIGRATION_DESCRIPTIONS[92])})
            revision = 92
        if revision < 93:
            from app import console_source_series_reference
            from app.console_generation_cleanup import migrate_v41_checkpoints
            console_source_series_reference.install(connection)
            migrate_v41_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (93, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[93], 'checksum': migration_checksum(93, MIGRATION_DESCRIPTIONS[93])})
            revision = 93
        if revision < 94:
            from app import console_pipeline_order
            console_pipeline_order.install(connection,metadata)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (94, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[94], 'checksum': migration_checksum(94,MIGRATION_DESCRIPTIONS[94])})
            revision=94
        if revision < 95:
            from app import console_export_jobs
            console_export_jobs.metadata.create_all(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (95, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[95], 'checksum': migration_checksum(95,MIGRATION_DESCRIPTIONS[95])})
            revision=95
        if revision < 96:
            from app import console_export_inputs
            console_export_inputs.install(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (96, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[96], 'checksum': migration_checksum(96,MIGRATION_DESCRIPTIONS[96])})
            revision=96
        if revision < 97:
            from app import console_export_resources
            console_export_resources.metadata.create_all(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (97, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[97], 'checksum': migration_checksum(97,MIGRATION_DESCRIPTIONS[97])})
            revision=97
        if revision < 98:
            from app import console_export_lifecycle, console_export_inputs
            console_export_lifecycle.metadata.create_all(connection)
            console_export_inputs.harden_retirement_guard(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (98, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[98], 'checksum': migration_checksum(98,MIGRATION_DESCRIPTIONS[98])})
            revision=98
        if revision < 99:
            from app import console_export_report_integrity
            console_export_report_integrity.install(connection)
            console_export_report_integrity.prepare_metadata(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (99, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[99], 'checksum': migration_checksum(99,MIGRATION_DESCRIPTIONS[99])})
            revision=99
        if revision < 100:
            from app import console_read_facts,console_source_report_metadata
            table=console_read_facts.panel_bootstrap
            table.create(connection,checkfirst=True)
            columns={item['name'] for item in inspect(connection).get_columns(table.name)}
            for name,sql_type in (('wave_cursor','BIGINT NOT NULL DEFAULT 0'),('waves_done','BOOLEAN NOT NULL DEFAULT false')):
                if name not in columns:
                    connection.execute(text(f'ALTER TABLE {table.name} ADD COLUMN {name} {sql_type}'))
            console_source_report_metadata.prepare(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (100, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[100], 'checksum': migration_checksum(100,MIGRATION_DESCRIPTIONS[100])})
            revision=100
        if revision < 101:
            ensure_restore_monitor_column(connection)
            prepare_transfer_queue_republication(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (101, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[101], 'checksum': migration_checksum(101,MIGRATION_DESCRIPTIONS[101])})
            revision=101
        if revision < 102:
            from app import console_restore_monitor
            console_restore_monitor.prepare_upgrade(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (102, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[102], 'checksum': migration_checksum(102,MIGRATION_DESCRIPTIONS[102])})
            revision=102
        if revision < 103:
            try:
                console_export_pg_attempts.install(connection)
            except ExportUnavailable:
                raise ProductionMigrationError('Native detailed export schema is incompatible; no enrollment was attempted') from None
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (103, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[103], 'checksum': migration_checksum(103,MIGRATION_DESCRIPTIONS[103])})
            revision=103
        if revision < 104:
            from app import console_pipeline_statistics
            console_pipeline_statistics.prepare_upgrade(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (104, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[104], 'checksum': migration_checksum(104,MIGRATION_DESCRIPTIONS[104])})
            revision=104
        if revision < 105:
            from app import console_pipeline_history
            from app.console_generation_cleanup import migrate_v42_checkpoints
            console_pipeline_history.metadata.create_all(connection)
            history_index=next(index for index in metadata.tables['dynamic_pipeline_runs'].indexes
                if index.name=='ix_dynamic_pipeline_source_history') if 'dynamic_pipeline_runs' in metadata.tables else None
            if history_index is not None and inspect(connection).has_table('dynamic_pipeline_runs'):
                if connection.dialect.name=='sqlite':
                    # SQLite cannot reflect unrelated expression indexes. A
                    # fixed-name metadata seek avoids warnings and redundant DDL.
                    exists=connection.scalar(text("SELECT name FROM sqlite_master WHERE type='index' "
                        "AND tbl_name='dynamic_pipeline_runs' AND name=:name LIMIT 1"),dict(name=history_index.name))
                    if exists is None:history_index.create(connection,checkfirst=False)
                else:history_index.create(connection,checkfirst=True)
            console_pipeline_history.prepare_upgrade(connection)
            migrate_v42_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (105, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[105], 'checksum': migration_checksum(105,MIGRATION_DESCRIPTIONS[105])})
            revision=105
        if revision < 106:
            from app import console_observability_navigation
            from app.console_generation_cleanup import migrate_v43_checkpoints
            console_observability_navigation.install(connection)
            migrate_v43_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (106, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[106], 'checksum': migration_checksum(106,MIGRATION_DESCRIPTIONS[106])})
            revision=106
        if revision < 107:
            from app import console_session_navigation
            if connection.dialect.name=='postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            console_observability_navigation.ensure_pending_index(connection)
            console_session_navigation.prepare_upgrade(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (107, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[107], 'checksum': migration_checksum(107,MIGRATION_DESCRIPTIONS[107])})
            revision=107
        if revision < 108:
            if connection.dialect.name=='postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            import_discovery.install_schema(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (108, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[108], 'checksum': migration_checksum(108,MIGRATION_DESCRIPTIONS[108])})
            revision=108
        if revision < 109:
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            discovery_statistics.metadata.create_all(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (109, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[109],
                'checksum': migration_checksum(109, MIGRATION_DESCRIPTIONS[109])})
            revision = 109
        if revision < 110:
            from app import console_flight_board_inputs
            if connection.dialect.name=='postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            columns={column['name'] for column in inspect(connection).get_columns('console_read_panel_bootstrap')}
            for name,definition in (('board_cursor','BIGINT NOT NULL DEFAULT 0'),('board_done','BOOLEAN NOT NULL DEFAULT true')):
                if name not in columns:
                    connection.execute(text('ALTER TABLE console_read_panel_bootstrap ADD COLUMN '+name+' '+definition))
            console_flight_board_inputs.prepare_upgrade(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (110, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[110],
                'checksum': migration_checksum(110, MIGRATION_DESCRIPTIONS[110])})
            revision = 110
        if revision < 111:
            from app import console_flight_board_inputs
            if connection.dialect.name=='postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            columns={column['name'] for column in inspect(connection).get_columns('console_read_panel_bootstrap')}
            for name,definition in (('board_attempt_cursor','BIGINT NOT NULL DEFAULT 0'),('board_attempt_done','BOOLEAN NOT NULL DEFAULT true')):
                if name not in columns:
                    connection.execute(text('ALTER TABLE console_read_panel_bootstrap ADD COLUMN '+name+' '+definition))
            console_flight_board_inputs.prepare_upgrade(connection,kind='restore_attempts')
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (111, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[111],
                'checksum': migration_checksum(111, MIGRATION_DESCRIPTIONS[111])})
            revision = 111
        if revision < 112:
            from app import console_flight_lane_inputs
            from app.console_generation_cleanup import migrate_v44_checkpoints
            if connection.dialect.name=='postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            console_flight_lane_inputs.install(connection)
            columns={column['name'] for column in inspect(connection).get_columns('console_read_panel_bootstrap')}
            for name,definition in (('board_lane_cursor','BIGINT NOT NULL DEFAULT 0'),('board_lane_done','BOOLEAN NOT NULL DEFAULT true')):
                if name not in columns:
                    connection.execute(text('ALTER TABLE console_read_panel_bootstrap ADD COLUMN '+name+' '+definition))
            console_flight_board_inputs.prepare_upgrade(connection,kind='transfer_lane_segments')
            migrate_v44_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (112, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[112],
                'checksum': migration_checksum(112, MIGRATION_DESCRIPTIONS[112])})
            revision = 112
        if revision < 113:
            from app import console_flight_lane_builds
            from app.console_generation_cleanup import migrate_v45_checkpoints
            if connection.dialect.name=='postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            console_flight_lane_builds.install(connection)
            console_flight_board_inputs.prepare_upgrade(connection,kind='transfer_lane_segments')
            migrate_v45_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (113, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[113],
                'checksum': migration_checksum(113, MIGRATION_DESCRIPTIONS[113])})
            revision = 113
        if revision < 114:
            from app import console_flight_queue_frames
            from app.console_generation_cleanup import migrate_v46_checkpoints
            if connection.dialect.name=='postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            console_flight_queue_frames.install(connection)
            columns={column['name'] for column in inspect(connection).get_columns('console_read_panel_bootstrap')}
            for name,definition in (('board_queue_cursor','BIGINT NOT NULL DEFAULT 0'),('board_queue_done','BOOLEAN NOT NULL DEFAULT true')):
                if name not in columns:connection.execute(text('ALTER TABLE console_read_panel_bootstrap ADD COLUMN '+name+' '+definition))
            console_flight_board_inputs.prepare_upgrade(connection,kind='transfer_queue_items')
            migrate_v46_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (114, :description, :checksum)"
            ), {'description':MIGRATION_DESCRIPTIONS[114],'checksum':migration_checksum(114,MIGRATION_DESCRIPTIONS[114])})
            revision = 114
        if revision < 115:
            from app import console_flight_source_capacity
            from app.console_generation_cleanup import migrate_v47_checkpoints
            if connection.dialect.name=='postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            console_flight_source_capacity.install(connection)
            migrate_v47_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (115, :description, :checksum)"
            ), {'description':MIGRATION_DESCRIPTIONS[115],'checksum':migration_checksum(115,MIGRATION_DESCRIPTIONS[115])})
            revision = 115
        if revision < 116:
            from app import console_read_models as rm,console_flight_capacity_inputs
            from app.console_generation_cleanup import migrate_v48_checkpoints
            if connection.dialect.name=='postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            # Only the new independent metadata capture. No source/measurement
            # re-enumeration or object replay during this DDL transaction.
            console_flight_capacity_inputs.install(connection)
            rm.install_capture(connection,entities=console_flight_capacity_inputs.INDEPENDENT)
            for slot in (1,2):
                control=connection.execute(rm.control.select().where(rm.control.c.id==slot)).mappings().first()
                if control and control['capture_enabled']:
                    if slot==2:
                        present=connection.execute(rm.bootstrap.select().where(rm.bootstrap.c.tenant_id==control['tenant_id'],
                            rm.bootstrap.c.entity_type==console_flight_capacity_inputs.RUNTIME)).first()
                        if not present:
                            connection.execute(rm.bootstrap.insert().values(tenant_id=control['tenant_id'],
                                entity_type=console_flight_capacity_inputs.RUNTIME,cursor_id=0,enumerated=False))
                            console_flight_capacity_inputs.prepare_independent_facts(connection,control)
                    console_flight_capacity_inputs.prepare(connection,control)
            migrate_v48_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (116, :description, :checksum)"
            ), {'description':MIGRATION_DESCRIPTIONS[116],'checksum':migration_checksum(116,MIGRATION_DESCRIPTIONS[116])})
            revision = 116
        if revision < 117:
            from app import console_flight_idle_builds
            from app.console_generation_cleanup import migrate_v49_checkpoints
            if connection.dialect.name=='postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            console_flight_idle_builds.install(connection)
            migrate_v49_checkpoints(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (117, :description, :checksum)"
            ), {'description':MIGRATION_DESCRIPTIONS[117],'checksum':migration_checksum(117,MIGRATION_DESCRIPTIONS[117])})
            revision = 117
        if revision < 118:
            import_missing_reports.install_schema(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (118, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[118], 'checksum': migration_checksum(118,MIGRATION_DESCRIPTIONS[118])})
            revision = 118
        if revision < 119:
            from app import executive_exports
            executive_exports.install(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (119, :description, :checksum)"
            ), {'description':MIGRATION_DESCRIPTIONS[119], 'checksum':migration_checksum(119,MIGRATION_DESCRIPTIONS[119])})
            revision = 119
        if revision < 120:
            from app import executive_export_policy
            executive_export_policy.install(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (120, :description, :checksum)"
            ), {'description':MIGRATION_DESCRIPTIONS[120], 'checksum':migration_checksum(120,MIGRATION_DESCRIPTIONS[120])})
            revision = 120
        if revision < 121:
            from app import executive_automation_store
            executive_automation_store.install(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (121, :description, :checksum)"
            ), {'description':MIGRATION_DESCRIPTIONS[121], 'checksum':migration_checksum(121,MIGRATION_DESCRIPTIONS[121])})
            revision = 121
        if revision < 122:
            from app import executive_export_policy
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            executive_export_policy.adopt_original_default(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (122, :description, :checksum)"
            ), {'description':MIGRATION_DESCRIPTIONS[122], 'checksum':migration_checksum(122,MIGRATION_DESCRIPTIONS[122])})
            revision = 122
        if revision < 123:
            from app import executive_report_store
            executive_report_store.install(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (123, :description, :checksum)"
            ), {'description':MIGRATION_DESCRIPTIONS[123], 'checksum':migration_checksum(123,MIGRATION_DESCRIPTIONS[123])})
            revision = 123
        if revision < 124:
            from app import restore_submission_state
            restore_submission_state.install(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (124, :description, :checksum)"
            ), {'description':MIGRATION_DESCRIPTIONS[124], 'checksum':migration_checksum(124,MIGRATION_DESCRIPTIONS[124])})
            revision = 124
        if revision < 125:
            aws_region_catalog_store.install(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (125, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[125], 'checksum': migration_checksum(125, MIGRATION_DESCRIPTIONS[125])})
            revision = 125
        if revision < 126:
            backup_config.install(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (126, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[126], 'checksum': migration_checksum(126, MIGRATION_DESCRIPTIONS[126])})
            revision = 126
        if revision < 127:
            from app import aws_route_health
            aws_route_health.install(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (127, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[127], 'checksum': migration_checksum(127, MIGRATION_DESCRIPTIONS[127])})
            revision = 127
        if revision < 128:
            from app import aws_permission_jobs
            aws_permission_jobs.install(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (128, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[128], 'checksum': migration_checksum(128, MIGRATION_DESCRIPTIONS[128])})
            revision = 128
        if revision < 129:
            if connection.dialect.has_table(connection, "runtime_settings"):
                columns = {column["name"] for column in inspect(connection).get_columns("runtime_settings")}
                if "raiju_transfer_timing_enabled" not in columns:
                    connection.execute(text("ALTER TABLE runtime_settings ADD COLUMN raiju_transfer_timing_enabled BOOLEAN NOT NULL DEFAULT false"))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (129, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[129], 'checksum': migration_checksum(129, MIGRATION_DESCRIPTIONS[129])})
            revision = 129
        if revision < 130:
            from app import console_flight_board_storage
            from app.console_source_raw_epochs import Unavailable
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                console_flight_board_storage.install_inactive(connection)
            except Unavailable as error:
                raise ProductionMigrationError(
                    'Private timeline storage is partial or incompatible') from error
            if not console_flight_board_storage.empty(connection):
                raise ProductionMigrationError(
                    'Private timeline storage did not install disabled and empty')
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (130, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[130],
                'checksum': migration_checksum(130, MIGRATION_DESCRIPTIONS[130])})
            revision = 130
        if revision < 131:
            from app import console_flight_dto_inputs
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            console_flight_dto_inputs.prepare_upgrade(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (131, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[131],
                'checksum': migration_checksum(131, MIGRATION_DESCRIPTIONS[131])})
            revision = 131
        if revision < 132:
            from app import console_flight_private_dto_builds
            from app.console_source_raw_epochs import Unavailable
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                console_flight_private_dto_builds.install(connection)
            except Unavailable as error:
                raise ProductionMigrationError(
                    'Private flight DTO storage is partial or incompatible') from error
            if not console_flight_private_dto_builds.empty(connection):
                raise ProductionMigrationError(
                    'Private flight DTO storage did not install empty')
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (132, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[132],
                'checksum': migration_checksum(132, MIGRATION_DESCRIPTIONS[132])})
            revision = 132
        if revision < 133:
            from app import console_flight_private_dto_verifications
            from app.console_source_raw_epochs import Unavailable
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                console_flight_private_dto_verifications.install(connection)
            except Unavailable as error:
                raise ProductionMigrationError(
                    'Private flight DTO verification storage is incompatible') from error
            if not console_flight_private_dto_verifications.empty(connection):
                raise ProductionMigrationError(
                    'Private flight DTO verification storage did not install empty')
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (133, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[133],
                'checksum': migration_checksum(133, MIGRATION_DESCRIPTIONS[133])})
            revision = 133
        if revision < 134:
            from app import console_flight_dto_inputs
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            console_flight_dto_inputs.prepare_upgrade(connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (134, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[134],
                'checksum': migration_checksum(134, MIGRATION_DESCRIPTIONS[134])})
            revision = 134
        if revision < 135:
            from app import console_flight_backlog_totals
            from app import console_read_models as rm
            from app.console_source_raw_epochs import Unavailable
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                backlog_storage_existed = console_flight_backlog_totals.preflight(
                    connection)
                console_flight_backlog_totals.install(connection)
            except Unavailable as error:
                raise ProductionMigrationError(
                    'Flight backlog total storage is partial or incompatible') from error
            if (not backlog_storage_existed
                    and not console_flight_backlog_totals.empty(connection)):
                raise ProductionMigrationError(
                    'Flight backlog total storage did not install empty')
            current = connection.execute(select(rm.control).where(
                rm.control.c.id == 1)).mappings().first()
            if current is not None:
                console_flight_backlog_totals.request(connection, current)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (135, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[135],
                'checksum': migration_checksum(135, MIGRATION_DESCRIPTIONS[135])})
            revision = 135
        if revision < 136:
            from app import console_flight_dto_inputs
            from app import console_flight_run_waves
            from app import console_read_models as rm
            from app.console_source_raw_epochs import Unavailable
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                ownership_storage_existed = console_flight_run_waves.preflight(
                    connection)
                console_flight_run_waves.install(connection)
            except Unavailable as error:
                raise ProductionMigrationError(
                    'Flight run ownership storage is partial or incompatible') from error
            if (not ownership_storage_existed
                    and not console_flight_run_waves.empty(connection)):
                raise ProductionMigrationError(
                    'Flight run ownership storage did not install empty')
            current = connection.execute(select(rm.control).where(
                rm.control.c.id == 1)).mappings().first()
            if current is not None:
                console_flight_run_waves.request(connection, current)
            console_flight_dto_inputs.prepare_upgrade(connection, kinds=('waves',))
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (136, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[136],
                'checksum': migration_checksum(136, MIGRATION_DESCRIPTIONS[136])})
            revision = 136
        if revision < 137:
            from app import console_flight_private_dto_builds
            from app.console_source_raw_epochs import Unavailable
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                console_flight_private_dto_builds.prepare_governance_upgrade(
                    connection)
            except Unavailable as error:
                raise ProductionMigrationError(
                    'Private flight DTO governance upgrade is incompatible') from error
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (137, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[137],
                'checksum': migration_checksum(137, MIGRATION_DESCRIPTIONS[137])})
            revision = 137
        if revision < 138:
            from app import console_flight_dto_inputs
            from app import console_flight_private_dto_builds
            from app import console_flight_scope_waves
            from app import console_read_models as rm
            from app.console_source_raw_epochs import Unavailable
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                scope_storage_existed = console_flight_scope_waves.preflight(
                    connection)
                console_flight_scope_waves.install(connection)
            except Unavailable as error:
                raise ProductionMigrationError(
                    'Flight scope storage is partial or incompatible') from error
            if (not scope_storage_existed
                    and not console_flight_scope_waves.empty(connection)):
                raise ProductionMigrationError(
                    'Flight scope storage did not install empty')
            current = connection.execute(select(rm.control).where(
                rm.control.c.id == 1)).mappings().first()
            if current is not None:
                console_flight_scope_waves.request(connection, current)
            console_flight_dto_inputs.prepare_upgrade(connection)
            console_flight_private_dto_builds.prepare_governance_upgrade(
                connection)
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (138, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[138],
                'checksum': migration_checksum(138, MIGRATION_DESCRIPTIONS[138])})
            revision = 138
        if revision < 139:
            from app import console_flight_scope_builds
            from app.console_source_raw_epochs import Unavailable
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                owner_storage_existed = console_flight_scope_builds.preflight(
                    connection)
                console_flight_scope_builds.install(connection)
            except Unavailable as error:
                raise ProductionMigrationError(
                    'Flight scope owner storage is partial or incompatible') from error
            if (not owner_storage_existed
                    and not console_flight_scope_builds.empty(connection)):
                raise ProductionMigrationError(
                    'Flight scope owner storage did not install empty')
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (139, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[139],
                'checksum': migration_checksum(139, MIGRATION_DESCRIPTIONS[139])})
            revision = 139
        if revision < 140:
            from app import console_flight_private_comparisons
            from app.console_source_raw_epochs import Unavailable
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                comparison_storage_existed = (
                    console_flight_private_comparisons.preflight(connection))
                console_flight_private_comparisons.install(connection)
            except Unavailable as error:
                raise ProductionMigrationError(
                    'Private flight comparison storage is partial or incompatible') from error
            if (not comparison_storage_existed
                    and not console_flight_private_comparisons.empty(connection)):
                raise ProductionMigrationError(
                    'Private flight comparison storage did not install empty')
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (140, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[140],
                'checksum': migration_checksum(140,
                                               MIGRATION_DESCRIPTIONS[140])})
            revision = 140
        if revision < 141:
            from app import console_flight_scope_labels
            from app.console_source_raw_epochs import Unavailable
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                label_storage_existed = console_flight_scope_labels.preflight(
                    connection)
                console_flight_scope_labels.install(connection)
            except Unavailable as error:
                raise ProductionMigrationError(
                    'Flight scope label storage is partial or incompatible') from error
            if (not label_storage_existed
                    and not console_flight_scope_labels.empty(connection)):
                raise ProductionMigrationError(
                    'Flight scope label storage did not install empty')
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (141, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[141],
                'checksum': migration_checksum(141,
                                               MIGRATION_DESCRIPTIONS[141])})
            revision = 141
        if revision < 142:
            from app import console_flight_private_publications
            from app.console_source_raw_epochs import Unavailable
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                publication_storage_existed = (
                    console_flight_private_publications.preflight(connection))
                console_flight_private_publications.install(connection)
            except Unavailable as error:
                raise ProductionMigrationError(
                    'Private flight publication storage is partial or incompatible') from error
            if (not publication_storage_existed
                    and not console_flight_private_publications.empty(connection)):
                raise ProductionMigrationError(
                    'Private flight publication storage did not install empty')
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (142, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[142],
                'checksum': migration_checksum(142,
                                               MIGRATION_DESCRIPTIONS[142])})
            revision = 142
        if revision < 143:
            from app import console_source_raw_closure
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            try:
                closure_storage_existed = console_source_raw_closure.preflight(
                    connection)
                console_source_raw_closure.install(connection)
            except ValueError as error:
                raise ProductionMigrationError(
                    'Raw closure v2 storage is partial or incompatible') from error
            if (not closure_storage_existed
                    and not console_source_raw_closure.empty(connection)):
                raise ProductionMigrationError(
                    'Raw closure v2 storage did not install empty')
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (143, :description, :checksum)"
            ), {'description': MIGRATION_DESCRIPTIONS[143],
                'checksum': migration_checksum(143,
                                               MIGRATION_DESCRIPTIONS[143])})
            revision = 143
        if revision < 144:
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            console_validation_evidence.install(connection)
            description = MIGRATION_DESCRIPTIONS[144]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (144, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(144, description)})
            revision = 144
        if revision < 145:
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            console_flight_board_epoch.install_anchor_storage(connection)
            description = MIGRATION_DESCRIPTIONS[145]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (145, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(145, description)})
            revision = 145
        if revision < 146:
            from app.console_generation_cleanup import migrate_v50_checkpoints
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            capacity.install(connection)
            migrate_v50_checkpoints(connection)
            description = MIGRATION_DESCRIPTIONS[146]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (146, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(146, description)})
            revision = 146
        if revision < 147:
            from app.console_generation_cleanup import migrate_v51_checkpoints
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            retention.install(connection)
            migrate_v51_checkpoints(connection)
            description = MIGRATION_DESCRIPTIONS[147]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (147, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(147, description)})
            revision = 147
        if revision < 148:
            from app.console_generation_cleanup import migrate_v52_checkpoints
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            live_inputs.install(connection)
            migrate_v52_checkpoints(connection)
            description = MIGRATION_DESCRIPTIONS[148]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (148, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(148, description)})
            revision = 148
        if revision < 149:
            from app.console_generation_cleanup import migrate_v53_checkpoints
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            capacity_basis.install(connection)
            migrate_v53_checkpoints(connection)
            description = MIGRATION_DESCRIPTIONS[149]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (149, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(149, description)})
            revision = 149
        if revision < 150:
            from app.console_generation_cleanup import migrate_v54_checkpoints
            if connection.dialect.name == 'postgresql':
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
            capacity_hierarchy.install(connection)
            migrate_v54_checkpoints(connection)
            description = MIGRATION_DESCRIPTIONS[150]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (150, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(150, description)})
            revision = 150
        if revision < 151:
            if connection.dialect.has_table(connection, "runtime_settings"):
                columns = {c["name"] for c in inspect(connection).get_columns("runtime_settings")}
                if "queue_timeline_wave_limit" not in columns:
                    connection.execute(text(
                        "ALTER TABLE runtime_settings ADD COLUMN queue_timeline_wave_limit INTEGER NOT NULL DEFAULT 10"
                    ))
            description = MIGRATION_DESCRIPTIONS[151]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (151, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(151, description)})
            revision = 151
        if revision < 152:
            from app import console_read_models as rm, console_queue_index
            for slot in (1, 2):
                owner = connection.execute(rm.control.select().where(rm.control.c.id == slot)).mappings().first()
                if owner and owner["capture_enabled"]:
                    rm._upsert(connection, rm.facts.checkpoint, dict(tenant_id=owner["tenant_id"],
                        entity_type=console_queue_index.TIER_REPLAY, cursor_id=0, done=False),
                        ("tenant_id", "entity_type"), ("cursor_id", "done"))
            prepare_transfer_queue_republication(connection)
            description = MIGRATION_DESCRIPTIONS[152]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (152, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(152, description)})
            revision = 152
        if revision < 153:
            from app import console_read_models as rm
            rm.restore_cells_index.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[153]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (153, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(153, description)})
            revision = 153
        if revision < 154:
            from app import express_priority
            express_priority.metadata.create_all(connection)
            description = MIGRATION_DESCRIPTIONS[154]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (154, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(154, description)})
            revision = 154
        if revision < 155:
            from app import incremental_pipeline
            incremental_pipeline.metadata.create_all(connection, tables=[
                incremental_pipeline.batches, incremental_pipeline.items])
            description = MIGRATION_DESCRIPTIONS[155]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (155, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(155, description)})
            revision = 155
        if revision < 156:
            from app import incremental_pipeline
            incremental_pipeline.summaries.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[156]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (156, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(156, description)})
            revision = 156
        if revision < 157:
            from app import express_decisions
            express_decisions.metadata.create_all(connection)
            description = MIGRATION_DESCRIPTIONS[157]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (157, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(157, description)})
            revision = 157
        if revision < 158:
            from app import incremental_pipeline as inc
            import json
            inc.run_owners.create(connection, checkfirst=True)
            if inspect(connection).has_table('wave_creation_configurations'):
                children = text("""SELECT pipeline_run_id, parameters_json
                    FROM wave_creation_configurations WHERE mode = :child
                    AND pipeline_run_id NOT IN (SELECT run_id FROM incremental_run_owners)""")
                for rows in connection.execute(children, {'child': inc.CHILD_MODE}).partitions(500):
                    connection.execute(inc.run_owners.insert(), [
                        dict(run_id=row.pipeline_run_id,
                             configuration_id=json.loads(row.parameters_json)['parent_configuration_id'])
                        for row in rows])
            description = MIGRATION_DESCRIPTIONS[158]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (158, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(158, description)})
            revision = 158
        if revision < 159:
            from app import incremental_pipeline as inc
            import json
            inc.batch_runs.create(connection, checkfirst=True)
            if inspect(connection).has_table('wave_creation_configurations'):
                children = text("""SELECT pipeline_run_id, parameters_json
                    FROM wave_creation_configurations WHERE mode = :child
                    AND pipeline_run_id NOT IN (SELECT run_id FROM incremental_batch_runs)""")
                for rows in connection.execute(children, {'child': inc.CHILD_MODE}).partitions(500):
                    values = []
                    for row in rows:
                        params = json.loads(row.parameters_json)
                        values.append(dict(run_id=row.pipeline_run_id, job_id=params['incremental_job_id'],
                                           priority=params['pipeline_priority']))
                    connection.execute(inc.batch_runs.insert(), values)
            description = MIGRATION_DESCRIPTIONS[159]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (159, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(159, description)})
            revision = 159
        if revision < 160:
            from app.express_window_reservation import reservation
            reservation.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[160]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (160, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(160, description)})
            revision = 160
        if revision < 161:
            from app.express_window_reservation import commit_intent
            reader = inspect(connection)
            if reader.has_table("objects") and "multipart_upload_marker" not in {
                    col["name"] for col in reader.get_columns("objects")}:
                connection.execute(text("ALTER TABLE objects ADD COLUMN multipart_upload_marker VARCHAR(32)"))
            commit_intent.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[161]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (161, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(161, description)})
            revision = 161
        if revision < 162:
            from app.transfer_resume_preference import turn
            turn.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[162]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (162, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(162, description)})
            revision = 162
        if revision < 163:
            from app.transfer_planning_rate import summary
            summary.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[163]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (163, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(163, description)})
            revision = 163
        if revision < 164:
            from app.executive_copy_estimate import metadata as copy_estimate_metadata
            copy_estimate_metadata.create_all(connection)
            description = MIGRATION_DESCRIPTIONS[164]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (164, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(164, description)})
            revision = 164
        if revision < 165:
            from app.express_window_reservation import part_requests
            part_requests.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[165]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (165, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(165, description)})
            revision = 165
        if revision < 166:
            from app.restore_object_observation import observations
            observations.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[166]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (166, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(166, description)})
            revision = 166
        if revision < 167:
            from app.restore_object_observation import rechecks, recovery
            for table in (rechecks, recovery):
                table.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[167]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (167, :description, :checksum)"
            ), {'description': description, 'checksum': migration_checksum(167, description)})
            revision = 167
        if revision < 168:
            reader = inspect(connection)
            table = "runtime_lane_control_states"
            if reader.has_table(table) and not any(c["name"] == "host_worker_cap" for c in reader.get_columns(table)):
                connection.execute(text("ALTER TABLE runtime_lane_control_states ADD COLUMN host_worker_cap INTEGER"))
            description = MIGRATION_DESCRIPTIONS[168]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (168, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(168, description)})
            revision = 168
        if revision < 169:
            from app.express_window_reservation import commit_intent
            # Never reconstruct historical evidence from mutable inventory.
            if "dispatch_fingerprint" not in {
                    col["name"] for col in inspect(connection).get_columns(commit_intent.name)}:
                connection.execute(text(
                    "ALTER TABLE express_multipart_commit_intents ADD COLUMN dispatch_fingerprint VARCHAR(64)"
                ))
            description = MIGRATION_DESCRIPTIONS[169]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (169, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(169, description)})
            revision = 169
        if revision < 170:
            from app.express_authorization import grants
            grants.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[170]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (170, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(170, description)})
            revision = 170
        if revision < 171:
            from app.express_dispatch_control import dispatch_control
            dispatch_control.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[171]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (171, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(171, description)})
            revision = 171
        if revision < 172:
            from app.express_dispatch_control import prepared_file
            prepared_file.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[172]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (172, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(172, description)})
            revision = 172
        if revision < 173:
            from app.express_import import metadata as express_import_tables
            express_import_tables.create_all(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[173]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (173, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(173, description)})
            revision = 173
        if revision < 174:
            from app.source_wave_statistics import points
            points.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[174]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (174, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(174, description)})
            revision = 174
        if revision < 175:
            from app.raiju_throughput import points
            points.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[175]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (175, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(175, description)})
            revision = 175
        if revision < 176:
            from app.wave_configuration_totals import jobs
            jobs.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[176]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (176, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(176, description)})
            revision = 176
        if revision < 177:
            from app.express_import import monitor
            monitor.create(connection, checkfirst=True)
            description = MIGRATION_DESCRIPTIONS[177]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (177, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(177, description)})
            revision = 177
        if revision < 178:
            retire_legacy_express(connection)
            description = MIGRATION_DESCRIPTIONS[178]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (178, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(178, description)})
            revision = 178
        if revision < 179:
            from app import express_discovery
            express_discovery.metadata.create_all(connection)
            description = MIGRATION_DESCRIPTIONS[179]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (179, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(179, description)})
            revision = 179
        if revision < 180:
            from app import express_revisions
            express_revisions.metadata.create_all(connection)
            description = MIGRATION_DESCRIPTIONS[180]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (180, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(180, description)})
            revision = 180
        if revision < 181:
            reader = inspect(connection)
            for table, name, kind in (("objects", "publication_job_id", "BIGINT"),
                                      ("express_discovery_cycles", "isolated", "BOOLEAN")):
                if reader.has_table(table) and name not in {col["name"] for col in reader.get_columns(table)}:
                    connection.execute(text(f"ALTER TABLE {table} ADD COLUMN {name} {kind}"))
            description = MIGRATION_DESCRIPTIONS[181]
            connection.execute(text(
                f"INSERT INTO {REVISION_TABLE} (version, description, checksum) VALUES (181, :description, :checksum)"
            ), {"description": description, "checksum": migration_checksum(181, description)})
            revision = 181
        if revision >= 3:
            ensure_revision_checksums(connection)
        if revision != PRODUCTION_SCHEMA_VERSION:
            raise ProductionMigrationError(f"No migration path from revision {revision}")
    return revision


def retire_legacy_express(connection):
    """Require settlement before removing the only recovery path, under the migration lock."""
    import json
    from app import express_dispatch_control as old, main as m
    from app.express_authorization import grants
    from app.express_window_reservation import reservation, commit_intent

    def singleton(table):
        return connection.execute(select(table).where(table.c.id == 1).with_for_update()).first()

    preparation = singleton(grants)
    dispatch = singleton(old.dispatch_control)
    prepared = singleton(old.prepared_file)
    obj, q = m.ObjectRecord, m.TransferQueueItem
    targets = {(row.source_id, row.job_id) for row in (prepared, dispatch) if row}
    # Pre-UI builds could freeze a batch without the singleton control row.
    # Scan only wave metadata, never the source inventory.
    wave, batch = m.Wave, m.incremental_pipeline.batch_runs
    policies = m.express_priority.policies
    if (connection.scalar(select(policies.c.wave_id).where(policies.c.priority == 0).limit(1)) is not None
            or connection.scalar(select(batch.c.run_id).where(batch.c.priority == 0).limit(1)) is not None):
        pending = select(wave.id, wave.source_id, batch.c.job_id).outerjoin(
            batch, batch.c.run_id == wave.pipeline_run_id).where(
                wave.planner_mode != 'P0_IMPORT', wave.status.not_in(('COMPLETED', 'VERIFIED', 'SUPERSEDED')),
                (batch.c.priority == 0) | wave.id.in_(select(policies.c.wave_id).where(policies.c.priority == 0)))
        for wid, source_id, job_id in connection.execute(pending):
            if (source_id, job_id) not in targets:
                raise ProductionMigrationError(f"Legacy P0 wave #{wid}: unresolved pilot before update")
    for source_id, job_id in targets:
        settled = select(obj.id).where(
            obj.id == old._only_object(job_id), obj.source_id == source_id, old._delivered(),
            ~select(q.id).where(q.object_id == obj.id, (
                (q.state == 'LEASED') | q.lease_token.is_not(None) | q.lease_owner.is_not(None)
                | q.lease_expires_at.is_not(None) | q.id.in_(select(reservation.c.item_id)))).exists(),
            ~select(commit_intent.c.token).where(commit_intent.c.object_id == obj.id).exists())
        if connection.scalar(settled) is None:
            raise ProductionMigrationError(
                f"Legacy P0 job #{job_id}: confirm OCI delivery and settle checkpoints before updating")

    def audit(row, kind):
        connection.execute(m.ConsoleAuthAuditEvent.__table__.insert().values(
            event_type=kind, target=f"source:{row.source_id}",
            detail_json=json.dumps(dict(revision=row.revision + 1, reason="PILOT_RETIRED"))))

    if dispatch and dispatch.revoked_at is None:
        connection.execute(old.dispatch_control.update().where(old.dispatch_control.c.id == 1)
                           .values(revision=dispatch.revision + 1, revoked_at=m.utcnow()))
        audit(dispatch, "EXPRESS_DISPATCH_REVOKED")
    if preparation and preparation.proposal is not None:
        connection.execute(grants.update().where(grants.c.id == 1)
                           .values(revision=preparation.revision + 1, proposal=None))
        audit(preparation, "EXPRESS_PREPARATION_REVOKED")


def prepare_transfer_queue_republication(connection):
    """Two known control slots; project/wave enumeration stays in Root turns.

    Existing object cells already carry failure counts/bytes. Only published
    DTOs need the new serializer fields and per-wave monitor points; do not
    replay the object inventory or change any existing reader approval.
    """
    from sqlalchemy import select, update
    from app import console_read_models as rm
    for slot in (1, 2):
        control = connection.execute(select(rm.control).where(rm.control.c.id == slot)).mappings().first()
        if control is None or not control['capture_enabled']:
            continue
        stamp = rm.now()
        rm._upsert(connection, rm.facts.panel_jobs, [dict(tenant_id=control['tenant_id'],
            family='transfer-queue', scope_id=0, queued_at=stamp, due_at=stamp,
            attempts=0, error_code=None, requested_version=control['version'])],
            ('tenant_id', 'family', 'scope_id'), ('requested_version',))
        connection.execute(update(rm.facts.panel_bootstrap).where(
            rm.facts.panel_bootstrap.c.tenant_id == control['tenant_id']).values(
                project_cursor=0, projects_done=False, wave_cursor=0, waves_done=False))


def ensure_restore_monitor_column(connection, *, add=True):
    """Add the canonical nullable field; never scan/rewrite wave/domain rows."""
    from sqlalchemy import DateTime
    if not connection.dialect.has_table(connection, 'waves'):
        return
    columns = {column['name']: column for column in inspect(connection).get_columns('waves')}
    column = columns.get('restore_monitor_dismissed_at')
    if column is None:
        if add:
            connection.execute(text('ALTER TABLE waves ADD COLUMN restore_monitor_dismissed_at TIMESTAMP WITH TIME ZONE'))
    else:
        known_type = isinstance(column['type'], DateTime)
        if connection.dialect.name == 'sqlite' and not known_type:
            # SQLite reflects main's exact TIMESTAMP WITH TIME ZONE spelling
            # as NUMERIC. Accept that declared type, NOT arbitrary NUMERIC or
            # an INTEGER/text replacement masquerading as the canonical field.
            declared = next((row[2] for row in connection.exec_driver_sql('PRAGMA table_info("waves")')
                if row[1] == 'restore_monitor_dismissed_at'), None)
            known_type = declared is not None and ' '.join(declared.upper().split()) == 'TIMESTAMP WITH TIME ZONE'
        if (not known_type or not column['nullable']
                or connection.dialect.name == 'postgresql' and not column['type'].timezone):
            raise ProductionMigrationError('Unsupported waves.restore_monitor_dismissed_at column')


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
