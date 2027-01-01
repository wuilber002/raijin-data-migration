"""Shared panel builders consume incremental cells, never an object scan.

The context exists only in the admitted consolidator transaction. HTTP readers
receive a published response, not a second calculation. Existing serializers
remain authoritative for labels, permissions and the public field layout.
"""

from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from collections import defaultdict
from datetime import timedelta
import json
import re
import time
from threading import Lock
from weakref import WeakKeyDictionary

from sqlalchemy import and_, delete, event, func, inspect, literal, or_, select, text, update
from sqlalchemy.orm import Session
from fastapi.encoders import jsonable_encoder

from app import console_read_facts as facts

_active = ContextVar("console_panel_builder", default=None)
_reference_time = ContextVar("console_panel_reference_time", default=None)
_http_reads = ContextVar("console_projection_http_reads", default=None)
_point_read = ContextVar("console_projection_point_read", default=None)
_repair_lock = Lock()
_repair_deadlines = WeakKeyDictionary()
_repair_cursors = WeakKeyDictionary()
_global_repair_cursors = WeakKeyDictionary()
FAMILIES = {"sources", "source-summary", "projects", "project-summary", "waves", "discovery-queue", "source-report", "deep-audits", "active-operations", "transfer-queue", "operational-alerts", "operations", "observability", "console-security", 'wave-cost','pipeline-history'}
# Parent reports have a paged producer/reference, NEVER a generic serializer
# that walks an entire source/project inside one Root unit.
PARENT_FAMILIES = frozenset({'source-cost', 'project-cost'})
# Complete report parents have their own bounded publication and independent
# comparison gate. Registration must never enroll the generic DTO builder.
REPORT_FAMILIES = frozenset({'wave-report'})
SOURCE_REPORT_FAMILIES = frozenset({'source-completion','source-throughput'})
DETAIL_FAMILIES = frozenset({'observability-details','console-sessions'})
PAGED_FAMILIES = frozenset({'restore-monitor'})
READERS = FAMILIES | PARENT_FAMILIES | REPORT_FAMILIES | SOURCE_REPORT_FAMILIES | DETAIL_FAMILIES | PAGED_FAMILIES
COMPARISON_WAIT_FAMILIES = frozenset({'operations', 'transfer-queue'})
INTERNAL_FAMILIES = frozenset({'source-report-wave','restore-monitor-wave','pipeline-wave','pipeline-run','flight-board-wave','source-summary-light'})
PROGRESS_FAMILIES = {"transfer": frozenset({"transfer-queue", "operational-alerts", "operations", "observability", 'restore-monitor-wave'}), "audit": frozenset({"deep-audits"}),
                     "mixed": frozenset({"transfer-queue", "deep-audits", "operational-alerts", "operations", "observability", 'restore-monitor-wave'}),
                     "security": frozenset({"console-security"}), 'cost': frozenset(), 'report': frozenset()}
PROGRESS_FAMILIES['copy_checkpoint'] = PROGRESS_FAMILIES['transfer'] | {
    'source-report', 'source-report-wave'}
# The active-operations DTO also reads the worker name, outside the task ledger.
PROGRESS_FAMILIES['transfer_heartbeat'] = frozenset({
    'active-operations', 'operations', 'observability', 'operational-alerts'})


def valid_scope(family, identity):
    if family not in READERS or type(identity) is not int or identity < 0:
        return False
    if family in PAGED_FAMILIES: return identity<2**63
    if family in SOURCE_REPORT_FAMILIES: return 0<identity<2**63
    if family in REPORT_FAMILIES:
        return identity < 2**63  # zero selects inherited global policy, not DTO #0
    if family in {"operational-alerts", "observability", "console-security"} | DETAIL_FAMILIES:
        return identity == 0
    if family in {"discovery-queue", "deep-audits", "active-operations", "transfer-queue", "operations"}:
        return True  # zero is the global queue; positive is a project ID
    return (family in {"sources", "projects"}) == (identity == 0)


def reference_time():
    return _reference_time.get()


@contextmanager
def observe_http_reads():
    # The mutable per-request holder is inherited by FastAPI's sync worker
    # thread, but never shared with another request or background builder.
    reads = []
    token = _http_reads.set(reads)
    try:
        yield reads
    finally:
        _http_reads.reset(token)


def note_http_read(info):
    reads = _http_reads.get()
    if reads is not None:
        value = dict(info)
        # SQLite returns naive UTC for TIMESTAMP while PostgreSQL preserves
        # tzinfo. Composite responses must order actual instants, not mixed
        # aware/naive Python values or differently formatted strings.
        if 'computed_at' in value:
            value['computed_at'] = facts.timestamp(value['computed_at'])
        reads.append(value)


@contextmanager
def at_time(stamp):
    token = _reference_time.set(facts.timestamp(stamp))
    try:
        yield
    finally:
        _reference_time.reset(token)


def current(session):
    value = _active.get()
    return value if value is not None and value.session is session else None


def current_connection(connection):
    """Internal transaction identity, not a caller-controlled reader flag."""
    value = _active.get()
    return value if value is not None and value.connection is connection else None


class View:
    def __init__(self, connection, tenant, session):
        self.connection, self.tenant, self.session = connection, tenant, session
        self.cache = {}
        budget = connection.info.get('console_projection_budget')
        self.deadline = budget[1] if budget and budget[0] is connection.get_transaction() else None

    def cost_quantities(self, scope, identity):
        """One shared as-of instant and exact quantities, never raw objects."""
        from app import console_read_models as models
        stamp = reference_time() or self.cache.setdefault('cost_reference_time', models.now())
        key = ('cost_quantities', scope, identity, stamp)
        if key not in self.cache:
            control = models.state(self.connection)
            if control['tenant_id'] != self.tenant:
                raise models.ProjectionUnavailable('Namespace de custo incompatível com a publicação.')
            self.cache[key] = models.cost_units.quantities(self.connection, control, scope, identity, stamp)
        return self.cache[key]

    def cost_inputs(self, source):
        """Freeze small financial inputs for this publication, not per browser.

        A price change between two wave valuations must not produce a source
        total with mixed contracts. A later publication receives a new View.
        Nothing is seeded, refreshed from the cloud or mutated here.
        """
        from app import main
        if 'cost_settings' not in self.cache:
            self.cache['cost_settings'] = main.cost_settings_for_read(self.session)
        pricing_key, public_key = ('cost_pricing', source.aws_connection_id), ('cost_public', source.aws_region)
        if pricing_key not in self.cache:
            self.cache[pricing_key] = (main.pricing_for_read(self.session, source.aws_connection_id)
                if source.aws_connection_id else None)
        if public_key not in self.cache:
            self.cache[public_key] = main.global_pricing_summary(self.session, source.aws_region)
        return self.cache[pricing_key], self.cache[public_key], self.cache['cost_settings']

    def cost_input_versions(self, source, wave):
        from app import console_read_models as models
        from app.console_cost_inputs import publication_versions, require_applied
        control = models.state(self.connection)
        if control['tenant_id'] != self.tenant:
            raise models.ProjectionUnavailable('Namespace de custo incompatível com a publicação.')
        pricing, public, settings = self.cost_inputs(source)
        versions = publication_versions(source, wave, settings, pricing, public, connection=source.aws_connection)
        require_applied(self.connection, control, source, wave, pricing, versions)
        return versions

    def point_details(self, name, identities, columns, *, failed_wave_id=None):
        """Only bounded identities selected by derived indexes may cross here.

        This private builder adapter is not a general SQL escape hatch: table,
        fields, predicate and maximum batch are fixed before executing it.
        Numeric progress comes from the applied ledger, not this detail read.
        """
        from app import main
        allowed = {"objects": {"id", "object_key"}, "transfer_queue_items": {
            "id", "decision_reason", "priority_details_json", "predicted_transfer_seconds",
            "state", "dispatch_batch_id", "lease_expires_at"}}
        identities = list(set(identities))
        if name not in allowed or not set(columns) <= allowed[name] or not columns:
            raise ValueError("Unsupported projection detail fields")
        if failed_wave_id is not None and (name != 'transfer_queue_items'
                or type(failed_wave_id) is not int or failed_wave_id <= 0
                or not set(columns) <= {'id', 'decision_reason', 'priority_details_json'}):
            raise ValueError('Invalid failed-wave detail scope')
        if len(identities) > 512 or any(type(identity) is not int or identity <= 0 for identity in identities):
            raise ValueError("Invalid projection detail identities")
        if not identities:
            return []
        table = main.ObjectRecord.__table__ if name == "objects" else main.TransferQueueItem.__table__
        query = select(*(table.c[field] for field in columns)).where(table.c.id.in_(identities))
        if failed_wave_id is not None:
            # The applied index may lag a correction/deletion. Never sample
            # another wave's current provider evidence through an old ID.
            query = query.where(table.c.wave_id == failed_wave_id, table.c.state == 'FAILED')
        token = _point_read.set((self.connection, name))
        try:
            return list(self.connection.execute(query).mappings())
        finally:
            _point_read.reset(token)

    def restore_checkpoint_details(self, identities):
        """Verify pending progress by PK only; never use live bytes for the forecast."""
        from app.main import ObjectRecord
        ids = set(identities)
        if (current(self.session) is not self or len(ids) > 512
                or any(type(i) is not int or i <= 0 for i in ids)):
            raise ValueError('Invalid restore checkpoint identities')
        if not ids:
            return {}
        c = ObjectRecord.__table__.c
        query = select(c.id, c.source_id, c.wave_id, c.size_bytes, c.state, c.is_current_revision,
                       c.storage_class, c.archive_status, c.restore_requested_at, c.restored_at,
                       c.restore_expires_at, c.transfer_progress_bytes, c.transferred_at,
                       c.delivery_integrity_status, c.delivery_integrity_verified_at).where(c.id.in_(ids))
        token = _point_read.set((self.connection, 'objects'))
        try:
            return {row.id: row for row in self.connection.execute(query).mappings()}
        finally:
            _point_read.reset(token)

    def report_object_details(self, identities, wave_id):
        """At most twenty derived member IDs, fixed bounded revision metadata."""
        from app import main
        from app.console_report_object_sample import LIMIT, TEXT_BOUNDS
        identities = sorted(set(identities))
        if (current(self.session) is not self or type(wave_id) is not int or wave_id < 1
                or len(identities) > LIMIT or any(type(identity) is not int or identity < 1 for identity in identities)):
            raise ValueError('Invalid report sample point identities')
        if not identities:
            return []
        from sqlalchemy import func, union_all
        table = main.ObjectRecord.__table__
        query = select(table.c.id, table.c.source_id, table.c.wave_id, table.c.size_bytes, table.c.last_modified,
            *(func.substr(table.c[name], 1, limit+1).label(name) for name, limit in TEXT_BOUNDS.items()))
        token = _point_read.set((self.connection, 'objects'))
        try:
            # Exact-PK branches keep work bounded even when a wave/namespace
            # is small relative to another and planner estimates are skewed.
            points = union_all(*(query.where(table.c.id == identity, table.c.wave_id == wave_id) for identity in identities))
            return list(self.connection.execute(points).mappings())
        finally:
            _point_read.reset(token)

    def cell(self, scope, identity, dimension):
        """One exact PK, never all private historical global dimensions."""
        from app.console_read_models import cells
        key = ('cell', scope, identity, dimension)
        if key not in self.cache:
            raw = self.connection.scalar(select(cells.c.metrics_json).where(
                cells.c.tenant_id == self.tenant, cells.c.scope_type == scope,
                cells.c.scope_id == identity, cells.c.dimension == dimension))
            self.cache[key] = json.loads(raw) if raw is not None else {}
        return self.cache[key]

    def groups(self, scope, identity):
        if scope == 'global':
            raise ValueError('Global dimensions require exact cell reads, not historical enumeration')
        from app.console_read_models import cells
        key = (scope, identity)
        if key not in self.cache:
            self.cache[key] = {dim: json.loads(raw) for dim, raw in self.connection.execute(
                select(cells.c.dimension, cells.c.metrics_json).where(cells.c.tenant_id == self.tenant,
                    cells.c.scope_type == scope, cells.c.scope_id == identity))}
        return self.cache[key]

    def preload_groups(self, scope, identities):
        """Fetch compact cells in bounded PK batches, not N source round trips."""
        if scope == 'global':
            raise ValueError('Global dimensions require exact cell reads, not historical enumeration')
        from app.console_read_models import cells
        pending = sorted({identity for identity in identities if (scope, identity) not in self.cache})
        for offset in range(0, len(pending), 512):
            page = pending[offset:offset+512]
            grouped = {identity: {} for identity in page}
            for identity, dimension, raw in self.connection.execute(select(
                cells.c.scope_id, cells.c.dimension, cells.c.metrics_json).where(
                    cells.c.tenant_id == self.tenant, cells.c.scope_type == scope, cells.c.scope_id.in_(page))):
                grouped[identity][dimension] = json.loads(raw)
            self.cache.update({(scope, identity): values for identity, values in grouped.items()})

    def totals(self, scope, identity, *, all_revisions=False):
        result = defaultdict(int)
        prefix = "all:" if all_revisions else "current:"
        for name, values in self.groups(scope, identity).items():
            if name.startswith(prefix):
                for field, value in values.items():
                    result[field] += value
        return result

    def source_rows(self, identity):
        groups = self.groups("source", identity)
        rows = []
        for dimension, values in groups.items():
            if not dimension.startswith("all:"):
                continue
            _, state, tier = dimension.split(":", 2)
            current_values = groups.get("current:" + state + ":" + tier, {})
            for is_current, entry in ((True, current_values), (False, {
                key: values.get(key, 0) - current_values.get(key, 0) for key in values})):
                if entry.get("objects"):
                    rows.append((None if tier == "UNKNOWN" else tier, state, is_current,
                        entry["objects"], entry.get("bytes", 0), entry.get("delivery_accepted_objects", 0)))
        return rows

    def metadata(self, source_id, kind):
        result = []
        prefix = "meta:" + kind + ":"
        for dimension, values in self.groups("source", source_id).items():
            if dimension.startswith(prefix):
                state, subtype = dimension[len(prefix):].split(":", 1)
                result.append((state, subtype, values))
        return result

    def change_counts(self, source_id):
        result = defaultdict(int)
        pending = 0
        for state, _kind, values in self.metadata(source_id, "discovery_changes"):
            result[state] += values["objects"]
            pending += values.get("pending", 0)
        return dict(result), int(pending)

    def latest(self, model, kind, source_id, **filters):
        key = (kind, source_id, tuple(sorted((name, str(value)) for name, value in filters.items())))
        if key not in self.cache:
            if kind=='dynamic_pipeline_runs':
                from app import console_pipeline_order
                active=filters.get('scheduled') is True and set(filters.get('exclude_states',()))=={'COMPLETED','HISTORICAL'}
                if filters and not active:raise ValueError('Unsupported source pipeline metadata filter')
                self.cache[key]=console_pipeline_order.head(self.session,model,source_id,only_active=active)
                return self.cache[key]
            ids = facts.recent(self.connection, self.tenant, kind, "source", source_id, **filters)
            self.cache[key] = self.session.get(model, ids[0]) if ids else None
        return self.cache[key]

    def newest_change(self, source_id):
        return facts.edge(self.connection, self.tenant, "discovery_changes", "source", source_id,
                          "observed_at", last=True, pending=True)

    def wave_edge(self, wave_id, field, last=False):
        values = self.cache.get(('wave-edges', wave_id))
        if values is not None:
            return values[field, last]
        return facts.edge(self.connection, self.tenant, 'objects', 'wave', wave_id, field, last=last)

    def timing(self, wave_id, *, totals=None):
        get = lambda field, last=False: self.wave_edge(wave_id, field, last)
        requested, first, last = get("requested_at"), get("restored_at"), get("restored_at", True)
        totals = self.totals("wave", wave_id, all_revisions=True) if totals is None else totals
        requested_count, available = totals["restore_requested_objects"], totals["restore_available_objects"]
        span = max(0, int((last - first).total_seconds())) if last and first else None
        return {"requested_at": requested, "first_available_at": first, "last_available_at": last,
            "earliest_expiry_at": get("expires_at"), "latest_expiry_at": get("expires_at", True),
            "expired_objects": totals["expired_objects"], "requested_objects": requested_count,
            "available_objects": available, "pending_objects": max(0, requested_count - available),
            "restore_elapsed_seconds": max(0, int((last-requested).total_seconds())) if last and requested else None,
            "average_availability_interval_seconds": round(span / (available-1), 2) if span is not None and available > 1 else None}

    def project_inventory(self, identities):
        grouped = defaultdict(lambda: defaultdict(int))
        for identity in identities:
            for dim, values in self.groups("source", identity).items():
                if dim.startswith("current:"):
                    tier = dim.split(":", 2)[2]
                    for field, value in values.items():
                        grouped[tier][field] += value
        return [(None if tier == "UNKNOWN" else tier, values["objects"], values["bytes"],
                 values["transferred_objects"], values["transferred_bytes"], values["verified_objects"], values["failed_objects"])
                for tier, values in grouped.items()]

    def wave_inputs(self, source_id):
        from app import main
        waves = list(self.session.scalars(select(main.Wave).where(main.Wave.source_id == source_id).order_by(main.Wave.id)))
        executed, progressed, transferring, ready, verifying = set(), set(), set(), set(), set()
        rows, timings = [], {}
        for index, wave in enumerate(waves):
            if index % 100 == 0:
                identities = [item.id for item in waves[index:index+100]]
                self.preload_groups('wave', identities)
                batch = facts.wave_edges(self.connection, self.tenant, identities)
                if len(batch) != len(identities):
                    from app.console_read_models import ProjectionUnavailable
                    raise ProjectionUnavailable('Wave removida durante a preparação da lista.')
                self.cache.update({('wave-edges', key): value for key, value in batch.items()})
            groups = self.groups("wave", wave.id)
            totals = self.totals("wave", wave.id, all_revisions=True)
            for dimension, values in groups.items():
                if dimension.startswith("meta:tasks:"):
                    _, _, state, kind = dimension.split(":", 3)
                    if values.get("attempted"):
                        executed.add(wave.id)
                    if state in {"READY", "RUNNING"} and kind == "VERIFY_WAVE" and values.get("objects"):
                        verifying.add(wave.id)
                elif dimension.startswith("all:") and dimension.split(":", 2)[1] != "WAVE_ASSIGNED" and values.get("objects"):
                    progressed.add(wave.id)
                elif dimension.startswith("queue:") and values.get("objects"):
                    state = dimension.split(":", 1)[1]
                    if state == "LEASED":
                        transferring.add(wave.id)
                    elif state in {"AVAILABLE", "READY", "MULTIPART_RESUME", "RETRY_WAIT"}:
                        ready.add(wave.id)
            started = self.wave_edge(wave.id, 'started_at')
            completed = self.wave_edge(wave.id, 'completed_at', True)
            rows.append((wave, totals["objects"], totals["bytes"], started, completed,
                         totals["transferred_objects"], totals["transferred_bytes"]))
            timing = self.timing(wave.id, totals=totals)
            if timing["requested_at"] is not None:
                timings[wave.id] = {key: timing[key] for key in ("requested_at", "first_available_at",
                    "last_available_at", "earliest_expiry_at", "restore_elapsed_seconds")}
        return executed, progressed, transferring, ready, verifying, rows, timings


@contextmanager
def building(connection, tenant):
    # Binding to the caller's transaction keeps cells, metadata, response and
    # acknowledgement atomic. Serializers may NOT commit or flush domain state.
    session = Session(bind=connection, autoflush=False, expire_on_commit=False, join_transaction_mode="rollback_only")
    def forbid_write(*_args, **_kwargs):
        raise RuntimeError("A console panel builder attempted a domain write")
    session.commit = forbid_write
    session.flush = forbid_write
    view = View(connection, tenant, session)
    from app import console_read_models as models
    derived_names = set().union(*(set(item.tables) for item in (models.metadata, models.inventory.metadata,
        facts.metadata, models.scopes.metadata, models.queue_index.metadata, models.membership.metadata,
        models.event_recovery.metadata, models.cost_units.metadata, models.cost_publications.metadata,
        models.cost_parent_builds.metadata, models.cost_frames.metadata, models.cost_wave_frames.metadata,
        models.cost_parents.metadata, models.cost_parents.comparison_metadata, models.report_vectors.metadata,
        models.pipeline_history.metadata, models.observability_navigation.metadata, models.flight_lane_inputs.metadata)))
    token = _active.set(view)
    def guard(_connection, _cursor, statement, *_args):
        normalized = " ".join(statement.lower().split())
        mutation = re.search(r'\b(?:insert into|update|delete from|alter table|drop table|create table) ["`]?([a-z_]+)', normalized)
        if mutation and mutation.group(1) not in derived_names:
            raise RuntimeError("A console panel builder attempted a domain write")
        # A missed branch must fail the transaction, not quietly restore an
        # inventory scan inside a background serializer.
        match = re.search(r'\b(?:from|join)\s+(?:["`]?\w+["`]?\.)?["`]?(objects|transfer_queue_items|console_auth_audit_events|console_login_attempts|console_sessions|console_users)\b', normalized)
        if match and _point_read.get() != (connection, match.group(1)):
            raise RuntimeError("Panel builder attempted an inventory/backlog query")
    event.listen(connection, "before_cursor_execute", guard)
    try:
        yield view
    finally:
        event.remove(connection, "before_cursor_execute", guard)
        _active.reset(token)
        session.close()


def _panel_health(payload, job, blocked):
    from app import console_read_models as models
    if blocked:
        payload["read_model"]["availability"] = "STALE"
        payload["read_model"]["reason_codes"] = list(payload["read_model"]["reason_codes"]) + ["MEMBERSHIP_CHANGES_PENDING"]
    if job and (job["error_code"] or models._age(job["queued_at"]) > 15):
        payload["read_model"]["availability"] = "STALE"
        payload["read_model"]["reason_codes"] = list(payload["read_model"]["reason_codes"]) + [
            "MEMBERSHIP_CHANGES_PENDING" if job["error_code"] == "MEMBERSHIP_PENDING" else
            "EVENT_RECOVERY_PENDING" if job["error_code"] == "EVENT_RECOVERY_PENDING" else
            'COST_INPUT_PENDING' if job['error_code'] == 'COST_PENDING' else
            'ARCHIVE_PENDING' if job['error_code'] == 'ARCHIVE_PENDING' else
            job['error_code'] if job['error_code'] in {'PIPELINE_INPUT_PENDING', 'FLIGHT_BOARD_INPUT_PENDING'} else
            "PANEL_BUILD_ERROR" if job["error_code"] else "PANEL_LAG"]
    payload["read_model"]["reason_codes"] = list(dict.fromkeys(payload["read_model"]["reason_codes"]))


def project_wave_batch(session, project_id, requested):
    """Share metadata within a page. Defer missing or changing points to read()."""
    from sqlalchemy import case, func
    from app import console_read_models as models, console_wave_list_pages as pages, main

    if (not 2 <= len(requested) <= 100 or current(session) is not None
            or session.info.get('console_projection_validation') or models.generation_context.slot() != 1):
        return {}
    connection = session.connection()
    control = models.state(connection)
    if not control['baseline_complete']:
        return {}
    cohort = models.scopes.configuration(connection)['source_ids']
    ids = [i for i in requested if cohort is None or i in cohort]
    if not ids:
        return {}
    tenant = control['tenant_id']
    s, r, jobs = models.snapshots.c, models.routes.c, facts.panel_jobs.c
    cell, pending = models.cells.c, models.membership.pending.c
    enabled = select(r.enabled).where(r.tenant_id == models.route_owner(control), r.route == 'waves',
        or_(r.scope_id == s.scope_id, r.scope_id == 0)).order_by(r.scope_id.desc()).limit(1).scalar_subquery()
    barriers = []
    for owner in models.capture_namespace.input_tenants(control):
        for predicate in (pending.source_id == s.scope_id, pending.previous_source_id == s.scope_id,
                          pending.source_id.is_(None)):
            # Correlated scalar LIMIT keeps PostgreSQL from hashing an entire backlog.
            barriers.append(select(pending.entity_id).where(pending.tenant_id == owner, predicate)
                            .order_by(pending.entity_id).limit(1).scalar_subquery().is_not(None))
    health = models.projection_health(connection, control)
    ready = models.membership.ready(connection, tenant)
    # Don't decompress an indexed document to probe its size. Fetch at most
    # two indexed publications separately, using their stamped block reader.
    budget = 8192
    unindexed = select(cell.dimension).where(cell.tenant_id == tenant, cell.scope_type == pages.SCOPE,
        cell.scope_id == s.scope_id).limit(1).scalar_subquery().is_(None)
    query = select(s.tenant_id, s.scope_type, s.scope_id, s.contract_version, s.generation, s.version, s.computed_at,
        case((unindexed, func.substr(s.payload_json, 1, budget+1))).label('body'), jobs.error_code, jobs.queued_at,
        or_(*barriers).label('blocked')).select_from(models.snapshots).join(
            main.Source, main.Source.id == s.scope_id).outerjoin(facts.panel_jobs, and_(
                jobs.tenant_id == tenant, jobs.family == 'waves', jobs.scope_id == s.scope_id)).where(
        main.Source.migration_project_id == project_id, enabled.is_(True),
        s.tenant_id == tenant, s.scope_type == 'ui/waves', s.scope_id.in_(ids),
        s.contract_version == models.CONTRACT_VERSION, s.generation == control['generation'],
        s.version.between(0, control['version']))
    result = {}
    indexed_left = 2
    for row in connection.execute(query).mappings():
        identity = row['scope_id']
        expected = requested[identity]
        try:
            if row['body'] is None and indexed_left:
                indexed_left -= 1
                payload = pages.read(connection, row, expected[0]-1, len(expected))
            elif row['body'] is not None and len(row['body']) <= budget:
                payload = pages.decode_small(row['body'], expected[0]-1, len(expected))
            else:
                continue
        except (ValueError, TypeError, KeyError, RecursionError):
            continue
        if [item['id'] for item in payload['items']] != expected:
            continue
        payload['read_model'] = {key: row[key] for key in ('contract_version','generation','version','computed_at')}
        payload['read_model'].update(availability=health['availability'], reason_codes=list(health['reason_codes']))
        _panel_health(payload, row if row['queued_at'] is not None else None, not ready or row['blocked'])
        result[identity] = payload
    if not result:
        return {}
    # Recheck project ownership and effective rollout for all returned
    # sources in the final control query, including multi-block reads.
    c = models.control.c
    allowed = select(r.enabled).where(r.tenant_id == models.route_owner(control), r.route == 'waves',
        or_(r.scope_id == main.Source.id, r.scope_id == 0)).order_by(
            r.scope_id.desc()).limit(1).correlate(main.Source).scalar_subquery()
    valid = connection.scalars(select(main.Source.id).select_from(main.Source).join(
        models.control, c.id == 1).where(
            c.tenant_id == tenant, c.generation == control['generation'],
            c.capture_tenant_id == control['capture_tenant_id'], c.baseline_complete.is_(True),
            main.Source.id.in_(result.keys()), main.Source.migration_project_id == project_id, allowed.is_(True)))
    if set(valid) != result.keys():
        raise models.PublicationChanged('A publicação das waves do projeto mudou durante a consulta.')
    return result


def _dashboard_job(connection, current, family, identity, generation):
    """Fence the selected publication against a concurrent scoped or global rollback."""
    from app import console_read_models as models
    control, jobs = models.control, facts.panel_jobs
    enabled = models.effective_route_flag(family, identity, fallback_global=True)
    # Reuse the job lookup so validating the final policy costs no extra trip.
    row = connection.execute(select(jobs.c.queued_at, jobs.c.error_code).select_from(
        control.outerjoin(jobs, and_(jobs.c.tenant_id == control.c.tenant_id,
            jobs.c.family == family, jobs.c.scope_id == identity))).where(
        control.c.id == models.generation_context.slot(),
        control.c.tenant_id == current['tenant_id'], control.c.generation == generation,
        enabled.is_(True))).mappings().first()
    if row is None:
        raise models.PublicationChanged('PANEL_PUBLICATION_CHANGED')
    return row if row['queued_at'] is not None else None


def read(session, family, identity=0, *, wave_page=None):
    from app import console_read_models as models
    from fastapi import HTTPException
    if current(session) is not None or session.info.get("console_projection_validation"):
        return None
    if family == 'source-report':
        from app import console_source_report_pages
        return console_source_report_pages.read(session,identity)
    if family in SOURCE_REPORT_FAMILIES:
        if family=='source-throughput':
            from app import console_source_series_reader as publication
            return publication.read(session,identity,180)
        from app import console_source_completion_publication as publication
        return publication.read(session,identity)
    if family in REPORT_FAMILIES:
        from app import console_wave_report_publication as publication
        return publication.read(session, identity)
    if family != 'source-summary-light' and not models.route_enabled(session.connection(), family, identity, fallback_global=True):
        return None
    if family in {"source-summary", "source-summary-light", "waves", "source-report"} and session.connection().execute(
            text("SELECT id FROM sources WHERE id=:id"), {"id": identity}).first() is None:
        # A delayed deletion job must not make an orphan snapshot look like a
        # source that still exists. This is a metadata PK seek, not a rebuild.
        raise HTTPException(status_code=404, detail="Source not found")
    if family == 'wave-cost' and session.connection().execute(text('SELECT id FROM waves WHERE id=:id'), {'id': identity}).first() is None:
        raise HTTPException(status_code=404, detail='Wave not found')
    try:
        payload = models.published_payload(session.connection(), "ui/" + family, identity,
            **({'wave_page': wave_page} if wave_page is not None else {}))
        if family == 'wave-cost' and not models.cost_publications.valid_payload(payload, identity):
            raise models.ProjectionUnavailable('Estimativa persistida incompatível ou inválida; necessária revisão administrativa.')
        current_control = models.state(session.connection())
        blocked = models.membership.panel_blocked(
            session.connection(), current_control["tenant_id"], family, identity)
        if family in GLOBAL_OPERATIONAL_PANELS:
            job = _dashboard_job(session.connection(), current_control, family, identity,
                                 payload['read_model']['generation'])
        else:
            job = session.connection().execute(select(facts.panel_jobs).where(
                facts.panel_jobs.c.tenant_id == current_control["tenant_id"],
                facts.panel_jobs.c.family == family, facts.panel_jobs.c.scope_id == identity)).mappings().first()
        if family == 'source-summary-light' and payload.pop(LIGHT_INVENTORY_KEY, None) != LIGHT_INVENTORY_VERSION:
            payload['read_model']['availability'] = 'STALE'
            payload['read_model']['reason_codes'] = list(payload['read_model']['reason_codes']) + ['INVENTORY_UPGRADE_PENDING']
        if family == 'source-summary-light' and models.capture_namespace.pending(
                session.connection(), models.state(session.connection())['tenant_id'], source_id=identity):
            payload['read_model']['availability'] = 'STALE'
            payload['read_model']['reason_codes'] = list(payload['read_model']['reason_codes']) + ['SOURCE_CHANGES_PENDING']
        _panel_health(payload, job, blocked)
        if family == 'waves' and wave_page is not None:
            # Replace the second control read with a final, atomic check of
            # both generation and rollout. A scoped OFF overrides global ON.
            control = models.control.c
            enabled = models.effective_route_flag(family, identity, fallback_global=True)
            valid = session.connection().scalar(select(enabled).where(
                control.id == models.generation_context.slot(),
                control.tenant_id == current_control['tenant_id'],
                control.generation == payload['read_model']['generation']))
            if not valid:
                raise models.PublicationChanged('A publicação dos totais mudou durante a consulta.')
        if family == 'wave-cost':
            inputs, reasons = models.cost_publications.read_metadata(session.connection(), models.state(session.connection()), identity, models.now())
            if inputs is not None:
                if inputs['part_mib'] != payload['quantities']['multipart_part_mib']:
                    raise models.ProjectionUnavailable('Parâmetros da estimativa persistida incompatíveis; necessária revisão administrativa.')
                payload['read_model']['cost_inputs'] = inputs
            if reasons:
                payload['read_model']['availability'] = 'STALE'
                payload['read_model']['reason_codes'] = list(dict.fromkeys(payload['read_model']['reason_codes']+reasons))
            if job is not None:
                payload['read_model']['availability'] = 'STALE'
                payload['read_model']['reason_codes'] = list(dict.fromkeys(payload['read_model']['reason_codes']+['COST_PUBLICATION_PENDING']))
        note_http_read(payload["read_model"])
        return payload
    except models.PublicationChanged as error:
        if family in GLOBAL_OPERATIONAL_PANELS:
            raise HTTPException(409, detail=str(error), headers={
                'X-Raijin-Error-Code': 'PANEL_PUBLICATION_CHANGED', 'Cache-Control': 'no-store'}) from error
        if family == 'pipeline-history':
            raise HTTPException(503, detail=str(error), headers={
                'X-Raijin-Error-Code': 'PIPELINE_PUBLICATION_CHANGED', 'Cache-Control': 'no-store'}) from error
        raise HTTPException(409, detail=str(error), headers={
            'X-Raijin-Error-Code': 'WAVE_PUBLICATION_CHANGED', 'Cache-Control': 'no-store'}) from error
    except models.ProjectionPreparing as error:
        raise HTTPException(status_code=503, detail=str(error), headers={
            "Retry-After": "5", "X-Raijin-Projection-State": "PREPARING"}) from error
    except models.ProjectionUnavailable as error:
        if family == 'pipeline-history':
            raise HTTPException(503, detail=str(error), headers={
                'X-Raijin-Error-Code': 'PROJECTION_PREPARATION_UNAVAILABLE', 'Cache-Control': 'no-store'}) from error
        raise HTTPException(status_code=503, detail=str(error), headers={
            "Retry-After": "5", "X-Raijin-Projection-State": "ERROR"}) from error


def publish(connection, control, touched, version, *, families=None):
    """Schedule durable coalesced panel work; never calculate it on a GET."""
    from app import main, console_read_models as models
    if families is not None and not set(families) <= FAMILIES | INTERNAL_FAMILIES:
        raise ValueError("Unsupported progress panel family")
    # Empty batches should spend no SQL budget on readiness or introspection.
    if not touched or (families is not None and not families):
        return
    if (not facts.ready(connection, control["tenant_id"]) or
        "s3_bucket" not in {column["name"] for column in inspect(connection).get_columns("sources")}):
        return
    # Nothing runs per browser. Only dirty sources and metadata scopes publish.
    source_ids = {identity for scope, identity in touched if scope == "source" and models.scopes.source_allowed(connection, identity)}
    broad = bool(source_ids or any(scope in {"project", "global"} for scope, _ in touched))
    wave_ids = {identity for scope, identity in touched if scope == 'wave'
                and (broad or models.scopes.covers_reader(connection, 'flight-board-wave', identity))}
    run_ids = {identity for scope, identity in touched if scope == 'pipeline-run'
               and (broad or models.scopes.covers_reader(connection, 'pipeline-run', identity))}
    if not broad and not wave_ids and not run_ids:
        return
    pairs = {(family, identity) for identity in source_ids for family in ("source-summary", "source-summary-light", "waves", "source-report",'pipeline-history')}
    pairs.update((family,identity) for identity in wave_ids
        for family in ('source-report-wave','restore-monitor-wave','pipeline-wave','flight-board-wave'))
    if broad:
        pairs.update({("sources", 0), ("projects", 0), ("discovery-queue", 0), ("deep-audits", 0), ("active-operations", 0), ("transfer-queue", 0), ("operational-alerts", 0), ("operations", 0), ("observability", 0)})
        pairs.add(("console-security", 0))
    project_ids = {identity for scope, identity in touched if scope == "project"}
    if source_ids:
        project_ids.update(value for value in connection.execute(select(main.Source.migration_project_id).where(
            main.Source.id.in_(source_ids))).scalars() if value is not None)
    pairs.update((family, identity) for identity in project_ids for family in ("project-summary", "discovery-queue", "deep-audits", "active-operations", "transfer-queue", "operations"))
    if families is not None:
        pairs = {(family, identity) for family, identity in pairs if family in families}
    if families is None:
        pairs.update(('pipeline-run',identity) for identity in run_ids)
    if not pairs:
        return
    models.pipeline_history.dirty_waves(connection,control,
        [identity for family,identity in pairs if family=='pipeline-wave'],version)
    stamp = models.now()
    rows = [dict(tenant_id=control["tenant_id"], family=family, scope_id=identity,
        queued_at=stamp, due_at=stamp, attempts=0, error_code=None, requested_version=version) for family, identity in pairs]
    # Preserve original age and error backoff when more changes coalesce.
    models._upsert(connection, facts.panel_jobs, rows, ("tenant_id", "family", "scope_id"), ("requested_version",),
        newer_version_only=True)
    # Dependency preparation is not a failed calculation. Wake only scopes
    # whose final structural/event ack has actually arrived; leave other sources
    # and real-error backoffs alone. Group PK predicates by family, not one
    # PostgreSQL OR branch per source/panel pair.
    grouped = defaultdict(list)
    for family, identity in pairs:
        grouped[family].append(identity)
    waiting = list(connection.execute(select(facts.panel_jobs.c.family, facts.panel_jobs.c.scope_id, facts.panel_jobs.c.error_code).where(
        facts.panel_jobs.c.tenant_id == control["tenant_id"], facts.panel_jobs.c.error_code.in_(["MEMBERSHIP_PENDING", "EVENT_RECOVERY_PENDING"]),
        or_(*(and_(facts.panel_jobs.c.family == family, facts.panel_jobs.c.scope_id.in_(ids))
              for family, ids in grouped.items())))))
    blocked = {}
    for family, identity, reason in waiting:
        key = (("events", 0) if reason == "EVENT_RECOVERY_PENDING" else
            ("source" if family in {"waves", "source-report"} else "project", identity))
        if key not in blocked:
            blocked[key] = (models.event_recovery.pending(connection, control["tenant_id"])
                if reason == "EVENT_RECOVERY_PENDING" else
                models.membership.panel_blocked(connection, control["tenant_id"], family, identity))
        if not blocked[key]:
            connection.execute(update(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id == control["tenant_id"],
                facts.panel_jobs.c.family == family, facts.panel_jobs.c.scope_id == identity)
                .values(due_at=stamp, error_code=None, attempts=0))


def _full_adapter(connection):
    return "s3_bucket" in {column["name"] for column in inspect(connection).get_columns("sources")}


def seed_pending(connection, tenant):
    if not _full_adapter(connection):
        return False
    row = connection.execute(select(facts.panel_bootstrap).where(
        facts.panel_bootstrap.c.tenant_id == tenant)).mappings().first()
    return row is None or not (row["sources_done"] and row["projects_done"] and row['waves_done'])


def seed(connection, control, version, limit):
    """Upgrade navigation even if every raw entity already had its ledger.

    This enumerates only small metadata in bounded pages, not inventories. It
    also creates empty catalogs when the installation has no sources yet.
    """
    from app import main, console_read_models as models
    if limit <= 0 or not facts.ready(connection, control["tenant_id"]) or not _full_adapter(connection):
        return 0
    row = connection.execute(select(facts.panel_bootstrap).where(
        facts.panel_bootstrap.c.tenant_id == control["tenant_id"])).mappings().first()
    pairs = set()
    if row is None:
        row = dict(tenant_id=control["tenant_id"], source_cursor=0, project_cursor=0,
            sources_done=False, projects_done=False,wave_cursor=0,waves_done=False)
        connection.execute(facts.panel_bootstrap.insert().values(**row))
        pairs.update({("sources", 0), ("projects", 0), ("discovery-queue", 0), ("deep-audits", 0), ("active-operations", 0), ("transfer-queue", 0), ("operational-alerts", 0), ("operations", 0), ("observability", 0)})
        pairs.add(("console-security", 0))
    if not row["sources_done"]:
        names = {column["name"] for column in inspect(connection).get_columns("sources")}
        predicate = text(models.scopes.enumeration_predicate(connection, "sources", names))
        ids = list(connection.execute(select(main.Source.id).where(main.Source.id > row["source_cursor"], predicate)
            .order_by(main.Source.id).limit(limit)).scalars())
        pairs.update((family, identity) for identity in ids for family in ("source-summary", "source-summary-light", "waves", "source-report",'pipeline-history'))
        values = dict(source_cursor=ids[-1] if ids else row["source_cursor"], sources_done=len(ids) < limit)
    elif not row["projects_done"]:
        ids = list(connection.execute(select(main.MigrationProject.id).where(main.MigrationProject.id > row["project_cursor"])
            .order_by(main.MigrationProject.id).limit(limit)).scalars())
        pairs.update((family, identity) for identity in ids for family in ("project-summary", "discovery-queue", "deep-audits", "active-operations", "transfer-queue", "operations"))
        values = dict(project_cursor=ids[-1] if ids else row["project_cursor"], projects_done=len(ids) < limit)
    elif not row['waves_done']:
        names={column['name'] for column in inspect(connection).get_columns('waves')}
        predicate=text(models.scopes.enumeration_predicate(connection,'waves',names))
        ids=list(connection.scalars(select(main.Wave.id).where(main.Wave.id>row['wave_cursor'],predicate)
            .order_by(main.Wave.id).limit(limit)))
        pairs.update((family,identity) for identity in ids for family in ('source-report-wave','restore-monitor-wave','pipeline-wave','flight-board-wave'))
        values=dict(wave_cursor=ids[-1] if ids else row['wave_cursor'],waves_done=len(ids)<limit)
    else:
        return 0
    stamp = models.now()
    if pairs:
        models.pipeline_history.dirty_waves(connection,control,
            [identity for family,identity in pairs if family=='pipeline-wave'],version)
        models._upsert(connection, facts.panel_jobs, [dict(tenant_id=control["tenant_id"], family=family,
            scope_id=identity, queued_at=stamp, due_at=stamp, attempts=0, error_code=None,
            requested_version=version) for family, identity in pairs],
            ("tenant_id", "family", "scope_id"), ("requested_version",), newer_version_only=True)
    connection.execute(update(facts.panel_bootstrap).where(
        facts.panel_bootstrap.c.tenant_id == control["tenant_id"]).values(**values))
    return max(1, len(ids))


def pending(connection, tenant):
    from app import console_read_models as models
    from app.console_read_models import now, membership
    return not membership.ready(connection, tenant) or seed_pending(connection, tenant) or models.observability_navigation.work_pending(connection, models.state(connection)) or connection.execute(select(facts.panel_jobs.c.family).where(
        facts.panel_jobs.c.tenant_id == tenant,
        (facts.panel_jobs.c.attempts == 0) | (facts.panel_jobs.c.due_at <= now())).limit(1)).first() is not None


PROJECT_REPAIR_FAMILIES = ('operations','project-summary','discovery-queue','deep-audits',
    'active-operations','transfer-queue')
# Keep the managed reader's wait decision and the Root's repair scan aligned.
# These are exact global routes, never project fallbacks or SSE permissions.
GLOBAL_REPAIR_FAMILIES = ('observability','operational-alerts','sources','console-security')


def automatic_repair_eligible(connection, control, family, identity):
    """A missing exact route is recoverable only while the Root is healthy."""
    from app import main, console_read_models as models
    if (control['state']!='SHADOW' or not control['baseline_complete'] or not control['capture_enabled']
            or control['consecutive_failures'] or models._age(control['updated_at'])>60):
        return False
    cohort=models.scopes.configuration(connection)['source_ids']
    if family in {'source-summary','waves','pipeline-history'}:
        if identity<=0 or cohort is not None and identity not in cohort:
            return False
        if connection.scalar(select(main.Source.id).where(main.Source.id==identity)) is None:
            return False
        return models.route_enabled(connection,family,identity,fallback_global=True)
    elif family in PROJECT_REPAIR_FAMILIES:
        if cohort is not None or identity<0 or family=='project-summary' and identity==0:
            return False
        if identity and connection.scalar(select(main.MigrationProject.id).where(main.MigrationProject.id==identity)) is None:
            return False
        return models.route_enabled(connection,family,identity,fallback_global=True)
    elif family in GLOBAL_REPAIR_FAMILIES:
        if cohort is not None or identity!=0:
            return False
    else:
        return False
    return bool(connection.scalar(select(models.routes.c.enabled).where(
        models.routes.c.tenant_id==models.route_owner(control),models.routes.c.route==family,
        models.routes.c.scope_id==identity)))


def _repair_source_ready(connection,control,identity):
    """Do not recover an exact source panel from unapplied source inputs."""
    from app import console_read_models as models
    return (not models.capture_namespace.pending(connection,control['tenant_id'],source_id=identity)
            and not models.membership.blocked(connection,control['tenant_id'],[identity]))


def enqueue_missing_promoted(connection, control, version):
    """Repair one absent, explicitly promoted panel using the existing Root lane.

    Never promote a reader, replace a corrupt snapshot, reset a failed job, or
    inspect object inventory. A limited indexed route/snapshot lookup is used
    only after the bootstrap and under the consolidator transaction lock.
    """
    from app import main, console_read_models as models
    if (control['state']!='SHADOW' or not control['baseline_complete'] or not control['capture_enabled']
            or not facts.ready(connection,control['tenant_id'])):
        return 0
    routes=models.routes
    source_route=and_(routes.c.route.in_(['waves','source-summary','pipeline-history']),routes.c.scope_id>0,
        select(main.Source.id).where(main.Source.id==routes.c.scope_id).exists())
    cohort=models.scopes.configuration(connection)['source_ids']
    if cohort is not None:
        source_route=and_(source_route,routes.c.scope_id.in_(sorted(cohort)))
        valid_route=source_route
    else:
        project_route=and_(routes.c.route.in_(PROJECT_REPAIR_FAMILIES),
            or_(and_(routes.c.route!='project-summary',routes.c.scope_id==0),
                and_(routes.c.scope_id>0,select(main.MigrationProject.id).where(main.MigrationProject.id==routes.c.scope_id).exists())))
        valid_route=or_(source_route,project_route,and_(routes.c.route.in_(GLOBAL_REPAIR_FAMILIES),routes.c.scope_id==0))
    with _repair_lock:
        cursor=_repair_cursors.get(connection.engine,{}).get(control['tenant_id'])
    cursor_filter=(or_(routes.c.route>cursor[0],and_(routes.c.route==cursor[0],routes.c.scope_id>cursor[1]))
                   if cursor is not None else True)
    candidates=select(routes.c.route,routes.c.scope_id).where(
        routes.c.tenant_id==models.route_owner(control),routes.c.enabled.is_(True),valid_route,cursor_filter
        ).order_by(routes.c.route,routes.c.scope_id).limit(32).subquery()
    missing_snapshot=~select(models.snapshots.c.scope_id).where(
        models.snapshots.c.tenant_id==control['tenant_id'],
        models.snapshots.c.scope_type==literal('ui/')+candidates.c.route,
        models.snapshots.c.scope_id==candidates.c.scope_id).exists()
    missing_job=~select(facts.panel_jobs.c.scope_id).where(
        facts.panel_jobs.c.tenant_id==control['tenant_id'],facts.panel_jobs.c.family==candidates.c.route,
        facts.panel_jobs.c.scope_id==candidates.c.scope_id).exists()
    rows=list(connection.execute(select(candidates.c.route,candidates.c.scope_id,
        missing_snapshot.label('missing_snapshot'),missing_job.label('missing_job'))
        .order_by(candidates.c.route,candidates.c.scope_id)))
    row=next((item for item in rows if item.missing_snapshot and item.missing_job),None)
    ready=row is not None and (row.route not in {'source-summary','waves','pipeline-history'}
        or _repair_source_ready(connection,control,row.scope_id))
    # Cursors are process-local; only the job or snapshot survives commit.
    # Resume immediately before a ready key until one of those exists.
    # The cursor is exclusive; -1 also includes global scope 0.
    # Skip blocked inputs so they cannot starve later scopes.
    last=row or (rows[-1] if rows else None)
    more=ready or bool(last and (len(rows)==32 or row is not None and row!=rows[-1]))
    with _repair_lock:
        cursors=_repair_cursors.setdefault(connection.engine,{})
        if more:
            cursors.pop(control['tenant_id'],None)
            cursors[control['tenant_id']]=(last.route,last.scope_id-1 if ready else last.scope_id)
            while len(cursors)>16:del cursors[next(iter(cursors))]
        else:cursors.pop(control['tenant_id'],None)
        if not cursors:_repair_cursors.pop(connection.engine,None)
    if not ready:return 0
    stamp=models.now()
    models._upsert(connection,facts.panel_jobs,dict(tenant_id=control['tenant_id'],family=row.route,
        scope_id=row.scope_id,queued_at=stamp,due_at=stamp,attempts=0,error_code=None,requested_version=version),
        ('tenant_id','family','scope_id'),('requested_version',),newer_version_only=True)
    return 1


def enqueue_missing_global_panel(connection,control,version):
    """Page sources/projects for enabled global routes, respecting local opt-outs."""
    from app import main, console_read_models as models
    if (control['state']!='SHADOW' or not control['baseline_complete'] or not control['capture_enabled']
            or not facts.ready(connection,control['tenant_id'])):
        return 0
    families=(*PROJECT_REPAIR_FAMILIES,'source-summary','waves','pipeline-history');owner=models.route_owner(control);routes=models.routes
    enabled=set(connection.scalars(select(routes.c.route).where(routes.c.tenant_id==owner,
        routes.c.route.in_(families),routes.c.scope_id==0,routes.c.enabled.is_(True))))
    engine=connection.engine;tenant=control['tenant_id']
    cohort=models.scopes.configuration(connection)['source_ids']
    # Operations requires complete capture, even for a project: durable
    # queue ownership can differ from the source's current project.
    if cohort is not None:
        enabled.difference_update(PROJECT_REPAIR_FAMILIES)
    with _repair_lock:
        cursor=_global_repair_cursors.get(engine,{}).get(tenant)
    if not enabled:
        with _repair_lock:
            cursors=_global_repair_cursors.get(engine,{})
            cursors.pop(tenant,None)
            if not cursors:_global_repair_cursors.pop(engine,None)
        return 0
    active=tuple(item for item in families if item in enabled)
    if not cursor or cursor.get('active')!=active:
        cursor={'active':active,'pending':active,'turn':active[0],'offsets':{item:0 for item in active}}
    family=cursor['turn'];after=cursor['offsets'][family]
    project_family=family in PROJECT_REPAIR_FAMILIES
    entity_id=main.MigrationProject.id if project_family else main.Source.id
    scope_filter=entity_id.in_(sorted(cohort)) if not project_family and cohort is not None else True
    candidates=select(entity_id.label('identity')).where(entity_id>after,scope_filter
        ).order_by(entity_id).limit(32).subquery()
    override=select(routes.c.enabled).where(routes.c.tenant_id==owner,routes.c.route==family,
        routes.c.scope_id==candidates.c.identity).scalar_subquery()
    snapshot=select(models.snapshots.c.scope_id).where(models.snapshots.c.tenant_id==tenant,
        models.snapshots.c.scope_type=='ui/'+family,models.snapshots.c.scope_id==candidates.c.identity).exists()
    job=select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id==tenant,
        facts.panel_jobs.c.family==family,facts.panel_jobs.c.scope_id==candidates.c.identity).exists()
    rows=list(connection.execute(select(candidates.c.identity,override.label('override'),
        snapshot.label('has_snapshot'),job.label('has_job')).order_by(candidates.c.identity)))
    row=next((item for item in rows if item.override is not False and not item.has_snapshot and not item.has_job),None)
    ready=(row is not None and models.route_enabled(connection,family,row.identity,fallback_global=True)
        and (project_family or _repair_source_ready(connection,control,row.identity)))
    last=row or (rows[-1] if rows else None)
    more=bool(last and (len(rows)==32 or row is not None and row!=rows[-1]))
    offsets=dict(cursor['offsets']);pending=set(cursor['pending'])
    # Rotate even on success, but revisit this key on the family's next turn.
    if ready:offsets[family]=row.identity-1
    elif more:offsets[family]=last.identity
    else:pending.discard(family)
    remaining=tuple(item for item in active if item in pending)
    if remaining:
        index=active.index(family)
        turn=next(active[(index+step)%len(active)] for step in range(1,len(active)+1)
                  if active[(index+step)%len(active)] in pending)
        next_cursor={'active':active,'pending':remaining,'turn':turn,'offsets':offsets}
    else:next_cursor=None
    with _repair_lock:
        cursors=_global_repair_cursors.setdefault(engine,{})
        if next_cursor:
            cursors.pop(tenant,None);cursors[tenant]=next_cursor
            while len(cursors)>16:del cursors[next(iter(cursors))]
        else:cursors.pop(tenant,None)
        if not cursors:_global_repair_cursors.pop(engine,None)
    if not ready:return 0
    stamp=models.now()
    models._upsert(connection,facts.panel_jobs,dict(tenant_id=tenant,family=family,
        scope_id=row.identity,queued_at=stamp,due_at=stamp,attempts=0,error_code=None,requested_version=version),
        ('tenant_id','family','scope_id'),('requested_version',),newer_version_only=True)
    return 1


LIGHT_INVENTORY_KEY = 'inventory_cells_version'
LIGHT_INVENTORY_VERSION = 1


def enqueue_missing_light_panel(connection, control, version):
    """Backfill the internal cache in bounded pages after promoted routes."""
    from app import main, console_read_models as models
    if (control['state'] != 'SHADOW' or not control['baseline_complete'] or not control['capture_enabled']
            or not facts.ready(connection, control['tenant_id'])):
        return 0
    engine = connection.engine
    tenant = control['tenant_id']
    key = (tenant, 'light')
    with _repair_lock:
        after = _global_repair_cursors.get(engine, {}).get(key, 0)
    cohort = models.scopes.configuration(connection)['source_ids']
    candidates = select(main.Source.id.label('identity')).where(main.Source.id > after,
        main.Source.id.in_(sorted(cohort)) if cohort is not None else True).order_by(main.Source.id).limit(32).subquery()
    # Old snapshots may have valid totals but no tiers. Upgrade once, using
    # the existing bounded repair lane, even for sources with no new events.
    marker = models.dumps({LIGHT_INVENTORY_KEY: LIGHT_INVENTORY_VERSION})[1:-1]
    snapshot = select(models.snapshots.c.scope_id).where(models.snapshots.c.tenant_id == tenant,
        models.snapshots.c.scope_type == 'ui/source-summary-light', models.snapshots.c.scope_id == candidates.c.identity,
        models.snapshots.c.payload_json.contains(marker, autoescape=True)).exists()
    job = select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id == tenant,
        facts.panel_jobs.c.family == 'source-summary-light', facts.panel_jobs.c.scope_id == candidates.c.identity).exists()
    rows = list(connection.execute(select(candidates.c.identity, snapshot.label('has_snapshot'), job.label('has_job'))
        .order_by(candidates.c.identity)))
    row = next((item for item in rows if not item.has_snapshot and not item.has_job), None)
    ready = row is not None and _repair_source_ready(connection, control, row.identity)
    last = row or (rows[-1] if rows else None)
    more = bool(last and (len(rows) == 32 or row is not None and row != rows[-1]))
    with _repair_lock:
        cursors = _global_repair_cursors.setdefault(engine, {})
        if ready or more:
            cursors.pop(key, None)
            cursors[key] = row.identity - 1 if ready else last.identity
            while len(cursors) > 16:
                del cursors[next(iter(cursors))]
        else:
            cursors.pop(key, None)
        if not cursors:
            _global_repair_cursors.pop(engine, None)
    if not ready:
        return 0
    stamp = models.now()
    models._upsert(connection, facts.panel_jobs, dict(tenant_id=tenant, family='source-summary-light',
        scope_id=row.identity, queued_at=stamp, due_at=stamp, attempts=0, error_code=None, requested_version=version),
        ('tenant_id', 'family', 'scope_id'), ('requested_version',), newer_version_only=True)
    return 1


def enqueue_missing_pipeline_point(connection, control, version):
    """Repair at most one missing run point for an already-approved source.

    Only a PK-ordered page of 32 run identities is inspected per turn. This
    does not replace incompatible points or retry failed jobs, promote a
    route, enumerate waves, or read object inventory.
    """
    from app import main, console_read_models as models, console_pipeline_history as history
    if (control['state']!='SHADOW' or not control['baseline_complete'] or not control['capture_enabled']
            or not facts.ready(connection,control['tenant_id'])):
        return 0
    engine=connection.engine;tenant=control['tenant_id'];key=(tenant,'pipeline-points')
    route_exists=connection.execute(select(models.routes.c.scope_id).where(
        models.routes.c.tenant_id==models.route_owner(control),models.routes.c.route==history.FAMILY,
        models.routes.c.enabled.is_(True)).limit(1)).first()
    if route_exists is None:
        with _repair_lock:
            cursors=_global_repair_cursors.get(engine,{})
            cursors.pop(key,None)
            if not cursors:_global_repair_cursors.pop(engine,None)
        return 0
    with _repair_lock:
        after=_global_repair_cursors.get(engine,{}).get(key,0)
    candidates=select(main.DynamicPipelineRun.id.label('identity'),main.DynamicPipelineRun.source_id.label('source_id')).where(
        main.DynamicPipelineRun.id>after).order_by(main.DynamicPipelineRun.id).limit(32).subquery()
    routes=models.routes;owner=models.route_owner(control)
    global_enabled=bool(connection.scalar(select(routes.c.enabled).where(routes.c.tenant_id==owner,
        routes.c.route==history.FAMILY,routes.c.scope_id==0)))
    override=select(routes.c.enabled).where(routes.c.tenant_id==owner,routes.c.route==history.FAMILY,
        routes.c.scope_id==candidates.c.source_id).scalar_subquery()
    snapshot=select(models.snapshots.c.scope_id).where(models.snapshots.c.tenant_id==tenant,
        models.snapshots.c.scope_type==history.SCOPE,models.snapshots.c.scope_id==candidates.c.identity).exists()
    job=select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id==tenant,
        facts.panel_jobs.c.family==history.RUN_FAMILY,facts.panel_jobs.c.scope_id==candidates.c.identity).exists()
    rows=list(connection.execute(select(candidates.c.identity,candidates.c.source_id,
        snapshot.label('has_snapshot'),job.label('has_job'),override.label('override')).order_by(candidates.c.identity)))
    cohort=models.scopes.configuration(connection)['source_ids']
    row=next((item for item in rows if not item.has_snapshot and not item.has_job
        and (cohort is None or item.source_id in cohort)
        and (item.override is True or item.override is None and global_enabled)),None)
    ready=bool(row is not None and _repair_source_ready(connection,control,row.source_id))
    # Keep the cursor before a candidate until its job is committed. On the
    # next pass the job/snapshot makes it cheap to skip; a rollback retries it
    # immediately. Pending source inputs still advance to avoid starvation.
    next_after=(after if ready else row.identity if row is not None else rows[-1].identity if rows else after)
    more=bool(row is not None or len(rows)==32)
    with _repair_lock:
        cursors=_global_repair_cursors.setdefault(engine,{})
        if more:
            cursors.pop(key,None);cursors[key]=next_after
            while len(cursors)>16:del cursors[next(iter(cursors))]
        else:cursors.pop(key,None)
        if not cursors:_global_repair_cursors.pop(engine,None)
    if not ready:return 0
    stamp=models.now()
    models._upsert(connection,facts.panel_jobs,dict(tenant_id=tenant,family=history.RUN_FAMILY,
        scope_id=row.identity,queued_at=stamp,due_at=stamp,attempts=0,error_code=None,requested_version=version),
        ('tenant_id','family','scope_id'),('requested_version',),newer_version_only=True)
    return 1


def enqueue_missing_task_contract(connection, control, version):
    """Rebuild legacy Operations payloads, including inactive SHADOW projects."""
    from app import console_read_models as models, console_operations_metrics as metrics
    tenant = control['tenant_id']
    if (control['state'] != 'SHADOW' or not control['baseline_complete'] or not control['capture_enabled']
            or not facts.ready(connection, tenant) or models.scopes.configuration(connection)['source_ids'] is not None):
        return 0
    key = (tenant, 'task-contract')
    engine = connection.engine
    with _repair_lock:
        after = _global_repair_cursors.get(engine, {}).get(key, -1)
    saved, jobs = models.snapshots.c, facts.panel_jobs.c
    queued = select(jobs.scope_id).where(jobs.tenant_id == tenant, jobs.family == 'operations',
        jobs.scope_id == saved.scope_id).exists()
    page = connection.execute(select(saved.scope_id, saved.payload_json, queued.label('queued')).where(
        saved.tenant_id == tenant, saved.scope_type == 'ui/operations', saved.scope_id > after,
        saved.contract_version == models.CONTRACT_VERSION, saved.generation == control['generation']
    ).order_by(saved.scope_id).limit(4)).all()
    target = None
    for row in page:
        if row.queued:
            continue
        try:
            payload = json.loads(row.payload_json)
        except (ValueError, RecursionError):
            continue
        counts = payload.get('tasks') if isinstance(payload, dict) else None
        if isinstance(counts, dict) and counts != metrics.task_counts_contract(counts):
            target = row.scope_id
            break
    with _repair_lock:
        cursors = _global_repair_cursors.setdefault(engine, {})
        cursors.pop(key, None)
        if len(page) == 4 or (target is not None and target != page[-1].scope_id):
            cursors[key] = target if target is not None else page[-1].scope_id
            while len(cursors) > 16:
                del cursors[next(iter(cursors))]
        if not cursors:
            _global_repair_cursors.pop(engine, None)
    if target is None:
        return 0
    stamp = models.now()
    models._upsert(connection, facts.panel_jobs, dict(tenant_id=tenant, family='operations',
        scope_id=target, queued_at=stamp, due_at=stamp, attempts=0, error_code=None, requested_version=version),
        ('tenant_id', 'family', 'scope_id'), ('requested_version',), newer_version_only=True)
    return 1


def enqueue_missing_monitor_expiry(connection, control, version):
    """Backfill old monitor snapshots in bounded Root turns, without replaying inventory."""
    from app import console_read_models as models, console_restore_monitor as monitor
    tenant = control['tenant_id']
    if (control['state'] != 'SHADOW' or not control['baseline_complete']
            or not control['capture_enabled'] or not facts.ready(connection, tenant)):
        return 0
    key = (tenant, 'monitor-expiry')
    engine = connection.engine
    with _repair_lock:
        after = _global_repair_cursors.get(engine, {}).get(key, 0)
    saved, jobs = models.snapshots.c, facts.panel_jobs.c
    queued = select(jobs.scope_id).where(jobs.tenant_id == tenant, jobs.family == monitor.FAMILY,
        jobs.scope_id == saved.scope_id).exists()
    page = connection.execute(select(saved.scope_id,
        func.substr(saved.payload_json, 1, monitor.MAX_ROW + 1).label('body'),
        queued.label('queued')).where(
        saved.tenant_id == tenant, saved.scope_type == monitor.SCOPE, saved.scope_id > after,
        saved.contract_version == models.CONTRACT_VERSION, saved.generation == control['generation']
    ).order_by(saved.scope_id).limit(8)).all()
    target = None
    for row in page:
        if row.queued or len(row.body) > monitor.MAX_ROW:
            continue
        try:
            payload = json.loads(row.body)
        except (ValueError, RecursionError):
            continue
        if isinstance(payload, dict) and ('expiry_clock' not in payload or 'expiry_window' not in payload):
            target = row.scope_id
            break
    with _repair_lock:
        cursors = _global_repair_cursors.setdefault(engine, {})
        cursors.pop(key, None)
        if len(page) == 8 or (target is not None and target != page[-1].scope_id):
            cursors[key] = target if target is not None else page[-1].scope_id
            while len(cursors) > 16:
                del cursors[next(iter(cursors))]
        if not cursors:
            _global_repair_cursors.pop(engine, None)
    if target is None:
        return 0
    stamp = models.now()
    models._upsert(connection, facts.panel_jobs, dict(tenant_id=tenant, family=monitor.FAMILY,
        scope_id=target, queued_at=stamp, due_at=stamp, attempts=0, error_code=None,
        requested_version=version), ('tenant_id', 'family', 'scope_id'), ('requested_version',),
        newer_version_only=True)
    return 1


def _idle_repair(connection,control,version):
    """Rotate bounded scans per tenant; a full page also consumes a turn."""
    engine=connection.engine;tenant=control['tenant_id']
    lanes=(
        (enqueue_missing_promoted,_repair_cursors,tenant),
        (enqueue_missing_global_panel,_global_repair_cursors,tenant),
        (enqueue_missing_light_panel,_global_repair_cursors,(tenant,'light')),
        (enqueue_missing_pipeline_point,_global_repair_cursors,(tenant,'pipeline-points')),
        (enqueue_missing_task_contract,_global_repair_cursors,(tenant,'task-contract')),
        (enqueue_missing_monitor_expiry,_global_repair_cursors,(tenant,'monitor-expiry')),
    )
    stamp=time.monotonic()
    all_lanes=frozenset(range(len(lanes)))
    with _repair_lock:
        deadlines=_repair_deadlines.setdefault(engine,{})
        deadline,start,pending=deadlines.get(tenant,(0,0,all_lanes))
        if stamp<deadline:return 0
        deadlines.pop(tenant,None);deadlines[tenant]=(stamp+60,0,all_lanes)
        while len(deadlines)>16:del deadlines[next(iter(deadlines))]
    # Don't restart shorter catalogues while a longer one is still scanning.
    # A successful enqueue reopens the rotation for newly missing panels.
    for step in range(len(lanes)):
        index=(start+step)%len(lanes)
        if index not in pending:continue
        enqueue,cursors,key=lanes[index]
        repaired=enqueue(connection,control,version)
        with _repair_lock:
            if repaired or key in cursors.get(engine,{}):
                if tenant in deadlines:
                    deadlines[tenant]=(time.monotonic()+1,(index+1)%len(lanes),
                        all_lanes if repaired else pending)
                return repaired
        pending=pending-{index}
    return 0


def _defer_failed_panel(connection, condition, row, error):
    from app import console_read_models as models
    attempts = row['attempts'] + 1
    stamp = models.now()
    # Backoff alone is insufficient when a worker turn takes longer than
    # the delay: the failing panel would still be first by original age.
    position = max(stamp, facts.timestamp(row['queued_at']) + timedelta(microseconds=1))
    delay = min(300, 5 * 2**min(attempts-1, 6))
    connection.execute(update(facts.panel_jobs).where(condition).values(
        attempts=attempts, queued_at=position, due_at=stamp + timedelta(seconds=delay),
        error_code=models.safe_error_code(error)))


GLOBAL_OPERATIONAL_PANELS = ('operations', 'transfer-queue', 'active-operations',
                             'discovery-queue', 'deep-audits', 'observability')
PROJECT_OPERATIONAL_PANELS = tuple(f for f in GLOBAL_OPERATIONAL_PANELS if f != 'observability')


def capacity_requested(ledger, now):
    """Consume only recent offers, never historical event replay."""
    for (kind, _), data in ledger.items():
        if kind == 'events' and data and data.get('capacity_refresh'):
            stamp = facts.timestamp(data.get('fact_observed_at'))
            if stamp and now - timedelta(seconds=30) < stamp <= now:
                return True
    return False


def _next_due_panel(connection, tenant, version, now, *, requested=False):
    """Keep global turns, interleave overdue project work and preserve FIFO turns."""
    jobs = facts.panel_jobs
    due = select(jobs).where(jobs.c.tenant_id == tenant, jobs.c.due_at <= now).order_by(
        jobs.c.queued_at, jobs.c.family, jobs.c.scope_id).limit(1)
    # Only applies to available turns after reserved work. Never
    # accelerate retries or change the original queue position on invalidation.
    slot = version % 10
    if requested or slot in (1, 3, 5, 6, 8, 9):
        # The physical sample clock starts before the panel is queued. Waiting
        # ten seconds here can consume the overlap with the preceding budget.
        capacity = connection.execute(due.where(
            jobs.c.family == 'observability', jobs.c.scope_id == 0,
            jobs.c.attempts == 0, jobs.c.error_code.is_(None))).mappings().first()
        if capacity is not None:
            from app import console_read_models as models, restore_slack
            from app.main import RuntimeLaneMeasurement as lane
            snapshot = models.snapshots.c
            published = select(snapshot.computed_at).where(
                snapshot.tenant_id == tenant, snapshot.scope_id == 0,
                snapshot.scope_type.in_((restore_slack.SCOPE, restore_slack.FAILURE_SCOPE)),
                snapshot.computed_at >= lane.observed_at).exists()
            fresh = select(lane.id).where(lane.observed_at > now - restore_slack.TTL,
                lane.observed_at <= now, ~published).order_by(lane.observed_at.desc()).limit(1)
            # A new capture can reconcile the same physical sample. Never
            # manufacture a measurement or advance a retry's due date.
            if requested or connection.scalar(fresh) is not None:
                return capacity
    if slot in (1, 3, 6, 8, 0, 2, 7):
        project = slot in (0, 2, 7)
        families = PROJECT_OPERATIONAL_PANELS if project else GLOBAL_OPERATIONAL_PANELS
        eligible = due.where(
            jobs.c.scope_id > 0 if project else jobs.c.scope_id == 0,
            jobs.c.family.in_(families),
            jobs.c.queued_at <= now - timedelta(seconds=10),
            jobs.c.attempts == 0, jobs.c.error_code.is_(None))
        # Every tenth version offers Operations a validation window. The
        # other project turns retain oldest-first order across all projects.
        if slot == 0:
            row = connection.execute(eligible.where(jobs.c.family == 'operations')).mappings().first()
            if row is not None:
                return row
        urgent = connection.execute(eligible).mappings().first()
        if urgent is not None:
            return urgent
    return connection.execute(due).mappings().first()


def tick(connection, control, version, *, preferred_family=None, max_units=1, capacity_requested=False):
    from app import console_read_models as models
    if not facts.ready(connection, control["tenant_id"]) or not models.membership.ready(connection, control["tenant_id"]):
        return 0
    if preferred_family is not None and preferred_family != 'wave-cost':
        raise ValueError('Unsupported preferred panel family')
    if type(max_units) is not int or not 1<=max_units<=1000:
        raise ValueError('Invalid panel entity budget')
    if preferred_family is None and version % 32 == 7:
        # Missing durable jobs must recover even when unrelated panel work is
        # continuously queued. Reuse the existing throttled, bounded repair
        # and the same Root turn; reserved cost turns still take precedence.
        repaired = _idle_repair(connection, control, version)
        if repaired:
            return repaired
    row = models.cost_publications.select_job(connection, control, models.now()) if preferred_family else None
    from app import console_project_summary_pages as project_pages
    if preferred_family is None and version%8==5 and project_pages.private_source_scan_enabled():
        # One bounded opportunity in eight prevents a private project scan
        # from starving behind a sustained stream of other panel jobs. A
        # reserved cost turn still takes precedence, and no job is created.
        row=connection.execute(select(facts.panel_jobs).where(
            facts.panel_jobs.c.tenant_id==control['tenant_id'],facts.panel_jobs.c.family==project_pages.SOURCE_SCAN_FAMILY,
            facts.panel_jobs.c.due_at<=models.now()).order_by(facts.panel_jobs.c.due_at,
                facts.panel_jobs.c.scope_id).limit(1)).mappings().first()
    if row is None:
        row = _next_due_panel(connection, control["tenant_id"], version, models.now(),
                              requested=capacity_requested)
        if row is not None and row['family'] == 'wave-cost':
            row = models.cost_publications.select_job(connection, control, models.now())
    # The evidence index uses this same Root lane/budget, not another worker.
    # A reserved cost turn retains priority; ordinary DTOs cannot starve replay.
    if preferred_family is None and (row is None or version%4==2) and models.observability_navigation.work_pending(connection,control):
        return models.observability_navigation.advance(connection,control,max_units)
    if row is None:
        # An empty check is throttled; work stays in this same bounded Root
        # queue and its normal error backoff, independent of wall-clock phase.
        if preferred_family is None:
            return _idle_repair(connection,control,version)
        return 0
    family, identity = row["family"], row["scope_id"]
    condition = and_(facts.panel_jobs.c.tenant_id == control["tenant_id"],
        facts.panel_jobs.c.family == family, facts.panel_jobs.c.scope_id == identity)
    # An invalidation may coalesce into this job while its payload is being
    # built. Acknowledge or back off only the version actually selected; the
    # newer request must remain available for a subsequent bounded turn.
    failure_condition = and_(condition, facts.panel_jobs.c.requested_version == row['requested_version'])
    try:
        with connection.begin_nested():
            stamp = models.now()
            if family == project_pages.SOURCE_SCAN_FAMILY:
                if not project_pages.private_source_scan_enabled():
                    # A job left by a previous opt-in is retained, but must
                    # neither execute nor monopolize the ordinary queue.
                    connection.execute(update(facts.panel_jobs).where(failure_condition).values(due_at=stamp+timedelta(minutes=5)))
                    return 1
                used,done=project_pages.advance_private_source_scan(connection,control,identity,
                    requested_version=row['requested_version'],max_units=max_units)
                # A newer request may arrive while this page is in progress.
                # Never acknowledge that newer version as completed by the
                # older checkpoint; retain it for the next bounded turn.
                if done:connection.execute(delete(facts.panel_jobs).where(condition,
                    facts.panel_jobs.c.requested_version==row['requested_version']))
                else:connection.execute(update(facts.panel_jobs).where(failure_condition).values(
                    queued_at=max(facts.timestamp(stamp),facts.timestamp(row['queued_at'])+timedelta(microseconds=1)),
                    due_at=facts.timestamp(stamp)+timedelta(microseconds=1),attempts=0,error_code=None))
                return used
            # A checkpoint can finish after its job has been invalidated.
            # Neither completion nor page rotation owns the replacement job.
            if family == models.flight_capacity_hierarchy.FAMILY:
                used, done, waiting = models.flight_capacity_hierarchy.advance(connection, control, max_units)
                if done:
                    connection.execute(delete(facts.panel_jobs).where(failure_condition))
                else:
                    connection.execute(update(facts.panel_jobs).where(failure_condition).values(
                        queued_at=stamp, due_at=stamp+timedelta(seconds=1) if waiting else stamp,
                        attempts=0, error_code=None))
                return used
            if family == models.flight_retention.FAMILY:
                used = models.flight_retention.advance(connection, control, max_units)
                due = models.flight_retention.next_due(connection, control)
                if due is None:
                    connection.execute(delete(facts.panel_jobs).where(failure_condition))
                else:
                    connection.execute(update(facts.panel_jobs).where(failure_condition).values(
                        queued_at=stamp, due_at=due, attempts=0, error_code=None))
                return used
            builder = next((module for module in (
                models.flight_lane_builds, models.flight_source_capacity,
                models.flight_capacity_inputs, models.flight_idle_builds, models.flight_capacity_builds,
                models.flight_live_inputs, models.flight_capacity_basis)
                if family == module.FAMILY), None)
            replay_kind = next((kind for kind, fields in models.flight_board_inputs.REPLAYS.items()
                if family == fields[2]), None)
            if builder is not None or replay_kind is not None:
                if builder is not None:
                    used, done = builder.advance(connection, control, max_units)
                else:
                    used, done = models.flight_board_inputs.advance(connection, control, max_units, kind=replay_kind)
                if done:
                    connection.execute(delete(facts.panel_jobs).where(failure_condition))
                else:
                    waiting = builder is models.flight_lane_builds and builder.waiting(connection, control)
                    connection.execute(update(facts.panel_jobs).where(failure_condition).values(
                        queued_at=stamp, due_at=stamp+timedelta(seconds=1) if waiting else stamp,
                        attempts=0, error_code=None))
                return used
            with building(connection, control["tenant_id"]) as view, at_time(stamp):
                if models.membership.panel_blocked(connection, control["tenant_id"], family, identity):
                    raise models.membership.MembershipPending()
                payload = build_payload(view.session, family, identity)
                budget = None
                express = None
                budget_expected = False
                if family == 'observability':
                    from app import restore_slack, express_priority
                    if restore_slack.SCOPE in view.cache:
                        budget_expected = True
                        with restore_slack.isolated(connection, 'prepare'):
                            budget = restore_slack.prepare(view, view.cache[restore_slack.SCOPE], stamp,
                                                           control['generation'])
                        if budget is not None and express_priority.protect_restores(connection):
                            from app import express_queue
                            with restore_slack.isolated(connection, 'queue-prepare'):
                                express = express_queue.prepare(view, budget, stamp)
                # Lock only at publication, not while computing. A concurrent
                # invalidation before this lock wins and the older result is
                # discarded; one arriving afterwards waits for this commit and
                # remains queued for the next turn.
                selected = connection.execute(select(facts.panel_jobs.c.requested_version).where(
                    condition).with_for_update()).scalar_one_or_none()
                if selected != row['requested_version']:
                    return 1
                if payload is not None:
                    models._store(connection, control, "ui/" + family, identity, version,
                                  jsonable_encoder(payload), computed_at=stamp)
                    if family == 'observability':
                        from app import restore_risk_display as display
                        if display.SCOPE in view.cache:
                            models._store(connection, control, display.SCOPE, 0, version,
                                          jsonable_encoder(view.cache[display.SCOPE]), computed_at=stamp)
                    budget_saved = False
                    if budget is not None:
                        with restore_slack.isolated(connection, 'publish'):
                            models._store(connection, control, restore_slack.SCOPE, 0, version,
                                          jsonable_encoder(budget), computed_at=stamp)
                            budget_saved = True
                    if budget_expected and not budget_saved:
                        # Version the veto separately: retain the last estimate for
                        # diagnostics, but do not spend it or extend its streak.
                        models._store(connection, control, restore_slack.FAILURE_SCOPE, 0, version,
                                      dict(failed_version=version), computed_at=stamp)
                    if express is not None:
                        with restore_slack.isolated(connection, 'queue-publish'):
                            models._store(connection, control, express_queue.SCOPE, 0, version,
                                          jsonable_encoder(express), computed_at=stamp)
                    if family == 'wave-cost':
                        models.cost_publications.record(connection, control, identity, view, stamp)
                else:
                    connection.execute(delete(models.snapshots).where(models.snapshots.c.tenant_id == control["tenant_id"],
                        models.snapshots.c.scope_type == "ui/" + family, models.snapshots.c.scope_id == identity))
                    if family == 'waves':
                        from app import console_wave_list_pages
                        console_wave_list_pages.discard(connection, control['tenant_id'], identity)
                    if family == 'wave-cost':
                        models.cost_publications.discard(connection, control, identity)
                if family=='pipeline-wave':
                    models.pipeline_history.complete_wave(view,control,identity,payload,version,stamp)
                connection.execute(delete(facts.panel_jobs).where(failure_condition))
    except models.flight_board_inputs.InputsPending as error:
        models.flight_board_inputs.request_replay(connection,control,kind=error.kind)
        stamp=models.now()
        connection.execute(update(facts.panel_jobs).where(failure_condition).values(attempts=0,
            error_code='FLIGHT_BOARD_INPUT_PENDING',queued_at=stamp,due_at=stamp+timedelta(seconds=1)))
    except models.pipeline_history.InputsPending:
        # Pending dependencies yield their queue position as well as delaying
        # the retry; otherwise an old job can repeatedly overtake ready panels.
        stamp=models.now()
        connection.execute(update(facts.panel_jobs).where(failure_condition).values(attempts=0,
            error_code='PIPELINE_INPUT_PENDING',queued_at=stamp,due_at=stamp+timedelta(seconds=1)))
    except models.membership.MembershipPending:
        # Expected preparation, not an exponential error/backoff. A long
        # materialization must become publishable soon after its final ack.
        stamp=models.now()
        values=dict(attempts=0,error_code="MEMBERSHIP_PENDING",queued_at=stamp,due_at=stamp+timedelta(seconds=1))
        connection.execute(update(facts.panel_jobs).where(failure_condition).values(**values))
    except models.event_recovery.RecoveryPending:
        stamp=models.now()
        connection.execute(update(facts.panel_jobs).where(failure_condition).values(attempts=0,
            error_code="EVENT_RECOVERY_PENDING",queued_at=stamp,due_at=stamp+timedelta(seconds=1)))
    except models.ArchivePending:
        stamp=models.now()
        connection.execute(update(facts.panel_jobs).where(failure_condition).values(attempts=0,
            error_code='ARCHIVE_PENDING',queued_at=stamp,due_at=stamp+timedelta(seconds=1)))
    except models.ProjectionUnavailable as error:
        if family == 'wave-cost':
            # Logical FIFO rotates among costs only. Yield the shared queue
            # too, without postponing the reserved turn on a frozen clock.
            stamp = models.now()
            next_position = max(facts.timestamp(stamp),
                facts.timestamp(row['queued_at']) + timedelta(microseconds=1))
            connection.execute(update(facts.panel_jobs).where(failure_condition).values(attempts=0,
                error_code='COST_PENDING', queued_at=next_position, due_at=stamp,
                first_requested_version=int(control['version'])+1))
        else:
            _defer_failed_panel(connection, failure_condition, row, error)
    except Exception as error:
        _defer_failed_panel(connection, failure_condition, row, error)
    return 1


def build_payload(session, family, identity):
    from app import main
    from app.console_read_models import scopes
    if not scopes.covers_reader(session.connection(), family, identity):
        return None
    if family == 'wave-cost':
        if session.get(main.Wave, identity) is None or not main.cost_settings_for_read(session).cost_estimation_enabled:
            return None
        return main.get_wave_cost_estimate(identity, session)
    if family == "operational-alerts":
        return main.operational_alerts(session=session)
    if family == "observability":
        return main.observability(session=session)
    if family == "console-security":
        return main.console_security_overview(session)
    if family == "operations":
        if identity and session.get(main.MigrationProject, identity) is None:
            return None
        return main.operations_overview(project_id=identity or None, session=session)
    if family == "source-summary":
        return main._calculate_source_summary(identity, session) if session.get(main.Source, identity) else None
    if family == 'source-summary-light':
        if not session.get(main.Source, identity):
            return None
        payload = main.source_summary(identity, session, operational=True)
        payload[LIGHT_INVENTORY_KEY] = LIGHT_INVENTORY_VERSION
        return payload
    if family == "source-report":
        from app import console_source_report_pages
        return console_source_report_pages.header(current(session),identity)
    if family == 'source-report-wave':
        from app import console_source_report_pages
        return console_source_report_pages.row(current(session),identity)
    if family == 'restore-monitor-wave':
        from app import console_restore_monitor
        return console_restore_monitor.build(current(session),identity)
    if family == 'pipeline-wave':
        from app import console_pipeline_statistics
        return console_pipeline_statistics.build_wave(current(session), identity)
    if family == 'flight-board-wave':
        from app import console_flight_board_inputs
        return console_flight_board_inputs.build(current(session), identity)
    if family == 'pipeline-run':
        from app import console_pipeline_history
        return console_pipeline_history.build_run(current(session),identity)
    if family=='pipeline-history':
        from app import console_pipeline_history
        return console_pipeline_history.source_header(current(session),identity)
    if family == "waves":
        return {"items": main.list_waves(identity, session)} if session.get(main.Source, identity) else None
    if family == "sources":
        return {"items": main.list_sources(session, compact=False)}
    if family == "projects":
        return {"items": main.list_migration_projects(False, session)}
    if family == "project-summary":
        project = session.get(main.MigrationProject, identity)
        return main.migration_project_metrics(session, project, include_costs=False) if project else None
    if family == "discovery-queue":
        if identity and session.get(main.MigrationProject, identity) is None:
            return None
        return {"items": main.discovery_queue(project_id=identity or None, session=session)}
    if family == "deep-audits":
        if identity and session.get(main.MigrationProject, identity) is None:
            return None
        return main.deep_audits(project_id=identity or None, session=session)
    if family == "active-operations":
        if identity and session.get(main.MigrationProject, identity) is None:
            return None
        return main.active_operations(project_id=identity or None, session=session)
    if family == "transfer-queue":
        if identity and session.get(main.MigrationProject, identity) is None:
            return None
        return main.transfer_queue(project_id=identity or None, session=session)
    raise ValueError("Unsupported panel")


def _canonical(value):
    if isinstance(value, dict):
        return {key: _canonical(entry) for key, entry in value.items()}
    if isinstance(value, list):
        return [_canonical(entry) for entry in value]
    if isinstance(value, str) and re.match(r"^\d{4}-\d\d-\d\d[T ]\d\d:", value):
        try:
            return facts.timestamp(value).isoformat()
        except ValueError:
            pass
    return value


@contextmanager
def _comparison_transaction(engine):
    # Isolation belongs to this connection. Wrapping an already instrumented
    # engine in OptionEngine nests dispatchers and can reject the read guard.
    with engine.connect() as connection:
        if connection.dialect.name == 'postgresql':
            connection = connection.execution_options(isolation_level='REPEATABLE READ')
        with connection.begin():
            yield connection


def _admit_source_comparison(connection, family, source, *, promote, demote):
    """Share an interactive slot; reserve Root only for rollout changes."""
    from app import console_read_admission, console_read_models as models
    if family not in ('waves', 'pipeline-history') and family not in GLOBAL_OPERATIONAL_PANELS:
        raise ValueError('Unexpected source comparison')
    if not demote:
        if not promote and connection.dialect.name == 'postgresql':
            connection.execute(text('SET TRANSACTION READ ONLY'))
        if not console_read_admission.try_admit(connection, family, source):
            unavailable = _ComparisonBusy if family in COMPARISON_WAIT_FAMILIES else models.ProjectionUnavailable
            raise unavailable('Aguarde uma vaga para comparar os dados do painel.')
    if (promote or demote) and not models._lock(connection):
        if family in COMPARISON_WAIT_FAMILIES and promote:
            raise _ComparisonBusy('Aguarde a transação atual do consolidador.')
        raise models.ProjectionUnavailable('Consolidador ocupado.' if family == 'pipeline-history'
            else 'Aguarde a transação atual do consolidador.')


class _ComparisonBusy(RuntimeError):
    """Only a temporary input barrier, before any reference calculation."""


def _foreign_operations_changes(connection, control, project):
    """Prove independence for a small, complete set of other-source updates.

    Never infer ownership from a sample or just the current source. In
    particular, queue/object changes also affect wave-owned live counters.
    """
    from app import main, console_read_models as models
    changes = models.changes.c
    rows = connection.execute(select(changes.entity_type, changes.entity_id,
        changes.source_id, changes.previous_source_id, changes.bootstrap).where(
            changes.tenant_id.in_(models.capture_namespace.input_tenants(control))).limit(65)).all()
    if not rows or len(rows) > 64:
        return False
    grouped = defaultdict(dict)
    sources = set()
    for kind, key, source, previous, bootstrap in rows:
        if bootstrap or not source or previous != source:
            return False
        if kind not in ('objects', 'transfer_queue_items', 'discovery_jobs',
                        'transfer_lane_segments', 'transfer_dispatch_batches'):
            return False
        if key in grouped[kind]:
            return False
        grouped[kind][key] = source
        sources.add(source)
    owners = set(connection.scalars(select(main.Source.id).where(main.Source.id.in_(sources),
        main.Source.migration_project_id != project)))
    if owners != sources:
        return False
    for kind, table in [('objects', main.ObjectRecord), ('transfer_queue_items', main.TransferQueueItem),
                        ('transfer_lane_segments', main.TransferLaneSegment),
                        ('transfer_dispatch_batches', main.TransferDispatchBatch),
                        ('discovery_jobs', main.DiscoveryJob)]:
        keys = grouped.get(kind)
        if not keys:
            continue
        ledger = models.ledger.c
        # Bound previous packets too. Missing, moved or inconsistent ownership
        # must wait for consolidation, including deletes and legacy joins.
        wave_id = literal(None) if kind == 'discovery_jobs' else table.wave_id
        query = select(table.id, table.source_id, wave_id, func.substr(ledger.payload_json,1,8193)).select_from(
            table).join(models.ledger, and_(ledger.tenant_id == control['tenant_id'],
                ledger.entity_type == kind, ledger.entity_id == table.id)).where(table.id.in_(keys))
        if kind != 'discovery_jobs':
            query = query.join(main.Wave, and_(main.Wave.id == wave_id, main.Wave.source_id == table.source_id))
        if kind == 'transfer_queue_items':
            query = query.join(main.ObjectRecord, and_(main.ObjectRecord.id == table.object_id,
                main.ObjectRecord.source_id == table.source_id, main.ObjectRecord.wave_id == table.wave_id))
        records = connection.execute(query).all()
        if len(records) != len(keys):
            return False
        for key, source, wave, packet in records:
            if source != keys[key] or len(packet) > 8192:
                return False
            try:
                old = json.loads(packet)
            except (ValueError, RecursionError):
                return False
            if not isinstance(old, dict) or old.get('s') != source or old.get('w') != wave:
                return False
    return True


def configure_reader(engine, family, identity, *, promote=False, demote=False,
                     max_report_bytes=None, report_budget_seconds=None, wait_seconds=0, on_wait=None):
    from app import console_read_models as models
    if type(wait_seconds) is not int or not 0 <= wait_seconds <= 120 or (
            wait_seconds and (family not in COMPARISON_WAIT_FAMILIES or demote)):
        raise ValueError('Invalid comparison wait budget')
    deadline = time.monotonic() + wait_seconds
    interval = 0.5 if promote or wait_seconds == 1 else 2
    previous_reason = None
    while True:
        try:
            return _configure_once(engine, family, identity, promote=promote, demote=demote,
                max_report_bytes=max_report_bytes, report_budget_seconds=report_budget_seconds)
        except _ComparisonBusy as error:
            # The previous transaction, lock and admission slot are gone.
            reason = str(error)
            remaining = deadline - time.monotonic()
            if remaining < interval:
                raise models.ProjectionUnavailable(reason) from None
            if on_wait is not None and reason != previous_reason:
                on_wait(reason)
                previous_reason = reason
            time.sleep(interval)
            if time.monotonic() > deadline:
                raise models.ProjectionUnavailable(reason) from None


def _configure_once(engine, family, identity, *, promote=False, demote=False,
                     max_report_bytes=None, report_budget_seconds=None):
    """Explicit reference comparison, NEVER called by an HTTP reader.

    The legacy scan is deliberate and statement-bounded. Production requires
    its own approved window. All fields compare at the snapshot's as-of time,
    not at a different clock instant. Reference reads cannot mutate domain.
    """
    from app import console_read_models as models
    models.generation_context.require_active()
    if not valid_scope(family, identity):
        raise ValueError("Invalid panel scope")
    if family == 'restore-monitor':
        if max_report_bytes is not None or report_budget_seconds is not None:
            raise ValueError('Monitor comparison uses its fixed administrative budget')
        from app import console_restore_monitor
        return console_restore_monitor.configure_reader(engine,identity,promote=promote,demote=demote)
    if family == 'console-sessions':
        if max_report_bytes is not None or report_budget_seconds is not None:
            raise ValueError('Session comparison uses its fixed administrative budget')
        from app import console_sessions_read_model
        return console_sessions_read_model.configure_reader(engine,promote=promote,demote=demote)
    if family == 'observability-details':
        if max_report_bytes is not None or report_budget_seconds is not None:
            raise ValueError('Evidence comparison uses its fixed administrative budget')
        from app import console_observability_details
        return console_observability_details.configure_reader(engine,promote=promote,demote=demote)
    if family=='pipeline-history':
        if max_report_bytes is not None or report_budget_seconds is not None:
            raise ValueError('Pipeline history reference uses its fixed administrative budget')
        from app import console_pipeline_history
        return console_pipeline_history.configure_reader(engine,identity,promote=promote,demote=demote)
    if family == 'source-report':
        from app import console_source_report_pages
        return console_source_report_pages.configure_reader(engine,identity,promote=promote,demote=demote,
            max_bytes=max_report_bytes,budget_seconds=report_budget_seconds)
    if family in SOURCE_REPORT_FAMILIES:
        if max_report_bytes is not None or report_budget_seconds is not None:
            raise ValueError('Source reference resource admission is not registered yet')
        if family=='source-throughput':
            from app import console_source_series_reader as publication
            return publication.configure_reader(engine,identity,promote=promote,demote=demote)
        from app import console_source_completion_publication as publication
        return publication.configure_reader(engine,identity,promote=promote,demote=demote)
    if family in REPORT_FAMILIES:
        from app import console_wave_report_gate as gate
        options = {}
        if max_report_bytes is not None:
            options['max_bytes'] = max_report_bytes
        if report_budget_seconds is not None:
            options['budget_seconds'] = report_budget_seconds
        return gate.configure_reader(engine, identity, promote=promote, demote=demote, **options)
    if max_report_bytes is not None or report_budget_seconds is not None:
        raise ValueError('Report resource limits require the wave-report reader')
    if family in PARENT_FAMILIES:
        from app import console_cost_parent_reference as reference
        return reference.configure_reader(engine, family, identity, promote=promote, demote=demote)
    from app.console_generation_admin import admitted
    with (admitted(engine) if family=='transfer-queue' else nullcontext()), _comparison_transaction(engine) as connection:
        if family == 'waves' or family in GLOBAL_OPERATIONAL_PANELS:
            _admit_source_comparison(connection, family, identity, promote=promote, demote=demote)
        elif not models._lock(connection):
            raise models.ProjectionUnavailable("Aguarde a transação atual do consolidador.")
        control = models.state(connection)
        if demote:
            # An exact OFF must override inherited global ON even when this
            # scope has never had its own flag. Preserve old proof metadata.
            models._upsert(connection,models.routes,dict(tenant_id=models.route_owner(control),route=family,
                scope_id=identity,enabled=False,verified_version=0,verified_at=models.now()),
                ('tenant_id','route','scope_id'),('enabled',))
            return {"family": family, "scope_id": identity, "enabled": False}
        if control["state"] != "SHADOW" or not facts.ready(connection, control["tenant_id"]):
            raise models.ProjectionUnavailable("Baseline/fatos ainda em preparação; leitura não promovida.")
        job = connection.execute(select(facts.panel_jobs.c.attempts, facts.panel_jobs.c.error_code).where(
            facts.panel_jobs.c.tenant_id == control["tenant_id"], facts.panel_jobs.c.family == family,
            facts.panel_jobs.c.scope_id == identity).limit(1)).first()
        if job:
            if job.attempts or job.error_code:
                raise models.ProjectionUnavailable("Painel pendente ou com erro; leitura não promovida.")
            raise _ComparisonBusy("Painel pendente; aguarde a consolidação.")
        if models.capture_namespace.pending(connection, control['tenant_id']):
            if not (family == 'operations' and identity > 0 and not promote
                    and _foreign_operations_changes(connection, control, identity)):
                raise _ComparisonBusy("Existem mudanças pendentes; aguarde a consolidação.")
        candidate = models.published_payload(connection, "ui/" + family, identity)
        info = candidate.pop("read_model")
        if info["availability"] != "AVAILABLE":
            raise models.ProjectionUnavailable("Projeção desatualizada; leitura não promovida.")
        if family == 'wave-cost' and models.cost_publications.read_metadata(connection, control, identity, models.now())[1]:
            raise models.ProjectionUnavailable('Custo aguardando publicação coerente; leitura não promovida.')
        if connection.dialect.name == "postgresql":
            connection.execute(text("SET LOCAL statement_timeout='30s'"))
            connection.execute(text("SET LOCAL max_parallel_workers_per_gather=0"))
        if family == 'waves':
            from app import console_wave_list_pages
            console_wave_list_pages.verify_pages(connection, control['tenant_id'], identity, candidate)
        def read_only(_c, _cursor, sql, *_args):
            if re.match(r"\s*(?:insert|update|delete|alter|drop|create)\b", sql, re.I):
                raise RuntimeError("Reference validation attempted a write")
        session = Session(bind=connection, autoflush=False, join_transaction_mode="rollback_only")
        session.info["console_projection_validation"] = True
        event.listen(connection, "before_cursor_execute", read_only)
        monitor_reference = None
        try:
            with at_time(info["computed_at"]):
                expected = jsonable_encoder(build_payload(session, family, identity))
            if family == 'transfer-queue':
                from app import console_restore_monitor
                monitor_reference = console_restore_monitor.compare(connection, control, identity)
        finally:
            event.remove(connection, "before_cursor_execute", read_only)
            session.close()
        if family in {"operations", "observability"}:
            # These are independent live signals, not object/task aggregates.
            # The HTTP envelope adds them after reading the persisted domain
            # snapshot. Never weaken comparison of its counters or timestamps.
            expected = {key: value for key, value in expected.items() if key not in {"disk", "console_presence", "projects"}}
        matches = _canonical(candidate) == _canonical(expected)
        if monitor_reference:
            matches = matches and monitor_reference['matches']
        if promote:
            if not matches:
                raise models.ProjectionUnavailable("Divergência de contrato; leitura não promovida.")
            models._upsert(connection, models.routes, dict(tenant_id=models.route_owner(control), route=family,
                scope_id=identity, enabled=True, verified_version=info["version"], verified_at=models.now()),
                ("tenant_id", "route", "scope_id"), ("enabled", "verified_version", "verified_at"))
            if monitor_reference:
                models._upsert(connection,models.routes,dict(tenant_id=models.route_owner(control),
                    route=console_restore_monitor.proof_route(control),scope_id=identity,enabled=True,
                    verified_version=control['version'],verified_at=models.now()),
                    ('tenant_id','route','scope_id'),('enabled','verified_version','verified_at'))
        return {"family": family, "scope_id": identity, "matches": matches,
                "version": info["version"], "promoted": promote,
                **({'monitor_waves_checked':monitor_reference['waves_checked']} if monitor_reference else {})}
