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

from sqlalchemy import and_, delete, event, inspect, or_, select, text, update
from sqlalchemy.orm import Session
from fastapi.encoders import jsonable_encoder

from app import console_read_facts as facts

_active = ContextVar("console_panel_builder", default=None)
_reference_time = ContextVar("console_panel_reference_time", default=None)
_http_reads = ContextVar("console_projection_http_reads", default=None)
_point_read = ContextVar("console_projection_point_read", default=None)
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
INTERNAL_FAMILIES = frozenset({'source-report-wave','restore-monitor-wave','pipeline-wave','pipeline-run','flight-board-wave'})
PROGRESS_FAMILIES = {"transfer": frozenset({"transfer-queue", "operational-alerts", "operations", "observability", 'restore-monitor-wave'}), "audit": frozenset({"deep-audits"}),
                     "mixed": frozenset({"transfer-queue", "deep-audits", "operational-alerts", "operations", "observability", 'restore-monitor-wave'}),
                     "security": frozenset({"console-security"}), 'cost': frozenset(), 'report': frozenset()}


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
            "id", "decision_reason", "priority_details_json", "predicted_transfer_seconds"}}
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

    def timing(self, wave_id, *, totals=None):
        get = lambda field, last=False: facts.edge(self.connection, self.tenant, "objects", "wave", wave_id, field, last=last)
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
        for wave in waves:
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
            started = facts.edge(self.connection, self.tenant, "objects", "wave", wave.id, "started_at")
            completed = facts.edge(self.connection, self.tenant, "objects", "wave", wave.id, "completed_at", last=True)
            rows.append((wave, totals["objects"], totals["bytes"], started, completed,
                         totals["transferred_objects"], totals["transferred_bytes"]))
            timing = self.timing(wave.id)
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


def read(session, family, identity=0):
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
    if not models.route_enabled(session.connection(), family, identity, fallback_global=True):
        return None
    if family in {"source-summary", "waves", "source-report"} and session.connection().execute(
            text("SELECT id FROM sources WHERE id=:id"), {"id": identity}).first() is None:
        # A delayed deletion job must not make an orphan snapshot look like a
        # source that still exists. This is a metadata PK seek, not a rebuild.
        raise HTTPException(status_code=404, detail="Source not found")
    if family == 'wave-cost' and session.connection().execute(text('SELECT id FROM waves WHERE id=:id'), {'id': identity}).first() is None:
        raise HTTPException(status_code=404, detail='Wave not found')
    try:
        payload = models.published_payload(session.connection(), "ui/" + family, identity)
        if family == 'wave-cost' and not models.cost_publications.valid_payload(payload, identity):
            raise models.ProjectionUnavailable('Estimativa persistida incompatível ou inválida; necessária revisão administrativa.')
        job = session.connection().execute(select(facts.panel_jobs).where(
            facts.panel_jobs.c.tenant_id == models.state(session.connection())["tenant_id"],
            facts.panel_jobs.c.family == family, facts.panel_jobs.c.scope_id == identity)).mappings().first()
        if models.membership.panel_blocked(session.connection(), models.state(session.connection())["tenant_id"], family, identity):
            payload["read_model"]["availability"] = "STALE"
            payload["read_model"]["reason_codes"] = list(payload["read_model"]["reason_codes"]) + ["MEMBERSHIP_CHANGES_PENDING"]
        if job and (job["error_code"] or models._age(job["queued_at"]) > 15):
            payload["read_model"]["availability"] = "STALE"
            payload["read_model"]["reason_codes"] = list(payload["read_model"]["reason_codes"]) + [
                "MEMBERSHIP_CHANGES_PENDING" if job["error_code"] == "MEMBERSHIP_PENDING" else
                "EVENT_RECOVERY_PENDING" if job["error_code"] == "EVENT_RECOVERY_PENDING" else
                'COST_INPUT_PENDING' if job['error_code'] == 'COST_PENDING' else
                'ARCHIVE_PENDING' if job['error_code'] == 'ARCHIVE_PENDING' else
                "PANEL_BUILD_ERROR" if job["error_code"] else "PANEL_LAG"]
        payload["read_model"]["reason_codes"] = list(dict.fromkeys(payload["read_model"]["reason_codes"]))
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
    except models.ProjectionUnavailable as error:
        raise HTTPException(status_code=503, detail=str(error), headers={"Retry-After": "5"}) from error


def publish(connection, control, touched, version, *, families=None):
    """Schedule durable coalesced panel work; never calculate it on a GET."""
    from app import main, console_read_models as models
    if families is not None and not set(families) <= FAMILIES | INTERNAL_FAMILIES:
        raise ValueError("Unsupported progress panel family")
    if families is not None and not families:
        return
    if (not facts.ready(connection, control["tenant_id"]) or
        "s3_bucket" not in {column["name"] for column in inspect(connection).get_columns("sources")}):
        return
    # Nothing runs per browser. Only dirty sources and metadata scopes publish.
    source_ids = {identity for scope, identity in touched if scope == "source" and models.scopes.source_allowed(connection, identity)}
    if not source_ids and not any(scope in {"project", "global"} for scope, _ in touched):
        return
    pairs = {(family, identity) for identity in source_ids for family in ("source-summary", "waves", "source-report",'pipeline-history')}
    pairs.update((family,identity) for scope,identity in touched if scope=='wave'
        for family in ('source-report-wave','restore-monitor-wave','pipeline-wave','flight-board-wave'))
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
        pairs.update(('pipeline-run',identity) for scope,identity in touched if scope=='pipeline-run')
    if not pairs:
        return
    models.pipeline_history.dirty_waves(connection,control,
        [identity for family,identity in pairs if family=='pipeline-wave'],version)
    stamp = models.now()
    rows = [dict(tenant_id=control["tenant_id"], family=family, scope_id=identity,
        queued_at=stamp, due_at=stamp, attempts=0, error_code=None, requested_version=version) for family, identity in pairs]
    # Preserve original age and error backoff when more changes coalesce.
    models._upsert(connection, facts.panel_jobs, rows, ("tenant_id", "family", "scope_id"), ("requested_version",))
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
        pairs.update((family, identity) for identity in ids for family in ("source-summary", "waves", "source-report",'pipeline-history'))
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
            ("tenant_id", "family", "scope_id"), ("requested_version",))
    connection.execute(update(facts.panel_bootstrap).where(
        facts.panel_bootstrap.c.tenant_id == control["tenant_id"]).values(**values))
    return max(1, len(ids))


def pending(connection, tenant):
    from app import console_read_models as models
    from app.console_read_models import now, membership
    return not membership.ready(connection, tenant) or seed_pending(connection, tenant) or models.observability_navigation.work_pending(connection, models.state(connection)) or connection.execute(select(facts.panel_jobs.c.family).where(
        facts.panel_jobs.c.tenant_id == tenant,
        (facts.panel_jobs.c.attempts == 0) | (facts.panel_jobs.c.due_at <= now())).limit(1)).first() is not None


def tick(connection, control, version, *, preferred_family=None, max_units=1):
    from app import console_read_models as models
    if not facts.ready(connection, control["tenant_id"]) or not models.membership.ready(connection, control["tenant_id"]):
        return 0
    if preferred_family is not None and preferred_family != 'wave-cost':
        raise ValueError('Unsupported preferred panel family')
    if type(max_units) is not int or not 1<=max_units<=1000:
        raise ValueError('Invalid panel entity budget')
    row = models.cost_publications.select_job(connection, control, models.now()) if preferred_family else None
    if row is None:
        row = connection.execute(select(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id == control["tenant_id"],
            facts.panel_jobs.c.due_at <= models.now()).order_by(facts.panel_jobs.c.queued_at, facts.panel_jobs.c.family,
                facts.panel_jobs.c.scope_id).limit(1)).mappings().first()
        if row is not None and row['family'] == 'wave-cost':
            row = models.cost_publications.select_job(connection, control, models.now())
    # The evidence index uses this same Root lane/budget, not another worker.
    # A reserved cost turn retains priority; ordinary DTOs cannot starve replay.
    if preferred_family is None and (row is None or version%4==2) and models.observability_navigation.work_pending(connection,control):
        return models.observability_navigation.advance(connection,control,max_units)
    if row is None:
        return 0
    family, identity = row["family"], row["scope_id"]
    condition = and_(facts.panel_jobs.c.tenant_id == control["tenant_id"],
        facts.panel_jobs.c.family == family, facts.panel_jobs.c.scope_id == identity)
    try:
        with connection.begin_nested():
            stamp = models.now()
            if family == models.flight_lane_builds.FAMILY:
                used,done=models.flight_lane_builds.advance(connection,control,max_units)
                if done:
                    connection.execute(delete(facts.panel_jobs).where(condition))
                else:
                    connection.execute(update(facts.panel_jobs).where(condition).values(
                        queued_at=stamp,due_at=stamp,attempts=0,error_code=None))
                return used
            if family == models.flight_source_capacity.FAMILY:
                used,done=models.flight_source_capacity.advance(connection,control,max_units)
                if done:
                    connection.execute(delete(facts.panel_jobs).where(condition))
                else:
                    connection.execute(update(facts.panel_jobs).where(condition).values(
                        queued_at=stamp,due_at=stamp,attempts=0,error_code=None))
                return used
            if family==models.flight_capacity_inputs.FAMILY:
                used,done=models.flight_capacity_inputs.advance(connection,control,max_units)
                if done:connection.execute(delete(facts.panel_jobs).where(condition))
                else:
                    connection.execute(update(facts.panel_jobs).where(condition).values(
                        queued_at=stamp,due_at=stamp,attempts=0,error_code=None))
                return used
            if family==models.flight_idle_builds.FAMILY:
                used,done=models.flight_idle_builds.advance(connection,control,max_units)
                if done:connection.execute(delete(facts.panel_jobs).where(condition))
                else:
                    connection.execute(update(facts.panel_jobs).where(condition).values(
                        queued_at=stamp,due_at=stamp,attempts=0,error_code=None))
                return used
            replay_kind = next((kind for kind, fields in models.flight_board_inputs.REPLAYS.items()
                if family == fields[2]), None)
            if replay_kind is not None:
                used,done=models.flight_board_inputs.advance(connection,control,max_units,kind=replay_kind)
                if done:
                    connection.execute(delete(facts.panel_jobs).where(condition))
                else:
                    connection.execute(update(facts.panel_jobs).where(condition).values(
                        queued_at=stamp,due_at=stamp,attempts=0,error_code=None))
                return used
            with building(connection, control["tenant_id"]) as view, at_time(stamp):
                if models.membership.panel_blocked(connection, control["tenant_id"], family, identity):
                    raise models.membership.MembershipPending()
                payload = build_payload(view.session, family, identity)
                if payload is not None:
                    models._store(connection, control, "ui/" + family, identity, version,
                                  jsonable_encoder(payload), computed_at=stamp)
                    if family == 'wave-cost':
                        models.cost_publications.record(connection, control, identity, view, stamp)
                else:
                    connection.execute(delete(models.snapshots).where(models.snapshots.c.tenant_id == control["tenant_id"],
                        models.snapshots.c.scope_type == "ui/" + family, models.snapshots.c.scope_id == identity))
                    if family == 'wave-cost':
                        models.cost_publications.discard(connection, control, identity)
                if family=='pipeline-wave':
                    models.pipeline_history.complete_wave(view,control,identity,payload,version,stamp)
                connection.execute(delete(facts.panel_jobs).where(condition))
    except models.flight_board_inputs.InputsPending as error:
        models.flight_board_inputs.request_replay(connection,control,kind=error.kind)
        stamp=models.now()
        connection.execute(update(facts.panel_jobs).where(condition).values(attempts=0,
            error_code='FLIGHT_BOARD_INPUT_PENDING',queued_at=stamp,due_at=stamp+timedelta(seconds=1)))
    except models.pipeline_history.InputsPending:
        connection.execute(update(facts.panel_jobs).where(condition).values(attempts=0,
            error_code='PIPELINE_INPUT_PENDING',due_at=models.now()+timedelta(seconds=1)))
    except models.membership.MembershipPending:
        # Expected preparation, not an exponential error/backoff. A long
        # materialization must become publishable soon after its final ack.
        stamp=models.now()
        values=dict(attempts=0,error_code="MEMBERSHIP_PENDING",due_at=stamp+timedelta(seconds=1))
        if family==models.flight_board_inputs.FAMILY:
            values['queued_at']=stamp
        connection.execute(update(facts.panel_jobs).where(condition).values(**values))
    except models.event_recovery.RecoveryPending:
        connection.execute(update(facts.panel_jobs).where(condition).values(attempts=0,
            error_code="EVENT_RECOVERY_PENDING", due_at=models.now()+timedelta(seconds=1)))
    except models.ArchivePending:
        connection.execute(update(facts.panel_jobs).where(condition).values(attempts=0,
            error_code='ARCHIVE_PENDING', due_at=models.now()+timedelta(seconds=1)))
    except models.ProjectionUnavailable as error:
        if family == 'wave-cost':
            connection.execute(update(facts.panel_jobs).where(condition).values(attempts=0,
                error_code='COST_PENDING', due_at=models.now(), first_requested_version=int(control['version'])+1))
        else:
            attempts = row['attempts']+1
            connection.execute(update(facts.panel_jobs).where(condition).values(attempts=attempts,
                error_code=type(error).__name__[:80], due_at=models.now()+timedelta(seconds=min(300, 5*2**min(attempts-1, 6)))))
    except Exception as error:
        attempts = row["attempts"] + 1
        connection.execute(update(facts.panel_jobs).where(condition).values(attempts=attempts,
            error_code=type(error).__name__[:80], due_at=models.now() + timedelta(seconds=min(300, 5 * 2**min(attempts-1, 6)))))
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


def configure_reader(engine, family, identity, *, promote=False, demote=False,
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
        if not models._lock(connection):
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
        if models.capture_namespace.pending(connection, control['tenant_id']):
            raise models.ProjectionUnavailable("Existem mudanças pendentes; aguarde a consolidação.")
        if connection.execute(select(facts.panel_jobs.c.family).where(facts.panel_jobs.c.tenant_id == control["tenant_id"],
                facts.panel_jobs.c.family == family, facts.panel_jobs.c.scope_id == identity).limit(1)).first():
            raise models.ProjectionUnavailable("Painel pendente ou com erro; leitura não promovida.")
        candidate = models.published_payload(connection, "ui/" + family, identity)
        info = candidate.pop("read_model")
        if info["availability"] != "AVAILABLE":
            raise models.ProjectionUnavailable("Projeção desatualizada; leitura não promovida.")
        if family == 'wave-cost' and models.cost_publications.read_metadata(connection, control, identity, models.now())[1]:
            raise models.ProjectionUnavailable('Custo aguardando publicação coerente; leitura não promovida.')
        if connection.dialect.name == "postgresql":
            connection.execute(text("SET LOCAL statement_timeout='30s'"))
            connection.execute(text("SET LOCAL max_parallel_workers_per_gather=0"))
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
            expected = {key: value for key, value in expected.items() if key not in {"disk", "console_presence"}}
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
