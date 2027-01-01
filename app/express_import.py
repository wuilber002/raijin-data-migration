"""Inventory-only scope for continuous P0 file imports; no cloud requests."""
import hashlib
import json

from fastapi import HTTPException
from sqlalchemy import BigInteger, Column, DateTime, Integer, MetaData, String, Table, select, true

from app.managed_import_preview import _JsonArrayDigest

PLANNER = 'v1-p0-import'
TB = 10**12
MAX_FILES = 10_000
RESERVE_PAGE = 250
metadata = MetaData()
monitor = Table('express_import_monitor', metadata,
    Column('run_id', BigInteger, primary_key=True, autoincrement=False),
    Column('configuration_id', BigInteger, nullable=False),
    Column('revision', Integer, nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('observed_at', DateTime(timezone=True), nullable=False),
    Column('payload', String(8192), nullable=False))
approvals = Table('express_import_approvals', metadata,
    Column('run_id', BigInteger, primary_key=True, autoincrement=False),
    Column('source_id', BigInteger, nullable=False),
    Column('configuration_id', BigInteger, nullable=False, unique=True),
    Column('revision', Integer, nullable=False),
    Column('scope', String(64), nullable=False),
    Column('actor_id', BigInteger, nullable=False),
    Column('created_at', DateTime(timezone=True), nullable=False),
    Column('revoked_at', DateTime(timezone=True)),
    Column('revoked_by', BigInteger),
    Column('hold_reason', String(64)),
    Column('risk_scope', String(64)),
    Column('risk_actor', BigInteger),
    Column('risk_at', DateTime(timezone=True)))
members = Table('express_import_members', metadata,
    Column('run_id', BigInteger, primary_key=True, autoincrement=False),
    Column('object_id', BigInteger, primary_key=True, autoincrement=False),
    Column('identity', String(64), nullable=False),
    Column('available_at', DateTime(timezone=True)),
    Column('expires_at', DateTime(timezone=True)))
active = Table('express_import_active_wave', metadata,
    Column('slot', Integer, primary_key=True, autoincrement=False),
    Column('run_id', BigInteger, nullable=False, unique=True),
    Column('wave_id', BigInteger, nullable=False, unique=True))


def identity(source, obj):
    from app import main as m
    fields = [source.id, source.migration_project_id, source.s3_bucket,
              source.aws_connection_id, source.aws_connection_region_id,
              source.aws_region, source.aws_bucket_region, source.aws_endpoint_snapshot_json,
              source.destination_bucket, source.destination_prefix, source.destination_identity_copy,
              obj.id, obj.object_key, obj.version_id, obj.etag, obj.size_bytes,
              obj.storage_class, m.object_destination_key(obj)]
    return hashlib.sha256(json.dumps(fields, separators=(',', ':')).encode()).hexdigest()


class Preview:
    """Bind the ordered revision list and its route, not just the uploaded text."""

    def __init__(self, source, payload):
        from app import main as m
        self.source = source
        self.prefixes = tuple(m.source_prefix_values(source))
        self.digest = _JsonArrayDigest()
        self.digest.add(['p0-import-v1', source.id, source.migration_project_id,
                         source.aws_connection_id, source.aws_connection_region_id,
                         source.aws_region, source.aws_bucket_region, source.s3_bucket,
                         self.prefixes, source.destination_bucket, source.destination_prefix,
                         source.destination_identity_copy, payload.max_bytes, payload.restore_days,
                         payload.restore_tier, payload.transfer_release_policy, payload.storage_class])
        self.restore_bytes = self.restore_count = 0
        self.examples = []

    def add(self, obj):
        from app import main as m
        destination = m.object_destination_key(obj)
        if (not obj.object_key.startswith(self.prefixes) or obj.object_key.startswith('/')
                or destination != m.resolve_destination_object_key(self.source, obj.object_key)):
            raise HTTPException(409, 'P0_ROUTE_CHANGED')
        self.digest.add([identity(self.source, obj), obj.archive_status])
        if m.object_requires_restore(obj):
            self.restore_count += 1
            self.restore_bytes += obj.size_bytes
        if len(self.examples) < 10:
            self.examples.append(dict(key=obj.object_key, version=obj.version_id,
                                      destination=destination, storage_class=obj.storage_class))

    def result(self, response):
        complete = response['objects'] and not any(
            response[key] for key in ('missing', 'unavailable', 'filtered_out'))
        return dict(scope=self.digest.finish() if complete else None,
                    destination_bucket=self.source.destination_bucket,
                    destination_prefix=self.source.destination_prefix,
                    restore_objects=self.restore_count, restore_bytes=self.restore_bytes,
                    examples=self.examples)


def reserve(session, source_id, payload, *, actor_id, scope):
    """Reserve a complete, explicitly previewed import. Caller commits or rolls back."""
    from app import main as m, wave_configurations as configs
    from app.express_preparation import destination_route_conflict

    source = configs.lock_source(session, source_id, nowait=True)
    m.active_source_or_409(session, source_id)
    m.require_source_region_alignment(source)
    m.require_non_overlapping_source_scope(session, source)
    if (payload.pipeline_priority != 0 or type(actor_id) is not int or actor_id <= 0
            or not scope or payload.accept_missing or payload.missing_report_id
            or payload.discovery_draft_id or payload.storage_class
            or payload.transfer_release_policy != 'AS_OBJECTS_AVAILABLE'
            or not source.destination_bucket or destination_route_conflict(session, source)
            or source.status in ('DISCOVERING', 'DISCOVERY_QUEUED', 'PAUSED')
            or m.continuous_transfer_drain_requested(session, source_id)):
        raise HTTPException(409, 'P0_IMPORT_HELD')
    m.import_discovery.validate(session, source, payload)
    keys, _ = m.parse_prioritized_wave_import(payload.content, source.s3_bucket)
    current = Preview(source, payload)
    # Keep only scalar identities across pages. Validate the entire digest
    # before writing any reservation; all locks belong to this transaction.
    frozen = []
    total = 0
    for start in range(0, len(keys), RESERVE_PAGE):
        objects, missing, unavailable, excluded = m.prioritized_wave_import_selection(
            session, source_id, keys[start:start + RESERVE_PAGE], lock=True, express=True)
        if missing or unavailable or excluded:
            raise HTTPException(409, 'P0_SELECTION_CHANGED')
        for obj in objects:
            current.add(obj)
            frozen.append((obj.id, identity(source, obj)))
            total += obj.size_bytes
    if not frozen or current.digest.finish() != scope:
        raise HTTPException(409, 'P0_SELECTION_CHANGED')
    settings = m.runtime_settings(session)
    run = m.DynamicPipelineRun(
        source_id=source_id, planner_version=PLANNER, status='SCHEDULED',
        target_max_bytes=payload.max_bytes, target_transfer_seconds=payload.restore_days * 21600,
        max_objects=MAX_FILES, restore_horizon_waves=1,
        restore_safety_seconds=settings.dynamic_restore_safety_seconds,
        restore_days=payload.restore_days, restore_tier=payload.restore_tier,
        transfer_strategy='AS_OBJECTS_AVAILABLE', scheduled_restores=True,
        discovery_generation=int(source.discovery_generation or 0))
    session.add(run)
    session.flush()
    config = configs.record(session, source, 'import-pipeline', payload, run=run,
                            imported=len(frozen), total_objects=len(frozen), total_size_bytes=total)
    session.execute(approvals.insert().values(run_id=run.id, source_id=source_id,
        configuration_id=config.id, revision=config.revision, scope=scope,
        actor_id=actor_id, created_at=m.utcnow()))
    for start in range(0, len(frozen), RESERVE_PAGE):
        page = frozen[start:start + RESERVE_PAGE]
        session.execute(m.ImportPipelineItem.__table__.insert(), [
            dict(pipeline_run_id=run.id, object_id=oid, sequence=i)
            for i, (oid, _) in enumerate(page, start + 1)])
        session.execute(members.insert(), [dict(run_id=run.id, object_id=oid,
            identity=digest) for oid, digest in page])
    m.record_event(session, 'P0_IMPORT_APPROVED',
                   f'Run #{run.id}: {len(frozen)} exact revisions approved by #{actor_id}.',
                   source_id=source_id)
    return run


def check_ready(session):
    from app import main as m, express_restore_index
    if not m.express_priority.ui_build():
        raise HTTPException(409, 'P0_IMPORT_HELD')
    if session.get_bind().dialect.name == 'postgresql' and express_restore_index.status(
            session.connection()) != 'READY':
        raise HTTPException(409, 'P0_INDEX_REQUIRED')


def check_dynamic(session, source, payload):
    from app import main as m
    from app.express_preparation import destination_route_conflict
    check_ready(session)
    if (source.destination_bucket != payload.approved_destination
            or destination_route_conflict(session, source)
            or source.status in ('DISCOVERING', 'DISCOVERY_QUEUED', 'PAUSED')
            or m.continuous_transfer_drain_requested(session, source.id)):
        raise HTTPException(409, 'P0_IMPORT_HELD')


def ordinary_exclusions(session, source_id):
    """Keep future P0 pages out of normal packing under the same source fence."""
    from app import main as m
    run, cfg = m.DynamicPipelineRun, m.WaveCreationConfiguration
    scopes = session.scalars(select(run).join(approvals, approvals.c.run_id == run.id)
        .join(cfg, cfg.id == approvals.c.configuration_id)
        .where(run.source_id == source_id, run.planner_version == PLANNER,
               run.status.in_(('SCHEDULED', 'IN_PROGRESS')), cfg.mode == 'dynamic',
               approvals.c.revoked_at.is_(None)))
    for owner in scopes:
        try:
            selection = m.pipeline_prefixes.selection(session, owner)
        except ValueError:
            yield m.false()
            return
        match = m.pipeline_prefixes.predicate(m.ObjectRecord.object_key, selection) if selection else true()
        storage = owner.selection_storage_class
        if storage == 'UNKNOWN':
            match = match & m.ObjectRecord.storage_class.is_(None)
        elif storage:
            match = match & (m.func.upper(m.ObjectRecord.storage_class) == storage)
        yield match.is_not(True)


def dynamic_scope(source, run):
    from app import main as m
    fields = ['dynamic-v1', source.id, source.migration_project_id, source.s3_bucket,
              source.aws_connection_id, source.aws_connection_region_id, source.aws_region,
              source.aws_bucket_region, source.aws_endpoint_snapshot_json, m.source_prefix_values(source),
              source.destination_bucket, source.destination_prefix, source.destination_identity_copy,
              int(source.discovery_generation or 0), run.selection_prefix, run.selection_storage_class,
              run.target_max_bytes, run.restore_days, run.restore_tier, run.transfer_strategy]
    return hashlib.sha256(json.dumps(fields).encode()).hexdigest()


def authorize(session, source_id, payload, actor):
    """Only an explicit exact-scope confirmation can reserve a continuous import."""
    from app import main as m
    from app.express_preparation import source_etag
    check_ready(session)
    run = reserve(session, source_id, payload, actor_id=actor, scope=payload.approved_import_scope)
    item, obj = m.ImportPipelineItem, m.ObjectRecord
    query = select(obj.etag, obj.size_bytes, m.express_priority.empty_multipart_checkpoint(obj),
                   obj.multipart_upload_marker, obj.multipart_upload_id, m.express_priority.no_delivery_evidence(obj)
                   ).join(item, item.object_id == obj.id).where(item.pipeline_run_id == run.id)
    for tag, size, empty, marker, upload, undelivered in session.execute(query.execution_options(yield_per=RESERVE_PAGE)):
        if not source_etag(tag) or type(size) is not int or size < 0 or not empty or marker or upload or not undelivered:
            raise HTTPException(409, 'P0_UNSAFE_OBJECT')
    return run


def _risk(session, approval):
    from app import main as m
    from app.express_import_plan import risk_token
    item, obj = m.ImportPipelineItem, m.ObjectRecord
    row = session.execute(select(obj.id, obj.size_bytes, obj.object_key).join(item, item.object_id == obj.id)
        .where(item.pipeline_run_id == approval.run_id, item.wave_id.is_(None))
        .order_by(item.sequence).limit(1)).first()
    if row and row.size_bytes > TB:
        return dict(token=risk_token(approval.scope, approval.run_id, row.id, row.size_bytes),
                    key=row.object_key, size=row.size_bytes)


def controls(session, runs, admin):
    from app import main as m
    from app.console_read_facts import timestamp
    ids = [r.id for r in runs.values() if r.planner_version == PLANNER]
    if not ids:
        return {}
    result = {}
    a, s = approvals.c, monitor.c
    from app.express_discovery import summaries
    schedules = summaries(session, ids)
    from app.express_revisions import history
    waiting = dict(session.execute(select(history.c.run_id, history.c.revision).where(
        history.c.run_id.in_(ids), history.c.state == 'PENDING')).all())
    now = m.utcnow()
    cfg = m.WaveCreationConfiguration
    for row in session.execute(select(approvals, s.payload, cfg.mode).select_from(approvals)
            .outerjoin(cfg, cfg.id == a.configuration_id).outerjoin(monitor,
            (s.run_id == a.run_id) & (s.source_id == a.source_id) &
            (s.revision == cfg.revision) & (s.source_id == cfg.source_id) &
            (s.configuration_id == a.configuration_id) & (s.revision == a.revision))
            .where(a.run_id.in_(ids))).mappings():
        control = dict(revoked=bool(row.revoked_at), reason=row.hold_reason)
        if row.run_id in waiting:
            control['pending_revision'] = waiting[row.run_id]
        if row.run_id in schedules:
            control['discovery'] = schedules[row.run_id]
        if row.payload:
            point = json.loads(row.payload)
            age = (now - timestamp(point['observed_at'])).total_seconds()
            point['stale'] = point['run_state'] != 'COMPLETED' and not 0 <= age <= 60
            expiry = timestamp(point.get('valid_until'))
            if point['stale'] or expiry and now >= expiry or row.revoked_at or runs[row.run_id].completed_at:
                point.update(capacity_bytes=None, eta=None, capacity_reason=None)
            if row.hold_reason not in (None, 'AWAITING_OCI_RECEIPTS') or point['catching_up']:
                point['eta'] = None
            control['progress'] = point
        if admin and not row.revoked_at and (not runs[row.run_id].completed_at or row.run_id in schedules
                                             or row.mode == 'dynamic'):
            control['scope'] = row.scope
            if row.hold_reason == 'RISK_APPROVAL_REQUIRED':
                control['risk'] = _risk(session, row)
        result[row.run_id] = {'express_import': control}
    return result


def change(session, source_id, run_id, action, payload, actor):
    from app import main as m
    if action not in ('revoke', 'accept-risk') or not actor:
        raise HTTPException(422, 'EXPRESS_INVALID_ACTION')
    m.wave_configurations.lock_source(session, source_id, nowait=True)
    row = session.execute(select(approvals).where(approvals.c.run_id == run_id,
        approvals.c.source_id == source_id).with_for_update()).mappings().first()
    if not row or row.revoked_at or payload.get('scope') != row.scope:
        raise HTTPException(409, 'P0_SELECTION_CHANGED')
    if action == 'revoke':
        from app.express_revisions import history
        session.execute(history.update().where(history.c.run_id == run_id,
            history.c.state == 'PENDING').values(state='CANCELLED'))
        from app.express_discovery import schedules
        session.execute(schedules.update().where(schedules.c.run_id == run_id).values(enabled=False))
        changes = dict(revoked_at=m.utcnow(), revoked_by=actor, hold_reason='P0_IMPORT_HELD')
        kind = 'P0_IMPORT_REVOKED'
    else:
        risk = _risk(session, row)
        if (row.hold_reason != 'RISK_APPROVAL_REQUIRED' or not risk
                or payload.get('token') != risk['token'] or payload.get('accept_expiry') is not True):
            raise HTTPException(409, 'P0_SELECTION_CHANGED')
        changes = dict(risk_actor=actor, risk_at=m.utcnow(), risk_scope=risk['token'], hold_reason=None)
        kind = 'P0_IMPORT_EXPIRY_ACCEPTED'
    session.execute(approvals.update().where(approvals.c.run_id == run_id).values(**changes))
    m.record_event(session, kind, f'P0 run #{run_id}: {action} by #{actor}.'
        + (f" Scope: {changes['risk_scope']}." if action == 'accept-risk' else ''), source_id=source_id)
