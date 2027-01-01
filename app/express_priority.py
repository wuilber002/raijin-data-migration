"""Frozen pipeline decisions. P0 is not a numeric urgency bonus or a lease."""
from dataclasses import dataclass
from datetime import timedelta
import json
import re
from sys import float_info

from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, CheckConstraint, and_, case, func, or_, select, true
from sqlalchemy.exc import NoResultFound

# Frozen values are retained for offline scenario replay only.
APPROVED_BATCH = None
PILOT_OPERATOR_APPROVED = False
PREPARATION_SCOPE = None
PREPARATION_OPERATOR_APPROVED = False
OPERATIONAL_PREPARATION = False
PILOT_ENABLED = (PILOT_OPERATOR_APPROVED is True and APPROVED_BATCH is not None
                 and PREPARATION_SCOPE is None and not PREPARATION_OPERATOR_APPROVED
                 and not OPERATIONAL_PREPARATION)
MAX_CANDIDATE_SCOPE_PROBES = 8
# Stored controller decisions. Only these specific zero-demand outcomes
# can be reconsidered after an independent risk and capacity check.
EMPTY_LANE = 'no eligible backlog'
CRITICAL_MODE_PREFIX = 'critical expiry mode; '

metadata = MetaData()
policies = Table('transfer_wave_priorities', metadata,
    Column('wave_id', BigInteger, primary_key=True),
    Column('source_id', BigInteger, nullable=False),
    Column('pipeline_run_id', BigInteger, nullable=False),
    Column('configuration_id', BigInteger, nullable=False),
    Column('revision', Integer, nullable=False),
    Column('priority', Integer, nullable=False),
    Column('prefix', String(1024), nullable=False),
    Column('bucket', String(255), nullable=False),
    Column('destination', String(255), nullable=False),
    Column('route', String(1024), nullable=False),
    CheckConstraint('priority BETWEEN 0 AND 20'),
    CheckConstraint("priority <> 0 OR length(prefix) > 0"))


@dataclass(frozen=True)
class Decision:
    value: int
    origin: str

    def evidence(self):
        return dict(effective_priority=self.value, priority_origin=self.origin)


def _no_frozen_approval():
    return (not PILOT_ENABLED and not PILOT_OPERATOR_APPROVED and APPROVED_BATCH is None
            and not PREPARATION_OPERATOR_APPROVED and PREPARATION_SCOPE is None)


def observer_build():
    return OPERATIONAL_PREPARATION is False and _no_frozen_approval()


def ui_build():
    """Continuous imports use their own persisted, per-run approvals."""
    return observer_build()


def dispatch_capable():
    return PILOT_ENABLED or ui_build()


def protect_restores(session):
    """Keep existing restore behavior until a verified file can compete for the lane."""
    if PILOT_ENABLED:
        return True
    if not ui_build():
        return False
    from app.express_import import active
    return session.scalar(select(select(active.c.slot).where(active.c.slot == 1).exists()))


def operational_build():
    return ui_build() or (OPERATIONAL_PREPARATION is True and _no_frozen_approval())


def preparation_scope(session=None, *, lock=False):
    if OPERATIONAL_PREPARATION or ui_build():
        if session is not None and operational_build():
            from app.express_authorization import active_scope
            return active_scope(session, lock=lock)
        return None
    if (PREPARATION_OPERATOR_APPROVED is True and not PILOT_ENABLED
            and not PILOT_OPERATOR_APPROVED and APPROVED_BATCH is None):
        return PREPARATION_SCOPE


def incremental_discovery_enabled(source=None, session=None):
    """A frozen transfer approval never grants permission to discover more files."""
    return discovery_in_scope(source, preparation_scope(session))


def discovery_in_scope(source, scope):
    if scope is not None:
        return source is not None and scope.matches_source(source)
    return (not OPERATIONAL_PREPARATION and PILOT_ENABLED and APPROVED_BATCH is None and PREPARATION_SCOPE is None
            and not PREPARATION_OPERATOR_APPROVED)


def scoring_priority(details, source):
    """P0 never competes on the urgency scale. Only P1–P20 override the bonus."""
    if isinstance(details, dict) and details.get('priority_origin') == 'PIPELINE':
        priority = details.get('effective_priority')
        if type(priority) is int and 1 <= priority <= 20:
            return priority
    return source


def resolve(pipeline, source):
    if pipeline is not None:
        if type(pipeline) is not int or not 0 <= pipeline <= 20:
            raise ValueError('Invalid pipeline priority')
        return Decision(pipeline, 'PIPELINE')
    if source is None or source == 999:
        return Decision(999, 'DEFAULT')
    if type(source) is not int or not 1 <= source < 999:
        raise ValueError('Invalid source priority')
    return Decision(source, 'SOURCE')


def freeze(session, wave, run, config, source):
    """Only new waves receive an explicit decision. No historical backfill."""
    if not config or config.legacy:
        return
    params = json.loads(config.parameters_json)
    if params.get('pipeline_priority') is None:
        return
    from app import main
    priority = resolve(params['pipeline_priority'], source.business_priority).value
    if (not wave.id or not run.id or not config.id or
            not source.id == wave.source_id == run.source_id == config.source_id or
            not wave.pipeline_run_id == run.id == config.pipeline_run_id or
            wave.creation_configuration_id != config.id):
        raise ValueError('Inconsistent pipeline ownership')
    prefix = run.selection_prefix or ''
    if config.mode == main.incremental_pipeline.CHILD_MODE:
        inc = main.incremental_pipeline
        batch = session.execute(select(inc.batches).where(
            inc.batches.c.job_id == params['incremental_job_id'],
            inc.batches.c.configuration_id == params['parent_configuration_id'],
            inc.batches.c.revision == params['parent_revision'])).one()
        if (not main.import_pipeline_run(run)
                or inc.approved(session, source, batch.configuration_id, batch.revision) != prefix):
            raise ValueError('Invalid incremental scope')
    if priority == 0 and (config.mode not in ('dynamic', main.incremental_pipeline.CHILD_MODE) or params.get('incremental') is not True
            or not prefix.strip('/') or prefix != params.get('approved_prefix')
            or len(prefix.encode('utf-8')) > 1024 or any(ord(c) < 32 for c in prefix)
            or prefix.startswith(('/', main.pipeline_prefixes.MARKER))
            or not main.source_key_in_scope(source, prefix)
            or run.selection_storage_class != 'STANDARD'
            or params.get('approved_bucket') != source.s3_bucket
            or params.get('approved_destination') != source.destination_bucket
            or params.get('approved_route') != source.destination_prefix):
        raise ValueError('Unapproved Express scope')
    session.execute(policies.insert().values(wave_id=wave.id, source_id=source.id,
        pipeline_run_id=run.id, configuration_id=config.id, revision=config.revision,
        priority=priority, prefix=prefix, bucket=source.s3_bucket,
        destination=source.destination_bucket, route=source.destination_prefix))


def for_wave(session, wave):
    if not wave.pipeline_run_id or not wave.creation_configuration_id:
        return None
    policy = session.execute(select(policies).where(policies.c.wave_id == wave.id)).first()
    if policy and (policy.source_id, policy.pipeline_run_id, policy.configuration_id) != (
            wave.source_id, wave.pipeline_run_id, wave.creation_configuration_id):
        raise ValueError('Wave priority ownership changed')
    return policy


def _protected_waves():
    """Either frozen P0 record is enough to veto ordinary dispatch.

    Use wave-level sets, not a correlated lookup for every queued file.
    A positive Express grant still requires both records and the fingerprint.
    """
    from app.incremental_pipeline import batch_runs
    from app.main import Wave
    waves = Wave.__table__.alias('batch_wave')
    by_policy = select(policies.c.wave_id).where(policies.c.priority == 0)
    by_batch = select(waves.c.id).join(
        batch_runs, batch_runs.c.run_id == waves.c.pipeline_run_id
    ).where(batch_runs.c.priority == 0)
    by_import = select(waves.c.id).where(waves.c.planner_mode == 'P0_IMPORT')
    return by_policy.union_all(by_batch, by_import)


def ordinary(wave_id):
    """P0 cannot bypass shared admission via legacy claims or handoffs."""
    return wave_id.not_in(_protected_waves())


def requires_window(wave_id):
    """Point lookups for an individual handoff or the worker's object read."""
    from app.incremental_pipeline import batch_runs
    from app.main import Wave
    wave = Wave.__table__.alias('handoff_wave')
    by_policy = select(policies.c.wave_id).where(
        policies.c.wave_id == wave_id, policies.c.priority == 0)
    by_batch = select(wave.c.id).join(batch_runs, batch_runs.c.run_id == wave.c.pipeline_run_id).where(
        wave.c.id == wave_id, batch_runs.c.priority == 0)
    by_import = select(wave.c.id).where(wave.c.id == wave_id, wave.c.planner_mode == 'P0_IMPORT')
    return by_policy.exists() | by_batch.exists() | by_import.exists()


_BLANK = ' \t\r\n'
SHA256_BASE64 = r'^[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=$'


def valid_part_receipt(etag, checksum):
    """Require a nonblank ETag and the canonical Base64 encoding of 32 bytes."""
    return (isinstance(etag, str) and bool(etag.strip(_BLANK))
            and isinstance(checksum, str) and re.fullmatch(SHA256_BASE64, checksum) is not None)


def valid_checksum_sql(value):
    return (func.length(value) == 44) & value.regexp_match(SHA256_BASE64)


def valid_part_receipt_sql(rows):
    return (func.trim(rows.etag, _BLANK) != '') & valid_checksum_sql(rows.checksum_sha256)


def empty_multipart_checkpoint(obj):
    """Shared by scoped selection and the worker's conditional create writes."""
    from app.main import MultipartCheckpointPart as part
    # Progress without an upload identity is not permission to start over.
    return ((obj.transfer_progress_bytes == 0)
            & obj.multipart_part_size.is_(None) & (obj.multipart_parts_json == '{}')
            & ~select(part.object_id).where(part.object_id == obj.id).exists())


def multipart_ready(obj):
    """A new upload needs a clean checkpoint; a resume needs usable geometry."""
    from app.raiju_multipart import DIRECT_SHA_LIMIT, MAX_MULTIPART_PARTS
    fresh = (obj.multipart_upload_id.is_(None) & obj.multipart_upload_marker.is_(None)
             & empty_multipart_checkpoint(obj))
    resume = ((func.trim(obj.multipart_upload_id, _BLANK) != '') & (func.trim(obj.multipart_upload_marker, _BLANK) != '')
              & (obj.multipart_part_size >= DIRECT_SHA_LIMIT)
              & (obj.multipart_part_size.cast(BigInteger) * MAX_MULTIPART_PARTS >= obj.size_bytes))
    return fresh | resume


def delivery_fields(obj):
    # Only final delivery writes these fields. Per-part receipts belong to
    # the resumable checkpoint and must not be treated as a completed copy.
    return (obj.transferred_at, obj.delivery_integrity_status, obj.delivery_integrity_verified_at,
            obj.delivery_integrity_algorithm, obj.delivery_integrity_checksum)


def has_delivery_evidence(obj):
    return any(field is not None for field in delivery_fields(obj))


def no_delivery_evidence(obj, queue=None):
    """SQL fence: even a partial receipt requires reconciliation, not a replay."""
    fields = delivery_fields(obj)
    if queue is not None:
        fields += (queue.transferred_at,)
    return and_(*(field.is_(None) for field in fields))


def scoped_multipart(queue):
    """Check the referenced object only. This does not verify scope or authorize I/O."""
    from app.main import ObjectRecord as obj
    from app.raiju_multipart import DIRECT_SHA_LIMIT
    return queue.restore_expires_at.is_(None) & (queue.size_bytes > DIRECT_SHA_LIMIT) & select(obj.id).where(
        obj.id == queue.object_id, obj.source_id == queue.source_id, obj.wave_id == queue.wave_id,
        obj.size_bytes == queue.size_bytes, obj.state == 'RESTORED', obj.is_current_revision.is_(True),
        obj.storage_class == 'STANDARD', or_(obj.archive_status.is_(None), obj.archive_status == ''),
        obj.restore_attempt_id.is_(None),
        obj.restore_requested_at.is_(None), obj.restore_expires_at.is_(None),
        no_delivery_evidence(obj, queue), multipart_ready(obj)).exists()


def release_time(queue):
    """A future Express retry cannot precede the file's own release."""
    return case((queue.retry_at > queue.available_at, queue.retry_at), else_=queue.available_at)


def active_owner(source, project):
    """SQL gate for new Express work, never for refunding existing leases."""
    return (source.archived_at.is_(None) & (source.status != 'PAUSED')
            & project.archived_at.is_(None) & (project.status != 'PAUSED'))


def active_run(run):
    """Only a scheduled or running incremental pipeline can accept new work."""
    return run.status.in_(('SCHEDULED', 'IN_PROGRESS')) & run.completed_at.is_(None)


TRANSFER_STATES = ('TRANSFER_DRAINING', 'RESTORED', 'TRANSFERRING')


def active_wave(wave, *, preparation=False):
    """A reapproval hold is binding even before the status label changes."""
    states = ('RESTORE_SCHEDULED',) if preparation else TRANSFER_STATES
    return wave.status.in_(states) & wave.restore_reapproval_required.is_(False)


def _covers_prefix(source, approved_prefix):
    """Screen literal S3 prefixes, preferring configured rows over the legacy field."""
    from app.main import SourcePrefix

    def covers(column):
        # The stored source scope is normalized, never the approved object prefix.
        # LIKE would treat underscores and percent signs in S3 keys as wildcards.
        prefix = func.ltrim(func.trim(column), '/')
        return func.substr(approved_prefix, 1, func.length(prefix)) == prefix

    prefixes = select(SourcePrefix.id).where(SourcePrefix.source_id == source.c.id).correlate(source)
    return or_(prefixes.where(covers(SourcePrefix.prefix)).exists(),
               ~prefixes.exists() & covers(source.c.s3_prefix))


def _approved_waves(approved, *, preparation=False):
    from app.incremental_pipeline import batch_runs
    from app.main import Source, MigrationProject, DynamicPipelineRun, Wave
    run = DynamicPipelineRun.__table__.alias('express_run')
    wave = Wave.__table__.alias('express_wave')
    source = Source.__table__.alias('express_source')
    project = MigrationProject.__table__.alias('express_project')
    return select(policies.c.wave_id).join(
        batch_runs, policies.c.pipeline_run_id == batch_runs.c.run_id
    ).join(run, run.c.id == batch_runs.c.run_id).join(wave, wave.c.id == policies.c.wave_id).join(
        source, source.c.id == policies.c.source_id).join(
        project, project.c.id == source.c.migration_project_id
    ).where(active_run(run.c), run.c.source_id == source.c.id,
            active_wave(wave.c, preparation=preparation), wave.c.pipeline_run_id == run.c.id,
            wave.c.source_id == source.c.id, wave.c.creation_configuration_id == policies.c.configuration_id,
            active_owner(source.c, project.c), project.c.id == approved.project_id,
            policies.c.priority == 0, policies.c.source_id == approved.source_id,
            run.c.selection_prefix == approved.prefix, run.c.selection_storage_class == 'STANDARD',
            policies.c.prefix == approved.prefix, policies.c.bucket == source.c.s3_bucket,
            policies.c.destination == approved.destination, policies.c.route == approved.route,
            source.c.destination_bucket == approved.destination, source.c.destination_prefix == approved.route,
            _covers_prefix(source, approved.prefix),
            batch_runs.c.job_id == approved.job_id, batch_runs.c.priority == 0)


def dispatch_revision(session, *, lock=False, bounded=False):
    """A transfer artifact is a ceiling, never a runtime grant on its own."""
    if dispatch_capable() and session is not None:
        from app.express_dispatch_control import active_revision
        return active_revision(session, lock=lock, bounded=bounded)


def dispatch_permitted(session, *, lock=False):
    return dispatch_revision(session, lock=lock) is not None


def dispatch_scope(session, *, lock=False):
    """Read permission and scope together. No unscoped fallback in a UI release."""
    if session is None or not dispatch_capable():
        return False, None
    if not ui_build():
        return dispatch_permitted(session, lock=lock), APPROVED_BATCH
    from app.express_dispatch_control import active_window
    window = active_window(session, lock=lock)
    return (True, window.batch) if window and window.batch else (False, None)


def standard_preparable(wave_id, session=None):
    """Only ordinary waves and approved continuous imports can be prepared."""
    permitted, approved = dispatch_scope(session)
    eligible = ordinary(wave_id)
    if ui_build() and session is not None:
        from app import express_import as p
        eligible = or_(eligible, wave_id.in_(select(p.active.c.wave_id)
            .join(p.approvals, p.active.c.run_id == p.approvals.c.run_id)
            .where(p.active.c.slot == 1, p.approvals.c.revoked_at.is_(None))))
    if not permitted:
        return eligible
    if approved is None:
        return True
    return or_(eligible, wave_id.in_(_approved_waves(approved, preparation=True)))


def dispatchable(queue, session=None, *, now=None):
    """Omit now only to schedule future work. This never authorizes a claim."""
    permitted, approved = dispatch_scope(session)
    from app.express_window_reservation import multipart_reserved
    from app import main, express_import_authority

    # Match candidate() before counting slots or paging dispatcher tasks.
    # A recovered lease is not settlement, even for a zero-byte commit.
    # Keep ordinary work visible on the same source during this hold.
    window_free = ~multipart_reserved()
    eligible = ordinary(queue.wave_id)
    if session is not None and ui_build():
        imported = express_import_authority.scheduled(queue, now or main.utcnow())
        if now is not None:
            imported &= release_time(queue) <= now
        eligible = or_(eligible, window_free & imported)
    if not permitted:
        return eligible
    if approved is None:
        return or_(ordinary(queue.wave_id), window_free)
    scoped = (window_free & (queue.project_id == approved.project_id) & (queue.source_id == approved.source_id)
              & queue.wave_id.in_(_approved_waves(approved)) & scoped_multipart(queue))
    if now is not None:
        scoped &= release_time(queue) <= now
    return or_(eligible, scoped)


def publication_query(generation, version, computed_at):
    """Check the budget identity without fetching the snapshot payload."""
    from app import console_read_models as models, restore_slack
    c, s = models.control.c, models.snapshots.c
    return select(s.version).select_from(models.snapshots.join(models.control,
        s.tenant_id == c.tenant_id)).where(c.id == 1, c.capture_enabled.is_(True),
        c.baseline_complete.is_(True), c.generation == generation,
        c.state.not_in(('BUILDING', 'SUSPENDED')), c.consecutive_failures == 0,
        c.version >= s.version,
        s.generation == c.generation, s.contract_version == models.CONTRACT_VERSION,
        s.scope_type == restore_slack.SCOPE, s.scope_id == 0,
        s.version == version, s.computed_at == computed_at, restore_slack.not_superseded(s))


def publication_miss(session, point, *, locked):
    """Explain a refused pin with read-only probes. Never authorize from them."""
    from app import console_read_models as models, restore_slack
    from app.express_admission_trace import note
    identity = point['generation'], point['version'], point['computed_at']
    if locked and session.scalar(publication_query(*identity)) is not None:
        note(cause='PUBLICATION_LOCK_BUSY')
        return
    s, c = models.snapshots.c, models.control.c
    current = session.execute(select(s.version, s.generation, s.computed_at)
        .select_from(models.snapshots.join(models.control, s.tenant_id == c.tenant_id))
        .where(c.id == 1, s.generation == c.generation, s.scope_type == restore_slack.SCOPE,
               s.scope_id == 0)).first()
    if current and (current.generation, current.version, current.computed_at) != identity:
        note(cause='PUBLICATION_CHANGED', current_version=current.version)
    else:
        note(cause='PUBLICATION_INVALIDATED')


def published(session, *, claim, inflight_parts=False, import_claim=False):
    """Fence the exact generation and publication used to spend capacity."""
    from app import console_read_models as models, restore_slack
    from app.express_admission_trace import note
    connection = session.connection()
    try:
        point = models.read_snapshot(connection, restore_slack.SCOPE, 0, max_bytes=262144)
    except NoResultFound:
        note(cause='SNAPSHOT_MISSING')
        return None
    except models.ProjectionUnavailable:
        note(cause='PROJECTION_UNAVAILABLE')
        return None
    if point['availability'] != 'AVAILABLE':
        codes = point.get('reason_codes')
        note(cause='SNAPSHOT_UNAVAILABLE', uncertainty=codes[0] if isinstance(codes, list) and codes else None)
        return None
    # The snapshot may still be within its TTL while the latest physical
    # observation is waiting for the consolidator. Never spend the old rate.
    payload = point.get('payload') or {}
    if not isinstance(payload, dict) or not payload:
        note(cause='INVALID_PAYLOAD')
        return None
    note(version=point.get('version'), computed_at=str(point.get('computed_at')),
         measurement=payload.get('reason'), sample_at=str(payload.get('sample_at')),
         valid_until=str(payload.get('valid_until')), free_mbps=payload.get('free_mbps'),
         healthy_samples=payload.get('healthy_samples'), minimum_slack_seconds=payload.get('minimum_slack_seconds'),
         conservative_mbps=payload.get('conservative_mbps'),
         uncertainty=payload.get('pending_uncertainty') or payload.get('occupancy_uncertainty'))
    if payload.get('reason') == 'OBSERVED' and not restore_slack.matches_recent_samples(
            connection, payload.get('sample_basis')):
        note(cause='SAMPLE_BASIS_CHANGED')
        return None
    check = publication_query(point['generation'], point['version'], point['computed_at'])
    if claim:
        # Kei pins the console control row FOR NO KEY UPDATE even for
        # unrelated UI work. Imported claims recheck the control predicates
        # after the lane barrier; parts also recheck before every write.
        check = check.with_for_update(read=True, skip_locked=True,
                                      of=models.snapshots if inflight_parts or import_claim else None)
    if session.scalar(check) is None:
        if claim:
            publication_miss(session, point, locked=True)
        else:
            note(cause='PUBLICATION_CHANGED')
        return None
    if payload.get('reason') != 'OBSERVED':
        note(cause='MEASUREMENT_REJECTED')
    return point


def live_risk_settings(session):
    """Read the persisted guard without reusing or replacing a cached ORM instance."""
    from app.main import RuntimeSettings as cfg
    return session.execute(select(cfg.continuous_transfer_min_buffer_seconds,
                                  cfg.continuous_transfer_drain_requested,
                                  cfg.multipart_part_size_mib, cfg.max_throughput_mbps)
                           .where(cfg.id == 1)).one_or_none()


def _risk_horizon(settings, now):
    # transfer_priority gives 70 + 25 (capped at 89) through six hours
    # of viable slack, then 40 + 25. Apply the same maximum bonuses to
    # the queue and the inventory during a concurrent refill.
    return now + timedelta(hours=6, seconds=max(0, settings.continuous_transfer_min_buffer_seconds or 0))


def risk_pending(session, settings, now):
    """Conservative global veto, including work beyond the dispatch page."""
    from app import main, restore_slack
    q, obj = main.TransferQueueItem, main.ObjectRecord
    # Leasing an urgent restore does not end its need for the shared link.
    # Polling can shorten the deadline without replacing the queue row.
    current = (obj.wave_id == q.wave_id) & obj.is_current_revision.is_(True)
    copying = obj.state.in_(('RESTORED', 'TRANSFERRING'))
    temporary = copying & obj.storage_class.in_(restore_slack.PENDING_TIMED_TIERS)
    delivered = obj.state.in_(('TRANSFERRED', 'VERIFIED'))
    sqlite = session.get_bind().dialect.name == 'sqlite'
    if sqlite:
        # SQLite uses an indexed nested loop and lacks LATERAL.
        inputs = q.__table__.outerjoin(obj.__table__, (obj.id == q.object_id) & current)
        observed = case((copying, obj.restore_expires_at))
        timed = temporary
        reconciled = delivered
    else:
        # Only probe the queue item's PK. Never hash the inventory or
        # materialize an entire wave for each part about to be sent.
        # Check the wave and revision in the projection, not the predicate:
        # a wave/state index can otherwise be scanned once per waiting row.
        lookup = (select(case((current & copying, obj.restore_expires_at)).label('restore_expires_at'),
                         (current & temporary).label('timed'),
                         (current & delivered).label('delivered'))
                  .where(obj.id == q.object_id).correlate(q).limit(1).lateral())
        inputs = q.__table__.outerjoin(lookup, true())
        observed = lookup.c.restore_expires_at
        timed = lookup.c.timed
        reconciled = lookup.c.delivered
    earlier = observed.is_not(None) & (q.restore_expires_at.is_(None) | (observed < q.restore_expires_at))
    deadline = case((earlier, observed), else_=q.restore_expires_at)
    predicted = q.predicted_transfer_seconds
    # This is a veto, not a dispatch ranking. Stop at the first risk and
    # compare each deadline only with the costs of that same file.
    copy = case((predicted < 1, 1.0), else_=predicted)
    retry = case((predicted < 300, 60.0), else_=predicted * .20)
    horizon = _risk_horizon(settings, now)
    if sqlite:
        # julianday rounds to milliseconds; protect the exact boundary.
        urgent = (func.julianday(deadline) - func.julianday(horizon)) * 86400 <= copy + retry + .001
    else:
        urgent = func.date_part('epoch', deadline - horizon) <= copy + retry
    # A missing deadline is normal for STANDARD and Intelligent-Tiering,
    # but neither an empty queue field nor a missing poll proves that a
    # Glacier copy can wait.
    invalid = or_(deadline.is_(None), predicted.is_(None), predicted <= 0, predicted > float_info.max)
    queued = (select(q.id).select_from(inputs)
        .where(or_(deadline.is_not(None), timed), or_(invalid, urgent),
               q.state.in_(('READY', 'MULTIPART_RESUME', 'RETRY_WAIT', 'AVAILABLE', 'LEASED')),
               (q.state != 'LEASED') | reconciled.is_not(True)).exists())
    # A refill can commit between two READ COMMITTED statements, removing
    # an urgent file from inventory-only work just after the queue read.
    # Keep both probes in one snapshot, including when the queue is empty.
    pending = _unqueued_risk_query(session, settings, now).scalar_subquery()
    return session.scalar(select(or_(queued, pending))) is not False


def unqueued_restore_risk(session, settings, now):
    """Fence urgent or unknown temporary deadlines before queue insertion."""
    return session.scalar(_unqueued_risk_query(session, settings, now))


def _unqueued_risk_query(session, settings, now):
    from sqlalchemy import literal_column, text
    from app import express_restore_index as sparse, main

    obj, queue = main.ObjectRecord, main.TransferQueueItem
    # Use the same per-object prediction enqueue will copy to the queue.
    # The threshold is the furthest urgent band with maximum bonuses.
    horizon = _risk_horizon(settings, now)
    attached = select(queue.id).where(queue.wave_id == obj.wave_id, queue.object_id == obj.id,
                                      queue.state != 'CANCELLED').exists()
    wave = main.Wave
    postgres = session.get_bind().dialect.name == 'postgresql'
    if postgres:
        urgent = literal_column(sparse.SLACK) <= horizon.timestamp()
    else:
        seconds = obj.planned_transfer_seconds
        charge = func.max(1., seconds) + func.max(60., seconds * .2)
        # SQLite's Julian dates round to milliseconds; err on the safe side at the boundary.
        urgent = or_(obj.restore_expires_at.is_(None), seconds.is_(None), seconds <= 0,
                     (func.julianday(obj.restore_expires_at) - func.julianday(horizon)) * 86400 <= charge + .001)
    pending = select(obj.id).where(text(sparse.PREDICATE), urgent, ~attached,
        select(main.Source.id).where(main.Source.id == obj.source_id, main.Source.archived_at.is_(None)).exists(),
        or_(obj.restore_expires_at.is_(None), obj.restore_expires_at > now,
            select(wave.id).where(wave.id == obj.wave_id, wave.restore_reapproval_required.is_(False),
                                  wave.status != 'RESTORE_REAPPROVAL_REQUIRED').exists())).exists()
    if postgres:
        # Never scan the inventory while the optional index is unavailable.
        pending = case((sparse.READY, pending), else_=true())
    return select(pending.label('unqueued_risk'))


def _part_charge(obj, settings):
    """Start with one full part, using the frozen geometry on resume."""
    from app.raiju_multipart import DIRECT_SHA_LIMIT, effective_multipart_part_size
    if not obj.etag:
        return None
    if obj.multipart_upload_id is not None:
        size = obj.multipart_part_size
        if (not obj.multipart_upload_id.strip(_BLANK) or not (obj.multipart_upload_marker or '').strip(_BLANK)
                or type(size) is not int or size < DIRECT_SHA_LIMIT):
            return None
    else:
        mib = settings.multipart_part_size_mib
        if obj.multipart_upload_marker is not None or type(mib) is not int or not 16 <= mib <= 512:
            return None
        size = effective_multipart_part_size(obj.size_bytes, mib * 1024**2)
    return min(obj.size_bytes, size)


def _possibly_smaller_part(queue, obj, settings, rejected_bytes):
    """Prune known full-size peers, without trusting progress as evidence.

    A new upload cannot start below the configured width unless the
    file itself is smaller. A resumed upload can have a different width
    or a short tail (including a commit). Only _resume_charge may award
    that discount after checking the actual receipts.
    """
    configured = settings.multipart_part_size_mib
    if type(configured) is not int or not 16 <= configured <= 512:
        return True
    return or_(
        queue.size_bytes < rejected_bytes,
        obj.multipart_upload_id.is_(None) & (configured * 1024**2 < rejected_bytes),
        obj.multipart_upload_id.is_not(None) & or_(
            obj.multipart_part_size < rejected_bytes,
            obj.transfer_progress_bytes > queue.size_bytes - rejected_bytes))


def _resume_charge(session, item, full):
    """Narrow a scoped screen only for a complete local prefix, never grant I/O."""
    from app import main
    from app.raiju_multipart import MAX_MULTIPART_PARTS

    obj = session.get(main.ObjectRecord, item.object_id)
    if not obj or not obj.multipart_upload_id or not obj.multipart_upload_marker:
        return full
    size = item.size_bytes
    width = obj.multipart_part_size
    if not width or width < full or obj.size_bytes != size:
        return full
    count = (size + width - 1) // width
    if not 1 <= count <= MAX_MULTIPART_PARTS:
        return full
    tail = size - (count - 1) * width
    remaining = size - obj.transfer_progress_bytes
    if remaining not in (0, tail) or remaining >= full:
        return full

    # The (object_id, part_number) primary key guarantees uniqueness.
    # Check for gaps, malformed receipts and extras with one bounded read.
    expected = count if remaining == 0 else count - 1
    parts = main.MultipartCheckpointPart.__table__.c
    rows = select(parts.part_number, parts.size_bytes, parts.etag, parts.checksum_sha256).where(
        parts.object_id == item.object_id).limit(expected + 1).subquery().c
    valid = (rows.part_number.between(1, expected)
             & (rows.size_bytes == case((rows.part_number == count, tail), else_=width))
             & valid_part_receipt_sql(rows))
    total, matched = session.execute(select(
        func.count(rows.part_number), func.count().filter(valid))).one()
    return remaining if total == matched == expected else full


def candidate(session, source_ids, now, *, claim=False, holds=None):
    """One P0 object at a time. Never promote another object from the same source."""
    if not source_ids:
        return None
    if ui_build():
        from app import express_import_authority
        imported = express_import_authority.candidate(session, source_ids, now, claim=claim, holds=holds)
        if imported is not None:
            return imported
    permitted, approved = dispatch_scope(session, lock=claim)
    if not permitted:
        return None
    from app import main
    from app.express_window_reservation import reservation
    if session.scalar(select(reservation.c.id).where(reservation.c.id == 1)) is not None:
        return None
    q, w, s, p = main.TransferQueueItem, main.Wave, main.Source, main.MigrationProject
    o = main.ObjectRecord
    a = policies.c
    if approved is not None:
        from app.incremental_pipeline import batch_runs
        from app.real_worker import DIRECT_SHA_LIMIT
        if approved.source_id not in source_ids:
            return None
    query = (select(q, o, w, s).select_from(q).join(policies, a.wave_id == q.wave_id)
        .join(w, w.id == q.wave_id).join(s, s.id == q.source_id)
        .join(p, p.id == s.migration_project_id).join(o, o.id == q.object_id)
        .where(a.priority == 0, a.source_id == q.source_id, q.source_id.in_(source_ids),
               w.source_id == s.id, w.pipeline_run_id == a.pipeline_run_id,
               w.creation_configuration_id == a.configuration_id,
               active_wave(w),
               active_owner(s, p), s.continuous_transfer_drain_requested.is_(False),
               p.continuous_transfer_drain_requested.is_(False),
               p.id == q.project_id, main.source_region_aligned_condition(),
               q.state.in_(('READY', 'RETRY_WAIT', 'MULTIPART_RESUME')),
               q.restore_expires_at.is_(None), q.available_at <= now,
               or_(q.retry_at.is_(None), q.retry_at <= now),
               o.state == 'RESTORED', o.wave_id == w.id, o.size_bytes == q.size_bytes, no_delivery_evidence(o, q),
               o.is_current_revision.is_(True), o.storage_class == 'STANDARD',
               or_(o.multipart_upload_marker.is_(None), o.multipart_upload_id.is_not(None)))
        .order_by(q.available_at, q.id).limit(1))
    if approved is not None:
        run = main.DynamicPipelineRun
        query = query.add_columns(multipart_ready(o).label('multipart_ready')).join(
            batch_runs, batch_runs.c.run_id == w.pipeline_run_id).join(
            run, run.id == batch_runs.c.run_id).where(
            run.source_id == s.id, active_run(run),
            batch_runs.c.job_id == approved.job_id, q.source_id == approved.source_id,
            q.project_id == approved.project_id, q.size_bytes > DIRECT_SHA_LIMIT)
    if claim:
        query = query.with_for_update(of=(q, o, w, s, p), skip_locked=True)

    def hold(reason):
        evidence = (wave.id, item.id, reason, main.utcnow())
        if claim:
            from app import express_decisions
            express_decisions.record(session, *evidence)
        elif holds is not None:
            holds.append(evidence)
        return None

    rejected = []
    point = None
    for _ in range(MAX_CANDIDATE_SCOPE_PROBES):
        probe = query.where(q.wave_id.not_in(rejected)) if rejected else query
        row = session.execute(probe.execution_options(populate_existing=True)).first()
        if not row:
            return None
        item, obj, wave, source = row[:4]
        policy = for_wave(session, wave)
        route_matches = policy and (policy.bucket, policy.destination, policy.route) == (
            source.s3_bucket, source.destination_bucket, source.destination_prefix)
        if not policy or not eligible(policy, source, obj):
            hold('SCOPE_CHANGED')
            # A bad object must not exclude otherwise eligible siblings.
            if route_matches:
                query = query.where(q.id != item.id)
                continue
        elif main.aws_auth_blocker.is_blocked(session, source):
            hold('AUTH_BLOCKED')
            blocked = main.aws_auth_blocker.blocked_source_ids(session)
            query = query.where(q.source_id.not_in((blocked & source_ids) | {source.id}))
        else:
            if claim and approved is not None and not approved.matches_item(session, item):
                return hold('PILOT_SCOPE_UNVERIFIED')
            if point is None:
                settings = live_risk_settings(session)
                if not settings or settings.continuous_transfer_drain_requested:
                    return hold('DRAINING' if settings else 'NO_SETTINGS')
                if not claim and risk_pending(session, settings, now):
                    return hold('RESTORE_RISK')
                point = published(session, claim=claim)
                if not point:
                    return hold('UNAVAILABLE')
            part_bytes = None
            if approved is not None:
                part_bytes = _part_charge(obj, settings) if row.multipart_ready else None
                if part_bytes is None:
                    hold('PILOT_SCOPE_UNVERIFIED')
                    # Keep the first hold for diagnostics, then skip similarly
                    # parked uploads without spending the remaining probes.
                    query = query.where(q.id != item.id, multipart_ready(o))
                    continue
            checked = main.utcnow() if claim else now
            reason = shared_capacity(session, point, item, checked, claim=claim, part_bytes=part_bytes,
                                     checked_buffer=settings.continuous_transfer_min_buffer_seconds)
            if reason == 'INSUFFICIENT_SLACK':
                # Frozen parts can differ even for files of identical size.
                hold(reason)
                if part_bytes is not None:
                    query = query.where(q.id != item.id, _possibly_smaller_part(q, o, settings, part_bytes))
                else:
                    query = query.where(q.size_bytes < item.size_bytes)
                continue
            if reason != 'WOULD_FIT':
                return hold(reason)
            if dispatch_scope(session) != (True, approved):
                return hold('PILOT_SCOPE_UNVERIFIED')
            if claim:
                item.decision_reason = f"Express P0: protected restore capacity, snapshot {point['version']}"
            return item
        if not route_matches:
            # One known route mismatch is enough to filter all such waves
            # on the next probe. Otherwise a long run of changed routes
            # could exhaust the same bounded prefix of the queue forever.
            query = query.where(a.bucket == s.s3_bucket, a.destination == s.destination_bucket,
                                a.route == s.destination_prefix)
        rejected.append(wave.id)
    return None


def shared_capacity(session, snapshot, candidate, now, *, claim=False, part_bytes=None, checked_buffer=None,
                    import_deadline=None):
    try:
        return _capacity(session, snapshot, candidate, now, claim, part_bytes, checked_buffer, import_deadline)
    except (KeyError, TypeError, ValueError, ArithmeticError, AttributeError):
        return 'UNKNOWN_BUDGET'


def _capacity(session, snapshot, candidate, now, claim, part_bytes, checked_buffer, import_deadline=None):
    """Check one physical lane. A claimant must lease in the same transaction.

    Advisory callers never lock. A competing claimant skips the controller,
    then retries on a subsequent turn rather than waiting behind another claim.
    """
    from app import main, restore_slack
    from app.console_read_facts import timestamp
    if snapshot.get('availability') != 'AVAILABLE' or not snapshot.get('payload'):
        return 'UNAVAILABLE'
    budget = snapshot['payload']
    if (not snapshot.get('generation') or type(snapshot.get('version')) is not int
            or snapshot['version'] < 0 or timestamp(snapshot.get('computed_at')) != timestamp(budget.get('observed_at'))):
        return 'UNKNOWN_VERSION'
    observed = timestamp(budget['observed_at'])
    until = timestamp(budget['valid_until'])
    # An old physical sample can expire before the observer publishes it.
    # Preserve this diagnostic on fresh publications only; none grants work.
    if (observed and observed <= timestamp(now) < observed + restore_slack.TTL
            and budget.get('schema') == 3 and budget.get('mode') == 'OBSERVE'
            and budget.get('reason') in ('MISSING_SAMPLES', 'NO_MEASURED_CAPACITY', 'STALE_SAMPLES')):
        return budget['reason']
    if not observed or not until or not observed < until <= observed + restore_slack.TTL:
        return 'UNKNOWN_BUDGET'
    if budget.get('reason') != 'OBSERVED':
        return 'UNAVAILABLE'
    if not restore_slack.observed_window_valid(budget):
        return 'UNKNOWN_BUDGET'
    busy = budget.get('occupancy') or {}
    accounted = busy.get('batches')
    if (not isinstance(accounted, dict) or len(accounted) > restore_slack.MAX_ACTIVE
            or busy.get('leased_objects') != len(accounted)):
        return 'OCCUPANCY_UNCERTAIN'
    lane = main.RuntimeLaneControlState
    query = select(lane.approved_workers, lane.effective_worker_cap, lane.target_workers,
                   lane.active_workers, lane.host_worker_cap, lane.decision_reason).where(lane.id == 1)
    if claim:
        query = query.with_for_update(skip_locked=True)
    limits = session.execute(query).first()
    if not limits:
        return 'CONTROLLER_UNAVAILABLE'
    if PILOT_ENABLED or part_bytes is not None:
        from app.express_window_reservation import reservation
        from app.express_admission import awaiting_capture
        if session.scalar(select(reservation.c.id).where(reservation.c.id == 1)) is not None:
            return 'WINDOW_ALREADY_RESERVED'
        if awaiting_capture(session, budget):
            return 'RESTORE_CAPTURE_PENDING'
        # A claim must check live risk after acquiring the lane barrier,
        # not based on what was visible before taking the lock.
        if claim:
            settings = live_risk_settings(session)
            now = main.utcnow()
            if settings is None:
                return 'NO_SETTINGS'
            if settings.continuous_transfer_drain_requested:
                return 'DRAINING'
            if risk_pending(session, settings, now):
                return 'RESTORE_RISK'
            checked_buffer = settings.continuous_transfer_min_buffer_seconds
    queue = main.TransferQueueItem
    active = select(queue.id, queue.size_bytes, queue.dispatch_batch_id, queue.lease_expires_at)
    if part_bytes is not None:
        if import_deadline is not None:
            from app.express_import_authority import authority
            wave = session.get(main.Wave, candidate.wave_id)
            obj = session.get(main.ObjectRecord, candidate.object_id)
            if (not ui_build() or not wave or not obj
                    or authority(session, wave, obj, now) != import_deadline):
                return 'SCOPE_CHANGED'
            until = min(until, import_deadline)
        else:
            approved = dispatch_scope(session)[1] if ui_build() else APPROVED_BATCH
            if not dispatch_capable() or approved is None:
                return 'PILOT_SCOPE_UNVERIFIED'
        # Protect the gap between leasing an item and reserving the first
        # window, as well as the time between successive grants.
        is_express = ~ordinary(queue.wave_id)
        active = active.add_columns(is_express.label('is_express'), queue.wave_id, queue.restore_expires_at)
    leases = session.execute(active.where(queue.state == 'LEASED').limit(restore_slack.MAX_ACTIVE + 1)).all()
    slots = min(limits.approved_workers, limits.effective_worker_cap, restore_slack.MAX_ACTIVE)
    if part_bytes is not None and any(row.is_express for row in leases):
        from app.express_shared import permits_peer
        if (import_deadline is None or obj.storage_class != 'STANDARD' or candidate.restore_expires_at
                or not permits_peer(leases, candidate.wave_id, min(slots, limits.target_workers or 0),
                                    budget, accounted)):
            return 'WINDOW_ALREADY_RESERVED'
    # A drained controller sets both limits to zero because there was no
    # backlog. Waiting for another ordinary copy to restart it would strand
    # the only authorized file. Screen one item, never raise the stored
    # target. The dispatcher still measures host capacity before starting I/O.
    if (part_bytes is not None and not leases and not accounted
            and limits.approved_workers == limits.effective_worker_cap == 0
            and limits.active_workers == limits.target_workers == 0
            and (limits.host_worker_cap or 0) > 0
            and limits.decision_reason in (EMPTY_LANE, CRITICAL_MODE_PREFIX + EMPTY_LANE)):
        slots = 1
    if len(leases) >= slots:
        return 'NO_WORKER'
    if type(candidate.size_bytes) is not int or candidate.size_bytes < 0:
        return 'UNKNOWN_SIZE'
    empty_import = import_deadline is not None and candidate.size_bytes == 0
    if part_bytes is not None and (type(part_bytes) is not int or
            not (0 < part_bytes <= candidate.size_bytes or (empty_import and part_bytes == 0))):
        return 'UNKNOWN_SIZE'
    if part_bytes is not None:
        # A commit-only screen still pays for competing leases and the
        # checkpoint guard. Raiju reconciles OCI and reserves actual work.
        part_bytes = _resume_charge(session, candidate, part_bytes)

    def fit(at):
        extra = unobserved_bytes(leases, accounted, at, candidate.id)
        if extra is None:
            return 'OCCUPANCY_UNCERTAIN'
        if part_bytes is None:
            return restore_slack.simulate(budget, candidate.size_bytes + extra, at)
        from app.express_window_reservation import DISPATCH_CHECKPOINT_GUARD_SECONDS
        charged = part_bytes + extra
        result = restore_slack.simulate(budget, charged, at)
        if result == 'WOULD_FIT' and not restore_slack.checkpoint_fits(
                budget, charged, at, until, DISPATCH_CHECKPOINT_GUARD_SECONDS,
                competing_bytes=extra if import_deadline is not None else 0):
            return 'INSUFFICIENT_SLACK'
        return result

    if not PILOT_ENABLED and part_bytes is None:
        return fit(now)
    if not claim and part_bytes is not None:
        # Inspect only a fitting batch before asking a healthy dispatcher
        # to yield. Inspection can itself consume the checkpoint margin.
        initial = fit(max(timestamp(now), main.utcnow()))
        if initial != 'WOULD_FIT':
            return initial
        if import_deadline is None and not approved.matches_item(session, candidate):
            return 'PILOT_SCOPE_UNVERIFIED'
    # Read the current cap and physical measurements after the potentially
    # expensive live risk / scope checks. Never extend the caller's budget.
    current = live_risk_settings(session)
    if current is None:
        return 'NO_SETTINGS'
    if current.continuous_transfer_drain_requested:
        return 'DRAINING'
    if checked_buffer is not None and current.continuous_transfer_min_buffer_seconds > checked_buffer:
        return 'RESTORE_RISK'
    if restore_slack.bandwidth_limit_changed(budget, current.max_throughput_mbps):
        return 'BANDWIDTH_LIMIT_CHANGED'
    if budget.get('sample_basis') is not None and not restore_slack.matches_recent_samples(
            session.connection(), budget['sample_basis']):
        return 'NEW_INPUT'
    return fit(max(timestamp(now), main.utcnow()))


def unobserved_bytes(leases, accounted, now, candidate_id=None):
    from app.console_read_facts import timestamp
    size = 0
    for row in leases:
        if (candidate_id == row.id or row.size_bytes < 0 or not row.lease_expires_at
                or timestamp(row.lease_expires_at) <= timestamp(now)):
            return None
        if str(row.id) not in accounted:
            size += row.size_bytes
        elif not row.dispatch_batch_id or row.dispatch_batch_id != accounted[str(row.id)]:
            return None
    return size


def eligible(policy, source, obj):
    from app import main
    return (policy.priority == 0 and policy.wave_id == obj.wave_id
        and policy.source_id == source.id == obj.source_id
        and policy.bucket == source.s3_bucket and policy.destination == source.destination_bucket
        and policy.route == source.destination_prefix and obj.is_current_revision
        and obj.storage_class == 'STANDARD' and not obj.archive_status
        and obj.restore_requested_at is None and obj.restore_expires_at is None
        and (obj.object_key.startswith(policy.prefix) if policy.prefix.endswith('/')
             else bool(policy.prefix) and obj.object_key == policy.prefix)
        and main.source_key_in_scope(source, obj.object_key)
        and obj.destination_object_key == main.resolve_destination_object_key(source, obj.object_key))
