"""Runtime brake for an independently verified, single-file transfer."""
from datetime import datetime, timedelta, timezone
import re
from typing import NamedTuple

from fastapi import HTTPException
from sqlalchemy import BigInteger, CheckConstraint, Column, DateTime, Integer, MetaData, String, Table, case, func, literal, select

from app import express_priority as priority, express_restore_index, maintenance, runtime_context
from app.express_pilot_scope import ApprovedBatch, bound_pilot_reads
from app.express_window_reservation import multipart_reserved

TTL = timedelta(hours=1)
GATES = {'ui_async', 'destination', 'capacity', 'rollback', 'attended_pilot'}
dispatch_control = Table('express_dispatch_control', MetaData(),
    Column('id', Integer, primary_key=True, autoincrement=False),
    Column('revision', BigInteger, nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('job_id', BigInteger, nullable=False),
    Column('fingerprint', String(64), nullable=False),
    Column('candidate', String(64), nullable=False),
    Column('build', String(40), nullable=False),
    Column('boot', String(36), nullable=False),
    Column('generation', BigInteger, nullable=False),
    Column('issued_at', DateTime(timezone=True), nullable=False),
    Column('expires_at', DateTime(timezone=True), nullable=False),
    Column('revoked_at', DateTime(timezone=True)),
    CheckConstraint('id = 1 AND revision > 0 AND expires_at > issued_at'))


def _now():
    # Snapshot reference times must never prolong a live authorization.
    return datetime.now(timezone.utc)


prepared_file = Table('express_prepared_file', MetaData(),
    Column('id', Integer, primary_key=True, autoincrement=False),
    Column('job_id', BigInteger, nullable=False),
    Column('project_id', BigInteger, nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('prefix', String(1024), nullable=False),
    Column('destination', String(255), nullable=False),
    Column('route', String(1024), nullable=False),
    Column('max_bytes', BigInteger, nullable=False),
    Column('expected_fingerprint', String(64), nullable=False),
    Column('expected_candidate', String(64), nullable=False),
    CheckConstraint('id = 1 AND max_bytes > 0'))


def freeze_file(session, scope, job_id, fingerprint):
    """Publish only the verified worker result, in the wave transaction. No grant."""
    from app import incremental_pipeline as inc
    if not priority.ui_build() or scope.selection != 'EXACT_KEY':
        return
    if session.scalar(select(inc.items.c.state).where(inc.items.c.job_id == job_id)) != 'AVAILABLE':
        raise ValueError('Expected one inventoried file')
    previous = artifact(session, lock=True)
    if previous and session.scalar(select(_checkpoint_state(previous))) != 'DELIVERY_RECORDED':
        raise ValueError('Previous file is not settled')
    values = dict(job_id=job_id, project_id=scope.project_id, source_id=scope.source_id,
                  prefix=scope.prefix, destination=scope.destination, route=scope.route,
                  max_bytes=scope.size, expected_fingerprint=fingerprint, expected_candidate=scope.request_id)
    if previous:
        session.execute(prepared_file.update().where(prepared_file.c.id == 1).values(**values))
    else:
        session.execute(prepared_file.insert().values(id=1, **values))


def artifact(session=None, *, lock=False):
    """The browser cannot supply a job, route or fingerprint to create a scope."""
    if session is not None and priority.ui_build():
        query = select(prepared_file).where(prepared_file.c.id == 1)
        if lock:
            query = query.with_for_update()
        row = session.execute(query).mappings().first()
        if row:
            return ApprovedBatch(max_objects=1, **{k: v for k, v in row.items() if k != 'id'})
        return None
    scope = priority.APPROVED_BATCH
    if (priority.PILOT_ENABLED is True
            and priority.PILOT_OPERATOR_APPROVED is True
            and priority.PREPARATION_SCOPE is None and not priority.PREPARATION_OPERATOR_APPROVED
            and not priority.OPERATIONAL_PREPARATION and isinstance(scope, ApprovedBatch)
            and scope.max_objects == 1 and scope.expected_candidate and scope.expected_fingerprint):
        return scope


def _matches(row, batch):
    return (row.job_id == batch.job_id and row.source_id == batch.source_id
            and row.fingerprint == batch.expected_fingerprint and row.candidate == batch.expected_candidate)


def _state(row, batch, maintenance_active, generation, boot):
    from app import main
    if not row:
        return 'OFF'
    if row.revoked_at:
        return 'REVOKED'
    if (not _matches(row, batch) or not boot or row.boot != boot
            or row.build != main.RAIJIN_BUILD_REVISION
            or maintenance_active is not False or row.generation != generation):
        return 'CHANGED'
    start, end = main.utc_timestamp(row.issued_at), main.utc_timestamp(row.expires_at)
    if not start <= _now() < end <= start + TTL:
        return 'EXPIRED'
    return 'AUTHORIZED'


class DispatchWindow(NamedTuple):
    revision: int
    expires_at: datetime
    batch: ApprovedBatch | None = None


def active_window(session, *, lock=False, bounded=False):
    """Return the revision and exclusive expiry from the same validated row."""
    from app import main

    if bounded:
        bound_pilot_reads(session)
    batch = artifact(session)
    if not batch:
        return None
    query = select(dispatch_control, maintenance.control.c.active,
                   maintenance.control.c.generation.label('current_generation')).join_from(
                       dispatch_control, maintenance.control, maintenance.control.c.id == 1
                   ).where(dispatch_control.c.id == 1)
    if lock:
        query = query.with_for_update(read=True)
    row = session.execute(query).first()
    if row and _state(row, batch, row.active, row.current_generation,
                      runtime_context.boot_identity()) == 'AUTHORIZED':
        return DispatchWindow(row.revision, main.utc_timestamp(row.expires_at), batch)


def active_revision(session, *, lock=False, bounded=False):
    window = active_window(session, lock=lock, bounded=bounded)
    return window.revision if window else None


def paused_checkpoint(batch, wave_id):
    """Check only the named paused wave; never use this to issue a grant."""
    return _checkpoint_state(batch, paused_wave_id=wave_id)


def _only_object(job_id):
    """Probe at most two links per step, including for the previous grant."""
    from app import incremental_pipeline as inc, main
    member = main.ImportPipelineItem

    def singleton(column, condition):
        ids = select(column.label('id')).where(condition).correlate(dispatch_control).limit(2).subquery()
        return select(case((func.count() == 1, func.min(ids.c.id)))).scalar_subquery()

    run_id = singleton(inc.batch_runs.c.run_id, inc.batch_runs.c.job_id == job_id)
    return singleton(member.object_id, member.pipeline_run_id == run_id)


def _delivered():
    from app.main import MultipartCheckpointPart as part, ObjectRecord as obj, TransferQueueItem as queue
    # Completed copies keep their audit JSON and part width. Do not mistake
    # that history for a damaged checkpoint or infer remote settlement here.
    return (obj.state.in_(('TRANSFERRED', 'VERIFIED')) & obj.transferred_at.is_not(None)
        & (obj.delivery_integrity_algorithm == 'SHA256_MULTIPART')
        & (obj.delivery_integrity_status == 'OCI_ACCEPTED')
        & (obj.delivery_integrity_verified_at <= obj.transferred_at)
        & priority.valid_checksum_sql(obj.delivery_integrity_checksum)
        & obj.multipart_upload_id.is_(None) & obj.multipart_upload_marker.is_(None)
        & ~select(part.object_id).where(part.object_id == obj.id).exists()
        & select(queue.id).where(queue.object_id == obj.id, queue.source_id == obj.source_id,
            queue.wave_id == obj.wave_id, queue.size_bytes == obj.size_bytes,
            queue.state == 'TRANSFERRED', queue.transferred_at.is_not(None)).exists())


def pending_legacy_dispatch(session):
    """Read the single prepared job only. Never infer identity from source alone."""
    from app import main, incremental_pipeline as inc
    if not priority.ui_build():
        return None
    batch = artifact(session)
    if not batch:
        return None
    obj, wave, runs = main.ObjectRecord, main.Wave, inc.batch_runs.c
    wid = session.scalar(select(wave.id).join(obj, obj.wave_id == wave.id).where(
        obj.id == _only_object(batch.job_id), obj.source_id == batch.source_id,
        wave.source_id == batch.source_id, wave.status.in_(('RESTORE_SCHEDULED', *priority.TRANSFER_STATES)),
        wave.planner_mode != 'P0_IMPORT', obj.state.not_in(('TRANSFERRED', 'VERIFIED')),
        wave.pipeline_run_id.in_(select(runs.run_id).where(runs.job_id == batch.job_id, runs.priority == 0))))
    if wid is None:
        return None
    # Keep the global heartbeat independent of checkpoint and index inspection.
    # Only the administrator panel evaluates readiness for reauthorization.
    fence = maintenance.control.c
    row = session.execute(select(dispatch_control, fence.active, fence.generation.label('current_generation'))
        .join_from(dispatch_control, maintenance.control, fence.id == dispatch_control.c.id)
        .where(dispatch_control.c.id == 1)).first()
    if not row or row.job_id != batch.job_id or row.source_id != batch.source_id:
        return None
    if not row.revoked_at and not _matches(row, batch):
        return wid, dict(source_id=batch.source_id, job_id=batch.job_id, state='OTHER_BATCH')
    state = _state(row, batch, row.active, row.current_generation, runtime_context.boot_identity())
    if state != 'AUTHORIZED':
        return wid, dict(source_id=batch.source_id, job_id=batch.job_id, state=state)


def previous_dispatch_held():
    """A revoked grant can still own a lease or an upload without a part reservation."""
    from app.main import ObjectRecord as obj, TransferQueueItem as queue

    d = dispatch_control.c
    leased = select(queue.id).where(queue.object_id == obj.id,
        (queue.state == 'LEASED') | queue.lease_token.is_not(None) | queue.lease_owner.is_not(None)
        | queue.lease_expires_at.is_not(None)).exists()
    clean = (obj.multipart_upload_marker.is_(None) & obj.multipart_upload_id.is_(None)
             & priority.empty_multipart_checkpoint(obj)
             & priority.no_delivery_evidence(obj) & ~obj.state.in_(('TRANSFERRING', 'TRANSFERRED', 'VERIFIED'))
             & ~select(queue.id).where(queue.object_id == obj.id,
                 (queue.state == 'TRANSFERRED') | queue.transferred_at.is_not(None)).exists())
    # No membership, ambiguous membership or a changed owner is not proof
    # of a clean handoff. Never let a new batch overwrite that decision.
    cleared = select(obj.id).where(obj.id == _only_object(d.job_id), obj.source_id == d.source_id,
                                   ~leased, clean | _delivered()).correlate(dispatch_control).exists()
    return select(d.id).where(d.id == 1, d.revoked_at.is_not(None), ~cleared).correlate(None).exists()


def _checkpoint_state(batch, *, paused_wave_id=None):
    """Probe only the singleton's local checkpoint, never the whole inventory."""
    from app import main
    queue, obj = main.TransferQueueItem, main.ObjectRecord
    only_id = _only_object(batch.job_id)
    # A prepared object may not have a queue row yet. Once one exists,
    # contradictory delivery evidence must also veto a fresh grant.
    recorded = select(queue.id).where(queue.object_id == obj.id,
        (queue.state == 'TRANSFERRED') | queue.transferred_at.is_not(None)).exists()
    ready = (~recorded & ~obj.state.in_(('TRANSFERRED', 'VERIFIED'))
             & priority.no_delivery_evidence(obj) & priority.multipart_ready(obj))
    # Follow the singleton by primary key. Lifecycle gates apply to a new
    # grant, never to recording a completed delivery or revoking the old grant.
    wave, run, source = main.Wave, main.DynamicPipelineRun, main.Source
    project, settings = main.MigrationProject, main.RuntimeSettings
    lifecycle = (wave.status.in_(('RESTORE_SCHEDULED', *priority.TRANSFER_STATES))
                 if paused_wave_id is None else (wave.id == paused_wave_id) & (wave.status == 'PAUSED'))
    active = (select(wave.id).select_from(wave)
        .join(run, run.id == wave.pipeline_run_id)
        .join(source, source.id == wave.source_id)
        .join(project, project.id == source.migration_project_id)
        .join(settings, settings.id == 1)
        .where(wave.id == obj.wave_id, wave.source_id == obj.source_id,
               run.source_id == source.id, project.id == batch.project_id,
               lifecycle,
               wave.restore_reapproval_required.is_(False), priority.active_run(run),
               priority.active_owner(source, project),
               settings.continuous_transfer_drain_requested.is_(False),
               source.continuous_transfer_drain_requested.is_(False),
               project.continuous_transfer_drain_requested.is_(False))
        .correlate(obj).exists())
    return select(case((_delivered(), 'DELIVERY_RECORDED'),
                       (ready, case((active, 'READY'), else_='LIFECYCLE_HELD')),
                       else_='CHECKPOINT_HELD')
        ).where(obj.id == only_id, obj.source_id == batch.source_id).scalar_subquery()


def configuration_snapshot(session, source_id):
    """Allow only revocation of this artifact's exact decision on read timeout."""
    from app import main
    from app.express_authorization import panel_read
    batch = artifact(session)
    if not batch or batch.source_id != source_id:
        return None

    def decision_only():
        d = dispatch_control.c
        row = session.execute(select(d.revision, d.job_id, d.source_id, d.fingerprint, d.candidate)
                              .where(d.id == 1, d.revoked_at.is_(None))).first()
        revision = row.revision if row and _matches(row, batch) else None
        return dict(state='REVOKE_ONLY' if revision else 'CONTROL_UNAVAILABLE',
                    revision=revision, build=main.RAIJIN_BUILD_REVISION, expires_at=None,
                    job_id=batch.job_id, project_id=batch.project_id, source_id=source_id,
                    size_bytes=batch.max_bytes)

    return panel_read(session, lambda: status(session, source_id), decision_only)


def status(session, source_id):
    """Admin-only, constant-size metadata. Never return approval fingerprints or keys."""
    from app import main
    batch = artifact(session)
    if not batch or batch.source_id != source_id:
        return None
    from app.express_authorization import grants
    # Read all controls at the same instant, including when a
    # control has no row yet. A missing fence must not hide revocation.
    anchor = select(literal(1).label('id')).subquery()
    fence = maintenance.control.c
    index = (express_restore_index.status_expression() if session.get_bind().dialect.name == 'postgresql'
             else literal('NOT_REQUIRED'))
    info = session.execute(select(dispatch_control, fence.active,
        fence.generation.label('current_generation'),
        index.label('restore_index'),
        multipart_reserved().label('reserved'),
        previous_dispatch_held().label('previous_held'),
        _checkpoint_state(batch).label('checkpoint_state'),
        grants.c.proposal.is_not(None).label('preparation_pending'))
        .select_from(anchor.outerjoin(dispatch_control, dispatch_control.c.id == anchor.c.id)
                           .outerjoin(maintenance.control, fence.id == anchor.c.id)
                           .outerjoin(grants, grants.c.id == anchor.c.id))).one()
    row = info if info.id is not None else None
    boot = runtime_context.boot_identity()
    state = _state(row, batch, info.active, info.current_generation, boot)
    if row and not row.revoked_at and not _matches(row, batch):
        state = 'OTHER_BATCH'
    elif state in ('OFF', 'REVOKED') and info.preparation_pending:
        state = 'PREPARATION_PENDING'
    elif state in ('OFF', 'REVOKED') and info.reserved:
        state = 'MULTIPART_PENDING'
    elif state == 'REVOKED' and not _matches(row, batch) and info.previous_held:
        state = 'PREVIOUS_DISPATCH_HELD'
    elif state == 'REVOKED' and _matches(row, batch) and info.checkpoint_state != 'READY':
        state = info.checkpoint_state or 'CHECKPOINT_HELD'
    return dict(state=state, job_id=batch.job_id, source_id=source_id, project_id=batch.project_id,
                size_bytes=batch.max_bytes, revision=row.revision if row else 0, restore_index=info.restore_index,
                build=main.RAIJIN_BUILD_REVISION, boot=boot, generation=info.current_generation,
                expires_at=main.utc_timestamp(row.expires_at) if state == 'AUTHORIZED' else None)


def change(session, source_id, actor_id, payload, *, revoke):
    """Serialize decisions on a singleton. The worker still enforces all live risk checks."""
    from app import main, wave_configurations
    from app.express_authorization import grants, lock_grant_issuance
    bound_pilot_reads(session)
    batch = artifact(session)
    if not batch or batch.source_id != source_id:
        raise HTTPException(409, 'EXPRESS_DISPATCH_DISABLED')
    required = {'revision', 'job_id', 'build', 'confirm'}
    # Frozen pilots retain their original contract. The single-file UI confirms
    # only the operator's decision, never a rehearsal or a capacity measurement.
    require_evidence = not revoke and not priority.ui_build()
    if not revoke:
        required.update(('boot', 'generation'))
    if require_evidence:
        required.add('gates_accepted')
    if (payload.keys() != required or payload['confirm'] is not True
            or type(payload['revision']) is not int or type(payload['job_id']) is not int
            or payload['job_id'] != batch.job_id or payload['build'] != main.RAIJIN_BUILD_REVISION):
        raise HTTPException(409, 'EXPRESS_DISPATCH_CHANGED')
    if not revoke:
        if session.get_bind().dialect.name == 'postgresql' and not session.scalar(select(express_restore_index.READY)):
            raise HTTPException(409, 'EXPRESS_DISPATCH_HELD')
        fence = maintenance.locked_control(session.connection(), shared=True)
        lock_grant_issuance(session)
        boot = runtime_context.boot_identity()
        if require_evidence:
            checks = payload['gates_accepted']
            if (not isinstance(checks, dict) or checks.keys() != GATES
                    or not all(checked is True for checked in checks.values())):
                raise HTTPException(409, 'EXPRESS_DISPATCH_HELD')
        if (not re.fullmatch('[a-f0-9]{40}', payload['build'])
                or not boot or boot != payload['boot'] or fence['active'] is not False
                or type(payload['generation']) is not int or fence['generation'] != payload['generation']
                or session.scalar(select(grants.c.id).where(grants.c.proposal.is_not(None)))
                or session.scalar(select(multipart_reserved()))):
            raise HTTPException(409, 'EXPRESS_DISPATCH_HELD')
        wave_configurations.lock_source(session, source_id, nowait=True)
        if priority.ui_build() and artifact(session, lock=True) != batch:
            raise HTTPException(409, 'EXPRESS_DISPATCH_CHANGED')
    row = session.execute(select(dispatch_control).where(dispatch_control.c.id == 1).with_for_update()).first()
    if (row.revision if row else 0) != payload['revision']:
        raise HTTPException(409, 'EXPRESS_DISPATCH_CHANGED')
    revision = payload['revision'] + 1
    if revoke:
        if not row or row.revoked_at is not None or not _matches(row, batch):
            raise HTTPException(409, 'EXPRESS_DISPATCH_CHANGED')
        event = 'EXPRESS_DISPATCH_REVOKED'
        values = dict(revision=revision, revoked_at=_now())
    else:
        if row and not row.revoked_at:
            raise HTTPException(409, 'EXPRESS_DISPATCH_REVOKE_FIRST')
        queue = main.TransferQueueItem
        if session.scalar(select(queue.id).where(queue.source_id == source_id,
                queue.state == 'LEASED', ~priority.ordinary(queue.wave_id)).limit(1)):
            raise HTTPException(409, 'EXPRESS_DISPATCH_HELD')
        reissue = row is not None and _matches(row, batch)
        if row and not reissue and session.scalar(select(previous_dispatch_held())):
            raise HTTPException(409, 'EXPRESS_DISPATCH_HELD')
        if reissue and session.scalar(select(_checkpoint_state(batch))) != 'READY':
            raise HTTPException(409, 'EXPRESS_DISPATCH_HELD')
        if not batch.matches(session, first_dispatch=not reissue):
            raise HTTPException(409, 'EXPRESS_DISPATCH_SCOPE_CHANGED')
        now = _now()
        event = 'EXPRESS_DISPATCH_AUTHORIZED'
        values = dict(revision=revision, issued_at=now, expires_at=now + TTL, revoked_at=None,
                      fingerprint=batch.expected_fingerprint, candidate=batch.expected_candidate,
                      source_id=source_id, job_id=batch.job_id, generation=fence['generation'],
                      build=main.RAIJIN_BUILD_REVISION, boot=boot)
    if row:
        session.execute(dispatch_control.update().where(dispatch_control.c.id == 1).values(**values))
    else:
        session.execute(dispatch_control.insert().values(id=1, **values))
    main.auth_audit(session, event, actor_user_id=actor_id, target=f'source:{source_id}',
                    detail=dict(revision=revision, job_id=batch.job_id, build=main.RAIJIN_BUILD_REVISION,
                                gates=sorted(GATES) if require_evidence else []))
    # A locked checkpoint or reservation must not roll back a revocation.
    # Acknowledge the decision only. The panel refreshes in a new transaction.
    if revoke:
        return dict(state='REVOKED', revision=revision, source_id=source_id, job_id=batch.job_id,
                    build=main.RAIJIN_BUILD_REVISION, expires_at=None)
    return status(session, source_id)
