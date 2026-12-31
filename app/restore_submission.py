"""Memory-bounded, crash-safe S3 Batch preparation owned by the Sei task.

One compact receipt per task freezes configuration, finite object frontier and
at most two family requests. Existing RestoreObjectResult rows are the exact
membership witness. No second inventory copy, unbounded ORM list or CSV string.
"""
import csv
import hashlib
import json
import tempfile
from datetime import datetime, timedelta
from types import SimpleNamespace
from urllib.parse import quote

from sqlalchemy import func, insert, select, update

from app import restore_submission_state as store

PAGE = 500
SPOOL_BYTES = 1024 * 1024
FAMILIES = ('GLACIER', 'INTELLIGENT_TIERING')


class SubmissionHeld(RuntimeError):
    """A durable pause/cancellation/ownership change must not become a failure."""


class RegionRouteHeld(SubmissionHeld):
    """A new AWS request is held until the source route is aligned."""


class ExpressCapacityHeld(SubmissionHeld):
    """A not-yet-issued temporary restore needs a fresh capacity decision."""


class ImportEvidenceHeld(SubmissionHeld):
    """Recheck an existing S3 restore without issuing another one."""


class ExpressScopeHeld(SubmissionHeld):
    """The current build cannot prepare this frozen Express wave."""


def release_region_held(session, task, worker):
    message = 'Restore aguardando alinhamento da região; jobs aceitos foram preservados.'
    _park_submission(session, task, worker, message, timedelta(minutes=5),
                     event_kind='RESTORE_SUBMISSION_REGION_HELD')


def release_submission_held(session, task, worker, error):
    if isinstance(error, RegionRouteHeld):
        release_region_held(session, task, worker)
    elif isinstance(error, ImportEvidenceHeld):
        _park_submission(session, task, worker, str(error), timedelta(minutes=2),
                         event_kind='P0_RESTORE_CHECK_PENDING')
    elif isinstance(error, ExpressScopeHeld):
        _park_submission(session, task, worker, 'PILOT_SCOPE_UNVERIFIED', timedelta(seconds=30))
    elif isinstance(error, ExpressCapacityHeld):
        from app.express_admission import CAPACITY_HOLD_PREFIX
        # The diagnostic is a stable policy code, not a failure from AWS.
        _park_submission(session, task, worker, f'{CAPACITY_HOLD_PREFIX}{error}',
                         timedelta(seconds=30))
    else:
        release_held(session, task, worker)


def _park_submission(session, task, worker, message, delay, *, event_kind=None):
    """Park only our own live task; preserve accepted receipts and other owners."""
    from app import main as m
    identity, wave_id = task.id, task.wave_id
    session.rollback()
    current = session.scalar(select(m.Task).where(m.Task.id == identity).with_for_update()
                             .execution_options(populate_existing=True))
    if not current or current.state != 'RUNNING' or current.worker_id != worker.WORKER_ID:
        session.rollback()
        return
    wave_status = session.scalar(select(m.Wave.status).where(m.Wave.id == wave_id))
    paused_standard = (wave_status == 'PAUSED' and current.kind == 'PREPARE_STANDARD'
                       and session.scalar(select(m.express_priority.requires_window(wave_id))))
    if not paused_standard and wave_status in {'PAUSED', 'SUPERSEDED', 'COMPLETED', 'VERIFIED', 'RESTORE_REAPPROVAL_REQUIRED'}:
        session.rollback()
        release_held(session, task, worker)
        return
    changed_message = current.error != message
    current.state, current.worker_id, current.lease_expires_at = 'READY', None, None
    current.available_at = worker.utcnow() + delay
    current.attempts = max(0, int(current.attempts or 0) - 1)
    current.error = message
    if event_kind and changed_message:
        worker.event(session, event_kind, message, wave_id=wave_id)
    session.commit()


def release_held(session, task, worker):
    """Preserve operator holds; retire only our stale terminal-wave task."""
    from app import main as m
    identity = task.id
    session.rollback()
    terminal = select(m.Wave.id).where(m.Wave.status.in_([
        'COMPLETED','VERIFIED','SUPERSEDED','RESTORE_REAPPROVAL_REQUIRED']))
    changed = session.execute(update(m.Task).where(m.Task.id==identity,
        m.Task.state=='RUNNING', m.Task.worker_id==worker.WORKER_ID,
        m.Task.wave_id.in_(terminal)).values(state='CANCELLED', worker_id=None,
            lease_expires_at=None, error='Cancelled: durable wave lifecycle superseded restore work'),
        execution_options={'synchronize_session':False}).rowcount
    if changed:
        worker.event(session, 'RESTORE_TASK_SUPERSEDED', 'Stale local restore task retired; existing AWS jobs and preparation evidence preserved.',
                     wave_id=task.wave_id)
        session.commit()
    else:
        session.rollback()


def _request(context, family, item, attempt, task, worker):
    """Reconstruct and validate the entire frozen, idempotent paid request."""
    operation = context['operation']
    token = f'odmt-wave-{task.wave_id}-task-{task.id}-{family.lower()}'
    if len(token)>64:
        token = 'odmt-' + hashlib.sha256(token.encode()).hexdigest()[:59]
    restore = dict(GlacierJobTier=context['restore_tier'])
    if family == 'GLACIER':
        restore['ExpirationInDays'] = context['restore_days']
    return dict(AccountId=context['account_id'], ConfirmationRequired=False,
        Priority=10, RoleArn=operation['batch_role_arn'], Operation=dict(S3InitiateRestoreObject=restore),
        Manifest=dict(Spec=dict(Format='S3BatchOperations_CSV_20180820', Fields=worker.batch_manifest_fields(item['has_versions'])),
            Location=dict(ObjectArn=f"arn:aws:s3:::{operation['control_bucket']}/{attempt.manifest_key}", ETag=attempt.manifest_etag)),
        Report=dict(Bucket=f"arn:aws:s3:::{operation['control_bucket']}",
            Prefix=f"{operation['control_prefix'].rstrip('/')}/reports/wave-{task.wave_id}/attempt-{attempt.id}/",
            Format='Report_CSV_20180820', Enabled=True, ReportScope='AllTasks'),
        Description=f'S3 to OCI restore wave {task.wave_id} ({family})', ClientRequestToken=token)


def _check(session, task, worker):
    from app import express_priority, main as m
    status = session.execute(select(m.Task.state, m.Task.worker_id, m.Wave.status,
        m.Source.archived_at, m.MigrationProject.status, m.Task.kind,
        m.Wave.planner_mode,
        express_priority.active_owner(m.Source, m.MigrationProject).label('active_owner'),
        express_priority.requires_window(m.Task.wave_id).label('express')).select_from(m.Task)
        .join(m.Wave).join(m.Source).outerjoin(m.MigrationProject)
        .where(m.Task.id == task.id, m.Task.wave_id == task.wave_id)).first()
    if (status and status.express and status.kind == 'PREPARE_STANDARD' and status[2] == 'PAUSED'
            and status[0] == 'RUNNING' and status[1] == worker.WORKER_ID):
        raise ExpressScopeHeld('PILOT_SCOPE_UNVERIFIED')
    if (not status or status[0] != 'RUNNING' or status[1] != worker.WORKER_ID
            or status[2] in {'PAUSED', 'SUPERSEDED', 'COMPLETED', 'VERIFIED', 'RESTORE_REAPPROVAL_REQUIRED'}):
        raise SubmissionHeld('Restore preparation held by durable execution policy')
    # Park a claimed Express task at its checkpoint, not RUNNING until lease expiry.
    if status.express and not status.active_owner:
        raise ExpressScopeHeld('PILOT_SCOPE_UNVERIFIED')
    if status[3] is not None or status[4] == 'PAUSED':
        raise SubmissionHeld('Restore preparation held by durable execution policy')
    if worker.worker_shutdown_requested():
        raise worker.GracefulWorkerShutdown('Sei shutdown requested at restore preparation checkpoint')
    if status.planner_mode == 'P0_IMPORT':
        from app.express_import_restore import guard
        guard(session, task.wave_id)
        return True
    if status.express:
        if status.kind != 'PREPARE_STANDARD' or task.kind != status.kind:
            raise worker.RestoreSubmissionError('preparation checkpoint', 'Express waves cannot request restore')
        permitted, approved = express_priority.dispatch_scope(session, lock=True)
        if not permitted or (
                approved is not None and not approved.matches(session, required_wave_id=task.wave_id)):
            raise ExpressScopeHeld('PILOT_SCOPE_UNVERIFIED')
    return status.express


def _check_region_before_cloud(session, source_id):
    """Hold fresh AWS calls, but never prevent persisting an accepted response."""
    from app import main as m
    eligible = session.scalar(select(m.Source.id).where(
        m.Source.id == source_id, m.source_region_aligned_condition()).limit(1))
    if eligible is None:
        raise RegionRouteHeld('Restore preparation held: source regional route is not aligned')


def _load(session, task, worker):
    from app import main as m
    _check(session, task, worker)
    # Bound even incompatible/future receipts before fetching their text.
    row = session.execute(select(store.preparations.c.wave_id, store.preparations.c.protocol,
        func.substr(store.preparations.c.context_json,1,store.MAX_JSON+1).label('context_json'),
        func.substr(store.preparations.c.progress_json,1,store.MAX_JSON+1).label('progress_json')).where(
        store.preparations.c.task_id == task.id).with_for_update()).mappings().one()
    if (row['protocol'] != store.VERSION or row['wave_id'] != task.wave_id
            or any(not isinstance(row[k], str) or len(row[k]) > store.MAX_JSON
                   for k in ('context_json', 'progress_json'))):
        raise worker.RestoreSubmissionError('preparation checkpoint', 'incompatible receipt; preserved')
    try:
        context, progress = json.loads(row['context_json']), json.loads(row['progress_json'])
    except (ValueError, TypeError):
        raise worker.RestoreSubmissionError('preparation checkpoint', 'invalid receipt; preserved') from None
    if (not isinstance(context, dict) or not isinstance(progress, dict)
            or not {'source_bucket', 'region', 'operation', 'restore_days', 'restore_tier', 'requests'} <= context.keys()
            or not isinstance(context['operation'], dict) or not isinstance(context['requests'], dict)
            or set(context['operation']) not in (set(), {'control_bucket','control_prefix','batch_role_arn'})
            or progress.get('phase') not in {'PREPARE', 'SUBMIT', 'DIRECT', 'COMPLETE'}
            or type(progress.get('cursor')) is not int or type(progress.get('ceiling')) is not int
            or not 0 <= progress['cursor'] <= progress['ceiling'] < 2**63
            or not isinstance(progress.get('families'), dict)
            or not progress['families'].keys() <= set(FAMILIES)):
        raise worker.RestoreSubmissionError('preparation checkpoint', 'invalid receipt; preserved')
    for family, item in progress['families'].items():
        if (not isinstance(item, dict) or item.get('phase') not in {'PREPARED', 'MANIFEST_READY', 'AWS_ACCEPTED', 'APPLIED'}
                or any(type(item.get(key)) is not int or item[key] < 0 for key in ('attempt_id', 'objects', 'applied_cursor'))
                or item['objects'] == 0 or type(item.get('has_versions')) is not bool
                or ('size_bytes' in item and (type(item['size_bytes']) is not int or item['size_bytes'] < 0))
                or ('issue_started' in item and type(item['issue_started']) is not bool)
                or (item.get('issue_started') is False and item['phase'] != 'MANIFEST_READY')):
            raise worker.RestoreSubmissionError('preparation checkpoint', 'invalid family receipt; preserved')
        attempt = session.get(m.RestoreAttempt, item['attempt_id'])
        if attempt is None or attempt.wave_id != task.wave_id or attempt.expected_objects != item['objects']:
            raise worker.RestoreSubmissionError('preparation checkpoint', 'attempt membership mismatch; preserved')
        if item['phase'] != 'PREPARED' and not isinstance(context['requests'].get(family), dict):
            raise worker.RestoreSubmissionError('preparation checkpoint', 'frozen request absent; preserved')
        if item['phase'] != 'PREPARED' and context['requests'][family] != _request(context, family, item, attempt, task, worker):
            raise worker.RestoreSubmissionError('preparation checkpoint', 'frozen request differs from receipt; preserved')
        if item['phase'] in {'AWS_ACCEPTED', 'APPLIED'} and (not attempt.job_id or not item.get('accepted_at')):
            raise worker.RestoreSubmissionError('preparation checkpoint', 'accepted job absent; preserved')
    return context, progress


def _save(session, task, context, progress, worker):
    encoded = [json.dumps(value, sort_keys=True, separators=(',', ':')) for value in (context, progress)]
    if any(len(raw) > store.MAX_JSON for raw in encoded):
        raise worker.RestoreSubmissionError('preparation checkpoint', 'receipt exceeds bounded contract')
    changed = session.execute(update(store.preparations).where(store.preparations.c.task_id == task.id,
        store.preparations.c.protocol == store.VERSION).values(
            context_json=encoded[0], progress_json=encoded[1], updated_at=worker.utcnow())).rowcount
    if changed != 1:
        raise worker.RestoreSubmissionError('preparation checkpoint', 'receipt lost; preserved')
    session.commit()


def _completion_fence(session, task, wave, worker):
    """Short final transaction only: no external request under task row locks."""
    from app import main as m
    session.execute(select(m.Task.id).where(m.Task.id==task.id).with_for_update()).one()
    session.execute(select(m.Wave.id).where(m.Wave.id==wave.id).with_for_update()).one()
    _check(session, task, worker)
    session.refresh(task)
    session.refresh(wave)


def _objects(session, wave_id, cursor, ceiling, *, limit=PAGE):
    from app import main as m
    return list(session.execute(select(m.ObjectRecord.id, m.ObjectRecord.object_key,
        m.ObjectRecord.version_id, m.ObjectRecord.storage_class, m.ObjectRecord.archive_status,
        m.ObjectRecord.size_bytes)
        .where(m.ObjectRecord.wave_id == wave_id, m.ObjectRecord.state == 'WAVE_ASSIGNED',
               m.ObjectRecord.id > cursor, m.ObjectRecord.id <= ceiling)
        .order_by(m.ObjectRecord.id).limit(limit)).mappings())


def _manifest(session, attempt, source_bucket, has_versions):
    """Stream only frozen key/version columns; spool large manifests to disk."""
    from app import main as m
    output = tempfile.SpooledTemporaryFile(max_size=SPOOL_BYTES, mode='w+b')
    try:
        # Python 3.10's SpooledTemporaryFile is not an IOBase; use a tiny
        # non-owning text sink instead of TextIOWrapper. At most one CSV row
        # is encoded at a time, never a full in-memory getvalue() copy.
        class UTF8Sink:
            def write(self, value):
                return output.write(value.encode('utf-8'))
        writer = csv.writer(UTF8Sink(), lineterminator='\n')
        records = session.execute(select(m.ObjectRecord.object_key, m.ObjectRecord.version_id)
            .join(m.RestoreObjectResult, m.RestoreObjectResult.object_id == m.ObjectRecord.id)
            .where(m.RestoreObjectResult.attempt_id == attempt.id)
            .order_by(m.RestoreObjectResult.id).execution_options(yield_per=PAGE))
        count = 0
        try:
            for key, version in records:
                row = [source_bucket, quote(key, safe='/')]
                if has_versions:
                    row.append(version)
                writer.writerow(row)
                count += 1
        finally:
            records.close()
            output.flush()
        if count != attempt.expected_objects:
            raise ValueError('Frozen restore membership changed')
        output.seek(0)
        return output
    except BaseException:
        output.close()
        raise


def _check_express_capacity(session, task, wave, settings, item):
    from app import express_admission, express_priority, main as m

    imported = wave.planner_mode == 'P0_IMPORT'
    if not imported and (not wave.pipeline_run_id or not express_priority.protect_restores(session)):
        return
    run = session.get(m.DynamicPipelineRun, wave.pipeline_run_id)
    if run is None or not run.scheduled_restores:
        if imported:
            raise ExpressScopeHeld('P0_IMPORT_HELD')
        return
    size = item.get('size_bytes')
    if size is None:
        # Older partial preparations have no accumulator. Read only their
        # frozen membership via the attempt index, not the source inventory.
        witness, obj = m.RestoreObjectResult, m.ObjectRecord
        count, total = session.execute(select(func.count(witness.id), func.sum(obj.size_bytes))
            .select_from(witness).join(obj, obj.id == witness.object_id)
            .where(witness.attempt_id == item['attempt_id'], obj.wave_id == wave.id)).one()
        if count != item['objects'] or total is None or total < 0:
            raise ExpressCapacityHeld('UNKNOWN_DEMAND')
        size = int(total)
        item['size_bytes'] = size
    now = m.utcnow()
    deadline = (wave.restore_submission_deadline_at or m.restore_submission_deadline(wave, run, settings)
                or wave.planned_restore_at)
    due = deadline is not None and m.utc_timestamp(deadline) <= now
    lead = max(0., float(wave.predicted_restore_first_seconds or m.restore_forecast_seconds(wave.restore_tier)[0]))
    legacy = m.global_restore_expiry_preflight(session, wave, restore_lead_seconds=lead, now=now,
                                              candidate_bytes=size)
    if imported and not legacy['safe']:
        raise ExpressCapacityHeld('RESTORE_RISK')
    decision = express_admission.preflight(session, wave, size, due and not imported,
                                           legacy_safe=legacy['safe'], issuing_task_id=task.id)
    if not decision.allow:
        raise ExpressCapacityHeld(decision.reason)


def submit(session, task, settings, worker):
    from app import main as m
    from app.express_import_plan import S3_PAGE
    wave = session.get(m.Wave, task.wave_id)
    page_size = S3_PAGE if wave.planner_mode == 'P0_IMPORT' else PAGE
    source = wave.source
    if task.kind != 'PREPARE_STANDARD' and wave.creation_configuration_id:
        config = session.get(m.WaveCreationConfiguration, wave.creation_configuration_id)
        if config and config.mode == m.incremental_pipeline.CHILD_MODE:
            raise worker.RestoreSubmissionError('preparation checkpoint', 'Incremental waves cannot request restore')
    express = _check(session, task, worker)
    if not session.scalar(select(store.preparations.c.task_id).where(store.preparations.c.task_id == task.id)):
        if wave.batch_job_id:
            raise worker.RestoreSubmissionError('preparation checkpoint', 'legacy accepted job requires reconciliation, not resubmission')
        # A local P0 handoff is not a paid restore. Avoid a source-wide inventory
        # sum while holding its dispatch grant, regardless of who won the lease.
        if not express:
            worker.capture_source_completion_estimate(session, source, settings)
        context = dict(source_bucket=source.s3_bucket, region=source.aws_region,
            operation={}, restore_days=wave.restore_days,
            restore_tier=wave.restore_tier, requests={})
        progress = dict(phase='PREPARE', cursor=0, ceiling=int(session.scalar(select(func.max(m.ObjectRecord.id))
            .where(m.ObjectRecord.wave_id == wave.id)) or 0), objects_seen=0, direct_objects=0,
            families={}, classified=dict(requests=0, archive_access=0, deep_archive_access=0, direct_access=0))
        session.execute(insert(store.preparations).values(task_id=task.id, wave_id=wave.id,
            protocol=store.VERSION, context_json=json.dumps(context), progress_json=json.dumps(progress),
            updated_at=worker.utcnow()))
        worker.event(session, 'RESTORE_PREPARATION_STARTED',
            f'Restore preparation started with pages of at most {page_size} objects; checkpoints survive restarts.',
            source_id=source.id, wave_id=wave.id)
        session.commit()
    clients = None
    preflight_done = False
    def cloud(context):
        nonlocal clients
        if clients is None:
            clients = worker.aws_clients(settings, context['region'], source)
        if context.get('account_id') not in (None, clients[2]):
            raise worker.RestoreSubmissionError('preparation checkpoint', 'AWS account differs from frozen request')
        context['account_id'] = clients[2]
        return clients

    while True:
        context, progress = _load(session, task, worker)
        session.refresh(source)
        session.refresh(wave)
        if (context['source_bucket'] != source.s3_bucket or context['region'] != source.aws_region
                or context['restore_days'] != wave.restore_days or context['restore_tier'] != wave.restore_tier):
            raise worker.RestoreSubmissionError('preparation checkpoint', 'wave/source differs from frozen request')
        standard_only = task.kind == 'PREPARE_STANDARD'
        if standard_only and (progress['families'] or progress['phase'] == 'SUBMIT' or wave.batch_job_id):
            raise worker.RestoreSubmissionError('preparation checkpoint', 'STANDARD preparation cannot submit AWS jobs')
        if progress['phase'] == 'COMPLETE':
            return
        if progress['phase'] in ('PREPARE', 'DIRECT'):
            packet = _objects(session, wave.id, progress['cursor'], progress['ceiling'], limit=page_size)
            if standard_only and any(row['storage_class'] != 'STANDARD' or row['archive_status'] is not None
                                     for row in packet):
                raise worker.RestoreSubmissionError('preparation checkpoint', 'STANDARD wave membership changed')
        if progress['phase'] == 'PREPARE':
            if not packet:
                if progress['classified']['requests']:
                    metrics = progress['classified']
                    worker.event(session, 'INTELLIGENT_TIERING_ACCESS_TIER_CLASSIFIED',
                        f"HeadObject classified {metrics['requests']} Intelligent-Tiering object(s): "
                        f"{metrics['archive_access']} Archive Access, {metrics['deep_archive_access']} Deep Archive Access, "
                        f"{metrics['direct_access']} direct-access.", source_id=source.id, wave_id=wave.id)
                progress.update(phase='SUBMIT' if progress['families'] else 'DIRECT', cursor=0)
                worker.event(session, 'RESTORE_PREPARATION_COMPLETED',
                    f"Prepared {progress['objects_seen']} object(s) in bounded pages; "
                    f"{sum(f['objects'] for f in progress['families'].values())} require restore.",
                    source_id=source.id, wave_id=wave.id)
                _save(session, task, context, progress, worker)
                continue
            reused = set()
            if wave.planner_mode == 'P0_IMPORT':
                from app.express_import_restore import classify_page
                objects = list(session.scalars(select(m.ObjectRecord).where(
                    m.ObjectRecord.wave_id == wave.id, m.ObjectRecord.state == 'WAVE_ASSIGNED',
                    m.ObjectRecord.id.in_([row['id'] for row in packet]))
                    .order_by(m.ObjectRecord.id).execution_options(populate_existing=True)))
                if len(objects) != len(packet):
                    raise ExpressScopeHeld('P0_SELECTION_CHANGED')
                def checkpoint():
                    _check(session, task, worker)
                    _check_region_before_cloud(session, source.id)
                reused = classify_page(session, wave, source, objects, lambda: cloud(context)[0],
                                       worker, checkpoint)
            else:
                objects = [SimpleNamespace(**row) for row in packet]
            tiered = [obj for obj in objects if str(obj.storage_class or '').upper() == 'INTELLIGENT_TIERING']
            if tiered and wave.planner_mode != 'P0_IMPORT':
                _check_region_before_cloud(session, source.id)
                try:
                    observed, metrics = worker.classify_intelligent_tiering_access(
                        cloud(context)[0], source, tiered,
                        before_batch=lambda: _check_region_before_cloud(session, source.id))
                except RegionRouteHeld:
                    raise
                except Exception as error:
                    raise worker.restore_submission_error('Intelligent-Tiering classification', error) from error
                for obj in tiered:
                    obj.archive_status = observed[obj.id]
                session.bulk_update_mappings(m.ObjectRecord, [dict(id=obj.id, archive_status=obj.archive_status) for obj in tiered])
                for key in progress['classified']:
                    progress['classified'][key] += int(metrics[key])
            grouped = {family: [] for family in FAMILIES}
            for obj in objects:
                if obj.id not in reused and worker.object_requires_restore(obj):
                    grouped['INTELLIGENT_TIERING' if worker.intelligent_tiering_archive_object(obj) else 'GLACIER'].append(obj)
                else:
                    progress['direct_objects'] += 1
            if any(grouped.values()) and not preflight_done:
                _check_region_before_cloud(session, source.id)
                if not context['operation']:
                    # Direct-access waves do not need AWS credentials at all.
                    # The resolver carries secrets: freeze only these fields.
                    resolved = worker.aws_operation_config(source, settings)
                    context['operation'] = {key:resolved[key] for key in ('control_bucket','control_prefix','batch_role_arn')}
                operation = context['operation']
                if not operation['control_bucket'] or not operation['batch_role_arn']:
                    raise worker.RestoreSubmissionError('configuration', 'control bucket or Batch Operations role ARN is missing')
                try:
                    worker.validate_restore_preflight(session, source, cloud(context)[0], operation)
                except Exception as error:
                    raise worker.restore_submission_error('preflight', error) from error
                preflight_done = True
            for family, selected in grouped.items():
                if not selected:
                    continue
                item = progress['families'].get(family)
                if item is None:
                    attempt = m.RestoreAttempt(wave_id=wave.id, aws_region=context['region'], expected_objects=0)
                    session.add(attempt); session.flush()
                    item = progress['families'][family] = dict(attempt_id=attempt.id, objects=0, size_bytes=0,
                        has_versions=False, phase='PREPARED', applied_cursor=0)
                attempt = session.get(m.RestoreAttempt, item['attempt_id'])
                item['objects'] += len(selected)
                if 'size_bytes' in item:
                    item['size_bytes'] += sum(obj.size_bytes for obj in selected)
                item['has_versions'] |= any(obj.version_id for obj in selected)
                attempt.expected_objects = item['objects']
                session.execute(insert(m.RestoreObjectResult), [dict(attempt_id=attempt.id, object_id=obj.id) for obj in selected])
            progress['objects_seen'] += len(packet)
            progress['cursor'] = packet[-1]['id']
            _save(session, task, context, progress, worker)
            continue
        if progress['phase'] == 'DIRECT':
            if packet:
                session.execute(update(m.ObjectRecord).where(m.ObjectRecord.id.in_([r['id'] for r in packet]),
                    m.ObjectRecord.wave_id == wave.id, m.ObjectRecord.state == 'WAVE_ASSIGNED')
                    .values(state='RESTORED', restored_at=worker.utcnow()), execution_options={'synchronize_session': False})
                progress['cursor'] = packet[-1]['id']
                _save(session, task, context, progress, worker)
                continue
            _completion_fence(session, task, wave, worker)
            wave.status = 'RESTORED'
            worker.enqueue_available_transfer_objects(session, wave)
            worker.ensure_transfer_task(session, wave, settings)
            progress['phase'] = 'COMPLETE'
            # Receipt, task outcome and next queue admission share one commit.
            session.execute(update(store.preparations).where(store.preparations.c.task_id == task.id)
                .values(progress_json=json.dumps(progress), updated_at=worker.utcnow()))
            worker.succeed(session, task)
            return
        family = next((name for name in FAMILIES if name in progress['families']
                       and progress['families'][name]['phase'] != 'APPLIED'), None)
        if family is None:
            _completion_fence(session, task, wave, worker)
            primary = session.get(m.RestoreAttempt, progress['families'][next(name for name in FAMILIES if name in progress['families'])]['attempt_id'])
            wave.batch_job_id, wave.batch_job_status = primary.job_id, primary.job_status
            wave.manifest_key, wave.manifest_etag, wave.status = primary.manifest_key, primary.manifest_etag, 'RESTORE_REQUESTED'
            progress['phase'] = 'COMPLETE'
            session.execute(update(store.preparations).where(store.preparations.c.task_id == task.id)
                .values(progress_json=json.dumps(progress), updated_at=worker.utcnow()))
            worker.succeed(session, task, 'POLL_RESTORE')
            return
        item = progress['families'][family]
        attempt = session.get(m.RestoreAttempt, item['attempt_id'])
        if item['phase'] == 'PREPARED':
            if wave.planner_mode == 'P0_IMPORT':
                from app.express_import_restore import verify_attempt
                verify_attempt(session, wave, source, item)
            operation = context['operation']
            attempt.manifest_key = f"{operation['control_prefix'].rstrip('/')}/manifests/wave-{wave.id}/attempt-{attempt.id}.csv"
            _check_region_before_cloud(session, source.id)
            try:
                with _manifest(session, attempt, context['source_bucket'], item['has_versions']) as body:
                    _check(session, task, worker)
                    # Building a large manifest can take appreciable time;
                    # check again immediately before starting its upload.
                    _check_region_before_cloud(session, source.id)
                    response = cloud(context)[0].put_object(Bucket=operation['control_bucket'],
                        Key=attempt.manifest_key, Body=body, ContentType='text/csv')
            except (SubmissionHeld, worker.GracefulWorkerShutdown):
                raise
            except Exception as error:
                raise worker.restore_submission_error('manifest upload', error) from error
            attempt.manifest_etag = response['ETag'].strip('"')
            context['requests'][family] = _request(context, family, item, attempt, task, worker)
            item.update(phase='MANIFEST_READY', issue_started=False)
            _save(session, task, context, progress, worker)
            continue
        if item['phase'] == 'MANIFEST_READY':
            _check(session, task, worker)
            _check_region_before_cloud(session, source.id)
            try:
                # Resolve credentials/account before taking the lane lock,
                # including when the process resumed at MANIFEST_READY.
                batch = cloud(context)[1]
            except Exception as error:
                raise worker.restore_submission_error('S3 Batch job creation', error) from error
            _check(session, task, worker)
            _check_region_before_cloud(session, source.id)
            # A pre-upgrade receipt without this marker may already have
            # sent CreateJob. Reconcile it using the exact frozen request.
            if item.get('issue_started') is False:
                from app.express_admission import CAPACITY_HOLD_PREFIX
                if wave.planner_mode == 'P0_IMPORT':
                    from app.express_import_restore import verify_attempt
                    def recheck_owner():
                        _check(session, task, worker)
                        _check_region_before_cloud(session, source.id)
                    def next_head_page():
                        # No paid call yet. Release the preparation lock between
                        # pages, then fence against a concurrent resume or edit.
                        session.commit()
                        session.expire_all()
                        current_context, current_progress = _load(session, task, worker)
                        if current_context != context or current_progress != progress:
                            raise SubmissionHeld('Restore checkpoint changed during P0 revalidation')
                        recheck_owner()
                    verify_attempt(session, wave, source, item, client=cloud(context)[0],
                                   now=worker.utcnow, after_page=next_head_page)
                    recheck_owner()
                if family == 'GLACIER' or wave.planner_mode == 'P0_IMPORT':
                    _check_express_capacity(session, task, wave, settings, item)
                item['issue_started'] = True
                # A previously parked retry is potentially issued from
                # this commit onward, including if its lease is recovered.
                session.execute(update(m.Task).where(m.Task.id == task.id,
                    m.Task.state == 'RUNNING', m.Task.worker_id == worker.WORKER_ID,
                    m.Task.error.startswith(CAPACITY_HOLD_PREFIX, autoescape=True)).values(error=None))
                _save(session, task, context, progress, worker)
                # The durable RUNNING task now fences claims. Do not hold
                # the lane row lock across any provider request.
                _check(session, task, worker)
                _check_region_before_cloud(session, source.id)
            try:
                response = batch.create_job(**context['requests'][family])
            except Exception as error:
                raise worker.restore_submission_error('S3 Batch job creation', error) from error
            attempt.job_id, attempt.job_status = response['JobId'], 'Preparing'
            item.update(phase='AWS_ACCEPTED', accepted_at=worker.utcnow().isoformat())
            if not wave.batch_job_id:
                wave.batch_job_id, wave.batch_job_status = attempt.job_id, attempt.job_status
                wave.manifest_key, wave.manifest_etag = attempt.manifest_key, attempt.manifest_etag
            # A pause/cancel can arrive while CreateJob is in flight. Always
            # retain the accepted job, but do not overwrite that durable hold.
            session.execute(update(m.Wave).where(m.Wave.id==wave.id,
                m.Wave.status.not_in(['PAUSED','SUPERSEDED','COMPLETED','VERIFIED','RESTORE_REAPPROVAL_REQUIRED']))
                .values(status='RESTORE_REQUESTED'), execution_options={'synchronize_session':False})
            session.refresh(wave)
            worker.event(session, 'BATCH_RESTORE_SUBMITTED',
                f'Batch job {attempt.job_id} submitted for {attempt.expected_objects} {family} archive object(s); awaiting per-object acceptance evidence',
                source_id=source.id, wave_id=wave.id)
            _save(session, task, context, progress, worker)
            continue
        if item['phase'] != 'AWS_ACCEPTED':
            raise worker.RestoreSubmissionError('preparation checkpoint', 'unknown family phase; preserved')
        packet = list(session.execute(select(m.RestoreObjectResult.id, m.RestoreObjectResult.object_id)
            .where(m.RestoreObjectResult.attempt_id == attempt.id, m.RestoreObjectResult.id > item['applied_cursor'])
            .order_by(m.RestoreObjectResult.id).limit(PAGE)))
        if not packet:
            item['phase'] = 'APPLIED'
        else:
            changed = session.execute(update(m.ObjectRecord).where(m.ObjectRecord.wave_id == wave.id,
                m.ObjectRecord.id.in_([r.object_id for r in packet]), m.ObjectRecord.state == 'WAVE_ASSIGNED')
                .values(state='RESTORE_REQUESTED', restore_requested_at=datetime.fromisoformat(item['accepted_at']),
                    restore_attempt_id=attempt.id), execution_options={'synchronize_session': False}).rowcount
            if changed != len(packet):
                raise worker.RestoreSubmissionError('accepted-job checkpoint', 'object membership changed; accepted job preserved')
            item['applied_cursor'] = packet[-1].id
        _save(session, task, context, progress, worker)
