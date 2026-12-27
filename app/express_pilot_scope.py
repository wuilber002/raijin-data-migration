"""Read-only inspection of a materialized incremental batch, never authorization."""
import argparse
import hashlib
import json
import re
from contextlib import contextmanager
from dataclasses import dataclass, asdict

from sqlalchemy import func, select, text, true
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Bundle

from app.express_sample_contract import observation_tag
from app.express_preparation import destination_conflict, destination_route_conflict, source_etag

MAX_OBJECTS = 100
SCOPE_FORMAT = 1
SCOPE_STATEMENT_TIMEOUT_MS = 250
SCOPE_LOCK_TIMEOUT_MS = 100


def bound_pilot_reads(session, *, ordered_joins=False):
    """Limit each PostgreSQL pilot query without relaxing tighter local limits."""
    if session.get_bind().dialect.name == 'postgresql':
        session.execute(text("""
            SELECT set_config(name, (CASE WHEN setting::integer = 0 THEN cap
                ELSE least(cap, setting::integer) END)::text || 'ms', true)
            FROM pg_settings
            JOIN (VALUES ('statement_timeout', :statement), ('lock_timeout', :lock)) limits(name, cap)
                USING (name)
            UNION ALL
            SELECT set_config('join_collapse_limit', '1', true) WHERE :ordered_joins
            UNION ALL
            SELECT set_config('jit', 'off', true)
        """), {'statement': SCOPE_STATEMENT_TIMEOUT_MS, 'lock': SCOPE_LOCK_TIMEOUT_MS,
               'ordered_joins': ordered_joins})


@contextmanager
def scoped_read(session):
    # Roll back even on success to restore the caller's timeout settings
    # and release locks acquired only for this read.
    savepoint = session.begin_nested()
    try:
        bound_pilot_reads(session)
        yield
    finally:
        savepoint.rollback()


@dataclass(frozen=True)
class ApprovedBatch:
    """Exactly one batch, configured only in an explicitly approved build."""

    job_id: int
    project_id: int
    source_id: int
    prefix: str
    destination: str
    route: str
    max_objects: int
    max_bytes: int
    expected_fingerprint: str
    expected_candidate: str | None = None

    def matches(self, session, *, propagate_database_error=False, required_run_id=None, required_wave_id=None,
                first_dispatch=False):
        if not self.expected_fingerprint:
            return False
        # A failed scope read must never leak partial claim work or poison
        # the enclosing scheduler transaction on a database error.
        try:
            with scoped_read(session):
                if first_dispatch:
                    return self._matches(session, require_unstarted=True, require_all_multipart=True,
                                         dispatch_artifact=self, required_run_id=required_run_id,
                                         required_wave_id=required_wave_id)
                if required_run_id is None and required_wave_id is None:
                    return self._matches(session)
                return self._matches(session, required_run_id=required_run_id, required_wave_id=required_wave_id)
        except SQLAlchemyError:
            if propagate_database_error:
                raise
            return False
        except (ValueError, TypeError, AttributeError):
            return False

    def _matches(self, session, **extra):
        return inspect_batch(session, **asdict(self), **extra)['scope_matches']

    def matches_item(self, session, item):
        if (item.project_id != self.project_id or item.source_id != self.source_id
                or not self.expected_fingerprint):
            return False
        return self.matches(session, required_wave_id=item.wave_id)


def _unstarted_hold(session, source, wave, object_id, prefix, selection):
    """A new-upload simulation cannot describe a resume or an ongoing copy."""
    from urllib.parse import quote
    from fastapi import HTTPException
    from app import incremental_pipeline as inc, main
    from app.express_preparation import source_hold

    run = session.get(main.DynamicPipelineRun, wave.pipeline_run_id, populate_existing=True)
    if (wave.status != 'RESTORE_SCHEDULED'
            or wave.restore_reapproval_required or wave.active_transfer_workers
            or wave.restore_observed_at or wave.first_restore_available_at or wave.last_restore_available_at
            or wave.batch_job_status or wave.manifest_key or wave.manifest_etag or wave.last_poll_at
            or wave.transfer_observed_started_at or wave.transfer_observed_completed_at
            or not run or run.status != 'SCHEDULED' or run.completed_at is not None
            or run.source_id != source.id):
        return 'NOT_AWAITING_FIRST_DISPATCH'
    obj = session.get(main.ObjectRecord, object_id, populate_existing=True)
    try:
        request = inc.Configuration(incremental=True, prefix_uri=f's3://{source.s3_bucket}/{quote(prefix)}',
            storage_class='STANDARD', pipeline_priority=0, max_bytes=obj.size_bytes, size_unit='TB',
            destination_bucket=source.destination_bucket, destination_prefix=source.destination_prefix)
        inc.validate_route(session, source, request,
                           exact_key=obj.object_key if selection == 'EXACT_KEY' else None)
    except HTTPException:
        return 'ROUTE_OR_SOURCE_UNAVAILABLE'
    if reason := source_hold(session, source, prepared_wave=wave):
        return reason
    if obj.state != main.ObjectState.WAVE_ASSIGNED or inc.prior_copy_evidence(obj):
        return 'PRIOR_COPY_EVIDENCE'
    queue = main.TransferQueueItem
    if session.scalar(select(
            select(main.Task.id).where(main.Task.wave_id == wave.id).exists()
            | select(main.TransferLaneSegment.id).where(main.TransferLaneSegment.wave_id == wave.id).exists()
            | select(queue.id).where((queue.object_id == object_id) | (queue.wave_id == wave.id)).exists()
            | select(main.MultipartCheckpointPart.object_id).where(
                main.MultipartCheckpointPart.object_id == object_id).exists())):
        return 'PRIOR_COPY_EVIDENCE'


def _matches_parameters(values, expected):
    # JSON booleans compare equal to 0/1 in Python, but are not valid IDs or priorities.
    return isinstance(values, dict) and all(
        key in values and type(values[key]) is type(value) and values[key] == value
        for key, value in expected.items())


def inspect_batch(session, *, job_id, project_id, source_id, prefix, destination, route,
                  max_objects, max_bytes, expected_fingerprint=None, required_wave_id=None,
                  required_run_id=None, require_all_multipart=False, expected_candidate=None,
                  require_unstarted=False, dispatch_artifact=None):
    from app import express_priority, incremental_pipeline as inc, main
    from app.real_worker import DIRECT_SHA_LIMIT

    expected = dict(job_id=job_id, project_id=project_id, source_id=source_id,
                    max_objects=max_objects, max_bytes=max_bytes)
    if (any(type(value) is not int or not 1 <= value < 2**63 for value in expected.values())
            or max_objects > MAX_OBJECTS or not prefix.strip('/')
            or (not prefix.endswith('/') and (
                '/' in prefix or expected_candidate is None or max_objects != 1 or not prefix.strip()))
            or prefix.startswith('/') or not destination):
        raise ValueError('Invalid inspection scope or limits')
    if expected_fingerprint is not None and not re.fullmatch(r'[0-9a-f]{64}', expected_fingerprint):
        raise ValueError('Invalid scope fingerprint')
    if expected_candidate is not None and not re.fullmatch(r'[0-9a-f]{64}', expected_candidate):
        raise ValueError('Invalid candidate fingerprint')

    def result(reason, **values):
        return dict(expected, scope_matches=reason == 'MATCH', reason=reason,
                    pilot_authorized=False, **values)

    if require_unstarted:
        from app import maintenance
        if not expected_candidate or not expected_fingerprint or max_objects != 1:
            raise ValueError('Both original fingerprints and a singleton scope are required')
        if dispatch_artifact is not None:
            from app.express_dispatch_control import artifact
            if dispatch_artifact != artifact(session) or dispatch_artifact != ApprovedBatch(
                    **expected, prefix=prefix, destination=destination, route=route,
                    expected_fingerprint=expected_fingerprint, expected_candidate=expected_candidate):
                return result('NOT_APPROVED_ARTIFACT')
        elif not express_priority.observer_build():
            return result('NOT_OBSERVER_BUILD')
        if session.scalar(select(maintenance.control.c.active).where(maintenance.control.c.id == 1)) is not False:
            return result('MAINTENANCE_OR_UNKNOWN')

    config = main.WaveCreationConfiguration
    job_model, source_model = main.DiscoveryJob, main.Source
    batch = session.execute(select(inc.batches.c.state, inc.batches.c.revision, config, source_model, job_model,
                                   inc.batches.c.request_id, inc.batches.c.excluded_count, inc.batches.c.cursor)
        .join(config, config.id == inc.batches.c.configuration_id)
        .outerjoin(source_model, source_model.id == config.source_id)
        .outerjoin(job_model, job_model.id == inc.batches.c.job_id)
        .where(inc.batches.c.job_id == job_id).execution_options(populate_existing=True)).one_or_none()
    if not batch:
        return result('BATCH_NOT_FOUND')
    state, revision, parent, source, job, request_id, excluded, cursor = batch
    if not source or source.archived_at or parent.source_id != source_id or parent.mode != inc.MODE:
        return result('SOURCE_SCOPE_MISMATCH')
    try:
        params = json.loads(parent.parameters_json)
    except (ValueError, TypeError, RecursionError):
        return result('CONFIGURATION_SCOPE_MISMATCH')
    scope = dict(approved_project=project_id, approved_prefix=prefix, approved_bucket=source.s3_bucket,
                 approved_connection=source.aws_connection_id, approved_region=source.aws_connection_region_id,
                 approved_destination=destination, approved_route=route, storage_class='STANDARD',
                 incremental=True, pipeline_priority=0)
    if (parent.revision != revision or source.migration_project_id != project_id
            or source.destination_bucket != destination or source.destination_prefix != route
            or not main.source_key_in_scope(source, prefix)
            or not _matches_parameters(params, scope)):
        return result('CONFIGURATION_SCOPE_MISMATCH')
    selection = params.get('selection', 'PREFIX')
    if (selection not in ('PREFIX', 'EXACT_KEY') or (selection == 'EXACT_KEY' and expected_candidate is None)
            or (selection == 'PREFIX' and not prefix.endswith('/'))):
        return result('FIRST_FILE_REQUEST_MISMATCH')
    if destination_route_conflict(session, source):
        return result('DESTINATION_CONFLICT')
    if (state != 'ADMITTED' or not job or job.state != 'SUCCEEDED'
            or job.source_id != source_id or job.mode != inc.JOB_MODE or job.checkpoint_prefix != prefix):
        return result('BATCH_NOT_FINALIZED')
    if expected_candidate is not None and (request_id != expected_candidate or max_objects != 1
            or excluded != 0 or cursor is not None or job.checkpoint_pages_completed != 1
            or job.checkpoint_objects_observed != 1 or job.checkpoint_bytes_observed != max_bytes):
        return result('FIRST_FILE_REQUEST_MISMATCH')

    # Outer joins preserve broken links: losing one of several runs must
    # invalidate the entire batch, not silently reduce the approved scope.
    link, owner, run = inc.batch_runs.c, inc.run_owners.c, main.DynamicPipelineRun
    runs = session.execute(select(link.run_id, link.priority, owner.configuration_id,
            run.source_id, run.planner_version, run.selection_prefix, run.selection_storage_class,
            express_priority.active_run(run).label('active_run'),
            config.id.label('child_id'), config.source_id.label('child_source'), config.mode,
            config.revision, func.substr(config.parameters_json, 1, 32769).label('parameters'))
        .select_from(inc.batch_runs)
        .outerjoin(inc.run_owners, owner.run_id == link.run_id)
        .outerjoin(run, run.id == link.run_id)
        .outerjoin(config, config.pipeline_run_id == link.run_id)
        .where(link.job_id == job_id).limit(max_objects + 1)).all()
    if not runs or len(runs) > max_objects:
        return result('RUN_MEMBERSHIP_UNVERIFIED')
    expected_child = dict(scope, parent_configuration_id=parent.id, parent_revision=revision,
                          incremental_job_id=job_id, prefix=prefix)
    children = {}
    active_runs = set()
    for row in runs:
        if (row.priority != 0 or row.configuration_id != parent.id or row.source_id != source_id
                or row.planner_version != main.IMPORT_PIPELINE_PLANNER_VERSION
                or row.selection_prefix != prefix or row.selection_storage_class != 'STANDARD'
                or row.child_source != source_id or row.mode != inc.CHILD_MODE
                or not row.parameters or len(row.parameters) > 32768):
            return result('RUN_MEMBERSHIP_UNVERIFIED')
        try:
            child = json.loads(row.parameters)
        except (ValueError, RecursionError):
            return result('RUN_MEMBERSHIP_UNVERIFIED')
        if not _matches_parameters(child, expected_child) or child.get('selection', 'PREFIX') != selection:
            return result('RUN_MEMBERSHIP_UNVERIFIED')
        children[row.run_id] = (row.child_id, row.revision)
        if row.active_run:
            active_runs.add(row.run_id)
    if required_run_id is not None and required_run_id not in active_runs:
        return result('RUN_MEMBERSHIP_UNVERIFIED')
    membership = main.ImportPipelineItem
    obj = main.ObjectRecord
    # Read the persisted values directly. A scope check must neither trust
    # cached ORM instances nor repopulate the worker's checkpoint objects.
    fields = (obj.id, obj.source_id, obj.object_key, obj.destination_object_key,
        obj.version_id, obj.etag, obj.last_modified, obj.size_bytes, obj.wave_id, obj.is_current_revision,
        obj.storage_class, obj.archive_status, obj.restore_attempt_id, obj.restore_requested_at,
        obj.restore_expires_at)
    target, condition = obj, obj.id == membership.object_id
    if session.get_bind().dialect.name == 'postgresql':
        # Avoid a full inventory hash join when statistics change during copying.
        # Keep missing links visible and probe one primary key per bounded member.
        target = select(*fields).where(condition).correlate(membership).limit(1).lateral()
        condition, fields = true(), tuple(target.c)
    rows = session.execute(select(membership.pipeline_run_id, membership.wave_id, Bundle('member', *fields))
        .select_from(membership).outerjoin(target, condition)
        .where(membership.pipeline_run_id.in_(children))
        .limit(max_objects + 1)).all()
    if len(rows) > max_objects:
        return result('OBJECT_LIMIT_EXCEEDED')
    if (not rows or {row[0] for row in rows} != children.keys()
            or any(row[2].id is None for row in rows)
            or len({row[2].id for row in rows}) != len(rows)):
        return result('OBJECT_MEMBERSHIP_UNVERIFIED')
    listing = select(inc.items.c.object_key, inc.items.c.etag, inc.items.c.last_modified,
        inc.items.c.size_bytes, inc.items.c.storage_class, inc.items.c.state).where(inc.items.c.job_id == job_id)
    if expected_candidate is None:
        listing = listing.where(inc.items.c.state.in_(('NEW', 'AVAILABLE')))
    else:
        # Singleton only. Recheck at materialization, dispatch and the SDK boundary.
        member = rows[0][2]
        listing = listing.add_columns(destination_conflict(source_id, member.object_key,
            member.destination_object_key).label('destination_conflict'))
    staged = session.execute(listing.limit(max_objects + 1)).all()
    if expected_candidate is not None and staged and staged[0].destination_conflict:
        return result('DESTINATION_CONFLICT')
    if len(staged) > max_objects:
        return result('OBJECT_LIMIT_EXCEEDED')
    listed = {row.object_key: row for row in staged}
    if len(listed) != len(rows):
        return result('OBJECT_MEMBERSHIP_UNVERIFIED')
    for _, _, obj in rows:
        item = listed.get(obj.object_key)
        if (not item or item.state not in ('NEW', 'AVAILABLE') or not obj.etag or not obj.last_modified
                or not item.etag or source_etag(obj.etag) != item.etag or obj.size_bytes != item.size_bytes
                or main.utc_timestamp(obj.last_modified) != main.utc_timestamp(item.last_modified)
                or item.storage_class != 'STANDARD'):
            return result('LISTING_IDENTITY_MISMATCH')
    if any(type(obj.size_bytes) is not int or obj.size_bytes < 0 for _, _, obj in rows):
        return result('OBJECT_SIZE_UNVERIFIED')
    volume = sum(obj.size_bytes for _, _, obj in rows)
    if volume > max_bytes:
        return result('BYTE_LIMIT_EXCEEDED', objects=len(rows), bytes=volume)
    if any(wave_id is None for _, wave_id, _ in rows):
        return result('WAVE_MEMBERSHIP_UNVERIFIED')
    wave_ids = {row[1] for row in rows}
    if required_wave_id is not None and required_wave_id not in wave_ids:
        return result('WAVE_MEMBERSHIP_UNVERIFIED')
    wave_model, policy = main.Wave, express_priority.policies
    # Even a cancelled task can predate the first persisted AWS receipt.
    # PREPARE_STANDARD is the legitimate no-restore handoff.
    attempt = select(main.RestoreAttempt.id).where(main.RestoreAttempt.wave_id == wave_model.id).exists()
    restore_task = select(main.Task.id).where(main.Task.wave_id == wave_model.id,
        main.Task.kind.in_(('SUBMIT_BATCH_RESTORE', 'POLL_RESTORE'))).exists()
    # Check the exact set in one bounded, uncorrelated probe alongside the waves.
    actual = select(main.ObjectRecord.id).where(
        main.ObjectRecord.wave_id.in_(wave_ids)).limit(max_objects + 1).subquery()
    expected_ids = [row[2].id for row in rows]
    exact = select((func.count() == len(expected_ids)) &
        (func.count().filter(actual.c.id.in_(expected_ids)) == len(expected_ids))).select_from(actual)
    wave_rows = session.execute(select(wave_model, *policy.c, (attempt | restore_task).label('has_restore'),
                                       exact.scalar_subquery().label('exact_objects'))
        .outerjoin(policy, policy.c.wave_id == wave_model.id)
        .where(wave_model.pipeline_run_id.in_(children)).limit(max_objects + 1)
        .execution_options(populate_existing=True)).all()
    waves = {row[0].id: row[0] for row in wave_rows}
    # Keep read-only identity checks independent of mutable execution state.
    # A worker using this approval must also have a live parent run.
    if required_wave_id is not None and (required_wave_id not in waves
            or waves[required_wave_id].pipeline_run_id not in active_runs):
        return result('RUN_MEMBERSHIP_UNVERIFIED')
    if required_wave_id is not None and waves[required_wave_id].restore_reapproval_required is not False:
        return result('WAVE_RESTORE_OR_MEMBERSHIP_UNVERIFIED')
    if (set(waves) != wave_ids or any(not row.exact_objects for row in wave_rows)
            or any(row[0].batch_job_id is not None or row.has_restore for row in wave_rows)
            or any(obj.restore_attempt_id is not None for _, _, obj in rows)):
        return result('WAVE_RESTORE_OR_MEMBERSHIP_UNVERIFIED')
    policies = {row.wave_id: row for row in wave_rows if row.wave_id is not None}
    for run_id, wave_id, obj in rows:
        wave, frozen = waves[wave_id], policies.get(wave_id)
        if (not frozen or wave.source_id != source_id or wave.pipeline_run_id != run_id
                or wave.creation_configuration_id != frozen.configuration_id
                or children[run_id] != (frozen.configuration_id, frozen.revision)
                or frozen.pipeline_run_id != run_id or frozen.prefix != prefix
                or not express_priority.eligible(frozen, source, obj)):
            return result('OBJECT_SCOPE_MISMATCH')
    # Canonical order and timestamp representation make repeated inspections
    # comparable without disclosing object keys or relying on a mutable status.
    # The fingerprint identifies a snapshot; it is not proof of authorization.
    identity = [
        SCOPE_FORMAT, job_id, project_id, source_id, parent.id, revision, max_objects, max_bytes,
        prefix, destination, route, source.s3_bucket, source.aws_region,
        source.aws_connection_id, source.aws_connection_region_id, source.aws_endpoint_snapshot_json,
        sorted([run_id, wave_id, policies[wave_id].configuration_id, policies[wave_id].revision,
                obj.id, obj.object_key, obj.destination_object_key, obj.version_id, obj.etag,
                obj.size_bytes, main.utc_timestamp(obj.last_modified).isoformat()]
               for run_id, wave_id, obj in rows),
    ]
    if expected_candidate is not None:
        from app.express_preparation import FirstBatch
        item = staged[0]
        if not prefix.endswith('/') and prefix != item.object_key:
            return result('FIRST_FILE_IDENTITY_MISMATCH')
        candidate = FirstBatch(project_id=project_id, source_id=source_id, bucket=source.s3_bucket,
            region=source.aws_region, connection_id=source.aws_connection_id,
            region_id=source.aws_connection_region_id, endpoint=source.aws_endpoint_snapshot_json,
            destination=destination, route=route, prefix=prefix, key=item.object_key, size=item.size_bytes,
            etag=item.etag, modified=main.utc_timestamp(item.last_modified), selection=selection)
        if candidate.request_id != expected_candidate or volume != max_bytes:
            return result('FIRST_FILE_IDENTITY_MISMATCH')
        # A generic inspection must never reproduce a first-file approval.
        identity.append(['FirstBatch', expected_candidate])
    fingerprint = hashlib.sha256(json.dumps(identity, ensure_ascii=True, allow_nan=False,
                                            separators=(',', ':')).encode('ascii')).hexdigest()
    if expected_fingerprint is not None and expected_fingerprint != fingerprint:
        return result('SCOPE_FINGERPRINT_MISMATCH')
    if require_unstarted:
        _, wave_id, member = rows[0]
        if reason := _unstarted_hold(session, source, waves[wave_id], member.id, prefix, selection):
            return result(reason)
    small = [obj.size_bytes for _, _, obj in rows if obj.size_bytes <= DIRECT_SHA_LIMIT]
    if small and require_all_multipart:
        return result('MULTIPART_MINIMUM_NOT_MET', objects=len(rows), bytes=volume, waves=len(policies),
                      direct_copy_limit_bytes=DIRECT_SHA_LIMIT, below_multipart_objects=len(small),
                      below_multipart_bytes=sum(small), all_objects_multipart=False)
    return result('MATCH', objects=len(rows), bytes=volume, waves=len(policies),
                  **(dict(unstarted_checked=True, preparation_authorized=False) if require_unstarted else {}),
                  scope_format=SCOPE_FORMAT, scope_fingerprint=fingerprint,
                  first_file_checked=expected_candidate is not None,
                  **({'observation_tag': observation_tag(expected_candidate, volume)}
                     if expected_candidate is not None else {}),
                  direct_copy_limit_bytes=DIRECT_SHA_LIMIT, below_multipart_objects=len(small),
                  below_multipart_bytes=sum(small), all_objects_multipart=not small)


def run():
    from app import main
    from app.runtime_context import RAIJIN_BUILD_REVISION, boot_identity

    parser = argparse.ArgumentParser(description=__doc__)
    for key in ('job-id', 'project-id', 'source-id', 'max-objects', 'max-bytes'):
        parser.add_argument('--' + key, type=int, required=True)
    for key in ('prefix', 'destination', 'route'):
        parser.add_argument('--' + key, required=True)
    parser.add_argument('--expected-fingerprint',
                        help='Check against a prior scope inspection of the exact candidate batch.')
    parser.add_argument('--expected-candidate',
                        help='Bind a one-file inspection to the fingerprint from express_first_file.')
    parser.add_argument('--require-all-multipart', action='store_true',
                        help='Fail if any object is too small for the scoped Express pilot.')
    parser.add_argument('--require-unstarted', action='store_true',
                        help='Recheck a frozen first file before observing a new upload, with both approvals off.')
    args = parser.parse_args()
    try:
        with main.SessionLocal() as session:
            session.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
            session.execute(text("SET LOCAL statement_timeout = '3s'"))
            session.execute(text("SET LOCAL lock_timeout = '250ms'"))
            if args.require_unstarted:
                bound_pilot_reads(session)
            captured_at = session.scalar(text('SELECT statement_timestamp()'))
            report = inspect_batch(session, **vars(args))
            report.update(build_revision=RAIJIN_BUILD_REVISION, boot_id=boot_identity(),
                          captured_at=main.utc_timestamp(captured_at).isoformat())
        print(json.dumps(report))
        return 0 if report['scope_matches'] else 1
    except (OSError, ValueError, TypeError, AttributeError, SQLAlchemyError):
        parser.exit(2, 'Scope inspection unavailable; no batch authorization was issued.\n')


if __name__ == '__main__':
    raise SystemExit(run())
