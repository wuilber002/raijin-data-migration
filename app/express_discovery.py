"""Opt-in, configuration-bound discovery. Never advance a source-wide generation."""
from datetime import datetime, timedelta, timezone
from typing import Literal
import json
import re
import time
from sqlalchemy.exc import DBAPIError
from app.schedule_engine import DiscoverySchedule

from pydantic import BaseModel, ConfigDict, Field, StrictBool, model_validator
from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Integer, MetaData,
                        String, Table, Text, select)

MODE = 'P0_RECURRING'
metadata = MetaData()
schedules = Table('express_discovery_schedules', metadata,
    Column('run_id', BigInteger, primary_key=True),
    Column('source_id', BigInteger, nullable=False),
    Column('scope', String(64), nullable=False),
    Column('policy', Text, nullable=False),
    Column('enabled', Boolean, nullable=False),
    Column('next_at', DateTime(timezone=True), nullable=False, index=True),
    Column('job_id', BigInteger, unique=True),
    Column('reason', String(64)))
cycles = Table('express_discovery_cycles', metadata,
    Column('job_id', BigInteger, primary_key=True),
    Column('run_id', BigInteger, nullable=False, index=True),
    Column('position', Integer, nullable=False),
    Column('isolated', Boolean),
    Column('cursor', Text))


class Schedule(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    cron: str | None = Field(default=None, max_length=160)
    zone: Literal['America/Sao_Paulo', 'UTC'] = 'America/Sao_Paulo'
    authorize_future_restores: StrictBool
    # Existing rolling intervals are elapsed time, not fixed wall-clock hours.
    interval_hours: Literal[6, 12, 24] | None = None

    @model_validator(mode='before')
    @classmethod
    def upgrade_calendar(cls, data):
        if not isinstance(data, dict) or 'cron' in data:
            return data
        data = dict(data)
        clock = data.pop('at', None)
        days = data.pop('weekdays', [])
        if (not isinstance(days, list) or len(days) > 7
                or any(type(day) is not int or day not in range(7) for day in days)):
            raise ValueError('Invalid weekdays')
        if clock is None and not days:
            data.setdefault('interval_hours', 24)
        elif (isinstance(clock, str) and re.fullmatch(r'([01][0-9]|2[0-3]):[0-5][0-9]', clock)
              and 'interval_hours' in data and data.pop('interval_hours') is None):
            hour, minute = map(int, clock.split(':'))
            weekdays = ','.join(str((day+1)%7) for day in days) or '*'
            data['cron'] = f'{minute} {hour} * * {weekdays}'
        else:
            raise ValueError('Invalid legacy schedule')
        return data

    @model_validator(mode='after')
    def validate_policy(self):
        if not self.authorize_future_restores or (self.cron is None) == (self.interval_hours is None):
            raise ValueError('Invalid discovery schedule or missing authorization')
        if self.cron is not None:
            DiscoverySchedule(self.cron, self.zone).next(datetime.now(timezone.utc))
        return self

    def following(self, now: datetime, *, dispatched=False):
        if self.interval_hours:
            return now + timedelta(hours=self.interval_hours)
        engine = DiscoverySchedule(self.cron, self.zone)
        due = engine.next(now)
        # A controller poll a few seconds late must not halve a six-hour cadence.
        return max(due, now + timedelta(hours=6)) if dispatched else due


def register(db, source, run, policy):
    from app import main as m
    db.execute(schedules.insert().values(run_id=run.id, source_id=source.id,
        scope=m.express_import.dynamic_scope(source, run), policy=policy.model_dump_json(),
        enabled=True, next_at=policy.following(m.utcnow())))


def authorized(db, source, schedule):
    from app import main as m
    p = m.express_import
    run = db.get(m.DynamicPipelineRun, schedule.run_id, populate_existing=True)
    approval = db.execute(select(p.approvals).where(p.approvals.c.run_id == schedule.run_id)).first()
    cfg = m.wave_configurations.configuration_for_run(db, run) if run else None
    if (not schedule.enabled or not cfg or cfg.mode != 'dynamic' or not approval or approval.revoked_at
            or cfg.id != approval.configuration_id or cfg.revision != approval.revision
            or source.id != schedule.source_id or source.id != run.source_id or source.id != approval.source_id
            or run.planner_version != p.PLANNER or not run.scheduled_restores
            or run.status not in ('COMPLETED', 'SCHEDULED', 'IN_PROGRESS')
            or schedule.scope != approval.scope or schedule.scope != p.dynamic_scope(source, run)):
        raise ValueError('P0_SELECTION_CHANGED')
    if (source.archived_at or source.status in ('PAUSED', 'DISCOVERING', 'DISCOVERY_QUEUED')
            or source.migration_project and (source.migration_project.archived_at or source.migration_project.status == 'PAUSED')
            or m.continuous_transfer_drain_requested(db, source.id)
            or m.aws_auth_blocker.is_blocked(db, source)):
        raise RuntimeError('P0_IMPORT_HELD')
    m.require_source_region_alignment(source)
    m.require_non_overlapping_source_scope(db, source)
    sel = m.pipeline_prefixes.selection(db, run)
    ext = sel if isinstance(sel, m.pipeline_prefixes.Extensions) else None
    prefixes = (ext.prefixes if ext else sel) or m.source_prefix_values(source)
    if not prefixes or isinstance(prefixes, str) or not all(m.source_key_in_scope(source, k) for k in prefixes):
        raise ValueError('P0_SELECTION_CHANGED')
    return run, prefixes, ext


def recover_checkpoint(db, now):
    """One legacy retry only for the current, partially committed S3 cycle."""
    from app import main as m
    s, c, j = schedules.c, cycles.c, m.DiscoveryJob
    candidate = (select(schedules).join(cycles, (c.job_id == s.job_id) & (c.run_id == s.run_id))
        .join(j, (j.id == s.job_id) & (j.source_id == s.source_id))
        .where(s.enabled, j.mode == MODE, j.state == 'FAILED', j.is_rediscovery,
               j.error == 'OperationalError (e3q8)', j.lease_expires_at.is_(None),
               j.completed_at.is_not(None), j.checkpoint_pages_completed > 0,
               j.checkpoint_recorded_at <= j.completed_at, c.position >= 0,
               c.cursor.is_not(None), c.cursor != ''))
    for row in db.execute(candidate.order_by(s.job_id).limit(8)).all():
        try:
            with db.begin_nested():
                source = m.wave_configurations.lock_source(db, row.source_id)
                rule = db.execute(candidate.where(s.job_id == row.job_id, s.run_id == row.run_id)
                                  .with_for_update()).first()
                if not rule:
                    continue
                m.lock_inventory_writer(db, source)
                run, prefixes, _ = authorized(db, source, rule)
                Schedule.model_validate_json(rule.policy)
                job = db.get(j, rule.job_id, populate_existing=True)
                position = db.scalar(select(c.position).where(c.job_id == job.id))
                if position >= len(prefixes) or prefixes[position] != job.checkpoint_prefix:
                    continue
                # Generic e3q8 is not proof of a lock timeout. Require the
                # audited last page of this attempt and no later writer.
                if db.scalar(select(j.id).where(j.source_id == source.id, j.id > job.id).limit(1)):
                    continue
                raw = db.scalar(select(m.Event.message).where(m.Event.source_id == source.id,
                    m.Event.kind == 'P0_DISCOVERY_TIMING', m.Event.created_at <= job.completed_at)
                    .order_by(m.Event.id.desc()).limit(1))
                evidence = json.loads(raw or '{}')
                if not isinstance(evidence, dict) or (evidence.get('job_id'), evidence.get('attempt'),
                        evidence.get('page')) != (job.id, job.attempts, job.checkpoint_pages_completed):
                    continue
                job.state, job.available_at = 'READY', now
                job.worker_id = job.completed_at = job.error = None
                m.record_event(db, 'P0_DISCOVERY_RECOVERED',
                    f'Discovery #{job.id} resumed after page {job.checkpoint_pages_completed}',
                    source_id=source.id)
                return True
        except (m.HTTPException, RuntimeError, ValueError):
            continue
    return False


def recover_misrouted(db, now):
    """Retry only a never-started cycle rejected by the old Kō dispatcher."""
    from app import main as m, express_revisions
    from app.discovery_dispatch import INELIGIBLE
    s, c, j = schedules.c, cycles.c, m.DiscoveryJob
    candidate = (select(schedules).join(cycles, (c.job_id == s.job_id) & (c.run_id == s.run_id))
        .join(j, (j.id == s.job_id) & (j.source_id == s.source_id))
        .where(s.enabled, s.next_at > now, j.mode == MODE, j.state == 'FAILED',
               j.error == INELIGIBLE, j.attempts == 1, j.completed_at.is_not(None),
               j.lease_expires_at.is_(None), j.is_rediscovery, c.position == 0, c.cursor.is_(None),
               j.checkpoint_pages_completed == 0, j.checkpoint_objects_observed == 0,
               j.checkpoint_bytes_observed == 0, j.checkpoint_recorded_at.is_(None),
               j.objects_new == 0, j.objects_changed == 0, j.objects_updated == 0))
    for row in db.execute(candidate.order_by(s.job_id).limit(8)).all():
        try:
            with db.begin_nested():
                source = m.wave_configurations.lock_source(db, row.source_id)
                rule = db.execute(candidate.where(s.job_id == row.job_id, s.run_id == row.run_id)
                                  .with_for_update()).first()
                if not rule or express_revisions.pending(db, row.run_id):
                    continue
                m.lock_inventory_writer(db, source)
                run, prefixes, _ = authorized(db, source, rule)
                Schedule.model_validate_json(rule.policy)
                job = db.get(j, rule.job_id, populate_existing=True)
                if job.checkpoint_prefix != prefixes[0]:
                    continue
                # Keep the job ID, attempts and cron. Start the six-hour
                # interval at the real claim, not the rejected dispatch.
                job.state, job.available_at = 'READY', now
                job.worker_id = job.processing_started_at = job.completed_at = job.error = None
                m.record_event(db, 'P0_DISCOVERY_RECOVERED',
                    f'P0 #{run.id}: retry discovery #{job.id} after incorrect full-scan eligibility check',
                    source_id=source.id)
                return
        except (m.HTTPException, RuntimeError, ValueError):
            continue


def tick(db, now):
    from app import main as m
    if recover_checkpoint(db, now):
        return
    s = schedules.c
    due = db.execute(select(schedules).where(s.enabled, s.next_at <= now)
                     .order_by(s.next_at, s.run_id).limit(1)).first()
    if not due:
        return recover_misrouted(db, now)
    source = m.wave_configurations.lock_source(db, due.source_id)
    rule = db.execute(select(schedules).where(s.run_id == due.run_id, s.enabled,
        s.next_at <= now).with_for_update()).first()
    if not rule:
        return
    update = schedules.update().where(s.run_id == rule.run_id)
    isolated = True
    from app import express_revisions
    if express_revisions.pending(db, rule.run_id) and not incomplete(db, rule.run_id):
        db.execute(update.values(next_at=now + timedelta(minutes=5), reason='P0_IMPORT_HELD'))
        return
    try:
        m.lock_inventory_writer(db, source)
        run, prefixes, _ = authorized(db, source, rule)
        policy = Schedule.model_validate_json(rule.policy)
        if rule.job_id:
            previous = db.get(m.DiscoveryJob, rule.job_id)
            if previous:
                # A replacement scan must inherit any unmarked, pre-upgrade
                # delta until the replacement itself completes.
                if previous.state != 'SUCCEEDED':
                    previous_cycle = db.execute(select(cycles).where(
                        cycles.c.job_id == previous.id, cycles.c.run_id == rule.run_id)).first()
                    isolated = bool(previous_cycle and is_isolated(previous_cycle, previous))
                started = previous.processing_started_at or previous.created_at
                if started.tzinfo is None:
                    started = started.replace(tzinfo=timezone.utc)
                earliest = started + timedelta(hours=6)
                if now < earliest:
                    db.execute(update.values(next_at=earliest, reason='P0_IMPORT_HELD'))
                    return
    except (m.HTTPException, RuntimeError, ValueError) as exc:
        db.execute(update.values(next_at=now + timedelta(minutes=5),
            reason='P0_SELECTION_CHANGED' if isinstance(exc, ValueError) else 'P0_IMPORT_HELD'))
        return
    # Reserve the selection against ordinary packing before publishing page one.
    # Only rows touched by this cycle wait for the final checkpoint.
    if run.status == 'COMPLETED':
        run.status, run.completed_at, run.generation_completed_at = 'SCHEDULED', None, None
    job = m.DiscoveryJob(source_id=source.id, mode=MODE, checkpoint_prefix=prefixes[0],
                         is_rediscovery=True, justification=f'P0 #{run.id}')
    db.add(job)
    db.flush()
    db.execute(cycles.insert().values(job_id=job.id, run_id=run.id, position=0, isolated=isolated))
    db.execute(update.values(job_id=job.id, policy=policy.model_dump_json(),
        next_at=policy.following(now, dispatched=True), reason=None))
    m.record_event(db, 'P0_DISCOVERY_SCHEDULED', f'P0 #{run.id}: discovery #{job.id}', source_id=source.id)


def published(obj):
    """The successful final checkpoint publishes a delta without a mass UPDATE."""
    from app.main import DiscoveryJob as job
    return obj.publication_job_id.is_(None) | select(job.id).where(
        job.id == obj.publication_job_id, job.source_id == obj.source_id,
        job.mode == MODE, job.state == 'SUCCEEDED').correlate_except(job).exists()


def is_isolated(cycle, job):
    if cycle.isolated is not None:
        return cycle.isolated
    return not (job.objects_new or job.objects_updated or job.objects_changed)


def planning_cycle(db, run, source, trace):
    from app import main as m
    from app.express_import_authority import persistent_standard
    rule = db.execute(select(schedules).where(schedules.c.run_id == run.id)).first()
    if not rule or not rule.job_id:
        return None
    job = db.get(m.DiscoveryJob, rule.job_id, populate_existing=True)
    cycle = db.execute(select(cycles).where(cycles.c.job_id == rule.job_id,
                                           cycles.c.run_id == run.id)).first()
    if not job or not cycle or job.source_id != source.id or job.mode != MODE:
        return 'P0_DISCOVERY_MISMATCH'
    trace.update(discovery_job_id=job.id, discovery_state=job.state,
                 discovery_pages=job.checkpoint_pages_completed)
    if job.state == 'SUCCEEDED':
        return None
    if not persistent_standard(db, source, run.id):
        return 'P0_DISCOVERY_MISMATCH'
    if not is_isolated(cycle, job):
        return 'P0_DISCOVERY_LEGACY'
    if job.state not in ('READY', 'RUNNING'):
        return 'P0_DISCOVERY_INTERRUPTED'
    return 'P0_DISCOVERY_PENDING'


def incomplete(db, run_id):
    from app import main as m
    return db.scalar(select(schedules.c.run_id).join(m.DiscoveryJob,
        m.DiscoveryJob.id == schedules.c.job_id).where(schedules.c.run_id == run_id,
        m.DiscoveryJob.state != 'SUCCEEDED')) is not None


def _owned(db, identity):
    from app import main as m, real_worker as w
    key, attempt, owner, lease = identity
    j = m.DiscoveryJob
    job = db.scalar(select(j).where(j.id == key, j.mode == MODE, j.state == 'RUNNING',
        j.worker_id == owner, j.attempts == attempt, j.lease_expires_at == lease,
        j.lease_expires_at > m.utcnow()).with_for_update().execution_options(populate_existing=True))
    if not job or owner != w.WORKER_ID:
        raise w.DiscoveryJobCancelled()
    return job


def _snapshot(db, identity, source_id):
    from app import main as m, real_worker as w
    source = m.wave_configurations.lock_source(db, source_id)
    job = _owned(db, identity)
    w.ensure_discovery_job_active(db, job, lock=True)
    rule = db.execute(select(schedules).where(schedules.c.job_id == job.id)).one()
    Schedule.model_validate_json(rule.policy)
    cycle = db.execute(select(cycles).where(cycles.c.job_id == job.id, cycles.c.run_id == rule.run_id)).one()
    run, prefixes, ext = authorized(db, source, rule)
    if job.source_id != source.id or prefixes[cycle.position] != job.checkpoint_prefix:
        raise ValueError('P0_SELECTION_CHANGED')
    return source, job, cycle, run, prefixes, ext


PAGE_LIMIT = 100
TURN_SECONDS = 60


def _profile(source):
    from app import aws_auth_blocker
    return (source.aws_region, source.s3_bucket,
            aws_auth_blocker.configuration_fingerprint(source) if source.aws_connection else None)


def _contention(error):
    code = getattr(error.orig, 'sqlstate', None) or getattr(error.orig, 'pgcode', None)
    return code in ('55P03', '40001', '40P01')


def _defer_checkpoint(db, identity, source_id):
    from app import main as m
    _, job, *_ = _snapshot(db, identity, source_id)
    job.state, job.available_at = 'READY', m.utcnow() + timedelta(seconds=10)
    job.worker_id = job.lease_expires_at = None
    m.record_event(db, 'P0_DISCOVERY_CHECKPOINT_DEFERRED',
        f'Discovery #{job.id}: lock contention after page {job.checkpoint_pages_completed}',
        source_id=source_id)
    db.commit()


def process(db, settings, job):
    from app import main as m, real_worker as w, incremental_pipeline
    identity = job._incremental_claim
    source_id = job.source_id
    started = time.monotonic()
    s3 = profile = None
    try:
        for index in range(PAGE_LIMIT):
            begin = time.monotonic()
            db.expire_all()
            source, job, cycle, run, prefixes, ext = _snapshot(db, identity, source_id)
            request = dict(Bucket=source.s3_bucket, Prefix=job.checkpoint_prefix, MaxKeys=w.DISCOVERY_MAX_KEYS)
            if cycle.cursor:
                request['ContinuationToken'] = cycle.cursor
            auth_ms = None
            if profile != _profile(source):
                profile = _profile(source)
                auth_start = time.monotonic()
                s3, _, _ = w.aws_clients(settings, source.aws_region, source, _request_config=w.DISCOVERY_REQUEST_CONFIG)
                auth_ms = round((time.monotonic() - auth_start) * 1000)
            db.rollback()
            listing = time.monotonic()
            page = s3.list_objects_v2(**request)
            list_ms = round((time.monotonic() - listing) * 1000)
            for retry in range(4):
                try:
                    rows, token = incremental_pipeline._page(page, identity[0], request['Prefix'], cycle.cursor)
                    source, job, current, run, prefixes, ext = _snapshot(db, identity, source_id)
                    if profile != _profile(source):
                        raise ValueError('P0_SELECTION_CHANGED')
                    if current != cycle:
                        raise w.DiscoveryJobCancelled()
                    selected = []
                    for row in rows:
                        key = row['object_key']
                        if row['state'] == 'FOLDER_MARKER' or (ext and not (
                                key if ext.sensitive else key.lower()).endswith(ext.patterns)):
                            continue
                        row.pop('job_id')
                        row.update(source_id=source_id, state=m.ObjectState.DISCOVERED)
                        selected.append(row)
                    isolated = is_isolated(cycle, job)
                    if selected:
                        m.merge_discovery_rows(db, source, selected, job)
                    now = m.utcnow()
                    job.checkpoint_pages_completed += 1
                    job.checkpoint_objects_observed += len(rows)
                    job.checkpoint_bytes_observed += sum(r['size_bytes'] for r in rows)
                    job.checkpoint_recorded_at = now
                    pos = cycle.position + int(not token)
                    db.execute(cycles.update().where(cycles.c.job_id == job.id).values(
                        position=pos, cursor=token, isolated=isolated))
                    done = pos == len(prefixes)
                    release = done or index + 1 >= PAGE_LIMIT or time.monotonic() - started >= TURN_SECONDS
                    if release:
                        job.worker_id = job.lease_expires_at = job.error = None
                    if done:
                        job.state, job.completed_at = 'SUCCEEDED', now
                        from app import wave_configuration_totals
                        wave_configuration_totals.invalidate_open_normal_selections(db, source_id)
                        m.record_event(db, 'P0_DISCOVERY_COMPLETED', f'P0 #{run.id}: discovery #{job.id}', source_id=source_id)
                    else:
                        job.checkpoint_prefix = prefixes[pos]
                        if release:
                            job.state, job.available_at = 'READY', now
                    timing = dict(job_id=job.id, attempt=identity[1], page=job.checkpoint_pages_completed,
                                  lock_retries=retry, objects=len(rows), selected=len(selected), client_builds=int(auth_ms is not None),
                                  client_ms=auth_ms, list_ms=list_ms, precommit_ms=round((time.monotonic()-begin)*1000))
                    m.record_event(db, 'P0_DISCOVERY_TIMING', json.dumps(timing), source_id=source_id)
                    db.commit()
                    if release:
                        return
                    break
                except DBAPIError as error:
                    db.rollback()
                    if not _contention(error):
                        raise
                    if retry == 3:
                        # Never advance the cursor on a failed commit. Yield
                        # the lease, keeping the previous checkpoint intact.
                        _defer_checkpoint(db, identity, source_id)
                        return
                    time.sleep((0.15, 0.45, 1.2)[retry])
    except (w.DiscoveryMaintenancePause, w.DiscoveryJobCancelled):
        db.rollback()
    except Exception as exc:
        db.rollback()
        if isinstance(exc, DBAPIError) and _contention(exc):
            # Even the yield can contend. The expired claim is recoverable.
            return
        try:
            source = m.wave_configurations.lock_source(db, source_id)
            job = _owned(db, identity)
        except w.DiscoveryJobCancelled:
            db.rollback()
            return
        m.aws_auth_blocker.record_failure(db, source, exc)
        job.state, job.completed_at, job.lease_expires_at = 'FAILED', m.utcnow(), None
        job.error = w.safe_worker_error_summary(exc)
        if job.error == 'OperationalError (e3q8)':
            job.error = 'Discovery database error: ' + job.error
        m.record_event(db, 'P0_DISCOVERY_FAILED', job.error, source_id=source_id)
        db.commit()


def summaries(db, ids=None):
    """Last five cycles per configuration, excluding keys, tokens and provider payloads."""
    from app import main as m
    from sqlalchemy import func
    s, c, j = schedules.c, cycles.c, m.DiscoveryJob
    query = select(s.run_id, s.source_id, s.next_at, s.enabled, s.reason, s.policy)
    query = query.where(s.run_id.in_(ids)) if ids is not None else query.order_by(s.run_id.desc()).limit(100)
    result = {}
    for row in db.execute(query):
        policy = Schedule.model_validate_json(row.policy)
        result[row.run_id] = dict(source_id=row.source_id, enabled=row.enabled,
            next_at=row.next_at if row.enabled else None, reason=row.reason,
            cadence=policy.model_dump(exclude={'authorize_future_restores'}), history=[])
    if not result:
        return result
    recent = select(c.run_id, c.job_id, c.position, func.row_number().over(
        partition_by=c.run_id, order_by=c.job_id.desc()).label('rank')).where(
        c.run_id.in_(list(result))).subquery()
    r = recent.c
    for row in db.execute(select(r.run_id, r.job_id, r.position, j.state, j.created_at, j.completed_at,
            j.checkpoint_pages_completed, j.checkpoint_objects_observed, j.checkpoint_bytes_observed,
            j.objects_new, j.objects_changed, j.error).select_from(recent).join(j, j.id == r.job_id)
            .where(r.rank <= 5, j.mode == MODE).order_by(r.job_id.desc())).mappings():
        item = dict(row)
        if ids is None:
            item['failed'] = bool(item.pop('error'))
        result[row.run_id]['history'].append(item)
    return result
