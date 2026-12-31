"""Opt-in, configuration-bound discovery. Never advance a source-wide generation."""
from datetime import datetime, timedelta, timezone
from typing import Literal
from zoneinfo import ZoneInfo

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
    Column('cursor', Text))


class Schedule(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    interval_hours: Literal[6, 12, 24] | None = 24
    at: str | None = Field(default=None, pattern=r'^([01][0-9]|2[0-3]):[0-5][0-9]$')
    weekdays: list[int] = Field(default_factory=list, max_length=7)
    zone: Literal['America/Sao_Paulo', 'UTC'] = 'America/Sao_Paulo'
    authorize_future_restores: StrictBool

    @model_validator(mode='after')
    def validate_policy(self):
        if (not self.authorize_future_restores or (self.interval_hours is None) != bool(self.at)
                or (self.weekdays and not self.at) or not set(self.weekdays) <= set(range(7))):
            raise ValueError('Invalid discovery schedule or missing authorization')
        return self

    def following(self, now: datetime):
        if self.interval_hours:
            return now + timedelta(hours=self.interval_hours)
        local = now.astimezone(ZoneInfo(self.zone))
        h, minute = map(int, self.at.split(':'))
        candidate = local.replace(hour=h, minute=minute, second=0, microsecond=0)
        while candidate <= local or self.weekdays and candidate.weekday() not in self.weekdays:
            candidate += timedelta(days=1)
        return candidate.astimezone(timezone.utc)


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


def tick(db, now):
    from app import main as m
    s = schedules.c
    due = db.execute(select(schedules).where(s.enabled, s.next_at <= now)
                     .order_by(s.next_at, s.run_id).limit(1)).first()
    if not due:
        return
    source = m.wave_configurations.lock_source(db, due.source_id)
    rule = db.execute(select(schedules).where(s.run_id == due.run_id, s.enabled,
        s.next_at <= now).with_for_update()).first()
    if not rule:
        return
    update = schedules.update().where(s.run_id == rule.run_id)
    try:
        m.lock_inventory_writer(db, source)
        run, prefixes, _ = authorized(db, source, rule)
        policy = Schedule.model_validate_json(rule.policy)
    except (m.HTTPException, RuntimeError, ValueError) as exc:
        db.execute(update.values(next_at=now + timedelta(minutes=5),
            reason='P0_SELECTION_CHANGED' if isinstance(exc, ValueError) else 'P0_IMPORT_HELD'))
        return
    # Reserve the selection against ordinary packing before publishing page one.
    # advance() waits for SUCCEEDED, including after a partial/cancelled cycle.
    if run.status == 'COMPLETED':
        run.status, run.completed_at, run.generation_completed_at = 'SCHEDULED', None, None
    job = m.DiscoveryJob(source_id=source.id, mode=MODE, checkpoint_prefix=prefixes[0],
                         is_rediscovery=True, justification=f'P0 #{run.id}')
    db.add(job)
    db.flush()
    db.execute(cycles.insert().values(job_id=job.id, run_id=run.id, position=0))
    db.execute(update.values(job_id=job.id, next_at=policy.following(now), reason=None))
    m.record_event(db, 'P0_DISCOVERY_SCHEDULED', f'P0 #{run.id}: discovery #{job.id}', source_id=source.id)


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
    cycle = db.execute(select(cycles).where(cycles.c.job_id == job.id, cycles.c.run_id == rule.run_id)).one()
    run, prefixes, ext = authorized(db, source, rule)
    if job.source_id != source.id or prefixes[cycle.position] != job.checkpoint_prefix:
        raise ValueError('P0_SELECTION_CHANGED')
    return source, job, cycle, run, prefixes, ext


def process(db, settings, job):
    from app import main as m, real_worker as w, incremental_pipeline
    identity = job._incremental_claim
    source_id = job.source_id
    try:
        source, job, cycle, run, prefixes, ext = _snapshot(db, identity, source_id)
        request = dict(Bucket=source.s3_bucket, Prefix=job.checkpoint_prefix, MaxKeys=w.DISCOVERY_MAX_KEYS)
        if cycle.cursor:
            request['ContinuationToken'] = cycle.cursor
        s3, _, _ = w.aws_clients(settings, source.aws_region, source, _request_config=w.DISCOVERY_REQUEST_CONFIG)
        db.rollback()
        page = s3.list_objects_v2(**request)
        rows, token = incremental_pipeline._page(page, identity[0], request['Prefix'], cycle.cursor)
        source, job, current, run, prefixes, ext = _snapshot(db, identity, source_id)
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
        if selected:
            m.merge_discovery_rows(db, source, selected, job)
        now = m.utcnow()
        job.checkpoint_pages_completed += 1
        job.checkpoint_objects_observed += len(rows)
        job.checkpoint_bytes_observed += sum(r['size_bytes'] for r in rows)
        job.checkpoint_recorded_at = now
        pos = cycle.position + int(not token)
        db.execute(cycles.update().where(cycles.c.job_id == job.id).values(position=pos, cursor=token))
        job.worker_id = job.lease_expires_at = job.error = None
        if pos < len(prefixes):
            job.state, job.available_at, job.checkpoint_prefix = 'READY', now, prefixes[pos]
        else:
            job.state, job.completed_at = 'SUCCEEDED', now
            m.record_event(db, 'P0_DISCOVERY_COMPLETED', f'P0 #{run.id}: discovery #{job.id}', source_id=source_id)
        db.commit()
    except (w.DiscoveryMaintenancePause, w.DiscoveryJobCancelled):
        db.rollback()
    except Exception as exc:
        db.rollback()
        try:
            source = m.wave_configurations.lock_source(db, source_id)
            job = _owned(db, identity)
        except w.DiscoveryJobCancelled:
            db.rollback()
            return
        m.aws_auth_blocker.record_failure(db, source, exc)
        job.state, job.completed_at, job.lease_expires_at = 'FAILED', m.utcnow(), None
        job.error = w.safe_worker_error_summary(exc)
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
