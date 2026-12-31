"""Admin-approved P0 edits. One pending revision per source-fenced run."""
import hashlib
import json
from datetime import timedelta
from typing import Literal

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, StrictBool
from sqlalchemy import BigInteger, Column, DateTime, Integer, MetaData, String, Table, Text, select

from app import express_discovery as discovery, express_import as p, pipeline_prefixes as filters

metadata = MetaData()
history = Table('express_configuration_revisions', metadata,
    Column('run_id', BigInteger, primary_key=True, autoincrement=False),
    Column('revision', Integer, primary_key=True),
    Column('source_id', BigInteger, nullable=False),
    Column('scope', String(64), nullable=False),
    Column('actor_id', BigInteger, nullable=False),
    Column('actor', String(320), nullable=False),
    Column('submitted_at', DateTime(timezone=True), nullable=False),
    Column('applied_at', DateTime(timezone=True)),
    Column('state', String(16), nullable=False, index=True),
    Column('before_json', Text, nullable=False),
    Column('after_json', Text, nullable=False))


class Edit(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    revision: int = Field(ge=1)
    scope: str
    prefixes: list[str] | None = Field(min_length=1, max_length=filters.MAX_PREFIXES)
    extensions: list[str] | None = Field(min_length=1, max_length=64)
    extension_priority: StrictBool
    case_sensitive: StrictBool
    schedule: discovery.Schedule | None
    prefix: Literal[''] = ''
    token: str | None = None
    confirm: StrictBool = False


def pending(db, run_id):
    return db.execute(select(history).where(history.c.run_id == run_id,
        history.c.state == 'PENDING')).first()


def _snapshot(cfg, rule):
    data = json.loads(cfg.parameters_json)
    return dict(prefixes=data.get('prefixes'), extensions=data.get('extensions'),
        extension_priority=data.get('extension_priority', False), case_sensitive=data.get('case_sensitive', False),
        schedule=discovery.Schedule.model_validate_json(rule.policy).model_dump()
                 if rule and rule.enabled else None)


def _rule(db, run_id):
    return db.execute(select(discovery.schedules).where(discovery.schedules.c.run_id == run_id)).first()


def _discovery_busy(db, rule):
    from app import main as m
    if not rule or not rule.job_id:
        return False
    job = db.get(m.DiscoveryJob, rule.job_id, populate_existing=True)
    return not job or job.state in ('READY', 'RUNNING')


def _busy(db, run, rule):
    from app import main as m
    item = m.ImportPipelineItem
    return bool(_discovery_busy(db, rule) or
        db.scalar(select(p.active.c.wave_id).where(p.active.c.run_id == run.id)) or
        db.scalar(select(item.id).where(item.pipeline_run_id == run.id, item.wave_id.is_(None)).limit(1)))


def apply(db, source, run, cfg, approval, row):
    """Caller holds the source lock. Never rewrite wave membership or receipts."""
    from app import main as m, wave_configuration_totals as totals
    rule = _rule(db, run.id)
    if (_busy(db, run, rule) or row.scope != p.dynamic_scope(source, run)
            or row.scope != approval.scope or approval.revoked_at or cfg.revision != approval.revision
            or cfg.revision + 1 != row.revision or row.source_id != source.id):
        return False
    now = m.utcnow()
    changes = json.loads(row.after_json)
    data = json.loads(cfg.parameters_json)
    policy = changes.pop('schedule')
    data.update(changes, express_scope='PREFIXES' if changes['prefixes'] else 'SOURCE')
    for key in (totals.KEY, totals.PRIOR, totals.EPOCH):
        data.pop(key, None)
    edit = Edit(revision=cfg.revision, scope=row.scope, schedule=policy, **changes)
    run.selection_prefix = filters.run_marker(edit)
    cfg.parameters_json = json.dumps(data, sort_keys=True)
    cfg.revision, cfg.updated_at = row.revision, now
    if run.status == 'COMPLETED' and any(json.loads(row.before_json)[k] != v for k,v in changes.items()):
        run.status, run.completed_at, run.generation_completed_at = 'SCHEDULED', None, None
    scope = p.dynamic_scope(source, run)
    db.execute(p.approvals.update().where(p.approvals.c.run_id == run.id).values(
        revision=row.revision, scope=scope, actor_id=row.actor_id, created_at=row.submitted_at,
        risk_at=None, risk_actor=None, risk_scope=None, hold_reason=None))
    if rule:
        values = dict(scope=scope, enabled=bool(policy), reason=None)
        if policy and policy != json.loads(row.before_json)['schedule']:
            due = edit.schedule.following(now)
            if rule.job_id:
                job = db.get(m.DiscoveryJob, rule.job_id)
                due = max(due, m.utc_timestamp(job.processing_started_at or job.created_at) + timedelta(hours=6))
            values.update(policy=edit.schedule.model_dump_json(), next_at=due)
        db.execute(discovery.schedules.update().where(discovery.schedules.c.run_id == run.id).values(**values))
    elif policy:
        discovery.register(db, source, run, edit.schedule)
    db.execute(history.update().where(history.c.run_id == run.id, history.c.revision == row.revision)
               .values(state='APPLIED', applied_at=now))
    db.flush()
    m.record_event(db, 'P0_CONFIGURATION_APPLIED', f'P0 #{run.id} v{row.revision} by #{row.actor_id}',
                   source_id=source.id)
    return True


def command(db, source_id, run_id, action, payload, principal):
    from app import main as m
    if action == 'history':
        before = payload.get('before', 2147483647)
        if type(before) is not int or not 1 <= before <= 2147483647:
            raise HTTPException(422, 'P0_INVALID_REVISION')
        rows = db.execute(select(history).where(history.c.source_id == source_id, history.c.run_id == run_id,
            history.c.revision < before).order_by(history.c.revision.desc()).limit(6)).all()
        return dict(items=[dict(revision=r.revision, actor=r.actor, submitted_at=r.submitted_at,
            applied_at=r.applied_at, state=r.state, before=json.loads(r.before_json),
            after=json.loads(r.after_json)) for r in rows[:5]], more=len(rows)>5)
    source = m.wave_configurations.lock_source(db, source_id, nowait=True)
    m.active_source_or_409(db, source_id)
    run = db.get(m.DynamicPipelineRun, run_id, populate_existing=True)
    cfg = m.wave_configurations.configuration_for_run(db, run) if run else None
    approval = db.execute(select(p.approvals).where(p.approvals.c.run_id == run_id).with_for_update()).first()
    if (not cfg or cfg.mode != 'dynamic' or cfg.source_id != source_id or run.source_id != source_id
            or run.status not in ('SCHEDULED','IN_PROGRESS','COMPLETED','QUEUED')
            or run.planner_version != p.PLANNER or not approval or approval.revoked_at
            or approval.source_id != source_id or approval.configuration_id != cfg.id
            or approval.revision != cfg.revision or approval.scope != p.dynamic_scope(source, run)
            or pending(db, run_id)):
        raise HTTPException(409, 'P0_SELECTION_CHANGED')
    rule = _rule(db, run_id)
    before = _snapshot(cfg, rule)
    try:
        edit = Edit.model_validate(payload)
        if edit.extensions:
            filters.suffixes(edit.extensions, edit.case_sensitive)
        elif edit.extension_priority or edit.case_sensitive:
            raise ValueError()
        filters.validated(db, source, edit)
    except (ValueError, HTTPException):
        raise HTTPException(422, 'P0_INVALID_REVISION') from None
    if edit.revision != cfg.revision or edit.scope != approval.scope:
        raise HTTPException(409, 'P0_SELECTION_CHANGED')
    after = edit.model_dump(include=set(before))
    if before == after:
        raise HTTPException(422, 'P0_UNCHANGED')
    if rule and discovery.incomplete(db, run_id) and not _discovery_busy(db, rule):
        raise HTTPException(409, 'P0_DISCOVERY_INCOMPLETE')
    token = hashlib.sha256(json.dumps([source_id, run_id, cfg.revision, approval.scope,
        principal['id'], before, after], sort_keys=True).encode()).hexdigest()
    if action == 'preview-edit':
        return dict(before=before, after=after, token=token, deferred=_busy(db, run, rule))
    if action != 'edit' or not edit.confirm or token != edit.token:
        raise HTTPException(409, 'P0_SELECTION_CHANGED')
    m.require_source_region_alignment(source)
    m.require_non_overlapping_source_scope(db, source)
    from types import SimpleNamespace
    p.check_dynamic(db, source, SimpleNamespace(approved_destination=source.destination_bucket))
    db.execute(history.insert().values(run_id=run_id, source_id=source_id, revision=cfg.revision+1,
        scope=approval.scope, actor_id=principal['id'], actor=principal.get('username') or str(principal['id']),
        submitted_at=m.utcnow(), state='PENDING', before_json=json.dumps(before), after_json=json.dumps(after)))
    row = pending(db, run_id)
    applied = apply(db, source, run, cfg, approval, row)
    return dict(revision=row.revision, deferred=not applied)
