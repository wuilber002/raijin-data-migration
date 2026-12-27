"""One short-lived preparation grant. No dispatch, restore or provider calls."""
from datetime import timedelta
import json
import re

from fastapi import HTTPException
from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, Integer, MetaData,
                        String, Table, Text, case, func, literal, select)
from sqlalchemy.exc import OperationalError

from app import express_priority, pipeline_prefixes
from app.express_first_file import InventoryFile, InventoryHold, first_batch, inspect_candidate, parse_candidate
from app.express_sample_contract import unique_fields
from app.express_pilot_scope import bound_pilot_reads, scoped_read
from app.express_window_reservation import multipart_reserved

TTL = timedelta(hours=1)
grants = Table('express_preparation_control', MetaData(),
    Column('id', Integer, primary_key=True, autoincrement=False),
    Column('revision', BigInteger, nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('build', String(40), nullable=False),
    Column('fingerprint', String(64), nullable=False),
    Column('proposal', Text),
    Column('expires_at', DateTime(timezone=True), nullable=False),
    CheckConstraint('id = 1 AND revision > 0'))


def _read(session, *, lock=False):
    from app.express_dispatch_control import previous_dispatch_held
    query = select(grants).where(grants.c.id == 1, ~multipart_reserved(), ~previous_dispatch_held())
    if lock:
        query = query.with_for_update(read=True)
    return session.execute(query).first()


def _grant_state(row):
    from app import main
    if row.build != main.RAIJIN_BUILD_REVISION:
        return 'BUILD_CHANGED'
    if main.utc_timestamp(row.expires_at) <= main.utcnow():
        return 'EXPIRED'
    return 'AUTHORIZED'


def active_scope(session, *, lock=False):
    """Rebuild the scope from local metadata; never persist endpoint snapshots here."""
    from app import main
    if not express_priority.operational_build():
        return None
    row = _read(session, lock=lock)
    if not row or not row.proposal or _grant_state(row) != 'AUTHORIZED':
        return None
    return _scope_from_grant(session.get(main.Source, row.source_id), row)


def _scope_from_grant(source, row):
    if not source:
        return None
    try:
        candidate = parse_candidate(row.proposal.encode())
        prefix = pipeline_prefixes.parse(candidate.prefix_uri, source.s3_bucket)
        scope = first_batch(source, candidate, prefix)
    except (ValueError, OverflowError, RecursionError):
        return None
    if (scope.request_id == row.fingerprint and scope.matches_source(source)
            and candidate.source_id == source.id and candidate.bucket == source.s3_bucket):
        return scope


def _panel_row(session, source_id, *, include_scope=False):
    from app.express_dispatch_control import dispatch_control, previous_dispatch_held
    p, d = grants.c, dispatch_control.c
    # Status-only reads never fetch the proposal. The configuration page
    # needs the private identity only to reconstruct this source's scope.
    fields = [p.proposal.is_not(None).label('has_proposal')]
    if include_scope:
        fields.extend([case((p.source_id == source_id, field)).label(field.name)
                       for field in (p.proposal, p.fingerprint)])
    anchor = select(literal(1).label('id')).subquery()
    return session.execute(select(p.source_id, p.build, p.revision, p.expires_at, *fields,
        multipart_reserved().label('reserved'),
        previous_dispatch_held().label('previous_held'),
        (d.id.is_not(None) & d.revoked_at.is_(None)).label('dispatch_pending'))
        .select_from(anchor.outerjoin(grants, p.id == anchor.c.id)
                           .outerjoin(dispatch_control, d.id == anchor.c.id))).one()


def _panel_status(row, source_id):
    from app import main
    state = _grant_state(row) if row.has_proposal else 'OFF'
    if state != 'OFF' and row.source_id != source_id:
        state = 'OTHER_SOURCE'
    elif state == 'OFF' and row.dispatch_pending:
        state = 'DISPATCH_PENDING'
    elif row.reserved and state in ('OFF', 'AUTHORIZED'):
        state = 'MULTIPART_PENDING' if state == 'OFF' else 'MULTIPART_HELD'
    elif row.previous_held and state in ('OFF', 'AUTHORIZED'):
        state = 'PREVIOUS_DISPATCH_HELD' if state == 'OFF' else 'REVOKE_ONLY'
    return dict(state=state, enabled=True, inventory_only=express_priority.ui_build(), revision=row.revision or 0,
                expires_at=main.utc_timestamp(row.expires_at) if state == 'AUTHORIZED' else None,
                build=main.RAIJIN_BUILD_REVISION)


def status(session, source_id):
    """Public control metadata for a single source; never expose the proposal."""
    from app import main
    if express_priority.operational_build():
        return _panel_status(_panel_row(session, source_id), source_id)
    if express_priority.observer_build():
        return dict(state='OFF', enabled=False, revision=0, expires_at=None,
                    build=main.RAIJIN_BUILD_REVISION)


def panel_read(session, full_read, decision_only):
    """Display only: a busy dependency must not hide a revocable decision."""
    if session.get_bind().dialect.name != 'postgresql':
        return full_read()
    try:
        with scoped_read(session):
            return full_read()
    except OperationalError as exc:
        if getattr(exc.orig, 'sqlstate', None) not in ('55P03', '57014'):
            raise
    # A second timeout on the decision itself must fail the read. Never
    # substitute a cached revision, assume OFF, or relax the caller's limits.
    with scoped_read(session):
        return decision_only()


def configuration_snapshot(session, source):
    """Display only. Mutations and workers must independently lock and recheck."""
    if not express_priority.operational_build():
        return express_priority.preparation_scope(session), status(session, source.id)
    from app import main

    def full_read():
        row = _panel_row(session, source.id, include_scope=True)
        panel = _panel_status(row, source.id)
        scope = _scope_from_grant(source, row) if panel['state'] == 'AUTHORIZED' else None
        if scope is not None and scope.selection == 'EXACT_KEY':
            panel['selection'] = scope.selection
        return scope, panel

    def decision_only():
        p = grants.c
        revision = session.scalar(select(p.revision).where(
            p.id == 1, p.source_id == source.id, p.proposal.is_not(None), p.proposal != ''))
        return None, dict(state='REVOKE_ONLY' if revision else 'CONTROL_UNAVAILABLE',
                          enabled=True, revision=revision, build=main.RAIJIN_BUILD_REVISION, expires_at=None)

    return panel_read(session, full_read, decision_only)


def _checkpoint(session, scope):
    """Only a revoked grant for this exact request can resume its own checkpoint."""
    from app import incremental_pipeline as inc, main
    source_id, fingerprint = scope.source_id, scope.request_id
    grant = _read(session)
    if not grant or grant.proposal or grant.source_id != source_id or grant.fingerprint != fingerprint:
        return None, None
    source = session.get(main.Source, source_id)
    config = main.WaveCreationConfiguration
    parents = session.scalars(select(config).where(config.source_id == source_id,
        config.mode == inc.MODE).limit(101)).all()
    if not source or len(parents) > 100:
        return None, None
    for parent in parents:
        params = json.loads(parent.parameters_json)
        if params.get('approved_prefix') != scope.prefix:
            continue
        if not scope.matches_configuration(source, params):
            return None, None
        batches = session.execute(select(inc.batches).where(
            inc.batches.c.configuration_id == parent.id).limit(2)).all()
        summary = session.execute(select(inc.summaries).where(
            inc.summaries.c.configuration_id == parent.id)).first()
        if not batches and not summary:
            return parent.id, None
        if len(batches) != 1 or not summary:
            return None, None
        batch = batches[0]
        job = session.get(main.DiscoveryJob, batch.job_id)
        if (batch.request_id != fingerprint or batch.revision != parent.revision
                or batch.cursor is not None or summary.job_id != batch.job_id
                or not job or job.mode != inc.JOB_MODE or job.source_id != source_id
                or job.checkpoint_prefix != scope.prefix or job.worker_id or job.lease_expires_at
                or (batch.state, job.state) not in (
                    ('LISTING', 'READY'), ('PREVIEW', 'PAUSED'), ('LISTED', 'READY'))):
            return None, None
        rows = session.execute(select(inc.items).where(inc.items.c.job_id == job.id).limit(2)).mappings().all()
        if batch.state == 'LISTING':
            if rows or job.checkpoint_pages_completed:
                return None, None
        else:
            if job.checkpoint_pages_completed != 1:
                return None, None
            scope.verify_observation(rows)
        return parent.id, job.id
    return None, None


def selected_proposal(raw, selection):
    """The UI selection and private proposal must agree. Keep duplicate-field checks."""
    if not isinstance(raw, str) or len(raw.encode()) > 16384 or selection not in ('PREFIX', 'EXACT_KEY'):
        raise ValueError('Invalid selection')
    data = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(data, dict) or data.get('selection', selection) != selection:
        raise ValueError('Conflicting selection')
    if selection == 'PREFIX' or 'selection' in data:
        return raw
    return json.dumps(dict(data, selection=selection), ensure_ascii=False, separators=(',', ':'))


def review(session, source_id, raw, expected=None):
    bound_pilot_reads(session)
    if isinstance(raw, InventoryFile):
        try:
            raw = raw.proposal(session)
        except InventoryHold as hold:
            return hold.report()
        result = _review_proposal(session, source_id, raw, expected)
        if result['reason'] == 'NEW':
            return InventoryHold('NOT_IN_INVENTORY').report()
        return result
    return _review_proposal(session, source_id, raw, expected)


def _review_proposal(session, source_id, raw, expected):
    if not isinstance(raw, str) or len(raw.encode()) > 16384:
        raise ValueError('Invalid proposal')
    candidate = parse_candidate(raw.encode())
    if candidate.source_id != source_id:
        raise ValueError('Wrong source')
    operational = express_priority.operational_build()
    result = inspect_candidate(session, candidate, expected, operational=operational)
    if operational and result['reason'] in ('DISCOVERY_BUSY', 'EXISTING_INCREMENTAL_SCOPE'):
        from app import main
        source = session.get(main.Source, source_id)
        scope = first_batch(source, candidate, pipeline_prefixes.parse(candidate.prefix_uri, source.s3_bucket))
        config, job = _checkpoint(session, scope)
        if config is not None:
            result = inspect_candidate(session, candidate, expected, operational=True,
                                       resume_configuration=config, resume_job=job)
            if result['local_checks_passed']:
                result['resume_job'] = job
    return result


def lock_grant_issuance(session):
    """Serialize both grant types across sources, even before either row exists."""
    if session.get_bind().dialect.name == 'postgresql':
        # Independent of worker admission and revocation. Never wait behind
        # another admin or hold a global maintenance write lock.
        if not session.scalar(select(func.pg_try_advisory_xact_lock(0x5241494A494E5030))):
            raise HTTPException(409, 'EXPRESS_REFRESH_REQUIRED')


def change(session, source_id, actor_id, *, revision, build, revoke, proposal=None, fingerprint=None,
           resume_job=None):
    """Caller commits the change and audit together. No automatic renewal."""
    from app import main, maintenance, wave_configurations
    if (not express_priority.operational_build() or build != main.RAIJIN_BUILD_REVISION
            or not re.fullmatch('[0-9a-f]{40}', build) or type(revision) is not int or revision < 0):
        raise HTTPException(409, 'EXPRESS_DISABLED_OR_CHANGED')
    bound_pilot_reads(session)
    if not revoke:
        if express_priority.ui_build() and not isinstance(proposal, InventoryFile):
            raise HTTPException(409, 'EXPRESS_INVENTORY_REQUIRED')
        if not isinstance(fingerprint, str) or not re.fullmatch('[0-9a-f]{64}', fingerprint):
            raise ValueError('Missing fingerprint')
        if maintenance.locked_control(session.connection(), shared=True)['active']:
            raise HTTPException(409, 'EXPRESS_MAINTENANCE')
        from app.express_dispatch_control import dispatch_control, previous_dispatch_held
        lock_grant_issuance(session)
        if session.scalar(select(dispatch_control.c.id).where(dispatch_control.c.revoked_at.is_(None))):
            raise HTTPException(409, 'EXPRESS_REVOKE_FIRST')
        if session.scalar(select(multipart_reserved())):
            raise HTTPException(409, 'EXPRESS_MULTIPART_PENDING')
        if session.scalar(select(previous_dispatch_held())):
            raise HTTPException(409, 'EXPRESS_PREVIOUS_DISPATCH_HELD')
        if express_priority.ui_build():
            from app.express_dispatch_control import artifact, _checkpoint_state
            previous = artifact(session)
            if previous and session.scalar(select(_checkpoint_state(previous))) != 'DELIVERY_RECORDED':
                raise HTTPException(409, 'EXPRESS_PREVIOUS_DISPATCH_HELD')
        wave_configurations.lock_source(session, source_id, nowait=True)
    row = session.execute(select(grants).where(grants.c.id == 1).with_for_update()).first()
    if (row.revision if row else 0) != revision:
        raise HTTPException(409, 'EXPRESS_STALE')
    values = dict(revision=revision + 1, source_id=source_id)
    if revoke:
        if not row or row.source_id != source_id or not row.proposal:
            raise HTTPException(409, 'EXPRESS_STALE')
        values.update(proposal=None)
        event = 'EXPRESS_PREPARATION_REVOKED'
    else:
        if row and row.proposal:
            raise HTTPException(409, 'EXPRESS_REVOKE_FIRST')
        # Resolve again under the source lock. Persist the reviewed identity, never a floating key.
        inventory = isinstance(proposal, InventoryFile)
        if inventory:
            try:
                proposal = proposal.proposal(session)
            except InventoryHold:
                raise HTTPException(409, 'EXPRESS_REVIEW_FAILED') from None
        result = _review_proposal(session, source_id, proposal, fingerprint)
        if (not result['local_checks_passed'] or (inventory and result['reason'] != 'AVAILABLE')
                or result.get('resume_job') != resume_job
                or (resume_job is not None and type(resume_job) is not int)):
            raise HTTPException(409, 'EXPRESS_REVIEW_FAILED')
        values.update(build=build, proposal=proposal, fingerprint=fingerprint, expires_at=main.utcnow() + TTL)
        event = 'EXPRESS_PREPARATION_RESUMED' if resume_job else 'EXPRESS_PREPARATION_AUTHORIZED'
    if row:
        session.execute(grants.update().where(grants.c.id == 1).values(**values))
    else:
        session.execute(grants.insert().values(id=1, **values))
    main.auth_audit(session, event, actor_user_id=actor_id, target=f'source:{source_id}',
                    detail=dict(revision=revision + 1, build=build, job_id=resume_job))
    # Keep a revocation independent of reads of the lane and dispatch tables.
    if revoke:
        return dict(state='OFF', revision=revision + 1, enabled=True, build=build, expires_at=None)
    return status(session, source_id)


def start_file(session, source_id, revision, *, description=""):
    """Queue exactly one conditional HEAD; all changes commit with the admin decision."""
    from app import incremental_pipeline as inc
    scope = active_scope(session, lock=True)
    if not scope or scope.selection != 'EXACT_KEY' or scope.source_id != source_id:
        raise HTTPException(409, 'EXPRESS_REFRESH_REQUIRED')
    config = inc.configure(session, source_id, inc.Configuration(
        incremental=True, preparation_revision=revision, storage_class='STANDARD', description=description,
        pipeline_priority=0, max_bytes=scope.size, size_unit='MB',
        destination_bucket=scope.destination, destination_prefix=scope.route))
    return inc.enqueue(session, source_id, config.id,
                       inc.DiscoveryRequest(request_id=scope.request_id, revision=config.revision))
