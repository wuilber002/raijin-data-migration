"""One short-lived preparation grant. No dispatch, restore or provider calls."""
from datetime import timedelta
import re

from fastapi import HTTPException
from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, Integer, MetaData,
                        String, Table, Text, select)

from app import express_priority, pipeline_prefixes
from app.express_first_file import first_batch, inspect_candidate, parse_candidate
from app.express_pilot_scope import bound_pilot_reads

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
    query = select(grants).where(grants.c.id == 1)
    if lock:
        query = query.with_for_update(read=True)
    return session.execute(query).first()


def _state(row):
    from app import main
    if not row or not row.proposal:
        return 'OFF'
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
    if _state(row) != 'AUTHORIZED':
        return None
    source = session.get(main.Source, row.source_id)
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


def status(session, source_id):
    """Public control metadata for a single source; never expose the proposal."""
    from app import main
    if not (express_priority.observer_build() or express_priority.operational_build()):
        return None
    enabled = express_priority.operational_build()
    row = _read(session) if enabled else None
    state = _state(row)
    if state != 'OFF' and row.source_id != source_id:
        state = 'OTHER_SOURCE'
    return dict(state=state, enabled=enabled, revision=row.revision if row else 0,
                expires_at=main.utc_timestamp(row.expires_at) if state == 'AUTHORIZED' else None,
                build=main.RAIJIN_BUILD_REVISION)


def review(session, source_id, raw, expected=None):
    if not isinstance(raw, str) or len(raw.encode()) > 16384:
        raise ValueError('Invalid proposal')
    candidate = parse_candidate(raw.encode())
    if candidate.source_id != source_id:
        raise ValueError('Wrong source')
    bound_pilot_reads(session)
    return inspect_candidate(session, candidate, expected, operational=express_priority.operational_build())


def change(session, source_id, actor_id, *, revision, build, revoke, proposal=None, fingerprint=None):
    """Caller commits the change and audit together. No automatic renewal."""
    from app import main, maintenance, wave_configurations
    if (not express_priority.operational_build() or build != main.RAIJIN_BUILD_REVISION
            or not re.fullmatch('[0-9a-f]{40}', build) or type(revision) is not int or revision < 0):
        raise HTTPException(409, 'EXPRESS_DISABLED_OR_CHANGED')
    bound_pilot_reads(session)
    if not revoke:
        if not isinstance(fingerprint, str) or not re.fullmatch('[0-9a-f]{64}', fingerprint):
            raise ValueError('Missing fingerprint')
        if maintenance.locked_control(session.connection(), shared=True)['active']:
            raise HTTPException(409, 'EXPRESS_MAINTENANCE')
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
        result = review(session, source_id, proposal, fingerprint)
        if not result['local_checks_passed']:
            raise HTTPException(409, 'EXPRESS_REVIEW_FAILED')
        values.update(build=build, proposal=proposal, fingerprint=fingerprint, expires_at=main.utcnow() + TTL)
        event = 'EXPRESS_PREPARATION_AUTHORIZED'
    if row:
        session.execute(grants.update().where(grants.c.id == 1).values(**values))
    else:
        session.execute(grants.insert().values(id=1, **values))
    main.auth_audit(session, event, actor_user_id=actor_id, target=f'source:{source_id}',
                    detail=dict(revision=revision + 1, build=build))
    return status(session, source_id)
