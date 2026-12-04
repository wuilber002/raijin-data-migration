"""Bounded owner reconciliation for Root's private Batch results.

These are transaction primitives, not another writer/scheduler. Root must own
admission, the namespace and the shared entity/deadline budget. An additive
migration installs only empty metadata; Root advances only an explicitly
prepared owner checkpoint. No capture activation or HTTP schedules it. Both raw and
applied-reference passes are necessary: raw rows find late inserts, references
find deletions/moves that no longer exist under the original owner.
"""

from datetime import timedelta
import time

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, MetaData, String,
    Table, delete, literal, select, text, true, update)

from app import console_batch_capture as capture
from app import console_batch_indexes as index_policy
from app.console_batch_indexes import complete_index as _complete_index

MAX_PAGE = 512
metadata = MetaData()
references = Table('console_batch_result_references', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('result_id', BigInteger, primary_key=True),
    Column('attempt_id', BigInteger, nullable=False),
    Column('wave_id', BigInteger, nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('object_id', BigInteger),
    Column('reason_id', String(64)),
    Index('ix_console_batch_ref_attempt', 'tenant_id', 'attempt_id', 'result_id'),
    Index('ix_console_batch_ref_wave', 'tenant_id', 'wave_id', 'result_id'),
    Index('ix_console_batch_ref_reason', 'tenant_id', 'attempt_id', 'reason_id', 'result_id'),
    Index('ix_console_batch_ref_object', 'tenant_id', 'object_id', 'result_id'))
jobs = Table('console_batch_owner_jobs', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('owner_type', String(16), primary_key=True),
    Column('owner_id', BigInteger, primary_key=True),
    Column('requested_version', BigInteger, nullable=False),
    Column('processing_version', BigInteger, nullable=False),
    Column('phase', String(16), nullable=False),
    Column('cursor_id', BigInteger, nullable=False),
    Column('ceiling_id', BigInteger),
    Column('queued_at', DateTime(timezone=True), nullable=False),
    Column('last_served_at', DateTime(timezone=True), nullable=False),
    Index('ix_console_batch_owner_turn', 'tenant_id', 'last_served_at', 'owner_type', 'owner_id'))
bootstrap = Table('console_batch_owner_bootstrap', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('source_cursor', BigInteger, nullable=False),
    Column('cursor_id', BigInteger, nullable=False),
    Column('ceiling_id', BigInteger),
    Column('enumerated', Boolean, nullable=False),
    Column('references_cursor_id', BigInteger, nullable=False, default=0, server_default=text('0')),
    Column('references_ceiling_id', BigInteger),
    Column('references_done', Boolean, nullable=False, default=False, server_default=text('false')))


def validate_indexes(connection):
    """Do not silently scan history, or build a domain index during a tick."""
    for name, prefix in (('restore_object_results', ['attempt_id', 'id']),
                         ('restore_attempts', ['wave_id', 'id'])):
        if not index_policy.matching(connection, name, prefix):
            raise ValueError(f'Batch recovery requires an approved {name} owner/ID index')


def _owned(connection, current):
    from app import console_read_models as rm
    actual = rm.state(connection)
    if (current['tenant_id'] != actual['tenant_id'] or not actual['capture_enabled']
            or actual['state'] not in {'BUILDING', 'SHADOW'}):
        raise ValueError('Batch recovery namespace is not writable')
    return actual['tenant_id']


def _identity(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError('Invalid Batch owner/result identity')
    return value


def _page(identities):
    values = list(identities)
    if len(values) > MAX_PAGE or values != sorted(set(values)):
        raise ValueError('Invalid bounded Batch reference page')
    for value in values:
        _identity(value)
    return values


def _key(tenant, kind, identity):
    return (jobs.c.tenant_id == tenant, jobs.c.owner_type == kind, jobs.c.owner_id == identity)


def replace_references(connection, current, identities, packets):
    """Root must call this with the same resolved packets as its ledger replacement.

    Missing/outside packets remove applied references. This is not a domain
    membership decision: packets must already be resolved from current parents,
    never from the possibly stale source hint in the producer inbox.
    """
    from app import console_read_models as rm, console_read_scope as scopes
    tenant, identities = _owned(connection, current), _page(identities)
    if not set(packets) <= set(identities):
        raise ValueError('Batch reference was not selected by this page')
    rows = []
    for identity, packet in packets.items():
        _identity(identity)
        owner = {'attempt_id', 'wave_id', 'source_id'}
        if set(packet) not in (owner, owner | {'object_id', 'reason_id'}):
            raise ValueError('Invalid Batch reference packet')
        for field in owner:
            _identity(packet[field])
        if 'object_id' in packet:
            _identity(packet['object_id'])
            reason = packet['reason_id']
            if reason is not None and (not isinstance(reason, str) or len(reason) != 64
                    or any(character not in '0123456789abcdef' for character in reason)):
                raise ValueError('Invalid Batch reference reason')
        if not scopes.source_allowed(connection, packet['source_id']):
            raise ValueError('Batch reference outside the frozen source cohort')
        rows.append(dict(tenant_id=tenant, result_id=identity,
                         object_id=None, reason_id=None) | packet)
    if rows:
        rm._upsert(connection, references, rows, ('tenant_id', 'result_id'),
            ('attempt_id', 'wave_id', 'source_id', 'object_id', 'reason_id'), bulk_parameters=True)
    removed = set(identities)-set(packets)
    if removed:
        connection.execute(delete(references).where(references.c.tenant_id == tenant,
            references.c.result_id.in_(sorted(removed))))


def _selected(connection, kind, identity):
    if kind == 'object':
        return False  # Sample repair uses applied references, never raw result history.
    from app import main, console_read_scope as scopes
    wave, attempt = main.Wave.__table__, main.RestoreAttempt.__table__
    query = (select(wave.c.source_id).select_from(attempt.join(wave, wave.c.id == attempt.c.wave_id))
             .where(attempt.c.id == identity)) if kind == 'attempt' else select(wave.c.source_id).where(wave.c.id == identity)
    source = connection.scalar(query)
    return source is not None and scopes.source_allowed(connection, source)


def request(connection, current, kind, identity, at):
    """Coalesce invalidations without resetting a live cursor under traffic."""
    tenant = _owned(connection, current)
    if kind not in {'attempt', 'wave', 'object'}:
        raise ValueError('Unknown Batch recovery owner')
    _identity(identity)
    if kind == 'object' and not index_policy.matching(connection, references.name, ['tenant_id','object_id','result_id']):
        raise ValueError('Batch object repair requires an approved reference object/ID index')
    selected = _selected(connection, kind, identity)
    if not selected and connection.execute(_reference_page(connection, tenant, kind, identity, 1)).first() is None:
        # One indexed owner lookup plus one derived existence probe, no raw
        # result enumeration for an outside-pilot attempt/wave.
        return 0
    if connection.dialect.name == 'postgresql':
        from sqlalchemy.dialects.postgresql import insert
    elif connection.dialect.name == 'sqlite':
        from sqlalchemy.dialects.sqlite import insert
    else:
        raise ValueError('Unsupported Batch recovery database')
    statement = insert(jobs).values(tenant_id=tenant, owner_type=kind, owner_id=identity,
        requested_version=1, processing_version=1, phase='domain' if selected else 'derived',
        cursor_id=0, ceiling_id=None, queued_at=at, last_served_at=at)
    connection.execute(statement.on_conflict_do_update(index_elements=['tenant_id', 'owner_type', 'owner_id'],
        set_={'requested_version': jobs.c.requested_version+1}))
    return 1


def has_jobs(connection, current):
    tenant = _owned(connection, current)
    return connection.execute(select(jobs.c.owner_id).where(jobs.c.tenant_id == tenant).limit(1)).first() is not None


def prepare_bootstrap(connection, current):
    """Metadata only; no implicit reset, enumeration or domain index creation.

    Root expansion must explicitly reset this namespace's bootstrap alongside
    its other frozen-cohort cursors. A replacement gets a fresh namespace.
    """
    from app import console_read_scope as scopes
    tenant = _owned(connection, current)
    validate_indexes(connection)
    if scopes.configuration(connection)['source_ids'] is not None and not index_policy.matching(
            connection, 'waves', ['source_id','id']):
        raise ValueError('Batch bootstrap requires an approved waves source/ID index')
    if connection.dialect.name == 'postgresql':
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    connection.execute(insert(bootstrap).values(tenant_id=tenant, source_cursor=0, cursor_id=0,
        ceiling_id=None, enumerated=False).on_conflict_do_nothing(index_elements=['tenant_id']))


def advance_bootstrap(connection, current, at, limit, *, deadline):
    """Discover selected wave owners, never globally enumerate Batch results.

    Finishing this cursor means only that owner discovery ended. Its queued
    jobs and emitted changes still have to drain before Root can prove coverage.
    """
    if type(limit) is not int or not 0 <= limit <= MAX_PAGE:
        raise ValueError('Invalid Batch bootstrap budget')
    if not limit or time.monotonic() >= deadline:
        return 0
    from app import main, console_read_scope as scopes
    tenant = _owned(connection, current)
    row = connection.execute(select(bootstrap).where(bootstrap.c.tenant_id == tenant).with_for_update()).mappings().first()
    if row is None:
        raise ValueError('Batch bootstrap was not explicitly prepared')
    if row['enumerated']:
        return 0
    cohort = scopes.configuration(connection)['source_ids']
    source = next((identity for identity in sorted(cohort) if identity >= row['source_cursor']), None) if cohort is not None else None
    if cohort is not None and source is None:
        connection.execute(update(bootstrap).where(bootstrap.c.tenant_id == tenant).values(enumerated=True))
        return 1
    wave = main.Wave.__table__
    query = select(wave.c.id)
    if cohort is not None:
        query = query.where(wave.c.source_id == source)
    ceiling = row['ceiling_id']
    if ceiling is None:
        ceiling = connection.scalar(query.order_by(wave.c.id.desc()).limit(1)) or 0
    page = list(connection.scalars(query.where(wave.c.id > row['cursor_id'], wave.c.id <= ceiling)
        .order_by(wave.c.id).limit(limit)))
    finished = len(page) < limit or bool(page and page[-1] == ceiling)
    processed = []
    for identity in page:
        if time.monotonic() >= deadline:
            finished = False
            break
        request(connection, current, 'wave', identity, at)
        processed.append(identity)
    values = dict(source_cursor=source or 0, cursor_id=processed[-1] if processed else row['cursor_id'], ceiling_id=ceiling)
    if finished:
        following = next((identity for identity in sorted(cohort) if identity > source), None) if cohort is not None else None
        values.update(enumerated=following is None, source_cursor=following or source or 0, cursor_id=0, ceiling_id=None)
    connection.execute(update(bootstrap).where(bootstrap.c.tenant_id == tenant).values(**values))
    return max(1, len(processed))


def advance_reference_bootstrap(connection, current, at, limit, *, deadline):
    """Find orphaned applied owners too, including deletes during capture OFF.

    Domain-wave discovery alone misses parents already removed from the
    operational catalog. Page the applied PK once with a finite ceiling,
    coalescing at most `limit` wave jobs; never DISTINCT/aggregate history.
    """
    if type(limit) is not int or not 0 <= limit <= MAX_PAGE:
        raise ValueError('Invalid Batch reference bootstrap budget')
    if not limit or time.monotonic() >= deadline:
        return 0
    tenant = _owned(connection, current)
    row = connection.execute(select(bootstrap).where(bootstrap.c.tenant_id == tenant).with_for_update()).mappings().one()
    if row['references_done']:
        return 0
    query = select(references.c.result_id, references.c.wave_id).where(references.c.tenant_id == tenant)
    ceiling = row['references_ceiling_id']
    if ceiling is None:
        ceiling = connection.scalar(query.with_only_columns(references.c.result_id)
            .order_by(references.c.result_id.desc()).limit(1)) or 0
    page = list(connection.execute(query.where(references.c.result_id > row['references_cursor_id'],
        references.c.result_id <= ceiling).order_by(references.c.result_id).limit(limit)))
    processed, owners = [], set()
    finished = len(page) < limit or bool(page and page[-1].result_id == ceiling)
    for entry in page:
        if time.monotonic() >= deadline:
            finished = False
            break
        if entry.wave_id not in owners:
            request(connection, current, 'wave', entry.wave_id, at)
            owners.add(entry.wave_id)
        processed.append(entry.result_id)
    connection.execute(update(bootstrap).where(bootstrap.c.tenant_id == tenant).values(
        references_cursor_id=processed[-1] if processed else row['references_cursor_id'],
        references_ceiling_id=ceiling, references_done=finished))
    return max(1, len(processed))


def reset_bootstrap(connection, current):
    """Explicit capture gap/expansion only; keep applied data and live jobs."""
    tenant = _owned(connection, current)
    changed = connection.execute(update(bootstrap).where(bootstrap.c.tenant_id == tenant).values(
        source_cursor=0, cursor_id=0, ceiling_id=None, enumerated=False,
        references_cursor_id=0, references_ceiling_id=None, references_done=False))
    if not changed.rowcount:
        raise ValueError('Batch bootstrap has not been prepared')


def _query(tenant, job):
    from app import main
    kind, identity = job['owner_type'], job['owner_id']
    if job['phase'] == 'derived':
        return select(references.c.result_id.label('identity')).where(
            references.c.tenant_id == tenant, references.c[kind+'_id'] == identity), references.c.result_id
    table, parent = ((main.RestoreObjectResult.__table__, 'attempt_id') if kind == 'attempt'
                     else (main.RestoreAttempt.__table__, 'wave_id'))
    return select(table.c.id.label('identity')).where(table.c[parent] == identity), table.c.id


def _reference_page(connection, tenant, kind, owner, limit, *, cursor=None, ceiling=None, descending=False):
    """Bounded owner seek, even when a constant owner is an unusually dense MCV.

    Materialize one selector, never the reference members. A correlated
    LIMIT keeps PostgreSQL from estimating a cheap namespace-PK/heap filter
    which actually skips an unbounded unrelated prefix/suffix before EOF.
    """
    selector = None
    if connection.dialect.name == 'postgresql':
        selector = select(literal(owner).label('owner_id')).cte('selected_batch_owner').prefix_with('MATERIALIZED')
        owner = selector.c.owner_id
    identity = references.c.result_id
    query = select(identity.label('identity')).where(
        references.c.tenant_id == tenant, references.c[kind+'_id'] == owner)
    if cursor is not None:
        query = query.where(identity > cursor)
    if ceiling is not None:
        query = query.where(identity <= ceiling)
    query = query.order_by(identity.desc() if descending else identity).limit(limit)
    if selector is None:
        return query
    bounded = query.lateral('bounded_batch_references')
    return select(bounded.c.identity).select_from(selector.join(bounded, true())).order_by(
        bounded.c.identity.desc() if descending else bounded.c.identity)


def _enqueue_results(connection, tenant, identities, at):
    from app import console_read_models as rm
    if identities:
        rm._upsert(connection, rm.changes, [dict(tenant_id=tenant, entity_type=capture.RESULTS,
            entity_id=identity, bootstrap=False, queued_at=at, changed_at=at) for identity in identities],
            ('tenant_id', 'entity_type', 'entity_id'), ('changed_at',), bulk_parameters=True)


def advance(connection, current, at, limit, *, deadline):
    """One fair page, including empty/EOF work, under Root's shared budget.

    A finite indexed ceiling prevents a busy result tail from postponing the
    derived deletion pass forever. New invalidations request another complete
    pass, but never reset the in-flight cursor. Jobs and emitted work commit or
    roll back together. A completed job is NOT a public readiness certificate:
    Root must also drain the emitted result changes and verify all other gates.
    """
    if type(limit) is not int or limit < 0 or limit > MAX_PAGE:
        raise ValueError('Invalid Batch recovery budget')
    if not limit or time.monotonic() >= deadline:
        return 0
    from app import console_read_facts as facts
    tenant = _owned(connection, current)
    job = connection.execute(select(jobs).where(jobs.c.tenant_id == tenant)
        .order_by(jobs.c.last_served_at, jobs.c.owner_type, jobs.c.owner_id).limit(1)
        .with_for_update()).mappings().first()
    if job is None:
        return 0
    job = dict(job)
    if (job['owner_type'] not in {'attempt', 'wave', 'object'} or job['phase'] not in {'domain', 'derived'}
            or job['owner_type'] == 'object' and job['phase'] != 'derived'
            or job['cursor_id'] < 0 or job['ceiling_id'] is not None and job['ceiling_id'] < job['cursor_id']
            or not 0 < job['processing_version'] <= job['requested_version']):
        raise ValueError('Invalid Batch owner checkpoint')
    if job['phase'] == 'domain' and not _selected(connection, job['owner_type'], job['owner_id']):
        job.update(phase='derived', cursor_id=0, ceiling_id=None)
    if job['phase'] == 'derived':
        if job['ceiling_id'] is None:
            job['ceiling_id'] = connection.scalar(_reference_page(connection, tenant,
                job['owner_type'], job['owner_id'], 1, descending=True)) or 0
        query = _reference_page(connection, tenant, job['owner_type'], job['owner_id'], limit,
            cursor=job['cursor_id'], ceiling=job['ceiling_id'])
    else:
        query, identity = _query(tenant, job)
        if job['ceiling_id'] is None:
            job['ceiling_id'] = connection.scalar(query.order_by(identity.desc()).limit(1)) or 0
        query = query.where(identity > job['cursor_id'], identity <= job['ceiling_id']).order_by(identity).limit(limit)
    page = list(connection.scalars(query))
    finished = len(page) < limit or bool(page and page[-1] == job['ceiling_id'])
    if job['phase'] == 'domain' and job['owner_type'] == 'wave':
        requested = []
        for attempt_id in page:
            if time.monotonic() >= deadline:
                finished = False
                break
            request(connection, current, 'attempt', attempt_id, at)
            requested.append(attempt_id)
        page = requested
    else:
        _enqueue_results(connection, tenant, page, at)
    key = _key(tenant, job['owner_type'], job['owner_id'])
    values = dict(phase=job['phase'], cursor_id=page[-1] if page else job['cursor_id'], ceiling_id=job['ceiling_id'],
        last_served_at=max(facts.timestamp(at), facts.timestamp(job['last_served_at'])+timedelta(microseconds=1)))
    if finished and job['phase'] == 'domain':
        values.update(phase='derived', cursor_id=0, ceiling_id=None)
    elif finished:
        if job['requested_version'] == job['processing_version']:
            if job['owner_type'] == 'attempt':
                from app import console_batch_diagnostics
                console_batch_diagnostics.request(connection, current, job['owner_id'], at)
            connection.execute(delete(jobs).where(*key))
            return max(1, len(page))
        values.update(phase='derived' if job['owner_type'] == 'object' else 'domain', cursor_id=0,
            ceiling_id=None, processing_version=job['requested_version'])
    connection.execute(update(jobs).where(*key).values(**values))
    return max(1, len(page))
