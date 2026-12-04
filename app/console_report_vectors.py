"""Bounded report vectors over Root's applied ledger, not the original inventory.

An explicit producer owns active/building generations. Ordinary Root replacement
compensates only accounted identities; a missing old hint queues normal replay
without crossing its hole. Public readers never start or assist this work.
"""

from collections import defaultdict
from datetime import timedelta
import hashlib
import json
import time
import uuid

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer, MetaData,
    String, Table, Text, delete, func, select, tuple_, update)

from app import console_report_quantities as kernel
from app.console_read_facts import timestamp

MAX_PACKET = 16384


class PreviousPolicyVersion(ValueError):
    pass


metadata = MetaData()
heads = Table('console_report_vector_heads', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('enabled', Boolean, nullable=False),
    Column('active_generation', String(32)), Column('building_generation', String(32)),
    Column('rebuild_requested', Boolean, nullable=False, default=False),
    Column('version', BigInteger, nullable=False, default=0), Column('replay_object_id', BigInteger),
    Column('failures', Integer, nullable=False, default=0), Column('error_code', String(80)),
    Column('retry_at', DateTime(timezone=True)), Column('gc_failures', Integer, nullable=False, default=0),
    Column('gc_error_code', String(80)), Column('gc_retry_at', DateTime(timezone=True)),
    Column('updated_at', DateTime(timezone=True), nullable=False))
generations = Table('console_report_vector_generations', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('state', String(16), nullable=False), Column('policy_hash', String(64), nullable=False),
    Column('policy_json', Text, nullable=False), Column('cursor_id', BigInteger, nullable=False, default=0),
    Column('gc_scope', String(16), nullable=False, default=''), Column('gc_id', BigInteger, nullable=False, default=0),
    Column('created_at', DateTime(timezone=True), nullable=False),
    Index('ix_console_report_vector_generation_work', 'tenant_id', 'state', 'created_at', 'generation'))
cells = Table('console_report_vector_cells', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('scope_type', String(16), primary_key=True), Column('scope_id', BigInteger, primary_key=True),
    Column('metrics_json', Text, nullable=False))
members = Table('console_report_vector_members', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('object_id', BigInteger, primary_key=True), Column('wave_id', BigInteger, nullable=False),
    Index('ix_console_report_members_wave', 'tenant_id', 'generation', 'wave_id', 'object_id'))
MEMBERS_VERSION = 1


def head(connection, tenant):
    return connection.execute(select(heads).where(heads.c.tenant_id == tenant)).mappings().first()


def _owned(connection, current):
    from app import console_read_models as rm
    if current['tenant_id'] != rm.state(connection)['tenant_id']:
        raise ValueError('Report vector namespace changed')


def policy():
    from app import main, console_read_models as rm
    value = dict(version=kernel.VERSION, object_membership_version=MEMBERS_VERSION, archive_classes=sorted(main.ARCHIVE_STORAGE_CLASSES),
        archive_statuses=sorted(main.INTELLIGENT_TIERING_ARCHIVE_STATUSES))
    raw = rm.dumps(value)
    return raw, hashlib.sha256(raw.encode()).hexdigest()


def _policy(raw, expected_hash=None):
    if not isinstance(raw, str) or len(raw) > 2048:
        raise ValueError('Invalid report vector policy')
    if expected_hash is not None and hashlib.sha256(raw.encode()).hexdigest() != expected_hash:
        raise ValueError('Report vector policy digest changed')
    value = json.loads(raw)
    if (not isinstance(value, dict) or set(value) not in ({'version', 'archive_classes', 'archive_statuses'},
            {'version', 'archive_classes', 'archive_statuses', 'object_membership_version'})
            or ('object_membership_version' in value and (type(value['object_membership_version']) is not int
                or value['object_membership_version'] != MEMBERS_VERSION))
            or type(value['version']) is not int or value['version'] <= 0
            or any(not isinstance(value[field], list) or len(value[field]) > 32 or
                any(not isinstance(item, str) or len(item) > 128 for item in value[field])
                for field in ('archive_classes', 'archive_statuses'))):
        raise ValueError('Unsupported report vector policy')
    if value['version'] != kernel.VERSION:
        raise PreviousPolicyVersion('Previous report vector kernel is not available')
    return dict(archive_classes=frozenset(value['archive_classes']), archive_statuses=frozenset(value['archive_statuses']))


def _generation(connection, tenant, identity):
    if not identity:
        return None
    return connection.execute(select(*(func.substr(column, 1, 2049).label(column.name)
        if column.name == 'policy_json' else column for column in generations.columns)).where(
            generations.c.tenant_id == tenant, generations.c.generation == identity)).mappings().first()


def _retired(connection, tenant):
    return connection.execute(select(generations.c.generation).where(generations.c.tenant_id == tenant,
        generations.c.state == 'RETIRED').order_by(generations.c.created_at, generations.c.generation).limit(1)).scalar_one_or_none()


def _retire(connection, tenant, identities):
    ids = [identity for identity in identities if identity]
    if ids:
        connection.execute(update(generations).where(generations.c.tenant_id == tenant,
            generations.c.generation.in_(ids)).values(state='RETIRED'))


def configure_producer(engine, *, enabled, rebuild=False):
    from app import console_read_models as rm, console_generation_context as context
    from app import console_generation_rebuild as replacement
    from app.console_generation_admin import admitted
    context.require_active()
    if type(enabled) is not bool or type(rebuild) is not bool or rebuild and not enabled:
        raise ValueError('Invalid report vector switch')
    with admitted(engine), rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):
            raise rm.ProjectionUnavailable('Aguarde a unidade atual do consolidador.')
        replacement.require_idle(connection)
        current = rm.state(connection)
        if current['state'] != 'SHADOW' or not current['baseline_complete'] or not current['capture_enabled']:
            raise rm.ProjectionUnavailable('Baseline ainda em preparação; produtor de relatório não configurado.')
        row = head(connection, current['tenant_id'])
        if enabled and (row is None or not row['enabled']):
            from app import console_failure_groups
            console_failure_groups.reenroll(connection, current)
        if rebuild and (row is None or not row['enabled']):
            raise rm.ProjectionUnavailable('Habilite explicitamente o produtor de vetores antes de reconstruí-lo.')
        if row is None:
            connection.execute(heads.insert().values(tenant_id=current['tenant_id'], enabled=enabled,
                rebuild_requested=enabled, updated_at=rm.now()))
        else:
            values = dict(enabled=enabled, retry_at=None, error_code=None, failures=0, updated_at=rm.now())
            if not enabled:
                _retire(connection, current['tenant_id'], (row['active_generation'], row['building_generation']))
                values.update(active_generation=None, building_generation=None, replay_object_id=None, rebuild_requested=False)
            elif rebuild and not row['building_generation']:
                values['rebuild_requested'] = True
            connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id']).values(**values))
        return diagnostics(connection, current)


def clone_intent(connection, active, candidate):
    from app import console_read_models as rm
    row = head(connection, active['tenant_id'])
    if row and row['enabled']:
        connection.execute(heads.insert().values(tenant_id=candidate['tenant_id'], enabled=True,
            rebuild_requested=True, updated_at=rm.now()))


def _decode(raw):
    if not isinstance(raw, str) or len(raw) > MAX_PACKET:
        raise ValueError('Oversized report ledger packet')
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError('Invalid report ledger packet')
    return value


def _delta(deltas, generation, payload, values, sign):
    for scope, name in (('source', 's'), ('wave', 'w')):
        if payload.get(name) is None:
            continue
        target = deltas.setdefault((generation, scope, payload[name]), defaultdict(int))
        for field, value in values.items():
            target[field] += sign*value


def _valid(values):
    return (isinstance(values, dict) and set(values) <= set(kernel.METRICS)
        and all(type(value) is int and value >= 0 for value in values.values())
        and values.get('archive_bytes', 0) <= values.get('bytes', 0)
        and all(values.get(field, 0) <= values.get('objects', 0)
            for field in ('archive_objects', 'integrity_verified_objects', 'integrity_failed_objects')))


def _flush(connection, current, row, deltas, at):
    from app import console_read_models as rm
    changes = {key: value for key, value in deltas.items() if any(value.values())}
    keys = list(changes)
    existing = {(gen, scope, identity): _decode(raw) for gen, scope, identity, raw in connection.execute(select(
        cells.c.generation, cells.c.scope_type, cells.c.scope_id, func.substr(cells.c.metrics_json, 1, MAX_PACKET+1)).where(
            cells.c.tenant_id == current['tenant_id'], tuple_(cells.c.generation, cells.c.scope_type, cells.c.scope_id).in_(keys)))} if keys else {}
    values, empty = [], []
    for key, delta in changes.items():
        result = existing.get(key, {})
        for field, change in delta.items():
            result[field] = result.get(field, 0)+change
        if not _valid(result) or (not result.get('objects') and any(result.values())):
            raise ValueError('Report vector contribution invariant violated')
        if result.get('objects'):
            values.append(dict(tenant_id=current['tenant_id'], generation=key[0], scope_type=key[1],
                scope_id=key[2], metrics_json=rm.dumps({field: value for field, value in result.items() if value})))
        else:
            empty.append(key)
    if values:
        rm._upsert(connection, cells, values, ('tenant_id', 'generation', 'scope_type', 'scope_id'), ('metrics_json',), bulk_parameters=True)
    if empty:
        connection.execute(delete(cells).where(cells.c.tenant_id == current['tenant_id'],
            tuple_(cells.c.generation, cells.c.scope_type, cells.c.scope_id).in_(empty)))
    touched = {(scope, identity) for gen, scope, identity in keys if gen == row['active_generation']}
    if touched:
        connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id'])
            .values(version=heads.c.version+1, updated_at=at))
    return touched


def sync_members(connection, tenant, generation, payloads):
    """The same accounted prefix/transaction as numeric vectors; no key copies."""
    from app import console_read_models as rm
    rows, removed = [], []
    for identity, payload in payloads.items():
        if payload and payload.get('w') is not None:
            rows.append(dict(tenant_id=tenant, generation=generation, object_id=identity, wave_id=payload['w']))
        else:
            removed.append(identity)
    if rows:
        rm._upsert(connection, members, rows, ('tenant_id', 'generation', 'object_id'), ('wave_id',), bulk_parameters=True)
    if removed:
        connection.execute(delete(members).where(members.c.tenant_id == tenant, members.c.generation == generation,
            members.c.object_id.in_(removed)))


def sync(connection, current, after, before, at):
    _owned(connection, current)
    row = head(connection, current['tenant_id'])
    if not row or not row['enabled']:
        return set()
    objects = {identity: value for (kind, identity), value in after.items() if kind == 'objects'}
    deltas = {}
    ids = [identity for identity in (row['active_generation'], row['building_generation']) if identity]
    if len(ids) != len(set(ids)):
        raise ValueError('Report vector generations overlap')
    for identity in (row['active_generation'], row['building_generation']):
        gen = _generation(connection, current['tenant_id'], identity)
        if not gen or gen['state'] not in {'READY', 'BUILDING'}:
            continue
        try:
            kwargs = _policy(gen['policy_json'], gen['policy_hash'])
        except PreviousPolicyVersion:
            if gen['state'] == 'READY':
                continue  # Keep old published values identified as old-policy.
            raise
        accounted = {}
        for object_id, payload in objects.items():
            if gen['state'] == 'BUILDING' and object_id > gen['cursor_id']:
                continue
            old = before.get(('objects', object_id))
            old = _decode(old) if isinstance(old, str) else old
            for value, sign in ((old, -1), (payload, 1)):
                if value:
                    _delta(deltas, gen['generation'], value, kernel.quantities(value, **kwargs), sign)
            if (old or {}).get('w') != (payload or {}).get('w'):
                accounted[object_id] = payload
        if json.loads(gen['policy_json']).get('object_membership_version') == MEMBERS_VERSION:
            sync_members(connection, current['tenant_id'], gen['generation'], accounted)
    touched = _flush(connection, current, row, deltas, at)
    if row['replay_object_id'] in objects:
        payload = objects[row['replay_object_id']]
        if payload is None or type(payload.get('report_v')) is int and payload['report_v'] == kernel.VERSION:
            connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id'])
                .values(replay_object_id=None, retry_at=None, error_code=None, failures=0, updated_at=at))
    return touched


def invalidate(connection, current, at, error):
    row = head(connection, current['tenant_id'])
    if row:
        _retire(connection, current['tenant_id'], (row['active_generation'], row['building_generation']))
        connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id']).values(
            active_generation=None, building_generation=None, rebuild_requested=True, replay_object_id=None,
            error_code=type(error).__name__[:80], failures=heads.c.failures+1,
            retry_at=at+timedelta(seconds=min(300, 5*2**min(6, row['failures']))), updated_at=at))


def guarded_sync(connection, current, after, before, at):
    _owned(connection, current)
    try:
        with connection.begin_nested():
            return sync(connection, current, after, before, at)
    except Exception as error:
        invalidate(connection, current, at, error)
        return set()


def pending(connection, current, at):
    row = head(connection, current['tenant_id'])
    if not row or not row['enabled']:
        return False
    gen = _generation(connection, current['tenant_id'], row['active_generation'])
    if not gen or gen['state'] != 'READY' or gen['policy_hash'] != policy()[1] or row['error_code']:
        return True
    try:
        _policy(gen['policy_json'], gen['policy_hash'])
    except (ValueError, TypeError, RecursionError):
        return True
    return False


def work_pending(connection, current, at):
    row = head(connection, current['tenant_id'])
    if not row:
        return False
    if (row['gc_retry_at'] is None or timestamp(row['gc_retry_at']) <= at) and _retired(connection, current['tenant_id']):
        return True
    if (not row['enabled'] or not current['capture_enabled'] or not current['baseline_complete']
            or current['state'] != 'SHADOW' or row['retry_at'] and timestamp(row['retry_at']) > at):
        return False
    if _retired(connection, current['tenant_id']):
        return False  # A failed GC cannot grow an unbounded chain of generations.
    return bool(row['building_generation'] or row['rebuild_requested'] or pending(connection, current, at))


def _start(connection, current, row, at):
    raw, digest = policy()
    identity = uuid.uuid4().hex
    connection.execute(generations.insert().values(tenant_id=current['tenant_id'], generation=identity,
        state='BUILDING', policy_hash=digest, policy_json=raw, created_at=at))
    connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id']).values(
        building_generation=identity, rebuild_requested=False, replay_object_id=None,
        retry_at=None, error_code=None, updated_at=at))
    return 1


def _bootstrap(connection, current, row, gen, at, limit, deadline):
    from app import console_read_models as rm
    if (not gen or gen['state'] != 'BUILDING' or gen['generation'] == row['active_generation']
            or type(gen['cursor_id']) is not int or gen['cursor_id'] < 0):
        raise ValueError('Invalid report vector construction checkpoint')
    kwargs = _policy(gen['policy_json'], gen['policy_hash'])
    if gen['policy_hash'] != policy()[1]:
        raise ValueError('Report vector policy changed during construction')
    rows = connection.execute(select(rm.ledger.c.entity_id, func.substr(rm.ledger.c.payload_json, 1, MAX_PACKET+1))
        .where(rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == 'objects',
            rm.ledger.c.entity_id > gen['cursor_id']).order_by(rm.ledger.c.entity_id).limit(limit)).all()
    deltas, missing, used, cursor, accounted = {}, [], 0, gen['cursor_id'], {}
    for identity, raw in rows:
        if used and time.monotonic() >= deadline:
            break
        payload = _decode(raw)
        used += 1
        try:
            value = kernel.quantities(payload, **kwargs)
        except kernel.ReportInputPending:
            missing.append((identity, payload.get('s')))
            continue
        if not missing:
            _delta(deltas, gen['generation'], payload, value, 1)
            if payload.get('w') is not None:
                accounted[identity] = payload
            cursor = identity
    _flush(connection, current, row, deltas, at)
    sync_members(connection, current['tenant_id'], gen['generation'], accounted)
    connection.execute(update(generations).where(generations.c.tenant_id == current['tenant_id'],
        generations.c.generation == gen['generation']).values(cursor_id=cursor))
    if missing:
        # Read/inspection/enqueue consume the same allowance. Known rows after
        # the FIRST hole are not accounted early and cannot be double-added.
        rm._upsert(connection, rm.changes, [dict(tenant_id=current['tenant_id'], entity_type='objects',
            entity_id=identity, source_id=source, bootstrap=False, queued_at=at, changed_at=at)
            for identity, source in missing], ('tenant_id', 'entity_type', 'entity_id'), ('changed_at',), bulk_parameters=True)
        connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id']).values(
            replay_object_id=missing[0][0], error_code='ReportInputPending',
            failures=heads.c.failures+1, retry_at=at+timedelta(seconds=min(300, 5*2**min(6, row['failures']))), updated_at=at))
    elif used == len(rows) and len(rows) < limit:
        _retire(connection, current['tenant_id'], (row['active_generation'],))
        connection.execute(update(generations).where(generations.c.tenant_id == current['tenant_id'],
            generations.c.generation == gen['generation']).values(state='READY'))
        connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id']).values(
            active_generation=gen['generation'], building_generation=None, replay_object_id=None,
            error_code=None, retry_at=None, failures=0, version=heads.c.version+1, updated_at=at))
    return max(1, used)


def _collect(connection, current, row, at, limit):
    identity = _retired(connection, current['tenant_id'])
    gen = _generation(connection, current['tenant_id'], identity)
    if not gen:
        return 0
    if identity in {row['active_generation'], row['building_generation']}:
        raise ValueError('Cannot collect a live report vector generation')
    if (gen['gc_scope'] not in {'', 'source', 'wave', 'members'} or type(gen['gc_id']) is not int or gen['gc_id'] < 0
            or gen['gc_scope'] == '' and gen['gc_id'] != 0):
        raise ValueError('Invalid report vector collection checkpoint')
    if gen['gc_scope'] == 'members':
        condition = (members.c.tenant_id == current['tenant_id']) & (members.c.generation == identity)
        keys = list(connection.scalars(select(members.c.object_id).where(condition, members.c.object_id > gen['gc_id'])
            .order_by(members.c.object_id).limit(limit)))
        if keys:
            connection.execute(delete(members).where(condition, members.c.object_id.in_(keys)))
        if len(keys) < limit:
            connection.execute(delete(generations).where(generations.c.tenant_id == current['tenant_id'],
                generations.c.generation == identity, generations.c.state == 'RETIRED'))
        else:
            connection.execute(update(generations).where(generations.c.tenant_id == current['tenant_id'],
                generations.c.generation == identity).values(gc_id=keys[-1]))
        connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id'])
            .values(gc_error_code=None, gc_retry_at=None, gc_failures=0))
        return max(1, len(keys))
    condition = (cells.c.tenant_id == current['tenant_id']) & (cells.c.generation == identity)
    keys = connection.execute(select(cells.c.scope_type, cells.c.scope_id).where(condition,
        tuple_(cells.c.scope_type, cells.c.scope_id) > (gen['gc_scope'], gen['gc_id']))
        .order_by(cells.c.scope_type, cells.c.scope_id).limit(limit)).all()
    if keys:
        connection.execute(delete(cells).where(condition, tuple_(cells.c.scope_type, cells.c.scope_id).in_(keys)))
    if len(keys) < limit:
        connection.execute(update(generations).where(generations.c.tenant_id == current['tenant_id'],
            generations.c.generation == identity).values(gc_scope='members', gc_id=0))
    else:
        connection.execute(update(generations).where(generations.c.tenant_id == current['tenant_id'],
            generations.c.generation == identity).values(gc_scope=keys[-1][0], gc_id=keys[-1][1]))
    connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id'])
        .values(gc_error_code=None, gc_retry_at=None, gc_failures=0))
    return max(1, len(keys))


def guarded_advance(connection, current, at, limit, *, deadline=None):
    _owned(connection, current)
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError('Invalid report vector allowance')
    if not work_pending(connection, current, at):
        return 0
    row = head(connection, current['tenant_id'])
    collecting = _retired(connection, current['tenant_id']) is not None
    try:
        with connection.begin_nested():
            if collecting:
                return _collect(connection, current, row, at, limit)
            if not row['building_generation']:
                return _start(connection, current, row, at)
            gen = _generation(connection, current['tenant_id'], row['building_generation'])
            return _bootstrap(connection, current, row, gen, at, limit,
                float('inf') if deadline is None else deadline)
    except Exception as error:
        if collecting:
            connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id']).values(
                gc_error_code=type(error).__name__[:80], gc_failures=heads.c.gc_failures+1,
                gc_retry_at=at+timedelta(seconds=min(300, 5*2**min(6, row['gc_failures'])))))
        else:
            invalidate(connection, current, at, error)
        return limit  # Attempted/rolled-back work still consumes its allowance.


def read(connection, current, scope, identity):
    """One joined head/generation/cell snapshot; no head/physical-GC gap."""
    from app import console_read_models as rm
    if scope not in {'source', 'wave'} or type(identity) is not int or identity <= 0:
        raise ValueError('Invalid report vector scope')
    _owned(connection, current)
    if (not current['baseline_complete'] or not current['capture_enabled'] or current['state'] != 'SHADOW'
            or not rm.scopes.covers_reader(connection, scope, identity)):
        raise rm.ProjectionUnavailable('Vetores de relatório aguardando cobertura completa.')
    joined = heads.join(generations, (generations.c.tenant_id == heads.c.tenant_id) &
        (generations.c.generation == heads.c.active_generation)).outerjoin(cells,
            (cells.c.tenant_id == generations.c.tenant_id) & (cells.c.generation == generations.c.generation) &
            (cells.c.scope_type == scope) & (cells.c.scope_id == identity))
    row = connection.execute(select(heads.c.enabled, heads.c.version, heads.c.error_code,
        generations.c.generation, generations.c.state, generations.c.policy_hash,
        func.substr(generations.c.policy_json, 1, 2049).label('policy_json'),
        func.substr(cells.c.metrics_json, 1, MAX_PACKET+1).label('metrics_json'))
        .select_from(joined).where(heads.c.tenant_id == current['tenant_id'])).mappings().first()
    try:
        if not row or not row['enabled'] or row['state'] != 'READY' or row['policy_hash'] != policy()[1] or row['error_code']:
            raise ValueError('Report vectors are not current')
        _policy(row['policy_json'], row['policy_hash'])
        values = _decode(row['metrics_json']) if row['metrics_json'] is not None else kernel.empty()
        if not _valid(values) or row['metrics_json'] is not None and not values.get('objects'):
            raise ValueError('Invalid report vector packet')
    except (ValueError, TypeError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Vetores de relatório em preparação ou indisponíveis; nenhum cálculo foi iniciado.') from error
    return dict(generation=row['generation'], version=row['version'], policy_hash=row['policy_hash'],
        values={field: values.get(field, 0) for field in kernel.METRICS})


def diagnostics(connection, current):
    row = head(connection, current['tenant_id'])
    if row is None:
        return dict(enabled=False, head=None, generations=dict(items=[], more=False))
    items = [dict(value) for value in connection.execute(select(generations.c.generation, generations.c.state,
        generations.c.cursor_id, generations.c.gc_scope, generations.c.gc_id, generations.c.created_at)
        .where(generations.c.tenant_id == current['tenant_id'])
        .order_by(generations.c.created_at, generations.c.generation).limit(4)).mappings()]
    return dict(enabled=row['enabled'], head=dict(row), generations=dict(items=items[:3], more=len(items) > 3))
