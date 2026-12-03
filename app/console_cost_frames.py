"""Copy-on-write quantities at one applied Root point, never per-object copies.

The admitted writer starts at reconciled clocks, then preserves each small
source/wave vector before its first later mutation. A driver explicitly freezes
unvisited scopes before pricing them. Copies and Root changes share the caller's
transaction; a failed auxiliary capture aborts only this private frame.

This is not a scheduler, financial-policy validator or publication authority.
SEALED means immutable captured inputs, not a complete published parent report.
"""

import json
import uuid

from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
    String, Table, Text, literal, select, union_all, update)

from app import cost_quantities as math

metadata = MetaData()
heads = Table('console_cost_frame_heads', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('capturing_generation', String(32)))
frames = Table('console_cost_frames', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('basis_version', String(64), nullable=False), Column('quantity_generation', String(32), nullable=False),
    Column('part_mib', Integer, nullable=False), Column('policy_version', Integer, nullable=False),
    Column('reference_at', DateTime(timezone=True), nullable=False), Column('state', String(16), nullable=False),
    Column('membership_version', Integer), Column('wave_frontier', BigInteger),
    Column('created_at', DateTime(timezone=True), nullable=False), Column('ended_at', DateTime(timezone=True)),
    Column('error_code', String(80)),
    Index('ix_console_cost_frame_state', 'tenant_id', 'state', 'created_at', 'generation'))
quantities = Table('console_cost_frame_quantities', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('scope_type', String(16), primary_key=True), Column('scope_id', BigInteger, primary_key=True),
    Column('metrics_json', Text, nullable=False), Column('latest_active_start_us', BigInteger))

METRICS = frozenset(('objects', 'bytes', 'oci_write_operations', 'archive_objects',
    'glacier_bytes', 'deep_archive_bytes', 'unpriced_archive_bytes', 'observed_objects',
    'in_progress_objects', 'observed_closed_byte_us', 'observed_open_bytes',
    'observed_open_byte_start_us', 'unassigned_objects', 'unassigned_bytes'))
MAX_METRICS_BYTES = 16384


class QuantityGenerationRetired(RuntimeError):
    pass


def _owned(connection, current, *, write=False):
    from app import console_read_models as rm
    actual = rm.state(connection)
    if current['tenant_id'] != actual['tenant_id']:
        raise ValueError('Financial frame namespace changed')
    if write and (actual['state'] != 'SHADOW' or not actual['capture_enabled'] or not actual['baseline_complete']):
        raise ValueError('Financial frame baseline is not writable')
    return actual['tenant_id']


def _key(table, tenant, generation):
    return (table.c.tenant_id == tenant) & (table.c.generation == generation)


def head(connection, current):
    tenant = _owned(connection, current)
    return connection.execute(select(heads).where(heads.c.tenant_id == tenant)).mappings().first()


def get(connection, current, generation):
    tenant = _owned(connection, current)
    return connection.execute(select(frames).where(_key(frames, tenant, generation))).mappings().first()


def capturing(connection, current):
    row = head(connection, current)
    if not row or not row['capturing_generation']:
        return None
    frame = get(connection, current, row['capturing_generation'])
    if not frame or frame['state'] != 'CAPTURING':
        raise ValueError('Financial frame head is inconsistent')
    return frame


def _compatible(connection, current, frame):
    from app import console_cost_units as units
    row = units.head(connection, current['tenant_id'])
    gen = units._generation(connection, current['tenant_id'], row['active_generation']) if row else None
    if (not row or not row['enabled'] or not gen or gen['state'] != 'READY' or
            gen['generation'] != frame['quantity_generation'] or gen['part_mib'] != frame['part_mib'] or
            gen['policy_version'] != frame['policy_version'] or units.configuration(connection) != frame['part_mib']):
        raise ValueError('Financial frame quantity generation changed')


def begin(connection, current, *, basis, reference_at):
    from app import console_read_models as rm, console_cost_units as units
    from app import cost_wave_metadata
    from app.console_read_facts import timestamp
    tenant = _owned(connection, current, write=True)
    if not isinstance(basis, str) or len(basis) != 64 or any(char not in '0123456789abcdef' for char in basis):
        raise ValueError('Invalid financial frame basis')
    if capturing(connection, current) is not None:
        raise ValueError('A financial frame is already capturing')
    at = timestamp(reference_at)
    if units.configuration(connection) is None or units.pending(connection, current, at):
        raise ValueError('Financial frame needs reconciled ready quantities')
    row = units.head(connection, tenant)
    gen = units._generation(connection, tenant, row['active_generation'])
    generation = uuid.uuid4().hex
    frontier = connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id == tenant,
        rm.ledger.c.entity_type == 'waves').order_by(rm.ledger.c.entity_id.desc()).limit(1)) or 0
    connection.execute(frames.insert().values(tenant_id=tenant, generation=generation, basis_version=basis,
        quantity_generation=gen['generation'], part_mib=gen['part_mib'], policy_version=gen['policy_version'],
        membership_version=cost_wave_metadata.VERSION, wave_frontier=frontier,
        reference_at=at, state='CAPTURING', created_at=rm.now()))
    rm._upsert(connection, heads, dict(tenant_id=tenant, capturing_generation=generation),
        ('tenant_id',), ('capturing_generation',))
    return dict(get(connection, current, generation))


def _scopes(values):
    result = list(values)
    if len(result) > 4000 or any(not isinstance(key, tuple) or len(key) != 2 or key[0] not in {'source', 'wave'}
            or type(key[1]) is not int or key[1] <= 0 for key in result):
        raise ValueError('Invalid bounded financial frame scopes')
    return sorted(set(result))


def _metrics(raw, at, latest):
    if not isinstance(raw, str) or len(raw) > MAX_METRICS_BYTES:
        raise ValueError('Invalid financial frame quantity packet')
    values = json.loads(raw)
    if not isinstance(values, dict) or not set(values) <= METRICS or any(type(value) is not int or
            (value < 0 and name != 'observed_open_byte_start_us') for name, value in values.items()):
        raise ValueError('Invalid financial frame quantity coefficients')
    if latest is not None and (type(latest) is not int or not values.get('observed_open_bytes', 0)):
        raise ValueError('Financial frame has an orphan active clock')
    observed = math.observed_gib_months(values, at, newest_active_start_us=latest)
    return values, observed


def _live_page(connection, tenant, frame, scope, identities):
    """One bounded statement with PK seeks and a top-one clock seek per ID.

    Do not GROUP BY clocks: a wave can own millions of restore clocks. The
    literal-ID CTE works on PostgreSQL and SQLite; each scalar subquery has a
    constant scope prefix and an indexed identity, including known empty cells.
    """
    from sqlalchemy import func
    from app import console_cost_units as units
    choices = [select(literal(identity).label('scope_id')) for identity in identities]
    wanted = (union_all(*choices) if len(choices) > 1 else choices[0]).cte('frame_scope_ids')
    cell = select(func.substr(units.cells.c.metrics_json, 1, MAX_METRICS_BYTES+1)).where(
        units.cells.c.tenant_id == tenant, units.cells.c.generation == frame['quantity_generation'],
        units.cells.c.scope_type == scope, units.cells.c.scope_id == wanted.c.scope_id).scalar_subquery()
    owner = units.clocks.c.source_id if scope == 'source' else units.clocks.c.wave_id
    latest = select(units.clocks.c.start_us).where(units.clocks.c.tenant_id == tenant,
        units.clocks.c.generation == frame['quantity_generation'], owner == wanted.c.scope_id,
        units.clocks.c.active.is_(True)).order_by(units.clocks.c.start_us.desc(), units.clocks.c.object_id.desc()).limit(1).scalar_subquery()
    return connection.execute(select(wanted.c.scope_id, cell.label('metrics_json'),
        latest.label('latest_active_start_us'))).mappings().all()


def freeze(connection, current, generation, scopes):
    """Writer-only explicit capture, called BEFORE any corresponding mutation.

    Scope IDs are supplied by the owned applied-ledger driver, not by HTTP.
    A missing cell gets a durable empty sentinel; a later insert cannot turn
    that old empty scope into the new scope in an in-progress document.
    """
    from app import console_read_models as rm
    tenant = _owned(connection, current, write=True)
    keys = _scopes(scopes)
    frame = capturing(connection, current)
    if not frame or frame['generation'] != generation:
        raise ValueError('Financial frame changed or is not capturing')
    _compatible(connection, current, frame)
    used = 0
    for scope in ('source', 'wave'):
        identities = [identity for kind, identity in keys if kind == scope]
        for offset in range(0, len(identities), 100):
            page = identities[offset:offset+100]
            present = set(connection.scalars(select(quantities.c.scope_id).where(_key(quantities, tenant, generation),
                quantities.c.scope_type == scope, quantities.c.scope_id.in_(page))))
            missing = [identity for identity in page if identity not in present]
            if not missing:
                continue
            rows = []
            for row in _live_page(connection, tenant, frame, scope, missing):
                raw = row['metrics_json'] if row['metrics_json'] is not None else '{}'
                _metrics(raw, frame['reference_at'], row['latest_active_start_us'])
                rows.append(dict(tenant_id=tenant, generation=generation, scope_type=scope,
                    scope_id=row['scope_id'], metrics_json=raw, latest_active_start_us=row['latest_active_start_us']))
            connection.execute(quantities.insert(), rows)
            used += len(rows)
    return used


def _finish(connection, current, generation, state, error=None):
    from app import console_read_models as rm
    tenant = _owned(connection, current, write=state == 'SEALED')
    frame = get(connection, current, generation)
    if not frame or frame['state'] != 'CAPTURING':
        raise ValueError('Financial frame is not capturing')
    pointer = head(connection, current)
    if not pointer or pointer['capturing_generation'] != generation:
        raise ValueError('Financial frame head changed')
    if state == 'SEALED':
        _compatible(connection, current, frame)
    connection.execute(update(frames).where(_key(frames, tenant, generation)).values(state=state,
        ended_at=rm.now(), error_code=type(error).__name__[:80] if error is not None else None))
    connection.execute(update(heads).where(heads.c.tenant_id == tenant, heads.c.capturing_generation == generation)
        .values(capturing_generation=None))


def seal(connection, current, generation):
    """Stop capturing; document completeness/publication has separate barriers."""
    _finish(connection, current, generation, 'SEALED')


def abort(connection, current, generation, error):
    _finish(connection, current, generation, 'ABORTED', error)


def retire_quantities(connection, tenant, quantity_generation):
    """Retiring a producer cannot leave a capturing frame on unreachable input."""
    from app import console_read_models as rm
    current = rm.state(connection)
    if current['tenant_id'] != tenant:
        raise ValueError('Retired financial frame namespace mismatch')
    frame = capturing(connection, current)
    if frame and frame['quantity_generation'] == quantity_generation:
        abort(connection, current, frame['generation'], QuantityGenerationRetired())


def guarded_freeze(connection, current, quantity_generation, scopes):
    """Failure cannot invalidate healthy live quantities or lose Root input ack."""
    frame = capturing(connection, current)
    if not frame or frame['quantity_generation'] != quantity_generation:
        return 0
    try:
        with connection.begin_nested():
            from app.console_cost_parent_scope import quantities as scoped_quantities
            scopes = scoped_quantities(connection, current, frame, scopes)
            return freeze(connection, current, frame['generation'], scopes)
    except Exception as error:
        abort(connection, current, frame['generation'], error)
        return 0


def read_frozen(connection, current, generation, scope, identity):
    """PK-only immutable input read, no fallback to live cells or repricing."""
    from sqlalchemy import func
    tenant = _owned(connection, current)
    _scopes([(scope, identity)])
    frame = get(connection, current, generation)
    if not frame or frame['state'] not in {'CAPTURING', 'SEALED'}:
        raise ValueError('Financial frame is unavailable')
    row = connection.execute(select(func.substr(quantities.c.metrics_json, 1, MAX_METRICS_BYTES+1),
        quantities.c.latest_active_start_us).where(_key(quantities, tenant, generation),
            quantities.c.scope_type == scope, quantities.c.scope_id == identity)).first()
    if row is None:
        raise ValueError('Financial frame scope has not been frozen')
    values, observed = _metrics(row[0], frame['reference_at'], row[1])
    return dict(metrics=values, observed_gib_months=observed, part_mib=frame['part_mib'],
        policy_version=frame['policy_version'], generation=frame['quantity_generation'],
        frame_generation=generation, reference_at=frame['reference_at'], basis_version=frame['basis_version'])
