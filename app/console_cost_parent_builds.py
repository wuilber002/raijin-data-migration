"""Transactional staging primitives for paged financial parent documents.

Not a scheduler, HTTP reader or publication authority. The admitted root writer
supplies a verified financial basis and priced waves from its applied quantity
view. A sealed candidate remains private until that writer rechecks financial
readiness and atomically publishes a document pointer. Published parts are not
edited in place; source/project rebuilds can therefore retain their last valid
complete result while another candidate is prepared.
"""

import json
import math as numeric
import uuid

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, MetaData, func,
    String, Table, Text, delete, select, update)

from app import cost_aggregates as math

metadata = MetaData()
generations = Table('console_cost_parent_generations', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('scope_type', String(16), nullable=False), Column('scope_id', BigInteger, nullable=False),
    Column('basis_version', String(64), nullable=False), Column('reference_at', DateTime(timezone=True), nullable=False),
    Column('state', String(16), nullable=False), Column('cursor_id', BigInteger, nullable=False),
    Column('enumerated', Boolean, nullable=False), Column('revision', BigInteger, nullable=False),
    Column('metrics_json', Text, nullable=False), Column('created_at', DateTime(timezone=True), nullable=False),
    Column('sealed_at', DateTime(timezone=True)),
    Index('ix_console_cost_parent_scope', 'tenant_id', 'scope_type', 'scope_id', 'state', 'generation'))
Index('ix_console_cost_parent_work', generations.c.tenant_id, generations.c.state,
    generations.c.scope_type, generations.c.scope_id, generations.c.generation)
parts = Table('console_cost_parent_parts', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('wave_id', BigInteger, primary_key=True), Column('packet_json', Text, nullable=False),
    Column('row_json', Text, nullable=False), Column('row_hash', String(64)))
dirty = Table('console_cost_parent_dirty', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('wave_id', BigInteger, primary_key=True))


def _owned(connection, current, *, write=False):
    from app import console_read_models as rm
    actual = rm.state(connection)
    if current['tenant_id'] != actual['tenant_id']:
        raise ValueError('Parent cost namespace mismatch')
    if write and (actual['state'] != 'SHADOW' or not actual['capture_enabled'] or not actual['baseline_complete']):
        raise ValueError('Parent cost baseline is not writable')
    return current['tenant_id']


def _key(table, tenant, generation):
    return (table.c.tenant_id == tenant) & (table.c.generation == generation)


def get(connection, current, generation):
    tenant = _owned(connection, current)
    return connection.execute(select(generations).where(_key(generations, tenant, generation))).mappings().first()


def _basis(value):
    if not isinstance(value, str) or len(value) != 64 or any(char not in '0123456789abcdef' for char in value):
        raise ValueError('Invalid parent cost basis')


def _building(connection, current, generation, basis):
    _owned(connection, current, write=True)
    _basis(basis)
    row = get(connection, current, generation)
    if row is None or row['state'] != 'BUILDING' or row['basis_version'] != basis:
        raise ValueError('Parent cost candidate changed or is not writable')
    return row


def _identities(identities, limit):
    values = list(identities)
    if type(limit) is not int or not 1 <= limit <= 1000 or len(values) > limit or any(
            type(identity) is not int or identity <= 0 for identity in values) or values != sorted(set(values)):
        raise ValueError('Invalid bounded parent cost page')
    return values


def begin(connection, current, *, scope, identity, basis, reference_at):
    from app import console_read_models as rm
    from app.console_read_facts import timestamp
    tenant = _owned(connection, current, write=True)
    _basis(basis)
    if (scope not in {'source', 'project'} or type(identity) is not int or identity <= 0 or
            current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']):
        raise ValueError('Parent cost baseline or scope is not ready')
    generation = uuid.uuid4().hex
    connection.execute(generations.insert().values(tenant_id=tenant, generation=generation,
        scope_type=scope, scope_id=identity, basis_version=basis, reference_at=timestamp(reference_at),
        state='BUILDING', cursor_id=0, enumerated=False, revision=0, metrics_json=rm.dumps(math.empty()), created_at=rm.now()))
    return dict(get(connection, current, generation))


def _apply(connection, row, identities, estimates):
    """Exactly compensate one bounded page; the caller advances its cursor."""
    from app import console_read_models as rm
    if not set(estimates) <= set(identities) or any(type(identity) is not int for identity in estimates):
        raise ValueError('Parent estimate was not selected by its page')
    packets = {}
    for identity, estimate in estimates.items():
        packet = math.contribution(estimate)
        if packet['wave_id'] != identity:
            raise ValueError('Parent estimate has a different wave identity')
        packets[identity] = packet
    condition = _key(parts, row['tenant_id'], row['generation'])
    previous = dict(connection.execute(select(parts.c.wave_id, parts.c.packet_json).where(
        condition, parts.c.wave_id.in_(identities))).all()) if identities else {}
    values = json.loads(row['metrics_json'])
    math.validate(values)
    changed, upserts, removed = False, [], []
    for identity in identities:
        old = json.loads(previous[identity]) if identity in previous else None
        new = packets.get(identity)
        if old == new:
            continue
        if old is not None:
            values = math.combine(values, old, sign=-1)
        if new is not None:
            values = math.combine(values, new)
            from app.console_cost_inputs import digest
            public_row = math.wave_row(new)
            upserts.append(dict(tenant_id=row['tenant_id'], generation=row['generation'], wave_id=identity,
                packet_json=rm.dumps(new), row_json=rm.dumps(public_row), row_hash=digest(public_row)))
        else:
            removed.append(identity)
        changed = True
    if upserts:
        rm._upsert(connection, parts, upserts, ('tenant_id', 'generation', 'wave_id'),
            ('packet_json', 'row_json', 'row_hash'), bulk_parameters=True)
    if removed:
        connection.execute(delete(parts).where(condition, parts.c.wave_id.in_(removed)))
    if changed:
        connection.execute(update(generations).where(_key(generations, row['tenant_id'], row['generation']))
            .values(metrics_json=rm.dumps(values), revision=generations.c.revision+1))
    return values


def feed_page(connection, current, generation, *, basis, expected_cursor, identities, estimates, limit, done):
    row = _building(connection, current, generation, basis)
    identities = _identities(identities, limit)
    if (type(expected_cursor) is not int or expected_cursor != row['cursor_id'] or row['enumerated'] or
            type(done) is not bool or any(identity <= expected_cursor for identity in identities) or
            (not identities and not done)):
        raise ValueError('Stale or invalid parent cost cursor')
    _apply(connection, row, identities, estimates)
    connection.execute(update(generations).where(_key(generations, row['tenant_id'], generation))
        .values(cursor_id=identities[-1] if identities else expected_cursor, enumerated=done))
    return max(1, len(identities))  # EOF/checkpoint writes also consume a unit.


def mark_dirty(connection, current, generation, *, basis, identities):
    """Above-cursor changes are seen later, except after EOF; all coalesce."""
    row = _building(connection, current, generation, basis)
    identities = _identities(identities, 1000)
    behind = [identity for identity in identities if row['enumerated'] or identity <= row['cursor_id']]
    if behind:
        if connection.dialect.name == 'postgresql':
            from sqlalchemy.dialects.postgresql import insert
        elif connection.dialect.name == 'sqlite':
            from sqlalchemy.dialects.sqlite import insert
        else:
            raise ValueError('Unsupported parent cost database')
        connection.execute(insert(dirty).values([dict(tenant_id=row['tenant_id'], generation=generation, wave_id=identity)
            for identity in behind]).on_conflict_do_nothing(index_elements=['tenant_id', 'generation', 'wave_id']))
    return len(behind)


def pending_page(connection, current, generation, *, basis, limit):
    _identities([], limit)
    row = _building(connection, current, generation, basis)
    return list(connection.scalars(select(dirty.c.wave_id).where(_key(dirty, row['tenant_id'], generation))
        .order_by(dirty.c.wave_id).limit(limit)))


def correct_page(connection, current, generation, *, basis, identities, estimates, limit):
    row = _building(connection, current, generation, basis)
    identities = _identities(identities, limit)
    known = list(connection.scalars(select(dirty.c.wave_id).where(_key(dirty, row['tenant_id'], generation),
        dirty.c.wave_id.in_(identities)).order_by(dirty.c.wave_id))) if identities else []
    if identities != known:
        raise ValueError('Parent corrections require an existing dirty identity')
    _apply(connection, row, identities, estimates)
    if identities:
        connection.execute(delete(dirty).where(_key(dirty, row['tenant_id'], generation), dirty.c.wave_id.in_(identities)))
    return len(identities)


def seal(connection, current, generation, *, basis):
    """Private staging milestone only, never a Root snapshot publication."""
    from app import console_read_models as rm
    row = _building(connection, current, generation, basis)
    if not row['enumerated'] or connection.execute(select(dirty.c.wave_id).where(
            _key(dirty, row['tenant_id'], generation)).limit(1)).first():
        raise ValueError('Parent cost enumeration or corrections are pending')
    math.validate(json.loads(row['metrics_json']))
    connection.execute(update(generations).where(_key(generations, row['tenant_id'], generation))
        .values(state='SEALED', sealed_at=rm.now()))
    return dict(get(connection, current, generation))


def read_sealed_page(connection, current, generation, *, after_wave_id=0, limit=200, require_proof=False):
    """Only stored public rows, in a bounded PK page; no financial calculation.

    A future public reader still has to authorize its scope, select a published
    pointer and validate the document envelope. Knowing a private staging UUID
    is not a publication permission. This primitive never exposes partial rows.
    """
    _identities([], limit)
    if type(after_wave_id) is not int or after_wave_id < 0:
        raise ValueError('Invalid parent document row cursor')
    row = get(connection, current, generation)
    if row is None or row['state'] != 'SEALED':
        raise ValueError('Parent document is not sealed')
    result = []
    for identity, raw, proof in connection.execute(select(parts.c.wave_id,
            func.substr(parts.c.row_json, 1, 4097), func.substr(parts.c.row_hash, 1, 65)).where(
            _key(parts, row['tenant_id'], generation), parts.c.wave_id > after_wave_id)
            .order_by(parts.c.wave_id).limit(limit)):
        if not isinstance(raw, str) or len(raw) > 4096:
            raise ValueError('Invalid stored parent document row')
        value = json.loads(raw)
        from app.console_cost_inputs import digest
        if (require_proof or proof is not None) and digest(value) != proof:
            raise ValueError('Stored parent document row proof changed')
        if (not isinstance(value, dict) or set(value) != {'wave_id', 'one_time', 'complete'} or
                type(value['wave_id']) is not int or value['wave_id'] != identity or type(value['complete']) is not bool):
            raise ValueError('Invalid stored parent document row')
        amount = value['one_time']
        try:
            valid = amount is None or (type(amount) in (int, float) and amount >= 0 and numeric.isfinite(amount))
        except OverflowError:
            valid = False
        if not valid:
            raise ValueError('Invalid stored parent document amount')
        result.append(value)
    return result
