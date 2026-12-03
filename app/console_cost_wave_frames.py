"""Bounded, reversible wave membership at a financial frame's applied point.

Before-images include explicit absence: max-ID alone is not a snapshot when a
transaction can reserve a low ID and commit late. Owner-index pages merge the
live applied facts with old owners of deleted/reparented waves. The cursor pays
for candidates later excluded by a before-image; it never spins on such IDs.
No original inventory/queue, prices or provider calls belong here.
"""

import json

from sqlalchemy import BigInteger, Column, Index, MetaData, String, Table, Text, func, select, update

from app import console_cost_frames as frames, cost_wave_metadata as policy

metadata = MetaData()
copies = Table('console_cost_frame_waves', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('wave_id', BigInteger, primary_key=True), Column('source_id', BigInteger), Column('packet_json', Text),
    Index('ix_console_cost_frame_wave_owner', 'tenant_id', 'generation', 'source_id', 'wave_id'))
MAX_PACKET_BYTES = 1024
MAX_LEDGER_BYTES = 8192


def _frame(connection, current, generation, *, write=False):
    frames._owned(connection, current, write=write)
    row = frames.capturing(connection, current) if write else frames.get(connection, current, generation)
    if not row or row['generation'] != generation or row['state'] not in {'CAPTURING', 'SEALED'}:
        raise ValueError('Financial wave frame changed or is unavailable')
    if (type(row['membership_version']) is not int or row['membership_version'] != policy.VERSION
            or type(row['wave_frontier']) is not int or row['wave_frontier'] < 0):
        raise policy.WaveMetadataUpgradePending('Financial wave frame has an older membership policy')
    return row


def _ids(identities):
    values = list(identities)
    if len(values) > 1000 or any(type(identity) is not int or identity <= 0 for identity in values):
        raise ValueError('Invalid bounded financial wave IDs')
    return sorted(set(values))


def _before(value):
    if value is None:
        return None
    if isinstance(value, str):
        if len(value) > MAX_LEDGER_BYTES:
            raise ValueError('Oversized applied financial wave metadata')
        value = json.loads(value)
    return policy.packet(value)


def _read_copies(connection, frame, identities):
    return {identity:(owner, raw) for identity, owner, raw in connection.execute(select(copies.c.wave_id,
        copies.c.source_id, func.substr(copies.c.packet_json, 1, MAX_PACKET_BYTES+1)).where(
            frames._key(copies, frame['tenant_id'], frame['generation']), copies.c.wave_id.in_(identities)))} if identities else {}


def _decode(owner, raw):
    if raw is None:
        if owner is not None:
            raise ValueError('Absent financial wave has an owner')
        return None
    if not isinstance(raw, str) or len(raw) > MAX_PACKET_BYTES:
        raise ValueError('Invalid frozen financial wave packet size')
    packet = policy.validate(json.loads(raw))
    if type(owner) is not int or packet['source_id'] != owner:
        raise ValueError('Frozen financial wave ownership changed')
    return packet


def _store(connection, frame, values):
    from app import console_read_models as rm
    if values:
        connection.execute(copies.insert(), [dict(tenant_id=frame['tenant_id'], generation=frame['generation'],
            wave_id=identity, source_id=packet['source_id'] if packet is not None else None,
            packet_json=rm.dumps(packet) if packet is not None else None) for identity, packet in values.items()])


def observe(connection, current, after, before):
    """Called with Root's exact before/after ledger batch in its transaction."""
    identities = _ids([identity for kind, identity in after if kind == 'waves'])
    if not identities:
        return 0
    frame = frames.capturing(connection, current)
    if not frame:
        return 0
    try:
        with connection.begin_nested():
            frame = _frame(connection, current, frame['generation'], write=True)
            identities = [identity for identity in identities if identity <= frame['wave_frontier']]
            saved = _read_copies(connection, frame, identities)
            values, owner_candidates = {}, {}
            for identity in identities:
                if identity in saved:
                    _decode(*saved[identity])
                    continue
                old = _before(before.get(('waves', identity)))
                new = _before(after[('waves', identity)])
                if old != new:
                    values[identity] = old
                    owner_candidates[identity] = {packet['source_id'] for packet in (old, new) if packet is not None}
            from app.console_cost_parent_scope import wave_changes
            values = wave_changes(connection, current, frame, values, owner_candidates)
            _store(connection, frame, values)
        return len(values)
    except Exception as error:
        frames.abort(connection, current, frame['generation'], error)
        return 0


def freeze(connection, current, generation, identities):
    """Explicit writer input capture before a selected wave is priced."""
    from app import console_read_models as rm
    frame = _frame(connection, current, generation, write=True)
    identities = _ids(identities)
    saved = _read_copies(connection, frame, identities)
    for value in saved.values():
        _decode(*value)
    missing = [identity for identity in identities if identity not in saved]
    inside = [identity for identity in missing if identity <= frame['wave_frontier']]
    applied = {identity:raw for identity, raw in connection.execute(select(rm.ledger.c.entity_id,
        func.substr(rm.ledger.c.payload_json, 1, MAX_LEDGER_BYTES+1)).where(rm.ledger.c.tenant_id == frame['tenant_id'],
            rm.ledger.c.entity_type == 'waves', rm.ledger.c.entity_id.in_(inside)))} if inside else {}
    values = {identity:_before(applied.get(identity)) for identity in missing}
    _store(connection, frame, values)
    return len(values)


def read_frozen(connection, current, generation, identity):
    frame = _frame(connection, current, generation)
    _ids([identity])
    values = _read_copies(connection, frame, [identity])
    if identity not in values:
        raise ValueError('Financial wave metadata has not been frozen')
    return _decode(*values[identity])


def source_page(connection, current, generation, *, source_id, after=0, limit=100):
    """Peek one bounded union of owner-index candidates, not live policy data."""
    from app import console_read_models as rm
    frame = _frame(connection, current, generation, write=True)
    if (type(source_id) is not int or source_id <= 0 or type(after) is not int or after < 0
            or type(limit) is not int or not 1 <= limit <= 1000):
        raise ValueError('Invalid financial wave owner cursor')
    live = list(connection.scalars(select(rm.facts.facts.c.entity_id).where(
        rm.facts.facts.c.tenant_id == frame['tenant_id'], rm.facts.facts.c.entity_type == 'waves',
        rm.facts.facts.c.source_id == source_id, rm.facts.facts.c.entity_id > after,
        rm.facts.facts.c.entity_id <= frame['wave_frontier']).order_by(rm.facts.facts.c.entity_id).limit(limit)))
    old = list(connection.scalars(select(copies.c.wave_id).where(
        frames._key(copies, frame['tenant_id'], generation), copies.c.source_id == source_id,
        copies.c.wave_id > after, copies.c.wave_id <= frame['wave_frontier']).order_by(copies.c.wave_id).limit(limit)))
    identities = sorted(set(live+old))
    done = len(live) < limit and len(old) < limit and len(identities) <= limit
    identities = identities[:limit]
    return dict(identities=identities, cursor_id=identities[-1] if identities else after,
        done=done, used=max(1, len(identities)))


def advance_source_page(connection, current, generation, *, source_id, after=0, limit=100):
    page = source_page(connection, current, generation, source_id=source_id, after=after, limit=limit)
    freeze(connection, current, generation, page['identities'])
    frame = _frame(connection, current, generation, write=True)
    saved = _read_copies(connection, frame, page['identities'])
    values = {identity:_decode(*saved[identity]) for identity in page['identities']}
    return dict(page, packets={identity:value for identity, value in values.items()
        if value is not None and value['source_id'] == source_id})


def prepare_upgrade(connection):
    """Checkpoint reset only; replay wave metadata, never reenumerate objects."""
    from app import console_read_models as rm
    rm.generation_context.require_active()
    owners = list(connection.scalars(select(rm.control.c.tenant_id).where(rm.control.c.id.in_([1, 2]))))
    if owners:
        connection.execute(update(rm.facts.checkpoint).where(rm.facts.checkpoint.c.tenant_id.in_(owners),
            rm.facts.checkpoint.c.entity_type == 'waves').values(cursor_id=0, done=False))
