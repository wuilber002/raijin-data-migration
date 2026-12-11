"""Complete applied ownership, including timestamp-less and historical objects.

Unlike temporal facts and current-inventory indexes this catalog has no state,
timestamp or revision filter. Root writes it atomically with the ledger. Old
namespaces require explicit finite replay; reads and startup never schedule it.
"""
import json

from sqlalchemy import (BigInteger, Boolean, Column, Index, Integer, MetaData,
    String, Table, delete, func, literal_column, select, update)

VERSION = 1
KINDS = ('waves', 'objects', 'transfer_queue_items', 'transfer_lane_segments',
    'transfer_lane_measurements', 'transfer_dispatch_batches')
MAX_PAYLOAD = 65536
metadata = MetaData()
rows = Table('console_completion_membership', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('entity_type', String(64), primary_key=True),
    Column('entity_id', BigInteger, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('valid', Boolean, nullable=False), Column('source_id', BigInteger), Column('wave_id', BigInteger),
    Index('ix_console_completion_membership_source', 'tenant_id', 'entity_type', 'source_id', 'entity_id'),
    Index('ix_console_completion_membership_wave', 'tenant_id', 'entity_type', 'wave_id', 'entity_id'))
# Literal contract constant keeps the partial index usable even after the
# driver switches this repeated six-kind lookup to a generic prepared plan.
INCOMPATIBLE = (rows.c.protocol != literal_column(str(VERSION))) | rows.c.source_id.is_(None) | rows.c.valid.is_(False)
Index('ix_console_completion_membership_invalid', rows.c.tenant_id, rows.c.entity_type, rows.c.entity_id,
    postgresql_where=INCOMPATIBLE, sqlite_where=INCOMPATIBLE)
replays = Table('console_completion_membership_replays', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('entity_type', String(64), primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('cursor_id', BigInteger, nullable=False), Column('ceiling_id', BigInteger, nullable=False),
    Column('done', Boolean, nullable=False))


def _key(table, current, kind):
    return table.c.tenant_id == current['tenant_id'], table.c.entity_type == kind


def _control(connection, current, kind):
    return connection.execute(select(replays).where(*_key(replays, current, kind))).mappings().first()


def _protected(connection, current):
    """Read the same six coverage witnesses once, within the Root transaction.

    This is not coverage memoization: a later batch/rollback always rereads.
    Missing witnesses retain the previous write semantics; malformed/future
    witnesses still protect their entire kind, including removals.
    """
    return {row['entity_type'] for row in connection.execute(select(replays).where(
        replays.c.tenant_id == current['tenant_id'], replays.c.entity_type.in_(KINDS))).mappings()
        if not _known(row, current)}


def _known(row, current):
    return bool(row and row['protocol'] == VERSION and row['root_generation'] == current['generation']
        and type(row['cursor_id']) is int and type(row['ceiling_id']) is int
        and 0 <= row['cursor_id'] <= row['ceiling_id'] < 2**63
        and type(row['done']) is bool and (not row['done'] or row['cursor_id'] == row['ceiling_id']))


def prepare_empty(connection, current):
    """Explicit cold activation only: constant empty-namespace coverage proof."""
    from app import console_read_models as rm
    # A candidate is prepared before its slot is active, under the same Root
    # lock as its creation. Do not consult the active slot for its identity.
    rm.generation_context.require_active()
    actual = connection.execute(select(rm.control.c.generation).where(
        rm.control.c.tenant_id == current['tenant_id'])).scalar_one()
    if actual != current['generation']:
        raise ValueError('Completion membership belongs to another generation')
    if any(connection.execute(select(table.c.tenant_id).where(table.c.tenant_id == current['tenant_id'])
            .limit(1)).first() for table in (rm.ledger, rows, replays)):
        return False  # Never certify an existing or future namespace as empty.
    connection.execute(replays.insert(), [dict(tenant_id=current['tenant_id'], entity_type=kind,
        protocol=VERSION, root_generation=current['generation'], cursor_id=0, ceiling_id=0, done=True)
        for kind in KINDS])
    return True


def sync(connection, current, changes):
    """All six entity kinds, regardless of state, revision and event dates."""
    from app import console_read_models as rm
    selected = {key:value for key, value in changes.items() if key[0] in KINDS}
    if not selected: return
    rm.failure_groups._owned(connection, current)
    future = {(row.entity_type, row.entity_id) for row in connection.execute(
        select(rows.c.entity_type, rows.c.entity_id).where(rows.c.tenant_id == current['tenant_id'],
            rm.entity_predicate(rows, selected), rows.c.protocol != VERSION))}
    protected = _protected(connection, current)
    output, removed = [], []
    for (kind, identity), value in selected.items():
        if (kind, identity) in future or kind in protected: continue
        if value is None:
            removed.append((kind, identity))
            continue
        source = value.get('s') if isinstance(value, dict) else None
        wave = value.get('w') if isinstance(value, dict) else None
        valid_source = type(source) is int and 0 < source < 2**63
        valid_wave = wave is None or type(wave) is int and 0 < wave < 2**63
        output.append(dict(tenant_id=current['tenant_id'], entity_type=kind, entity_id=identity,
            protocol=VERSION, valid=valid_source and valid_wave,
            source_id=source if valid_source else None, wave_id=wave if valid_wave else None))
    if output:
        rm._upsert(connection, rows, output, ('tenant_id', 'entity_type', 'entity_id'),
            ('protocol', 'valid', 'source_id', 'wave_id'), bulk_parameters=True,
            skip_unchanged=True)
    if removed:
        connection.execute(delete(rows).where(rows.c.tenant_id == current['tenant_id'], rm.entity_predicate(rows, removed)))


def request(connection, current):
    """Freeze six applied-ledger frontiers, not a domain scan or inbox drain."""
    from app import console_completion_frames as frames, console_read_models as rm
    frames._check(connection, current)
    with connection.begin_nested():
        for kind in KINDS:
            control = _control(connection, current, kind)
            if control:
                if not _known(control, current):
                    raise rm.ProjectionUnavailable('Cobertura de pertencimento incompatível; dados preservados.')
                continue
            ceiling = connection.scalar(select(rm.ledger.c.entity_id).where(*_key(rm.ledger, current, kind))
                .order_by(rm.ledger.c.entity_id.desc()).limit(1)) or 0
            connection.execute(replays.insert().values(tenant_id=current['tenant_id'], entity_type=kind,
                protocol=VERSION, root_generation=current['generation'], cursor_id=0, ceiling_id=ceiling, done=False))
        frames._check(connection, current)


def _next(connection, current):
    if current['state'] != 'SHADOW' or not current['baseline_complete'] or not current['capture_enabled']:
        return None
    for kind in KINDS:
        control = _control(connection, current, kind)
        if _known(control, current) and not control['done']: return kind, control
    return None


def work_pending(connection, current):
    return _next(connection, current) is not None


def diagnostics(connection, current):
    """Six fixed control keys; no inventory, COUNT or implicit preparation."""
    kinds = {}
    for kind in KINDS:
        row = _control(connection, current, kind)
        state = 'INCOMPATIBLE'
        if _known(row, current):
            state = ('APPLIED' if _compatible(connection, current, kind) else 'INCOMPATIBLE_INDEX') if row['done'] else 'PENDING'
        kinds[kind] = None if row is None else dict(row, state=state)
    return dict(protocol=VERSION, readers_enabled=False, kinds=kinds)


def prepare(engine):
    """Explicit administration freezes finite frontiers, Root pays the pages."""
    import time
    from app import console_read_models as rm, console_generation_admin as admin
    rm.generation_context.require_active()
    with admin.admitted(engine), rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):
            raise rm.ProjectionUnavailable('Aguarde o checkpoint atual do Root.')
        rm.generation_rebuild.require_idle(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+2)
        current = rm.state(connection)
        if current['state'] != 'SHADOW' or not current['baseline_complete'] or not current['capture_enabled']:
            raise rm.ProjectionUnavailable('Pertencimento aguarda baseline e captura ativos.')
        request(connection, current)
        return diagnostics(connection, current)


def guarded_advance(connection, current, limit):
    """Bounded direct applied-ledger replay; cursor and index commit together."""
    from app import console_completion_frames as frames, console_read_models as rm
    frames._check(connection, current, limit)
    try:
        with connection.begin_nested():
            pending = _next(connection, current)
            if pending is None: return 0
            kind, control = pending
            page = list(connection.execute(select(rm.ledger.c.entity_id,
                func.substr(rm.ledger.c.payload_json, 1, MAX_PAYLOAD+1)).where(*_key(rm.ledger, current, kind),
                    rm.ledger.c.entity_id > control['cursor_id'], rm.ledger.c.entity_id <= control['ceiling_id'])
                .order_by(rm.ledger.c.entity_id).limit(limit)))
            changes = {}
            for identity, raw in page:
                try:
                    value = json.loads(raw) if len(raw) <= MAX_PAYLOAD else {}
                except (ValueError, TypeError, RecursionError): value = {}
                changes[kind, identity] = value if isinstance(value, dict) else {}
            sync(connection, current, changes)
            done = len(page) < limit
            connection.execute(update(replays).where(*_key(replays, current, kind)).values(
                cursor_id=control['ceiling_id'] if done else page[-1][0], done=done))
            frames._check(connection, current, limit)
            return max(1, len(page))
    except rm.ProjectionUnavailable:
        return 0


def _compatible(connection, current, kind):
    return connection.execute(select(rows.c.entity_id).where(*_key(rows, current, kind), INCOMPATIBLE).limit(1)).first() is None


def ready(connection, current):
    if not current['baseline_complete']: return False
    for kind in KINDS:
        control = _control(connection, current, kind)
        if not _known(control, current) or not control['done']: return False
        if not _compatible(connection, current, kind): return False
    return True
