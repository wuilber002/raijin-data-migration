"""Applied reverse segment/queue membership with same-point before-images.

Numeric rows only. LIVE is not a snapshot; a bound marker authorizes its COW
union while the context captures. New points materialize each consumed input
in that same producer transaction. ID zero is reserved for the marker. Closed
reads require a sealed manifest and a completed parent, never a LIVE fallback.
"""
import json

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer,
    MetaData, String, Table, delete, func, literal_column, select, tuple_, update)

from app import console_completion_geometry as geometry, console_completion_windows as windows
from app import console_completion_inputs as inputs

VERSION = 1
MATERIALIZED_MARKER = 2  # Data rows/LIVE retain their v1 contract.
LIVE = '0'*32
KIND = 'transfer_lane_segments'
MAX_PARENTS = 64
metadata = MetaData()
rows = Table('console_completion_queue_links', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('segment_id', BigInteger, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('present', Boolean, nullable=False), Column('valid', Boolean, nullable=False),
    Column('queue_id', BigInteger), Column('started_at', DateTime(timezone=True)),
    Column('root_generation', String(32)), Column('ceiling_id', BigInteger),
    Index('ix_completion_queue_links_parent', 'tenant_id', 'generation', 'queue_id', 'segment_id'))
BAD = ((rows.c.protocol != literal_column(str(VERSION))) | rows.c.present.is_(False)
    | rows.c.valid.is_(False) | rows.c.queue_id.is_(None) | (rows.c.queue_id <= 0)
    | rows.c.started_at.is_(None) | (rows.c.segment_id <= 0)
    | rows.c.root_generation.is_not(None) | rows.c.ceiling_id.is_not(None))
Index('ix_completion_queue_links_bad', rows.c.tenant_id, rows.c.generation, rows.c.segment_id,
    postgresql_where=BAD, sqlite_where=BAD)
replays = Table('console_completion_queue_replays', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False), Column('cursor_id', BigInteger, nullable=False),
    Column('ceiling_id', BigInteger, nullable=False), Column('done', Boolean, nullable=False))


def _key(current, generation):
    return rows.c.tenant_id == current['tenant_id'], rows.c.generation == generation


def _control(connection, current):
    return connection.execute(select(replays).where(replays.c.tenant_id == current['tenant_id'])).mappings().first()


def _known(control, current):
    return bool(control and control['protocol'] == VERSION and control['root_generation'] == current['generation']
        and type(control['cursor_id']) is int and type(control['ceiling_id']) is int
        and 0 <= control['cursor_id'] <= control['ceiling_id'] <= windows.MAX_COUNT
        and type(control['done']) is bool and (not control['done'] or control['cursor_id'] == control['ceiling_id']))


def _geometry(connection, current, ids):
    return {row['entity_id']:dict(row) for row in connection.execute(select(geometry.rows).where(
        geometry.rows.c.tenant_id == current['tenant_id'], geometry.rows.c.entity_type == KIND,
        geometry.rows.c.entity_id.in_(ids))).mappings()} if ids else {}


def _stored(connection, current, generation, ids):
    return {row['segment_id']:dict(row) for row in connection.execute(select(rows).where(*_key(current, generation),
        rows.c.segment_id.in_(ids))).mappings()} if ids else {}


def prepare_empty(connection, current):
    """Constant certificate only for explicit creation of an empty namespace."""
    from app import console_read_models as rm
    rm.generation_context.require_active()
    actual = connection.scalar(select(rm.control.c.generation).where(rm.control.c.tenant_id == current['tenant_id']))
    if actual != current['generation']: raise ValueError('Queue links belong to another Root generation')
    if (_control(connection, current) or connection.execute(select(rows.c.segment_id).where(
            rows.c.tenant_id == current['tenant_id']).limit(1)).first()
            or connection.execute(select(geometry.rows.c.entity_id).where(geometry.rows.c.tenant_id == current['tenant_id'],
                geometry.rows.c.entity_type == KIND).limit(1)).first()
            or connection.execute(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id == current['tenant_id'],
                rm.ledger.c.entity_type == KIND).limit(1)).first()):
        return False
    connection.execute(replays.insert().values(tenant_id=current['tenant_id'], protocol=VERSION,
        root_generation=current['generation'], cursor_id=0, ceiling_id=0, done=True))
    return True


def ready(connection, current):
    control = _control(connection, current)
    return bool(_known(control, current) and control['done'] and geometry.ready(connection, current, KIND)
        and connection.execute(select(rows.c.segment_id).where(*_key(current, LIVE), BAD).limit(1)).first() is None)


def request(connection, current):
    from app import console_completion_frames as frames, console_read_models as rm
    frames._check(connection, current)
    control = _control(connection, current)
    if control:
        if not _known(control, current):
            raise rm.ProjectionUnavailable('Cobertura reversa incompatível; checkpoint preservado.')
        return
    if not geometry.ready(connection, current, KIND):
        raise rm.ProjectionUnavailable('Vínculos reversos aguardam cobertura geométrica completa.')
    ceiling = connection.scalar(select(geometry.rows.c.entity_id).where(geometry.rows.c.tenant_id == current['tenant_id'],
        geometry.rows.c.entity_type == KIND).order_by(geometry.rows.c.entity_id.desc()).limit(1)) or 0
    connection.execute(replays.insert().values(tenant_id=current['tenant_id'], protocol=VERSION,
        root_generation=current['generation'], cursor_id=0, ceiling_id=ceiling, done=False))
    frames._check(connection, current)


def work_pending(connection, current):
    control = _control(connection, current)
    return bool(_known(control, current) and not control['done'] and current['state'] == 'SHADOW'
        and current['capture_enabled'] and current['baseline_complete'] and geometry.ready(connection, current, KIND))


def _marker(connection, current, generation):
    from app import console_read_models as rm
    marker = _stored(connection, current, generation, [0]).get(0)
    if (not marker or type(marker['protocol']) is not int or marker['protocol'] not in {VERSION,MATERIALIZED_MARKER}
            or marker['present'] is not False or marker['valid'] is not True
            or marker['queue_id'] is not None or marker['started_at'] is not None
            or marker['root_generation'] != current['generation'] or type(marker['ceiling_id']) is not int
            or not 0 <= marker['ceiling_id'] <= windows.MAX_COUNT):
        raise rm.ProjectionUnavailable('Ponto dos vínculos reversos não foi certificado; dados preservados.')
    return marker


def bind(connection, current, context):
    from app import console_completion_frames as frames, console_read_models as rm
    frames._check(connection, current)
    if context['state'] != 'CAPTURING' or not context['global_coverage'] or not ready(connection, current):
        raise rm.ProjectionUnavailable('Contexto aguarda cobertura reversa global.')
    connection.execute(rows.insert().values(tenant_id=current['tenant_id'], generation=context['generation'],
        segment_id=0, protocol=MATERIALIZED_MARKER, present=False, valid=True, queue_id=None, started_at=None,
        root_generation=current['generation'], ceiling_id=context['frontiers'][KIND]))


def _capture(connection, current, ids, previous):
    from app import console_completion_contexts as contexts
    head = contexts._head(connection, current)
    if not head or head['protocol'] != contexts.VERSION or not head['capturing_generation']: return
    generation = head['capturing_generation']
    # Contexts created before this feature have no marker and cannot consume
    # this reverse index. Never manufacture a witness at a later point.
    if not _stored(connection, current, generation, [0]): return
    marker = _marker(connection, current, generation)
    context = contexts._get(connection, current, generation)
    if context['state'] != 'CAPTURING' or marker['ceiling_id'] != context['frontiers'][KIND]: return
    selected = [identity for identity in ids if identity <= marker['ceiling_id']]
    saved = _stored(connection, current, generation, selected)
    output = []
    for identity in selected:
        if identity in saved: continue
        value = previous.get(identity)
        output.append(dict(value, generation=generation) if value else dict(tenant_id=current['tenant_id'],
            generation=generation, segment_id=identity, protocol=VERSION, present=False, valid=True,
            queue_id=None, started_at=None, root_generation=None, ceiling_id=None))
    if output: connection.execute(rows.insert(), output)


def sync(connection, current, changes):
    """After geometry replacement, before Root commits; COW still sees old links."""
    from app import console_read_models as rm
    ids = [identity for kind, identity in changes if kind == KIND]
    if not ids: return
    rm.failure_groups._owned(connection, current)
    control = _control(connection, current)
    if control and not _known(control, current): return
    previous = _stored(connection, current, LIVE, ids)
    _capture(connection, current, ids, previous)
    geometry_rows = _geometry(connection, current, ids)
    payloads = {identity:value for (kind, identity), value in changes.items() if kind == KIND and isinstance(value, dict)}
    missing = [identity for identity in ids if identity not in payloads]
    if missing:
        for identity, raw in connection.execute(select(rm.ledger.c.entity_id, func.substr(rm.ledger.c.payload_json, 1, 65537))
                .where(rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == KIND,
                    rm.ledger.c.entity_id.in_(missing))):
            try: payloads[identity] = json.loads(raw) if len(raw) <= 65536 else {}
            except (ValueError, TypeError, RecursionError): payloads[identity] = {}
    output, removed = [], []
    for identity in ids:
        if identity in previous and previous[identity]['protocol'] != VERSION: continue
        row = geometry_rows.get(identity)
        if row is None:
            removed.append(identity)
            continue
        queue, started = row['queue_item_id'], row['started_at']
        valid = (row['protocol'] == geometry.VERSION and row['valid'] is True
            and type(queue) is int and 0 < queue <= windows.MAX_COUNT and started is not None)
        try:
            packet = inputs.packet(KIND, payloads.get(identity, {}))
            valid = valid and packet['queue_item_id'] == queue and windows._time(packet['started_at']) == windows._time(started)
        except (ValueError, TypeError, KeyError, RecursionError): valid = False
        output.append(dict(tenant_id=current['tenant_id'], generation=LIVE, segment_id=identity,
            protocol=VERSION, present=True, valid=valid, queue_id=queue, started_at=started,
            root_generation=None, ceiling_id=None))
    if output: rm._upsert(connection, rows, output, ('tenant_id', 'generation', 'segment_id'),
        ('protocol', 'present', 'valid', 'queue_id', 'started_at', 'root_generation', 'ceiling_id'), bulk_parameters=True)
    if removed: connection.execute(delete(rows).where(*_key(current, LIVE), rows.c.segment_id.in_(removed)))


def guarded_advance(connection, current, limit):
    from app import console_completion_frames as frames, console_read_models as rm
    frames._check(connection, current, limit)
    try:
        with connection.begin_nested():
            if not work_pending(connection, current): return 0
            control = _control(connection, current)
            ids = list(connection.scalars(select(geometry.rows.c.entity_id).where(
                geometry.rows.c.tenant_id == current['tenant_id'], geometry.rows.c.entity_type == KIND,
                geometry.rows.c.entity_id > control['cursor_id'], geometry.rows.c.entity_id <= control['ceiling_id'])
                .order_by(geometry.rows.c.entity_id).limit(limit)))
            sync(connection, current, {(KIND, identity):True for identity in ids})
            done = len(ids) < limit
            connection.execute(update(replays).where(replays.c.tenant_id == current['tenant_id']).values(
                cursor_id=control['ceiling_id'] if done else ids[-1], done=done))
            frames._check(connection, current, limit)
            return max(1, len(ids))
    except rm.ProjectionUnavailable:
        return 0


def _decode(row):
    if (row['protocol'] != VERSION or type(row['present']) is not bool or row['valid'] is not True
            or row['root_generation'] is not None or row['ceiling_id'] is not None):
        raise ValueError('Invalid reverse segment input')
    if not row['present']:
        if row['queue_id'] is not None or row['started_at'] is not None: raise ValueError('Invalid reverse tombstone')
        return None
    if type(row['queue_id']) is not int or not 0 < row['queue_id'] <= windows.MAX_COUNT or row['started_at'] is None:
        raise ValueError('Invalid reverse segment owner/time')
    return dict(segment_id=row['segment_id'], queue_id=row['queue_id'], started_at=windows._time(row['started_at']))


def page(connection, current, generation, parents, *, after=(0, 0), limit=100):
    """Bounded parent-ID block, stable (queue,segment) cursor, paid discards."""
    from app import console_completion_contexts as contexts, console_completion_frames as frames, console_read_models as rm
    if (not isinstance(parents, (list, tuple)) or not 1 <= len(parents) <= min(MAX_PARENTS, limit)
            or list(parents) != sorted(set(parents))
            or any(type(identity) is not int or not 0 < identity <= windows.MAX_COUNT for identity in parents)
            or not isinstance(after, tuple) or len(after) != 2
            or any(type(identity) is not int or not 0 <= identity <= windows.MAX_COUNT for identity in after)):
        raise ValueError('Invalid reverse dependency page')
    frames._check(connection, current, limit)
    context = contexts._get(connection, current, generation)
    marker = _marker(connection, current, generation)
    sealed=context['state']=='SEALED'
    if (context['state'] not in {'CAPTURING','SEALED'} or not context['global_coverage']
            or marker['ceiling_id'] != context['frontiers'][KIND]):
        raise rm.ProjectionUnavailable('Vínculos reversos exigem o mesmo contexto em captura.')
    if sealed:
        from app import console_completion_link_snapshots as snapshots
        snapshots.authorize(connection,current,generation,parents)
    elif not _known(_control(connection,current),current):
        raise rm.ProjectionUnavailable('Cobertura reversa atual incompatível; leitura preservada.')
    candidates = []
    for point in ((generation,) if sealed else (LIVE,generation)):
        candidates += list(connection.execute(select(rows.c.queue_id, rows.c.segment_id).where(*_key(current, point),
            rows.c.queue_id.in_(parents), rows.c.segment_id > 0, rows.c.segment_id <= marker['ceiling_id'],
            tuple_(rows.c.queue_id, rows.c.segment_id) > after).order_by(rows.c.queue_id, rows.c.segment_id).limit(limit)))
    selected = sorted(set(candidates))[:limit]
    ids = sorted({identity for _queue, identity in selected})
    old = _stored(connection, current, generation, ids)
    live = {} if sealed else _stored(connection, current, LIVE, [identity for identity in ids if identity not in old])
    try:
        items = []
        for queue, identity in selected:
            value = _decode(old.get(identity) or live[identity])
            if value is not None and value['queue_id'] == queue: items.append(value)
    except (ValueError, KeyError, TypeError) as error:
        raise rm.ProjectionUnavailable('Dependência reversa incompatível; dados preservados.') from error
    if not sealed and marker['protocol']==MATERIALIZED_MARKER and live:
        # Persist the exact first image actually consumed by this paid page.
        # Later COW writes see it and cannot replace it with a newer value.
        connection.execute(rows.insert(),[dict(row,generation=generation) for row in live.values()])
    frames._check(connection, current, limit)
    return dict(items=items, after=tuple(selected[-1]) if selected else after, done=len(selected) < limit,
        processed=max(1, len(selected)))


def diagnostics(connection, current):
    control = _control(connection, current)
    reasons, sample = [], []
    if control is None: reasons.append('NOT_PREPARED')
    elif not _known(control, current): reasons.append('REPLAY_INCOMPATIBLE')
    elif not control['done']: reasons.append('REPLAY_PENDING')
    else:
        if not geometry.ready(connection, current, KIND): reasons.append('GEOMETRY_PENDING')
        sample = [dict(row) for row in connection.execute(select(rows.c.segment_id, rows.c.protocol, rows.c.valid,
            rows.c.queue_id).where(*_key(current, LIVE), BAD).order_by(rows.c.segment_id).limit(21)).mappings()]
        if sample: reasons.append('INPUT_METADATA_INCOMPATIBLE')
    return dict(protocol=VERSION, readers_enabled=False, checkpoint=None if control is None else dict(control),
        ready=not reasons, reason_codes=reasons, incompatible_sample=sample[:20], incompatible_more=len(sample) > 20)


def prepare(engine):
    import time
    from app import console_read_models as rm, console_generation_admin as admin
    rm.generation_context.require_active()
    with admin.admitted(engine), rm.projection_transaction(engine) as connection:
        if not rm._lock(connection): raise rm.ProjectionUnavailable('Aguarde o checkpoint atual do Root.')
        rm.generation_rebuild.require_idle(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+2)
        current = rm.state(connection)
        if current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']:
            raise rm.ProjectionUnavailable('Vínculos reversos aguardam baseline e captura ativos.')
        request(connection, current)
        return diagnostics(connection, current)
