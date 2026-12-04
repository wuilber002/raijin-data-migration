"""Root-owned immutable temporal inputs for a future source completion job.

One frame captures at a time. Before-images preserve deletion, reparenting,
correction and late low IDs. Membership is enumerated by stable identity;
only the sealed copy is traversed chronologically. No HTTP/read initiates work.
SEALED describes these numeric inputs, not a complete published source report.
"""

import uuid

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer,
    MetaData, String, Table, select, tuple_, update)

from app import console_completion_geometry as geometry, console_completion_windows as windows

VERSION = 1
KINDS = ('transfer_lane_segments', 'transfer_dispatch_batches')
metadata = MetaData()
heads = Table('console_completion_frame_heads', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('capturing_generation', String(32)))
frames = Table('console_completion_frames', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('root_generation', String(32), nullable=False), Column('source_id', BigInteger, nullable=False),
    Column('protocol', Integer, nullable=False), Column('state', String(16), nullable=False),
    Column('source_version', BigInteger, nullable=False), Column('sampled_at', DateTime(timezone=True), nullable=False),
    Column('segment_frontier', BigInteger, nullable=False), Column('segment_cursor', BigInteger, nullable=False),
    Column('segments_done', Boolean, nullable=False),
    Column('batch_frontier', BigInteger, nullable=False), Column('batch_cursor', BigInteger, nullable=False),
    Column('batches_done', Boolean, nullable=False), Column('error_code', String(80)))
copies = Table('console_completion_frame_rows', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True),
    Column('entity_type', String(64), primary_key=True), Column('entity_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('present', Boolean, nullable=False),
    Column('source_id', BigInteger), Column('wave_id', BigInteger), Column('queue_item_id', BigInteger),
    Column('started_at', DateTime(timezone=True)), Column('completed_at', DateTime(timezone=True)),
    Column('bytes_transferred', BigInteger),
    Index('ix_console_completion_frame_owner', 'tenant_id', 'generation', 'entity_type', 'source_id', 'entity_id'))
Index('ix_console_completion_frame_time', copies.c.tenant_id, copies.c.generation,
    copies.c.entity_type, copies.c.source_id, copies.c.started_at, copies.c.entity_id,
    postgresql_where=copies.c.present.is_(True), sqlite_where=copies.c.present.is_(True))
_positive = copies.c.present.is_(True) & copies.c.completed_at.is_not(None) & (copies.c.bytes_transferred > 0)
Index('ix_console_completion_frame_positive_item', copies.c.tenant_id, copies.c.generation,
    copies.c.entity_type, copies.c.source_id, copies.c.queue_item_id, copies.c.started_at, copies.c.entity_id,
    postgresql_where=_positive, sqlite_where=_positive)


def _key(table, current, generation):
    return table.c.tenant_id == current['tenant_id'], table.c.generation == generation


def _check(connection, current, limit=1):
    geometry._check(connection, current, KINDS[0], limit)


def _head(connection, current):
    return connection.execute(select(heads).where(heads.c.tenant_id == current['tenant_id'])).mappings().first()


def _get(connection, current, generation):
    from app import console_read_models as rm
    if (not isinstance(generation, str) or len(generation) != 32
            or any(char not in '0123456789abcdef' for char in generation)):
        raise ValueError('Invalid completion frame identity')
    row = connection.execute(select(frames).where(*_key(frames, current, generation))).mappings().first()
    if not row or row['protocol'] != VERSION or row['root_generation'] != current['generation']:
        raise rm.ProjectionUnavailable('Frame temporal incompatível ou ausente; dados preservados.')
    if (type(row['source_id']) is not int or not 0 < row['source_id'] < 2**63
            or row['state'] not in {'CAPTURING', 'SEALED', 'ABORTED'}
            or any(type(row[name]) is not int or not 0 <= row[name] < 2**63 for name in (
                'segment_frontier', 'segment_cursor', 'batch_frontier', 'batch_cursor'))
            or row['segment_cursor'] > row['segment_frontier'] or row['batch_cursor'] > row['batch_frontier']
            or row['state'] == 'SEALED' and not (row['segments_done'] and row['batches_done'])):
        raise rm.ProjectionUnavailable('Checkpoint de frame temporal inválido; dados preservados.')
    return row


def _fields(kind):
    if kind not in KINDS:
        raise ValueError('Invalid completion frame kind')
    return ('segment_frontier', 'segment_cursor', 'segments_done') if kind == KINDS[0] else (
        'batch_frontier', 'batch_cursor', 'batches_done')


def begin(connection, current, source):
    """Freeze this applied point; no original inventory/queue or global pause."""
    from app import console_read_models as rm
    if type(source) is not int or not 0 < source < 2**63:
        raise ValueError('Invalid completion frame source')
    _check(connection, current)
    if (current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']
            or not rm.scopes.source_allowed(connection, source) or not rm.facts.ready(connection, current['tenant_id'])
            or not all(geometry.ready(connection, current, kind) for kind in KINDS)):
        raise rm.ProjectionUnavailable('Frame aguarda cobertura temporal e baseline consolidados.')
    if connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'sources', rm.ledger.c.entity_id == source)) is None:
        raise rm.ProjectionUnavailable('Source sem metadados aplicados; nenhum frame será criado.')
    with connection.begin_nested():
        head = _head(connection, current)
        if head and (head['protocol'] != VERSION or head['capturing_generation']):
            raise rm.ProjectionUnavailable('Outro frame captura insumos ou usa protocolo futuro.')
        frontiers = {kind:connection.scalar(select(rm.ledger.c.entity_id).where(
            rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == kind)
            .order_by(rm.ledger.c.entity_id.desc()).limit(1)) or 0 for kind in KINDS}
        generation = uuid.uuid4().hex
        connection.execute(frames.insert().values(tenant_id=current['tenant_id'], generation=generation,
            root_generation=current['generation'], source_id=source, protocol=VERSION, state='CAPTURING',
            source_version=current['version'], sampled_at=rm.now(), segment_frontier=frontiers[KINDS[0]],
            segment_cursor=0, segments_done=False, batch_frontier=frontiers[KINDS[1]], batch_cursor=0, batches_done=False))
        rm._upsert(connection, heads, dict(tenant_id=current['tenant_id'], protocol=VERSION, capturing_generation=generation),
            ('tenant_id',), ('protocol', 'capturing_generation'))
        _check(connection, current)
        return dict(_get(connection, current, generation))


def _saved(connection, current, generation, kind, identities):
    return {row['entity_id']:dict(row) for row in connection.execute(select(copies).where(
        *_key(copies, current, generation), copies.c.entity_type == kind, copies.c.entity_id.in_(identities))).mappings()} if identities else {}


def _validate(row, kind):
    if row['protocol'] != VERSION or type(row['present']) is not bool:
        raise ValueError('Unsupported frozen temporal record')
    if not row['present']:
        if any(row[name] is not None for name in ('source_id', 'wave_id', 'queue_item_id', 'started_at', 'completed_at', 'bytes_transferred')):
            raise ValueError('Absent frozen record has content')
        return
    if (type(row['source_id']) is not int or not 0 < row['source_id'] < 2**63
            or windows._time(row['started_at']) is None
            or kind == KINDS[0] and (type(row['queue_item_id']) is not int or not 0 < row['queue_item_id'] < 2**63)
            or row['wave_id'] is not None and (type(row['wave_id']) is not int or not 0 < row['wave_id'] < 2**63)
            or row['bytes_transferred'] is not None and (type(row['bytes_transferred']) is not int or not 0 <= row['bytes_transferred'] < 2**63)):
        raise ValueError('Invalid frozen temporal record')
    windows._time(row['completed_at'])


def _store(connection, current, frame, kind, values):
    output = []
    for identity, original in values.items():
        if original is not None and (original['protocol'] != geometry.VERSION or original['valid'] is not True):
            raise ValueError('Unknown applied temporal metadata')
        row = dict(tenant_id=current['tenant_id'], generation=frame['generation'], entity_type=kind,
            entity_id=identity, protocol=VERSION, present=original is not None,
            **{name:original[name] if original is not None else None for name in (
                'source_id', 'wave_id', 'queue_item_id', 'started_at', 'completed_at', 'bytes_transferred')})
        _validate(row, kind)
        output.append(row)
    if output:
        connection.execute(copies.insert(), output)  # First copy wins, never upsert before-images.


def _abort(connection, current, frame, error):
    connection.execute(update(frames).where(*_key(frames, current, frame['generation']),
        frames.c.protocol == VERSION, frames.c.root_generation == current['generation'], frames.c.state == 'CAPTURING')
        .values(state='ABORTED', error_code=type(error).__name__[:80]))
    connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id'], heads.c.protocol == VERSION,
        heads.c.capturing_generation == frame['generation']).values(capturing_generation=None))


def observe(connection, current, changes, before):
    """Before the live numeric index changes, in the same ordinary Root TX."""
    head = _head(connection, current)
    if not head or head['protocol'] != VERSION or not head['capturing_generation']:
        return 0
    # Unknown future frames are preserved, not aborted by older code.
    from app import console_read_models as rm
    try:
        frame = _get(connection, current, head['capturing_generation'])
    except rm.ProjectionUnavailable:
        return 0
    if frame['state'] != 'CAPTURING':
        return 0
    try:
        with connection.begin_nested():
            _check(connection, current)
            written = 0
            for kind in KINDS:
                frontier, _cursor, _done = _fields(kind)
                candidates = {identity:before.get((kind, identity)) for (entity, identity), after in changes.items()
                    if entity == kind and identity <= frame[frontier] and (
                        before.get((kind, identity), {}).get('source_id') == frame['source_id']
                        or after and after.get('s') == frame['source_id'])}
                saved = _saved(connection, current, frame['generation'], kind, list(candidates))
                for row in saved.values(): _validate(row, kind)
                values = {identity:row for identity, row in candidates.items() if identity not in saved}
                _store(connection, current, frame, kind, values)
                written += len(values)
            _check(connection, current)
        return written
    except Exception as error:
        # Lost before-images cannot be retried at a newer point in this frame.
        # Abort only the private artifact; ordinary operational apply proceeds.
        _abort(connection, current, frame, error)
        return 0


def _ids(connection, current, frame, kind, limit):
    from app import console_read_models as rm
    frontier, cursor, _done = _fields(kind)
    live = rm.facts.facts
    current_ids = list(connection.scalars(select(live.c.entity_id).where(live.c.tenant_id == current['tenant_id'],
        live.c.entity_type == kind, live.c.source_id == frame['source_id'],
        live.c.entity_id > frame[cursor], live.c.entity_id <= frame[frontier]).order_by(live.c.entity_id).limit(limit)))
    old_ids = list(connection.scalars(select(copies.c.entity_id).where(*_key(copies, current, frame['generation']),
        copies.c.entity_type == kind, copies.c.source_id == frame['source_id'], copies.c.entity_id > frame[cursor],
        copies.c.entity_id <= frame[frontier]).order_by(copies.c.entity_id).limit(limit)))
    return sorted(set(current_ids+old_ids))[:limit]


def advance(connection, current, generation, *, limit=100):
    """Freeze one paid ID page (not a time cursor over mutable timestamps)."""
    from app import console_read_models as rm
    _check(connection, current, limit)
    with connection.begin_nested():
        frame = _get(connection, current, generation)
        head = _head(connection, current)
        if frame['state'] != 'CAPTURING' or not head or head['protocol'] != VERSION or head['capturing_generation'] != generation:
            raise rm.ProjectionUnavailable('O frame temporal não está capturando insumos.')
        kind = next((kind for kind in KINDS if not frame[_fields(kind)[2]]), None)
        if kind is None:
            raise rm.ProjectionUnavailable('Checkpoint de frame temporal inconsistente.')
        identities = _ids(connection, current, frame, kind, limit)
        saved = _saved(connection, current, generation, kind, identities)
        for row in saved.values(): _validate(row, kind)
        missing = [identity for identity in identities if identity not in saved]
        original = {row['entity_id']:dict(row) for row in connection.execute(select(geometry.rows).where(
            geometry.rows.c.tenant_id == current['tenant_id'], geometry.rows.c.entity_type == kind,
            geometry.rows.c.entity_id.in_(missing))).mappings()} if missing else {}
        if any(identity not in original or original[identity]['source_id'] != frame['source_id'] for identity in missing):
            raise rm.ProjectionUnavailable('Índice temporal e pertencimento aplicados não correspondem.')
        _store(connection, current, frame, kind, original)
        _frontier, cursor, done = _fields(kind)
        values = {cursor:identities[-1] if identities else frame[cursor], done:len(identities) < limit}
        if all(values.get(_fields(kind)[2], frame[_fields(kind)[2]]) for kind in KINDS):
            values['state'] = 'SEALED'
            connection.execute(update(heads).where(heads.c.tenant_id == current['tenant_id'], heads.c.protocol == VERSION,
                heads.c.capturing_generation == generation).values(capturing_generation=None))
        connection.execute(update(frames).where(*_key(frames, current, generation)).values(**values))
        _check(connection, current, limit)
        return max(1, len(identities))


def first_at_or_after(connection, current, generation, kind, at):
    """One immutable scheduler-decision seek, not a live-history fallback."""
    from app import console_read_models as rm
    _fields(kind)
    stamp = windows._time(at)
    if stamp is None: raise ValueError('Missing frozen temporal boundary')
    _check(connection, current)
    frame = _get(connection, current, generation)
    if frame['state'] != 'SEALED' or not rm.scopes.source_allowed(connection, frame['source_id']):
        raise rm.ProjectionUnavailable('Frame temporal ainda não foi selado.')
    row = connection.execute(select(copies).where(*_key(copies, current, generation),
        copies.c.entity_type == kind, copies.c.source_id == frame['source_id'], copies.c.present.is_(True),
        copies.c.started_at >= stamp).order_by(copies.c.started_at, copies.c.entity_id).limit(1)).mappings().first()
    if row is None: return None
    _validate(row, kind)
    _check(connection, current)
    return dict(entity_id=row['entity_id'], started_at=windows._time(row['started_at']))


def page(connection, current, generation, kind, *, after=None, limit=100):
    """Only sealed immutable inputs; no repair, fallback or publication here."""
    from app import console_read_models as rm
    _fields(kind)
    if after is not None and (not isinstance(after, tuple) or len(after) != 2 or windows._time(after[0]) is None
            or type(after[1]) is not int or not 0 < after[1] < 2**63):
        raise ValueError('Invalid frozen temporal cursor')
    _check(connection, current, limit)
    frame = _get(connection, current, generation)
    if frame['state'] != 'SEALED' or not rm.scopes.source_allowed(connection, frame['source_id']):
        raise rm.ProjectionUnavailable('Frame temporal ainda não foi selado.')
    query = select(copies).where(*_key(copies, current, generation), copies.c.entity_type == kind,
        copies.c.source_id == frame['source_id'], copies.c.present.is_(True))
    if after is not None:
        query = query.where(tuple_(copies.c.started_at, copies.c.entity_id) > (windows._time(after[0]), after[1]))
    selected = list(connection.execute(query.order_by(copies.c.started_at, copies.c.entity_id).limit(limit+1)).mappings())
    items = []
    for row in selected[:limit]:
        _validate(row, kind)
        items.append(dict(entity_id=row['entity_id'], wave_id=row['wave_id'], queue_item_id=row['queue_item_id'],
            started_at=windows._time(row['started_at']), completed_at=windows._time(row['completed_at']),
            bytes_transferred=row['bytes_transferred']))
    _check(connection, current, limit)
    return dict(items=items, next_after=(items[-1]['started_at'], items[-1]['entity_id']) if len(selected) > limit else None)
