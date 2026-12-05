"""Bounded copy-on-write inputs for large source-report exports.

This is the private capture coordinator, not a second domain consolidator.
It uses applied Root wave cells and sparse timing indexes, never inventory or
the whole JSON report. One capture at a time bounds writer fanout. Changed
membership (including absence), cells and timing boundaries are retained
BEFORE Root overwrites them. Completed rows no longer require before-images.

Not installed/activated yet: the Root admission/hook, job adapter, immutable
guards and lifecycle retirement must be wired together before public use.
Callers in tests explicitly supply a serialized Root transaction and budget.
"""
import hashlib
import json

from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
    String, Table, Text, UniqueConstraint, func, select, union_all)
from sqlalchemy.exc import DBAPIError

from app import console_export_inputs as inputs, console_export_jobs as jobs
from app import console_export_report_values as values

VERSION = 1
FRAME_BYTES = 32768
COPY_BYTES = 8192
ROW_BYTES = 16384
MAX_PAGE = 100
metadata = MetaData()
control = Table('console_export_report_capture', metadata,
    Column('id', Integer, primary_key=True), Column('input_id', String(32)))
frames = Table('console_export_report_frames', metadata,
    Column('input_id', String(32), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('tenant_id', String(64), nullable=False), Column('source_id', BigInteger, nullable=False),
    Column('root_namespace', String(64), nullable=False), Column('root_generation', String(32), nullable=False),
    Column('root_version', BigInteger, nullable=False), Column('root_contract', Integer, nullable=False),
    Column('sampled_at', DateTime(timezone=True), nullable=False),
    Column('state', String(16), nullable=False), Column('source_json', Text, nullable=False),
    Column('wave_frontier', BigInteger, nullable=False), Column('wave_after', BigInteger, nullable=False),
    Column('current_wave', BigInteger), Column('cell_after', String(256), nullable=False),
    Column('cell_frontier', String(256)), Column('totals_json', Text, nullable=False),
    Column('row_count', BigInteger, nullable=False), Column('initial_chain', String(64), nullable=False),
    Column('chain', String(64), nullable=False),
    Column('used_bytes', BigInteger, nullable=False), Column('input_limit', BigInteger, nullable=False),
    Column('error_code', String(80)))
waves = Table('console_export_report_waves', metadata,
    Column('input_id', String(32), primary_key=True), Column('wave_id', BigInteger, primary_key=True),
    Column('source_id', BigInteger), Column('packet_json', Text), Column('times_json', Text),
    Index('ix_console_export_report_wave_owner', 'input_id', 'source_id', 'wave_id'))
cells = Table('console_export_report_cells', metadata,
    Column('input_id', String(32), primary_key=True), Column('wave_id', BigInteger, primary_key=True),
    Column('dimension', String(256), primary_key=True), Column('body', Text))
rows = Table('console_export_report_rows', metadata,
    Column('input_id', String(32), primary_key=True), Column('ordinal', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, nullable=False), Column('body', Text, nullable=False),
    Column('sha256', String(64), nullable=False), Column('chain', String(64), nullable=False),
    UniqueConstraint('input_id', 'wave_id', name='uq_console_export_report_row_wave'))


def _key(table, identity):
    return table.c.input_id == identity


def _json(value, maximum):
    # Job checkpoints intentionally accept only bigint. Report totals are
    # PostgreSQL SUM(bigint)/numeric and may exceed 64 bits; never stringify or
    # float-round them just to fit that unrelated checkpoint codec.
    def quoted(value):
        if type(value) is not str or len(value) > 256:
            raise jobs.Unavailable('EXPORT_REPORT_JSON_INCOMPATIBLE')
        size = 2
        for char in value:
            code = ord(char)
            if 0xd800 <= code <= 0xdfff:
                raise jobs.Unavailable('EXPORT_REPORT_JSON_INCOMPATIBLE')
            size += 2 if char in '"\\\b\f\n\r\t' else 1 if 32 <= code < 127 else 6 if code <= 0xffff else 12
        return size
    pending, size, count = [(value, 0)], 1, 0
    while pending:
        item, depth = pending.pop()
        count += 1
        size -= 1
        children = ()
        if count > 128 or depth > 6:
            raise jobs.Unavailable('EXPORT_REPORT_JSON_INCOMPATIBLE')
        if type(item) is dict:
            if len(item) > 32:
                raise jobs.Unavailable('EXPORT_REPORT_JSON_INCOMPATIBLE')
            size += 2+max(0, len(item)-1)+2*len(item)+sum(quoted(key) for key in item)
            children = item.values()
        elif type(item) is list:
            if len(item) > 32:
                raise jobs.Unavailable('EXPORT_REPORT_JSON_INCOMPATIBLE')
            size += 2+max(0, len(item)-1)+len(item)
            children = item
        elif type(item) is str:
            size += quoted(item)
        elif item is None:
            size += 4
        elif jobs._int(item, 0, 2**127-1):
            size += len(str(item))
        else:
            raise jobs.Unavailable('EXPORT_REPORT_JSON_INCOMPATIBLE')
        if size > maximum:
            raise jobs.Unavailable('EXPORT_REPORT_JSON_ADMISSION')
        pending.extend((child, depth+1) for child in children)
    raw = json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=True, allow_nan=False)
    if len(raw) != size:
        raise jobs.Unavailable('EXPORT_REPORT_JSON_INCOMPATIBLE')
    return raw


def _frame(connection, identity):
    if not jobs._hex(identity):
        raise ValueError('Invalid report input identity')
    bounds = dict(source_json=values.MAX_PACKET, totals_json=1024)
    selected = [func.substr(column, 1, bounds[column.name]+1).label(column.name)
        if column.name in {'source_json', 'totals_json'} else column for column in frames.c]
    row = connection.execute(select(*selected).where(_key(frames, identity))).mappings().first()
    if row is None:
        return None
    if (type(row['protocol']) is not int or row['protocol'] != VERSION
            or row['state'] not in {'CAPTURING', 'SEALED', 'ABORTED', 'RETIRING'}
            or not jobs._int(row['row_count']) or not jobs._int(row['used_bytes'], FRAME_BYTES)
            or not jobs._int(row['input_limit'], FRAME_BYTES)
            or row['used_bytes'] > row['input_limit'] or not jobs._hex(row['chain'], 64)
            or not jobs._hex(row['initial_chain'], 64) or not jobs._tenant(row['tenant_id'])
            or not jobs._tenant(row['root_namespace']) or not jobs._hex(row['root_generation'])
            or not jobs._int(row['source_id'], 1) or not jobs._int(row['root_version'])
            or not jobs._int(row['root_contract'], 1)
            or not jobs._int(row['wave_frontier']) or not jobs._int(row['wave_after'], 0, row['wave_frontier'])
            or row['row_count'] > row['wave_after']
            or type(row['cell_after']) is not str or len(row['cell_after']) > values.MAX_DIMENSION
            or row['current_wave'] is None and (row['cell_after'] != '' or row['cell_frontier'] is not None)
            or row['current_wave'] is not None and (
                not jobs._int(row['current_wave'], row['wave_after']+1, row['wave_frontier'])
                or type(row['cell_frontier']) is not str or len(row['cell_frontier']) > values.MAX_DIMENSION)
            or row['state'] == 'SEALED' and row['current_wave'] is not None):
        raise jobs.Unavailable('EXPORT_REPORT_FRAME_INCOMPATIBLE')
    for name in ('source_json', 'totals_json'):
        if type(row[name]) is not str or len(row[name]) > bounds[name]:
            raise jobs.Unavailable('EXPORT_REPORT_FRAME_INCOMPATIBLE')
    try:
        source = values._metadata('sources', json.loads(row['source_json']))
        if source['id'] != row['source_id']:
            raise ValueError()
        values.fold(json.loads(row['totals_json']), [])
    except (ValueError, TypeError, RecursionError):
        raise jobs.Unavailable('EXPORT_REPORT_FRAME_INCOMPATIBLE') from None
    return dict(row)


def _root_owned(connection, current, budget):
    from app import console_read_models as rm
    inputs._root_budget(connection, budget)
    if not rm._lock(connection):
        raise inputs.Deferred('EXPORT_REPORT_ROOT_BUSY')
    values._owned(connection, current, budget)


def _owned(connection, current, frame, budget):
    from app import console_read_models as rm
    _root_owned(connection, current, budget)
    if (frame['root_namespace'], frame['root_generation']) != (current['tenant_id'], current['generation']):
        raise jobs.Unavailable('EXPORT_REPORT_ROOT_CHANGED')
    if frame['state'] != 'CAPTURING':
        raise jobs.Unavailable('EXPORT_REPORT_NOT_CAPTURING')
    if frame['root_contract'] != rm.CONTRACT_VERSION:
        raise jobs.Unavailable('EXPORT_REPORT_CONTRACT_CHANGED')


def _save(connection, frame, **changes):
    connection.execute(frames.update().where(_key(frames, frame['input_id'])).values(**changes))
    frame.update(changes)


def _charge(connection, frame, size):
    used = frame['used_bytes'] + size
    if used > frame['input_limit']:
        raise jobs.Unavailable('EXPORT_REPORT_INPUT_QUOTA')
    _save(connection, frame, used_bytes=used)


@jobs._atomic
def start(connection, current, identity, source_id, budget, *, input_limit, tenant_id):
    """Begin at a committed Root boundary, before applying this unit's changes.

    Future integration must reserve this boundary explicitly; calling after a
    ledger/cell flush with the previous version would mislabel the snapshot.
    """
    from app import console_read_models as rm
    _root_owned(connection, current, budget)
    if (not jobs._hex(identity) or not jobs._int(source_id, 1) or not jobs._tenant(tenant_id)
            or not jobs._int(input_limit, FRAME_BYTES, 2**63-1)):
        raise ValueError('Invalid native report capture')
    actual = rm.state(connection)
    if actual['version'] != current['version']:
        raise jobs.Unavailable('EXPORT_REPORT_ROOT_CHANGED')
    budget.pay(1, FRAME_BYTES)
    active = connection.scalar(select(control.c.input_id).where(control.c.id == 1).with_for_update())
    if active is not None:
        raise inputs.Deferred('EXPORT_REPORT_CAPTURE_BUSY')
    if _frame(connection, identity) is not None:
        raise jobs.Unavailable('EXPORT_REPORT_INPUT_EXISTS')
    required = {'waves', 'objects', 'transfer_lane_segments'}
    budget.pay(size=1024)
    covered = dict(connection.execute(select(rm.facts.checkpoint.c.entity_type, rm.facts.checkpoint.c.done).where(
        rm.facts.checkpoint.c.tenant_id == current['tenant_id'],
        rm.facts.checkpoint.c.entity_type.in_(required)).limit(len(required))).all())
    if set(covered) != required or not all(covered.values()):
        raise inputs.Deferred('EXPORT_REPORT_FACTS_PREPARING')
    source = values.read_metadata(connection, current, 'sources', source_id, budget, _entity_units=0)
    if source is None:
        raise jobs.Unavailable('EXPORT_REPORT_SOURCE_MISSING')
    budget.pay(size=256)
    frontier = connection.scalar(select(rm.facts.facts.c.entity_id).where(
        rm.facts.facts.c.tenant_id == current['tenant_id'], rm.facts.facts.c.entity_type == 'waves')
        .order_by(rm.facts.facts.c.entity_id.desc()).limit(1)) or 0
    source_raw = _json(source, values.MAX_PACKET)
    seed = _json(dict(protocol=VERSION, input_id=identity, tenant_id=tenant_id, namespace=current['tenant_id'], root_contract=rm.CONTRACT_VERSION,
        generation=current['generation'], version=current['version'], source=source,
        sampled_at=jobs._time(current['updated_at']).isoformat(), wave_frontier=frontier), FRAME_BYTES)
    initial_chain = hashlib.sha256(seed.encode()).hexdigest()
    frame = dict(input_id=identity, protocol=VERSION, tenant_id=tenant_id, source_id=source_id,
        root_namespace=current['tenant_id'], root_generation=current['generation'], root_version=current['version'],
        root_contract=rm.CONTRACT_VERSION,
        sampled_at=current['updated_at'], state='CAPTURING', source_json=source_raw, wave_frontier=frontier,
        wave_after=0, current_wave=None, cell_after='', cell_frontier=None,
        totals_json=_json(values.empty_totals(), FRAME_BYTES), row_count=0,
        initial_chain=initial_chain, chain=initial_chain, used_bytes=FRAME_BYTES, input_limit=input_limit, error_code=None)
    connection.execute(frames.insert().values(**frame))
    rm._upsert(connection, control, dict(id=1, input_id=identity), ('id',), ('input_id',))
    return frame


def point(connection, identity):
    """Private certificate; public job ownership/guards are a separate gate."""
    frame = _frame(connection, identity)
    if frame is None or frame['state'] != 'SEALED':
        raise jobs.Unavailable('EXPORT_REPORT_INPUT_NOT_SEALED')
    from app import console_read_models as rm
    if frame['root_contract'] != rm.CONTRACT_VERSION:
        raise jobs.Unavailable('EXPORT_REPORT_CONTRACT_CHANGED')
    return dict(protocol=VERSION, tenant_id=frame['tenant_id'], root_namespace=frame['root_namespace'],
        root_generation=frame['root_generation'], root_version=frame['root_version'], input_id=identity,
        input_sha256=frame['chain'], kind='source-report', scope_id=frame['source_id'],
        sampled_at=jobs._time(frame['sampled_at']).isoformat(), rows=frame['row_count'])


@jobs._atomic
def abort(connection, current, identity, budget, *, reason):
    """Fence an unfinished old-generation/cancelled capture, retaining inputs.

    Unlike advance, this operation deliberately admits a different current
    Root namespace. It cannot change a sealed certificate or free any quota.
    """
    _root_owned(connection, current, budget)
    if reason not in {'EXPORT_REPORT_ROOT_CHANGED', 'EXPORT_REPORT_JOB_CANCELLED', 'EXPORT_REPORT_JOB_EXPIRED'}:
        raise ValueError('Invalid report capture abort reason')
    budget.pay(1, FRAME_BYTES)
    frame = _frame(connection, identity)
    if frame is None:
        raise jobs.Unavailable('EXPORT_REPORT_INPUT_MISSING')
    if frame['state'] == 'CAPTURING':
        _save(connection, frame, state='ABORTED', error_code=reason)
        connection.execute(control.update().where(control.c.id == 1, control.c.input_id == identity).values(input_id=None))
    return frame


def read_rows(connection, identity, budget, *, after=0, chain=None, limit=MAX_PAGE):
    """Restartable sealed-row reader; hashes, ordinal continuity and EOF agree.

    No current Root/generation or domain row is consulted after sealing. Job
    adapters must retain the returned chain in their own durable checkpoint.
    """
    inputs._root_budget(connection, budget)
    budget.pay(size=FRAME_BYTES)
    frame = _frame(connection, identity)
    if frame is None or frame['state'] != 'SEALED':
        raise jobs.Unavailable('EXPORT_REPORT_INPUT_NOT_SEALED')
    if (not jobs._int(after, 0, frame['row_count']) or not jobs._int(limit, 1, MAX_PAGE)
            or chain is not None and not jobs._hex(chain, 64)
            or after and chain is None
            or not after and chain is not None and chain != frame['initial_chain']):
        raise jobs.Unavailable('EXPORT_REPORT_ROW_CURSOR')
    chain = chain or frame['initial_chain']
    maximum = min(limit, budget.entities-budget.used_entities)
    if maximum < 1:
        raise inputs.Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
    budget.pay(maximum, maximum*(4*(ROW_BYTES+1)+256))
    page = list(connection.execute(select(rows.c.ordinal, rows.c.wave_id,
        func.substr(rows.c.body, 1, ROW_BYTES+1).label('body'), rows.c.sha256, rows.c.chain)
        .where(_key(rows, identity), rows.c.ordinal >= after).order_by(rows.c.ordinal).limit(maximum)).mappings())
    output, ordinal, last_wave = [], after, 0
    for row in page:
        body = row['body']
        if (row['ordinal'] != ordinal or ordinal >= frame['row_count']
                or not jobs._int(row['wave_id'], last_wave+1)
                or type(body) is not str or len(body) > ROW_BYTES
                or not jobs._hex(row['sha256'], 64)
                or hashlib.sha256(body.encode()).hexdigest() != row['sha256']):
            raise jobs.Unavailable('EXPORT_REPORT_ROW_INTEGRITY')
        next_chain = hashlib.sha256(bytes.fromhex(chain)+bytes.fromhex(row['sha256'])).hexdigest()
        if next_chain != row['chain']:
            raise jobs.Unavailable('EXPORT_REPORT_ROW_CHAIN')
        try:
            value = json.loads(body)
            if (type(value) is not list or len(value) != 16 or _json(value, ROW_BYTES) != body
                    or value[1] != row['wave_id'] or value[0] != json.loads(frame['source_json'])['name']):
                raise ValueError()
        except (ValueError, TypeError, RecursionError):
            raise jobs.Unavailable('EXPORT_REPORT_ROW_INCOMPATIBLE') from None
        output.append(value)
        ordinal += 1
        last_wave = row['wave_id']
        chain = next_chain
    complete = ordinal == frame['row_count']
    if complete:
        budget.pay(size=256)
        extra = connection.execute(select(rows.c.ordinal).where(_key(rows, identity),
            rows.c.ordinal >= frame['row_count']).order_by(rows.c.ordinal).limit(1)).first()
        if extra is not None:
            raise jobs.Unavailable('EXPORT_REPORT_EOF_INTEGRITY')
        sealed = hashlib.sha256(bytes.fromhex(chain)+b'EOF'+str(ordinal).encode()).hexdigest()
        if sealed != frame['chain']:
            raise jobs.Unavailable('EXPORT_REPORT_EOF_INTEGRITY')
    elif len(page) < maximum:
        raise jobs.Unavailable('EXPORT_REPORT_ROW_MISSING')
    return dict(rows=output, after=ordinal, chain=chain, complete=complete)


def _wave(connection, frame, identity):
    row = connection.execute(select(waves.c.source_id,
        func.substr(waves.c.packet_json, 1, COPY_BYTES+1).label('packet_json'),
        func.substr(waves.c.times_json, 1, COPY_BYTES+1).label('times_json')).where(
            _key(waves, frame['input_id']), waves.c.wave_id == identity)).mappings().first()
    if row is None:
        return None
    row = dict(row)
    if row['packet_json'] is None:
        if row['source_id'] is not None or row['times_json'] is not None:
            raise jobs.Unavailable('EXPORT_REPORT_WAVE_INCOMPATIBLE')
        return row
    if (type(row['packet_json']) is not str or len(row['packet_json']) > COPY_BYTES
            or type(row['times_json']) is not str or len(row['times_json']) > COPY_BYTES):
        raise jobs.Unavailable('EXPORT_REPORT_WAVE_INCOMPATIBLE')
    try:
        packet = values._metadata('waves', json.loads(row['packet_json']))
        if packet['id'] != identity or packet['source_id'] != row['source_id']:
            raise ValueError()
        times = json.loads(row['times_json'])
        values.csv_values(json.loads(frame['source_json']), dict(packet, source_id=frame['source_id']),
            values.empty_totals(), times)
    except (ValueError, TypeError, RecursionError):
        raise jobs.Unavailable('EXPORT_REPORT_WAVE_INCOMPATIBLE') from None
    return row


def _freeze_wave(connection, current, frame, identity, budget, *, keep_foreign=True, entity_units=1):
    budget.pay(entity_units, 8*(COPY_BYTES+1))
    saved = _wave(connection, frame, identity)
    if saved is not None:
        return saved
    packet = values.read_metadata(connection, current, 'waves', identity, budget, _entity_units=0)
    if not keep_foreign and (packet is None or packet['source_id'] != frame['source_id']):
        # Unrelated object traffic cannot consume this source's input quota.
        # A later inbound reparent captures its foreign/absent before-image
        # when that wave metadata itself changes, before Root changes owners.
        return dict(source_id=packet['source_id'] if packet is not None else None)
    times = values.read_times(connection, current, identity, budget, _entity_units=0) if packet is not None else None
    item = dict(source_id=packet['source_id'] if packet is not None else None,
        packet_json=_json(packet, values.MAX_PACKET) if packet is not None else None,
        times_json=_json(times, COPY_BYTES) if times is not None else None)
    _charge(connection, frame, 2*COPY_BYTES)
    connection.execute(waves.insert().values(input_id=frame['input_id'], wave_id=identity, **item))
    return item


def _before(payload):
    if type(payload) is str:
        if len(payload) > values.MAX_SOURCE_LEDGER:
            raise jobs.Unavailable('EXPORT_REPORT_LEDGER_INCOMPATIBLE')
        payload = json.loads(payload)
    if payload is not None and type(payload) is not dict:
        raise jobs.Unavailable('EXPORT_REPORT_LEDGER_INCOMPATIBLE')
    return payload or {}


def observe(connection, current, after, before, deltas, budget):
    """Preserve exact before-images BEFORE ledger, cells AND facts mutate.

    On insufficient capture budget/quota abort only this private capture in a
    savepoint. Root must account the attempted budget, then may apply its batch.
    Existing copies remain for later bounded retirement, not silently dropped.
    """
    from app import console_read_models as rm
    _root_owned(connection, current, budget)
    budget.pay(1, FRAME_BYTES)
    identity = connection.scalar(select(control.c.input_id).where(control.c.id == 1))
    if identity is None:
        return 0
    frame = _frame(connection, identity)
    if frame is None:
        raise jobs.Unavailable('EXPORT_REPORT_CAPTURE_DANGLING')
    _owned(connection, current, frame, budget)
    try:
        with connection.begin_nested():
            if len(after) > 1000 or len(deltas) > 32000:
                raise jobs.Unavailable('EXPORT_REPORT_CHANGE_ADMISSION')
            dimensions = {}
            for scope, wave, dimension in deltas:
                if scope == 'wave' and dimension.startswith('all:'):
                    dimensions.setdefault(wave, []).append(dimension)
            affected = set(dimensions)
            for (kind, entity_id), packet in after.items():
                if kind == 'waves':
                    affected.add(entity_id)
                elif kind in {'objects', 'transfer_lane_segments'}:
                    for data in (_before(before.get((kind, entity_id))), packet or {}):
                        if data.get('w') is not None:
                            affected.add(data['w'])
            for wave in sorted(affected):
                if not jobs._int(wave, 1) or wave <= frame['wave_after'] or wave > frame['wave_frontier']:
                    continue
                incoming = (after.get(('waves', wave)) or {}).get('s') == frame['source_id']
                saved = _freeze_wave(connection, current, frame, wave, budget, keep_foreign=incoming)
                if saved['source_id'] != frame['source_id']:
                    continue
                for dimension in dimensions.get(wave, ()):
                    budget.pay(1, 4*(values.MAX_CELL+1)+4*values.MAX_DIMENSION)
                    exists = connection.execute(select(cells.c.dimension).where(_key(cells, identity),
                        cells.c.wave_id == wave, cells.c.dimension == dimension)).first()
                    if exists:
                        continue
                    raw = connection.scalar(select(func.substr(rm.cells.c.metrics_json, 1, values.MAX_CELL+1)).where(
                        rm.cells.c.tenant_id == current['tenant_id'], rm.cells.c.scope_type == 'wave',
                        rm.cells.c.scope_id == wave, rm.cells.c.dimension == dimension))
                    if len(dimension) > values.MAX_DIMENSION or raw is not None and len(raw) > values.MAX_CELL:
                        raise jobs.Unavailable('EXPORT_REPORT_CELL_INCOMPATIBLE')
                    _charge(connection, frame, values.MAX_CELL+4*values.MAX_DIMENSION+256)
                    connection.execute(cells.insert().values(input_id=identity, wave_id=wave, dimension=dimension, body=raw))
    except (jobs.Unavailable, ValueError, TypeError, RecursionError, DBAPIError) as error:
        code = (str(error) if isinstance(error, jobs.Unavailable) else 'EXPORT_REPORT_CAPTURE_DATABASE_FAILED'
            if isinstance(error, DBAPIError) else 'EXPORT_REPORT_CAPTURE_INVALID')
        # No quota release: the owner must retire this job's retained inputs.
        frame = _frame(connection, identity)
        _save(connection, frame, state='ABORTED', error_code=code[:80])
        connection.execute(control.update().where(control.c.id == 1, control.c.input_id == identity).values(input_id=None))
    return budget.used_entities


def _next_wave(connection, current, frame, budget):
    from app import console_read_facts as facts
    budget.pay(size=1024)
    live = select(facts.facts.c.entity_id.label('identity')).where(
        facts.facts.c.tenant_id == current['tenant_id'], facts.facts.c.entity_type == 'waves',
        facts.facts.c.source_id == frame['source_id'], facts.facts.c.entity_id > frame['wave_after'],
        facts.facts.c.entity_id <= frame['wave_frontier']).order_by(facts.facts.c.entity_id).limit(1).subquery()
    old = select(waves.c.wave_id.label('identity')).where(_key(waves, frame['input_id']),
        waves.c.source_id == frame['source_id'], waves.c.wave_id > frame['wave_after'],
        waves.c.wave_id <= frame['wave_frontier']).order_by(waves.c.wave_id).limit(1).subquery()
    candidates = union_all(select(live.c.identity), select(old.c.identity)).subquery()
    return connection.scalar(select(candidates.c.identity).order_by(candidates.c.identity).limit(1))


def _cell_keys(connection, current, frame, budget, *, maximum=None):
    """Two capped PK seeks, then DB-collation merge of at most 2*limit keys."""
    from app import console_read_models as rm
    wave = frame['current_wave']
    frontier = maximum is None
    limit = 1 if frontier else maximum
    # A frontier is fixed-size metadata of the already admitted wave phase.
    # Actual cell pages pay each candidate, including irrelevant dimensions.
    budget.pay(0 if frontier else limit, limit*(8*(values.MAX_CELL+1)+8*values.MAX_DIMENSION))
    live = select(rm.cells.c.dimension).where(rm.cells.c.tenant_id == current['tenant_id'],
        rm.cells.c.scope_type == 'wave', rm.cells.c.scope_id == wave, rm.cells.c.dimension > frame['cell_after'])
    old = select(cells.c.dimension).where(_key(cells, frame['input_id']), cells.c.wave_id == wave,
        cells.c.dimension > frame['cell_after'])
    if not frontier:
        live = live.where(rm.cells.c.dimension <= frame['cell_frontier'])
        old = old.where(cells.c.dimension <= frame['cell_frontier'])
    live = live.order_by(rm.cells.c.dimension.desc() if frontier else rm.cells.c.dimension).limit(limit).subquery()
    old = old.order_by(cells.c.dimension.desc() if frontier else cells.c.dimension).limit(limit).subquery()
    candidates = union_all(select(live.c.dimension), select(old.c.dimension)).subquery()
    query = select(candidates.c.dimension).distinct().order_by(
        candidates.c.dimension.desc() if frontier else candidates.c.dimension).limit(limit)
    result = list(connection.scalars(query))
    if any(type(key) is not str or len(key) > values.MAX_DIMENSION for key in result):
        raise jobs.Unavailable('EXPORT_REPORT_CELL_INCOMPATIBLE')
    return result


def _cell_page(connection, current, frame, budget, limit):
    from app import console_read_models as rm
    keys = _cell_keys(connection, current, frame, budget, maximum=limit)
    relevant = [key for key in keys if key.startswith('all:')]
    live = dict(connection.execute(select(rm.cells.c.dimension,
        func.substr(rm.cells.c.metrics_json, 1, values.MAX_CELL+1)).where(
            rm.cells.c.tenant_id == current['tenant_id'], rm.cells.c.scope_type == 'wave',
            rm.cells.c.scope_id == frame['current_wave'], rm.cells.c.dimension.in_(relevant))).all()) if relevant else {}
    old = dict(connection.execute(select(cells.c.dimension, func.substr(cells.c.body, 1, values.MAX_CELL+1)).where(
        _key(cells, frame['input_id']), cells.c.wave_id == frame['current_wave'], cells.c.dimension.in_(relevant))).all()) if relevant else {}
    # Membership in old, not truthiness, preserves an explicit absent cell.
    values_page = [dict(dimension=key, body=old[key] if key in old else live.get(key)) for key in relevant]
    return keys, [row for row in values_page if row['body'] is not None]


@jobs._atomic
def advance(connection, current, identity, budget, *, limit=MAX_PAGE):
    """One restartable phase; EOF is an empty bounded indexed seek, not COUNT."""
    _root_owned(connection, current, budget)
    budget.pay(size=FRAME_BYTES)
    frame = _frame(connection, identity)
    if frame is None:
        raise jobs.Unavailable('EXPORT_REPORT_INPUT_MISSING')
    _owned(connection, current, frame, budget)
    if not jobs._int(limit, 1, MAX_PAGE):
        raise ValueError('Invalid report page limit')
    if frame['current_wave'] is None:
        budget.pay(1)
        wave = _next_wave(connection, current, frame, budget)
        if wave is None:
            chain = hashlib.sha256(bytes.fromhex(frame['chain'])+b'EOF'+str(frame['row_count']).encode()).hexdigest()
            _save(connection, frame, state='SEALED', chain=chain)
            connection.execute(control.update().where(control.c.id == 1, control.c.input_id == identity).values(input_id=None))
            return frame
        saved = _freeze_wave(connection, current, frame, wave, budget, entity_units=0)
        if saved['source_id'] != frame['source_id']:
            _save(connection, frame, wave_after=wave)
            return frame
        _save(connection, frame, current_wave=wave, cell_after='', totals_json=_json(values.empty_totals(), FRAME_BYTES))
        last = _cell_keys(connection, current, frame, budget)
        _save(connection, frame, cell_frontier=last[0] if last else '')
        return frame
    maximum = min(limit, budget.entities-budget.used_entities)
    if maximum < 1:
        raise inputs.Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
    keys, page = _cell_page(connection, current, frame, budget, maximum)
    total = values.fold(json.loads(frame['totals_json']), page)
    if keys:
        _save(connection, frame, cell_after=keys[-1], totals_json=_json(total, FRAME_BYTES))
        return frame
    saved = _wave(connection, frame, frame['current_wave'])
    if saved is None or saved['source_id'] != frame['source_id']:
        raise jobs.Unavailable('EXPORT_REPORT_WAVE_MISSING')
    row = values.csv_values(json.loads(frame['source_json']), json.loads(saved['packet_json']), total, json.loads(saved['times_json']))
    body = _json(row, ROW_BYTES)
    digest = hashlib.sha256(body.encode()).hexdigest()
    chain = hashlib.sha256(bytes.fromhex(frame['chain'])+bytes.fromhex(digest)).hexdigest()
    _charge(connection, frame, ROW_BYTES+512)
    connection.execute(rows.insert().values(input_id=identity, ordinal=frame['row_count'], wave_id=frame['current_wave'],
        body=body, sha256=digest, chain=chain))
    _save(connection, frame, row_count=frame['row_count']+1, wave_after=frame['current_wave'], current_wave=None,
        cell_after='', cell_frontier=None, totals_json=_json(values.empty_totals(), FRAME_BYTES), chain=chain)
    return frame
