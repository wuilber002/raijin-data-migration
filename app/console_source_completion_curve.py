"""Private, restartable autoscale curve at the sealed source-completion point.

Paid chronological pages reproduce the native stride/terminal tuple rule.
Full strings remain pinned canonical artifacts, not an unbounded public JSON.
No reader starts preparation, repairs a point, or reads operational history.
"""
import hashlib
import json

from sqlalchemy import (BigInteger, Boolean, CheckConstraint, Column, DateTime,
    Integer, MetaData, String, Table, Text, func, select, update)

from app import console_completion_frames as frames, console_completion_contexts as contexts
from app import console_completion_inputs as inputs, console_completion_windows as windows
from app import console_completion_texts as texts

VERSION = 1
MAX_POINTS = 121
MAX_POINT = 4096
KIND = 'transfer_dispatch_batches'
NUMBERS = ('worker_target', 'observed_lane_mbps', 'observed_per_raiju_mbps', 'host_capacity_factor', 'marginal_gain_mbps')
metadata = MetaData()


def _identity():
    return (Column('tenant_id', String(64), primary_key=True), Column('generation', String(32), primary_key=True))


jobs = Table('console_source_completion_curve_jobs', metadata, *_identity(),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('source_id', BigInteger, nullable=False), Column('state', String(16), nullable=False),
    Column('total', BigInteger, nullable=False), Column('stride', BigInteger, nullable=False),
    Column('seen', BigInteger, nullable=False), Column('samples', Integer, nullable=False),
    Column('terminal_added', Boolean, nullable=False), Column('cursor_at', DateTime(timezone=True)),
    Column('cursor_id', BigInteger))
points = Table('console_source_completion_curve_points', metadata, *_identity(),
    Column('ordinal', Integer, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('batch_id', BigInteger, nullable=False), Column('position', BigInteger, nullable=False),
    Column('packet_json', Text, nullable=False), Column('checksum', String(64), nullable=False),
    CheckConstraint(f'length(packet_json)<={MAX_POINT}', name='ck_source_completion_curve_packet'))


def _key(table, current, generation):
    return table.c.tenant_id == current['tenant_id'], table.c.generation == generation


def _parent(connection, current, generation):
    from app import console_source_completion_builds as builds, console_read_models as rm
    parent = builds._get(connection, current, generation)
    if (parent['state'] not in {'BUILDING', 'DONE'} or parent['phase'] not in {'AUTOSCALE_CURVE', 'COMPLETION_DOCUMENT'}
            or parent['context']['state'] != 'SEALED' or parent['context']['frame']['state'] != 'SEALED'):
        raise rm.ProjectionUnavailable('Curva aguarda o ponto completo e selado da conclusão.')
    return parent


def _get(connection, current, generation):
    from app import console_read_models as rm
    parent = _parent(connection, current, generation)
    row = connection.execute(select(jobs).where(*_key(jobs, current, generation))).mappings().first()
    try:
        total = parent['summary']['batch_stats']['batches']
        if (row is None or row['protocol'] != VERSION or row['root_generation'] != current['generation']
                or row['source_id'] != parent['source_id'] or row['state'] not in {'SCANNING', 'DONE'}
                or type(row['total']) is not int or row['total'] != total
                or type(row['stride']) is not int or row['stride'] != max(1, (total+119)//120)
                or type(row['seen']) is not int or not 0 <= row['seen'] <= total
                or type(row['samples']) is not int or not 0 <= row['samples'] <= MAX_POINTS
                or type(row['terminal_added']) is not bool):
            raise ValueError('Invalid completion curve checkpoint')
        regular = (row['seen']-1)//row['stride']+1 if row['seen'] else 0
        if (row['samples'] != regular+int(row['terminal_added'])
                or row['terminal_added'] and (row['seen'] != total or not total or (total-1)%row['stride'] == 0)
                or (row['cursor_at'] is None) != (row['cursor_id'] is None)
                or (row['seen'] == 0) != (row['cursor_id'] is None)
                or row['cursor_id'] is not None and (type(row['cursor_id']) is not int
                    or not 0 < row['cursor_id'] <= parent['context']['frame']['batch_frontier'])
                or row['state'] == 'DONE' and row['seen'] != total):
            raise ValueError('Incoherent completion curve cursor')
        if row['seen'] == total and total:
            stats = parent['summary']['batch_stats']
            if (windows._time(row['cursor_at']), row['cursor_id']) != (windows._time(stats['last_at']), stats['last_id']):
                raise ValueError('Completion curve terminal differs from telemetry')
        job = dict(row, parent=parent)
        if row['samples']:
            last = _point(connection, current, job, row['samples']-1)
            if (windows._time(last['input']['started_at']), last['batch_id']) > (windows._time(row['cursor_at']), row['cursor_id']):
                raise ValueError('Completion curve sample exceeds its cursor')
        return job
    except (ValueError, KeyError, TypeError, OverflowError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Curva de conclusão incompatível; checkpoint preservado.') from error


def begin(connection, current, generation):
    from app import console_read_models as rm
    frames._check(connection, current)
    with connection.begin_nested():
        parent = _parent(connection, current, generation)
        if connection.execute(select(jobs.c.protocol).where(*_key(jobs, current, generation))).first():
            return _get(connection, current, generation)
        if parent['phase'] != 'AUTOSCALE_CURVE':
            raise rm.ProjectionUnavailable('Curva ausente após sua fase; reconstrução privada explícita necessária.')
        total = parent['summary']['batch_stats']['batches']
        connection.execute(jobs.insert().values(tenant_id=current['tenant_id'], generation=generation,
            protocol=VERSION, root_generation=current['generation'], source_id=parent['source_id'], state='SCANNING',
            total=total, stride=max(1, (total+119)//120), seen=0, samples=0, terminal_added=False))
        frames._check(connection, current)
        return _get(connection, current, generation)


def _reference(packet, item, identity):
    if type(packet.get('completion_text_version')) is not int or packet['completion_text_version'] != texts.VERSION:
        raise ValueError('Completion curve requires prepared historical texts')
    ref = texts.descriptor(packet['completion_text_ref'])
    if (ref['batch_id'], ref['source_id'], ref['wave_id']) != (identity, item['source_id'], item['wave_id']):
        raise ValueError('Completion curve text has another parent')
    return ref


def _semantic(point):
    # Compare ORIGINAL tuple values, not rendered rounding/defaults or IDs.
    # The canonical signature includes both strings and distinguishes NULL/''.
    item = point['input']
    return (item['started_at'], *(item[name] for name in NUMBERS), point['text_ref']['signature'])


def _assert_references(connection, decoded):
    references = texts.packets(connection, [dict(id=point['batch_id'], source_id=point['input']['source_id'],
        wave_id=point['input']['wave_id'], completion_text_protocol=texts.VERSION,
        completion_text_tracking=point['text_ref']['tracking'], completion_text_revision=point['text_ref']['revision'])
        for point in decoded])
    if any(references[point['batch_id']]['completion_text_ref'] != point['text_ref'] for point in decoded):
        raise ValueError('Missing/incompatible canonical completion curve text')


def _decode(row, job, ordinal):
    if (row is None or row['protocol'] != VERSION or row['ordinal'] != ordinal
            or not isinstance(row['packet_json'], str) or len(row['packet_json']) > MAX_POINT
            or not texts._hex(row['checksum'], 64)
            or hashlib.sha256(row['packet_json'].encode()).hexdigest() != row['checksum']):
        raise ValueError('Missing/incompatible completion curve point')
    point = json.loads(row['packet_json'])
    if (not isinstance(point, dict) or set(point) != {'v','ordinal','position','batch_id','input','text_ref'}
            or type(point['v']) is not int or point['v'] != VERSION
            or any(type(point[name]) is not int for name in ('ordinal','position','batch_id'))
            or point['ordinal'] != ordinal or point['batch_id'] != row['batch_id'] or point['position'] != row['position']
            or not 0 < point['batch_id'] <= job['parent']['context']['frame']['batch_frontier']
            or not 0 <= point['position'] < job['total']):
        raise ValueError('Invalid completion curve point identity')
    regular = (job['seen']-1)//job['stride']+1 if job['seen'] else 0
    expected = job['total']-1 if job['terminal_added'] and ordinal == regular else ordinal*job['stride']
    if point['position'] != expected: raise ValueError('Invalid completion curve sample position')
    item = inputs.packet(KIND, dict(completion_input_version=inputs.VERSION, completion_input=point['input']))
    if item['source_id'] != job['source_id']: raise ValueError('Wrong completion curve source')
    _reference(dict(completion_text_version=texts.VERSION, completion_text_ref=point['text_ref']), item, point['batch_id'])
    return point


def _point(connection, current, job, ordinal):
    row = connection.execute(select(*(func.substr(column, 1, MAX_POINT+1).label(column.name)
        if column.name == 'packet_json' else column for column in points.c)).where(
            *_key(points, current, job['generation']), points.c.ordinal == ordinal)).mappings().first()
    return _decode(row, job, ordinal)


def _store(connection, current, job, identity, position, item, ref):
    from app import console_read_models as rm
    point = dict(v=VERSION, ordinal=job['samples'], position=position, batch_id=identity, input=item, text_ref=ref)
    raw = rm.dumps(point)
    if len(raw) > MAX_POINT: raise ValueError('Oversized completion curve point')
    connection.execute(points.insert().values(tenant_id=current['tenant_id'], generation=job['generation'],
        ordinal=job['samples'], protocol=VERSION, position=position, batch_id=identity,
        packet_json=raw, checksum=hashlib.sha256(raw.encode()).hexdigest()))
    job['samples'] += 1
    return point


def advance(connection, current, generation, *, limit=100):
    from app import console_read_models as rm
    frames._check(connection, current, limit)
    with connection.begin_nested():
        job = _get(connection, current, generation)
        if job['state'] == 'DONE': return 0
        after = (job['cursor_at'], job['cursor_id']) if job['cursor_id'] is not None else None
        page = frames.page(connection, current, generation, KIND, after=after, limit=limit)
        if job['seen']+len(page['items']) > job['total']:
            raise rm.ProjectionUnavailable('Curva excedeu o total congelado de decisões.')
        frozen = contexts.lookup(connection, current, generation, KIND, [row['entity_id'] for row in page['items']])
        previous = _point(connection, current, job, job['samples']-1) if job['samples'] else None
        referenced = []
        try:
            for row in page['items']:
                identity, position = row['entity_id'], job['seen']
                item = inputs.packet(KIND, frozen[identity])
                if item['source_id'] != job['source_id'] or windows._time(item['started_at']) != row['started_at']:
                    raise ValueError('Completion curve geometry differs from frozen scalar input')
                selected, terminal = position%job['stride'] == 0, position == job['total']-1
                if selected or terminal:
                    ref = _reference(frozen[identity], item, identity)
                    point = dict(batch_id=identity, input=item, text_ref=ref)
                    referenced.append(point)
                    if selected or previous is None or _semantic(point) != _semantic(previous):
                        previous = _store(connection, current, job, identity, position, item, ref)
                        if not selected: job['terminal_added'] = True
                job.update(seen=job['seen']+1, cursor_at=row['started_at'], cursor_id=identity)
            _assert_references(connection, referenced)
            if page['next_after'] is None:
                if job['seen'] != job['total']: raise ValueError('Completion curve did not reach its frozen total')
                job['state'] = 'DONE'
            connection.execute(update(jobs).where(*_key(jobs, current, generation)).values(**{
                name:job[name] for name in ('seen','samples','terminal_added','cursor_at','cursor_id','state')}))
            _get(connection, current, generation)
            frames._check(connection, current, limit)
            return max(1, len(page['items']))
        except (ValueError, KeyError, TypeError, OverflowError, RecursionError) as error:
            raise rm.ProjectionUnavailable('Curva aguarda textos/insumos históricos íntegros; ponto não será reparado com dados atuais.') from error


def _complete(connection, current, generation):
    from app import console_read_models as rm
    job = _get(connection, current, generation)
    if job['state'] != 'DONE': raise rm.ProjectionUnavailable('Curva da conclusão ainda está em preparação.')
    return job


def _render(point):
    item = point['input']
    return dict(at=windows._time(item['started_at']), workers=int(item['worker_target'] or 0),
        lane_mbps=round(float(item['observed_lane_mbps'] or 0), 2),
        per_raiju_mbps=round(float(item['observed_per_raiju_mbps'] or 0), 2),
        host_capacity_factor=round(float(item['host_capacity_factor'] or 1), 2),
        marginal_gain_mbps=round(float(item['marginal_gain_mbps'] or 0), 2), text_reference=point['text_ref'])


def _assert_frozen(connection, current, generation, decoded):
    """Read-only fixed-key check; SEALED copies, never lookup's live capture."""
    saved = contexts._rows(connection, current, generation, KIND, [point['batch_id'] for point in decoded])
    for point in decoded:
        packet = contexts._decode(saved[point['batch_id']], KIND)
        item = inputs.packet(KIND, packet)
        if item != point['input'] or _reference(packet, item, point['batch_id']) != point['text_ref']:
            raise ValueError('Completion curve differs from its sealed source packet')


def result(connection, current, generation):
    """Bounded private result; not the public complete-source DTO or a repair."""
    from app import console_read_models as rm
    job = _complete(connection, current, generation)
    rows = list(connection.execute(select(*(func.substr(column, 1, MAX_POINT+1).label(column.name)
        if column.name == 'packet_json' else column for column in points.c)).where(*_key(points, current, generation))
        .order_by(points.c.ordinal).limit(MAX_POINTS+1)).mappings())
    try:
        if len(rows) != job['samples']: raise ValueError('Incomplete completion curve samples')
        decoded = [_decode(row, job, ordinal) for ordinal, row in enumerate(rows)]
        _assert_frozen(connection, current, generation, decoded)
        keys = [(windows._time(point['input']['started_at']), point['batch_id']) for point in decoded]
        if any(right <= left for left, right in zip(keys, keys[1:])): raise ValueError('Unordered completion curve')
        _assert_references(connection, decoded)
        return dict(protocol=VERSION, source_id=job['source_id'], generation=generation,
            total_decisions=job['total'], stride=job['stride'], points=[_render(point) for point in decoded])
    except (ValueError, KeyError, TypeError, OverflowError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Curva congelada incompatível; nenhuma leitura atual substitui a evidência.') from error


def text_part(connection, current, generation, ordinal, part):
    """Caller first authorizes the parent context; one point and bounded part."""
    from app import console_read_models as rm
    job = _complete(connection, current, generation)
    if type(ordinal) is not int or not 0 <= ordinal < job['samples']: raise ValueError('Invalid curve point ordinal')
    try:
        point = _point(connection, current, job, ordinal)
        _assert_frozen(connection, current, generation, [point])
    except (ValueError, KeyError, TypeError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Ponto histórico da curva incompatível.') from error
    ref = texts.pinned(connection, point['text_ref'], batch_id=point['batch_id'],
        source_id=job['source_id'], wave_id=point['input']['wave_id'])
    body, checksum = texts.part(connection, ref, part)
    return dict(body=body, checksum=checksum, part=part, parts=ref['parts'], chars=ref['chars'], signature=ref['signature'])
