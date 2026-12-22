"""Private, resumable whole-source throughput materialization.

Consumes one already frozen completion context. Every input, overlap, event
page and output page has a paid durable cursor; neither HTTP nor startup starts
this producer. Resolution is part of its identity, not silently fixed at 180.
This is not yet the driver/freshness gate for the active-source public reader.
"""

import json
import math
import hashlib
from datetime import timedelta

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Float, Index,
    Integer, MetaData, String, Table, Text, func, inspect, literal_column, select, text, tuple_, update)

from app import console_completion_contexts as contexts, console_completion_frames as frames
from app import console_completion_inputs as inputs, console_completion_windows as windows

VERSION = 1
MAX_CONTROL = 4096
MAX_POINT = 2048
PHASES = ('SEGMENTS', 'MEASUREMENTS', 'BOUNDS', 'INIT', 'INTERVALS', 'MEASURED', 'PEAKS', 'OUTPUT', 'DONE')
metadata = MetaData()


def _identity():
    return (Column('tenant_id', String(64), primary_key=True),
        Column('generation', String(32), primary_key=True),
        Column('resolution', Integer, primary_key=True))


jobs = Table('console_source_series_jobs', metadata, *_identity(),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('input_kind',String(16),nullable=False,server_default=text("'completion'")),
    Column('base_resolution',Integer),
    Column('source_id', BigInteger, nullable=False), Column('phase', String(24), nullable=False),
    Column('control_json', Text, nullable=False))
intervals = Table('console_source_series_intervals', metadata, *_identity(),
    Column('queue_id', BigInteger, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('segment_id', BigInteger, nullable=False), Column('started_at', DateTime(timezone=True), nullable=False),
    Column('completed_at', DateTime(timezone=True), nullable=False), Column('size_bytes', BigInteger, nullable=False),
    Index('ix_source_series_interval_time', 'tenant_id', 'generation', 'resolution', 'started_at', 'segment_id',
        postgresql_where=text('completed_at > started_at'),
        sqlite_where=text('completed_at > started_at')))
_bad_interval = intervals.c.protocol != literal_column(str(VERSION))
Index('ix_source_series_interval_bad', intervals.c.tenant_id, intervals.c.generation, intervals.c.resolution,
    intervals.c.queue_id, postgresql_where=_bad_interval, sqlite_where=_bad_interval)
measurements = Table('console_source_series_measurements', metadata, *_identity(),
    Column('measurement_id', BigInteger, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('observed_at', DateTime(timezone=True), nullable=False), Column('mbps', Float, nullable=False),
    Column('workers', BigInteger, nullable=False),
    Index('ix_source_series_measurement_time', 'tenant_id', 'generation', 'resolution', 'observed_at', 'measurement_id'))
bins = Table('console_source_series_bins', metadata, *_identity(),
    Column('bin_id', Integer, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('byte_seconds', Float, nullable=False), Column('worker_seconds', Float, nullable=False),
    Column('rate_sum', Float, nullable=False), Column('workers_sum', String(80), nullable=False),
    Column('measurement_count', BigInteger, nullable=False), Column('min_workers', BigInteger),
    Column('max_workers', BigInteger, nullable=False), Column('peak_workers', BigInteger, nullable=False),
    Column('sealed', Boolean, nullable=False), Column('point_json', Text), Column('point_checksum', String(64)))
events = Table('console_source_series_events', metadata, *_identity(),
    Column('bin_id', Integer, primary_key=True), Column('at', DateTime(timezone=True), primary_key=True),
    Column('delta', Integer, primary_key=True), Column('segment_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False))


def _key(table, current, generation, resolution):
    return (table.c.tenant_id == current['tenant_id'], table.c.generation == generation,
        table.c.resolution == resolution)


def _base(current, generation, resolution):
    return dict(tenant_id=current['tenant_id'], generation=generation, resolution=resolution, protocol=VERSION)


def _resolution(value):
    if type(value) is not int or not 24 <= value <= 360:
        raise ValueError('Source series resolution must be an integer from 24 to 360')


def _decode(raw):
    if not isinstance(raw, str) or len(raw) > MAX_CONTROL:
        raise ValueError('Invalid source series control size')
    value = json.loads(raw)
    if (not isinstance(value, dict) or set(value) != {'after', 'partial', 'samples', 'measurement_samples',
            'start', 'end', 'count', 'limit_mbps', 'step', 'active', 'peak'}
            or any(type(value[name]) is not int or not 0 <= value[name] <= windows.MAX_COUNT
                for name in ('samples', 'measurement_samples', 'count', 'step', 'active', 'peak'))
            or value['count'] > 360 or value['step'] > 360 or value['active'] > value['peak']
            or type(value['limit_mbps']) not in (int, float)
            or not math.isfinite(value['limit_mbps']) or value['limit_mbps'] < 0):
        raise ValueError('Invalid source series control')
    start, end = windows._time(value['start']), windows._time(value['end'])
    if (start is None) != (end is None) or start is not None and end < start:
        raise ValueError('Invalid source series bounds')
    return value


def _time_cursor(cursor, *, event=False):
    length = 3 if event else 2
    if (not isinstance(cursor, list) or len(cursor) != length or windows._time(cursor[0]) is None
            or type(cursor[-1]) is not int or not 0 < cursor[-1] <= windows.MAX_COUNT
            or event and (type(cursor[1]) is not int or cursor[1] not in (-1, 1))):
        raise ValueError('Invalid source series temporal cursor')


def install(connection):
    metadata.create_all(connection)
    columns={column['name'] for column in inspect(connection).get_columns(jobs.name)}
    if 'input_kind' not in columns:
        connection.execute(text("ALTER TABLE console_source_series_jobs ADD COLUMN input_kind VARCHAR(16) NOT NULL DEFAULT 'completion'"))
    if 'base_resolution' not in columns:
        connection.execute(text('ALTER TABLE console_source_series_jobs ADD COLUMN base_resolution INTEGER'))


def _inputs_resolution(job):
    return job['base_resolution'] if job['base_resolution'] is not None else job['resolution']


def _output_resolution(job):
    # With <=24 evidence intervals/measurements every supported resolution
    # has exactly the same bins, not an approximation or fixed-180 response.
    return 24 if job['base_resolution'] is not None and job['data']['count']<=24 else job['resolution']


def _context(connection,current,generation,input_kind):
    from app import console_read_models as rm
    if input_kind=='throughput':
        from app import console_source_series_inputs as capture
        value=capture._get(connection,current,generation)
        if value['state']!='SEALED':raise rm.ProjectionUnavailable('Série aguarda captura específica selada.')
        return value
    if input_kind!='completion':raise rm.ProjectionUnavailable('Protocolo de insumos da série desconhecido.')
    value=contexts._get(connection,current,generation)
    if (value['state']=='ABORTED' or value['kind_index']!=len(contexts.KINDS) or value['frame']['state']!='SEALED'):
        raise rm.ProjectionUnavailable('Série aguarda contexto completo congelado.')
    return value


def _get(connection, current, generation, resolution):
    from app import console_read_models as rm
    _resolution(resolution)
    row = connection.execute(select(*(func.substr(column, 1, MAX_CONTROL+1).label(column.name)
        if column.name == 'control_json' else column for column in jobs.c)).where(
            *_key(jobs, current, generation, resolution))).mappings().first()
    try:
        context=_context(connection,current,generation,row['input_kind']) if row else None
        if (not row or row['protocol'] != VERSION or row['root_generation'] != current['generation']
                or row['source_id'] != context['source_id'] or row['phase'] not in PHASES):
            raise ValueError('Source series has no complete frozen context')
        data = _decode(row['control_json'])
        if row['base_resolution'] is not None:
            if (type(row['base_resolution']) is not int or row['base_resolution']!=24 or resolution<=24
                    or row['input_kind']!='throughput' or row['phase'] in {'SEGMENTS','MEASUREMENTS','BOUNDS'}):
                raise ValueError('Invalid shared series inputs')
            base=_get(connection,current,generation,24)
            if base['phase']!='DONE' or base['base_resolution'] is not None or base['input_kind']!='throughput':
                raise ValueError('Shared series inputs are not sealed')
            if any(data[field]!=base['data'][field] for field in ('samples','measurement_samples','start','end','limit_mbps')):
                raise ValueError('Shared series input identity changed')
        after, phase = data['after'], row['phase']
        if phase in {'SEGMENTS', 'MEASUREMENTS'}:
            kind = 'transfer_lane_segments' if phase == 'SEGMENTS' else 'transfer_lane_measurements'
            if type(after) is not int or not 0 <= after <= context['frontiers'][kind]:
                raise ValueError('Source series capture cursor exceeds its frontier')
        elif phase in {'BOUNDS', 'INTERVALS', 'MEASURED', 'PEAKS'}:
            if after is not None:
                _time_cursor(after, event=phase == 'PEAKS')
                kind = 'transfer_lane_measurements' if phase == 'MEASURED' else 'transfer_lane_segments'
                if after[-1] > context['frontiers'][kind]:
                    raise ValueError('Source series temporal cursor exceeds its frontier')
        elif after is not None:
            raise ValueError('Unexpected source series cursor')
        partial = data['partial']
        if partial is not None and (phase != 'INTERVALS' or not isinstance(partial, list) or len(partial) != 2
                or type(partial[0]) is not int or not 0 < partial[0] <= windows.MAX_COUNT
                or type(partial[1]) is not int or not 0 <= partial[1] < data['count']):
            raise ValueError('Invalid source series overlap cursor')
        if (data['count'] > resolution or data['step'] > data['count']
                or data['samples'] > context['frontiers']['transfer_lane_segments']
                or data['measurement_samples'] > context['frontiers']['transfer_lane_measurements']
                or data['peak'] > data['samples']
                or PHASES.index(phase) >= PHASES.index('INIT') and data['count'] != (
                    min(resolution, max(1, data['samples'], data['measurement_samples']))
                    if data['samples'] or data['measurement_samples'] else 0)
                or phase == 'DONE' and data['step'] != data['count']):
            raise ValueError('Incoherent source series output frontier')
        return dict(row, data=data)
    except (ValueError, TypeError, KeyError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Série da source incompatível; checkpoint preservado.') from error


def _save(connection, current, job, *, phase=None):
    from app import console_read_models as rm
    encoded = rm.dumps(job['data'])
    _decode(encoded)
    connection.execute(update(jobs).where(*_key(jobs, current, job['generation'], job['resolution']))
        .values(control_json=encoded, phase=phase or job['phase']))


def begin(connection, current, generation, *, resolution=180,input_kind='completion',base_resolution=None):
    """Private Root entry. Does not freeze a later context or promote a reader."""
    from app import console_read_models as rm
    frames._check(connection, current)
    _resolution(resolution)
    from app import console_flight_retention
    console_flight_retention.readable(connection,current,generation)
    if base_resolution is not None and (type(base_resolution) is not int or base_resolution!=24
            or resolution<=24 or input_kind!='throughput'):
        raise ValueError('Shared throughput inputs require the sealed resolution 24')
    with connection.begin_nested():
        context = _context(connection,current,generation,input_kind)
        if not rm.scopes.source_allowed(connection, context['source_id']):
            raise rm.ProjectionUnavailable('Série aguarda contexto completo da source.')
        if connection.execute(select(jobs.c.protocol).where(*_key(jobs, current, generation, resolution))).first():
            existing=_get(connection,current,generation,resolution)
            if existing['input_kind']!=input_kind or existing['base_resolution']!=base_resolution:
                raise rm.ProjectionUnavailable('Série já vinculada a outro protocolo de captura.')
            return existing  # Never reset existing/future work.
        if input_kind=='throughput':limit=context['limit_mbps']
        else:
            source = contexts.lookup(connection, current, generation, 'sources', [context['source_id']])[context['source_id']]
            settings = contexts.lookup(connection, current, generation, 'runtime_settings', [1])[1]
            basis = inputs.packet('sources', source)['completion_estimate_json'] or {}
            limit = basis.get('link_mbps')
            if limit is None: limit = inputs.packet('runtime_settings', settings)['max_throughput_mbps']
        data = dict(after=0, partial=None, samples=0, measurement_samples=0, start=None, end=None,
            count=0, limit_mbps=float(limit), step=0, active=0, peak=0)
        phase='SEGMENTS'
        if base_resolution is not None:
            base=_get(connection,current,generation,base_resolution)
            if base['input_kind']!='throughput' or base['phase']!='DONE' or base['base_resolution'] is not None:
                raise rm.ProjectionUnavailable('Insumos compartilhados aguardam base selada.')
            data=dict(base['data'],after=None,partial=None,step=0,active=0,peak=0)
            data['count']=min(resolution,max(1,data['samples'],data['measurement_samples'])) if (
                data['samples'] or data['measurement_samples']) else 0
            phase='INIT'
            if data['count']<=24:
                data['step']=data['count'];phase='DONE'
        _decode(rm.dumps(data))
        # No child from a previous, interrupted protocol may be adopted silently.
        for table in (intervals, measurements, bins, events):
            if connection.execute(select(table.c.protocol).where(*_key(table, current, generation, resolution)).limit(1)).first():
                raise rm.ProjectionUnavailable('Série sem controle possui filhos; dados preservados.')
        connection.execute(jobs.insert().values(**_base(current, generation, resolution), root_generation=current['generation'],
            source_id=context['source_id'],input_kind=input_kind,base_resolution=base_resolution,phase=phase, control_json=rm.dumps(data)))
        frames._check(connection, current)
        return _get(connection, current, generation, resolution)


def _validate(row):
    if type(row['protocol']) is not int or row['protocol'] != VERSION:
        raise ValueError('Future source series child protocol')
    def integer(name, minimum=0):
        return type(row[name]) is int and minimum <= row[name] <= windows.MAX_COUNT
    if 'size_bytes' in row and (not all(integer(name, 1) for name in ('queue_id', 'segment_id', 'size_bytes'))
            or windows._time(row['started_at']) is None or windows._time(row['completed_at']) is None):
        raise ValueError('Invalid source series interval')
    if 'measurement_id' in row and (not integer('measurement_id', 1) or not integer('workers', 1)
            or windows._time(row['observed_at']) is None or type(row['mbps']) not in (int, float)
            or not math.isfinite(row['mbps']) or row['mbps'] <= 0):
        raise ValueError('Invalid source series measurement')
    if 'worker_seconds' in row:
        if (not integer('bin_id') or row['bin_id'] >= 360 or not integer('measurement_count')
                or not integer('max_workers') or not integer('peak_workers')
                or not isinstance(row['workers_sum'], str) or not 1 <= len(row['workers_sum']) <= 80
                or not row['workers_sum'].isascii() or not row['workers_sum'].isdigit()
                or int(row['workers_sum']) > row['measurement_count']*windows.MAX_COUNT
                or (row['min_workers'] is None) != (row['measurement_count'] == 0)
                or row['min_workers'] is not None and (not integer('min_workers', 1) or row['min_workers'] > row['max_workers'])
                or any(type(row[name]) not in (int, float) or not math.isfinite(row[name]) or row[name] < 0
                    for name in ('byte_seconds', 'worker_seconds', 'rate_sum'))):
            raise ValueError('Invalid source series bin accumulator')
    if 'delta' in row and (not integer('segment_id', 1) or windows._time(row['at']) is None
            or type(row['delta']) is not int or row['delta'] not in (-1, 1)):
        raise ValueError('Invalid source series event')


def _bounds(data, start, end):
    start, end = windows._time(start), windows._time(end)
    previous_start, previous_end = windows._time(data['start']), windows._time(data['end'])
    data['start'] = min(start, previous_start).isoformat() if previous_start is not None else start.isoformat()
    data['end'] = max(end, previous_end).isoformat() if previous_end is not None else end.isoformat()


def _capture(connection, current, job, limit):
    from app import console_read_models as rm
    phase, data = job['phase'], job['data']
    kind = 'transfer_lane_segments' if phase == 'SEGMENTS' else 'transfer_lane_measurements'
    provider=contexts
    if job['input_kind']=='throughput':
        from app import console_source_series_inputs as provider
    page = provider.page(connection, current, job['generation'], kind, after=data['after'], limit=limit)
    for identity, packet in page['items'].items():
        item = inputs.packet(kind, packet)
        if phase == 'SEGMENTS':
            if item['completed_at'] is None or item['bytes_transferred'] <= 0: continue
            start = windows._time(item['started_at'])
            existing = connection.execute(select(intervals).where(*_key(intervals, current, job['generation'], job['resolution']),
                intervals.c.queue_id == item['queue_item_id'])).mappings().first()
            if existing:
                _validate(existing)
                if (start, identity) <= (windows._time(existing['started_at']), existing['segment_id']): continue
            # Select latest positive closed BEFORE rejecting reversed intervals.
            rm._upsert(connection, intervals, dict(**_base(current, job['generation'], job['resolution']),
                queue_id=item['queue_item_id'], segment_id=identity, started_at=start,
                completed_at=windows._time(item['completed_at']), size_bytes=item['bytes_transferred']),
                ('tenant_id', 'generation', 'resolution', 'queue_id'),
                ('protocol', 'segment_id', 'started_at', 'completed_at', 'size_bytes'))
        elif item['aggregate_mbps'] > 0 and item['active_workers'] > 0:
            at = windows._time(item['observed_at'])
            connection.execute(measurements.insert().values(**_base(current, job['generation'], job['resolution']),
                measurement_id=identity, observed_at=at, mbps=item['aggregate_mbps'], workers=item['active_workers']))
            data['measurement_samples'] += 1
            _bounds(data, at, at)
    if page['items']: data['after'] = max(page['items'])
    if page['next_after'] is None:
        data['after'] = 0 if phase == 'SEGMENTS' else None
        phase = 'MEASUREMENTS' if phase == 'SEGMENTS' else 'BOUNDS'
    _save(connection, current, job, phase=phase)
    return max(1, len(page['items']))


def _time_page(connection, current, job, table, stamp, identity, limit):
    query = select(table).where(*_key(table, current, job['generation'],_inputs_resolution(job)))
    if table is intervals: query = query.where(intervals.c.completed_at > intervals.c.started_at)
    after = job['data']['after']
    if after is not None: query = query.where(tuple_(stamp, identity) > (windows._time(after[0]), after[1]))
    rows = list(connection.execute(query.order_by(stamp, identity).limit(limit)).mappings())
    for row in rows: _validate(row)
    return rows


def _interval_bounds(connection, current, job, limit):
    data = job['data']
    if connection.execute(select(intervals.c.queue_id).where(*_key(intervals, current, job['generation'], job['resolution']),
            _bad_interval).limit(1)).first():
        raise ValueError('Future source series interval cannot be discarded as an invalid duration')
    page = _time_page(connection, current, job, intervals, intervals.c.started_at, intervals.c.segment_id, limit)
    for row in page:
        data['samples'] += 1
        _bounds(data, row['started_at'], row['completed_at'])
    if page: data['after'] = [windows._time(page[-1]['started_at']).isoformat(), page[-1]['segment_id']]
    phase = None
    if len(page) < limit:
        data['after'] = None
        data['count'] = min(job['resolution'], max(1, data['samples'], data['measurement_samples'])) if (
            data['samples'] or data['measurement_samples']) else 0
        phase = 'INIT'
    _save(connection, current, job, phase=phase)
    return max(1, len(page))


def _init(connection, current, job, limit):
    data = job['data']
    count = min(limit, data['count']-data['step'])
    if count:
        connection.execute(bins.insert(), [dict(**_base(current, job['generation'], job['resolution']),
            bin_id=index, byte_seconds=0., worker_seconds=0., rate_sum=0., workers_sum='0',
            measurement_count=0, min_workers=None, max_workers=0, peak_workers=0, sealed=False)
            for index in range(data['step'], data['step']+count)])
    data['step'] += count
    phase = None
    if data['step'] == data['count']:
        data['step'] = 0
        phase = 'INTERVALS' if data['count'] else 'DONE'
    _save(connection, current, job, phase=phase)
    return max(1, count)


def _span(data):
    start = windows._time(data['start'])
    span = max(1., (windows._time(data['end'])-start).total_seconds())
    return start, span, span/data['count']


def _index(at, start, seconds, count):
    return min(count-1, max(0, int((windows._time(at)-start).total_seconds()/seconds)))


def _bin(connection, current, job, identity):
    row = connection.execute(select(bins).where(*_key(bins, current, job['generation'], job['resolution']),
        bins.c.bin_id == identity)).mappings().first()
    if row is None: raise ValueError('Source series bin is missing')
    _validate(row)
    if row['sealed']: raise ValueError('Attempt to replace a sealed source series bin')
    return row


def _overlap(connection, current, job):
    data = job['data']
    if data['partial'] is None:
        selected = _time_page(connection, current, job, intervals, intervals.c.started_at, intervals.c.segment_id, 1)
        if not selected:
            data['after'] = None
            _save(connection, current, job, phase='MEASURED')
            return
        row = selected[0]
    else:
        row = connection.execute(select(intervals).where(*_key(intervals, current, job['generation'],_inputs_resolution(job)),
            intervals.c.queue_id == data['partial'][0])).mappings().first()
        if row is None: raise ValueError('Source series partial interval is missing')
        _validate(row)
    start, _span_seconds, seconds = _span(data)
    left, right = windows._time(row['started_at']), windows._time(row['completed_at'])
    index = data['partial'][1] if data['partial'] else _index(left, start, seconds, data['count'])
    last = _index(right, start, seconds, data['count'])
    if right <= left or index > last: raise ValueError('Invalid selected source series interval')
    bin_start = start+timedelta(seconds=index*seconds)
    bin_end = bin_start+timedelta(seconds=seconds)
    clipped_left, clipped_right = max(left, bin_start), min(right, bin_end)
    overlap = max(0., (clipped_right-clipped_left).total_seconds())
    target = _bin(connection, current, job, index)
    connection.execute(update(bins).where(*_key(bins, current, job['generation'], job['resolution']), bins.c.bin_id == index)
        .values(byte_seconds=target['byte_seconds']+row['size_bytes']*overlap/max(.001, (right-left).total_seconds()),
            worker_seconds=target['worker_seconds']+overlap))
    if overlap > 0:
        connection.execute(events.insert(), [dict(**_base(current, job['generation'], job['resolution']),
            bin_id=index, at=at, delta=delta, segment_id=row['segment_id'])
            for at, delta in ((clipped_left, 1), (clipped_right, -1))])
    if index == last:
        data['after'] = [left.isoformat(), row['segment_id']]
        data['partial'] = None
    else: data['partial'] = [row['queue_id'], index+1]
    _save(connection, current, job)


def _measured(connection, current, job, limit):
    data = job['data']
    page = _time_page(connection, current, job, measurements, measurements.c.observed_at, measurements.c.measurement_id, limit)
    start, _span_seconds, seconds = _span(data)
    for row in page:
        index = _index(row['observed_at'], start, seconds, data['count'])
        target = _bin(connection, current, job, index)
        connection.execute(update(bins).where(*_key(bins, current, job['generation'], job['resolution']), bins.c.bin_id == index)
            .values(rate_sum=target['rate_sum']+row['mbps'], workers_sum=str(int(target['workers_sum'])+row['workers']),
                measurement_count=target['measurement_count']+1,
                min_workers=min(target['min_workers'], row['workers']) if target['min_workers'] is not None else row['workers'],
                max_workers=max(target['max_workers'], row['workers'])))
    if page: data['after'] = [windows._time(page[-1]['observed_at']).isoformat(), page[-1]['measurement_id']]
    phase = None
    if len(page) < limit:
        data['after'] = None
        phase = 'PEAKS'
    _save(connection, current, job, phase=phase)
    return max(1, len(page))


def _peaks(connection, current, job, limit):
    data = job['data']
    if data['step'] == data['count']:
        data['step'] = 0
        _save(connection, current, job, phase='OUTPUT')
        return 1
    query = select(events).where(*_key(events, current, job['generation'], job['resolution']), events.c.bin_id == data['step'])
    if data['after'] is not None:
        cursor = data['after']
        query = query.where(tuple_(events.c.at, events.c.delta, events.c.segment_id)
            > (windows._time(cursor[0]), cursor[1], cursor[2]))
    page = list(connection.execute(query.order_by(events.c.at, events.c.delta, events.c.segment_id).limit(limit)).mappings())
    for row in page:
        _validate(row)
        if row['delta'] not in (-1, 1): raise ValueError('Invalid worker event')
        data['active'] += row['delta']
        if data['active'] < 0: raise ValueError('Source series worker events lost a start')
        data['peak'] = max(data['peak'], data['active'])
    if page:
        data['after'] = [windows._time(page[-1]['at']).isoformat(), page[-1]['delta'], page[-1]['segment_id']]
    if len(page) < limit:
        if data['active'] != 0: raise ValueError('Source series worker events lost an end')
        _bin(connection, current, job, data['step'])
        connection.execute(update(bins).where(*_key(bins, current, job['generation'], job['resolution']), bins.c.bin_id == data['step'])
            .values(peak_workers=data['peak']))
        data.update(after=None, active=0, peak=0, step=data['step']+1)
    _save(connection, current, job)
    return max(1, len(page))


def _point(job, row):
    data = job['data']
    if row['measurement_count']:
        samples = row['measurement_count']
        rate, average_workers = row['rate_sum']/samples, int(row['workers_sum'])/samples
        minimum_workers, maximum_workers = row['min_workers'], row['max_workers']
        provenance = 'MEASURED'
    elif row['byte_seconds'] > 0:
        _start, _span_seconds, seconds = _span(data)
        rate = row['byte_seconds']*8/seconds/1_000_000
        if data['limit_mbps']: rate = min(data['limit_mbps'], rate)
        average_workers = row['worker_seconds']/seconds
        minimum_workers, maximum_workers = int(average_workers > 0), row['peak_workers']
        provenance, samples = 'RECONSTRUCTED', 1
    else: return None
    start, span, _seconds = _span(data)
    return dict(at=start+timedelta(seconds=span*(row['bin_id']+.5)/data['count']),
        minimum_mbps=round(rate, 2), average_mbps=round(rate, 2), maximum_mbps=round(rate, 2),
        average_active_raijus=round(average_workers, 2), minimum_active_raijus=minimum_workers,
        maximum_active_raijus=maximum_workers, provenance=provenance, samples=samples)


def _output(connection, current, job, limit):
    from app import console_read_models as rm
    data = job['data']
    count = min(limit, data['count']-data['step'])
    for identity in range(data['step'], data['step']+count):
        row = _bin(connection, current, job, identity)
        point = _point(job, row)
        encoded = rm.dumps(point)
        if len(encoded) > MAX_POINT: raise ValueError('Source series output exceeds point budget')
        connection.execute(update(bins).where(*_key(bins, current, job['generation'], job['resolution']), bins.c.bin_id == identity)
            .values(sealed=True, point_json=encoded, point_checksum=hashlib.sha256(encoded.encode()).hexdigest()))
    data['step'] += count
    _save(connection, current, job, phase='DONE' if data['step'] == data['count'] else None)
    return max(1, count)


def advance(connection, current, generation, *, resolution=180, limit=100):
    """One admitted transactional page, with no original-domain query."""
    from app import console_read_models as rm
    frames._check(connection, current, limit)
    with connection.begin_nested():
        job = _get(connection, current, generation, resolution)
        phase = job['phase']
        if phase == 'DONE': return 0
        try:
            if phase in {'SEGMENTS', 'MEASUREMENTS'}: used = _capture(connection, current, job, limit)
            elif phase == 'BOUNDS': used = _interval_bounds(connection, current, job, limit)
            elif phase == 'INIT': used = _init(connection, current, job, limit)
            elif phase == 'INTERVALS':
                # Each overlap is charged, even a zero-overlap terminal bin.
                _overlap(connection, current, job)
                used = 1
            elif phase == 'MEASURED': used = _measured(connection, current, job, limit)
            elif phase == 'PEAKS': used = _peaks(connection, current, job, limit)
            else: used = _output(connection, current, job, limit)
            frames._check(connection, current, limit)
            return used
        except (ValueError, TypeError, KeyError, OverflowError, RecursionError) as error:
            raise rm.ProjectionUnavailable('Série da source incompatível; página revertida.') from error


def result(connection, current, generation, *, resolution=180):
    """At most 360 immutable points. Never starts/repairs/finishes a build."""
    from app import console_read_models as rm
    job = _get(connection, current, generation, resolution)
    data = job['data']
    if job['phase'] != 'DONE' or not rm.scopes.source_allowed(connection, job['source_id']):
        raise rm.ProjectionUnavailable('Preparando série histórica da source.')
    rows = list(connection.execute(select(bins.c.bin_id, bins.c.protocol, bins.c.sealed, bins.c.point_checksum,
        func.substr(bins.c.point_json, 1, MAX_POINT+1).label('point_json')).where(
            *_key(bins, current, generation,_output_resolution(job))).order_by(bins.c.bin_id).limit(data['count']+1)).mappings())
    if [row['bin_id'] for row in rows] != list(range(data['count'])):
        raise rm.ProjectionUnavailable('Série histórica perdeu páginas publicadas.')
    points = []
    for row in rows:
        if (row['protocol'] != VERSION or row['sealed'] is not True or not isinstance(row['point_json'], str)
                or len(row['point_json']) > MAX_POINT
                or hashlib.sha256(row['point_json'].encode()).hexdigest() != row['point_checksum']):
            raise rm.ProjectionUnavailable('Ponto histórico incompatível; dados preservados.')
        try:
            point = json.loads(row['point_json'])
            if point is not None:
                if (not isinstance(point, dict) or set(point) != {'at', 'minimum_mbps', 'average_mbps', 'maximum_mbps',
                        'average_active_raijus', 'minimum_active_raijus', 'maximum_active_raijus', 'provenance', 'samples'}
                        or point['provenance'] not in {'MEASURED', 'RECONSTRUCTED'}
                        or any(type(point[name]) not in (int, float) or not math.isfinite(point[name]) or point[name] < 0
                            for name in ('minimum_mbps', 'average_mbps', 'maximum_mbps', 'average_active_raijus'))
                        or any(type(point[name]) is not int or not 0 <= point[name] <= windows.MAX_COUNT
                            for name in ('minimum_active_raijus', 'maximum_active_raijus', 'samples'))
                        or point['samples'] == 0 or point['minimum_active_raijus'] > point['maximum_active_raijus']):
                    raise ValueError('Invalid source series point')
                point['at'] = windows._time(point['at'])
                if point['at'] is None: raise ValueError('Missing source series point time')
                points.append(point)
        except (ValueError, TypeError, KeyError, RecursionError) as error:
            raise rm.ProjectionUnavailable('Ponto histórico inválido; dados preservados.') from error
    response = dict(source_id=job['source_id'], limit_mbps=data['limit_mbps'], samples=data['samples'],
        measurement_samples=data['measurement_samples'], points=points)
    if data['count']:
        measured = sum(point['provenance'] == 'MEASURED' for point in points)
        response.update(started_at=windows._time(data['start']), completed_at=windows._time(data['end']),
            basis='MEASURED_WITH_RECONSTRUCTED_HISTORY', coverage=dict(measured_points=measured,
                reconstructed_points=len(points)-measured))
    return response
