"""Independent, paid whole-source series from the ORIGINAL journal only.

Resolution partitions and per-bin/sign event streams reuse the bounded
reference journal. No native/producer kernel, signature or live history is an
oracle. A sealed result is a comparison input, never a reader approval.
"""
from datetime import timedelta
import json

from sqlalchemy import select, tuple_

from app import console_source_completion_originals as originals
from app import console_source_reference_windows as windows
from app import console_source_reference_batches as numbers

VERSION = 1
PREFIX = 'original-series/'
DEFAULT_RESOLUTION = 180
PHASES = ('SERIES_QUEUES', 'SERIES_MEASUREMENTS', 'SERIES_BOUNDS', 'SERIES_BINS',
    'SERIES_INTERVALS', 'SERIES_MEASURED', 'SERIES_EVENTS', 'SERIES_OUTPUT')
LABELS = {'control', 'queues', 'intervals', 'measurements', 'bins'}
COUNTS = ('after_id', 'partial_id', 'partial_bin', 'samples', 'measurement_samples',
    'bin_count', 'step', 'event_id', 'active', 'peak', 'measured_points', 'reconstructed_points')
CONTROL_FIELDS = {'protocol', 'resolution', 'phase', *COUNTS, 'after_at', 'start', 'end',
    'event_at', 'event_delta', 'limit_mbps', 'sealed'}
POINT_FIELDS = {'at', 'minimum_mbps', 'average_mbps', 'maximum_mbps', 'average_active_raijus',
    'minimum_active_raijus', 'maximum_active_raijus', 'provenance', 'samples'}


def _resolution(value):
    if not originals._integer(value, minimum=24, maximum=360): raise ValueError('Invalid original series resolution')
    return value


def kind(resolution, label, bin_id=None, delta=None):
    _resolution(resolution)
    if label in LABELS and bin_id is None and delta is None: return f'{PREFIX}{resolution}/{label}'
    if label == 'events' and originals._integer(bin_id, maximum=resolution-1) and type(delta) is int and delta in {-1,1}:
        return f'{PREFIX}{resolution}/events/{bin_id}/{delta}'
    raise ValueError('Unknown original series artifact')


def _parts(value):
    if not isinstance(value, str) or not value.startswith(PREFIX) or len(value) > 63:
        raise ValueError('Unknown original series namespace')
    pieces = value[len(PREFIX):].split('/')
    try:
        resolution, label = int(pieces[0]), pieces[1]
        bin_id, delta = (int(pieces[2]), int(pieces[3])) if len(pieces) == 4 else (None,None)
        if value != kind(resolution, label, bin_id, delta): raise ValueError('Noncanonical original series kind')
    except (IndexError, TypeError, OverflowError) as error:
        raise ValueError('Invalid original series namespace') from error
    return resolution, label, bin_id, delta


def recognizes(value):
    try: _parts(value);return True
    except ValueError: return False


def _point(body):
    if body is None: return None
    if (not isinstance(body, dict) or set(body) != POINT_FIELDS or windows._time(body['at']) is None
            or body['provenance'] not in {'MEASURED','RECONSTRUCTED'}
            or not originals._integer(body['samples'], minimum=1)
            or any(not numbers._number(body[key]) or body[key] < 0 for key in (
                'minimum_mbps','average_mbps','maximum_mbps','average_active_raijus'))
            or any(not originals._integer(body[key]) for key in ('minimum_active_raijus','maximum_active_raijus'))
            or body['minimum_active_raijus'] > body['maximum_active_raijus']
            or not body['minimum_mbps'] == body['average_mbps'] == body['maximum_mbps']):
        raise ValueError('Invalid original series point')
    return dict(body, at=windows._stamp(windows._time(body['at'])))


def _control(body):
    if (not isinstance(body, dict) or set(body) != CONTROL_FIELDS
            or type(body['protocol']) is not int or body['protocol'] != VERSION
            or not originals._integer(body['resolution'],minimum=24,maximum=360)
            or body['phase'] not in {*PHASES,'DONE'}
            or any(not originals._integer(body[key]) for key in COUNTS)
            or body['bin_count'] > body['resolution'] or body['step'] > body['bin_count']
            or body['partial_bin'] >= max(1,body['bin_count'])
            or not body['partial_id'] and body['partial_bin']
            or body['partial_id'] and body['phase'] != 'SERIES_INTERVALS'
            or type(body['event_delta']) is not int or body['event_delta'] not in {-1,0,1}
            or type(body['sealed']) is not bool or body['sealed'] != (body['phase'] == 'DONE')
            or not numbers._number(body['limit_mbps']) or body['limit_mbps'] < 0
            or body['active'] > body['peak'] or body['measured_points']+body['reconstructed_points'] > body['bin_count']):
        raise ValueError('Invalid original series control')
    value = dict(body)
    for key in ('after_at','start','end','event_at'): value[key] = windows._stamp(windows._time(body[key]))
    if ((value['start'] is None) != (value['end'] is None)
            or value['start'] is not None and windows._time(value['end']) < windows._time(value['start'])
            or value['after_at'] is not None and not value['after_id']
            or value['after_at'] is not None and value['phase'] not in {'SERIES_INTERVALS','SERIES_MEASURED'}
            or ((value['samples'] or value['measurement_samples']) == 0) != (value['start'] is None)
            or (value['event_at'] is None) != (value['event_id'] == 0)
            or (value['event_at'] is None) != (value['event_delta'] == 0)
            or value['event_at'] is None and (value['active'] or value['peak'])
            or value['event_at'] is not None and value['phase'] != 'SERIES_EVENTS'):
        raise ValueError('Incoherent original series cursor')
    if (value['phase'] not in {'SERIES_OUTPUT','DONE'} and (value['measured_points'] or value['reconstructed_points'])
            or value['phase'] in {'SERIES_OUTPUT','DONE'} and value['measured_points']+value['reconstructed_points'] > value['step']
            or value['phase'] == 'SERIES_QUEUES' and (value['samples'] or value['measurement_samples'])
            or value['phase'] in {'SERIES_QUEUES','SERIES_MEASUREMENTS','SERIES_BOUNDS'} and (value['step'] or value['bin_count'])
            or value['phase'] == 'SERIES_MEASUREMENTS' and value['samples']):
        raise ValueError('Incoherent original series phase totals')
    if value['phase'] in {'SERIES_BINS','SERIES_INTERVALS','SERIES_MEASURED','SERIES_EVENTS','SERIES_OUTPUT','DONE'}:
        count = min(value['resolution'], max(1,value['samples'],value['measurement_samples'])) if (
            value['samples'] or value['measurement_samples']) else 0
        if value['bin_count'] != count or (count == 0) != (value['start'] is None):
            raise ValueError('Original series bounds/count mismatch')
    if value['sealed'] and value['step'] != value['bin_count']: raise ValueError('Original series output incomplete')
    return value


def validate_artifact(name, body, *, identity=None, source=None):
    resolution, label, bin_id, delta = _parts(name)
    if (not isinstance(body, dict) or type(body.get('protocol')) is not int or body['protocol'] != VERSION
            or type(body.get('resolution')) is not int or body['resolution'] != resolution):
        raise ValueError('Future/incompatible original series artifact')
    if label == 'control':
        if source is not None and identity != source: raise ValueError('Original series control has another owner')
        return _control(body)
    base = {'protocol','resolution'}
    if label in {'queues','intervals'}:
        if (set(body) != base|{'segment_id','queue_item_id','started_at','completed_at','size_bytes'}
                or any(not originals._integer(body[key], minimum=1) for key in ('segment_id','queue_item_id','size_bytes'))
                or windows._time(body['started_at']) is None or windows._time(body['completed_at']) is None
                or label == 'intervals' and windows._time(body['completed_at']) <= windows._time(body['started_at'])):
            raise ValueError('Invalid original series interval')
    elif label == 'measurements':
        if (set(body) != base|{'measurement_id','observed_at','mbps','workers'}
                or not originals._integer(body['measurement_id'], minimum=1)
                or windows._time(body['observed_at']) is None or not originals._integer(body['workers'], minimum=1)
                or not numbers._number(body['mbps']) or body['mbps'] <= 0):
            raise ValueError('Invalid original series measurement')
    elif label == 'events':
        if (set(body) != base|{'segment_id','bin_id','observed_at','delta'}
                or not originals._integer(body['segment_id'], minimum=1)
                or type(body['bin_id']) is not int or body['bin_id'] != bin_id
                or type(body['delta']) is not int or body['delta'] != delta
                or windows._time(body['observed_at']) is None):
            raise ValueError('Invalid original series event')
    elif label == 'bins':
        if (set(body) != base|{'bin_id','byte_seconds','worker_seconds','rate_sum','workers_sum',
                'measurement_count','min_workers','max_workers','peak_workers','sealed','point'}
                or not originals._integer(body['bin_id'], maximum=resolution-1)
                or any(not numbers._number(body[key]) or body[key] < 0 for key in ('byte_seconds','worker_seconds','rate_sum'))
                or any(not originals._integer(body[key]) for key in ('measurement_count','max_workers','peak_workers'))
                or not originals._integer(body['workers_sum'], maximum=body['measurement_count']*(2**63-1))
                or (body['min_workers'] is None) != (body['measurement_count'] == 0)
                or body['min_workers'] is not None and (not originals._integer(body['min_workers'], minimum=1)
                    or body['min_workers'] > body['max_workers'])
                or type(body['sealed']) is not bool or not body['sealed'] and body['point'] is not None):
            raise ValueError('Invalid original series bin')
        point = _point(body['point'])
        count = body['measurement_count']
        if (not count and (body['rate_sum'] or body['max_workers'])
                or count and (body['rate_sum'] <= 0
                    or not count*body['min_workers'] <= body['workers_sum'] <= count*body['max_workers'])):
            raise ValueError('Incoherent original series measured accumulator')
        if body['sealed'] and (point is not None) != (body['measurement_count'] > 0 or body['byte_seconds'] > 0):
            raise ValueError('Original series bin lost evidence')
    field = {'queues':'queue_item_id','intervals':'segment_id','measurements':'measurement_id','events':'segment_id'}.get(label)
    expected = body[field] if field else body['bin_id']+1
    if identity is not None and (type(identity) is not int or identity != expected):
        raise ValueError('Original series artifact identity changed')
    return dict(body)


def _get(reference, connection, current, job, resolution, label, identity, *, bin_id=None, delta=None):
    name = kind(resolution,label,bin_id,delta)
    return validate_artifact(name, reference._stored(connection,current,job,name,[identity]).get(identity),
        identity=identity,source=job['source_id'])


def _put(reference, connection, current, job, body, label, identity, *, create=False, bin_id=None, delta=None):
    name = kind(body['resolution'],label,bin_id,delta)
    body = validate_artifact(name,body,identity=identity,source=job['source_id'])
    if create: reference._store(connection,current,job,name,identity,body);return
    table = reference.rows
    result = connection.execute(table.update().where(*reference._request_key(table,current,job['request_id']),
        table.c.entity_type == name, table.c.entity_id == identity, table.c.part_id == -1,
        table.c.protocol == reference.VERSION,table.c.root_generation == current['generation'],table.c.source_id == job['source_id'])
        .values(**reference._indexes(body),payload_json=reference._json(body),
            checksum=reference._checksum(current,job,name,identity,-1,body)))
    if result.rowcount != 1: raise ValueError('Original series artifact disappeared')


def _save(reference, connection, current, job, state, **values):
    state.update(values)
    _put(reference,connection,current,job,state,'control',job['source_id'])
    if state['sealed']: reference.reference_idle.start(connection,current,job)
    else: reference._save(connection,current,job,phase=state['phase'],cursor_id=state['resolution'])


def start(connection, current, job, *, resolution=None, reference=None):
    if reference is None:
        from app import console_source_completion_reference as reference
    resolution = _resolution(DEFAULT_RESOLUTION if resolution is None else resolution)
    metadata = reference.captured_metadata(connection,current,job)
    try: basis = json.loads(metadata['source']['completion_estimate_json'] or '{}')
    except (TypeError,ValueError): basis = {}
    if not isinstance(basis,dict): raise ValueError('Invalid original series estimate basis')
    recorded = basis.get('link_mbps')
    limit = float(metadata['settings']['max_throughput_mbps'] if recorded is None else recorded)
    state = dict(protocol=VERSION,resolution=resolution,phase='SERIES_QUEUES',
        **dict.fromkeys(COUNTS,0),after_at=None,start=None,end=None,event_at=None,event_delta=0,limit_mbps=limit,sealed=False)
    _put(reference,connection,current,job,state,'control',job['source_id'],create=True)
    reference._save(connection,current,job,phase='SERIES_QUEUES',cursor_id=resolution)


def _bound(state, start, end):
    old_start,old_end = windows._time(state['start']),windows._time(state['end'])
    state.update(start=windows._stamp(min(start,old_start) if old_start is not None else start),
        end=windows._stamp(max(end,old_end) if old_end is not None else end))


def _own(item, source):
    if not isinstance(item,dict) or not originals._integer(item['source_id'],minimum=1):
        raise ValueError('Invalid original series input owner')
    return item['source_id'] == source


def _capture(reference, connection, current, job, state, limit):
    queue_phase = state['phase'] == 'SERIES_QUEUES'
    original_kind = 'transfer_lane_segments' if queue_phase else 'transfer_lane_measurements'
    records = reference._page_stored(connection,current,dict(job,cursor_id=state['after_id']),original_kind,limit)
    res = state['resolution']
    for record in records:
        item = record['body']
        if not _own(item,job['source_id']): continue
        if queue_phase:
            if item['started_at'] is None or item['completed_at'] is None or item['bytes_transferred'] is None: continue
            if not originals._integer(item['bytes_transferred'],minimum=-(2**63)): raise ValueError('Invalid original series bytes')
            if item['bytes_transferred'] <= 0: continue
            identity = item['queue_item_id']
            if not originals._integer(identity,minimum=1): raise ValueError('Invalid original series queue identity')
            name = kind(res,'queues')
            previous = reference._stored(connection,current,job,name,[identity]).get(identity)
            if previous is not None:
                previous = validate_artifact(name,previous,identity=identity,source=job['source_id'])
                if (windows._time(item['started_at']),item['id']) <= (windows._time(previous['started_at']),previous['segment_id']): continue
            body = dict(protocol=VERSION,resolution=res,segment_id=item['id'],queue_item_id=identity,
                started_at=windows._stamp(windows._time(item['started_at'])),
                completed_at=windows._stamp(windows._time(item['completed_at'])),size_bytes=item['bytes_transferred'])
            _put(reference,connection,current,job,body,'queues',identity,create=previous is None)
        else:
            rate,workers = item['aggregate_mbps'],item['active_workers']
            if rate is None or workers is None: continue
            if not numbers._number(rate) or not originals._integer(workers,minimum=-(2**63)):
                raise ValueError('Invalid original series telemetry')
            if rate <= 0 or workers <= 0: continue
            at = windows._time(item['observed_at'])
            if at is None: raise ValueError('Original series observation time missing')
            body = dict(protocol=VERSION,resolution=res,measurement_id=item['id'],observed_at=at.isoformat(),mbps=float(rate),workers=workers)
            _put(reference,connection,current,job,body,'measurements',item['id'],create=True)
            state['measurement_samples'] += 1;_bound(state,at,at)
    done = len(records) < limit
    _save(reference,connection,current,job,state,after_id=0 if done else records[-1]['entity_id'],
        phase=('SERIES_MEASUREMENTS' if queue_phase else 'SERIES_BOUNDS') if done else state['phase'])
    return max(1,len(records))


def _bounds(reference, connection, current, job, state, limit):
    name = kind(state['resolution'],'queues')
    records = reference._page_stored(connection,current,dict(job,cursor_id=state['after_id']),name,limit)
    for record in records:
        body = validate_artifact(name,record['body'],identity=record['entity_id'],source=job['source_id'])
        left,right = windows._time(body['started_at']),windows._time(body['completed_at'])
        if right <= left: continue  # latest positive CLOSED was already selected
        _put(reference,connection,current,job,body,'intervals',body['segment_id'],create=True)
        state['samples'] += 1;_bound(state,left,right)
    done = len(records) < limit
    state['after_id'] = 0 if done else records[-1]['entity_id']
    if done:
        state.update(phase='SERIES_BINS',bin_count=min(state['resolution'],max(1,state['samples'],state['measurement_samples']))
            if state['samples'] or state['measurement_samples'] else 0)
    _save(reference,connection,current,job,state)
    return max(1,len(records))


def _bins(reference, connection, current, job, state, limit):
    count = min(limit,state['bin_count']-state['step'])
    for index in range(state['step'],state['step']+count):
        body = dict(protocol=VERSION,resolution=state['resolution'],bin_id=index,byte_seconds=0.,worker_seconds=0.,
            rate_sum=0.,workers_sum=0,measurement_count=0,min_workers=None,max_workers=0,peak_workers=0,sealed=False,point=None)
        _put(reference,connection,current,job,body,'bins',index+1,create=True)
    state['step'] += count
    if state['step'] == state['bin_count']:
        state.update(phase='SERIES_INTERVALS' if state['bin_count'] else 'DONE',step=0,sealed=state['bin_count'] == 0)
    _save(reference,connection,current,job,state)
    return max(1,count)


def _page(reference, connection, current, job, state, label, limit, *, event_delta=None):
    name = kind(state['resolution'],label,state['step'] if label == 'events' else None,event_delta)
    table = reference.rows
    base = (*reference._request_key(table,current,job['request_id']),table.c.entity_type == name,table.c.part_id == -1)
    if connection.scalar(select(table.c.entity_id).where(*base,table.c.at.is_(None)).limit(1)) is not None:
        raise ValueError('Original series chronological index missing timestamp')
    query = select(table.c.entity_id).where(*base)
    at = state['event_at'] if label == 'events' else state['after_at']
    if at is not None:
        stamp = windows._time(at)
        identity = state['event_id'] if label == 'events' else state['after_id']
        if label == 'events' and event_delta < state['event_delta']: query = query.where(table.c.at > stamp)
        elif label == 'events' and event_delta > state['event_delta']: query = query.where(table.c.at >= stamp)
        else: query = query.where(tuple_(table.c.at,table.c.entity_id) > (stamp,identity))
    identities = list(connection.scalars(query.order_by(table.c.at,table.c.entity_id).limit(limit)))
    return [_get(reference,connection,current,job,state['resolution'],label,identity,
        bin_id=state['step'] if label == 'events' else None,delta=event_delta) for identity in identities]


def _span(state):
    start = windows._time(state['start'])
    span = max(1.,(windows._time(state['end'])-start).total_seconds())
    return start,span,span/state['bin_count']


def _index(at, start, seconds, count): return max(0,min(count-1,int((at-start).total_seconds()/seconds)))


def _bin(reference,connection,current,job,state,index):
    body = _get(reference,connection,current,job,state['resolution'],'bins',index+1)
    if body['sealed']: raise ValueError('Original series bin is already sealed')
    return body


def _interval(reference, connection, current, job, state):
    if state['partial_id']:
        body = _get(reference,connection,current,job,state['resolution'],'intervals',state['partial_id'])
    else:
        records = _page(reference,connection,current,job,state,'intervals',1)
        if not records:
            _save(reference,connection,current,job,state,phase='SERIES_MEASURED',after_id=0,after_at=None)
            return 1
        body = records[0]
    start,_,seconds = _span(state)
    left,right = windows._time(body['started_at']),windows._time(body['completed_at'])
    first,last = _index(left,start,seconds,state['bin_count']),_index(right,start,seconds,state['bin_count'])
    index = state['partial_bin'] if state['partial_id'] else first
    if not first <= index <= last: raise ValueError('Original series partial overlap changed')
    bin_start = start+timedelta(seconds=index*seconds)
    bin_end = bin_start+timedelta(seconds=seconds)
    a,b = max(left,bin_start),min(right,bin_end)
    overlap = max(0.,(b-a).total_seconds())
    target = _bin(reference,connection,current,job,state,index)
    target['byte_seconds'] += body['size_bytes']*overlap/max(.001,(right-left).total_seconds())
    target['worker_seconds'] += overlap
    _put(reference,connection,current,job,target,'bins',index+1)
    if overlap > 0:
        for at,delta in ((a,1),(b,-1)):
            event = dict(protocol=VERSION,resolution=state['resolution'],segment_id=body['segment_id'],
                bin_id=index,observed_at=at.isoformat(),delta=delta)
            _put(reference,connection,current,job,event,'events',body['segment_id'],create=True,bin_id=index,delta=delta)
    if index == last:
        state.update(after_id=body['segment_id'],after_at=left.isoformat(),partial_id=0,partial_bin=0)
    else: state.update(partial_id=body['segment_id'],partial_bin=index+1)
    _save(reference,connection,current,job,state)
    return 1


def _measured(reference,connection,current,job,state,limit):
    records = _page(reference,connection,current,job,state,'measurements',limit)
    start,_,seconds = _span(state)
    for body in records:
        index = _index(windows._time(body['observed_at']),start,seconds,state['bin_count'])
        target = _bin(reference,connection,current,job,state,index)
        target['rate_sum'] += body['mbps'];target['workers_sum'] += body['workers'];target['measurement_count'] += 1
        target['min_workers'] = min(target['min_workers'],body['workers']) if target['min_workers'] is not None else body['workers']
        target['max_workers'] = max(target['max_workers'],body['workers'])
        _put(reference,connection,current,job,target,'bins',index+1)
    if records: state.update(after_at=records[-1]['observed_at'],after_id=records[-1]['measurement_id'])
    if len(records) < limit: state.update(phase='SERIES_EVENTS',after_at=None,after_id=0,step=0)
    _save(reference,connection,current,job,state)
    return max(1,len(records))


def _events(reference,connection,current,job,state,limit):
    merged = sorted([body for delta in (-1,1) for body in _page(reference,connection,current,job,state,'events',limit,event_delta=delta)],
        key=lambda body:(windows._time(body['observed_at']),body['delta'],body['segment_id']))
    for body in merged[:limit]:
        state['active'] += body['delta']
        if state['active'] < 0: raise ValueError('Original series worker events lost a start')
        state['peak'] = max(state['peak'],state['active'])
        state.update(event_at=body['observed_at'],event_delta=body['delta'],event_id=body['segment_id'])
    if len(merged) < limit:
        if state['active']: raise ValueError('Original series worker events lost an end')
        target = _bin(reference,connection,current,job,state,state['step'])
        target['peak_workers'] = state['peak']
        _put(reference,connection,current,job,target,'bins',state['step']+1)
        state.update(step=state['step']+1,event_at=None,event_id=0,event_delta=0,active=0,peak=0)
        if state['step'] == state['bin_count']: state.update(phase='SERIES_OUTPUT',step=0)
    _save(reference,connection,current,job,state)
    return max(1,min(limit,len(merged)))


def _render(state, body):
    count = body['measurement_count']
    if count:
        rate,average = body['rate_sum']/count,body['workers_sum']/count
        minimum,maximum,provenance = body['min_workers'],body['max_workers'],'MEASURED'
    elif body['byte_seconds'] > 0:
        _,_,seconds = _span(state)
        rate = body['byte_seconds']*8/seconds/1_000_000
        if state['limit_mbps']: rate = min(state['limit_mbps'],rate)
        average = body['worker_seconds']/seconds
        minimum,maximum,provenance,count = int(average > 0),body['peak_workers'],'RECONSTRUCTED',1
    else: return None
    start,span,_ = _span(state)
    return dict(at=windows._stamp(start+timedelta(seconds=span*(body['bin_id']+.5)/state['bin_count'])),
        minimum_mbps=round(rate,2),average_mbps=round(rate,2),maximum_mbps=round(rate,2),
        average_active_raijus=round(average,2),minimum_active_raijus=minimum,maximum_active_raijus=maximum,
        provenance=provenance,samples=count)


def _output(reference,connection,current,job,state,limit):
    count = min(limit,state['bin_count']-state['step'])
    for index in range(state['step'],state['step']+count):
        body = _bin(reference,connection,current,job,state,index)
        body.update(point=_render(state,body),sealed=True)
        _put(reference,connection,current,job,body,'bins',index+1)
        if body['point'] is not None:
            state['measured_points' if body['point']['provenance'] == 'MEASURED' else 'reconstructed_points'] += 1
    state['step'] += count
    if state['step'] == state['bin_count']: state.update(phase='DONE',sealed=True)
    _save(reference,connection,current,job,state)
    return max(1,count)


def advance(connection,current,job,limit,*,reference=None):
    if reference is None:
        from app import console_source_completion_reference as reference
    res = _resolution(job['cursor_id'])
    state = _get(reference,connection,current,job,res,'control',job['source_id'])
    if state['phase'] != job['phase'] or state['sealed']: raise ValueError('Original series continuation changed')
    if state['phase'] in {'SERIES_QUEUES','SERIES_MEASUREMENTS'}: return _capture(reference,connection,current,job,state,limit)
    if state['phase'] == 'SERIES_BOUNDS': return _bounds(reference,connection,current,job,state,limit)
    if state['phase'] == 'SERIES_BINS': return _bins(reference,connection,current,job,state,limit)
    if state['phase'] == 'SERIES_INTERVALS': return _interval(reference,connection,current,job,state)
    if state['phase'] == 'SERIES_MEASURED': return _measured(reference,connection,current,job,state,limit)
    if state['phase'] == 'SERIES_EVENTS': return _events(reference,connection,current,job,state,limit)
    if state['phase'] == 'SERIES_OUTPUT': return _output(reference,connection,current,job,state,limit)
    raise ValueError('Unknown original series continuation')


def page(connection,current,job,*,resolution=180,after=-1,limit=100,reference=None):
    """Private sealed metadata and one bounded point page; no live fallback."""
    if reference is None:
        from app import console_source_completion_reference as reference
    res = _resolution(resolution)
    if not originals._integer(after,minimum=-1,maximum=res-1) or not originals._integer(limit,minimum=1,maximum=100):
        raise ValueError('Invalid original series page')
    state = _get(reference,connection,current,job,res,'control',job['source_id'])
    if not state['sealed']: raise ValueError('Original series is incomplete')
    result = dict(source_id=job['source_id'],limit_mbps=state['limit_mbps'],samples=state['samples'],measurement_samples=state['measurement_samples'])
    if state['bin_count']:
        result.update(started_at=windows._time(state['start']),completed_at=windows._time(state['end']),
            basis='MEASURED_WITH_RECONSTRUCTED_HISTORY',coverage=dict(measured_points=state['measured_points'],reconstructed_points=state['reconstructed_points']))
    points = []
    end = min(state['bin_count'],after+1+limit)
    for index in range(after+1,end):
        body = _get(reference,connection,current,job,res,'bins',index+1)
        if not body['sealed']: raise ValueError('Original series point is incomplete')
        if body['point'] is not None: points.append(dict(body['point'],at=windows._time(body['point']['at'])))
    return dict(metadata=result,points=points,next_after=end-1 if end < state['bin_count'] else None)
