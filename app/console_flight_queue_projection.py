"""Resumable exact ready-backlog math, not admission or a capacity estimator.

Input is one frozen, globally priority-ordered cohort. Source rates must be
explicitly frozen by its owner; this kernel never invents a configured-rate
fallback. Retains one open run, <=500 source clocks and <=500 wave bounds.
"""
from datetime import timedelta
import math

from app import console_flight_lane_windows as lane
VERSION = 2
MAX_PAGE = 100
FIELDS = frozenset(('protocol','now','waves','sources','bounds','current','last_order','objects','runs','sealed'))
ITEM = frozenset(('id','wave_id','state','size_bytes','priority_score','available_at','retry_at','restore_expires_at'))
ELIGIBLE = frozenset(('AVAILABLE','READY','MULTIPART_RESUME'))
BASES = frozenset(('RUNTIME_LANE_MEASUREMENTS','PROJECT_LANE_MEASUREMENTS','DURABLE_LANE_HISTORY',
    'ACTIVE_SNAPSHOT','CONFIGURED_LIMIT','UNCAPPED_COLD_START_ESTIMATE'))
PHASE_FIELDS = frozenset(('kind','start_at','end_at','planned','time_basis','expected_seconds','elapsed_seconds',
    'bytes_transferred','object_count','wave_id','wave_name','entry_reason','exit_reason','nearest_expiry_at'))


def _number(value):
    if type(value) not in (int,float) or not math.isfinite(value) or value<0:
        raise ValueError('Invalid frozen queue rate')
    return float(value)


def item(value):
    if type(value) is not dict or set(value)!=ITEM:raise ValueError('Invalid flight queue input')
    result=dict(value,id=lane._id(value['id']),wave_id=lane._id(value['wave_id']))
    if type(value['state']) is not str or not 1<=len(value['state'])<=32:
        raise ValueError('Invalid frozen queue state')
    if type(value['size_bytes']) is not int or not 0<=value['size_bytes']<2**63:
        raise ValueError('Invalid frozen queue size')
    if type(value['priority_score']) is not int or not -2**63<value['priority_score']<2**63:
        raise ValueError('Invalid frozen queue priority')
    for name in ('available_at','retry_at','restore_expires_at'):result[name]=lane._stamp(value[name])
    return result


def eligible(value, now):
    value=item(value);stamp=lane.times._time(lane._stamp(now,required=True))
    return value['state'] in ELIGIBLE or value['state']=='RETRY_WAIT' and (
        value['retry_at'] is None or lane.times._time(value['retry_at'])<=stamp)


def order_key(value):
    value=item(value)
    # Explicit null ranks preserve PostgreSQL's ASC NULLS LAST ordering. The
    # epoch only normalizes a private key; public dates remain explicit None.
    epoch=lane.times._time('1970-01-01T00:00:00+00:00')
    return (-value['priority_score'],value['restore_expires_at'] is None,
        lane.times._time(value['restore_expires_at']) or epoch,value['available_at'] is None,
        lane.times._time(value['available_at']) or epoch,value['id'])


def _order(value):
    if value is None:return None
    if type(value) is not list or len(value)!=6 or type(value[0]) is not int or not -2**63<value[0]<2**63 \
            or type(value[1]) is not bool or type(value[3]) is not bool:
        raise ValueError('Invalid forecast order cursor')
    return [value[0],value[1],lane._stamp(value[2],required=True),value[3],
        lane._stamp(value[4],required=True),lane._id(value[5])]


def _saved_order(key):
    return [key[0],key[1],key[2].isoformat(),key[3],key[4].isoformat(),key[5]]


def phase(value):
    if type(value) is not dict or set(value)!=PHASE_FIELDS:raise ValueError('Invalid ready queue phase')
    row=dict(value,start_at=lane._stamp(value['start_at'],required=True),end_at=lane._stamp(value['end_at'],required=True),
        nearest_expiry_at=lane._stamp(value['nearest_expiry_at']))
    if (value['kind']!='TRANSFER' or value['planned'] is not True or value['time_basis']!='READY_BACKLOG_PROJECTION'
            or type(value['wave_name']) is not str or not 1<=len(value['wave_name'])<=128
            or value['entry_reason']!='projeção da fila pronta aguardando Raiju' or value['exit_reason'] is not None
            or type(value['elapsed_seconds']) is not int or value['elapsed_seconds']!=0):
        raise ValueError('Invalid ready queue phase contract')
    lane._id(value['wave_id'])
    for name in ('expected_seconds','bytes_transferred','object_count'):
        lane._count(value[name],minimum=int(name!='bytes_transferred'))
    if (lane.times._time(row['end_at'])<=lane.times._time(row['start_at'])
            or (lane.times._time(row['end_at'])-lane.times._time(row['start_at'])).total_seconds()!=value['expected_seconds']
            or value['expected_seconds']<value['object_count']):
        raise ValueError('Inconsistent ready queue duration')
    return row


def empty(now, waves, rates, configured_mbps):
    """waves: [(id,source,name)], rates: [(source,effective_mbps,basis)]."""
    stamp=lane._stamp(now,required=True)
    # The configured contract is revalidated by the private request owner.
    # Projection math uses only the explicitly frozen per-source rates; keeping
    # a second aggregate fallback in the checkpoint made unrelated source
    # limits look incompatible even though it never advanced a clock.
    _number(configured_mbps)
    if type(waves) is not list or len(waves)>lane.MAX_WAVES or type(rates) is not list or len(rates)>lane.MAX_WAVES:
        raise ValueError('Invalid forecast cohort')
    sources=[]
    for source,rate,basis in rates:
        lane._id(source)
        if basis not in BASES:raise ValueError('Unknown capacity basis')
        sources.append([source,max(1.0,_number(rate)*1_000_000/8),stamp,basis])
    value=dict(protocol=VERSION,now=stamp,waves=[list(w) for w in waves],sources=sources,
        bounds=[],current=None,last_order=None,objects=0,runs=0,sealed=False)
    return checkpoint(value)


def checkpoint(value):
    if (type(value) is not dict or set(value)!=FIELDS or type(value['protocol']) is not int or value['protocol']!=VERSION
            or type(value['sealed']) is not bool):raise ValueError('Invalid queue projection checkpoint')
    row=dict(value,now=lane._stamp(value['now'],required=True),objects=lane._count(value['objects']),
        runs=lane._count(value['runs']),last_order=_order(value['last_order']))
    for name,size in (('waves',3),('sources',4),('bounds',5)):
        values=value[name]
        if (type(values) is not list or len(values)>lane.MAX_WAVES
                or any(type(v) is not list or len(v)!=size for v in values)
                or [v[0] for v in values]!=sorted({lane._id(v[0]) for v in values})):
            raise ValueError('Invalid forecast checkpoint cohort')
        row[name]=[list(v) for v in values]
    wave_ids={w[0] for w in row['waves']};source_ids={s[0] for s in row['sources']}
    if {lane._id(w[1]) for w in row['waves']}!=source_ids \
            or any(type(w[2]) is not str or not 1<=len(w[2])<=128 for w in row['waves']):
        raise ValueError('Forecast capacity does not cover the exact cohort')
    for source in row['sources']:
        source[1]=_number(source[1]);source[2]=lane._stamp(source[2],required=True)
        if source[1]<1 or source[3] not in BASES or lane.times._time(source[2])<lane.times._time(row['now']):
            raise ValueError('Invalid forecast source clock')
    for bound in row['bounds']:
        bound[1]=lane._stamp(bound[1],required=True);bound[2]=lane._stamp(bound[2],required=True)
        if bound[0] not in wave_ids or not lane.times._time(row['now'])<=lane.times._time(bound[1])<lane.times._time(bound[2]):
            raise ValueError('Invalid forecast wave bounds')
        lane._count(bound[3],minimum=1);lane._count(bound[4])
    row['current']=phase(value['current']) if value['current'] is not None else None
    if ((row['objects']==0)!=(row['last_order'] is None) or row['runs']>row['objects']
            or row['sealed'] and row['current'] is not None
            or row['objects']>0 and not row['sealed'] and row['current'] is None
            or row['current'] is not None and (row['current']['wave_id'] not in wave_ids
                or row['current']['object_count']>row['objects'])
            or sum(b[3] for b in row['bounds'])!=row['objects']
            or row['sealed'] and bool(row['objects'])!=bool(row['runs'])):
        raise ValueError('Incomplete forecast checkpoint')
    wave_map={w[0]:w for w in row['waves']};bounds={b[0]:b for b in row['bounds']}
    latest={}
    for bound in row['bounds']:
        source=wave_map[bound[0]][1];latest[source]=max(latest.get(source,row['now']),bound[2])
    for source in row['sources']:
        if source[2]!=latest.get(source[0],row['now']):raise ValueError('Forecast clock lost a wave bound')
    if row['current'] is not None:
        current=row['current'];wave=wave_map[current['wave_id']];source=next(s for s in row['sources'] if s[0]==wave[1])
        if (current['wave_name']!=wave[2] or current['end_at']!=source[2] or current['wave_id'] not in bounds
                or bounds[current['wave_id']][3]<current['object_count']):raise ValueError('Forecast open run disagrees with its cohort')
    return row


def advance(value, page):
    row=checkpoint(value)
    lane._page(page)
    if row['sealed']:raise ValueError('Queue projection already sealed')
    waves={w[0]:w for w in row['waves']};sources={s[0]:s for s in row['sources']}
    bounds={b[0]:b for b in row['bounds']};closed=[]
    for raw in page:
        value=item(raw);key=order_key(value)
        if row['last_order'] is not None:
            old=row['last_order'];old=(old[0],old[1],lane.times._time(old[2]),old[3],lane.times._time(old[4]),old[5])
            if key<=old:raise ValueError('Ready queue is not in strict priority order')
        if value['wave_id'] not in waves or not eligible(value,row['now']):
            raise ValueError('Ineligible item cannot enter a ready projection')
        wave=waves[value['wave_id']];source=sources[wave[1]]
        start=lane.times._time(source[2]);seconds=max(1,math.ceil(value['size_bytes']/source[1]))
        end=start+timedelta(seconds=seconds);source[2]=end.isoformat()
        current=row['current']
        if current is not None and current['wave_id']==wave[0] and lane.times._time(current['end_at'])==start:
            current['end_at']=end.isoformat();current['expected_seconds']+=seconds
            current['bytes_transferred']=lane._count(current['bytes_transferred']+value['size_bytes'])
            current['object_count']=lane._count(current['object_count']+1)
            expiry=value['restore_expires_at']
            if expiry is not None and (current['nearest_expiry_at'] is None or expiry<current['nearest_expiry_at']):
                current['nearest_expiry_at']=expiry
        else:
            if current is not None:closed.append(current);row['runs']+=1
            row['current']=dict(kind='TRANSFER',start_at=start.isoformat(),end_at=end.isoformat(),planned=True,
                time_basis='READY_BACKLOG_PROJECTION',expected_seconds=seconds,elapsed_seconds=0,
                bytes_transferred=value['size_bytes'],object_count=1,wave_id=wave[0],wave_name=wave[2],
                entry_reason='projeção da fila pronta aguardando Raiju',exit_reason=None,nearest_expiry_at=value['restore_expires_at'])
        bound=bounds.setdefault(wave[0],[wave[0],start.isoformat(),end.isoformat(),0,0]);bound[2]=end.isoformat()
        bound[3]+=1;bound[4]=lane._count(bound[4]+value['size_bytes'])
        row['objects']=lane._count(row['objects']+1);row['last_order']=_saved_order(key)
    row['bounds']=[bounds[w] for w in sorted(bounds)]
    return dict(checkpoint=checkpoint(row),runs=closed)


def seal(value):
    row=checkpoint(value);closed=[]
    if row['current'] is not None:closed=[row['current']];row['runs']+=1
    row.update(current=None,sealed=True)
    # Legacy overrun splitting cannot trigger for this fixed-point ready
    # projection: every start>=now and baseline_seconds>=1, so baseline_end>now.
    # Do not fabricate an overrun from a slower effective capacity alone.
    return dict(checkpoint=checkpoint(row),runs=closed)
