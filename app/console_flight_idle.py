"""Exact paged flight-lane idle math over one explicitly frozen source point.

The owner MUST freeze all source queues, their global segment links and batch
decisions, not just the selected board waves. This kernel neither reads those
inputs nor proves their EOF. It has no HTTP writer, DB schema or rate policy.
"""
from app import console_flight_lane_windows as lane
from app import console_completion_inputs as inputs,console_completion_resolve as resolve

VERSION=1
MAX_PAGE=lane.MAX_PAGE
MAX_SECONDS=2**63-1
CATEGORIES=('initial_restore_wait_seconds','awaiting_restore_seconds','dispatch_or_lease_seconds',
    'worker_unavailable_seconds','throttle_retry_seconds','capacity_limited_seconds','unknown_seconds')
CONTEXT=frozenset(('tenant','root_generation','source_version','point','source_id','sampled_at'))
FIELDS=frozenset(('protocol','context','first_available_at','last_end_at','windows','gaps','gap_seconds','totals','sealed'))
PROBE=frozenset(('point','left_at','right_at','pending','batch_id','batch'))


def _count(value):
    if type(value) is not int or not 0<=value<=MAX_SECONDS:raise ValueError('Invalid idle counter')
    return value


def _hex(value):
    if type(value) is not str or len(value)!=32 or any(c not in '0123456789abcdef' for c in value):
        raise ValueError('Invalid idle point identity')
    return value


def context(value):
    if type(value) is not dict or set(value)!=CONTEXT:raise ValueError('Incomplete frozen idle binding')
    if type(value['tenant']) is not str or not 1<=len(value['tenant'])<=64:raise ValueError('Invalid idle namespace')
    row=dict(value,root_generation=_hex(value['root_generation']),point=_hex(value['point']),
        source_id=lane._id(value['source_id']),source_version=_count(value['source_version']),
        sampled_at=lane._stamp(value['sampled_at'],required=True))
    return row


def checkpoint(value):
    if (type(value) is not dict or set(value)!=FIELDS or type(value['protocol']) is not int or value['protocol']!=VERSION
            or type(value['sealed']) is not bool or type(value['totals']) is not dict or set(value['totals'])!=set(CATEGORIES)):
        raise ValueError('Invalid idle checkpoint')
    row=dict(value,context=context(value['context']),first_available_at=lane._stamp(value['first_available_at']),
        last_end_at=lane._stamp(value['last_end_at']),totals={key:_count(value['totals'][key]) for key in CATEGORIES})
    for key in ('windows','gaps','gap_seconds'):row[key]=_count(value[key])
    classified=sum(row['totals'][key] for key in CATEGORIES if key!='initial_restore_wait_seconds')
    if ((row['windows']==0)!=(row['last_end_at'] is None) or row['gaps']>max(0,row['windows']-1)
            or row['gap_seconds']!=classified or classified>MAX_SECONDS or row['totals']['unknown_seconds']!=0
            or row['gaps']>row['gap_seconds'] or not row['windows'] and any(row['totals'].values())
            or row['first_available_at'] is None and row['totals']['initial_restore_wait_seconds']):
        raise ValueError('Incoherent idle checkpoint coverage')
    return row


def empty(binding,first_available_at):
    """None means proven absence of availability, never unprepared metadata."""
    return checkpoint(dict(protocol=VERSION,context=context(binding),first_available_at=first_available_at,
        last_end_at=None,windows=0,gaps=0,gap_seconds=0,totals=dict.fromkeys(CATEGORIES,0),sealed=False))


def window(value,source):
    if type(value) is not dict or set(value)!={'source_id','start_at','end_at'} or value['source_id']!=source \
            or type(value['source_id']) is not int:raise ValueError('Invalid source idle window')
    start=lane.times._time(lane._stamp(value['start_at'],required=True))
    end=lane.times._time(lane._stamp(value['end_at'],required=True))
    if end<=start:raise ValueError('Idle requires nonempty normalized observed windows')
    return start,end


def _category(value,row,left,right):
    if type(value) is not dict or set(value)!=PROBE or type(value['pending']) is not bool \
            or value['point']!=row['context']['point']:raise ValueError('Unbound idle gap probe')
    if (lane.times._time(lane._stamp(value['left_at'],required=True))!=left
            or lane.times._time(lane._stamp(value['right_at'],required=True))!=right):
        raise ValueError('Idle probe belongs to another gap')
    batch=value['batch']
    if not value['pending']:
        if batch is not None or value['batch_id'] is not None:raise ValueError('No-pending gap cannot carry an unused decision')
        return 'awaiting_restore_seconds'
    if batch is None:
        if value['batch_id'] is not None:raise ValueError('Missing idle batch body')
    else:
        lane._id(value['batch_id'])
        raw=inputs.packet('transfer_dispatch_batches',batch)
        if raw['source_id']!=row['context']['source_id'] or lane.times._time(raw['started_at'])<right:
            raise ValueError('Idle batch is foreign or predates the gap')
    # Shared exact precedence, including host_factor=0's original "or 1".
    return resolve.idle_kind(batch)


def advance(value,windows,probes):
    """One paid page. Each whole-second positive gap needs ONE exact probe.

    A probe's pending means an own-source queue with available_at<=left AND
    ANY linked segment starting>=right. Its batch must be the first own-source
    (started_at,id)>=right, or explicit proven absence. These are provider
    obligations, not facts inferred here from the selected wave timeline.
    """
    row=checkpoint(value)
    if row['sealed']:raise ValueError('Idle point is already sealed')
    for page in (windows,probes):
        if type(page) not in (list,tuple) or len(page)>MAX_PAGE:raise ValueError('Idle page exceeds admission')
    cursor=0;classified=[]
    for raw in windows:
        start,end=window(raw,row['context']['source_id'])
        if row['last_end_at'] is None:
            first=lane.times._time(row['first_available_at'])
            if first is not None:row['totals']['initial_restore_wait_seconds']=max(0,int((start-first).total_seconds()))
        else:
            left=lane.times._time(row['last_end_at'])
            if start<left:raise ValueError('Idle windows overlap or regress')
            seconds=int(max(0,(start-left).total_seconds()))
            if seconds:
                if cursor>=len(probes):raise ValueError('Idle gap classification is incomplete')
                category=_category(probes[cursor],row,left,start);cursor+=1
                row['totals'][category]=_count(row['totals'][category]+seconds)
                row['gaps']+=1;row['gap_seconds']=_count(row['gap_seconds']+seconds)
                classified.append(dict(left_at=left.isoformat(),right_at=start.isoformat(),seconds=seconds,category=category))
        row['windows']+=1;row['last_end_at']=end.isoformat()
    if cursor!=len(probes):raise ValueError('Idle probes contain unrelated or repeated gaps')
    return dict(checkpoint=checkpoint(row),gaps=classified)


def seal(value):
    """Owner must prove input EOF before committing this completion marker."""
    row=checkpoint(value);row['sealed']=True
    return checkpoint(row)


def result(value):
    row=checkpoint(value)
    if not row['sealed']:raise ValueError('Idle result is not sealed')
    return dict(row['totals'])
