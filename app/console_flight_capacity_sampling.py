"""Bounded private sample selection over ONE owner-certified frozen point.

The Root owner must enumerate the entire frozen project membership and supply
ordered, gap-free pages of each source's latest positive observations. This
kernel neither freezes applied inputs nor proves membership/EOF from a live
query. No database IO, new schema, automatic work, public reader or promotion.
"""
import json
import math

from app import console_flight_capacity_inputs as inputs
from app import console_flight_lane_windows as lane
from app.throughput import capped_mbps,percentile_25

VERSION=1
POLICY='OBSERVED_DESC_ID_DESC'
MAX_PAGE=inputs.MAX_PAGE
MAX_SAMPLES=360
MAX_STATE=96*1024
MAX_COUNT=2**63-1
CONTEXT=frozenset(('tenant','root_generation','source_version','point','sampled_at','scope','project_id','configured_mbps'))
FIELDS=frozenset(('protocol','policy','context','streams','stream','after','stream_ids','eof','seen','selected','sealed'))


def _count(value):
    if type(value) is not int or not 0<=value<=MAX_COUNT:raise ValueError('Invalid sample counter')
    return value


def _hex(value):
    if type(value) is not str or len(value)!=32 or any(c not in '0123456789abcdef' for c in value):
        raise ValueError('Invalid sample point identity')
    return value


def context(value):
    if (type(value) is not dict or set(value)!=CONTEXT or type(value['tenant']) is not str
            or not 1<=len(value['tenant'])<=64 or value['scope'] not in ('RUNTIME','PROJECT')):
        raise ValueError('Incomplete frozen sample binding')
    runtime=value['scope']=='RUNTIME'
    if runtime and value['project_id'] is not None:raise ValueError('Runtime sample binding has a project filter')
    if not runtime:lane._id(value['project_id'])
    rate=value['configured_mbps']
    try:
        if type(rate) not in (int,float) or not math.isfinite(rate) or rate<0:raise ValueError('Unknown frozen link limit')
    except OverflowError:raise ValueError('Unknown frozen link limit') from None
    return dict(value,root_generation=_hex(value['root_generation']),point=_hex(value['point']),
        source_version=_count(value['source_version']),sampled_at=lane._stamp(value['sampled_at'],required=True),
        configured_mbps=float(rate))


def _key(sample):
    return lane.times._time(sample['observed_at']),sample['id']


def _cursor(value):
    if type(value) is not list or len(value)!=2:raise ValueError('Invalid descending sample cursor')
    return [lane._stamp(value[0],required=True),lane._id(value[1])]


def _sample(value,binding):
    kind=inputs.RUNTIME if binding['scope']=='RUNTIME' else inputs.SOURCE
    try:item=inputs._packet(kind,value)
    except OverflowError:raise ValueError('Invalid positive sample') from None
    if item['mbps']<=0:raise ValueError('Positive sample pages cannot contain zero or negative rates')
    return item


def checkpoint(value):
    if (type(value) is not dict or set(value)!=FIELDS or type(value['protocol']) is not int
            or value['protocol']!=VERSION or value['policy']!=POLICY
            or type(value['sealed']) is not bool or type(value['eof']) is not bool
            or type(value['selected']) is not list or len(value['selected'])>MAX_SAMPLES
            or type(value['stream_ids']) is not list or len(value['stream_ids'])>MAX_SAMPLES):
        raise ValueError('Invalid sample checkpoint')
    binding=context(value['context'])
    row=dict(value,context=binding,streams=_count(value['streams']),seen=_count(value['seen']),
        stream_ids=[lane._id(i) for i in value['stream_ids']],
        selected=[_sample(s,binding) for s in value['selected']],
        after=_cursor(value['after']) if value['after'] is not None else None)
    runtime=binding['scope']=='RUNTIME'
    if row['stream'] is None:
        if row['streams'] or row['seen'] or row['after'] is not None or row['stream_ids'] or row['eof']:
            raise ValueError('Sample progress has no input stream')
    else:
        if runtime:
            if type(row['stream']) is not int or row['stream']!=0 or row['streams']!=1:
                raise ValueError('Runtime samples require exactly one stream')
        else:
            lane._id(row['stream'])
            if not 1<=row['streams']<=row['stream']:raise ValueError('Invalid project stream coverage')
        if (bool(row['stream_ids'])!=(row['after'] is not None)
                or row['after'] is not None and row['after'][1]!=row['stream_ids'][-1]):
            raise ValueError('Sample cursor does not match acknowledged prefix')
    if (len(set(row['stream_ids']))!=len(row['stream_ids']) or len(row['stream_ids'])>row['seen']
            or runtime and row['seen']!=len(row['stream_ids'])
            or row['seen']>row['streams']*MAX_SAMPLES or len(row['selected'])!=min(row['seen'],MAX_SAMPLES)):
        raise ValueError('Incoherent sample coverage')
    keys=[_key(s) for s in row['selected']]
    if keys!=sorted(keys,reverse=True) or len({s['id'] for s in row['selected']})!=len(keys):
        raise ValueError('Sample selection is not unique and descending')
    if runtime and {s['id'] for s in row['selected']}!=set(row['stream_ids']):
        raise ValueError('Runtime samples do not match their acknowledged prefix')
    if not runtime and any(s['source_id']>row['stream'] or s['source_id']==row['stream']
            and s['id'] not in row['stream_ids'] for s in row['selected']):
        raise ValueError('Selected sample is outside acknowledged source coverage')
    if row['sealed'] and (runtime and row['streams']!=1 or row['stream'] is not None
            and not row['eof'] and len(row['stream_ids'])!=MAX_SAMPLES):
        raise ValueError('Cannot seal unfinished sample coverage')
    if len(json.dumps(row,ensure_ascii=True,allow_nan=False,separators=(',',':')))>MAX_STATE:
        raise ValueError('Sample checkpoint exceeds admission')
    return row


def empty(binding):
    return checkpoint(dict(protocol=VERSION,policy=POLICY,context=context(binding),streams=0,
        stream=None,after=None,stream_ids=[],eof=False,seen=0,selected=[],sealed=False))


def advance(value,page,*,limit=MAX_PAGE):
    """Consume <=8 positive samples, retaining at most360 globally and per stream.

    A project's streams arrive in increasing frozen source ID order; within
    each stream observations descend by (observed_at,id). The first360 from
    each source suffice for the GLOBAL latest360, never a mean of quartiles.
    The owner passes its paid remaining budget and commits this checkpoint
    with its capture cursor atomically. Empty EOF still costs one owner turn.
    """
    if type(limit) is not int or not 1<=limit<=MAX_PAGE:raise ValueError('Invalid sample admission budget')
    row=checkpoint(value)
    if (row['sealed'] or type(page) is not dict or set(page)!= {'context','stream','after','items','eof'}
            or context(page['context'])!=row['context'] or type(page['eof']) is not bool
            or type(page['items']) not in (list,tuple) or len(page['items'])>limit):
        raise ValueError('Invalid or foreign sample page')
    stream=page['stream'];runtime=row['context']['scope']=='RUNTIME'
    if runtime:
        if type(stream) is not int or stream!=0:raise ValueError('Runtime page is source-filtered')
    else:lane._id(stream)
    cursor=_cursor(page['after']) if page['after'] is not None else None
    if row['stream'] is None or stream!=row['stream']:
        if (cursor is not None or row['stream'] is not None and (
                runtime or stream<=row['stream'] or not row['eof'] and len(row['stream_ids'])!=MAX_SAMPLES)):
            raise ValueError('Source streams are incomplete, duplicated or out of order')
        row.update(stream=stream,after=None,stream_ids=[],eof=False,streams=_count(row['streams']+1))
    if row['eof'] or len(row['stream_ids'])==MAX_SAMPLES or cursor!=row['after']:
        raise ValueError('Sample page does not resume the committed prefix')
    if (len(page['items'])>MAX_SAMPLES-len(row['stream_ids']) or not page['items'] and not page['eof']):
        raise ValueError('Sample page exceeds its remaining prefix or makes no progress')
    samples=[];last=(lane.times._time(cursor[0]),cursor[1]) if cursor else None
    ids=set(row['stream_ids'])
    for raw in page['items']:
        sample=_sample(raw,row['context']);key=_key(sample)
        if (not runtime and sample['source_id']!=stream or last is not None and key>=last or sample['id'] in ids):
            raise ValueError('Sample page is foreign, duplicated or non-descending')
        ids.add(sample['id']);row['stream_ids'].append(sample['id']);samples.append(sample);last=key
    selected=row['selected']+samples
    if len({s['id'] for s in selected})!=len(selected):raise ValueError('A sample identity belongs to multiple streams')
    row.update(selected=sorted(selected,key=_key,reverse=True)[:MAX_SAMPLES],seen=_count(row['seen']+len(samples)),eof=page['eof'])
    if samples:row['after']=[samples[-1]['observed_at'],samples[-1]['id']]
    return checkpoint(row)


def seal(value,proof):
    """Owner attests frozen membership EOF; live applied pages are NOT proof."""
    row=checkpoint(value)
    if (type(proof) is not dict or set(proof)!={'context','streams','last_source','eof'}
            or context(proof['context'])!=row['context'] or proof['eof'] is not True
            or type(proof['streams']) is not int or proof['streams']!=row['streams']
            or type(proof['last_source']) is not int or proof['last_source']!=(row['stream'] or 0)):
        raise ValueError('Incomplete frozen membership proof')
    row['sealed']=True
    return checkpoint(row)


def result(value):
    row=checkpoint(value)
    if not row['sealed']:raise ValueError('Sample selection is not complete')
    # None is proven absence of positive samples in this tier, not a new zero
    # rate or an authorization to skip source/live/configured fallback gates.
    if not row['selected']:return None
    observed=percentile_25([s['mbps'] for s in row['selected']]);scope=row['context']['scope']
    return dict(samples=len(row['selected']),p25_mbps=observed,
        effective_mbps=capped_mbps(observed,row['context']['configured_mbps']),
        basis=scope+'_LANE_MEASUREMENTS',scope=scope)
