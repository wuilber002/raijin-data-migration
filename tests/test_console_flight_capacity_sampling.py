"""Private top360 selection, not a frozen Root producer or rollout proof."""
from copy import deepcopy
from datetime import timedelta
import json
import random
import sys

import pytest

from app import console_flight_capacity_sampling as sampling,main
from test_console_flight_lane_inputs import AT


def binding(scope='RUNTIME',configured=0):
    return dict(tenant='samples',root_generation='a'*32,source_version=9,point='b'*32,
        sampled_at=AT.isoformat(),scope=scope,project_id=7 if scope=='PROJECT' else None,configured_mbps=configured)


def observation(identity,source=None,rate=None,stamp=None):
    return dict(id=identity,source_id=source,observed_at=(stamp or AT).isoformat(),mbps=float(identity if rate is None else rate))


def page(state,stream,items,*,eof=False):
    return dict(context=deepcopy(state['context']),stream=stream,
        after=deepcopy(state['after']) if state['stream']==stream else None,items=items,eof=eof)


def proof(state):
    return dict(context=deepcopy(state['context']),streams=state['streams'],last_source=state['stream'] or 0,eof=True)


def collect(streams,*,scope='RUNTIME',configured=0,limit=8,resume=True):
    state=sampling.empty(binding(scope,configured))
    for stream,raw in sorted(streams.items()):
        raw=sorted(raw,key=sampling._key,reverse=True)
        offset=0
        while True:
            count=min(limit,sampling.MAX_SAMPLES-offset)
            items=raw[offset:offset+count]
            state=sampling.advance(state,page(state,stream,items,eof=offset+len(items)==len(raw)))
            if resume:state=json.loads(json.dumps(state))
            offset+=len(items)
            if state['eof'] or len(state['stream_ids'])==sampling.MAX_SAMPLES:break
    return sampling.seal(state,proof(state))


def test_shared_quartile_keeps_every_native_rank_from_one_to360():
    assert sampling.percentile_25([0,-1])==main.percentile_25([])==0.
    for count in range(1,361):
        rates=[float(i) for i in range(count,0,-1)]+[-1.,0.]
        expected=float((count-1)//4+1)
        assert sampling.percentile_25(rates)==main.percentile_25(rates)==expected


@pytest.mark.parametrize('limit',[1,2,7,8])
@pytest.mark.parametrize('configured',[0,50,1000])
def test_runtime_retains_latest360_in_approved_tie_order_across_json_resume(limit,configured):
    values=[observation(i) for i in range(1,362)]
    random.Random(11).shuffle(values)
    state=collect({0:values},configured=configured,limit=limit)
    assert state['seen']==360 and not state['eof']
    assert [s['id'] for s in state['selected']]==list(range(361,1,-1))
    result=sampling.result(state)
    assert result==dict(samples=360,p25_mbps=91.,effective_mbps=min(91.,configured) if configured else 91.,
        basis='RUNTIME_LANE_MEASUREMENTS',scope='RUNTIME')
    assert result['p25_mbps']==main.percentile_25([r['mbps'] for r in state['selected']])


@pytest.mark.parametrize('limit',[1,8])
def test_project_merges_observations_globally_not_per_source_quartiles(limit):
    streams={1:[observation(i,1,rate=900+i,stamp=AT-timedelta(seconds=20)) for i in range(1,1001)],
        2:[observation(2000+i,2,rate=1,stamp=AT) for i in range(1,2)],
        5:[],7:[observation(7000+i,7,rate=20,stamp=AT-timedelta(seconds=10)) for i in range(1,201)]}
    state=collect(streams,scope='PROJECT',limit=limit)
    expected=sorted([s for rows in streams.values() for s in rows],key=sampling._key,reverse=True)[:360]
    assert state['selected']==expected
    assert state['streams']==4 and state['seen']==561
    assert sampling.result(state)==dict(samples=360,p25_mbps=20.,effective_mbps=20.,
        basis='PROJECT_LANE_MEASUREMENTS',scope='PROJECT')
    per_source=[main.percentile_25([s['mbps'] for s in rows]) for rows in streams.values() if rows]
    assert main.percentile_25(per_source)==1. and main.percentile_25(per_source)!=sampling.result(state)['p25_mbps']


@pytest.mark.parametrize('scope,streams',[('RUNTIME',{0:[]}),('PROJECT',{}),('PROJECT',{1:[],5:[]})])
def test_only_proven_empty_tier_returns_none_and_never_invents_configured_fallback(scope,streams):
    state=collect(streams,scope=scope,configured=500)
    assert state['sealed'] and sampling.result(state) is None
    assert sampling.seal(state,proof(state))==state
    with pytest.raises(ValueError,match='not complete'):sampling.result(sampling.empty(binding(scope)))
    if scope=='RUNTIME':
        empty=sampling.empty(binding())
        with pytest.raises(ValueError,match='unfinished'):sampling.seal(empty,proof(empty))


def test_timestamp_precedes_id_and_project_ties_are_global_across_sources():
    streams={1:[observation(999999,1,stamp=AT-timedelta(days=1)),observation(1,1)],
        2:[observation(4,2),observation(2,2)]}
    state=collect(streams,scope='PROJECT')
    assert [s['id'] for s in state['selected']]==[4,2,1,999999]


def test_one_page_is_atomic_and_replaying_from_same_checkpoint_is_deterministic():
    initial=sampling.empty(binding())
    raw=page(initial,0,[observation(3),observation(2)])
    original=deepcopy(initial)
    first=sampling.advance(initial,raw)
    assert initial==original and first==sampling.advance(initial,raw)
    broken=page(first,0,[observation(1),observation(5)])
    saved=deepcopy(first)
    with pytest.raises(ValueError):sampling.advance(first,broken)
    assert first==saved
    with pytest.raises(ValueError):sampling.advance(first,raw)


def test_explicit_remaining_budget_can_only_reduce_the_eight_sample_ceiling():
    state=sampling.empty(binding())
    raw=page(state,0,[observation(2),observation(1)])
    for limit in (0,-1,9,True,1.5,1):
        with pytest.raises(ValueError):sampling.advance(state,raw,limit=limit)
    assert sampling.advance(state,raw,limit=2)['seen']==2
    assert state['seen']==0


@pytest.mark.parametrize('damage',['point','root','version','project','configured','scope','after','oversize',
    'empty','foreign','duplicate','order','zero','negative','nan','infinity','huge','extra','unbound'])
def test_pages_refuse_wrong_point_nonpositive_rates_or_unpaid_work_without_mutating_state(damage):
    state=sampling.advance(sampling.empty(binding('PROJECT')),dict(
        context=binding('PROJECT'),stream=1,after=None,items=[observation(10,1)],eof=False))
    raw=page(state,1,[observation(9,1)])
    if damage=='point':raw['context']['point']='c'*32
    elif damage=='root':raw['context']['root_generation']='c'*32
    elif damage=='version':raw['context']['source_version']=8
    elif damage=='project':raw['context']['project_id']=8
    elif damage=='configured':raw['context']['configured_mbps']=1
    elif damage=='scope':raw['context']['scope']='RUNTIME'
    elif damage=='after':raw['after']=None
    elif damage=='oversize':raw['items']*=9
    elif damage=='empty':raw['items']=[]
    elif damage=='foreign':raw['items'][0]['source_id']=2
    elif damage=='duplicate':raw['items'][0]['id']=10
    elif damage=='order':raw['items'][0]['observed_at']=(AT+timedelta(seconds=1)).isoformat()
    elif damage in ('zero','negative','nan','infinity','huge'):
        raw['items'][0]['mbps']={'zero':0,'negative':-1,'nan':float('nan'),'infinity':float('inf'),'huge':10**1000}[damage]
    elif damage=='extra':raw['items'][0]['secret']='must-not-copy'
    else:raw.pop('context')
    before=deepcopy(state)
    with pytest.raises(ValueError):sampling.advance(state,raw)
    assert state==before


@pytest.mark.parametrize('damage',['protocol','policy','selected-order','selected-duplicate','missing',
    'seen','after','stream-ids','runtime-count','sealed','context','size','source'])
def test_malformed_checkpoints_do_not_become_completed_samples(damage):
    state=sampling.advance(sampling.empty(binding()),dict(context=binding(),stream=0,after=None,
        items=[observation(3),observation(2)],eof=False))
    if damage=='protocol':state['protocol']=True
    elif damage=='policy':state['policy']='OBSERVED_DESC_ID_ASC'
    elif damage=='selected-order':state['selected'].reverse()
    elif damage=='selected-duplicate':state['selected'][1]=deepcopy(state['selected'][0])
    elif damage=='missing':state.pop('after')
    elif damage=='seen':state['seen']=3
    elif damage=='after':state['after'][1]=1
    elif damage=='stream-ids':state['stream_ids']=[3,3]
    elif damage=='runtime-count':state['streams']=2
    elif damage=='sealed':state['sealed']=True
    elif damage=='context':state['context']['configured_mbps']=float('nan')
    elif damage=='size':state['selected']*=181
    else:state['selected'][0]['source_id']=1
    with pytest.raises(ValueError):sampling.checkpoint(state)


def test_membership_requires_completed_ascending_streams_and_matching_eof_proof():
    state=sampling.advance(sampling.empty(binding('PROJECT')),dict(context=binding('PROJECT'),stream=5,
        after=None,items=[observation(100,5)],eof=False))
    with pytest.raises(ValueError):sampling.advance(state,page(state,7,[observation(101,7)],eof=True))
    with pytest.raises(ValueError):sampling.seal(state,proof(state))
    state=sampling.advance(state,page(state,5,[],eof=True))
    with pytest.raises(ValueError):sampling.advance(state,page(state,4,[observation(101,4)],eof=True))
    forged=proof(state);forged['streams']+=1
    with pytest.raises(ValueError):sampling.seal(state,forged)
    forged=proof(state);forged['context']['point']='c'*32
    with pytest.raises(ValueError):sampling.seal(state,forged)
    finished=sampling.seal(state,proof(state))
    with pytest.raises(ValueError):sampling.advance(finished,page(finished,7,[],eof=True))


def test_checkpoint_stays_bounded_when_many_sources_finish_and_maximal_fields_are_used():
    state=sampling.empty(binding('PROJECT'))
    for source in range(1,1001):
        state=sampling.advance(state,page(state,source,[observation(source,source,stamp=AT+timedelta(seconds=source))],eof=True))
    assert len(state['selected'])==360 and len(state['stream_ids'])==1 and state['streams']==1000
    assert len(json.dumps(state).encode())<sampling.MAX_STATE
    source=2**63-1
    ctx=dict(binding('PROJECT',sys.float_info.max),tenant='😀'*64)
    state=sampling.empty(ctx)
    for offset in range(0,360,8):
        count=min(8,360-offset)
        rows=[observation(source-i,source,sys.float_info.max,AT) for i in range(offset,offset+count)]
        state=sampling.advance(state,page(state,source,rows))
    assert len(state['stream_ids'])==360
    assert len(json.dumps(state,ensure_ascii=True).encode())<sampling.MAX_STATE
    assert sampling.result(sampling.seal(state,proof(state)))['effective_mbps']==sys.float_info.max
