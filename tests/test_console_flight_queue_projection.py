"""Exact ready preview: per-item ceil, global interleaving and bounded state."""
from copy import deepcopy
from datetime import timedelta,timezone
import json

import pytest
from sqlalchemy import BigInteger,create_engine
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker

from app import main,console_flight_queue_projection as q,console_flight_queue_inputs as inputs
from test_console_flight_lane_inputs import AT
from test_cost_pricing_reads_postgres import pricing_postgres


@compiles(BigInteger,'sqlite')
def integer(_type,_compiler,**_kwargs):return 'INTEGER'


def item(identity=1,wave=1,**changes):
    return dict(dict(id=identity,wave_id=wave,state='READY',size_bytes=10,priority_score=0,
        available_at=AT,retry_at=None,restore_expires_at=AT+timedelta(days=1)),**changes)


def empty():
    return q.empty(AT,[[1,1,'one'],[2,1,'two'],[3,2,'other-source']],
        [[1,.00008,'DURABLE_LANE_HISTORY'],[2,.00016,'PROJECT_LANE_MEASUREMENTS']],0)


def fold(items,size):
    state=empty();runs=[]
    for start in range(0,len(items),size):
        state=json.loads(json.dumps(state));unit=q.advance(state,items[start:start+size])
        state=unit['checkpoint'];runs+=unit['runs']
    unit=q.seal(state);runs+=unit['runs']
    assert q.seal(unit['checkpoint'])==dict(checkpoint=unit['checkpoint'],runs=[])
    return runs,unit['checkpoint']


@pytest.mark.parametrize('state,retry,allowed',[('AVAILABLE',500,True),('READY',None,True),('MULTIPART_RESUME',None,True),
    ('RETRY_WAIT',None,True),('RETRY_WAIT',0,True),('RETRY_WAIT',-1,True),('RETRY_WAIT',1,False),
    ('LEASED',None,False),('TRANSFERRED',None,False),('FAILED',None,False),('EXPIRED',None,False)])
def test_eligibility_is_board_eligibility_not_dispatcher_candidate_filter(state,retry,allowed):
    value=item(state=state,retry_at=AT+timedelta(seconds=retry) if retry is not None else None)
    assert q.eligible(value,AT) is allowed


@pytest.mark.parametrize('size',[1,2,7,100])
def test_global_interleaving_is_preserved_even_with_independent_source_clocks(size):
    items=[item(1,1,size_bytes=1,priority_score=9),item(2,1,size_bytes=1,priority_score=8),
        item(3,3,size_bytes=1,priority_score=7),item(4,1,size_bytes=1,priority_score=6),
        item(5,2,size_bytes=11,priority_score=5),item(6,1,size_bytes=0,priority_score=4)]
    original=deepcopy(items);runs,state=fold(items,size)
    assert items==original and [r['wave_id'] for r in runs]==[1,3,1,2,1]
    assert [r['expected_seconds'] for r in runs]==[2,1,1,2,1]
    assert runs[1]['start_at']==AT.isoformat() and runs[2]['start_at']==(AT+timedelta(seconds=2)).isoformat()
    assert state['objects']==6 and state['runs']==5
    assert state['bounds']==[[1,AT.isoformat(),(AT+timedelta(seconds=6)).isoformat(),4,3],
        [2,(AT+timedelta(seconds=3)).isoformat(),(AT+timedelta(seconds=5)).isoformat(),1,11],
        [3,AT.isoformat(),(AT+timedelta(seconds=1)).isoformat(),1,1]]
    # Four per-item floors are not ceil(total_bytes/rate). Slower capacity
    # alone cannot manufacture a purple extension in this fixed-point model.
    assert not any('forecast_extension' in r for r in runs)


def test_priority_key_covers_null_expiry_and_availability_without_a_deep_offset():
    values=[item(1,priority_score=1,restore_expires_at=None),item(2,priority_score=1,available_at=None),
        item(3,priority_score=1),item(4,priority_score=-1),item(5,priority_score=2)]
    assert [v['id'] for v in sorted(values,key=q.order_key)]==[5,3,2,1,4]


@pytest.mark.parametrize('damage',['size','priority','state','wave','available','extra','missing','nan-rate','unknown-rate'])
def test_unknown_or_bad_inputs_never_default_to_an_empty_or_configured_projection(damage):
    state=empty();before=deepcopy(state);value=item()
    if damage=='size':value['size_bytes']=-1
    elif damage=='priority':value['priority_score']=True
    elif damage=='state':value['state']='FAILED'
    elif damage=='wave':value['wave_id']=99
    elif damage=='available':value['available_at']='invalid'
    elif damage=='extra':value['object_key']='must not be copied'
    elif damage=='missing':value.pop('retry_at')
    elif damage=='nan-rate':
        with pytest.raises(ValueError):q.empty(AT,[[1,1,'one']],[[1,float('nan'),'CONFIGURED_LIMIT']],1000)
        return
    elif damage=='unknown-rate':
        with pytest.raises(ValueError):q.empty(AT,[[1,1,'one']],[],1000)
        return
    with pytest.raises(ValueError):q.advance(state,[value])
    assert state==before


@pytest.mark.parametrize('damage',['future','boolean-version','negative','lost-bound','lost-clock','sealed','label','end','order'])
def test_corrupt_progress_cannot_claim_a_finished_forecast(damage):
    state=q.advance(empty(),[item()])['checkpoint']
    if damage=='future':state['protocol']=99
    elif damage=='boolean-version':state['protocol']=True
    elif damage=='negative':state['objects']=-1
    elif damage=='lost-bound':state['bounds']=[]
    elif damage=='lost-clock':state['sources'][0][2]=AT.isoformat()
    elif damage=='sealed':state['sealed']=True
    elif damage=='label':state['current']['wave_name']='other'
    elif damage=='end':state['current']['end_at']=AT.isoformat()
    elif damage=='order':state['last_order']=[0]
    original=deepcopy(state)
    with pytest.raises(ValueError):q.advance(state,[])
    assert state==original


def test_replay_and_invalid_suffix_do_not_partly_advance_the_checkpoint():
    state=q.advance(empty(),[item()])['checkpoint'];before=deepcopy(state)
    with pytest.raises(ValueError):q.advance(state,[item(2,priority_score=-1),item(3,priority_score=1)])
    with pytest.raises(ValueError):q.advance(state,[item()])
    with pytest.raises(ValueError):q.advance(state,[item(2)]*101)
    assert state==before


def test_queue_packet_does_not_replay_objects_or_copy_keys_secrets_or_leases():
    raw=dict(item(),source_id=10,object_id=20,object_key='private',lease_token='private')
    # Raw model columns are datetimes; encoded packet stays JSON-safe.
    encoded=inputs.encode(inputs.KIND,raw)
    packet=inputs.packet(dict(encoded,s=10,w=1),1)
    assert set(packet)==q.ITEM|{'source_id','object_id'}
    assert inputs.encode('objects',raw)=={}
    assert inputs.contributions(dict(encoded,s=10,w=1))=={('wave',1,inputs.DIMENSION):dict(objects=1)}
    for version in (None,True,False,0,2,'1'):
        assert inputs.contributions(dict(encoded,s=10,w=1,board_queue_version=version))=={}
    assert inputs.contributions(dict(encoded,s=10,w=1,board_queue_input=None))=={
        ('wave',1,inputs.DIMENSION):dict(objects=1,invalid_objects=1)}


def test_five_hundred_wave_clock_and_unicode_labels_fit_the_explicit_metadata_budget():
    from app import console_flight_lane_builds as builds
    waves=[[i,i,'🌊'*128] for i in range(1,501)]
    rates=[[i,10,'CONFIGURED_LIMIT'] for i in range(1,501)]
    state=q.empty(AT,waves,rates,1000)
    for start in range(1,501,100):
        state=q.advance(state,[item(i,i,priority_score=-i) for i in range(start,start+100)])['checkpoint']
    state=q.seal(state)['checkpoint']
    assert len(state['sources'])==len(state['bounds'])==500 and state['objects']==500
    assert len(json.dumps(state,ensure_ascii=True))<builds.MAX_FORECAST_CURSOR


@pytest.fixture(params=['sqlite','postgres'])
def original_queue(request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    main.Base.metadata.create_all(engine)
    yield engine,sessionmaker(bind=engine,expire_on_commit=False)
    if request.param=='sqlite':engine.dispose()


def test_projection_matches_original_board_with_runtime_capacity_and_interleaved_sources(original_queue,monkeypatch):
    engine,factory=original_queue;now=AT+timedelta(hours=1)
    monkeypatch.setattr(main,'utcnow',lambda:now)
    with factory() as session:
        project=main.MigrationProject(name='queue projection');session.add(project);session.flush()
        sources=[main.Source(name='projection-'+str(n),s3_bucket='dummy',destination_bucket='dummy',aws_region='us-east-1',
            migration_project_id=project.id) for n in range(2)]
        session.add_all(sources);session.flush()
        waves=[main.Wave(source_id=sources[int(n==2)].id,name='projection-'+str(n),planner_mode='DYNAMIC',status='RESTORED',
            max_bytes=100,restore_days=3,restore_tier='BULK') for n in range(3)]
        session.add_all(waves);session.flush()
        session.add(main.RuntimeSettings(id=1,max_throughput_mbps=1000))
        session.add_all([main.RuntimeLaneMeasurement(observed_at=AT+timedelta(seconds=n),aggregate_mbps=rate,active_workers=1)
            for n,rate in enumerate((60,80,100,120))])
        specs=[(0,'AVAILABLE',9,None,1),(0,'READY',8,now,1),(2,'MULTIPART_RESUME',7,None,10),
            (0,'RETRY_WAIT',6,now,10),(1,'READY',5,None,11),(0,'READY',4,None,0),
            (1,'RETRY_WAIT',3,now+timedelta(seconds=1),12),(1,'FAILED',2,None,13)]
        values=[]
        for n,(w,state,priority,retry,size) in enumerate(specs):
            obj=main.ObjectRecord(source_id=waves[w].source_id,wave_id=waves[w].id,object_key='q-'+str(n),size_bytes=size,state='RESTORED')
            session.add(obj);session.flush()
            value=main.TransferQueueItem(source_id=waves[w].source_id,wave_id=waves[w].id,object_id=obj.id,size_bytes=size,
                state=state,priority_score=priority,available_at=AT,retry_at=retry,
                restore_expires_at=AT+timedelta(days=n) if n%2 else None)
            session.add(value);session.flush()
            values.append(dict(id=value.id,wave_id=value.wave_id,state=state,size_bytes=size,priority_score=priority,
                available_at=AT,retry_at=retry,restore_expires_at=value.restore_expires_at))
        session.commit()
        original=main.flight_board(source_id=None,run_id=None,project_id=project.id,session=session)
        rates=[[s.id,main.hierarchical_lane_capacity_profile(session,s.id,1000)['effective_mbps'],'RUNTIME_LANE_MEASUREMENTS'] for s in sources]
        cohort=[[w.id,w.source_id,w.name] for w in waves]
        selected=sorted([v for v in values if q.eligible(v,now)],key=q.order_key)
        for size in (1,2,7,100):
            state=q.empty(now,cohort,rates,1000);runs=[]
            for start in range(0,len(selected),size):
                unit=q.advance(json.loads(json.dumps(state)),selected[start:start+size]);state=unit['checkpoint'];runs+=unit['runs']
            unit=q.seal(state);runs+=unit['runs']
            runs.sort(key=lambda p:(p['start_at'],p['end_at'],p['planned']))
            from fastapi.encoders import jsonable_encoder
            expected=jsonable_encoder([p for p in original['transfer_lane']['phases'] if p['planned']])
            if engine.dialect.name=='sqlite':
                for p in expected:
                    if p['nearest_expiry_at'] is not None:p['nearest_expiry_at']=main.datetime.fromisoformat(p['nearest_expiry_at']).replace(tzinfo=timezone.utc).isoformat()
            assert runs==expected
