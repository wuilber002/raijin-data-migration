"""Exact board-only interval semantics; original HTTP computation stays independent."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json

import pytest
from sqlalchemy import BigInteger, create_engine, select
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker

from app import main, console_completion_inputs as inputs, console_flight_lane_windows as lane
from test_cost_pricing_reads_postgres import pricing_postgres


@compiles(BigInteger, 'sqlite')
def big_integer(_type, _compiler, **_kwargs):
    return 'INTEGER'


AT = datetime(2026, 10, 1, 1, 2, 3, 456789, tzinfo=timezone.utc)


def time_at(seconds):
    return AT+timedelta(seconds=seconds)


def cohort(*, terminal=None, first=(AT, 1)):
    return {1:dict(source_id=10, transfer_completed_at=terminal, first_segment=first)}


def segment(**changes):
    return dict(dict(id=1, wave_id=1, queue_item_id=1, started_at=AT,
        completed_at=time_at(5), bytes_transferred=10, nearest_expiry_at=time_at(1000)), **changes)


def queue(*, object_id=1, source_id=10, wave_id=1):
    return inputs.encode('transfer_queue_items',dict(source_id=source_id, wave_id=wave_id,
        object_id=object_id, available_at=None, attempts=0))


def obj(*, elapsed=None, source_id=10, wave_id=1):
    return inputs.encode('objects',dict(source_id=source_id, wave_id=wave_id, size_bytes=10,
        state='TRANSFERRED', is_current_revision=False, delivery_integrity_status=None,
        restore_requested_at=None, restored_at=None, transfer_elapsed_seconds=elapsed))


def resolve(page=None, **changes):
    args=dict(waves=cohort(), queues={1:queue()}, objects={1:obj()}, positive_ids={1:1}, now=time_at(20))
    args.update(changes)
    return lane.intervals([segment()] if page is None else page, **args)


@pytest.mark.parametrize('completed,terminal,elapsed,now,first,start,expected',[
    (5,10,30,50,0,0,5),  # Observed completion wins, not the terminal or CONTROL duration.
    (0,10,30,50,0,0,10),
    (None,10,30,50,0,20,21),  # A prior joined segment preserves terminal precedence.
    (20,10,30,50,20,20,50),  # No prior before terminal: logical duration wins.
    (0,None,3.25,50,0,0,3.25),
    (None,None,0,20,0,0,20),
    (None,None,0,-1,0,0,1),
    (-1,None,0,20,0,0,1),
    (0,None,-3,20,0,0,1),
])
def test_observed_end_precedence_is_not_the_source_report_union(completed,terminal,elapsed,now,first,start,expected):
    waves=cohort(terminal=time_at(terminal) if terminal is not None else None,first=(time_at(first),1))
    value=resolve([segment(started_at=time_at(start), completed_at=time_at(completed) if completed is not None else None)],
        waves=waves,objects={1:obj(elapsed=elapsed)},now=time_at(now))[0]
    assert value['end_at']==time_at(expected).isoformat()
    assert value['bytes_transferred']==10 and value['object_count']==value['segment_count']==1


def test_positive_winner_follows_board_cursor_across_waves():
    waves={1:dict(source_id=10,transfer_completed_at=None,first_segment=(AT,1)),
        2:dict(source_id=10,transfer_completed_at=None,first_segment=(time_at(1),2))}
    candidates={1:dict(id=900,started_at=time_at(100)),2:dict(id=3,started_at=time_at(2))}
    assert lane.positive_winner(waves,candidates)==900
    assert lane.positive_winner(dict(reversed(list(waves.items()))),candidates)==900
    assert lane.positive_winner(waves,{1:candidates[1],2:dict(id=3,started_at=time_at(101))})==3
    assert lane.positive_winner(waves,{1:candidates[1],2:dict(id=901,started_at=time_at(100))})==901
    assert lane.positive_winner(waves,{1:candidates[1],2:None})==900
    assert lane.positive_winner(waves,dict.fromkeys(waves)) is None
    with pytest.raises(inputs.InputUpgradePending):lane.positive_winner(waves,{1:candidates[1]})
    with pytest.raises(ValueError):lane.positive_winner(waves,{1:candidates[1],2:dict(id=2,started_at=AT)})
    with pytest.raises(ValueError):lane.positive_winner(waves,dict.fromkeys(waves,candidates[1]))
    waves[2]['first_segment']=(AT,1)
    with pytest.raises(ValueError):lane.positive_winner(waves,candidates)


def test_inner_queue_outer_object_and_cross_owner_links_are_not_reinterpreted():
    assert resolve(queues={1:None},objects={},positive_ids={})==[]
    with pytest.raises(inputs.InputUpgradePending):resolve(queues={})
    with pytest.raises(inputs.InputUpgradePending):resolve(objects={})
    assert resolve([segment(completed_at=None)],objects={1:None})[0]['end_at']==time_at(20).isoformat()
    assert resolve(queues={1:queue(source_id=99,wave_id=100)},
        objects={1:obj(source_id=98,wave_id=None)})[0]['source_id']==10
    assert resolve([segment(bytes_transferred=0)],positive_ids={})[0]['object_count']==0
    assert resolve(positive_ids={1:2})[0]['bytes_transferred']==0
    with pytest.raises(inputs.InputUpgradePending):resolve(positive_ids={})
    with pytest.raises(ValueError):resolve(positive_ids={1:None})


@pytest.mark.parametrize('damage',['id','wave','queue','start','end','size','expiry','extra','unknown-object','unknown-wave'])
def test_bad_or_incomplete_dependencies_cannot_be_published_as_empty(damage):
    value=segment();args={}
    if damage=='id':value['id']=True
    elif damage=='wave':value['wave_id']=None
    elif damage=='queue':value['queue_item_id']=-1
    elif damage=='start':value['started_at']=None
    elif damage=='end':value['completed_at']='not a time'
    elif damage=='size':value['bytes_transferred']=2**63
    elif damage=='expiry':value['nearest_expiry_at']='not a time'
    elif damage=='extra':value['body']='must not be retained'
    elif damage=='unknown-object':args['objects']={1:{}}
    elif damage=='unknown-wave':args['waves']=cohort(first=None)
    with pytest.raises(ValueError):resolve([value],**args)


def union(rows, page_size):
    checkpoint=lane.empty();windows=[]
    for start in range(0,len(rows),page_size):
        # Durable serialization between units is part of the contract.
        checkpoint=json.loads(json.dumps(checkpoint))
        unit=lane.advance(checkpoint,rows[start:start+page_size])
        windows.extend(unit['windows']);checkpoint=unit['checkpoint']
    unit=lane.seal(checkpoint);windows.extend(unit['windows'])
    assert lane.seal(unit['checkpoint'])==dict(checkpoint=unit['checkpoint'],windows=[])
    return windows,unit['checkpoint']


def interval(index, start, end, *, source=10, wave=1, size=10):
    return dict(source_id=source,start_at=time_at(start).isoformat(),end_at=time_at(end).isoformat(),
        wave_ids=[wave],bytes_transferred=size,object_count=int(size>0),segment_count=1,
        nearest_expiry_at=time_at(10000-index).isoformat() if index%3 else None)


@pytest.mark.parametrize('page_size',[1,2,7,100])
def test_streaming_union_retains_membership_expiry_counts_and_adjacency_across_pages(page_size):
    rows=[interval(1,0,1),interval(2,0,4,wave=2,size=0),interval(3,4,5),
        interval(4,8,10),interval(5,0,2,source=11),interval(6,2,3,source=11)]
    original=deepcopy(rows)
    windows,checkpoint=union(rows,page_size)
    assert rows==original and checkpoint['segments']==6 and checkpoint['sealed'] is True
    assert len(windows)==3
    assert windows[0]==dict(source_id=10,start_at=AT.isoformat(),end_at=time_at(5).isoformat(),
        wave_ids=[1,2],bytes_transferred=20,object_count=2,segment_count=3,
        nearest_expiry_at=time_at(9998).isoformat())
    assert windows[-1]['source_id']==11 and windows[-1]['segment_count']==2
    assert windows[-1]['nearest_expiry_at']==time_at(9995).isoformat()
    assert lane.phase(windows[0],{1:'a',2:'b'})['entry_reason']=='3 segmento(s) observados na lane; #1: a, #2: b'


@pytest.mark.parametrize('damage',['version','boolean-version','counter','boolean-counter','negative-counter',
    'missing-key','extra-key','last-key','last-end','sealed-current','current-missing','source','membership',
    'duplicate-membership','segment-count','object-count','reversed','counter-overflow'])
def test_checkpoint_damage_and_failure_never_mutate_the_callers_state(damage):
    value=lane.advance(lane.empty(),[interval(1,0,5)])['checkpoint']
    if damage=='version':value['protocol']=2
    elif damage=='boolean-version':value['protocol']=True
    elif damage=='counter':value['segments']=0
    elif damage=='boolean-counter':value['segments']=True
    elif damage=='negative-counter':value['segments']=-1
    elif damage=='missing-key':value.pop('sealed')
    elif damage=='extra-key':value['extra']=1
    elif damage=='last-key':value['last_key']=[]
    elif damage=='last-end':value['last_key'][2]=time_at(10).isoformat()
    elif damage=='sealed-current':value['sealed']=True
    elif damage=='current-missing':value['current']=None
    elif damage=='source':value['current']['source_id']=11
    elif damage=='membership':value['current']['wave_ids']=[]
    elif damage=='duplicate-membership':value['current']['wave_ids']=[1,1]
    elif damage=='segment-count':value['current']['segment_count']=2
    elif damage=='object-count':value['current']['object_count']=2
    elif damage=='reversed':value['current']['end_at']=AT.isoformat()
    elif damage=='counter-overflow':value['current']['bytes_transferred']=lane.MAX_VALUE+1
    before=deepcopy(value)
    with pytest.raises(ValueError):lane.advance(value,[])
    assert value==before


def test_page_failure_after_valid_prefix_does_not_advance_checkpoint_or_escape_limits():
    checkpoint=lane.advance(lane.empty(),[interval(1,0,5)])['checkpoint'];before=deepcopy(checkpoint)
    with pytest.raises(ValueError):lane.advance(checkpoint,[interval(2,5,8),interval(3,0,1)])
    assert checkpoint==before
    with pytest.raises(ValueError):lane.advance(checkpoint,[interval(2,5,8)]*101)
    with pytest.raises(ValueError):resolve([segment()]*101)
    with pytest.raises(ValueError):lane.advance(lane.seal(checkpoint)['checkpoint'],[])
    assert union([],1)==([],dict(lane.empty(),sealed=True))


def test_large_history_keeps_only_one_open_window_not_the_original_segments():
    checkpoint=lane.empty();seen=0
    # 30K disjoint intervals are emitted in paid pages, not retained in state.
    for start in range(0,30000,100):
        unit=lane.advance(checkpoint,[interval(n,n*3,n*3+1) for n in range(start,start+100)])
        assert len(unit['windows'])<=100
        seen+=len(unit['windows']);checkpoint=unit['checkpoint']
        assert len(json.dumps(checkpoint))<1024
    assert seen+len(lane.seal(checkpoint)['windows'])==30000


@pytest.fixture(params=['sqlite','postgres'])
def original_model(request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    # No Root/bootstrap in a pure numeric/original-equivalence test.
    main.Base.metadata.create_all(engine)
    yield engine,sessionmaker(bind=engine,expire_on_commit=False)
    if request.param=='sqlite':engine.dispose()


@pytest.mark.parametrize('scope',['project','source'])
def test_paged_kernel_matches_unmodified_original_board_including_cross_wave_queue_reuse(original_model,scope,monkeypatch):
    engine,factory=original_model
    monkeypatch.setattr(main,'utcnow',lambda:time_at(200))
    with factory() as session:
        project=main.MigrationProject(name='bounded board lane');session.add(project);session.flush()
        sources=[main.Source(name='lane-'+str(n),s3_bucket='dummy',destination_bucket='dummy',aws_region='us-east-1',
            migration_project_id=project.id) for n in range(2)]
        session.add_all(sources);session.flush()
        waves=[main.Wave(source_id=sources[int(n==3)].id,name='lane-'+str(n),planner_mode='DYNAMIC',
            status='RESTORE_SCHEDULED' if n==2 else 'TRANSFERRING',max_bytes=100,restore_days=3,restore_tier='BULK') for n in range(4)]
        session.add_all(waves);session.flush()
        objects=[main.ObjectRecord(source_id=wave.source_id,wave_id=wave.id,object_key='o-'+str(n),size_bytes=10,
            state='TRANSFERRED',transfer_elapsed_seconds=3.25 if n==1 else None,
            transferred_at=time_at(150) if n==0 else None) for n,wave in enumerate(waves)]
        session.add_all(objects);session.flush()
        queues=[main.TransferQueueItem(source_id=wave.source_id,wave_id=wave.id,object_id=objects[n].id,
            size_bytes=10,state='TRANSFERRED') for n,wave in enumerate(waves)]
        session.add_all(queues);session.flush()
        # Later dates with lower IDs: Wave0 wins despite Wave1 starting later.
        specs=[(0,0,100,110,10),(1,0,5,6,20),(0,0,0,0,30),(1,1,7,7,40),
            (2,2,20,None,0),(3,3,0,None,50),(1,1,11,11,0),(1,1,30,30,60)]
        for n,(w,q,start,end,size) in enumerate(specs):
            session.add(main.TransferLaneSegment(source_id=waves[w].source_id,wave_id=waves[w].id,
                queue_item_id=queues[q].id,started_at=time_at(start),completed_at=time_at(end) if end is not None else None,
                bytes_transferred=size,nearest_expiry_at=time_at(1000-n)))
        # Durable orphan: INNER JOIN must discard even an early positive event.
        if engine.dialect.name=='sqlite':
            session.add(main.TransferLaneSegment(source_id=sources[0].id,wave_id=waves[1].id,
                queue_item_id=999999,started_at=time_at(-100),completed_at=time_at(300),bytes_transferred=1000))
        session.commit()
        args=dict(source_id=sources[0].id if scope=='source' else None,run_id=None,
            project_id=project.id if scope=='project' else None,session=session)
        original=main.flight_board(**args)
        board={row['wave_id']:row for row in original['waves']}
        selected={wave.id:dict(source_id=wave.source_id,transfer_completed_at=board[wave.id]['transfer_completed_at'],
            first_segment=None) for wave in waves if wave.id in board}
        raw=list(session.scalars(select(main.TransferLaneSegment).where(main.TransferLaneSegment.wave_id.in_(board))
            .order_by(main.TransferLaneSegment.started_at,main.TransferLaneSegment.id)))
        joined=[s for s in raw if session.get(main.TransferQueueItem,s.queue_item_id) is not None]
        for s in joined:
            if selected[s.wave_id]['first_segment'] is None:selected[s.wave_id]['first_segment']=(s.started_at,s.id)
        winners={}
        for q in queues:
            heads={identity:None for identity in selected}
            for s in joined:
                if s.queue_item_id==q.id and s.bytes_transferred>0:heads[s.wave_id]=dict(id=s.id,started_at=s.started_at)
            winners[q.id]=lane.positive_winner(selected,heads)
        queue_packets={q.id:queue(object_id=q.object_id,source_id=q.source_id,wave_id=q.wave_id) for q in queues}
        if engine.dialect.name=='sqlite':queue_packets[999999]=None
        object_packets={o.id:obj(elapsed=o.transfer_elapsed_seconds,source_id=o.source_id,wave_id=o.wave_id) for o in objects}
        values=lane.intervals([dict(id=s.id,wave_id=s.wave_id,queue_item_id=s.queue_item_id,
            started_at=s.started_at,completed_at=s.completed_at,bytes_transferred=s.bytes_transferred,
            nearest_expiry_at=s.nearest_expiry_at) for s in raw],waves=selected,queues=queue_packets,
            objects=object_packets,positive_ids=winners,now=time_at(200))
        values.sort(key=lane.order_key)
        for page_size in (1,2,7,100):
            windows,_checkpoint=union(values,page_size)
            phases=[lane.phase(window,{identity:board[identity]['wave_name'] for identity in board}) for window in windows]
            phases.sort(key=lambda item:(item['start_at'],item['end_at'],bool(item['planned'])))
            expected=[p for p in original['transfer_lane']['phases'] if not p['planned']]
            if engine.dialect.name=='sqlite':
                # The original route returns SQLite's naive expiry directly,
                # unlike its other dates; production PostgreSQL keeps tzinfo.
                expected=[dict(p,nearest_expiry_at=p['nearest_expiry_at'].replace(tzinfo=timezone.utc)
                    if p['nearest_expiry_at'] is not None else None) for p in expected]
            assert len(phases)==len(expected)
            for actual,wanted in zip(phases,expected):
                assert actual==wanted,{key:(actual.get(key),wanted.get(key)) for key in actual.keys()|wanted.keys()
                    if actual.get(key)!=wanted.get(key)}
