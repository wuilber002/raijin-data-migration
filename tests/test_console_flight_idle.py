"""Paged idle math matches the unchanged native SQL over both databases."""
from copy import deepcopy
from datetime import timedelta
import json
import statistics
import time

import pytest
from sqlalchemy import create_engine,delete,event,func,select
from sqlalchemy.orm import Session

from app import main,console_flight_idle as idle,console_completion_inputs as inputs
from test_console_flight_lane_inputs import AT
from test_cost_pricing_reads_postgres import pricing_postgres


def binding():
    return dict(tenant='idle',root_generation='a'*32,source_version=10,point='b'*32,source_id=1,sampled_at=AT.isoformat())


def window(start,end,source=1):
    return dict(source_id=source,start_at=(AT+timedelta(seconds=start)).isoformat(),end_at=(AT+timedelta(seconds=end)).isoformat())


def batch(start=4,**changes):
    row=dict(source_id=1,wave_id=None,started_at=AT+timedelta(seconds=start),worker_target=1,
        observed_lane_mbps=0.,observed_per_raiju_mbps=0.,host_capacity_factor=1.,marginal_gain_mbps=0.,
        completion_throttle_retry=False,completion_marginal_gain=False)
    row.update(changes)
    return inputs.encode('transfer_dispatch_batches',row)


def probe(left,right,*,pending=False,decision=None,identity=None):
    return dict(point='b'*32,left_at=(AT+timedelta(seconds=left)).isoformat(),
        right_at=(AT+timedelta(seconds=right)).isoformat(),pending=pending,batch=decision,batch_id=identity)


@pytest.mark.parametrize('page_size',[1,2,5,100])
def test_subseconds_are_truncated_per_gap_empty_initial_and_resume_stay_constant(page_size):
    windows=[window(0,1),window(1.7,2),window(2.7,3),window(4.9,5),window(7,8)]
    state=idle.empty(binding(),(AT-timedelta(seconds=2.9)).isoformat())
    prepared={3:probe(3,4.9),4:probe(5,7,pending=True)}
    for offset in range(0,len(windows),page_size):
        rows=windows[offset:offset+page_size]
        gaps=[prepared[i] for i in range(offset,offset+len(rows)) if i in prepared]
        before=deepcopy(state)
        step=idle.advance(state,rows,gaps)
        assert state==before
        state=json.loads(json.dumps(step['checkpoint']))
    assert len(json.dumps(state))<1500 and state['gaps']==2 and state['gap_seconds']==3
    with pytest.raises(ValueError):idle.result(state)
    done=idle.seal(state)
    assert idle.seal(done)==done
    expected=dict.fromkeys(idle.CATEGORIES,0)
    expected.update(initial_restore_wait_seconds=2,awaiting_restore_seconds=1,dispatch_or_lease_seconds=2)
    assert idle.result(done)==expected
    assert idle.result(idle.seal(idle.empty(binding(),None)))==dict.fromkeys(idle.CATEGORIES,0)


@pytest.mark.parametrize('decision,expected',[
    (None,'dispatch_or_lease_seconds'),
    (batch(worker_target=0,completion_throttle_retry=True),'worker_unavailable_seconds'),
    (batch(completion_throttle_retry=True,completion_marginal_gain=True),'throttle_retry_seconds'),
    (batch(completion_marginal_gain=True),'capacity_limited_seconds'),
    (batch(host_capacity_factor=.5),'capacity_limited_seconds'),
    (batch(host_capacity_factor=0.),'dispatch_or_lease_seconds')])
def test_original_scheduler_precedence_including_zero_host_factor(decision,expected):
    state=idle.advance(idle.empty(binding(),None),[window(0,1)],[])['checkpoint']
    step=idle.advance(state,[window(4,5)],[probe(1,4,pending=True,decision=decision,identity=9 if decision else None)])
    assert step['gaps'][0]['category']==expected
    assert idle.result(idle.seal(step['checkpoint']))[expected]==3


@pytest.mark.parametrize('damage',['missing','extra','point','left','pending','foreign-batch','early-batch','missing-body'])
def test_probe_gaps_cannot_be_invented_reused_or_borrowed_from_another_point(damage):
    state=idle.advance(idle.empty(binding(),None),[window(0,1)],[])['checkpoint']
    probes=[probe(1,4,pending=True)]
    if damage=='missing':probes=[]
    elif damage=='extra':probes*=2
    elif damage=='point':probes[0]['point']='c'*32
    elif damage=='left':probes[0]['left_at']=AT.isoformat()
    elif damage=='pending':probes[0]['pending']=1
    elif damage=='foreign-batch':probes[0].update(batch=batch(source_id=2),batch_id=9)
    elif damage=='early-batch':probes[0].update(batch=batch(start=3),batch_id=9)
    else:probes[0]['batch_id']=9
    before=deepcopy(state)
    with pytest.raises(ValueError):idle.advance(state,[window(4,5)],probes)
    assert state==before


@pytest.mark.parametrize('damage',['protocol','last','count','cause','gap-total','binding','oversize','overlap','foreign-window','sealed'])
def test_bad_checkpoint_or_page_refuses_partial_results(damage):
    state=idle.advance(idle.empty(binding(),None),[window(0,1)],[])['checkpoint']
    windows=[window(4,5)];probes=[probe(1,4)]
    if damage=='protocol':state['protocol']=True
    elif damage=='last':state['last_end_at']=None
    elif damage=='count':state['windows']=0
    elif damage=='cause':state['totals']['unknown_seconds']=1
    elif damage=='gap-total':state['gap_seconds']=1
    elif damage=='binding':state['context'].pop('sampled_at')
    elif damage=='oversize':windows*=101
    elif damage=='overlap':windows=[window(.5,2)]
    elif damage=='foreign-window':windows=[window(4,5,2)]
    else:state=idle.seal(state)
    with pytest.raises(ValueError):idle.advance(state,windows,probes)


def test_long_history_keeps_one_window_and_fixed_size_checkpoint_without_mutating_inputs():
    state=idle.empty(binding(),None)
    for offset in range(0,10000,100):
        rows=[window(2*n,2*n+1) for n in range(offset,offset+100)]
        probes=[probe(2*n-1,2*n) for n in range(max(1,offset),offset+100)]
        state=idle.advance(state,rows,probes)['checkpoint']
        assert len(json.dumps(state))<1500
    result=idle.result(idle.seal(state))
    assert result['awaiting_restore_seconds']==9999 and state['gaps']==9999 and state['windows']==10000
    assert all(result[key]==0 for key in idle.CATEGORIES if key!='awaiting_restore_seconds')
    late=idle.advance(idle.empty(binding(),AT+timedelta(days=1)),[window(0,1)],[])['checkpoint']
    assert idle.result(idle.seal(late))['initial_restore_wait_seconds']==0


@pytest.fixture(params=['sqlite','postgres'])
def native_db(request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    main.Base.metadata.create_all(engine)
    with Session(engine) as s:
        for identity in (1,2):
            s.add(main.Source(id=identity,name='idle-'+str(identity),s3_bucket='dummy',destination_bucket='dummy',aws_region='us-east-1'))
        s.flush()
        for identity in (1,2):
            s.add(main.Wave(id=identity,source_id=identity,name='idle-'+str(identity),planner_mode='DYNAMIC',
                status='RESTORED',max_bytes=100,restore_days=3,restore_tier='BULK'))
        s.flush()
        for identity in (1,2):
            s.add(main.ObjectRecord(id=identity,source_id=identity,wave_id=identity,object_key='dummy-'+str(identity),size_bytes=1,state='RESTORED'))
        s.flush()
        for identity,available in ((1,-3),(2,-999)):
            s.add(main.TransferQueueItem(id=identity,source_id=identity,wave_id=identity,object_id=identity,size_bytes=1,
                available_at=AT+timedelta(seconds=available),state='PAUSED'))
        s.flush()
        # Sole pending-work proof: foreign source segment, zero bytes, open,
        # different wave, linked to an OWN queue. None can be filtered away.
        s.add(main.TransferLaneSegment(id=1,source_id=2,wave_id=2,queue_item_id=1,started_at=AT+timedelta(seconds=20),bytes_transferred=0))
        values=[dict(worker_target=0,autoscale_reason='retry also present'),
            dict(worker_target=4,autoscale_reason='x'*65536+'RETRY'),
            dict(worker_target=4,autoscale_reason='marginal',host_capacity_reason='gain'),
            dict(worker_target=4,autoscale_reason='re',host_capacity_reason='try',host_capacity_factor=0.),
            dict(worker_target=4,host_capacity_factor=.5),
            dict(worker_target=4,autoscale_reason='throttled but no pending item')]
        for n,value in enumerate(values):
            s.add(main.TransferDispatchBatch(id=10+n,source_id=1,wave_id=1,started_at=AT+timedelta(seconds=4*(n+1)),**value))
        s.add(main.TransferDispatchBatch(id=100,source_id=2,wave_id=2,started_at=AT,worker_target=0))
        s.commit()
    yield engine
    if request.param=='sqlite':engine.dispose()


@pytest.mark.parametrize('page_size',[1,2,7,100])
def test_exact_native_sql_full_source_foreign_links_full_reasons_and_page_boundaries(native_db,page_size):
    windows=[window(4*n,4*n+1) for n in range(7)]
    spans=[(idle.lane.times._time(w['start_at']),idle.lane.times._time(w['end_at'])) for w in windows]
    with Session(native_db) as s:
        expected=main._completion_lane_idle_breakdown(s,s.get(main.Source,1),spans)
        first=s.scalar(select(func.min(main.TransferQueueItem.available_at)).where(main.TransferQueueItem.source_id==1))
        state=idle.empty(binding(),first);last=None
        for offset in range(0,len(windows),page_size):
            rows=windows[offset:offset+page_size];probes=[]
            for right,_end in spans[offset:offset+len(rows)]:
                if last is not None:
                    pending=bool(s.scalar(select(func.count(main.TransferQueueItem.id)).join(main.TransferLaneSegment,
                        main.TransferLaneSegment.queue_item_id==main.TransferQueueItem.id).where(
                        main.TransferQueueItem.source_id==1,main.TransferQueueItem.available_at<=last,main.TransferLaneSegment.started_at>=right)))
                    decision=s.scalar(select(main.TransferDispatchBatch).where(main.TransferDispatchBatch.source_id==1,
                        main.TransferDispatchBatch.started_at>=right).order_by(main.TransferDispatchBatch.started_at,main.TransferDispatchBatch.id).limit(1)) if pending else None
                    packet=None
                    if decision is not None:
                        reasons=' '.join(filter(None,[decision.autoscale_reason,decision.host_capacity_reason,decision.reason])).lower()
                        packet=batch(start=(right-AT).total_seconds(),source_id=decision.source_id,wave_id=decision.wave_id,
                            started_at=decision.started_at,worker_target=decision.worker_target,host_capacity_factor=decision.host_capacity_factor,
                            completion_throttle_retry='throttl' in reasons or 'retry' in reasons,completion_marginal_gain='marginal gain' in reasons)
                    probes.append(dict(point=binding()['point'],left_at=last.isoformat(),right_at=right.isoformat(),
                        pending=pending,batch_id=decision.id if decision else None,batch=packet))
                last=_end
            state=json.loads(json.dumps(idle.advance(state,rows,probes)['checkpoint']))
    result=idle.result(idle.seal(state))
    assert result==expected==dict(initial_restore_wait_seconds=3,awaiting_restore_seconds=3,dispatch_or_lease_seconds=3,
        worker_unavailable_seconds=3,throttle_retry_seconds=3,capacity_limited_seconds=6,unknown_seconds=0)


def test_native_idle_checks_pending_by_existence_not_full_count(native_db):
    statements=[]
    def capture(_conn,_cursor,sql,_params,_context,_many):
        if 'join transfer_lane_segments' in sql.lower():statements.append(sql.lower())
    event.listen(native_db,'before_cursor_execute',capture)
    try:
        with Session(native_db) as session:
            spans=[(AT+timedelta(seconds=4*n),AT+timedelta(seconds=4*n+1)) for n in range(7)]
            result=main._completion_lane_idle_breakdown(session,session.get(main.Source,1),spans)
    finally:
        event.remove(native_db,'before_cursor_execute',capture)
    assert result['awaiting_restore_seconds']==3 and result['dispatch_or_lease_seconds']==3
    assert len(statements)==6 and all('limit' in sql and 'count(' not in sql for sql in statements)


def test_batched_timeline_idle_matches_native_and_bounds_round_trips(native_db):
    spans=[(AT+timedelta(seconds=4*n),AT+timedelta(seconds=4*n+1)) for n in range(70)]
    with Session(native_db) as session:
        source=session.get(main.Source,1)
        start=time.monotonic()
        expected=main._completion_lane_idle_breakdown(session,source,spans)
        original_ms=(time.monotonic()-start)*1000
        statements=[]
        def capture(_conn,_cursor,sql,_params,_context,_many):
            if 'join transfer_lane_segments' in sql.lower():statements.append(sql.lower())
        event.listen(native_db,'before_cursor_execute',capture)
        try:
            start=time.monotonic()
            actual=main._completion_lane_idle_breakdown(session,source,spans,batch_probes=True)
            batch_ms=(time.monotonic()-start)*1000
        finally:event.remove(native_db,'before_cursor_execute',capture)
    assert actual==expected
    assert len(statements)==3
    assert all('exists' in sql and 'count(' not in sql for sql in statements)
    print(f'IDLE_BATCH_LAB dialect={native_db.dialect.name} gaps=69 original_ms={original_ms:.2f} batch_ms={batch_ms:.2f}')


def test_batched_idle_preserves_empty_short_and_missing_batch_cases(native_db):
    with Session(native_db) as session:
        source=session.get(main.Source,1)
        session.execute(delete(main.TransferDispatchBatch))
        for spans in ([], [(AT,AT+timedelta(seconds=1))],
                [(AT,AT+timedelta(seconds=1)),(AT+timedelta(seconds=1.5),AT+timedelta(seconds=2))],
                [(AT+timedelta(seconds=16),AT+timedelta(seconds=17)),(AT+timedelta(seconds=20),AT+timedelta(seconds=21))]):
            assert main._completion_lane_idle_breakdown(session,source,spans,batch_probes=True)==main._completion_lane_idle_breakdown(session,source,spans)
        assert main._completion_lane_idle_breakdown(session,source,spans,batch_probes=True)['dispatch_or_lease_seconds']==3
        session.rollback()


def test_batched_idle_local_large_inventory_lab(native_db):
    if native_db.dialect.name!='postgresql':pytest.skip('PostgreSQL plan laboratory')
    count=2000
    with Session(native_db) as session:
        session.execute(main.ObjectRecord.__table__.insert(), [dict(id=1000+i,source_id=1,wave_id=1,
            object_key=f'lab-{i}',size_bytes=i+1,state='RESTORED') for i in range(count)])
        session.execute(main.TransferQueueItem.__table__.insert(), [dict(id=1000+i,source_id=1,wave_id=1,object_id=1000+i,
            size_bytes=i+1,available_at=AT+timedelta(seconds=i*2),state='READY') for i in range(count)])
        session.execute(main.TransferLaneSegment.__table__.insert(), [dict(id=1000+i,source_id=1,wave_id=1,queue_item_id=1000+i,
            started_at=AT+timedelta(seconds=i*2+1),bytes_transferred=i+1) for i in range(count)])
        session.commit()
    with native_db.begin() as connection:
        for table in ('objects','transfer_queue_items','transfer_lane_segments','transfer_dispatch_batches'):
            connection.exec_driver_sql(f'ANALYZE {table}')
    spans=[(AT+timedelta(seconds=4*n),AT+timedelta(seconds=4*n+1)) for n in range(70)]
    statements=[]
    def capture(_conn,_cursor,sql,params,_context,_many):
        if 'join transfer_lane_segments' in sql.lower():statements.append((sql,params))
    with Session(native_db) as session:
        source=session.get(main.Source,1)
        timings={False:[],True:[]};expected=None
        event.listen(native_db,'before_cursor_execute',capture)
        try:
            for turn in range(6):
                for grouped in ((False,True) if turn%2==0 else (True,False)):
                    before=time.monotonic();result=main._completion_lane_idle_breakdown(session,source,spans,batch_probes=grouped)
                    timings[grouped].append((time.monotonic()-before)*1000)
                    if expected is None:expected=result
                    else:assert result==expected
        finally:event.remove(native_db,'before_cursor_execute',capture)
        batched=[row for row in statements if 'exists' in row[0].lower()]
        assert len(batched)==18
        plan=session.connection().exec_driver_sql('EXPLAIN (FORMAT JSON) '+batched[0][0],batched[0][1]).scalar()
        assert plan and plan[0]['Plan']
    def nodes(item):
        yield (item['Node Type'],item.get('Relation Name'),item.get('Index Name'))
        for child in item.get('Plans',[]):yield from nodes(child)
    print(f'IDLE_BATCH_LARGE_LAB rows={count} gaps=69 individual_ms={timings[False]} batch_ms={timings[True]} '
          f'medians_ms={(statistics.median(timings[False]),statistics.median(timings[True]))} nodes={sorted(set(nodes(plan[0]["Plan"])),key=str)}')
