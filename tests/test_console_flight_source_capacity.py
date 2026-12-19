"""Source calibration keeps native winner ordering, frozen EOF and Root budget."""
from copy import deepcopy
from datetime import timedelta
import json

import pytest
from sqlalchemy import delete,event,select,text,update

from app import main,console_read_models as rm,console_flight_source_capacity as capacity
from test_console_source_series_inputs import (model as source_model,base_model,context_model,frame_model,
    receipt_model,pricing_postgres,root,seed,seal,segment,mutate,payload,AT)
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from test_console_flight_lane_builds import unit


@pytest.fixture
def model(source_model):
    with root(source_model) as (c,current):capacity.install(c)
    return source_model


def basis(c,current,generation,configured=0,live=0):
    header=capacity.capture._get(c,current,generation)
    return dict(tenant=current['tenant_id'],root_generation=current['generation'],point=generation,
        version=header['source_version'],source_id=header['source_id'],configured_mbps=configured,live_mbps=live)


def admit(engine,segments,measurements=None,*,configured=0,live=0,seal_first=True):
    generation=seed(engine,segments,measurements or {},limit=configured,frozen={'schema':3,'link_mbps':999999})
    if seal_first:seal(engine,generation)
    with root(engine) as (c,current):capacity.begin(c,current,generation,basis(c,current,generation,configured,live))
    return generation


def admit_from_capture(engine,segments,measurements=None,*,configured=0,frozen=None):
    generation=seed(engine,segments,measurements or {},limit=configured,frozen=frozen)
    seal(engine,generation)
    with root(engine) as (c,current):capacity.begin_from_capture(c,current,generation)
    return generation


def drive(engine,generation,limit=1,target='DONE'):
    for _ in range(300):
        with root(engine) as (c,current):
            job=capacity._get(c,current,generation)
            if job['phase']==target:return job
            used,done=capacity.advance(c,current,limit)
            assert 1<=used<=limit and done is False
    raise AssertionError('Source capacity did not make finite bounded progress')


def result(engine,generation):
    with root(engine) as (c,current):return capacity.result(c,current,generation)


def original(monkeypatch,segments,configured=0,live=0):
    class Session:
        def execute(self,_query):
            return sorted([(i,s['queue_item_id'],s['started_at'],s['completed_at'],s['bytes_transferred'])
                for i,s in segments.items() if s.get('source_id',1)==1],key=lambda s:(s[2],s[0]))
        def scalar(self,_query):return live
    monkeypatch.setattr(main,'utcnow',lambda:AT+timedelta(days=1))
    return main.continuous_lane_capacity_profile(Session(),1,configured)


@pytest.mark.parametrize('limit',[1,2,8])
def test_all_source_latest_positive_open_and_invalid_segments_shadow_old_closed_before_union(model,monkeypatch,limit):
    segments={1:segment(1,0,4,2**60+3),2:segment(1,1,5,123),
        3:segment(1,2,None,100),4:segment(2,3,8,5_000_000),
        5:segment(3,5,10,5_000_000),6:segment(4,10,11,1_000_000),
        7:segment(4,11,10,100),8:segment(5,9,9,100),9:segment(6,20,21,0),
        10:segment(7,20,21,2**60+3),11:segment(8,100,110,2**60+3,source_id=2),
        12:segment(9,21,21.000001,17),13:segment(10,0,1,100,wave_id=None),14:segment(10,0,2,200,wave_id=None)}
    generation=admit(model,segments)
    with pytest.raises(rm.ProjectionUnavailable):result(model,generation)
    drive(model,generation,limit=limit)
    assert result(model,generation)['profile']==original(monkeypatch,segments)
    # Earlier enormous closed segment q1 and q4's closed interval must NOT win.
    assert result(model,generation)['profile']['samples']==1


@pytest.mark.parametrize('configured,live,mode',[(0,0,'empty'),(500,0,'empty'),(0,3000,'empty'),
    (500,3000,'empty'),(0,3000,'shadow'),(500,3000,'shadow'),(500,3000,'closed'),(0,3000,'closed')])
def test_exact_source_profile_preserves_history_live_configured_and_uncapped_precedence(model,monkeypatch,configured,live,mode):
    segments={} if mode=='empty' else {1:segment(1,0,1,1_000_000_000)}
    if mode=='shadow':segments[2]=segment(1,1,None,1)
    generation=admit(model,segments,configured=configured,live=live);drive(model,generation,limit=8)
    assert result(model,generation)['profile']==original(monkeypatch,segments,configured,live)


def test_capture_basis_uses_frozen_limit_and_latest_positive_measurement_by_time_then_id(model):
    measurements={
        1:dict(observed_at=AT+timedelta(seconds=30),aggregate_mbps=700.,active_workers=2),
        2:dict(observed_at=AT+timedelta(seconds=10),aggregate_mbps=900.,active_workers=3),
        3:dict(observed_at=AT+timedelta(seconds=30),aggregate_mbps=750.,active_workers=2),
        4:dict(observed_at=AT+timedelta(seconds=40),aggregate_mbps=0.,active_workers=0),
        1000:dict(observed_at=AT+timedelta(seconds=50),aggregate_mbps=9999.,active_workers=9,source_id=2),
    }
    generation=admit_from_capture(model,{},measurements,configured=1500,
        frozen={'schema':3,'link_mbps':500})
    drive(model,generation,limit=1)
    answer=result(model,generation)
    assert answer['profile']==dict(samples=0,p25_mbps=750.,effective_mbps=500.,basis='ACTIVE_SNAPSHOT')
    with root(model) as (c,current):
        job=capacity._get(c,current,generation)
        assert job['data']['configured']==500
        assert job['data']['basis_mode']=='CAPTURE'
        assert job['data']['live_order']==[(AT+timedelta(seconds=30)).isoformat(),3]


def test_durable_history_precedes_capture_derived_live_measurement(model):
    generation=admit_from_capture(model,{1:segment(1,0,10,1_000_000_000)},
        {1:dict(observed_at=AT,aggregate_mbps=3.,active_workers=1)},configured=5000)
    drive(model,generation,limit=1)
    assert result(model,generation)['profile']==dict(
        samples=1,p25_mbps=800.,effective_mbps=800.,basis='DURABLE_LANE_HISTORY')


def test_legacy_explicit_checkpoint_remains_resumable_without_becoming_capture_derived(model):
    generation=admit(model,{},
        {1:dict(observed_at=AT,aggregate_mbps=999.,active_workers=1)},configured=500,live=17)
    with root(model) as (c,current):
        raw=json.loads(capacity._get(c,current,generation)['control_json'])
        raw.pop('basis_mode');raw.pop('live_order')
        c.execute(update(capacity.jobs).where(capacity.jobs.c.generation==generation)
            .values(control_json=rm.dumps(raw)))
        legacy=capacity._get(c,current,generation)
        assert legacy['data']['basis_mode']=='EXPLICIT' and legacy['data']['live']==17
    drive(model,generation,limit=1)
    assert result(model,generation)['profile']==dict(
        samples=0,p25_mbps=17.,effective_mbps=17.,basis='ACTIVE_SNAPSHOT')


def test_private_capture_admission_has_no_generic_job_and_advances_exact_generation(model):
    first=seed(model,{1:segment()},{});seal(model,first)
    second=seed(model,{2:segment(2,10,20)},{});seal(model,second)
    with root(model) as (c,current):
        capacity.begin_from_capture(c,current,first,_enqueue=False)
        capacity.begin_from_capture(c,current,second,_enqueue=False)
        assert c.execute(select(rm.facts.panel_jobs).where(
            rm.facts.panel_jobs.c.family==capacity.FAMILY)).first() is None
        before=capacity._get(c,current,first)['control_json']
        second_before=capacity._get(c,current,second)['control_json']
        used,done=capacity.advance_generation(c,current,second,1)
        assert used==1 and done is False
        assert capacity._get(c,current,first)['control_json']==before
        assert capacity._get(c,current,second)['control_json']!=second_before


def test_fixed_history_and_explicit_live_basis_survive_corrections_deletes_and_late_ids(model,monkeypatch):
    segments={1:segment(1,0,10),2:segment(2,20,25),1000:segment(3,40,50,source_id=2)}
    generation=seed(model,segments,{})
    with root(model) as (c,current):
        frozen=basis(c,current,generation,0,19)
        mutate(c,current,'transfer_lane_segments',1,None)
        mutate(c,current,'transfer_lane_segments',2,payload('transfer_lane_segments',1,**segment(2,20,None)))
        mutate(c,current,'transfer_lane_segments',7,payload('transfer_lane_segments',1,**segment(7,0,1000,2**60)))
    seal(model,generation)
    with root(model) as (c,current):capacity.begin(c,current,generation,frozen)
    drive(model,generation)
    assert result(model,generation)['profile']==original(monkeypatch,segments,0,19)


def test_unsealed_inputs_missing_or_foreign_basis_cannot_admit_or_reset_a_job(model):
    generation=seed(model,{1:segment()}, {})
    with root(model) as (c,current):
        valid=basis(c,current,generation)
        with pytest.raises(rm.ProjectionUnavailable):capacity.begin(c,current,generation,valid)
        assert c.execute(select(capacity.jobs)).first() is None
    seal(model,generation)
    with root(model) as (c,current):
        for field,value in [('tenant','foreign'),('root_generation','b'*32),('point','b'*32),('source_id',True),('version',999)]:
            with pytest.raises(ValueError):capacity.begin(c,current,generation,dict(valid,**{field:value}))
        for field in ('configured_mbps','live_mbps'):
            bad=dict(valid);bad.pop(field)
            with pytest.raises(ValueError):capacity.begin(c,current,generation,bad)
        capacity.begin(c,current,generation,valid)
        before=deepcopy(capacity._get(c,current,generation))
        with pytest.raises(ValueError):capacity.begin(c,current,generation,dict(valid,live_mbps=17))
        assert capacity._get(c,current,generation)==before


@pytest.mark.parametrize('damage',['delete','correct'])
def test_dense_certificate_rejects_a_lost_or_modified_frozen_input_at_eof(model,damage):
    generation=admit(model,{1:segment(),2:segment(2,10,20)})
    with root(model) as (c,current):
        key=(capacity.capture.rows.c.generation==generation,capacity.capture.rows.c.entity_type=='transfer_lane_segments')
        if damage=='delete':c.execute(delete(capacity.capture.rows).where(*key,capacity.capture.rows.c.entity_id==1))
        else:
            raw=c.scalar(select(capacity.capture.rows.c.payload_json).where(*key,capacity.capture.rows.c.entity_id==1))
            changed=json.loads(raw);changed['completion_input']['bytes_transferred']=123
            c.execute(update(capacity.capture.rows).where(*key,capacity.capture.rows.c.entity_id==1).values(payload_json=rm.dumps(changed)))
    with pytest.raises(rm.ProjectionUnavailable):drive(model,generation)
    with pytest.raises(rm.ProjectionUnavailable):result(model,generation)


def test_input_and_union_writes_rollback_with_the_phase_cursor(model,monkeypatch):
    generation=admit(model,{1:segment(),2:segment(2,10,20)})
    with root(model) as (c,current):before=capacity._get(c,current,generation)
    save=capacity._save
    def fail(*_args,**_kwargs):raise RuntimeError('response lost after output')
    monkeypatch.setattr(capacity,'_save',fail)
    with root(model) as (c,current):
        with pytest.raises(RuntimeError):capacity.advance(c,current,1)
        assert capacity._get(c,current,generation)==before
        assert c.execute(select(capacity.winners)).first() is None
    monkeypatch.setattr(capacity,'_save',save);drive(model,generation,target='UNION')
    with root(model) as (c,current):before=capacity._get(c,current,generation)
    monkeypatch.setattr(capacity,'_save',fail)
    with root(model) as (c,current):
        with pytest.raises(RuntimeError):capacity.advance(c,current,1)
        assert capacity._get(c,current,generation)==before
    monkeypatch.setattr(capacity,'_save',save);drive(model,generation)
    assert result(model,generation)['profile']['samples']==1


def test_suspension_and_damaged_winner_cannot_certify_partial_capacity(model):
    generation=admit(model,{1:segment(),2:segment(2,10,20)})
    drive(model,generation,target='UNION')
    with root(model) as (c,current):
        before=capacity._get(c,current,generation)
        c.execute(update(rm.control).values(state='SUSPENDED'))
    with root(model) as (c,current):
        with pytest.raises(rm.ProjectionUnavailable):capacity.advance(c,current,1)
        assert c.scalar(select(capacity.jobs.c.control_json))==before['control_json']
        c.execute(update(rm.control).values(state='SHADOW'))
    with root(model) as (c,current):c.execute(update(capacity.winners).where(capacity.winners.c.queue_id==1).values(valid=False))
    with pytest.raises(rm.ProjectionUnavailable):drive(model,generation)
    with pytest.raises(rm.ProjectionUnavailable):result(model,generation)


def test_projection_never_reads_originals_ledger_or_throughput_output_and_deadline_rolls_back(model,monkeypatch):
    generation=admit(model,{1:segment(),2:segment(2,10,20)})
    with root(model) as (c,current):before=capacity._get(c,current,generation)['control_json']
    save=capacity._save
    def expired(c,*args,**kwargs):
        save(c,*args,**kwargs)
        c.info['console_projection_budget']=(c.get_transaction(),0)
    monkeypatch.setattr(capacity,'_save',expired)
    with pytest.raises(rm.ProjectionUnavailable):
        with root(model) as (c,current):capacity.advance(c,current,1)
    monkeypatch.setattr(capacity,'_save',save)
    with root(model) as (c,current):
        assert capacity._get(c,current,generation)['control_json']==before
        assert c.execute(select(capacity.winners)).first() is None
    def guard(_c,_cursor,sql,*_args):
        sql=' '.join(sql.lower().split())
        assert not any('from '+t+' ' in sql or 'join '+t+' ' in sql for t in (
            'objects','transfer_queue_items','transfer_lane_segments','transfer_lane_measurements',
            'runtime_lane_measurements','console_read_contributions','console_source_series_intervals'))
    event.listen(model,'before_cursor_execute',guard)
    try:drive(model,generation);assert result(model,generation)['profile']['samples']==1
    finally:event.remove(model,'before_cursor_execute',guard)


def test_result_only_reads_its_fixed_header_and_gc_preserves_active_data(model):
    from app import console_generation_cleanup as gc
    generation=admit(model,{1:segment(),2:segment(2,10,20)});drive(model,generation)
    expected=result(model,generation)
    for table in capacity.metadata.sorted_tables:
        with root(model) as (c,current):
            c.execute(table.insert(),[dict(r,tenant_id='retired') for r in c.execute(select(table)).mappings()])
        cursor=[]
        for _ in range(10):
            with root(model) as (c,current):page,cursor=gc._page(c,gc._table(table.name),'retired',cursor,1)
            if not page:break
        else:raise AssertionError('Capacity GC did not reach EOF')
    with root(model) as (c,current):c.execute(delete(capacity.capture.rows));c.execute(delete(capacity.capture.jobs))
    with root(model) as (c,current):
        if c.dialect.name=='postgresql':c.exec_driver_sql('SET TRANSACTION READ ONLY')
        def guard(_c,_cursor,sql,*_args):
            sql=' '.join(sql.lower().split())
            assert sql.startswith('select ') and not any(t in sql for t in ('count(', 'sum(', 'group by'))
            assert 'from console_flight_source_capacity' in sql or 'from console_read_control' in sql
        event.listen(c,'before_cursor_execute',guard)
        try:assert capacity.result(c,current,generation)==expected
        finally:event.remove(c,'before_cursor_execute',guard)


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_normal_root_drives_calibration_with_concurrent_history_changes_and_no_new_service(request,backend,monkeypatch):
    engine,factory,_project,source=request.getfixturevalue(backend)
    with factory() as session:
        wave=main.Wave(source_id=source,name='calibration',planner_mode='DYNAMIC',status='RESTORED',
            max_bytes=100,restore_days=3,restore_tier='BULK')
        session.add(wave);session.flush();queues=[]
        for n in range(3):
            obj=main.ObjectRecord(source_id=source,wave_id=wave.id,object_key='capacity-'+str(n),size_bytes=1,state='RESTORED')
            session.add(obj);session.flush()
            queued=main.TransferQueueItem(source_id=source,wave_id=wave.id,object_id=obj.id,size_bytes=1,state='READY')
            session.add(queued);session.flush();queues.append(queued.id)
        segments=[]
        for identity,(queue,start,end,size) in enumerate(((0,0,10,1000000),(0,1,None,1),(1,0,3,3000000),(2,2,4,1000000)),1):
            row=main.TransferLaneSegment(source_id=source,wave_id=wave.id,queue_item_id=queues[queue],
                started_at=AT+timedelta(seconds=start),completed_at=AT+timedelta(seconds=end) if end is not None else None,bytes_transferred=size)
            session.add(row);session.flush();segments.append(row.id)
        session.commit()
    settle(engine)
    with factory() as session:
        configured=main.runtime_settings(session).max_throughput_mbps
        expected=main.continuous_lane_capacity_profile(session,source,configured)
    context=unit(engine,lambda c,s:capacity.capture.begin(c,s,source))
    frozen=dict(tenant=context['tenant_id'],root_generation=context['root_generation'],version=context['source_version'],
        source_id=source,point=context['generation'],configured_mbps=configured,live_mbps=0)
    with factory() as session:
        session.get(main.TransferLaneSegment,segments[-1]).bytes_transferred=999999999
        session.delete(session.get(main.TransferLaneSegment,segments[1]));session.commit()
    settle(engine)
    for _ in range(100):
        def capture_unit(c,s):
            header=capacity.capture._get(c,s,context['generation'])
            if header['state']=='SEALED':return True
            capacity.capture.advance(c,s,context['generation'],limit=8)
            return False
        if unit(engine,capture_unit):break
    else:raise AssertionError('Real Root capture did not seal')
    unit(engine,lambda c,s:capacity.begin(c,s,context['generation'],frozen))
    settle(engine)
    answer=unit(engine,lambda c,s:capacity.result(c,s,context['generation']))
    assert answer['profile']==expected
    with engine.connect() as c:
        assert c.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==capacity.FAMILY)).first() is None
