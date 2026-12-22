"""Automatic runtime/live scalars share a history admission and survive COW."""
import json
import time
from datetime import timedelta

import pytest
from sqlalchemy import event,select,update

from app import main,console_read_models as rm,console_flight_capacity_basis as basis
from test_console_flight_source_capacity import model as capacity_model
from test_console_source_series_inputs import (model as source_model,base_model,context_model,frame_model,
    receipt_model,pricing_postgres,root,mutate,payload,segment,AT)
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from test_console_flight_lane_builds import unit


@pytest.fixture
def model(capacity_model,monkeypatch):
    monkeypatch.setattr(rm,'now',lambda:AT)
    with root(capacity_model) as (c,s):
        basis.install(c);basis.live.install(c)
        c.execute(rm.ledger.delete().where(rm.ledger.c.entity_type=='objects'))
        basis.live.prepare(c,s)
        basis.live.advance(c,s,8)
        mutate(c,s,'sources',1,payload('sources',completion_estimate_json=json.dumps({'schema':3,'link_mbps':777})))
        mutate(c,s,'runtime_settings',1,payload('runtime_settings',max_throughput_mbps=25))
    return capacity_model


def live_packet(source=1,rate=10.,at=AT,state='TRANSFERRING',**extra):
    return dict(s=source,t=state,v=rate,detail_version=1,**({'last_progress_at':at.isoformat()} if at else {}),**extra)


def replace(engine,changes):
    with root(engine) as (c,s):
        for (kind,identity),value in changes.items():
            if kind!='objects':mutate(c,s,kind,identity,value)
            elif value is None:c.execute(rm.ledger.delete().where(rm.ledger.c.tenant_id==s['tenant_id'],rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id==identity))
            else:rm._upsert(c,rm.ledger,dict(tenant_id=s['tenant_id'],entity_type=kind,entity_id=identity,payload_json=rm.dumps(value)),
                ('tenant_id','entity_type','entity_id'),('payload_json',))
        basis.live.sync(c,s,changes)


def begin(engine):return unit(engine,lambda c,s:basis.begin(c,s,1))


def finish(engine,point,limit=8):
    phases=set()
    for _ in range(500):
        def step(c,s):
            job=basis._get(c,s,point);phases.add(job['phase'])
            if job['state']=='ABORTED':pytest.fail('Unexpected basis abort: '+str(job['error_code']))
            if job['state']=='DONE':return basis.result(c,s,point)
            used,done=basis.advance(c,s,limit)
            assert 1<=used<=limit and not done
        result=unit(engine,step)
        if result is not None:return result,phases
    pytest.fail('Frozen basis did not finish')


def native(monkeypatch,segments,live,configured):
    class Session:
        def execute(self,_q):return sorted([(i,r['queue_item_id'],r['started_at'],r['completed_at'],r['bytes_transferred'])
            for i,r in segments.items()],key=lambda r:(r[2],r[0]))
        def scalar(self,_q):return live
    monkeypatch.setattr(main,'utcnow',lambda:AT)
    return main.continuous_lane_capacity_profile(Session(),1,configured)


@pytest.mark.parametrize('limit',[1,8])
@pytest.mark.parametrize('configured,live_rate,kind',[(0,0,'empty'),(25,0,'empty'),(0,37,'empty'),(25,37,'empty'),
    (25,-3,'empty'),(25,37,'history'),(25,37,'shadow')])
def test_automatic_source_profile_matches_native_precedence_without_caller_scalars(model,monkeypatch,limit,configured,live_rate,kind):
    segments={} if kind=='empty' else {1:segment(1,0,4,5_000_000)}
    if kind=='shadow':segments[2]=segment(1,1,None,1)
    changes={('runtime_settings',1):payload('runtime_settings',max_throughput_mbps=configured),
        ('objects',1):live_packet(rate=live_rate)}
    changes.update({('transfer_lane_segments',i):payload('transfer_lane_segments',1,**r) for i,r in segments.items()})
    replace(model,changes);point=begin(model)
    with pytest.raises(rm.ProjectionUnavailable):unit(model,lambda c,s:basis.result(c,s,point))
    result,phases=finish(model,point,limit)
    assert result['profile']==native(monkeypatch,segments,live_rate,configured)
    assert result['basis']['configured_mbps']==configured and result['basis']['live_mbps']==max(0,live_rate)
    assert {'LIVE','HISTORY','CALIBRATION','DONE'}<=phases
    with model.connect() as c:
        assert c.scalar(select(basis.calibration.jobs.c.protocol))==2
        assert not c.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==basis.calibration.FAMILY)).first()


def test_cutoff_revision_wave_and_signed_rates_are_frozen_even_after_source_and_clock_changes(model,monkeypatch):
    replace(model,{('objects',1):live_packet(rate=10,at=AT-timedelta(seconds=120)),
        ('objects',2):live_packet(rate=999,at=AT-timedelta(seconds=120,microseconds=1)),
        ('objects',3):live_packet(rate=-3,c=False,w=None),('objects',4):live_packet(rate=10,at=AT+timedelta(seconds=1)),
        ('objects',5):live_packet(source=2,rate=999),('objects',6):live_packet(rate=0),('objects',7):live_packet(at=None)})
    point=begin(model)
    replace(model,{('objects',1):None,('objects',2):live_packet(rate=9999),('objects',3):live_packet(source=2,rate=9999),
        ('objects',5):live_packet(source=1,rate=9999),('objects',6):live_packet(rate=9999),('objects',100):live_packet(rate=9999),
        ('runtime_settings',1):payload('runtime_settings',max_throughput_mbps=5000)})
    monkeypatch.setattr(rm,'now',lambda:AT+timedelta(days=5))
    result,_=finish(model,point,1)
    assert result['basis']['configured_mbps']==25 and result['basis']['live_mbps']==17
    assert result['profile']==dict(samples=0,p25_mbps=17.,effective_mbps=17.,basis='ACTIVE_SNAPSHOT')
    with model.connect() as c:
        assert basis.lane.timestamp(c.scalar(select(basis.jobs.c.sampled_at)))==AT
        assert c.scalar(select(basis.jobs.c.seen))==3


def test_moved_first_images_cannot_skip_intermediate_live_rows_and_short_merge_is_paid(model):
    replace(model,{('objects',i):live_packet(rate=i,at=AT+timedelta(seconds=i)) for i in range(1,12)})
    point=begin(model)
    replace(model,{('objects',i):None for i in range(1,7)})
    assert unit(model,lambda c,s:basis.advance(c,s,8))==(8,False)
    result,_=finish(model,point)
    assert result['basis']['live_mbps']==66
    with model.connect() as c:assert c.scalar(select(basis.jobs.c.seen))==11


@pytest.mark.parametrize('limit',[1,8])
def test_shadowed_earlier_live_keys_cannot_jump_to_later_cow_images(model,limit):
    replace(model,{('objects',i):live_packet(rate=i,at=AT+timedelta(seconds=i)) for i in range(1,25)})
    point=begin(model)
    replace(model,{('objects',i):live_packet(rate=9999,at=AT-timedelta(seconds=100-i)) for i in range(17,25)})
    answer,_=finish(model,point,limit)
    assert answer['basis']['live_mbps']==sum(range(1,25))
    with model.connect() as c:assert c.scalar(select(basis.jobs.c.seen))==24


def test_late_attachment_and_missing_runtime_or_live_coverage_do_not_leave_a_point(model):
    with root(model) as (c,s):p=basis.capture.begin(c,s,1)
    with root(model) as (c,s):
        settings=basis.capture.contexts._read_live(c,s,'runtime_settings',[1])[1]
        with pytest.raises(ValueError):basis._enroll(c,s,p,settings)
        basis.capture.abort(c,s,p['generation'],ValueError('test cleanup'))
        c.execute(rm.ledger.delete().where(rm.ledger.c.entity_type=='runtime_settings'))
    with pytest.raises((ValueError,rm.ProjectionUnavailable)):begin(model)
    with model.connect() as c:assert not c.execute(select(basis.jobs)).first()


@pytest.mark.parametrize('damage',['coverage','own','foreign','unknown'])
def test_live_admission_requires_coverage_and_isolates_invalid_known_sources(model,damage):
    if damage=='coverage':
        with root(model) as (c,s):c.execute(update(basis.live.replays).values(done=False))
    else:
        replace(model,{('objects',1):live_packet(source={'own':1,'foreign':2,'unknown':None}[damage],rate='unknown')})
    if damage=='foreign':
        point=begin(model);result,_=finish(model,point)
        assert result['basis']['live_mbps']==0 and result['basis']['configured_mbps']==25
        return
    with model.connect() as c:
        before={t.name:list(c.execute(select(t))) for t in (basis.jobs,basis.capture.jobs,basis.capture.heads)}
    with pytest.raises(rm.ProjectionUnavailable):begin(model)
    with model.connect() as c:
        assert all(list(c.execute(select(t)))==before[t.name] for t in (basis.jobs,basis.capture.jobs,basis.capture.heads))


def test_cow_quota_aborts_only_owned_point_releases_head_and_keeps_ordinary_update(model,monkeypatch):
    replace(model,{('objects',1):live_packet(),('objects',2):live_packet()});point=begin(model)
    monkeypatch.setattr(basis,'MAX_ROWS',1)
    replace(model,{('objects',1):None,('objects',2):None})
    with model.connect() as c:
        assert c.scalar(select(basis.jobs.c.state))=='ABORTED'
        assert c.scalar(select(basis.jobs.c.error_code))=='BasisQuotaExceeded'
        assert not c.execute(select(basis.copies)).first()
        assert c.scalar(select(basis.capture.heads.c.capturing_generation)) is None
        assert c.scalar(select(basis.capture.jobs.c.state))=='ABORTED'
        assert not c.execute(select(basis.live.rows)).first()
    with pytest.raises(rm.ProjectionUnavailable):unit(model,lambda c,s:basis.result(c,s,point))


def test_page_quota_and_deadline_rollback_never_publish_partial_basis(model,monkeypatch):
    replace(model,{('objects',i):live_packet() for i in range(1,9)});point=begin(model)
    original=basis._store
    def late(c,*args):
        original(c,*args);c.info['console_projection_budget']=(c.get_transaction(),time.monotonic()-1)
    monkeypatch.setattr(basis,'_store',late)
    def caught(c,s):
        with pytest.raises(rm.ProjectionUnavailable):basis.advance(c,s,8)
        c.execute(update(rm.control).values(version=s['version']+1))
    unit(model,caught)
    with model.connect() as c:
        assert not c.execute(select(basis.copies)).first()
        r=c.execute(select(basis.jobs)).mappings().one()
        assert r['phase']=='LIVE' and r['state']=='BUILDING' and r['seen']==r['read_work']==0


def test_future_live_capture_cannot_silently_lose_first_image(model):
    replace(model,{('objects',1):live_packet(rate=12.)})
    point=begin(model)
    with root(model) as (c,s):
        c.execute(update(basis.jobs).where(basis.jobs.c.generation==point).values(protocol=99))
    with pytest.raises(rm.ProjectionUnavailable):
        replace(model,{('objects',1):live_packet(rate=42.)})
    with model.connect() as c:
        assert c.scalar(select(basis.live.rows.c.mbps).where(basis.live.rows.c.entity_id==1))==12.


def test_final_result_is_readonly_and_legacy_calibration_lane_never_adopts_managed_point(model):
    replace(model,{('objects',1):live_packet()});point=begin(model)
    while unit(model,lambda c,s:basis._get(c,s,point)['phase'])!='CALIBRATION':unit(model,lambda c,s:basis.advance(c,s,8))
    assert unit(model,lambda c,s:basis.calibration.advance(c,s,8))==(1,True)
    with pytest.raises(ValueError,match='another owner'):
        unit(model,lambda c,s:basis.calibration.advance_generation(c,s,point,8))
    expected,_=finish(model,point)
    def read(c,s):
        if c.dialect.name=='postgresql':c.exec_driver_sql('SET TRANSACTION READ ONLY')
        def guard(_c,_cursor,sql,*_args):
            sql=' '.join(sql.lower().split())
            assert sql.startswith('select ') and all(t not in sql for t in ('count(', 'sum(', 'group by'))
            assert all('from '+t+' ' not in sql for t in ('objects','console_read_contributions','console_flight_basis_images','console_flight_live_inputs'))
        event.listen(c,'before_cursor_execute',guard)
        try:assert basis.result(c,s,point)==expected
        finally:event.remove(c,'before_cursor_execute',guard)
    unit(model,read)


@pytest.mark.parametrize('kind',['rows','work'])
def test_page_quota_marks_only_its_owned_point_after_rollback(model,monkeypatch,kind):
    replace(model,{('objects',i):live_packet() for i in range(1,9)})
    point=begin(model);monkeypatch.setattr(basis,'MAX_ROWS' if kind=='rows' else 'MAX_WORK',1)
    assert unit(model,lambda c,s:basis.advance(c,s,8))==(1,False)
    with model.connect() as c:
        r=c.execute(select(basis.jobs)).mappings().one()
        assert r['state']=='ABORTED' and r['error_code']=='BasisQuotaExceeded'
        assert r['read_work']==r['seen']==r['copies_count']==0
        assert not c.execute(select(basis.copies)).first()
        assert c.scalar(select(basis.capture.heads.c.capturing_generation)) is None
    assert unit(model,lambda c,s:basis.advance(c,s,8))==(1,True)
    with pytest.raises(rm.ProjectionUnavailable):unit(model,lambda c,s:basis.result(c,s,point))


def test_retained_quota_and_concurrent_admission_preserve_the_existing_point_and_head(model,monkeypatch):
    point=begin(model)
    with pytest.raises(rm.ProjectionUnavailable):begin(model)
    finish(model,point)
    with model.connect() as c:before={t.name:list(c.execute(select(t))) for t in (basis.jobs,basis.capture.jobs,basis.capture.heads)}
    monkeypatch.setattr(basis,'MAX_RETAINED',1)
    with pytest.raises(basis.BasisQuotaExceeded):begin(model)
    with model.connect() as c:assert all(list(c.execute(select(t)))==before[t.name] for t in (basis.jobs,basis.capture.jobs,basis.capture.heads))


def test_old_throughput_retention_cannot_delete_a_coowned_calibration_point(model):
    from app import console_source_series_driver as driver,console_source_series_replay as replay
    point=begin(model);expected,_=finish(model,point)
    with root(model) as (c,s):
        driver.metadata.create_all(c);replay.metadata.create_all(c)
        driver._retire(c,s,point,1)
        row=c.execute(select(driver.retired)).mappings().one()
        assert driver._retired_page(c,s,row,1)==1
        assert c.scalar(select(driver.retired.c.error_code))=='POINT_REFERENCED'
        assert basis.capture._get(c,s,point)['state']=='SEALED'
        assert basis.result(c,s,point)==expected


@pytest.mark.parametrize('damage',[dict(protocol=99),dict(root_generation='b'*32),dict(after_id=1),dict(configured_mbps=-1)])
def test_corrupted_basis_is_never_repaired_or_published(model,damage):
    point=begin(model)
    with model.begin() as c:
        c.execute(update(basis.jobs).values(**damage));before=list(c.execute(select(basis.jobs)))
    with pytest.raises((ValueError,rm.ProjectionUnavailable)):unit(model,lambda c,s:basis.result(c,s,point))
    with model.connect() as c:assert list(c.execute(select(basis.jobs)))==before


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
@pytest.mark.parametrize('durable',[False,True])
def test_real_root_drives_the_whole_source_profile_with_native_reference_and_no_new_service(request,backend,monkeypatch,durable):
    engine,factory,_project,source=request.getfixturevalue(backend)
    monkeypatch.setattr(rm,'now',lambda:AT);monkeypatch.setattr(main,'utcnow',lambda:AT)
    with factory() as s:
        settings=main.runtime_settings(s);settings.max_throughput_mbps=25
        wave=main.Wave(source_id=source,name='automatic-basis',planner_mode='DYNAMIC',status='RESTORED',max_bytes=100,restore_days=3,restore_tier='BULK')
        s.add(wave);s.flush()
        moving=main.ObjectRecord(source_id=source,wave_id=wave.id,object_key='basis-live',size_bytes=10,state='TRANSFERRING',
            transfer_rate_mbps=20,transfer_progress_at=AT,is_current_revision=False)
        negative=main.ObjectRecord(source_id=source,object_key='basis-negative',size_bytes=10,state='TRANSFERRING',transfer_rate_mbps=-3,transfer_progress_at=AT)
        s.add_all([moving,negative]);s.flush();moving_id=moving.id
        segment_id=None
        if durable:
            q=main.TransferQueueItem(source_id=source,wave_id=wave.id,object_id=moving.id,size_bytes=10,state='READY')
            s.add(q);s.flush()
            row=main.TransferLaneSegment(source_id=source,wave_id=wave.id,queue_item_id=q.id,started_at=AT-timedelta(seconds=10),
                completed_at=AT-timedelta(seconds=5),bytes_transferred=10_000_000)
            s.add(row);s.flush();segment_id=row.id
        s.commit()
    settle(engine)
    with factory() as s:expected=main.continuous_lane_capacity_profile(s,source,25)
    point=unit(engine,lambda c,s:basis.begin(c,s,source))
    with factory() as s:
        s.get(main.ObjectRecord,moving_id).transfer_rate_mbps=999
        main.runtime_settings(s).max_throughput_mbps=5000
        if segment_id:s.get(main.TransferLaneSegment,segment_id).bytes_transferred=1
        s.commit()
    for _ in range(250):
        rm.consume(engine,batch_size=32)
        with engine.connect() as c:
            r=c.execute(select(basis.jobs).where(basis.jobs.c.generation==point)).mappings().one()
            assert r['state']!='ABORTED',dict(r)
            if r['state']=='DONE':break
    else:pytest.fail('Root did not finish its automatic source profile')
    result=unit(engine,lambda c,s:basis.result(c,s,point))
    assert result['profile']==expected
    assert result['basis']['configured_mbps']==25 and result['basis']['live_mbps']==17
    with engine.connect() as c:assert rm.state(c)['consecutive_failures']==0
