"""Real Root hierarchy keeps native precedence and a co-admitted clock."""
import time
import json
from datetime import timedelta

import pytest
from sqlalchemy import event,select,update

from app import main,console_read_models as rm,console_flight_capacity_hierarchy as h
from app import console_flight_retention as retention
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_builds import unit
from test_console_flight_lane_inputs import AT


@pytest.fixture(params=['fixture','pipeline_postgres'])
def model(request,monkeypatch):
    engine,factory,project,source=request.getfixturevalue(request.param)
    clock=[AT];monkeypatch.setattr(rm,'now',lambda:clock[0]);monkeypatch.setattr(main,'utcnow',lambda:clock[0])
    return engine,factory,project,source,clock


def seed(model,kind='configured',configured=25):
    engine,factory,_project,source,clock=model
    with factory() as s:
        main.runtime_settings(s).max_throughput_mbps=configured
        if kind=='no-project':s.get(main.Source,source).migration_project_id=None
        if kind=='ignored-source-link':s.get(main.Source,source).completion_estimate_json=json.dumps({'schema':3,'link_mbps':'not-a-runtime-limit'})
        if kind=='runtime':
            s.add_all([main.RuntimeLaneMeasurement(observed_at=AT,aggregate_mbps=n) for n in (10.,30.,70.)])
        if kind in ('runtime','project'):
            s.add(main.TransferLaneMeasurement(source_id=source,observed_at=AT,aggregate_mbps=99.))
        if kind=='durable':
            wave=main.Wave(source_id=source,name='hierarchy-history',planner_mode='DYNAMIC',status='RESTORED',
                max_bytes=100,restore_days=3,restore_tier='BULK')
            s.add(wave);s.flush()
            obj=main.ObjectRecord(source_id=source,wave_id=wave.id,object_key='hierarchy-history',size_bytes=10,state='TRANSFERRED')
            s.add(obj);s.flush()
            queue=main.TransferQueueItem(source_id=source,wave_id=wave.id,object_id=obj.id,size_bytes=10,state='TRANSFERRED')
            s.add(queue);s.flush()
            s.add(main.TransferLaneSegment(source_id=source,wave_id=wave.id,queue_item_id=queue.id,started_at=AT-timedelta(seconds=10),
                completed_at=AT-timedelta(seconds=5),bytes_transferred=10_000_000))
        if kind=='live':
            s.add(main.ObjectRecord(source_id=source,object_key='hierarchy-live',size_bytes=10,state='TRANSFERRING',
                transfer_rate_mbps=17,transfer_progress_at=AT,is_current_revision=False))
        s.commit()
    settle(engine)
    with factory() as s:expected=main.hierarchical_lane_capacity_profile(s,source,configured)
    return expected


def drive(model,point):
    engine,_factory,_project,_source,clock=model
    for _ in range(250):
        clock[0]+=timedelta(seconds=1)
        rm.consume(engine,batch_size=32)
        with engine.connect() as c:
            row=c.execute(select(h.jobs).where(h.jobs.c.generation==point)).mappings().one()
            assert row['state']!='ABORTED',dict(row)
            if row['state']=='DONE':return unit(engine,lambda c,s:h.result(c,s,point))
    pytest.fail('Root hierarchy did not finish')


@pytest.mark.parametrize('kind,configured', [('runtime',25),('project',25),('durable',25),('live',25),('configured',25),('configured',0),('no-project',25),('ignored-source-link',25)])
def test_actual_root_hierarchy_matches_native_without_caller_rates_or_project(model,kind,configured):
    expected=seed(model,kind,configured);engine,_factory,_project,source,_clock=model
    point=unit(engine,lambda c,s:h.begin(c,s,source,[]))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:h.result(c,s,point))
    answer=drive(model,point)
    assert answer['profile']==expected
    with engine.connect() as c:assert rm.state(c)['consecutive_failures']==0


@pytest.mark.parametrize('kind',['runtime','project'])
def test_proven_higher_tier_does_not_require_unavailable_live_fallback(model,kind):
    expected=seed(model,kind);engine,_factory,_project,source,_clock=model
    with engine.begin() as c:c.execute(update(h.source.live.replays).values(done=False))
    point=unit(engine,lambda c,s:h.begin(c,s,source,[]))
    answer=drive(model,point)
    assert answer['profile']==expected
    with engine.connect() as c:
        row=c.execute(select(h.jobs)).mappings().one()
        assert row['source_generation'] is None
        assert bool(row['source_error'])==(kind=='project')


def test_unknown_runtime_is_not_zero_and_missing_needed_fallback_never_becomes_configured(model):
    seed(model);engine,_factory,_project,source,clock=model
    with engine.begin() as c:c.execute(update(h.capacity.inputs.replays).where(
        h.capacity.inputs.replays.c.entity_type==h.capacity.inputs.RUNTIME).values(done=False))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:h.begin(c,s,source,[]))
    with engine.connect() as c:assert not c.execute(select(h.jobs)).first() and not c.execute(select(h.capacity.lane.jobs)).first()
    with engine.begin() as c:
        c.execute(update(h.capacity.inputs.replays).where(h.capacity.inputs.replays.c.entity_type==h.capacity.inputs.RUNTIME).values(done=True))
        c.execute(update(h.source.live.replays).values(done=False))
    point=unit(engine,lambda c,s:h.begin(c,s,source,[]))
    for _ in range(200):
        clock[0]+=timedelta(seconds=1);rm.consume(engine,batch_size=32)
        with engine.connect() as c:
            row=c.execute(select(h.jobs)).mappings().one()
            if row['state']=='ABORTED':break
    else:pytest.fail('Hierarchy failed to terminate unavailable fallback')
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:h.result(c,s,point))
    assert row['profile_json']=='null' and row['profile_sha256'] is None


def test_hierarchy_freezes_settings_membership_and_absent_runtime_before_later_mutations(model):
    expected=seed(model,'project');engine,factory,_project,source,_clock=model
    point=unit(engine,lambda c,s:h.begin(c,s,source,[]))
    with factory() as s:
        new=main.MigrationProject(name='later hierarchy project');s.add(new);s.flush()
        s.get(main.Source,source).migration_project_id=new.id
        main.runtime_settings(s).max_throughput_mbps=5000
        s.add(main.RuntimeLaneMeasurement(observed_at=AT,aggregate_mbps=9999))
        for r in s.scalars(select(main.TransferLaneMeasurement)):s.delete(r)
        s.commit()
    assert drive(model,point)['profile']==expected


def test_coadmission_shares_clock_even_when_now_changes_and_late_attachment_is_refused(model,monkeypatch):
    seed(model);engine,_factory,_project,source,_clock=model;calls=[0]
    def progressing():calls[0]+=1;return AT+timedelta(microseconds=calls[0])
    monkeypatch.setattr(rm,'now',progressing)
    point=unit(engine,lambda c,s:h.begin(c,s,source,[]))
    def check(c,s):
        row=h._get(c,s,point);child=h.source._get(c,s,row['source_generation'])
        assert h.capacity.lane.timestamp(row['sampled_at'])==h.capacity.lane.timestamp(child['sampled_at'])
        with pytest.raises(ValueError):h.source.begin(c,s,source,lane_generation=point)
    unit(engine,check)


def test_result_is_bounded_readonly_and_individual_collectors_cannot_split_hierarchy(model):
    expected=seed(model,'live');engine,_factory,_project,source,_clock=model
    point=unit(engine,lambda c,s:h.begin(c,s,source,[]));drive(model,point)
    def read(c,s):
        if c.dialect.name=='postgresql':c.exec_driver_sql('SET TRANSACTION READ ONLY')
        def guard(_c,_cursor,sql,*_args):
            sql=' '.join(sql.lower().split())
            assert sql.startswith('select') and not any(k in sql for k in ('count(', 'sum(', 'group by'))
            assert any('from '+t in sql for t in ('console_flight_capacity_hierarchies','console_read_control','console_flight_points_retired'))
        event.listen(c,'before_cursor_execute',guard)
        try:assert h.result(c,s,point)['profile']==expected
        finally:event.remove(c,'before_cursor_execute',guard)
    unit(engine,read)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:retention.retire(c,s,point))
    with engine.connect() as c:child=c.scalar(select(h.jobs.c.source_generation))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:retention.retire(c,s,child))


def test_late_admission_failure_rolls_back_all_companions_and_intents(model,monkeypatch):
    seed(model);engine,_factory,_project,source,_clock=model
    original=h._get
    def late(c,*args):
        result=original(c,*args);c.info['console_projection_budget']=(c.get_transaction(),time.monotonic()-1)
        return result
    monkeypatch.setattr(h,'_get',late)
    def caught(c,s):
        with pytest.raises(rm.ProjectionUnavailable):h.begin(c,s,source,[])
        c.execute(update(rm.control).values(version=s['version']+1))
    unit(engine,caught)
    with engine.connect() as c:
        for table in (h.jobs,h.capacity.jobs,h.capacity.lane.jobs,h.source.jobs,h.source.capture.jobs):
            assert not c.execute(select(table)).first()


def test_future_or_corrupted_headers_profiles_and_bindings_are_never_repaired_or_served(model):
    seed(model,'live');engine,_factory,_project,source,_clock=model
    point=unit(engine,lambda c,s:h.begin(c,s,source,[]));expected=drive(model,point)
    with engine.connect() as c:original=dict(c.execute(select(h.jobs)).mappings().one())
    for damage in (dict(protocol=99),dict(root_generation='f'*32),dict(source_version=2**62),
            dict(project_id=999),dict(source_id=999),dict(profile_json='x'*(h.MAX_PROFILE+1)),dict(profile_sha256='f'*64)):
        with engine.begin() as c:c.execute(update(h.jobs).values(**damage))
        with engine.connect() as c:before=list(c.execute(select(h.jobs)))
        with pytest.raises((ValueError,rm.ProjectionUnavailable)):unit(engine,lambda c,s:h.result(c,s,point))
        with engine.connect() as c:assert list(c.execute(select(h.jobs)))==before
        with engine.begin() as c:c.execute(update(h.jobs).values(**original))
    assert unit(engine,lambda c,s:h.result(c,s,point))==expected


def test_selected_wave_cohort_is_admitted_atomically_and_cannot_include_another_source(model):
    expected=seed(model,'runtime');engine,factory,project,source,_clock=model
    with factory() as s:
        other=main.Source(name='foreign-hierarchy-source',s3_bucket='foreign-hierarchy-source',destination_bucket='foreign-hierarchy-destination',
            aws_region='us-east-1',migration_project_id=project)
        s.add(other);s.flush()
        own=main.Wave(source_id=source,name='own hierarchy wave',planner_mode='DYNAMIC',status='RESTORING',
            max_bytes=100,restore_days=3,restore_tier='BULK')
        foreign=main.Wave(source_id=other.id,name='foreign hierarchy wave',planner_mode='DYNAMIC',status='RESTORING',
            max_bytes=100,restore_days=3,restore_tier='BULK')
        s.add_all([own,foreign]);s.commit();own_id,foreign_id=own.id,foreign.id
    settle(engine)
    with pytest.raises(ValueError):unit(engine,lambda c,s:h.begin(c,s,source,[foreign_id]))
    with engine.connect() as c:
        for table in (h.jobs,h.capacity.jobs,h.capacity.lane.jobs):assert not c.execute(select(table)).first()
    point=unit(engine,lambda c,s:h.begin(c,s,source,[own_id]))
    assert drive(model,point)['profile']==expected
    with engine.connect() as c:
        raw=c.scalar(select(h.capacity.lane.jobs.c.cohort_json).where(h.capacity.lane.jobs.c.generation==point))
    assert [(w['id'],w['source_id']) for w in json.loads(raw)]==[(own_id,source)]


@pytest.mark.parametrize('damage',[
    dict(samples=True),dict(samples=0),dict(samples=361),dict(p25_mbps=float('inf')),dict(p25_mbps=-1),
    dict(effective_mbps=26),dict(effective_mbps=0),dict(scope='CONFIGURED'),dict(basis='UNKNOWN'),
])
def test_profile_contract_never_accepts_unknown_scope_rate_count_or_arithmetic(damage):
    profile=dict(samples=3,p25_mbps=30.,effective_mbps=25.,basis='RUNTIME_LANE_MEASUREMENTS',scope='RUNTIME')
    assert h._profile(profile,25)==profile
    with pytest.raises(ValueError):h._profile(dict(profile,**damage),25)


@pytest.mark.parametrize('configured,wrong',[(0,'CONFIGURED_LIMIT'),(25,'UNCAPPED_COLD_START_ESTIMATE')])
def test_cold_start_label_is_part_of_the_native_contract(configured,wrong):
    from app.throughput import planning_mbps
    profile=dict(samples=0,p25_mbps=0.,effective_mbps=planning_mbps(configured),basis=wrong,scope='CONFIGURED')
    with pytest.raises(ValueError):h._profile(profile,configured)
