"""Actual release units keep quotas and release each source's real fence."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier
from types import SimpleNamespace
import pytest
from sqlalchemy import create_engine,select,func,text
from sqlalchemy.orm import Session
from app import main as m,real_worker as worker
from test_cost_pricing_reads_postgres import pricing_postgres
from test_restored_transfer_priority import _sqlite_id

PROJECT_ADMISSIONS=m.project_restore_admission_allocations
EXPIRY_PREFLIGHT=m.global_restore_expiry_preflight


@pytest.fixture(params=['sqlite','postgresql'])
def domain(request,monkeypatch):
    db=create_engine('sqlite://') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    tables={cls.__table__ for cls in (m.RuntimeSettings,m.Source,m.MigrationProject,m.DynamicPipelineRun,
        m.Wave,m.Task,m.Event,m.WaveCreationConfiguration,m.ObjectRecord)}
    tables.add(m.Base.metadata.tables['express_prepared_file'])
    tables.add(m.Base.metadata.tables['express_import_active_wave'])
    while True:
        parents={fk.column.table for table in tables for fk in table.foreign_keys}
        if parents<=tables:break
        tables.update(parents)
    m.Base.metadata.create_all(db,tables=list(tables))
    monkeypatch.setattr(m,'adaptive_global_restore_slot_limit',lambda *_a:2)
    monkeypatch.setattr(m,'adaptive_restore_slot_limit',lambda *_a:2)
    monkeypatch.setattr(m,'project_restore_admission_allocations',lambda s,_settings:{
        identity:dict(grant=1) for identity in s.scalars(select(m.MigrationProject.id))})
    monkeypatch.setattr(m,'continuous_lane_backlog_seconds',lambda *_a:0)
    monkeypatch.setattr(m,'continuous_pipeline_wave_horizon',lambda *_a:2)
    monkeypatch.setattr(m,'global_restore_expiry_preflight',lambda *_a,**_k:dict(safe=True))
    monkeypatch.setattr(m,'source_scheduler_clock',lambda *_a:SimpleNamespace(effective_now=m.utcnow()))
    monkeypatch.setattr(m,'restore_submission_deadline',lambda *_a:m.utcnow()-timedelta(seconds=1))
    monkeypatch.setattr(m,'dynamic_reforecast_event_due',lambda *_a:False)
    monkeypatch.setattr(m,'refresh_dynamic_pipeline_run',lambda *_a:None)
    with Session(db) as s:
        s.add(m.RuntimeSettings(id=1))
        for index in (1,2,3):
            project=m.MigrationProject(name='project-'+str(index));s.add(project);s.flush()
            source=m.Source(name='source-'+str(index),s3_bucket='test-only-'+str(index),
                aws_region='us-east-1',destination_bucket='test-only',migration_project_id=project.id)
            s.add(source);s.flush()
            run=m.DynamicPipelineRun(source_id=source.id,status='SCHEDULED',scheduled_restores=True,
                planner_version='v4-adaptive-horizon',target_max_bytes=10,target_transfer_seconds=1,
                max_objects=1,restore_horizon_waves=2,restore_days=4,restore_tier='BULK')
            s.add(run);s.flush()
            s.add(m.Wave(source_id=source.id,pipeline_run_id=run.id,name='wave-'+str(index),max_bytes=10,
                restore_days=4,restore_tier='BULK',status='RESTORE_SCHEDULED',
                predicted_transfer_seconds=1,predicted_restore_first_seconds=1))
        s.commit()
    yield db
    db.dispose()


def release(db):
    with Session(db) as s:return worker.release_dynamic_restore_horizon(s,m.runtime_settings(s))


def count(db):
    with db.connect() as c:return c.scalar(select(func.count(m.Task.id)))


def _probe_after_restart(schema, point):
    """Fresh interpreter and connection pool, no parent monkeypatch or cache."""
    import os
    from sqlalchemy.engine import make_url
    from app import express_admission, express_priority
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL'])
    assert url.host in ('localhost', '127.0.0.1') and url.database == 'maintenance_test'
    assert schema.startswith('pricing_reads_') and schema.replace('_', '').isalnum()
    db = create_engine(url, connect_args={'options': f'-c search_path={schema}'})
    try:
        from sqlalchemy.orm import sessionmaker
        assert not express_priority.PILOT_ENABLED
        reasons = []
        original = express_admission.preflight
        def evaluate(*args, **kwargs):
            decision = original(*args, **kwargs)
            reasons.append(decision.reason)
            return decision
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(worker, 'SessionLocal', sessionmaker(bind=db))
            patch.setattr(express_priority, 'PILOT_ENABLED', True)
            patch.setattr(express_priority, 'published', lambda *a, **kw: point)
            patch.setattr(express_admission, 'preflight', evaluate)
            # Run the controller after restart. Isolate cloud calls and other
            # planning phases; use the real per-source release and P0 lock.
            for name in ('reconcile_controller_sources', 'replan_controller_sources',
                         'refresh_due_global_aws_pricing', 'materialize_dynamic_pipeline_horizon',
                         'reconcile_restored_transfer_lane', 'claim_task'):
                patch.setattr(worker, name, lambda *a, **kw: None)
            patch.setattr(m, 'project_restore_admission_allocations',
                          lambda *a: {i: dict(grant=1) for i in (1, 2, 3)})
            patch.setattr(m, 'global_restore_expiry_preflight',
                          lambda *a, **kw: dict(safe=True, candidate_bytes=5*10**12))
            patch.setattr(m, 'refresh_dynamic_pipeline_run', lambda *a: None)
            worker.run_once('raikou-shin')
        return reasons
    finally:
        db.dispose()


def test_express_release_waits_for_capture_across_sessions(domain, monkeypatch):
    from express_test_window import set_slack
    from app import express_priority as priority
    from test_express_priority import snapshot, prepare
    m.Base.metadata.create_all(domain)
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    point = snapshot(m.utcnow())
    budget = point['payload']
    budget.update(windows=[], minimum_slack_seconds=None, restored_bytes=0, observed_submissions=[])
    budget['occupancy']['additional_bytes'] = 0
    monkeypatch.setattr(priority, 'published', lambda *a, **kw: point)
    monkeypatch.setattr(m, 'global_restore_expiry_preflight',
                        lambda *a, **kw: dict(safe=True, candidate_bytes=5*10**12))
    with Session(domain) as s:
        if domain.dialect.name == 'postgresql':
            # pricing_postgres inserted its fixture with an explicit id of 1.
            s.execute(text("SELECT nextval(pg_get_serial_sequence('aws_connections', 'id'))"))
        source, wave, obj, item, run, config = prepare(s)
        priority.freeze(s, wave, run, config, source)
        obj.size_bytes = 50_000_000_000
        m.enqueue_available_transfer_objects(s, wave)
        s.add(m.RuntimeLaneControlState(id=1, approved_workers=3, effective_worker_cap=4))
        s.commit()
    assert release(domain) == 1 and count(domain) == 1
    assert release(domain) == 0
    if domain.dialect.name == 'postgresql':
        from multiprocessing import get_context
        from concurrent.futures import ProcessPoolExecutor
        with domain.connect() as c:
            schema = c.scalar(text('SELECT current_schema()'))
        with ProcessPoolExecutor(max_workers=1, mp_context=get_context('spawn')) as pool:
            reasons = pool.submit(_probe_after_restart, schema, point).result(timeout=60)
            assert set(reasons) == {'RESTORE_CAPTURE_PENDING'}
            assert count(domain) == 1
    with Session(domain) as s:
        task = s.scalars(select(m.Task)).one()
        identity = task.id
        task.state = 'SUCCEEDED'
        task.wave.status = 'RESTORING'
        s.commit()
    assert release(domain) == 0
    budget['observed_submissions'] = [identity]
    set_slack(budget, 4 * 86400 - 3600 - 50000, size=5*10**12)
    assert release(domain) == 1 and count(domain) == 2


def test_early_restore_uses_uncertainty_and_requires_fresh_capacity(domain, monkeypatch):
    m.Base.metadata.create_all(domain)
    from test_express_admission import observation, AT
    from app import express_priority
    monkeypatch.setattr(m, "utcnow", lambda: AT)
    monkeypatch.setattr(m, "continuous_lane_backlog_seconds", lambda *_: 7*3600)
    monkeypatch.setattr(m, "global_restore_expiry_preflight", lambda *a, **kw: dict(safe=True, candidate_bytes=12))
    with Session(domain) as s:
        for wave in s.scalars(select(m.Wave)):
            wave.planned_restore_at = wave.restore_submission_deadline_at = AT + timedelta(days=1)
            wave.predicted_restore_confidence_seconds = 7200
        s.commit()
    point = dict(payload=observation(), computed_at=AT)
    monkeypatch.setattr(express_priority, "published", lambda *a, **kw: point)
    monkeypatch.setattr(m, "utcnow", lambda: AT + timedelta(minutes=1))
    assert release(domain) == 0
    monkeypatch.setattr(m, "utcnow", lambda: AT)
    point["payload"] = observation([(AT + timedelta(minutes=10), 1000)])
    assert release(domain) == 0
    point["payload"] = observation()
    assert release(domain) == 1
    assert count(domain) == 1


def test_no_express_demand_preserves_ordinary_release(domain, monkeypatch):
    from app import express_priority as priority
    m.Base.metadata.create_all(domain)
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    monkeypatch.setattr(priority, 'published', lambda *a, **kw: pytest.fail('unexpected budget query'))
    assert release(domain) == 2 and count(domain) == 2


def test_preflight_does_not_assign_a_temporary_expiry_to_intelligent_tiering(domain, monkeypatch):
    monkeypatch.setattr(m, 'global_continuous_lane_forecast',
                        lambda *a, **kw: dict(total_remaining_bytes=0, rate_mbps=300, basis='test'))
    with Session(domain) as session:
        wave = session.scalar(select(m.Wave).order_by(m.Wave.id))
        for storage, state in [('INTELLIGENT_TIERING','WAVE_ASSIGNED'),('DEEP_ARCHIVE','PRESENT_IN_DESTINATION')]:
            session.add(m.ObjectRecord(source_id=wave.source_id, wave_id=wave.id, object_key=storage,
                                       size_bytes=10**12, storage_class=storage, state=state))
        session.flush()
        for temporary_only in (True, False):
            plan = EXPIRY_PREFLIGHT(session, wave, restore_lead_seconds=3600, temporary_only=temporary_only)
            assert not plan['requires_temporary_restore'] and plan['safe']
            assert plan['expiry_at'] is None and plan['guard_at'] is None


def test_scheduler_only_budgets_temporary_copy_classes_with_pilot(domain, monkeypatch):
    from app import express_admission, express_priority

    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    monkeypatch.setattr(m, 'global_restore_expiry_preflight', EXPIRY_PREFLIGHT)
    monkeypatch.setattr(m, 'global_continuous_lane_forecast',
                        lambda *a, **kw: dict(total_remaining_bytes=0, rate_mbps=300, basis='test'))
    charged = []

    def preflight(_session, wave, size, due, **kwargs):
        charged.append((wave.id, size, due))
        return express_admission.Decision('RESTORE_RISK')

    monkeypatch.setattr(express_admission, 'preflight', preflight)
    with Session(domain) as s:
        first, second, third = s.scalars(select(m.Wave).order_by(m.Wave.id))
        for wave, storage, size in ((first, 'INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS', 10**12),
                                    (second, 'INTELLIGENT_TIERING', 10**12),
                                    (second, 'DEEP_ARCHIVE', 123),
                                    (third, 'GLACIER', 0)):
            s.add(m.ObjectRecord(source_id=wave.source_id, wave_id=wave.id, object_key=storage,
                size_bytes=size, storage_class=storage, state='WAVE_ASSIGNED'))
        expected = [(second.id, 123, True), (third.id, 0, True)]
        first_id = first.id
        s.commit()
    assert release(domain) == 1
    assert charged == expected
    with Session(domain) as s:
        assert s.scalars(select(m.Task.wave_id)).all() == [first_id]


def test_real_source_fence_ends_before_next_unit_and_global_capacity_is_not_multiplied(domain,monkeypatch):
    seen=[]
    def refreshed(s,run):
        if domain.dialect.name=='postgresql':
            with domain.begin() as other:
                assert other.scalar(select(m.Source.id).where(m.Source.id==run.source_id)
                    .with_for_update(read=True,skip_locked=True)) is None
                for prior in seen:
                    if prior!=run.source_id:
                        assert other.scalar(select(m.Source.id).where(m.Source.id==prior)
                            .with_for_update(read=True,skip_locked=True))==prior
        if run.source_id not in seen:seen.append(run.source_id)
    monkeypatch.setattr(m,'refresh_dynamic_pipeline_run',refreshed)
    assert release(domain)==2 and count(domain)==2
    assert seen==[1,2,3]
    assert release(domain)==0 and count(domain)==2


def test_later_failure_rolls_back_only_its_source_not_previously_committed_tasks(domain,monkeypatch):
    def refreshed(s,run):
        if run.source_id==2:
            run.source.name='must-rollback';s.flush();raise RuntimeError('test-only failure')
    monkeypatch.setattr(m,'refresh_dynamic_pipeline_run',refreshed)
    with pytest.raises(RuntimeError,match='test-only failure'):release(domain)
    assert count(domain)==1
    with Session(domain) as s:assert s.get(m.Source,2).name=='source-2'


def test_operator_change_between_units_is_revalidated(domain,monkeypatch):
    original=worker._release_dynamic_restore_horizon
    def changed(s,settings,**kw):
        result=original(s,settings,**kw)
        if kw['_source_id']==1:
            # The next source has not been locked yet. SQLite uses the same
            # connection, so use the real independent writer on PostgreSQL.
            if domain.dialect.name=='postgresql':
                with Session(domain) as other:
                    other.get(m.Source,2).archived_at=m.utcnow();other.commit()
            else:s.get(m.Source,2).archived_at=m.utcnow()
        return result
    monkeypatch.setattr(worker,'_release_dynamic_restore_horizon',changed)
    assert release(domain)==2
    with Session(domain) as s:
        sources=list(s.scalars(select(m.Wave.source_id).join(m.Task,m.Task.wave_id==m.Wave.id).order_by(m.Wave.source_id)))
        assert sources==[1,3]


def test_controller_will_not_commit_an_unrelated_callers_changes(domain):
    with Session(domain) as s:
        settings=m.runtime_settings(s);s.get(m.Source,1).name='not-authorized'
        with pytest.raises(RuntimeError,match='clean controller boundary'):
            worker.release_dynamic_restore_horizon(s,settings)
        assert s.dirty;s.rollback()
    with Session(domain) as s:assert s.get(m.Source,1).name=='source-1'


def test_project_grant_is_not_renewed_for_each_source(domain):
    with Session(domain) as s:
        s.get(m.Source,2).migration_project_id=1;s.commit()
    assert release(domain)==2
    with Session(domain) as s:
        assert list(s.scalars(select(m.Wave.source_id).join(m.Task,m.Task.wave_id==m.Wave.id)
            .order_by(m.Wave.source_id)))==[1,3]


def test_real_project_admission_decisions_and_tasks_commit_together(domain,monkeypatch):
    m.ProjectRestoreAdmissionState.__table__.create(domain)
    monkeypatch.setattr(m,'project_restore_admission_allocations',PROJECT_ADMISSIONS)
    assert release(domain)==2 and count(domain)==2
    assert release(domain)==0 and count(domain)==2
    with Session(domain) as s:
        assert len(list(s.scalars(select(m.ProjectRestoreAdmissionState))))==3
        assert list(s.scalars(select(m.Wave.source_id).join(m.Task,m.Task.wave_id==m.Wave.id)
            .order_by(m.Wave.source_id)))==[1,2]


def test_reduced_runtime_capacity_is_reloaded_between_sources(domain,monkeypatch):
    with Session(domain) as s:
        m.runtime_settings(s).dynamic_restore_max_slots=2;s.commit()
    monkeypatch.setattr(m,'adaptive_global_restore_slot_limit',lambda _s,settings:settings.dynamic_restore_max_slots)
    original=worker._release_dynamic_restore_horizon
    def changed(s,settings,**kw):
        result=original(s,settings,**kw)
        if kw['_source_id']==1:
            settings.dynamic_restore_max_slots=1
        return result
    monkeypatch.setattr(worker,'_release_dynamic_restore_horizon',changed)
    assert release(domain)==1 and count(domain)==1


def test_competing_controller_passes_do_not_duplicate_or_exceed_global_capacity(domain):
    if domain.dialect.name!='postgresql':pytest.skip('Real concurrent advisory/source fences require PostgreSQL')
    barrier=Barrier(2)
    def attempt():barrier.wait(timeout=5);return release(domain)
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sum(pool.map(lambda _i:attempt(),range(2)))==2
    assert count(domain)==2


def test_busy_admission_never_waits_or_holds_a_source_fence(domain):
    if domain.dialect.name!='postgresql':pytest.skip('Real concurrent advisory/source fences require PostgreSQL')
    with domain.begin() as controller:
        controller.execute(text('SELECT pg_advisory_xact_lock(824119, 1)'))
        with Session(domain) as s:
            s.execute(text("SET LOCAL statement_timeout='1s'"))
            assert worker.release_dynamic_restore_horizon(s,m.runtime_settings(s))==0
        assert count(domain)==0
        assert controller.scalar(select(m.Source.id).where(m.Source.id==1)
            .with_for_update(read=True,skip_locked=True))==1
    assert release(domain)==2 and count(domain)==2
