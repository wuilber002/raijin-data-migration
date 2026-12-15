"""Controller-only source transactions: durable prefixes and fresh admission."""
import pytest
from sqlalchemy import update
from sqlalchemy.orm import sessionmaker

from app import main as m, real_worker as worker
from test_controller_source_lock_boundaries import seed, readable
from test_restored_transfer_priority import session


@pytest.fixture(params=[False, True])
def units(session, request):
    engine = session.get_bind()
    session.add(m.RuntimeSettings(id=1))
    session.commit()
    identities = [seed(session, 'dynamic', str(i)) for i in range(2)]
    for identity, _run in identities:
        project = m.MigrationProject(name='project-' + str(identity))
        session.add(project)
        session.flush()
        session.get(m.Source, identity).migration_project_id = project.id
    session.commit()
    factory = sessionmaker(bind=engine, expire_on_commit=request.param)
    return engine, factory, identities


def install(monkeypatch, phase, callback):
    if phase == 'reconcile':
        monkeypatch.setattr(worker, 'reconcile_continuous_source_waves', callback)
        monkeypatch.setattr(worker, 'refresh_pipeline_lifecycles', lambda *_a: None)
        return worker.reconcile_controller_sources
    def replan(current, settings, *, _source_id):
        return callback(current, current.get(m.Source, _source_id))
    monkeypatch.setattr(worker, 'replan_dynamic_pipeline', replan)
    return worker.replan_controller_sources


@pytest.mark.parametrize('phase',['reconcile','replan'])
def test_maintenance_checkpoint_stops_between_committed_sources(units,monkeypatch,phase):
    _engine,factory,identities=units;seen=[]
    def work(current,source):
        seen.append(source.id)
        current.get(m.DynamicPipelineRun,dict(identities)[source.id]).planner_version='committed-before-pause'
        return 1
    execute=install(monkeypatch,phase,work)
    def checkpoint():
        if seen:raise worker.maintenance.WorkerCheckpoint()
    with factory() as current:
        with pytest.raises(worker.maintenance.WorkerCheckpoint):execute(current,maintenance_checkpoint=checkpoint)
    assert seen==[identities[0][0]]
    with factory() as check:
        assert check.get(m.DynamicPipelineRun,identities[0][1]).planner_version=='committed-before-pause'
        assert check.get(m.DynamicPipelineRun,identities[1][1]).planner_version!='committed-before-pause'


def test_controller_stops_for_real_maintenance_barrier(units,monkeypatch):
    engine,factory,identities=units;seen=[]
    def work(current,source):
        seen.append(source.id)
        current.get(m.DynamicPipelineRun,dict(identities)[source.id]).planner_version='persisted'
        return 1
    execute=install(monkeypatch,'replan',work)
    with factory() as current:
        def checkpoint():
            if seen:worker.maintenance.enter(engine,actor='test',reason='checkpoint')
            if worker.maintenance.checkpoint_requested(current):raise worker.maintenance.WorkerCheckpoint()
        with pytest.raises(worker.maintenance.WorkerCheckpoint):execute(current,maintenance_checkpoint=checkpoint)
    assert seen==[identities[0][0]]
    with factory() as check:
        assert check.get(m.DynamicPipelineRun,identities[0][1]).planner_version=='persisted'
@pytest.mark.parametrize('phase', ['reconcile', 'replan'])
@pytest.mark.parametrize('fail_second', [False, True])
def test_source_fences_end_between_units_and_failed_unit_rolls_back(units, monkeypatch, phase, fail_second):
    engine, factory, identities = units
    if engine.dialect.name != 'postgresql':
        pytest.skip('Real concurrent row-lock proof')
    seen = []
    def work(current, source):
        m.wave_configurations.lock_source(current, source.id)
        assert not readable(engine, source.id)
        assert all(readable(engine, identity) for identity in seen)
        run_id = dict(identities)[source.id]
        current.get(m.DynamicPipelineRun, run_id).planner_version = 'unit-' + str(source.id)
        current.flush()
        seen.append(source.id)
        if fail_second and len(seen) == 2:
            raise RuntimeError('failed source unit')
        return 3
    execute = install(monkeypatch, phase, work)
    with factory() as current:
        if fail_second:
            with pytest.raises(RuntimeError, match='failed source unit'):
                execute(current)
        else:
            result = execute(current)
            assert phase != 'replan' or result == 6
        assert not current.in_transaction()
    assert seen == [identity for identity, _run in identities]
    assert all(readable(engine, identity) for identity, _run in identities)
    with factory() as check:
        for index, (identity, run) in enumerate(identities):
            expected = 'v4-adaptive-horizon' if fail_second and index == 1 else 'unit-' + str(identity)
            assert check.get(m.DynamicPipelineRun, run).planner_version == expected


@pytest.mark.parametrize('phase', ['reconcile', 'replan'])
@pytest.mark.parametrize('change', ['archive', 'pause'])
def test_revalidate_source_after_identity_enumeration(units, monkeypatch, phase, change):
    engine, factory, identities = units
    seen = []
    def work(current, source):
        seen.append(source.id)
        with engine.begin() as other:
            if change == 'archive':
                other.execute(update(m.Source).where(m.Source.id == identities[1][0])
                              .values(archived_at=m.utcnow()))
            else:
                other.execute(update(m.MigrationProject).where(
                    m.MigrationProject.id == current.get(m.Source, identities[1][0]).migration_project_id)
                    .values(status='PAUSED'))
        return 1
    execute = install(monkeypatch, phase, work)
    with factory() as current:
        # Preload the next source to exercise expire_on_commit=False as well.
        cached_source = current.get(m.Source, identities[1][0])
        current.commit()
        execute(current)
        assert not current.in_transaction()
        assert cached_source is not None
    assert seen == [identities[0][0]]


def test_domain_replan_filter_never_visits_foreign_sources_or_commits(units, monkeypatch):
    _engine, factory, identities = units
    seen = []
    def deny(current, run):
        seen.append(run.source_id)
        return False
    monkeypatch.setattr(m.wave_configurations, 'admit_run', deny)
    with factory() as current:
        assert m.replan_dynamic_pipeline(current, current.get(m.RuntimeSettings, 1),
                                         _source_id=identities[0][0]) == 0
        assert current.in_transaction()
    assert seen == [identities[0][0]]


def test_replan_rereads_settings_between_source_units(units, monkeypatch):
    engine, factory, identities = units
    with factory.begin() as current:
        current.get(m.RuntimeSettings, 1).max_throughput_mbps = 100
    seen = []
    def replan(current, settings, *, _source_id):
        seen.append((_source_id, settings.max_throughput_mbps))
        if len(seen) == 1:
            with engine.begin() as other:
                other.execute(update(m.RuntimeSettings).where(m.RuntimeSettings.id == 1)
                              .values(max_throughput_mbps=250))
        return 0
    monkeypatch.setattr(worker, 'replan_dynamic_pipeline', replan)
    with factory() as current:
        cached_settings = current.get(m.RuntimeSettings, 1)
        current.commit()
        assert worker.replan_controller_sources(current) == 0
        assert not current.in_transaction()
        assert cached_settings is not None
    assert seen == [(identities[0][0], 100), (identities[1][0], 250)]
