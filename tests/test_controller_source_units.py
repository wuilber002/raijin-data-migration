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
    def deny(current, run, *, allow_reference_inserts=False):
        assert allow_reference_inserts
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


@pytest.mark.parametrize('enabled', [False, True])
def test_replan_timing_is_optional_and_only_emitted_after_commit(units, monkeypatch, enabled):
    _engine, factory, identities = units
    with factory.begin() as current:
        current.get(m.RuntimeSettings, 1).raiju_transfer_timing_enabled = enabled
    reports = []
    def replan(current, _settings, *, _source_id):
        current.get(m.DynamicPipelineRun, dict(identities)[_source_id]).planner_version = 'timing-committed'
        return 1
    monkeypatch.setattr(worker, 'replan_dynamic_pipeline', replan)
    with factory() as current:
        def emit(payload):
            assert not current.in_transaction()
            with factory() as check:
                assert check.get(m.DynamicPipelineRun, dict(identities)[payload['source_id']]).planner_version == 'timing-committed'
            reports.append(payload)
        monkeypatch.setattr(worker, 'emit_replan_timing', emit)
        assert worker.replan_controller_sources(current) == 2
    assert len(reports) == (2 if enabled else 0)
    for report in reports:
        assert report['changed'] == 1
        assert report['unit_ms'] >= report['planning_ms'] >= 0
        assert report['unit_ms'] >= report['commit_ms'] >= 0


def test_failed_replan_rolls_back_and_emits_no_success_sample(units, monkeypatch):
    _engine, factory, identities = units
    with factory.begin() as current:
        current.get(m.RuntimeSettings, 1).raiju_transfer_timing_enabled = True
    reports = []
    def fail(current, _settings, *, _source_id):
        current.get(m.DynamicPipelineRun, dict(identities)[_source_id]).planner_version = 'must-not-commit'
        current.flush()
        raise RuntimeError('test replan failure')
    monkeypatch.setattr(worker, 'replan_dynamic_pipeline', fail)
    monkeypatch.setattr(worker, 'emit_replan_timing', reports.append)
    with factory() as current:
        with pytest.raises(RuntimeError, match='test replan failure'):
            worker.replan_controller_sources(current)
        assert not current.in_transaction()
    with factory() as check:
        assert check.get(m.DynamicPipelineRun, identities[0][1]).planner_version != 'must-not-commit'
    assert not reports


def test_stale_wave_evidence_rolls_back_only_that_source_and_continues(units, monkeypatch):
    _engine, factory, identities = units
    seen, reports = [], []
    with factory.begin() as current:
        current.get(m.RuntimeSettings, 1).raiju_transfer_timing_enabled = True
    def replan(current, _settings, *, _source_id):
        seen.append(_source_id)
        current.get(m.DynamicPipelineRun, dict(identities)[_source_id]).planner_version = 'new-forecast'
        current.flush()
        if len(seen) == 1:
            raise m.DynamicReplanEvidenceChanged('changed concurrently')
        return 1
    monkeypatch.setattr(worker, 'replan_dynamic_pipeline', replan)
    monkeypatch.setattr(worker, 'emit_replan_timing', reports.append)
    with factory() as current:
        assert worker.replan_controller_sources(current) == 1
        assert not current.in_transaction()
    assert seen == [identity for identity, _run in identities]
    assert [report['outcome'] for report in reports] == ['deferred', 'committed']
    with factory() as check:
        assert check.get(m.DynamicPipelineRun, identities[0][1]).planner_version != 'new-forecast'
        assert check.get(m.DynamicPipelineRun, identities[1][1]).planner_version == 'new-forecast'


def test_evidence_expiring_at_flush_is_retried_on_next_cycle(units, monkeypatch):
    _engine, factory, identities = units
    reports = []
    with factory.begin() as current:
        current.get(m.RuntimeSettings, 1).raiju_transfer_timing_enabled = True

    def replan(current, settings, *, _source_id):
        started = worker.time.monotonic()
        current.info['replan_evidence'] = [dict(started=started, captured_at=m.utcnow(),
                                                publication_started=started)]
        current.get(m.DynamicPipelineRun, dict(identities)[_source_id]).planner_version = 'retry-test'
        return 1

    def age_first_snapshot(current, *_args):
        current.info['replan_evidence'][0]['started'] -= 31

    monkeypatch.setattr(worker, 'replan_dynamic_pipeline', replan)
    monkeypatch.setattr(worker, 'emit_replan_timing', reports.append)
    from sqlalchemy import event
    with factory() as current:
        event.listen(current, 'after_flush', age_first_snapshot, once=True)
        assert worker.replan_controller_sources(current) == 1
        assert current.get(m.DynamicPipelineRun, identities[0][1]).planner_version != 'retry-test'
        assert worker.replan_controller_sources(current) == 2
        assert current.get(m.DynamicPipelineRun, identities[0][1]).planner_version == 'retry-test'
    assert [report['outcome'] for report in reports] == ['deferred', 'committed', 'committed', 'committed']
    assert all(report['publication_ms'] >= 0 and report['evidence_at'] for report in reports)
