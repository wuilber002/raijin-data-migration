"""Kei ownership, bounded cadence and real maintenance barrier regression tests."""
import json
from pathlib import Path
from threading import Event

import pytest
from sqlalchemy import select

from app import console_read_worker as worker, maintenance, statistics_worker as kei
from app import update_readiness
from test_maintenance import database


@pytest.fixture(autouse=True)
def isolated_runtime(monkeypatch):
    monkeypatch.setattr(worker.automation.Admission, 'allowed', lambda self: True)
    monkeypatch.setattr(worker.automation, 'prepare', lambda _engine: False)


def forbidden(*_args, **_kwargs):
    pytest.fail('Statistics producer called an export/PAR consumer or vice versa')


def test_producer_never_calls_csv_consumers_and_acknowledges_after_commit(monkeypatch):
    events, stop = [], Event()
    monkeypatch.setattr(maintenance, 'admit', lambda *a, **kw: events.append(('admit',a[1],kw)) or 'token')
    monkeypatch.setattr(maintenance, 'finish', lambda *a, **kw: events.append(('finish',a[2],kw)))
    monkeypatch.setattr(worker.automation, 'prepare', lambda engine: events.append('prepare'))
    for module, name in ((worker.executive_exports,'advance'), (worker.scheduled,'advance'),
            (worker.scheduled,'publish'), (worker.reports,'advance'), (worker.reports,'publish')):
        monkeypatch.setattr(module, name, forbidden)
    def consume(engine, **budget):
        assert budget['defer_pending_diagnostics'] is True
        events.append('committed')
        stop.set()
        return dict(state='BUILDING', processed=200, processing_seconds=.1)
    monkeypatch.setattr(worker.console_read_models,'consume_if_enabled',consume)
    worker.start(object(),mode='producer',stop=stop,boundary=lambda state: events.append(state),blocking=True)
    assert events == [('admit','raikou-kei',{'worker':True}), 'prepare', 'committed',
        ('finish','raikou-kei',{'worker':True}), 'READY']


def test_controller_consumers_cannot_activate_or_write_statistics(monkeypatch):
    stop = Event()
    monkeypatch.setattr(worker.automation,'prepare',forbidden)
    monkeypatch.setattr(worker.console_read_models,'consume_if_enabled',forbidden)
    monkeypatch.setattr(maintenance,'admit',forbidden)
    monkeypatch.setattr(worker.executive_exports,'advance',lambda engine: stop.set() or True)
    worker.start(object(),mode='consumers',stop=stop,blocking=True)
    assert "mode='consumers'" in Path('app/controller_worker.py').read_text()


def test_failed_consumer_cannot_monopolize_other_csv_consumers(monkeypatch):
    stop, calls, waits = Event(), [], []
    def failed(engine):
        calls.append('manual')
        raise RuntimeError('temporary failure')
    def done(engine):
        calls.append('combined')
        stop.set()
        return False
    def wait(delay):
        waits.append(delay)
        assert len(waits)<10, 'One failing consumer monopolized the lane'
        return stop.is_set()
    monkeypatch.setattr(stop,'wait',wait)
    monkeypatch.setattr(worker.executive_exports,'advance',failed)
    monkeypatch.setattr(worker.scheduled,'advance',lambda engine:calls.append('schedule') or False)
    monkeypatch.setattr(worker.scheduled,'publish',lambda engine:calls.append('delivery') or False)
    monkeypatch.setattr(worker.reports,'advance',done)
    worker.start(object(),mode='consumers',stop=stop,blocking=True)
    assert calls==['manual','schedule','delivery','combined']


def test_maintenance_waits_for_kei_transaction_and_accepts_held_after_finish(database,monkeypatch):
    stop, boundaries = Event(), []
    def consume(engine, **budget):
        with engine.connect() as connection:
            assert connection.scalar(select(maintenance.operations.c.component)) == 'raikou-kei'
        maintenance.enter(engine,actor='test',reason='Kei boundary')
        for role in maintenance.COMPONENTS:
            if role != kei.ROLE:
                maintenance.admit(engine,role,worker=True)
        assert not maintenance.status(engine,inspect_work=False)['quiescent']
        stop.set()
        return dict(processed=1)
    monkeypatch.setattr(worker.console_read_models,'consume_if_enabled',consume)
    worker.start(database,mode='producer',stop=stop,boundary=boundaries.append,blocking=True)
    assert boundaries == ['READY']
    assert maintenance.status(database,inspect_work=False)['quiescent']
    with database.connect() as connection:
        assert connection.scalar(select(maintenance.participants.c.state).where(
            maintenance.participants.c.component==kei.ROLE)) == 'HELD'
        assert not connection.execute(select(maintenance.operations)).first()


def test_active_maintenance_blocks_both_activation_and_processing(database,monkeypatch):
    maintenance.enter(database,actor='test',reason='held')
    stop = Event()
    monkeypatch.setattr(worker.automation,'prepare',forbidden)
    monkeypatch.setattr(worker.console_read_models,'consume_if_enabled',forbidden)
    def boundary(state):
        assert state == 'READY'
        stop.set()
    worker.start(database,mode='producer',stop=stop,boundary=boundary,blocking=True)
    with database.connect() as connection:
        assert connection.scalar(select(maintenance.participants.c.state).where(
            maintenance.participants.c.component==kei.ROLE)) == 'HELD'


def test_failed_final_ack_is_fatal_and_never_reports_ready(monkeypatch):
    stop, boundaries = Event(), []
    monkeypatch.setattr(maintenance,'admit',lambda *a,**kw:'token')
    def failed(*a,**kw):
        raise RuntimeError('acknowledgement failed')
    monkeypatch.setattr(maintenance,'finish',failed)
    monkeypatch.setattr(worker.console_read_models,'consume_if_enabled',lambda *a,**kw:stop.set() or dict(processed=1))
    with pytest.raises(RuntimeError,match='acknowledgement failed'):
        worker.start(object(),mode='producer',stop=stop,boundary=boundaries.append,blocking=True)
    assert not boundaries


def test_cadence_donates_empty_phases_but_never_spins_forever():
    cadence = worker.ProducerCadence(worker.Budget())
    empty = dict(state='BUILDING',processed=0,inventory_processed=1,scan_only=True,preparation_lane='SHARED')
    assert cadence.delay(empty) == 5
    for _ in range(10):
        assert cadence.delay(dict(state='BUILDING',processed=200,preparation_lane='SOURCE_INPUT')) == .05
        assert cadence.delay(empty) == .05
        assert cadence.delay(empty) == .05
        assert cadence.delay(empty) == 5
    assert cadence.delay(empty) == 5


@pytest.mark.parametrize('state',['PAUSED','BUSY','RESOURCE_PAUSED','SUSPENDED','OFF','ERROR'])
def test_pressure_or_barrier_resets_fast_followup_credit(state):
    cadence=worker.ProducerCadence(worker.Budget())
    cadence.delay(dict(state='BUILDING',processed=100))
    assert cadence.delay(dict(state=state,processed=0)) == 5
    assert cadence.empty_credit == 0


def test_heartbeat_is_revision_bound_and_new_component_is_mandatory(tmp_path,monkeypatch):
    path=tmp_path/'raikou-kei.json'
    revision='a'*40
    monkeypatch.setenv('RAIJIN_COMPONENT_HEARTBEAT_FILE',str(path))
    monkeypatch.setenv('RAIJIN_BUILD_REVISION',revision)
    assert kei.ROLE in maintenance.COMPONENTS
    assert kei.ROLE in update_readiness.heartbeat_components()
    kei.write_heartbeat('STARTING')
    assert not update_readiness.heartbeat_ready(path,kei.ROLE,revision)
    kei.write_heartbeat('READY')
    assert update_readiness.heartbeat_ready(path,kei.ROLE,revision)
    assert json.loads(path.read_text())['capabilities'] == ['STATISTICS_PRODUCER']
    kei.write_heartbeat('STOPPED')
    assert not update_readiness.heartbeat_ready(path,kei.ROLE,revision)


@pytest.mark.parametrize('generation', [None, 'a1' * 16])
def test_main_uses_small_private_pool_and_exits_at_a_signal_boundary(monkeypatch, generation):
    from types import SimpleNamespace
    from app import main
    events, signals = [], {}
    domain=SimpleNamespace(dialect=SimpleNamespace(name='postgresql'),url='test-only-url')
    private=SimpleNamespace(dispose=lambda:events.append('disposed'))
    monkeypatch.setattr(main,'engine',domain)
    def create(url,**options):
        assert url==domain.url
        assert options==dict(pool_pre_ping=True,pool_size=2,max_overflow=0,pool_timeout=5,
            connect_args=dict(application_name='raikou-kei',connect_timeout=5,
                options='-c statement_timeout=5000 -c lock_timeout=1000'))
        return private
    monkeypatch.setattr(kei,'create_engine',create)
    monkeypatch.setattr(kei,'write_heartbeat',events.append)
    monkeypatch.setattr(kei.signal,'signal',lambda signal,handler:signals.setdefault(signal,handler))
    def run(engine,**kwargs):
        assert engine is private and kwargs['blocking'] and kwargs['mode']=='producer'
        assert kwargs['_flight_scope'] == generation
        assert not kwargs['stop'].is_set()
        signals[kei.signal.SIGTERM](None,None)
        assert kwargs['stop'].is_set()
        events.append('committed')
    monkeypatch.setattr(worker,'start',run)
    assert kei.cli(['--resume-private-timeline', generation] if generation else []) == 0
    assert events==['STARTING','committed','STOPPED','disposed']


@pytest.mark.parametrize('generation', ['', 'a' * 31, 'f' * 33, 'G' * 32, 'all'])
def test_invalid_timeline_generation_never_starts_producer(monkeypatch, generation):
    monkeypatch.setattr(kei, 'main', lambda **kw: pytest.fail('unexpected producer'))
    with pytest.raises(SystemExit) as error:
        kei.cli(['--resume-private-timeline', generation])
    assert error.value.code == 2


def test_fatal_worker_error_is_redacted_and_requests_restart(monkeypatch,capsys):
    from types import SimpleNamespace
    from app import main
    events=[]
    monkeypatch.setattr(main,'engine',SimpleNamespace(dialect=SimpleNamespace(name='postgresql'),url='test'))
    monkeypatch.setattr(kei,'create_engine',lambda *a,**kw:SimpleNamespace(dispose=lambda:events.append('disposed')))
    monkeypatch.setattr(kei,'write_heartbeat',events.append)
    monkeypatch.setattr(kei.signal,'signal',lambda *a:None)
    def broken(*a,**kw):
        raise RuntimeError('SELECT private-secret https://oci.test/p/PRIVATE')
    monkeypatch.setattr(worker,'start',broken)
    assert kei.main()==1
    assert events==['STARTING','STOPPED','disposed']
    output=capsys.readouterr().out
    assert 'RuntimeError' in output
    assert all(secret not in output for secret in ('SELECT','private-secret','PRIVATE'))


def test_deployment_and_diagnostics_include_the_statistics_container():
    from app import diagnostic_host, main, host_resources
    from scripts import runtime_image_retention as retention
    name='raijin-raikou-kei'
    for file in ('bootstrap.sh','start-runtime.sh','stop-runtime.sh','restore-postgres.sh',
            'install-raijin.sh','process-application-log-request.sh','write-platform-status.sh'):
        body=Path('scripts',file).read_text()
        assert (name in body or file=='start-runtime.sh' and 'raikou-kei' in body),file
    assert name in diagnostic_host.CONTAINERS
    assert name in retention.STRATEGIES['FULL_CONTROLLED_RESTART']
    assert 'statistics' in main.APPLICATION_LOG_COMPONENTS
    assert sum(host_resources.MEMORY_PERCENT.values()) == 90
    assert sum(host_resources.CPU_PERCENT.values()) == 90


def test_old_release_without_kei_can_upgrade_but_cannot_validate_without_it(tmp_path):
    from scripts import runtime_image_retention as r
    from test_runtime_image_retention import FakePodman, revision, REQUEST
    root=tmp_path/'retention'
    r.secure_root(root)
    podman=FakePodman()  # Previous release's six application containers.
    assert 'raijin-raikou-kei' not in podman.runtime
    r.prepare(root,podman,revision(2),REQUEST,'FULL_CONTROLLED_RESTART')
    podman.deploy(2)
    saved=podman.runtime.pop('raijin-raikou-kei')
    with pytest.raises(r.Unsafe,match='VALIDATED_RUNTIME_CHANGED'):
        r.complete(root,podman,revision(2),REQUEST)
    podman.runtime['raijin-raikou-kei']=saved
    assert r.complete(root,podman,revision(2),REQUEST)['state']=='SUCCEEDED'
