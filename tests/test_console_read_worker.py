"""The consolidator must stop at a transaction boundary and redact failures."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest

from app import console_read_worker as worker


@pytest.fixture(autouse=True)
def no_runtime_probe_or_activation(monkeypatch):
    monkeypatch.setattr(worker.automation.Admission, 'allowed', lambda self: True)
    monkeypatch.setattr(worker.automation, 'prepare', lambda _engine: False)
    monkeypatch.setattr(worker.scheduled, 'advance', lambda _engine: False)
    monkeypatch.setattr(worker.scheduled, 'publish', lambda _engine: False)
    monkeypatch.setattr(worker.reports, 'advance', lambda _engine: False)
    monkeypatch.setattr(worker.reports, 'publish', lambda _engine: False)


def test_wave_timeout_bursts_yield_to_other_producer_work(monkeypatch):
    clock = [0.]
    monkeypatch.setattr(worker.time, 'monotonic', lambda: clock[0])
    calls = []
    outcomes = iter(['DEFERRED'] * 4 + ['UPDATED', None, 'DEFERRED'])

    def advance(_engine):
        calls.append(clock[0])
        outcome = next(outcomes)
        if outcome == 'DEFERRED':
            clock[0] += 1.5
        return outcome

    monkeypatch.setattr(worker.source_wave_statistics, 'advance', advance)
    cadence = worker.WaveSamplingCadence()
    telemetry = worker.Telemetry('producer')
    for start in [0., 3.5, 9., 18.5, 28., 30., 32.]:
        clock[0] = start
        cadence.refresh(None, telemetry)
        assert calls[-1] == start
        clock[0] = cadence.due - .01
        cadence.refresh(None, telemetry)
    assert len(calls) == 7 and cadence.due == 35.5
    assert telemetry.counters == {'wave_samples_deferred': 5, 'wave_samples_updated': 1}


def test_close_waits_for_in_flight_transaction(monkeypatch):
    entered, release, closing, closed = Event(), Event(), Event(), Event()

    def consume(_engine, **budget):
        assert budget == {"batch_size": 37, "budget_seconds": .5}
        entered.set()
        assert release.wait(5)
        return {"processed": 1}

    monkeypatch.setattr(worker.console_read_models, "consume_if_enabled", consume)
    close = worker.start(object(), budget=worker.Budget(batch_size=37, budget_seconds=.5))
    assert entered.wait(2)

    def stop():
        closing.set()
        close()
        closed.set()

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(stop)
        assert closing.wait(2)
        assert not closed.wait(.05)
        release.set()
        future.result(timeout=3)
    assert closed.is_set()


def test_raw_diagnostics_report_only_known_codes():
    from app import console_source_raw_epochs as raw
    code = worker.console_read_models.safe_error_code
    assert code(raw.Unavailable('RAW_EPOCH_TIME_BUDGET')) == 'RAW_EPOCH_TIME_BUDGET'
    assert code(raw.Unavailable('RAW_EPOCH_PENDING secret')) == 'Unavailable'
    assert code(raw.Unavailable('RAW_EPOCH_PENDING', 'secret')) == 'Unavailable'
    assert code(ValueError('RAW_EPOCH_PENDING')) == 'ValueError'


def test_failure_logging_does_not_leak_sql_or_provider_secrets(monkeypatch, capsys):
    attempted = Event()

    def consume(_engine, **_budget):
        attempted.set()
        raise ValueError("SELECT secret FROM credentials; https://oci.test/p/SECRET/token")

    monkeypatch.setattr(worker.console_read_models, "consume_if_enabled", consume)
    close = worker.start(object())
    assert attempted.wait(2)
    close()
    output = capsys.readouterr().out
    assert "ValueError" in output
    assert "SECRET" not in output and "SELECT" not in output and "credentials" not in output


@pytest.mark.parametrize('sqlstate,expected', [('57014',[200,100,50]),('40P01',[200,200,200])])
def test_real_worker_reduces_below_base_only_on_canceled_sql(monkeypatch,sqlstate,expected,capsys):
    class Cause:
        pass
    class DatabaseError(Exception):
        pass
    cause=Cause();cause.sqlstate=sqlstate
    error=DatabaseError('private SQL');error.orig=cause
    attempts=[];boundaries=[];stop=Event()
    monkeypatch.setattr(stop,'wait',lambda _seconds:False)
    monkeypatch.setattr(worker.maintenance,'admit',lambda *_a,**_k:object())
    monkeypatch.setattr(worker.maintenance,'finish',lambda *_a,**_k:None)
    def consume(_engine,**budget):
        attempts.append(budget['batch_size'])
        if len(attempts)<3:raise error
        return {'state':'SHADOW','processed':1}
    monkeypatch.setattr(worker.console_read_models,'consume_if_enabled',consume)
    def boundary(value):
        boundaries.append(value)
        if len(boundaries)==3:stop.set()
    worker.start(object(),mode='producer',blocking=True,stop=stop,boundary=boundary)
    assert attempts==expected and boundaries==['RETRYING','RETRYING','READY']
    output=capsys.readouterr().out
    assert 'private SQL' not in output
    assert ('SQL_TIMEOUT_BACKOFF' in output)==(sqlstate=='57014')


@pytest.mark.parametrize('reason', [
    'DONE', 'ROOT_PENDING', 'STALE', 'REPLAY_PENDING', 'DEFERRED',
    'BUSY', 'RESOURCE_PAUSED', 'PAUSED', 'ERROR', 'TIME', 'COUNT',
    'CLOSURE_CHANGED', 'PROJECTION_PENDING', 'PROJECTION_UNAVAILABLE', 'UNAVAILABLE'])
def test_private_scope_hands_back_to_shared_producer(monkeypatch, reason):
    generation = 'a' * 32
    stop = Event()
    calls, events, waits = [], [], []
    clock = [1.]
    monkeypatch.setattr(worker.time, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(stop, 'wait', waits.append)

    def admit(*args, **kwargs):
        events.append('admit')
        if reason == 'PAUSED' and len(events) == 3:
            return None
        return object()

    def step(engine, **options):
        if options.get('_flight_handoff'):
            return shared(engine, **options)
        calls.append('private')
        assert options['_flight_scope'] == generation
        if len(calls) == 1 or reason == 'COUNT':
            phase = 'REFERENCES'
        elif reason == 'ERROR':
            raise RuntimeError('test')
        elif reason == 'BUSY':
            return dict(state='BUSY', processed=0)
        else:
            phase = reason
        if reason == 'TIME':
            clock[0] += 3
        return dict(state='SHADOW', processed=0, flight_scope=dict(
            phase=phase, used=int(phase not in ('ROOT_PENDING', 'STALE')),
            done=phase == 'DONE'))

    def shared(engine, **options):
        assert '_flight_scope' not in options
        calls.append('shared')
        stop.set()
        return dict(state='SHADOW', processed=1)

    monkeypatch.setattr(worker.maintenance, 'admit', admit)
    monkeypatch.setattr(worker.maintenance, 'finish', lambda *a, **kw: events.append('finish'))
    monkeypatch.setattr(worker.automation.Admission, 'allowed',
        lambda self: not (reason == 'RESOURCE_PAUSED' and len(events) == 3))
    monkeypatch.setattr(worker.console_read_models, 'consume', step)
    monkeypatch.setattr(worker.console_read_models, 'consume_if_enabled', shared)
    worker.start(object(), mode='producer', blocking=True, stop=stop,
                 _flight_scope=generation)
    count = 128 if reason == 'COUNT' else 1 if reason in (
        'TIME', 'RESOURCE_PAUSED', 'PAUSED') else 2
    assert calls == ['private'] * count + ['shared']
    assert events.count('finish') == events.count('admit') - int(reason == 'PAUSED')
    if reason in ('DONE', 'ROOT_PENDING', 'STALE', 'COUNT', 'TIME'):
        assert waits[-2] == .05


@pytest.mark.parametrize('changed', [False, True])
def test_timeline_resumes_only_after_empty_shared_turn(monkeypatch, changed):
    clock = [0.]
    monkeypatch.setattr(worker.time, 'monotonic', lambda: clock[0])
    window = worker.FlightWindow('b' * 32, worker.Budget())
    assert window.options(40)['budget_seconds'] == 2
    clock[0] += 1.6
    assert window.advance(dict(flight_scope=dict(phase='OBJECTS', used=1, done=False)))
    assert window.handoff
    assert window.advance(dict(state='SHADOW', scan_only=not changed,
                               processed=int(changed))) is not changed
    if changed:
        assert window.options(40) is None
    else:
        assert window.options(40)['_flight_scope'] == 'b' * 32
        assert window.remaining == 126


@pytest.mark.parametrize('identical', [0, 1, 2])
def test_pending_root_resumes_only_on_fully_identical_queue_page(identical):
    window = worker.FlightWindow('b' * 32, worker.Budget())
    assert window.options(40)
    assert window.advance(dict(flight_scope=dict(phase='ROOT_PENDING', used=0, done=False)))
    assert window.handoff
    assert window.advance(dict(state='SHADOW', scan_only=False, processed=2,
                               flight_unchanged_queue=identical)) == (identical == 2)
    assert window.windows == 31


@pytest.mark.parametrize('owner', ['a' * 32, 'b' * 32, None])
def test_panel_turn_only_resumes_the_exact_progress_owner(owner):
    window = worker.FlightWindow('b' * 32, worker.Budget())
    assert window.options(40)
    assert window.advance(dict(flight_scope=dict(phase='PANEL_PENDING', used=1, done=False)))
    assert window.handoff
    assert window.advance(dict(state='SHADOW', processed=0, scan_only=False,
                               flight_progress_owner=owner)) == (owner == window.generation)


@pytest.mark.parametrize('phase', ['ROOT_PENDING', 'PANEL_PENDING'])
def test_last_private_window_yields_instead_of_polling_pending_work(phase):
    window = worker.FlightWindow('a' * 32, worker.Budget())
    window.windows = 1
    assert window.options(40)
    assert not window.advance(dict(flight_scope=dict(phase=phase, used=1, done=False)))
    assert window.options(40) is None
    assert not window.handoff


@pytest.mark.parametrize('refresh', [True, 1, 'yes'])
def test_refresh_requires_explicit_private_generation(refresh):
    with pytest.raises(ValueError, match='explicit private timeline'):
        worker.console_read_models.consume(object(), _flight_refresh=refresh)


@pytest.mark.parametrize('renew', [True, 1, 'yes'])
def test_coverage_renewal_requires_explicit_refresh(renew):
    with pytest.raises(ValueError, match='explicit private refresh'):
        worker.console_read_models.consume(object(), _flight_scope='a' * 32, _flight_renew=renew)


def test_coverage_wait_uses_shared_turns_and_cannot_renew_twice():
    window = worker.FlightWindow('a' * 32, worker.Budget())
    shared = dict(state='SHADOW', scan_only=True, processed=0)
    request = dict(flight_scope=dict(phase='COVERAGE_REQUESTED', used=4, done=False))
    assert window.options(40)
    assert window.advance(dict(flight_scope=dict(phase='STALE', used=0, done=False)))
    assert window.advance(shared)
    assert window.options(40)['_flight_renew']
    assert window.advance(request)
    assert window.advance(dict(shared, flight_coverage_pending=True))
    assert window.handoff and window.draining
    assert window.advance(shared)
    options = window.options(40)
    assert options['_flight_refresh'] and '_flight_renew' not in options
    assert window.remaining == 125
    assert not window.advance(request)


@pytest.mark.parametrize('after_coverage', [False, True])
def test_commit_between_drain_and_refresh_uses_only_leftover_turns(after_coverage):
    window = worker.FlightWindow('a' * 32, worker.Budget())
    idle = dict(state='SHADOW', scan_only=True, processed=0)
    assert window.options(40)
    assert window.advance(dict(flight_scope=dict(phase='STALE', used=0, done=False)))
    if after_coverage:
        assert window.advance(idle)
        assert window.options(40)['_flight_renew']
        assert window.advance(dict(flight_scope=dict(phase='COVERAGE_REQUESTED', used=4, done=False)))
    changed = dict(state='SHADOW', scan_only=False, processed=3, version=42)
    for _ in range(124):
        assert window.advance(changed)
    pending = dict(flight_scope=dict(phase='ROOT_PENDING', used=0, done=False))
    remaining = window.remaining
    for credit in (3, 1):
        assert window.advance(idle)
        options = window.options(40)
        assert options['_flight_refresh'] and ('_flight_renew' in options) != after_coverage
        assert window.advance(pending)
        remaining -= 1
        assert window.remaining == remaining
        assert window.handoff and window.draining == credit
        assert window.advance(changed) == (credit > 1)
    assert window.options(40) is None
    assert not window.remaining and not window.refresh_available


@pytest.mark.parametrize('timeouts', [1, 2])
@pytest.mark.parametrize('sql_cancel', [False, True])
def test_shared_timeout_reenters_admission_once(monkeypatch, timeouts, sql_cancel):
    from app import console_source_raw_epochs as raw
    stop = Event()
    calls, finished = [], []
    generation = 'b' * 32

    def consume(engine, **options):
        calls.append(options)
        if len(calls) == 1:
            return dict(state='SHADOW', processed=0,
                        flight_scope=dict(phase='ROOT_PENDING', used=0, done=False))
        assert options['_flight_handoff'] == generation
        if len(calls) <= timeouts + 1:
            if sql_cancel:
                from types import SimpleNamespace
                error = RuntimeError('private SQL')
                error.orig = SimpleNamespace(sqlstate='57014')
                raise error
            raise raw.Unavailable('RAW_EPOCH_TIME_BUDGET')
        stop.set()
        return dict(state='SHADOW', version=11, processed=0, scan_only=True)

    monkeypatch.setattr(stop, 'wait', lambda delay: None)
    monkeypatch.setattr(worker.maintenance, 'admit', lambda *a, **kw: len(finished) + 1)
    monkeypatch.setattr(worker.maintenance, 'finish',
                        lambda engine, token, *a, **kw: finished.append(token))
    monkeypatch.setattr(worker.automation.Admission, 'allowed', lambda self: True)
    monkeypatch.setattr(worker.automation, 'prepare', lambda engine: False)
    monkeypatch.setattr(worker.console_read_models, 'consume', consume)
    monkeypatch.setattr(worker.console_read_models, 'consume_if_enabled',
                        lambda *a, **kw: stop.set() or dict(processed=0))
    worker.start(object(), mode='producer', blocking=True, stop=stop, _flight_scope=generation)
    assert len(calls) == 3
    assert finished == list(range(1, 3 + timeouts))


def test_worker_replaces_once_with_separate_admissions(monkeypatch):
    stop = Event()
    calls, tokens, finished = [], [], []
    old, new = 'a' * 32, 'b' * 32
    def admit(*args, **kwargs):
        tokens.append(len(tokens) + 1)
        return tokens[-1]

    def consume(engine, **options):
        calls.append(options)
        if len(calls) == 1:
            unit = dict(phase='ROOT_PENDING', used=0, done=False)
        elif len(calls) in (2, 3):
            return dict(state='SHADOW', version=11, processed=3, scan_only=False)
        elif len(calls) == 4:
            return dict(state='SHADOW', version=11, processed=0, scan_only=True)
        elif len(calls) == 5:
            unit = dict(phase='READMITTED', generation=new, used=3, done=False)
        else:
            stop.set()
            unit = dict(phase='VERIFY', used=1, done=True)
        return dict(state='SHADOW', processed=0, version=11, flight_scope=unit)

    monkeypatch.setattr(stop, 'wait', lambda delay: None)
    monkeypatch.setattr(worker.maintenance, 'admit', admit)
    monkeypatch.setattr(worker.maintenance, 'finish',
                        lambda engine, token, *a, **kw: finished.append(token))
    monkeypatch.setattr(worker.automation.Admission, 'allowed', lambda self: True)
    monkeypatch.setattr(worker.automation, 'prepare', lambda engine: False)
    monkeypatch.setattr(worker.console_read_models, 'consume', consume)
    monkeypatch.setattr(worker.console_read_models, 'consume_if_enabled',
                        lambda *a, **kw: pytest.fail('premature stop'))
    worker.start(object(), mode='producer', blocking=True, stop=stop, _flight_scope=old)
    assert tokens == finished == [1, 2, 3, 4, 5, 6]
    assert [c.get('_flight_handoff') for c in calls] == [None, old, old, old, None, None]
    assert [c.get('_flight_scope') for c in calls] == [old, None, None, None, old, new]
    assert [i for i, c in enumerate(calls) if c.get('_flight_refresh')] == [4]


@pytest.mark.parametrize('stale', [True, False])
def test_private_replacement_waits_for_shared_progress_without_replenishing_budget(stale):
    window = worker.FlightWindow('a' * 32, worker.Budget())
    assert window.options(40)
    assert window.advance(dict(flight_scope=dict(
        phase='STALE' if stale else 'ROOT_PENDING', used=0, done=False)))
    changed = dict(state='SHADOW', scan_only=False, processed=3, version=12)
    assert window.advance(changed)
    assert window.handoff and window.draining
    assert window.advance(dict(state='SHADOW', scan_only=True, processed=0, version=12))
    assert not window.handoff
    options = window.options(40)
    assert options['_flight_scope'] == 'a' * 32 and options['_flight_refresh'] is True
    assert window.advance(dict(flight_scope=dict(phase='READMITTED', used=4,
                                                 done=False, generation='b' * 32)))
    options = window.options(40)
    assert options['_flight_scope'] == 'b' * 32 and '_flight_refresh' not in options
    assert window.remaining == 125 and window.windows == 31
    assert window.advance(dict(flight_scope=dict(phase='ROOT_PENDING', used=0, done=False)))
    assert not window.advance(changed)


@pytest.mark.parametrize('reason', ['PAUSED', 'BUSY', 'RESOURCE_PAUSED', 'ERROR', 'CHURN'])
def test_refresh_never_polls_indefinitely_or_survives_admission_loss(reason):
    window = worker.FlightWindow('a' * 32, worker.Budget())
    assert window.options(40)
    assert window.advance(dict(flight_scope=dict(phase='STALE', used=0, done=False)))
    if reason == 'CHURN':
        for i in range(128):
            assert window.advance(dict(state='SHADOW', processed=1, scan_only=False,
                                       version=i + 1)) == (i < 127)
    else:
        assert not window.advance(dict(state=reason, processed=0, scan_only=True))
    assert window.options(40) is None


@pytest.mark.parametrize('phase', ['ROOT_PENDING', 'PANEL_PENDING'])
def test_pending_after_progress_may_use_the_single_last_window_readmission(phase):
    window = worker.FlightWindow('a' * 32, worker.Budget())
    window.windows = 1
    assert window.options(40)
    assert window.advance(dict(flight_scope=dict(phase='CAPACITY', used=1, done=False)))
    assert window.options(40)
    waiting = dict(flight_scope=dict(phase=phase, used=0, done=False))
    assert window.advance(waiting) and window.handoff
    assert window.advance(dict(state='SHADOW', processed=1, flight_unchanged_queue=1))
    assert window.remaining == 126 and window.windows == 32 and not window.resume_available
    window.windows = 1
    assert window.options(40)
    assert window.advance(dict(flight_scope=dict(phase='CAPACITY', used=1, done=False)))
    assert window.options(40)
    assert not window.advance(waiting)
    assert not window.remaining


@pytest.mark.parametrize('phase', ['ROOT_PENDING', 'PANEL_PENDING'])
def test_compatible_handoffs_keep_prior_checkpoint_but_never_replenish_it(phase):
    window = worker.FlightWindow('a' * 32, worker.Budget())
    window.windows = 3
    assert window.options(40)
    assert window.advance(dict(flight_scope=dict(phase='CAPACITY', used=1, done=False)))
    waiting = dict(flight_scope=dict(phase=phase, used=1, done=False))
    for left in (2, 1, 32):
        assert window.options(40)
        assert window.advance(waiting) and window.handoff
        assert window.advance(dict(state='SHADOW', processed=1, flight_unchanged_queue=1))
        assert window.windows == left
    assert window.remaining == 124 and not window.resume_available
    window.windows = 1
    assert window.options(40)
    assert not window.advance(waiting)


def test_interleaving_is_bounded_even_when_each_turn_exhausts_the_deadline(monkeypatch):
    clock = [0.]
    monkeypatch.setattr(worker.time, 'monotonic', lambda: clock[0])
    window = worker.FlightWindow('b' * 32, worker.Budget())
    for number in range(64):
        assert window.options(40)['budget_seconds'] == 2
        clock[0] += 2
        active = window.advance(dict(flight_scope=dict(phase='OBJECTS', used=1, done=False)))
        if number < 63:
            assert active and window.handoff
            assert window.advance(dict(state='SHADOW', scan_only=True, processed=0))
            assert window.remaining == 127 - number
            assert window.resume_available == (number < 31)
        else:
            assert not active
    assert window.options(40) is None


@pytest.mark.parametrize('state,processed', [('BUSY', 0), ('SHADOW', 1), ('PAUSED', 0)])
def test_last_window_does_not_resume_after_unsafe_handoff(monkeypatch, state, processed):
    clock = [0.]
    monkeypatch.setattr(worker.time, 'monotonic', lambda: clock[0])
    window = worker.FlightWindow('a' * 32, worker.Budget())
    window.windows = 1
    assert window.options(40)
    clock[0] = 2.
    assert window.advance(dict(flight_scope=dict(phase='DTO', used=1, done=False)))
    assert window.handoff
    assert not window.advance(dict(state=state, scan_only=not processed, processed=processed))
    assert window.options(40) is None


@pytest.mark.parametrize('pause', [False, True])
def test_readmission_waits_for_shared_cadence_and_rechecks_maintenance(monkeypatch, pause):
    generation = 'd' * 32
    clock = [0.]
    calls, admissions, finishes, waits = [], [], [], []
    stop = Event()
    monkeypatch.setattr(worker.time, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(stop, 'wait', waits.append)

    def admit(*args, **kwargs):
        admissions.append(len(calls))
        if pause and len(admissions) == 65:
            return None
        return len(admissions)

    def consume(engine, **options):
        assert len(calls) < 65
        if options.get('_flight_handoff'):
            assert options['_flight_handoff'] == generation
            calls.append('shared')
            return dict(state='SHADOW', scan_only=True, processed=0)
        assert options['_flight_scope'] == generation
        calls.append('private')
        clock[0] += 2
        return dict(state='SHADOW', processed=0,
                    flight_scope=dict(phase='REFERENCES', used=1, done=False))

    monkeypatch.setattr(worker.maintenance, 'admit', admit)
    monkeypatch.setattr(worker.maintenance, 'finish',
                        lambda engine, token, *args, **kw: finishes.append(token))
    monkeypatch.setattr(worker.automation.Admission, 'allowed', lambda self: True)
    monkeypatch.setattr(worker.automation, 'prepare', lambda engine: False)
    monkeypatch.setattr(worker.console_read_models, 'consume', consume)
    worker.start(object(), mode='producer', blocking=True, stop=stop,
                 boundary=lambda _: stop.set() if len(admissions) == 65 else None,
                 _flight_scope=generation)
    assert calls == ['private', 'shared'] * 32 + ([] if pause else ['private'])
    assert finishes == list(range(1, 65 if pause else 66))
    assert waits[63] == worker.Budget().idle_seconds


def test_default_budget_matches_existing_runtime_and_explicit_environment_is_bounded():
    assert worker.Budget.from_environment({}) == worker.Budget(200, 2.0, 5.0)
    assert worker.Budget.from_environment({
        "RAIJIN_CONSOLE_READ_BATCH_SIZE": "50", "RAIJIN_CONSOLE_READ_BUDGET_SECONDS": ".25",
        "RAIJIN_CONSOLE_READ_IDLE_SECONDS": "10",
    }) == worker.Budget(50, .25, 10)


@pytest.mark.parametrize("name,value", [
    ("BATCH_SIZE", "0"), ("BATCH_SIZE", "1001"), ("BATCH_SIZE", "2.5"),
    ("BUDGET_SECONDS", "nan"), ("BUDGET_SECONDS", "inf"), ("BUDGET_SECONDS", "0"),
    ("BUDGET_SECONDS", "30.1"), ("IDLE_SECONDS", "0"), ("IDLE_SECONDS", "61"),
    ("BATCH_SIZE", "https://oci.test/p/PRIVATE_TOKEN"),
])
def test_invalid_budget_is_rejected_without_echoing_the_input(name, value):
    with pytest.raises(ValueError) as failure:
        worker.Budget.from_environment({"RAIJIN_CONSOLE_READ_" + name: value})
    assert str(failure.value) == "Invalid console read-model resource budget"


def test_invalid_budget_does_not_start_a_thread(monkeypatch):
    monkeypatch.setenv("RAIJIN_CONSOLE_READ_BATCH_SIZE", "1001")
    monkeypatch.setattr(worker, "Thread", lambda *_a, **_k: pytest.fail("Invalid configuration started a thread"))
    with pytest.raises(ValueError, match="resource budget"):
        worker.start(object())


def test_deployment_forwards_statistics_budget_only_to_kei():
    launcher = Path("scripts/start-runtime.sh").read_text()
    compose = Path("docker-compose.yml").read_text()
    controller = launcher[launcher.index('if [[ "$worker_role" == raikou-shin ]]; then'):
                          launcher.index('elif [[ "$worker_role" == raikou-kei ]]; then')]
    kei = launcher[launcher.index('elif [[ "$worker_role" == raikou-kei ]]; then'):
                   launcher.index('elif [[ "$worker_role" == raikou-sei ]]; then')]
    for suffix, default in (("BATCH_SIZE", "200"), ("MAX_BATCH_SIZE", "1000"), ("BUDGET_SECONDS", "2"), ("IDLE_SECONDS", "5")):
        assert f'-e "RAIJIN_CONSOLE_READ_{suffix}=${{RAIJIN_CONSOLE_READ_{suffix}-{default}}}"' in kei
        assert f'RAIJIN_CONSOLE_READ_{suffix}' not in controller
        assert f'RAIJIN_CONSOLE_READ_{suffix}: ${{RAIJIN_CONSOLE_READ_{suffix}-{default}}}' in compose


@pytest.mark.parametrize('result,expected',[
    ({'processed':0,'inventory_processed':50,'scan_only':True},5.),
    ({'processed':1,'inventory_processed':10,'scan_only':False},.25),
    ({'processed':0,'inventory_processed':1,'scan_only':False},.25),
    ({'processed':0,'inventory_processed':0},5.),
])
def test_paid_metadata_only_scans_use_idle_delay(result,expected):
    assert worker._poll_delay(result,worker.Budget())==expected


def resource_sample(**values):
    return worker.host_resources.Snapshot(**dict(dict(total_bytes=8*1024**3,available_bytes=4*1024**3,
        own_limit_bytes=1024**3,own_used_bytes=100*1024**2,load_ratio=.1,io_wait_ratio=.01),**values))


def test_adaptive_turn_grows_with_committed_work_and_stays_inside_hard_cap():
    adaptive=worker.AdaptiveBatch(worker.Budget())
    sample=resource_sample()
    sizes=[]
    for _ in range(20):
        size=adaptive.choose(sample);sizes.append(size)
        adaptive.observe(dict(processed=size//2,inventory_processed=size//4),.2,sample)
    assert sizes[:3]==[200,200,300]
    assert max(sizes)==1000
    adaptive.observe(dict(processed=1000),2.1,sample)
    assert adaptive.choose(sample)==500
    adaptive.reduce()  # rollback path
    assert adaptive.choose(sample)==250


@pytest.mark.parametrize('sample',[
    resource_sample(load_ratio=.7),resource_sample(io_wait_ratio=.4),
    resource_sample(own_used_bytes=900*1024**2),
])
def test_pressure_and_low_memory_reduce_instead_of_growing(sample):
    adaptive=worker.AdaptiveBatch(worker.Budget())
    assert adaptive.choose(sample)<=100
    for _ in range(4):
        adaptive.observe(dict(processed=200),.1,sample)
    assert adaptive.size<=100


def test_idle_probes_missing_telemetry_and_small_admin_cap_do_not_grow():
    adaptive=worker.AdaptiveBatch(worker.Budget(max_batch_size=200))
    for _ in range(8):
        adaptive.observe(dict(processed=200),.1,resource_sample())
    assert adaptive.size==200

    adaptive=worker.AdaptiveBatch(worker.Budget())
    for _ in range(8):
        adaptive.observe(dict(processed=0,inventory_processed=200,scan_only=True),.1,resource_sample())
    assert adaptive.size==200
    adaptive.size=800
    assert adaptive.choose(None)==200
    for _ in range(8):adaptive.observe(dict(processed=200),.1,None)
    assert adaptive.size==200


def test_fixed_database_overhead_does_not_collapse_to_one_object_per_turn():
    adaptive=worker.AdaptiveBatch(worker.Budget())
    for _ in range(12):
        adaptive.observe(dict(processed=10),2.1,resource_sample())
    assert adaptive.size==200


def test_preparation_feedback_excludes_admission_wait_and_unrelated_shared_catalogs():
    adaptive=worker.AdaptiveBatch(worker.Budget())
    for _ in range(2):
        adaptive.observe(dict(processed=200,preparation_lane='SOURCE_INPUT',processing_seconds=.3),12.,resource_sample())
        adaptive.observe(dict(processed=1,preparation_lane='SHARED'),3.,resource_sample())
    assert adaptive.size==300
    adaptive.observe(dict(processed=300,preparation_lane='SOURCE_INPUT',processing_seconds=2.),2.,resource_sample())
    assert adaptive.size==200
    adaptive.choose(resource_sample(load_ratio=.7))
    assert adaptive.size==100  # Independent resource admission still wins.


def test_bulk_publication_neither_inflates_nor_reduces_the_input_packet_budget():
    adaptive=worker.AdaptiveBatch(worker.Budget())
    adaptive.size=600
    for elapsed in (.01,5.,.1):
        adaptive.observe(dict(preparation_lane='PUBLICATION',inventory_processed=16000),elapsed,resource_sample())
        assert adaptive.size==600
    adaptive.choose(resource_sample(load_ratio=.7))
    assert adaptive.size==300


def test_telemetry_distinguishes_private_wait_from_recovery_without_identifiers(capsys):
    import json
    telemetry = worker.Telemetry('producer')
    for phase in ('ROOT_PENDING', 'PANEL_PENDING', 'ROOT_PENDING', 'COVERAGE_REQUESTED',
                  'READMITTED', 'sensitive-phase'):
        telemetry.record(dict(flight_scope=dict(phase=phase, generation='secret')), .1)
    telemetry.record(dict(flight_coverage_pending=True, flight_progress_owner='secret'), .2)
    telemetry.record(dict(flight_coverage_advanced=True), .3)
    telemetry.emit(force=True)
    output = capsys.readouterr().out
    assert 'secret' not in output and 'sensitive' not in output
    counters = json.loads(output.split('console preparation telemetry: ', 1)[1])['counters']
    assert {k: v for k, v in counters.items() if k.startswith('flight_')} == dict(
        flight_root_pending=2, flight_panel_pending=1, flight_coverage_requested=1,
        flight_readmitted=1, flight_coverage_wait=1, flight_coverage_advanced=1)
    assert not telemetry.counters


def test_telemetry_identifies_bulk_copy_without_confusing_it_with_domain_input(capsys):
    telemetry=worker.Telemetry()
    telemetry.record(dict(preparation_lane='PUBLICATION',processed=0,inventory_processed=8000,
        publication_pages=16,publication_copied_objects=8000,publication_seconds=.6),.8)
    telemetry.emit(force=True)
    import json
    value=json.loads(capsys.readouterr().out.split('console preparation telemetry: ',1)[1])
    assert value['counters']==dict(PUBLICATION=1,processed=0,inventory_processed=8000,
        publication_pages=16,publication_copied_objects=8000)
    assert value['seconds']['publication_seconds']==.6


def test_telemetry_is_bounded_allowlisted_and_separates_wait_from_processing(monkeypatch,capsys):
    import json
    clock=[10.]
    monkeypatch.setattr(worker.time,'monotonic',lambda:clock[0])
    telemetry=worker.Telemetry()
    telemetry.record(dict(processed=100,inventory_processed=0,preparation_lane='SOURCE_INPUT',
        input_seconds=.2,publication_seconds=.1,processing_seconds=.4,
        maintenance_admission_seconds=2.,maintenance_finish_seconds=.3,
        sql='SELECT secret',par='https://oci.test/p/SECRET'),2.7)
    telemetry.record(dict(state='PAUSED'),.1)
    telemetry.record(dict(state='RESOURCE_PAUSED'),.1)
    telemetry.waited(5.)
    clock[0]+=61
    telemetry.emit()
    output=capsys.readouterr().out
    assert 'secret' not in output and 'SECRET' not in output and 'SELECT' not in output
    data=json.loads(output.removeprefix('console preparation telemetry: '))
    assert data['counters']==dict(SOURCE_INPUT=1,PAUSED=1,RESOURCE_PAUSED=1,processed=100,inventory_processed=0)
    assert data['seconds']['maintenance_admission_seconds']==2.
    assert data['seconds']['processing_seconds']==.4
    assert data['seconds']['poll_wait_seconds']==5.
    assert telemetry.counters=={} and telemetry.seconds=={}
    telemetry.emit(force=True)
    assert capsys.readouterr().out==''


def test_telemetry_output_failure_cannot_stop_the_writer(monkeypatch):
    def unavailable(*_a,**_kw):raise BrokenPipeError()
    telemetry=worker.Telemetry()
    telemetry.record(dict(processed=1),.1)
    monkeypatch.setattr('builtins.print',unavailable)
    telemetry.emit(force=True)
    assert not telemetry.counters and not telemetry.seconds


def test_telemetry_aggregates_capture_lock_bounds_without_identifiers(capsys):
    import json
    telemetry=worker.Telemetry()
    for value in (.2, .7):
        telemetry.record(dict(preparation_timing=dict(protocol=1, outcome='RETURNED',
            seconds={}, sql_calls={}, capture_lock_upper_bound_seconds=value)), .1)
    telemetry.record(dict(preparation_timing=dict(protocol=1, outcome='RETURNED',
        seconds={}, sql_calls={})), .1)
    telemetry.emit(force=True)
    value=json.loads(capsys.readouterr().out.split('console preparation telemetry: ',1)[1])
    locks=value['preparation_timing']['lanes']['GENERAL']['capture_lock_upper_bound']
    assert locks['units']==2
    assert locks['total_seconds']==pytest.approx(.9)
    assert locks['max_seconds']==.7


def test_capture_lock_measurement_ignores_empty_pages_and_preserves_first_lock():
    from app import console_preparation_timing as timing
    clock=[10.]
    trace=timing.Trace(clock=lambda:clock[0])
    token=timing._active.set(trace)
    try:
        candidate=timing.capture_lock_candidate()
        clock[0]=11.
        timing.capture_lock_acquired(candidate, 0)
        assert trace.capture_lock_started is None
        candidate=timing.capture_lock_candidate()
        clock[0]=12.
        timing.capture_lock_acquired(candidate, 2)
        assert timing.capture_lock_candidate() is None
        clock[0]=14.
        timing.capture_lock_released()
        timing.capture_lock_released()
        result=trace.snapshot()
        assert result['capture_lock_upper_bound_seconds']==3.
        assert timing.valid(result)
        result['capture_lock_upper_bound_seconds']=float('nan')
        assert not timing.valid(result)
        result['capture_lock_upper_bound_seconds']=10**1000
        assert not timing.valid(result)
    finally:
        timing._active.reset(token)


@pytest.mark.parametrize('value',['0','199','1001','NaN'])
def test_invalid_adaptive_cap_is_rejected(value):
    with pytest.raises(ValueError,match='resource budget'):
        worker.Budget.from_environment({'RAIJIN_CONSOLE_READ_MAX_BATCH_SIZE':value})
