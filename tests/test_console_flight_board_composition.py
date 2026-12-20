"""Private lane/reference composition remains bounded and unapproved."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
from threading import Event

import pytest
from sqlalchemy import create_engine, event, select, text, update
from sqlalchemy.exc import DBAPIError

from app import console_flight_board_composition as composition
from app import console_flight_board_coverage as coverage
from app import console_flight_board_control as board_control
from app import console_flight_idle_builds as idle_builds
from app import console_flight_board_reference_jobs as objects
from app import console_flight_board_attempt_jobs as attempts
from app import console_flight_board_attempt_verify as attempt_verify
from app import console_flight_board_task_jobs as tasks
from app import console_flight_board_task_verify as task_verify
from app import console_flight_board_requests as board_requests
from app import console_flight_lane_builds as lane_builds
from app import console_source_raw_epochs as raw
from app import console_read_models as rm
from app import main
from test_console_board_task_reference import _tasks
from test_console_flight_board_inputs import seed
from test_console_flight_lane_builds import coherent_model, complete, unit
from test_console_flight_queue_frames import frozen_queue, start
from test_console_read_models import settle
from test_console_pipeline_statistics import pipeline_postgres
from test_console_source_raw_closure import ack, drive, step as closure_step
from test_console_source_raw_preparation import root
from test_console_source_raw_replay import drain
from test_cost_pricing_reads_postgres import pricing_postgres


def _install(engine):
    with engine.begin() as connection:
        objects.metadata.create_all(connection)
        attempts.metadata.create_all(connection)
        attempt_verify.metadata.create_all(connection)
        tasks.metadata.create_all(connection)
        task_verify.metadata.create_all(connection)
        composition.install(connection)


def _evidence(seed='a'):
    return {name: seed * 64 for name in (
        'object_checkpoint', 'object_guard', 'attempt_first', 'attempt_second',
        'attempt_stamp', 'task_first', 'task_second', 'task_stamp')}


@pytest.mark.parametrize('module, key', [
    (objects, 'console_board_storage_contracts'),
    (tasks, 'console_board_task_storage_contracts')])
def test_storage_checks_expire_on_savepoint_rollback_and_connection_reuse(module, key):
    engine = create_engine('sqlite://')
    module.metadata.create_all(engine)
    for _ in range(10):
        with engine.begin() as connection:
            module._require_storage(connection)
            owner, checked = connection.info[key]
            assert owner is connection.get_transaction() and len(checked) == 1
            savepoint = connection.begin_nested()
            module._require_storage(connection)
            assert connection.info[key][0] is savepoint
            savepoint.rollback()
            module._require_storage(connection)
            assert connection.info[key][0] is owner
            assert connection.info[key][1] is not checked
    with engine.begin() as connection:
        connection.execute(text(f'ALTER TABLE {module.jobs.name} ADD COLUMN future INTEGER'))
        with pytest.raises(raw.Unavailable, match='SCHEMA_INCOMPATIBLE'):
            module._require_storage(connection)


@pytest.mark.parametrize('module, options, target', [
    (objects, {'include_attempts': True}, attempt_verify.verifications),
    (tasks, {'include_verification': True}, task_verify.verifications)])
def test_bounded_private_catalog_checks(pricing_postgres, module, options, target):
    with pricing_postgres.begin() as connection:
        for storage in (objects, attempts, attempt_verify, tasks, task_verify):
            storage.metadata.create_all(connection)
        calls = []

        @event.listens_for(connection, 'before_cursor_execute')
        def observe(_conn, _cursor, statement, *_args):
            calls.append(statement)

        module._require_storage(connection, **options)
        module._require_storage(connection, **options)
        assert len(calls) == 3 and calls[1].startswith('LOCK TABLE')
        name = target.name
        for change in (
                'ALTER COLUMN generation TYPE varchar(40)',
                'ALTER COLUMN execution_id DROP NOT NULL',
                'DROP COLUMN stamp_json',
                'ADD COLUMN future integer',
                f'DROP CONSTRAINT {name}_pkey, ADD PRIMARY KEY (wave_id, source_id)',
                'SET UNLOGGED'):
            savepoint = connection.begin_nested()
            connection.execute(text(f'ALTER TABLE {name} {change}'))
            with pytest.raises(raw.Unavailable, match='SCHEMA_INCOMPATIBLE'):
                module._require_storage(connection, **options)
            savepoint.rollback()
            module._require_storage(connection, **options)
        savepoint = connection.begin_nested()
        target.drop(connection)
        with pytest.raises(raw.Unavailable, match='SCHEMA_UNAVAILABLE'):
            module._require_storage(connection, **options)
        savepoint.rollback()
        module._require_storage(connection, **options)


def test_combined_reference_checks_share_locks_only_in_current_transaction(pricing_postgres):
    _install(pricing_postgres)
    with pricing_postgres.begin() as connection:
        calls = []
        event.listen(connection, 'before_cursor_execute', lambda _c, _cur, sql, *_: calls.append(sql))
        objects.require_all_references(connection)
        objects.require_all_references(connection)
        objects._require_storage(connection)
        objects._require_storage(connection, include_object=False, include_attempts=True)
        tasks._require_storage(connection)
        tasks._require_storage(connection, include_verification=True)
        assert len(calls) == 3
        assert calls[1].startswith('LOCK TABLE') and calls[1].count('console_board_') == 5
        ddl = text(f'ALTER TABLE {task_verify.verifications.name} ADD COLUMN future INTEGER')
        with pricing_postgres.begin() as other:
            other.execute(text("SET LOCAL lock_timeout='250ms'"))
            with pytest.raises(DBAPIError) as blocked:
                with other.begin_nested():
                    other.execute(ddl)
            assert blocked.value.orig.sqlstate == '55P03'
        for table in (objects.jobs, attempts.jobs, attempt_verify.verifications, tasks.jobs, task_verify.verifications):
            savepoint = connection.begin_nested()
            connection.execute(text(f'ALTER TABLE {table.name} ADD COLUMN future INTEGER'))
            with pytest.raises(raw.Unavailable, match='SCHEMA_INCOMPATIBLE'):
                objects.require_all_references(connection)
            with pytest.raises(raw.Unavailable, match='SCHEMA_INCOMPATIBLE'):
                objects.require_all_references(connection)
            savepoint.rollback()
            calls.clear()
            objects.require_all_references(connection)
            assert len(calls) == 3
    with pricing_postgres.begin() as connection:
        with connection.begin_nested() as savepoint:
            connection.execute(ddl)
            with pytest.raises(raw.Unavailable, match='SCHEMA_INCOMPATIBLE'):
                objects.require_all_references(connection)
            savepoint.rollback()
        tasks._require_storage(connection, include_verification=True)
        objects.jobs.drop(connection)
        with pytest.raises(raw.Unavailable, match='SCHEMA_UNAVAILABLE'):
            objects.require_all_references(connection)


def test_private_page_yield_does_not_hide_another_ready_request():
    """One yielded source cannot suppress another source at the same revision."""
    from app import console_source_series_inputs as capture

    engine = create_engine('sqlite://')
    current = dict(tenant_id='tenant', generation='a' * 32, version=7)
    with engine.begin() as connection:
        board_requests.metadata.create_all(connection)
        capture.heads.create(connection, checkfirst=True)
        lane_builds.heads.create(connection, checkfirst=True)
        base = dict(tenant_id='tenant', protocol=board_requests.PROTOCOL,
                    generation='a' * 32, execution_id='b' * 32,
                    phase='CAPTURE_BUILD', state='WORKING',
                    capacity_generation='c' * 32, lane_generation=None,
                    cohort_waits=0, basis_json=None, updated_at=rm.now())
        connection.execute(board_requests.requests.insert(), [
            dict(base, source_id=1, wave_id=11, yield_version=7),
            dict(base, source_id=2, wave_id=22, yield_version=6),
        ])
        assert board_requests.lane_work_pending(connection, current) is True
        selected = board_requests._next_request(
            connection, current, private_eligible=True)
        assert (selected['source_id'], selected['wave_id']) == (2, 22)
        connection.execute(update(board_requests.requests).where(
            board_requests.requests.c.source_id == 2).values(yield_version=7))
        assert board_requests.lane_work_pending(connection, current) is False


def test_active_lane_owner_runs_before_another_request_can_start_a_lane():
    """The singleton lane head serializes admission without failing the turn."""
    from app import console_source_series_inputs as capture

    engine = create_engine('sqlite://')
    current = dict(tenant_id='tenant', generation='a' * 32, version=7)
    def basis(source, wave):
        return json.dumps(dict(tenant='tenant', generation='a' * 32,
            version=7, configured_mbps=100., rates=[[source, 80., 'TEST']],
            waves=[[wave, source, f'wave-{wave}']]), sort_keys=True,
            separators=(',', ':'))
    with engine.begin() as connection:
        board_requests.metadata.create_all(connection)
        capture.heads.create(connection, checkfirst=True)
        lane_builds.heads.create(connection, checkfirst=True)
        connection.execute(lane_builds.heads.insert().values(
            tenant_id='tenant', protocol=lane_builds.VERSION,
            generation='d' * 32))
        base = dict(tenant_id='tenant', protocol=board_requests.PROTOCOL,
                    generation='a' * 32, execution_id='b' * 32,
                    state='WORKING', capacity_generation='c' * 32,
                    yield_version=None, cohort_waits=0, updated_at=rm.now())
        connection.execute(board_requests.requests.insert(), [
            dict(base, source_id=2, wave_id=22, phase='LANE_START',
                 lane_generation=None, basis_json=basis(2, 22)),
            dict(base, source_id=1, wave_id=11, phase='LANE_BUILD',
                 lane_generation='d' * 32, basis_json=basis(1, 11)),
        ])
        selected = board_requests._next_request(
            connection, current, private_eligible=True)
        assert (selected['source_id'], selected['phase']) == (1, 'LANE_BUILD')


def test_only_volatile_capacity_expires_while_waiting_for_the_lane_head():
    sampled = datetime(2026, 12, 19, tzinfo=timezone.utc)
    later = sampled + timedelta(minutes=5)
    basis = dict(rates=[[1, 80., 'ACTIVE_SNAPSHOT']])
    assert board_requests._volatile_capacity_expired(basis, sampled, later)
    for kind in ('DURABLE_LANE_HISTORY', 'CONFIGURED_LIMIT',
                 'UNCAPPED_COLD_START_ESTIMATE'):
        basis['rates'][0][2] = kind
        assert not board_requests._volatile_capacity_expired(
            basis, sampled, later)


def test_ready_projection_uses_explicit_source_rates_not_configured_fallback():
    from app import console_flight_queue_projection as projection

    now = datetime(2026, 12, 19, tzinfo=timezone.utc)
    waves = [[11, 1, 'wave-11']]
    rates = [[1, 80., 'CONFIGURED_LIMIT']]
    slow = projection.empty(now, waves, rates, 100.)
    fast = projection.empty(now, waves, rates, 900.)
    assert slow == fast
    assert 'baseline_bps' not in slow


def test_exact_private_manifest_is_idempotent_and_cohort_stays_unapproved(
        frozen_queue, monkeypatch):
    engine = frozen_queue
    if engine.dialect.name != 'postgresql':
        pytest.skip('Raw reference admission is intentionally PostgreSQL-only')
    generation = start(engine)
    complete(engine, limit=8)
    _install(engine)
    monkeypatch.setattr(composition, '_evidence',
                        lambda *_args, **_kwargs: _evidence())
    monkeypatch.setattr(composition, '_lock_object',
                        lambda *_args, **_kwargs: None)
    monkeypatch.setattr(composition, '_recheck_evidence',
                        lambda *_args, **_kwargs: None)
    execution = 'b' * 32

    first = unit(engine, lambda connection, current: composition.compose(
        connection, current, 1, 2, execution, generation))
    again = unit(engine, lambda connection, current: composition.compose(
        connection, current, 1, 2, execution, generation))
    assert again == first
    assert first['scope'] == 'BOARD_COMPOSITION_EXPERIMENTAL'
    assert first['coverage_verified'] is False
    assert first['reader_approved'] is False
    assert first['commit_fenced'] is False

    partial = unit(engine, lambda connection, current:
                   composition.cohort_status(connection, current, generation))
    assert partial == dict(scope='BOARD_COMPOSITION_EXPERIMENTAL', complete=False,
                           missing_wave_ids=[3], commit_fenced=False,
                           coverage_verified=False,
                           reader_approved=False)

    unit(engine, lambda connection, current: composition.compose(
        connection, current, 1, 3, execution, generation))
    complete_status = unit(engine, lambda connection, current:
                           composition.cohort_status(connection, current, generation))
    assert complete_status['complete'] is True
    assert complete_status['missing_wave_ids'] == []
    assert complete_status['commit_fenced'] is False
    assert complete_status['coverage_verified'] is False
    assert complete_status['reader_approved'] is False


def test_unknown_or_changed_manifest_is_preserved_and_rejected(frozen_queue, monkeypatch):
    engine = frozen_queue
    if engine.dialect.name != 'postgresql':
        pytest.skip('Raw reference admission is intentionally PostgreSQL-only')
    generation = start(engine)
    complete(engine, limit=8)
    _install(engine)
    monkeypatch.setattr(composition, '_evidence',
                        lambda *_args, **_kwargs: _evidence())
    monkeypatch.setattr(composition, '_lock_object',
                        lambda *_args, **_kwargs: None)
    monkeypatch.setattr(composition, '_recheck_evidence',
                        lambda *_args, **_kwargs: None)
    execution = 'b' * 32
    unit(engine, lambda connection, current: composition.compose(
        connection, current, 1, 2, execution, generation))
    with engine.begin() as connection:
        original = connection.scalar(composition.manifests.select()
            .with_only_columns(composition.manifests.c.manifest_json))
        damaged = json.loads(original)
        damaged['reader_approved'] = True
        connection.execute(update(composition.manifests).values(
            manifest_json=json.dumps(damaged, sort_keys=True, separators=(',', ':'))))
    with pytest.raises(raw.Unavailable, match='BOARD_COMPOSITION_CONFLICT_PRESERVED'):
        unit(engine, lambda connection, current: composition.compose(
            connection, current, 1, 2, execution, generation))
    with engine.connect() as connection:
        assert json.loads(connection.scalar(composition.manifests.select()
            .with_only_columns(composition.manifests.c.manifest_json)))['reader_approved'] is True


def test_future_private_schema_is_not_adopted(frozen_queue):
    engine = frozen_queue
    _install(engine)
    with engine.begin() as connection:
        connection.execute(text(
            'ALTER TABLE console_board_composition_manifests ADD COLUMN future INTEGER'))
        with pytest.raises(raw.Unavailable, match='BOARD_COMPOSITION_SCHEMA_INCOMPATIBLE'):
            composition.preflight(connection, mandatory=True)


def test_reference_disagreement_cannot_form_evidence(monkeypatch):
    current = {'tenant_id': 'coherent', 'generation': 'a' * 32}
    checkpoint = {'checkpoint_json': 'first', 'guard_digest': 'c' * 64}
    verification = {'checkpoint_json': 'second', 'stamp_json': '{"epoch":1}'}
    monkeypatch.setattr(objects, '_read', lambda *_args, **_kwargs: checkpoint)
    monkeypatch.setattr(objects, '_decode', lambda *_args, **_kwargs: {'done': True})
    monkeypatch.setattr(attempts, '_read', lambda *_args, **_kwargs: checkpoint)
    monkeypatch.setattr(attempts, '_decode', lambda *_args, **_kwargs: {'done': True})
    monkeypatch.setattr(tasks, '_read', lambda *_args, **_kwargs: checkpoint)
    monkeypatch.setattr(tasks, '_decode', lambda *_args, **_kwargs: {'done': True})
    monkeypatch.setattr(attempt_verify, '_row', lambda *_args, **_kwargs: verification)
    monkeypatch.setattr(attempt_verify, '_decode',
                        lambda *_args, **_kwargs: ({'source_id': 1}, {'done': True}))
    monkeypatch.setattr(task_verify, '_row', lambda *_args, **_kwargs: verification)
    monkeypatch.setattr(task_verify, '_decode',
                        lambda *_args, **_kwargs: ({'source_id': 1}, {'done': True}))
    monkeypatch.setattr(attempt_verify, '_live', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(task_verify, '_live', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(objects, 'compare_object_times',
                        lambda *_args, **_kwargs: {'agreement': True})
    monkeypatch.setattr(attempts, 'compare',
                        lambda *_args, **_kwargs: {'agreement': False})
    monkeypatch.setattr(attempt_verify, 'compare',
                        lambda *_args, **_kwargs: {'agreement': True})
    monkeypatch.setattr(tasks, 'compare',
                        lambda *_args, **_kwargs: {'agreement': True})
    monkeypatch.setattr(task_verify, 'compare',
                        lambda *_args, **_kwargs: {'agreement': True})
    with pytest.raises(raw.Unavailable, match='BOARD_COMPOSITION_REFERENCE_DISAGREEMENT'):
        composition._evidence(None, current, 1, 2, 'b' * 32)


def test_real_root_references_compose_with_sealed_forecast_without_substitutions(
        pipeline_postgres, monkeypatch):
    """Exercise the complete private chain with real originals and replays."""
    from app import console_flight_board_epoch as board_epoch
    from app import console_flight_board_attempt_epoch as attempt_epoch
    from app import console_flight_board_task_epoch as task_epoch
    from app import console_source_raw_closure as closure
    from app import console_source_raw_preparation as preparation

    engine, factory, _project, source = pipeline_postgres
    waves, object_ids, at = seed(factory, source)
    _tasks(factory, waves)
    with factory.begin() as session:
        session.add(main.RestoreAttempt(wave_id=waves[0], aws_region='us-east-1',
                                        created_at=at))
        session.add(main.TransferQueueItem(source_id=source, wave_id=waves[0],
            object_id=object_ids[-1], size_bytes=40, state='READY',
            priority_score=10, available_at=at))
    settle(engine)

    with engine.begin() as connection:
        objects.metadata.create_all(connection)
        attempts.metadata.create_all(connection)
        attempt_verify.metadata.create_all(connection)
        tasks.metadata.create_all(connection)
        task_verify.metadata.create_all(connection)
        board_requests.metadata.create_all(connection)
        composition.metadata.create_all(connection)
        board_control.install_inactive(connection)
        from test_console_flight_scope_real_postgres import _install_scope_storage
        _install_scope_storage(connection, rm.state(connection))
        board_control.configure(connection, enabled=True, interval_seconds=30,
            work_budget=40, budget_milliseconds=2000, actor=1)
    preparation.request(engine)
    for _ in range(100):
        with root(engine) as (connection, current):
            preparation.advance(connection, current, limit=100)
        with engine.connect() as connection:
            if preparation.ready(connection, rm.state(connection)):
                break
    else:
        pytest.fail('Raw global preparation did not finish')
    with root(engine) as (connection, _current):
        raw.prime_groups(connection, [('wave-objects', wave) for wave in waves])
        board_epoch.install(connection)
        board_epoch.prepare_anchor_storage(connection)
        attempt_epoch.install(connection)
        task_epoch.install(connection)
    ack(engine)
    closure.request(engine, source)
    assert drive(engine, limit=20)['closure_complete']
    with root(engine) as (connection, current):
        receipt = closure.receipt(connection, current, source)
    execution = receipt['execution_id']

    with root(engine) as (connection, current):
        requested = board_requests.request(connection, current, source, waves[0])
        assert requested['execution_id'] == execution
    phases = []
    for _ in range(160):
        with root(engine) as (connection, current):
            step = board_requests.advance(connection, current, 20)
        phases.append(step['phase'])
        if step['phase'] == 'REPLAY_PENDING':
            assert drain(engine, limit=20) >= 1
        elif step['phase'] == 'REFERENCES_DONE':
            assert step['attempt_comparison']['agreement']
            assert step['task_comparison']['agreement']
            break
    else:
        pytest.fail(f'Durable board references did not converge: {phases[-20:]}')
    assert 'OBJECTS_COMPARED' in phases
    assert 'ATTEMPTS_COMPARED' in phases
    assert 'TASKS_COMPARED' in phases
    assert 'ATTEMPT_RECHECK_STARTED' in phases
    with root(engine) as (connection, current):
        saved = board_requests._decode(board_requests._row(
            connection, current, source, waves[0]), current)
        assert saved['phase'] == 'CAPTURE_START' and saved['state'] == 'WORKING'
        assert attempt_verify.compare(connection, current, source, waves[0],
                                      execution)['agreement']
        assert task_verify.compare(connection, current, source, waves[0],
                                   execution)['agreement']

    # Produce a certified same-point capacity input and a real protocol-2
    # lane/forecast after all replay has settled.  No caller supplies rates or
    # names to the request.
    settle(engine)
    with root(engine) as (connection, current):
        waiting = board_requests.advance(connection, current, 8, stable_root=False)
        assert waiting['phase'] == 'CAPACITY_STABILITY_WAIT' and waiting['used'] == 0
    private_phases=[]
    for _ in range(240):
        turn=rm.consume(engine,batch_size=40,budget_seconds=30,
            _board_requests=True,_board_finalize=False)
        private=turn.get('board_request')
        if private is None:continue
        private_phases.append(private['phase'])
        if private['phase']=='CAPACITY_STARTED':break
    else:pytest.fail(f'Automatic capacity did not start: {private_phases[-30:]}')
    # Every dedicated page yields at its Root revision.  The immutable
    # copy-on-write capture remains resumable after ordinary Root work advances
    # that revision; it is not restarted or silently replaced.
    with root(engine) as (connection, current):
        assert board_requests.lane_work_pending(connection, current) is False
    with engine.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id == 1)
                           .values(version=rm.control.c.version + 1))
    with root(engine) as (connection,current):
        assert board_requests.lane_work_pending(connection, current) is True
        capacity_resume=board_requests.advance(connection,current,8,
                                                dedicated=True)
        assert capacity_resume['phase'] in ('CAPACITY_BUILD','CAPACITY_READY')
        assert capacity_resume['request_phase'] in ('CAPACITY_BUILD','LANE_START')
    for _ in range(240):
        turn=rm.consume(engine,batch_size=40,budget_seconds=30,
            _board_requests=True,_board_finalize=False)
        private=turn.get('board_request')
        if private is None:continue
        private_phases.append(private['phase'])
        if private['phase']=='LANE_STARTED':
            first_lane_generation=private['lane_generation'];break
    else:pytest.fail(f'Automatic capacity did not start lane: {private_phases[-30:]}')
    assert {'CAPTURE_STARTED','CAPTURE_READY','CAPACITY_STARTED','CAPACITY_READY'} <= set(private_phases)
    # The lane has its own frontiers and before-images too.  It yields once at
    # the admission revision, then resumes the same generation after unrelated
    # Root publication instead of monopolizing the global cycle.
    with root(engine) as (connection, current):
        assert board_requests.lane_work_pending(connection, current) is False
    with engine.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id == 1)
                           .values(version=rm.control.c.version + 1))
    with root(engine) as (connection, current):
        assert board_requests.lane_work_pending(connection, current) is True
        resumed = board_requests.advance(connection, current, 8,
                                          dedicated=True)
        assert resumed['phase'] in ('LANE_BUILD','LANE_READY')
        assert connection.scalar(select(lane_builds.jobs.c.state).where(
            lane_builds.jobs.c.generation == first_lane_generation)) != 'ABORTED'
    for _ in range(240):
        turn = rm.consume(engine, batch_size=40, budget_seconds=30,
                          _board_requests=True, _board_finalize=False)
        lane = turn.get('board_request')
        if lane is None:
            continue
        assert turn['board_composition_processed'] == lane['used']
        assert (turn['processed'] + turn['inventory_processed']
                + turn['board_composition_processed']) <= 40
        if lane['phase'] == 'LANE_READY':
            lane_generation = lane['lane_generation']
            break
        assert lane['phase'] in ('CAPTURE_STARTED','CAPTURE_BUILD','CAPTURE_READY',
            'CAPACITY_STARTED','CAPACITY_BUILD','CAPACITY_READY',
            'LANE_STARTED','LANE_BUILD')
    else:
        pytest.fail('Durable private lane did not finish')
    def reject_completion(_connection, _current, _manifest):
        raise raw.Unavailable('TEST_REQUEST_COMPLETION_REJECTED')
    with pytest.raises(raw.Unavailable, match='TEST_REQUEST_COMPLETION_REJECTED'):
        composition.compose_fenced_in_own_transaction(engine, source, waves[0],
            execution, lane_generation, budget_seconds=10,
            _after_compose=reject_completion)
    with root(engine) as (connection, current):
        preserved = board_requests._decode(board_requests._row(
            connection, current, source, waves[0]), current)
        assert preserved['phase'] == 'COMPOSE_REQUIRED'
        assert composition._read(connection, source, waves[0]) is None
        # A retained request from another physical namespace must never be
        # selected by the active tenant's automatic finalizer.
        connection.execute(board_requests.requests.insert().values(
            **{key:value for key,value in dict(preserved).items()
               if key in board_requests.requests.c and key!='tenant_id'},
            tenant_id='retired'))
    with engine.connect() as writer:
        transaction = writer.begin()
        writer.execute(text('UPDATE tasks SET state=state WHERE wave_id=:wave'),
                       {'wave': waves[0]})
        retry_turn = rm.consume(engine, batch_size=40, budget_seconds=10,
                                _board_requests=True)
        assert retry_turn['board_finalization'] == dict(state='RETRY',
            reason_code='BOARD_COMPOSITION_FENCE_BUSY',
            coverage_verified=False, reader_approved=False)
        transaction.rollback()
    with root(engine) as (connection, current):
        preserved = board_requests._decode(board_requests._row(
            connection, current, source, waves[0]), current)
        assert preserved['phase'] == 'COMPOSE_REQUIRED'
        assert composition._read(connection, source, waves[0]) is None
    completion_turn = rm.consume(engine, batch_size=40, budget_seconds=10,
                                 _board_requests=True)
    result = completion_turn['board_finalization']
    manifest = result['manifest']
    assert result['commit_fenced'] is True
    assert result['finalized']['phase'] == 'DONE'
    assert manifest['scope'] == 'BOARD_COMPOSITION_COMMIT_FENCED_EXPERIMENTAL'
    assert manifest['coverage_verified'] is False
    assert manifest['reader_approved'] is False
    assert manifest['commit_fenced'] is True
    with root(engine) as (connection, current):
        completed = board_requests._decode(board_requests._row(
            connection, current, source, waves[0]), current)
        assert completed['phase'] == 'DONE' and completed['state'] == 'DONE'
        assert connection.scalar(select(board_requests.requests.c.state).where(
            board_requests.requests.c.tenant_id=='retired',
            board_requests.requests.c.source_id==source,
            board_requests.requests.c.wave_id==waves[0]))=='WORKING'
    status = unit(engine, lambda connection, current:
                  composition.cohort_status(connection, current, lane_generation))
    assert status == dict(scope='BOARD_COMPOSITION_EXPERIMENTAL', complete=True,
                          missing_wave_ids=[], commit_fenced=True,
                          coverage_verified=False,
                          reader_approved=False)
    with engine.connect() as writer:
        transaction = writer.begin()
        writer.execute(text('UPDATE tasks SET state=state WHERE wave_id=:wave'),
                       {'wave': waves[0]})
        with pytest.raises(raw.Unavailable,
                           match='BOARD_COMPOSITION_FENCE_BUSY'):
            coverage.assess_fenced_in_own_transaction(
                engine, lane_generation, budget_seconds=10)
        transaction.rollback()
    with pytest.raises(raw.Unavailable,
                       match='BOARD_COVERAGE_IDLE_INCOMPLETE'):
        coverage.assess_fenced_in_own_transaction(
            engine, lane_generation, budget_seconds=10)
    for _ in range(240):
        rm.consume(engine,batch_size=40,budget_seconds=30,
                   _board_requests=True,_board_finalize=False)
        try:
            idle_values=unit(engine,lambda connection,current:
                idle_builds.attached_results(
                    connection,current,lane_generation))
        except rm.ProjectionUnavailable:
            continue
        break
    else:pytest.fail('Attached idle evidence did not finish')
    assert {item['source_id'] for item in idle_values}=={source}
    audited = coverage.assess_fenced_in_own_transaction(
        engine, lane_generation, budget_seconds=10)
    assert audited['scope'] == coverage.SCOPE
    assert audited['historical_coverage_verified'] is True
    assert audited['coverage_verified'] is False
    assert audited['reader_approved'] is False
    assert audited['covered'] == list(coverage.COVERED)
    assert audited['not_covered'] == list(coverage.NOT_COVERED)
    assert [(item['source_id'], item['wave_id'])
            for item in audited['evidence']] == [(source, waves[0])]
    # A request or manifest bound to the sealed lane but absent from its
    # immutable cohort invalidates the audit.  The private reader must not
    # silently ignore retained or partially-published bindings.
    extra_source = source + 900000
    extra_wave = waves[0] + 900000
    with root(engine) as (connection, current):
        request_row = dict(connection.execute(select(board_requests.requests)
            .where(board_requests.requests.c.tenant_id == current['tenant_id'],
                   board_requests.requests.c.source_id == source,
                   board_requests.requests.c.wave_id == waves[0])).mappings().one())
        request_row.update(source_id=extra_source, wave_id=extra_wave)
        connection.execute(board_requests.requests.insert().values(**request_row))
    with pytest.raises(raw.Unavailable,
                       match='BOARD_COVERAGE_REQUEST_COHORT_CHANGED'):
        coverage.assess_fenced_in_own_transaction(
            engine, lane_generation, budget_seconds=10)
    with engine.begin() as connection:
        connection.execute(board_requests.requests.delete().where(
            board_requests.requests.c.tenant_id == request_row['tenant_id'],
            board_requests.requests.c.source_id == extra_source,
            board_requests.requests.c.wave_id == extra_wave))

    with engine.begin() as connection:
        manifest_row = dict(connection.execute(select(composition.manifests)
            .where(composition.manifests.c.source_id == source,
                   composition.manifests.c.wave_id == waves[0])).mappings().one())
        manifest_row.update(source_id=extra_source, wave_id=extra_wave)
        connection.execute(composition.manifests.insert().values(**manifest_row))
    with pytest.raises(raw.Unavailable,
                       match='BOARD_COVERAGE_MANIFEST_COHORT_CHANGED'):
        coverage.assess_fenced_in_own_transaction(
            engine, lane_generation, budget_seconds=10)
    with engine.begin() as connection:
        connection.execute(composition.manifests.delete().where(
            composition.manifests.c.source_id == extra_source,
            composition.manifests.c.wave_id == extra_wave))

    with engine.begin() as connection:
        board_control.configure(connection, enabled=False,
            interval_seconds=30, work_budget=40,
            budget_milliseconds=2000, actor=1)
    with pytest.raises(raw.Unavailable, match='BOARD_COVERAGE_DISABLED'):
        coverage.assess_fenced_in_own_transaction(
            engine, lane_generation, budget_seconds=10)

    # An already-running operational trigger owns ROW EXCLUSIVE on the raw
    # change table, so the experimental fence fails quickly and changes no
    # manifest. The writer is rolled back; no lease or domain state is altered.
    with engine.connect() as writer:
        transaction = writer.begin()
        writer.execute(text('UPDATE tasks SET state=state WHERE wave_id=:wave'),
                       {'wave': waves[0]})
        with pytest.raises(raw.Unavailable, match='BOARD_COMPOSITION_FENCE_BUSY'):
            composition.compose_fenced_in_own_transaction(engine, source,
                waves[0], execution, lane_generation, budget_seconds=10)
        transaction.rollback()

    # Once the fence is held, a new operational trigger cannot write its raw
    # receipt before the manifest transaction commits. A short lock timeout is
    # used only by this disposable writer to make the ordering observable.
    entered = Event()
    release = Event()
    original = composition._compose
    def pause_after_validation(*args, **kwargs):
        value = original(*args, **kwargs)
        entered.set()
        assert release.wait(5)
        return value
    with monkeypatch.context() as changes:
        changes.setattr(composition, '_compose', pause_after_validation)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(composition.compose_fenced_in_own_transaction,
                engine, source, waves[0], execution, lane_generation,
                budget_seconds=10)
            assert entered.wait(5)
            with engine.connect() as writer:
                transaction = writer.begin()
                writer.execute(text("SET LOCAL lock_timeout='200ms'"))
                with pytest.raises(DBAPIError) as blocked:
                    writer.execute(text(
                        'UPDATE tasks SET state=state WHERE wave_id=:wave'),
                        {'wave': waves[0]})
                assert getattr(blocked.value.orig, 'sqlstate', None) == '55P03'
                transaction.rollback()
            release.set()
            fenced = future.result(timeout=10)
    assert fenced['commit_fenced'] is True
    assert fenced['reader_approved'] is False


def test_four_sources_finish_under_capture_failure_and_unrelated_write_pressure(
        pipeline_postgres):
    """Exercise a full private cohort above every bounded page size."""
    from app import console_flight_board_epoch as board_epoch
    from app import console_flight_board_attempt_epoch as attempt_epoch
    from app import console_flight_board_task_epoch as task_epoch
    from app import console_source_raw_closure as closure
    from app import console_source_raw_preparation as preparation
    from app import console_source_series_inputs as source_capture

    engine, factory, project, first_source = pipeline_postgres
    with factory.begin() as session:
        session.get(main.Source, first_source).completion_estimate_json = json.dumps(
            {'link_mbps': 125.})
        peers = [main.Source(name=f'private-fair-{index}',
            s3_bucket=f'fair-{index}', aws_region='us-east-1',
            destination_bucket=f'fair-{index}', migration_project_id=project,
            status='DISCOVERED', completion_estimate_json=json.dumps(
                {'link_mbps': configured}))
            for index, configured in enumerate((300., 600., 900.), start=2)]
        noise = main.Source(name='private-fair-noise', s3_bucket='fair-noise',
            aws_region='us-east-1', destination_bucket='fair-noise',
            migration_project_id=project, status='DISCOVERED')
        session.add_all([*peers, noise]); session.flush()
        peer_sources = [source.id for source in peers]
        noise_source = noise.id
        noise_wave = main.Wave(source_id=noise_source, name='fair-noise-0',
            status='RESTORING', planner_mode='DYNAMIC', max_bytes=100,
            restore_days=3, restore_tier='BULK')
        session.add(noise_wave); session.flush(); noise_wave_id = noise_wave.id
        session.add(main.ObjectRecord(source_id=noise_source,
            wave_id=noise_wave_id, object_key='noise', state='DISCOVERED',
            size_bytes=1))

    first_waves, first_objects, at = seed(factory, first_source)
    seeded = [(first_source, first_waves, first_objects)]
    for source in peer_sources:
        waves, values, _ = seed(factory, source)
        seeded.append((source, waves, values))
    for _source, waves, _values in seeded:
        _tasks(factory, waves)
    targets = [(source, waves[0], values[-1])
               for source, waves, values in seeded]
    with factory.begin() as session:
        for source, wave, object_id in targets:
            session.add(main.RestoreAttempt(wave_id=wave,
                aws_region='us-east-1', created_at=at))
            session.add(main.TransferQueueItem(source_id=source, wave_id=wave,
                object_id=object_id, size_bytes=40, state='READY',
                priority_score=10, available_at=at))
            # Cross the private page limit in objects, queue rows and segments
            # for every source.  This is still a bounded synthetic fixture, not
            # a production-scale benchmark.
            extra_objects = [main.ObjectRecord(source_id=source, wave_id=wave,
                object_key=f'fair-{source}-{index}', state='TRANSFERRED',
                size_bytes=1000 + index, restored_at=at,
                transfer_started_at=at + timedelta(seconds=index),
                transferred_at=at + timedelta(seconds=index + 1))
                for index in range(65)]
            session.add_all(extra_objects); session.flush()
            extra_queue = [main.TransferQueueItem(source_id=source, wave_id=wave,
                object_id=obj.id, size_bytes=obj.size_bytes, state='TRANSFERRED',
                priority_score=10, available_at=at,
                transferred_at=at + timedelta(seconds=index + 1))
                for index, obj in enumerate(extra_objects)]
            session.add_all(extra_queue); session.flush()
            session.add_all([main.TransferLaneSegment(source_id=source,
                wave_id=wave, queue_item_id=item.id,
                started_at=at + timedelta(seconds=index),
                completed_at=at + timedelta(seconds=index + 1),
                bytes_transferred=item.size_bytes,
                exit_reason='OCI delivery accepted with cryptographic evidence')
                for index, item in enumerate(extra_queue)])
    settle(engine, max_turns=500)

    with engine.begin() as connection:
        objects.metadata.create_all(connection)
        attempts.metadata.create_all(connection)
        attempt_verify.metadata.create_all(connection)
        tasks.metadata.create_all(connection)
        task_verify.metadata.create_all(connection)
        board_requests.metadata.create_all(connection)
        composition.metadata.create_all(connection)
        from test_console_flight_scope_real_postgres import _install_scope_storage
        _install_scope_storage(connection, rm.state(connection))
    preparation.request(engine)
    for _ in range(160):
        with root(engine) as (connection, current):
            preparation.advance(connection, current, limit=100)
        with engine.connect() as connection:
            if preparation.ready(connection, rm.state(connection)):
                break
    else:
        pytest.fail('Raw global preparation did not finish for four sources')
    with root(engine) as (connection, _current):
        raw.prime_groups(connection, [('wave-objects', wave)
            for _source, waves, _values in seeded for wave in waves])
        board_epoch.install(connection)
        board_epoch.prepare_anchor_storage(connection)
        attempt_epoch.install(connection)
        task_epoch.install(connection)
    ack(engine)
    for source, _wave, _object in targets:
        closure.request(engine, source)
    for _ in range(500):
        closure_step(engine, limit=40)
        with engine.connect() as connection:
            current = rm.state(connection)
            if all(closure.ready(connection, current, source)
                   for source, _wave, _object in targets):
                break
    else:
        pytest.fail('All source closures did not become ready')

    with root(engine) as (connection, current):
        for source, wave, _object in targets:
            board_requests.request(connection, current, source, wave)
    for _ in range(500):
        with root(engine) as (connection, current):
            step = board_requests.advance(connection, current, 30)
        if step['phase'] == 'REPLAY_PENDING':
            assert drain(engine, limit=40) >= 1
        with root(engine) as (connection, current):
            phases = [board_requests._decode(board_requests._row(
                connection, current, source, wave), current)['phase']
                for source, wave, _object in targets]
        if phases == ['CAPTURE_START'] * len(targets):
            break
    else:
        pytest.fail(f'All requests did not finish references: {phases}')
    settle(engine)

    # A global capture owned by another source makes both private requests
    # yield; neither may hide or replace the existing before-image head.
    with root(engine) as (connection, current):
        occupied = source_capture.begin(connection, current, noise_source)
    blocked = rm.consume(engine, batch_size=40, budget_seconds=30,
                         _board_requests=True, _board_finalize=False)
    assert blocked.get('board_request') is None
    with root(engine) as (connection, current):
        source_capture.abort(connection, current, occupied['generation'],
                             RuntimeError('controlled occupied capture'))

    # Abort the first request-owned capture after admission. The other request
    # remains eligible, and the failed owner must later restart from CAPTURE_START.
    failed_source = failed_generation = None
    for _ in range(160):
        turn = rm.consume(engine, batch_size=40, budget_seconds=30,
                          _board_requests=True, _board_finalize=False)
        private = turn.get('board_request')
        if private and private['phase'] == 'CAPTURE_STARTED':
            failed_source = private['source_id']
            failed_generation = private['capacity_generation']
            break
    assert failed_source in {source for source, _wave, _object in targets}
    with root(engine) as (connection, current):
        source_capture.abort(connection, current, failed_generation,
                             RuntimeError('controlled request capture failure'))
    recovered_failure = False
    for _ in range(240):
        turn = rm.consume(engine, batch_size=40, budget_seconds=30,
                          _board_requests=True, _board_finalize=False)
        private = turn.get('board_request')
        if (private and private.get('source_id') == failed_source
                and private['phase'] == 'CAPACITY_RESTART_REQUIRED'):
            recovered_failure = True
            break
    assert recovered_failure

    with engine.connect() as connection:
        start_version = rm.state(connection)['version']
    seen = {source: [] for source, _wave, _object in targets}
    private_order = []
    noise_writes = 0
    contention_checked = False
    contention_retries = 0
    final_cycle = None
    for cycle in range(600):
        if cycle % 4 == 0:
            with factory.begin() as session:
                session.get(main.Wave, noise_wave_id).name = f'fair-noise-{cycle + 1}'
            noise_writes += 1
        turn = rm.consume(engine, batch_size=40, budget_seconds=30,
                          _board_requests=True,
                          _board_finalize=contention_checked)
        private = turn.get('board_request')
        if private and private.get('source_id') in seen:
            source = private['source_id']
            seen[source].append(cycle); private_order.append(source)
        with root(engine) as (connection, current):
            rows = [board_requests._decode(board_requests._row(
                connection, current, source, wave), current)
                for source, wave, _object in targets]
            states = [row['state'] for row in rows]
            phases = [row['phase'] for row in rows]
        if not contention_checked and 'COMPOSE_REQUIRED' in phases:
            # Keep one operational writer active across two finalization
            # attempts. Both must retry quickly, preserving the request and
            # its manifest absence until the writer rolls back.
            with engine.connect() as writer:
                transaction = writer.begin()
                writer.execute(text('UPDATE tasks SET state=state WHERE wave_id=:wave'),
                               {'wave': targets[0][1]})
                for _ in range(2):
                    retry = rm.consume(engine, batch_size=40, budget_seconds=10,
                                       _board_requests=True)
                    assert retry['board_finalization'] == dict(state='RETRY',
                        reason_code='BOARD_COMPOSITION_FENCE_BUSY',
                        coverage_verified=False, reader_approved=False)
                    contention_retries += 1
                transaction.rollback()
            contention_checked = True
        if states == ['DONE'] * len(targets):
            final_cycle = cycle
            break
    assert final_cycle is not None,(states,phases,private_order[-20:])
    assert noise_writes >= 2
    assert contention_checked and contention_retries == 2
    assert all(len(cycles) >= 2 for cycles in seen.values())
    gaps = {source: max([b - a for a, b in zip(cycles, cycles[1:])]
                        + [final_cycle - cycles[-1]])
            for source, cycles in seen.items()}
    assert max(gaps.values()) < 200, gaps
    longest_private_streak = 1
    current_streak = 1
    for previous, source in zip(private_order, private_order[1:]):
        current_streak = current_streak + 1 if source == previous else 1
        longest_private_streak = max(longest_private_streak, current_streak)
    assert longest_private_streak < 30, private_order
    with root(engine) as (connection, current):
        assert current['version'] > start_version
        lane_generations = set()
        configured_limits = set()
        for source, wave, _object in targets:
            row = board_requests._decode(board_requests._row(
                connection, current, source, wave), current)
            assert row['state'] == row['phase'] == 'DONE'
            lane_generations.add(row['lane_generation'])
            configured_limits.add(json.loads(row['basis_json'])['configured_mbps'])
            assert composition._read(connection, source, wave) is not None
        assert len(lane_generations) == 1
        assert configured_limits == {125., 300., 600., 900.}
    shared_lane=lane_generations.pop()
    for _ in range(500):
        rm.consume(engine,batch_size=40,budget_seconds=30,
                   _board_requests=True,_board_finalize=False)
        try:
            idle_values=unit(engine,lambda connection,current:
                idle_builds.attached_results(connection,current,shared_lane))
        except rm.ProjectionUnavailable:
            continue
        break
    else:pytest.fail('Four-source idle companions did not finish')
    assert {item['source_id'] for item in idle_values}=={
        source for source,_wave,_object in targets}
