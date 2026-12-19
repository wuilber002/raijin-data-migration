"""Private lane/reference composition remains bounded and unapproved."""
from concurrent.futures import ThreadPoolExecutor
import json
from threading import Event

import pytest
from sqlalchemy import text, update
from sqlalchemy.exc import DBAPIError

from app import console_flight_board_composition as composition
from app import console_flight_board_reference_jobs as objects
from app import console_flight_board_attempt_jobs as attempts
from app import console_flight_board_attempt_verify as attempt_verify
from app import console_flight_board_task_jobs as tasks
from app import console_flight_board_task_verify as task_verify
from app import console_source_raw_epochs as raw
from app import console_read_models as rm
from app import main
from test_console_board_task_reference import _tasks
from test_console_flight_board_inputs import seed
from test_console_flight_lane_builds import coherent_model, complete, unit
from test_console_flight_queue_frames import frozen_queue, start
from test_console_read_models import settle
from test_console_pipeline_statistics import pipeline_postgres
from test_console_source_raw_closure import ack, drive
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
    from app import console_flight_queue_frames as frames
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
        composition.metadata.create_all(connection)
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

    for _ in range(20):
        with root(engine) as (connection, current):
            step = objects.prepare_object_unit(connection, current, source, waves[0],
                work_budget=20, budget_seconds=2.)
        if step['phase'] == 'OBJECTS_DONE':
            break
    else:
        pytest.fail('Real object reference did not finish')

    for _ in range(40):
        with root(engine) as (connection, current):
            step = attempt_verify.prepare_unit(connection, current, source, waves[0],
                execution, work_budget=10)
        if step['phase'] == 'REPLAY_PENDING':
            assert drain(engine, limit=20) >= 1
        elif step['phase'] == 'ATTEMPTS_COMPARED':
            assert step['comparison']['agreement']
            assert step['projection']['agreement']
            break
    else:
        pytest.fail('Real attempt references did not converge')

    for _ in range(40):
        with root(engine) as (connection, current):
            step = task_verify.prepare_unit(connection, current, source, waves[0],
                execution, work_budget=10)
        if step['phase'] == 'REPLAY_PENDING':
            assert drain(engine, limit=20) >= 1
        elif step['phase'] == 'TASKS_COMPARED':
            assert step['comparison']['agreement']
            assert step['projection']['agreement']
            break
    else:
        pytest.fail('Real task references did not converge')

    # Task enrollment legitimately advanced the shared source epoch.  Refresh
    # only the attempt verifier; the immutable first pass remains unchanged.
    with root(engine) as (connection, current):
        with pytest.raises(raw.Unavailable, match='VERIFY_CHANGED'):
            attempt_verify.compare(connection, current, source, waves[0], execution)
        attempt_verify.restart_changed(connection, current, source, waves[0], execution,
                                       work_budget=2)
    for _ in range(20):
        with root(engine) as (connection, current):
            page = attempt_verify.advance(connection, current, source, waves[0],
                execution, work_budget=10)
        if page['state']['done']:
            break
    else:
        pytest.fail('Refreshed attempt verifier did not finish')
    with root(engine) as (connection, current):
        assert attempt_verify.compare(connection, current, source, waves[0],
                                      execution)['agreement']
        assert task_verify.compare(connection, current, source, waves[0],
                                   execution)['agreement']

    # Seal a real protocol-2 lane/forecast after all replay has settled, so its
    # source version is the same Root point consumed by the composition.
    settle(engine)
    def begin_forecast(connection, current):
        basis = dict(tenant=current['tenant_id'], generation=current['generation'],
            version=current['version'], configured_mbps=0,
            waves=[[waves[0], source, 'composition-wave']],
            rates=[[source, 1., 'DURABLE_LANE_HISTORY']])
        return frames.begin(connection, current, [waves[0]], basis)

    lane_generation = unit(engine, begin_forecast)
    complete(engine, limit=8)
    result = composition.compose_fenced_in_own_transaction(engine, source,
        waves[0], execution, lane_generation, budget_seconds=10)
    manifest = result['manifest']
    assert result['commit_fenced'] is True
    assert manifest['scope'] == 'BOARD_COMPOSITION_COMMIT_FENCED_EXPERIMENTAL'
    assert manifest['coverage_verified'] is False
    assert manifest['reader_approved'] is False
    assert manifest['commit_fenced'] is True
    status = unit(engine, lambda connection, current:
                  composition.cohort_status(connection, current, lane_generation))
    assert status == dict(scope='BOARD_COMPOSITION_EXPERIMENTAL', complete=True,
                          missing_wave_ids=[], commit_fenced=True,
                          coverage_verified=False,
                          reader_approved=False)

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
