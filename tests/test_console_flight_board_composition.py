"""Private lane/reference composition remains bounded and unapproved."""
import json

import pytest
from sqlalchemy import text, update

from app import console_flight_board_composition as composition
from app import console_flight_board_reference_jobs as objects
from app import console_flight_board_attempt_jobs as attempts
from app import console_flight_board_attempt_verify as attempt_verify
from app import console_flight_board_task_jobs as tasks
from app import console_flight_board_task_verify as task_verify
from app import console_source_raw_epochs as raw
from test_console_flight_lane_builds import coherent_model, complete, unit
from test_console_flight_queue_frames import frozen_queue, start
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

    partial = unit(engine, lambda connection, current:
                   composition.cohort_status(connection, current, generation))
    assert partial == dict(scope='BOARD_COMPOSITION_EXPERIMENTAL', complete=False,
                           missing_wave_ids=[3], coverage_verified=False,
                           reader_approved=False)

    unit(engine, lambda connection, current: composition.compose(
        connection, current, 1, 3, execution, generation))
    complete_status = unit(engine, lambda connection, current:
                           composition.cohort_status(connection, current, generation))
    assert complete_status['complete'] is True
    assert complete_status['missing_wave_ids'] == []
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
