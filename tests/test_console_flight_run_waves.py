from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, select

from app import console_flight_dto_inputs as inputs
from app import console_flight_run_waves as run_waves
from app import console_read_facts as facts
from app import console_read_models as rm
from app import console_source_raw_epochs as raw


CURRENT = {'tenant_id': 'tenant-a', 'generation': 'a' * 32, 'version': 7}


def wave(source=10, run=20, status='RESTORING'):
    return inputs.encode('waves', {
        'source_id': source, 'name': 'wave-a', 'status': status,
        'created_at': '2026-12-19T00:00:00+00:00',
        'pipeline_run_id': run, 'planned_restore_at': None,
        'planned_transfer_start_at': None,
        'predicted_restore_first_seconds': None,
        'predicted_transfer_seconds': None, 'restore_observed_at': None,
        'first_restore_available_at': None,
        'last_restore_available_at': None,
        'transfer_observed_started_at': None,
        'transfer_observed_completed_at': None,
        'restore_submission_deadline_at': None, 'restore_tier': 'BULK',
        'planner_mode': 'DYNAMIC',
    })


def setup():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        run_waves.metadata.create_all(connection)
        rm.changes.create(connection)
        facts.checkpoint.create(connection)
        run_waves.request(connection, CURRENT)
    return engine


def test_applied_wave_ownership_is_exact_and_filtered():
    engine = setup()
    with engine.begin() as connection:
        assert run_waves.sync(connection, CURRENT, {
            ('waves', 1): wave(status='RESTORING'),
            ('waves', 2): wave(status='SCHEDULED'),
            ('waves', 3): wave(run=None),
        }) == 3
        connection.execute(facts.checkpoint.insert().values(
            tenant_id='tenant-a', entity_type='waves', cursor_id=3, done=True))
        assert run_waves.work_pending(connection, CURRENT)
        assert run_waves.advance(connection, CURRENT) == 1
        assert run_waves.advance(connection, CURRENT) == 0
        assert run_waves.run_rows(connection, CURRENT, 20) == [
            {'wave_id': 1, 'source_id': 10, 'status': 'RESTORING'},
            {'wave_id': 2, 'source_id': 10, 'status': 'SCHEDULED'},
        ]
        assert run_waves.run_rows(connection, CURRENT, 20,
                                  {'RESTORING'}) == [
            {'wave_id': 1, 'source_id': 10, 'status': 'RESTORING'}]


def test_completion_waits_for_applied_wave_replay_and_change_queue():
    engine = setup()
    with engine.begin() as connection:
        connection.execute(facts.checkpoint.insert().values(
            tenant_id='tenant-a', entity_type='waves', cursor_id=0, done=False))
        assert not run_waves.work_pending(connection, CURRENT)
        connection.execute(facts.checkpoint.update().values(done=True))
        connection.execute(rm.changes.insert().values(
            tenant_id='tenant-a', entity_type='waves', entity_id=1,
            bootstrap=True, queued_at=datetime.now(timezone.utc),
            changed_at=datetime.now(timezone.utc), source_id=10,
            previous_source_id=None))
        assert not run_waves.work_pending(connection, CURRENT)
        connection.execute(rm.changes.delete())
        assert run_waves.work_pending(connection, CURRENT)


def test_invalid_wave_packet_is_retained_and_blocks_readiness():
    engine = setup()
    with engine.begin() as connection:
        assert run_waves.sync(connection, CURRENT, {
            ('waves', 1): {'flight_dto_input_version': 999}}) == 1
        connection.execute(facts.checkpoint.insert().values(
            tenant_id='tenant-a', entity_type='waves', cursor_id=1, done=True))
        with pytest.raises(raw.Unavailable, match='INPUT_INCOMPATIBLE'):
            run_waves.advance(connection, CURRENT)
        assert connection.scalar(select(run_waves.rows.c.valid)) is False
        with pytest.raises(raw.Unavailable, match='NOT_READY'):
            run_waves.run_rows(connection, CURRENT, 20)


def test_delete_and_non_run_wave_remove_previous_owner():
    engine = setup()
    with engine.begin() as connection:
        run_waves.sync(connection, CURRENT, {('waves', 1): wave()})
        assert connection.scalar(select(run_waves.rows.c.wave_id)) == 1
        run_waves.sync(connection, CURRENT, {('waves', 1): wave(run=None)})
        assert connection.scalar(select(run_waves.rows.c.wave_id)) is None
        run_waves.sync(connection, CURRENT, {('waves', 1): wave()})
        run_waves.sync(connection, CURRENT, {('waves', 1): None})
        assert connection.scalar(select(run_waves.rows.c.wave_id)) is None


def test_partial_storage_fails_closed_without_repair():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        run_waves.rows.create(connection)
        with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
            run_waves.preflight(connection)
