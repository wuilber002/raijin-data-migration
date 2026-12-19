import json
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, event

from app import console_flight_board_attempt_jobs as attempts
from app import console_flight_board_attempt_reference as attempt_reference
from app import console_flight_board_attempt_verify as attempt_verify
from app import console_flight_board_reference as object_reference
from app import console_flight_board_reference_jobs as objects
from app import console_flight_board_task_jobs as tasks
from app import console_flight_board_task_reference as task_reference
from app import console_flight_board_task_verify as task_verify
from app import console_flight_dto_inputs as scalar_inputs
from app import console_flight_private_materials as materials
from app import console_read_models as rm
from app import console_source_raw_epochs as raw


NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
CURRENT = {'tenant_id': 'tenant-a', 'generation': 'a' * 32}
EXECUTION = 'b' * 32
GUARD = 'c' * 64


def scalar(kind, value):
    return json.dumps(scalar_inputs.encode(kind, value), sort_keys=True,
                      separators=(',', ':'))


def model():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        for table in (rm.ledger, objects.jobs, attempts.jobs,
                      attempt_verify.verifications, tasks.jobs,
                      task_verify.verifications):
            table.create(connection)
        rows = [
            ('sources', 2, {'name': 'source-a', 'migration_project_id': 3}),
            ('migration_projects', 3, {'name': 'project-a'}),
            ('waves', 1, {
                'source_id': 2, 'name': 'wave-a', 'status': 'TRANSFER_DRAINING',
                'created_at': NOW, 'pipeline_run_id': 4,
                'planned_restore_at': None, 'planned_transfer_start_at': None,
                'predicted_restore_first_seconds': 60,
                'predicted_transfer_seconds': 120,
                'restore_observed_at': None,
                'first_restore_available_at': None,
                'last_restore_available_at': None,
                'transfer_observed_started_at': None,
                'transfer_observed_completed_at': None,
                'restore_submission_deadline_at': None,
                'restore_tier': 'STANDARD', 'planner_mode': 'DYNAMIC',
            }),
            ('dynamic_pipeline_runs', 4, {'source_id': 2, 'status': 'RUNNING',
                'restore_tier': 'BULK', 'restore_days': 4,
                'scheduled_restores': True}),
        ]
        connection.execute(rm.ledger.insert(), [dict(tenant_id='tenant-a',
            entity_type=kind, entity_id=identity,
            payload_json=scalar(kind, value)) for kind, identity, value in rows])

        object_state = object_reference.advance(
            object_reference.initial(1, 1), [{
                'id': 1, 'wave_id': 1, 'size_bytes': 10,
                'restore_requested_at': NOW, 'restored_at': NOW,
                'transfer_started_at': NOW, 'transferred_at': NOW,
                'restore_expires_at': None,
            }], limit=2)
        connection.execute(objects.jobs.insert().values(source_id=2, wave_id=1,
            protocol=objects.PROTOCOL, tenant_id='tenant-a', generation='a' * 32,
            execution_id=EXECUTION, guard_digest=GUARD,
            checkpoint_json=object_reference.encode_checkpoint(object_state,
                generation='a' * 32, execution_id=EXECUTION)))

        attempt_state = attempt_reference.advance(
            attempt_reference.initial(1, 1),
            [{'id': 1, 'wave_id': 1, 'created_at': NOW}], limit=2)
        connection.execute(attempts.jobs.insert().values(source_id=2, wave_id=1,
            protocol=attempts.PROTOCOL, tenant_id='tenant-a', generation='a' * 32,
            execution_id=EXECUTION, enroll_attempts=True,
            checkpoint_json=attempt_reference.encode_checkpoint(attempt_state,
                generation='a' * 32, execution_id=EXECUTION)))

        task_state = task_reference.advance(task_reference.initial(1, 1),
            [{'id': 1, 'wave_id': 1, 'state': 'RUNNING'}], limit=2)
        connection.execute(tasks.jobs.insert().values(source_id=2, wave_id=1,
            protocol=tasks.PROTOCOL, tenant_id='tenant-a', generation='a' * 32,
            execution_id=EXECUTION, enroll_tasks=True,
            checkpoint_json=task_reference.encode_checkpoint(task_state,
                generation='a' * 32, execution_id=EXECUTION)))
    return engine


def test_reads_complete_wave_only_from_frozen_private_storage():
    engine = model()
    statements = []
    event.listen(engine, 'before_cursor_execute',
                 lambda _c, _u, statement, _p, _x, _m: statements.append(statement.lower()))
    with engine.begin() as connection:
        value = materials.wave(connection, CURRENT, 2, 1, EXECUTION)
    assert value['wave_id'] == 1
    assert value['objects']['total_bytes'] == 10
    assert value['task'] == {'latest_task_id': 1, 'latest_task_state': 'RUNNING'}
    assert value['attempts']['restore_attempt_count'] == 1
    operational = (' objects ', ' tasks ', ' waves ', ' sources ',
                   ' restore_attempts ', ' transfer_queue_items ')
    assert not any(token in statement for statement in statements
                   for token in operational)


def test_old_scalar_packet_fails_closed_without_live_fallback():
    engine = model()
    with engine.begin() as connection:
        connection.execute(rm.ledger.update().where(
            rm.ledger.c.tenant_id == 'tenant-a',
            rm.ledger.c.entity_type == 'waves', rm.ledger.c.entity_id == 1
        ).values(payload_json='{}'))
        with pytest.raises(raw.Unavailable, match='SCALAR_INCOMPATIBLE'):
            materials.wave(connection, CURRENT, 2, 1, EXECUTION)


def test_incomplete_reference_cannot_be_materialized():
    engine = model()
    state = object_reference.initial(1, 1)
    with engine.begin() as connection:
        connection.execute(objects.jobs.update().where(
            objects.jobs.c.source_id == 2, objects.jobs.c.wave_id == 1
        ).values(checkpoint_json=object_reference.encode_checkpoint(state,
            generation='a' * 32, execution_id=EXECUTION)))
        with pytest.raises(raw.Unavailable, match='REFERENCE_INCOMPLETE'):
            materials.wave(connection, CURRENT, 2, 1, EXECUTION)


def test_owner_change_is_rejected_before_composition():
    engine = model()
    changed = {
        'source_id': 9, 'name': 'wave-a', 'status': 'TRANSFER_DRAINING',
        'created_at': NOW, 'pipeline_run_id': None,
        'planned_restore_at': None, 'planned_transfer_start_at': None,
        'predicted_restore_first_seconds': None,
        'predicted_transfer_seconds': None, 'restore_observed_at': None,
        'first_restore_available_at': None, 'last_restore_available_at': None,
        'transfer_observed_started_at': None,
        'transfer_observed_completed_at': None,
        'restore_submission_deadline_at': None, 'restore_tier': 'STANDARD',
        'planner_mode': 'DYNAMIC',
    }
    with engine.begin() as connection:
        connection.execute(rm.ledger.update().where(
            rm.ledger.c.tenant_id == 'tenant-a',
            rm.ledger.c.entity_type == 'waves', rm.ledger.c.entity_id == 1
        ).values(payload_json=scalar('waves', changed)))
        with pytest.raises(raw.Unavailable, match='WAVE_OWNER_CHANGED'):
            materials.wave(connection, CURRENT, 2, 1, EXECUTION)
