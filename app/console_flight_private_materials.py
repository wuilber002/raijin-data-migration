"""Bounded adapter from frozen private checkpoints to canonical DTO materials.

Only Root's applied ledger and the three private per-wave references are read.
Operational entities are deliberately not imported or queried here.  The
caller still owns the final coverage fence and publication decision.
"""
import json

from sqlalchemy import func, select

from app import console_flight_board_attempt_jobs as attempts
from app import console_flight_board_attempt_reference as attempt_reference
from app import console_flight_board_reference as object_reference
from app import console_flight_board_reference_jobs as objects
from app import console_flight_board_task_jobs as tasks
from app import console_flight_board_task_reference as task_reference
from app import console_flight_dto_inputs as scalar_inputs
from app import console_flight_private_dto as dto
from app import console_read_models as rm
from app import console_source_raw_epochs as raw


MAX_LEDGER_PACKET = 2 * 1024 * 1024


def _payload(connection, current, kind, identity):
    if kind not in scalar_inputs.FIELDS:
        raise ValueError('Unknown private DTO scalar owner')
    dto._identity(identity)
    value = connection.scalar(select(func.substr(rm.ledger.c.payload_json,
        1, MAX_LEDGER_PACKET + 1)).where(
            rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == kind,
            rm.ledger.c.entity_id == identity))
    if type(value) is not str or len(value) > MAX_LEDGER_PACKET:
        raise raw.Unavailable('BOARD_DTO_SCALAR_UNAVAILABLE')
    try:
        payload = json.loads(value)
        return scalar_inputs.packet(kind, payload)
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError,
            json.JSONDecodeError) as error:
        raise raw.Unavailable('BOARD_DTO_SCALAR_INCOMPATIBLE') from error


def wave(connection, current, source_id, wave_id, execution_id):
    """Read one complete private wave material with fixed query cardinality."""
    objects._identity(source_id, wave_id, current['generation'], execution_id)
    objects._require_storage(connection, include_object=True,
                             include_attempts=True)
    tasks._require_storage(connection, include_verification=True)

    object_row = objects._read(connection, source_id, wave_id, lock=False)
    if object_row is None or object_row['guard_digest'] is None:
        raise raw.Unavailable('BOARD_DTO_OBJECT_REFERENCE_UNAVAILABLE')
    object_state = objects._decode(object_row, source_id, wave_id,
        current['tenant_id'], current['generation'], execution_id,
        object_row['guard_digest'])
    attempt_row=attempts._read(connection,source_id,wave_id,lock=False)
    task_row=tasks._read(connection,source_id,wave_id)
    if (attempt_row is None or type(attempt_row['enroll_attempts']) is not bool
            or task_row is None or type(task_row['enroll_tasks']) is not bool):
        raise raw.Unavailable('BOARD_DTO_REFERENCE_INCOMPLETE')
    attempt_state=attempts._decode(attempt_row,current,source_id,wave_id,
        execution_id,attempt_row['enroll_attempts'])
    task_state=tasks._decode(task_row,current,source_id,wave_id,execution_id,
        task_row['enroll_tasks'])
    if not all(value['done'] for value in
               (object_state, attempt_state, task_state)):
        raise raw.Unavailable('BOARD_DTO_REFERENCE_INCOMPLETE')

    wave_scalar = _payload(connection, current, 'waves', wave_id)
    if wave_scalar['source_id'] != source_id:
        raise raw.Unavailable('BOARD_DTO_WAVE_OWNER_CHANGED')
    source_scalar = _payload(connection, current, 'sources', source_id)
    project_id = source_scalar['migration_project_id']
    run_id = wave_scalar['pipeline_run_id']
    project_scalar = (_payload(connection, current, 'migration_projects',
                              project_id) if project_id is not None else None)
    run_scalar = (_payload(connection, current, 'dynamic_pipeline_runs',
                          run_id) if run_id is not None else None)
    try:
        return dto.wave(wave_id=wave_id, source_id=source_id,
            project_id=project_id, run_id=run_id, source=source_scalar,
            project=project_scalar, wave=wave_scalar, run=run_scalar,
            objects=object_reference.result(object_state),
            task=task_reference.result(task_state),
            attempts=attempt_reference.result(attempt_state))
    except (ValueError, TypeError, KeyError, OverflowError) as error:
        raise raw.Unavailable('BOARD_DTO_MATERIAL_INCOMPATIBLE') from error
