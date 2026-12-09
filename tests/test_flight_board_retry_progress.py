"""Completed historical attempts must not masquerade as an active restore retry."""
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker

from test_operational_contract import (
    Base, DynamicPipelineRun, ObjectRecord, ObjectState, RestoreAttempt,
    RuntimeSettings, Source, Wave, flight_board,
)


def retry_board(status='COMPLETED', *, attempt_count=4, transferred=4, scope='run'):
    """Wave #64 shape: three unsubmitted attempts, then one accepted Batch job."""
    engine = create_engine('sqlite+pysqlite:///:memory:')
    Base.metadata.create_all(engine)
    stamp = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(days=8)
    try:
        with sessionmaker(bind=engine)() as session:
            session.add_all([
                RuntimeSettings(id=1),
                Source(id=34, name='varstation-static', s3_bucket='varstation-static',
                       aws_region='us-east-1', destination_bucket='destination'),
            ])
            session.flush()
            session.add(DynamicPipelineRun(id=49, source_id=34, status=status,
                                           created_at=stamp))
            session.flush()
            session.add(Wave(id=64, source_id=34, pipeline_run_id=49,
                             name='varstation-static-import-pipeline-wave-008',
                             status=status, planner_mode='DYNAMIC', max_bytes=4096,
                             restore_tier='BULK', restore_days=4,
                             created_at=stamp, planned_restore_at=stamp))
            session.flush()
            for index in range(attempt_count):
                accepted = index == attempt_count - 1
                session.add(RestoreAttempt(
                    wave_id=64, aws_region='us-east-1', expected_objects=4,
                    created_at=stamp + timedelta(minutes=index + 1),
                    job_id='d96b9e75-dfe2-4fba-9d98-1a55525ee805' if accepted else None,
                    job_status='Complete' if accepted else None,
                    succeeded_objects=4 if accepted else 0,
                ))
            for index in range(4):
                delivered = index < transferred
                session.add(ObjectRecord(
                    source_id=34, wave_id=64, object_key=f'object-{index}',
                    size_bytes=1024, storage_class='DEEP_ARCHIVE',
                    state=ObjectState.TRANSFERRED if delivered else ObjectState.RESTORED,
                    restore_requested_at=stamp + timedelta(minutes=5),
                    restored_at=stamp + timedelta(hours=36),
                    transfer_started_at=stamp + timedelta(hours=37) if delivered else None,
                    transferred_at=stamp + timedelta(hours=38) if delivered else None,
                ))
            session.commit()
            statements = []
            def capture(_conn, _cursor, statement, _parameters, _context, _many):
                statements.append(statement.lstrip().split(None, 1)[0].upper())
            event.listen(engine, 'before_cursor_execute', capture)
            try:
                result = flight_board(source_id=34 if scope == 'source' else None,
                                      run_id=49 if scope == 'run' else None,
                                      project_id=None, session=session)
            finally:
                event.remove(engine, 'before_cursor_execute', capture)
            assert not {'INSERT', 'UPDATE', 'DELETE'} & set(statements)
            assert len(list(session.scalars(select(RestoreAttempt)))) == attempt_count
            return result
    finally:
        engine.dispose()


@pytest.mark.parametrize('status', ['COMPLETED', 'TRANSFERRED', 'VERIFIED'])
@pytest.mark.parametrize('scope', ['run', 'source'])
def test_finished_retry_keeps_its_completed_label(status, scope):
    result = retry_board(status, scope=scope)
    wave = result['waves'][0]
    assert wave['wave_id'] == 64 and wave['pipeline_run_id'] == 49
    assert wave['status'] == status
    assert wave['work_progress'] == {
        'percent': 100, 'phase': 'Concluído', 'label': '100% Concluído',
        'restored_objects': 4, 'transferred_objects': 4, 'total_objects': 4,
    }
    assert wave['restore_requested_at'] is not None
    assert wave['restore_available_at'] is not None
    assert wave['transfer_completed_at'] is not None


@pytest.mark.parametrize('status', [
    'RESTORE_SCHEDULED', 'RESTORE_REQUESTED', 'RESTORE_REQUEST_ACCEPTED', 'RESTORING',
])
@pytest.mark.parametrize('transferred', [2, 4])
def test_active_retry_still_marks_old_delivery_as_preserved(status, transferred):
    wave = retry_board(status, transferred=transferred)['waves'][0]
    assert wave['work_progress']['phase'] == 'Entrega preservada'
    assert wave['work_progress']['label'] == f'{75 if transferred == 2 else 100}% Entrega preservada'
    assert wave['restore_available_at'] is None
    assert wave['transfer_completed_at'] is None


def test_completed_single_attempt_is_unchanged():
    wave = retry_board(attempt_count=1)['waves'][0]
    assert wave['work_progress']['label'] == '100% Concluído'


def test_terminal_status_does_not_invent_missing_delivery():
    wave = retry_board(transferred=2)['waves'][0]
    assert wave['work_progress']['percent'] == 75
    assert wave['work_progress']['label'] != '100% Concluído'
    assert wave['transfer_completed_at'] is None
