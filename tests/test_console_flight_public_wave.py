from copy import deepcopy
from datetime import datetime, timedelta, timezone

from app import console_flight_public_wave as public


NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)


def material(*, status='RESTORE_SCHEDULED', tier='BULK', total=2,
             restored=0, transferred=0, request=None, first=None,
             available=None, transfer_started=None, transfer_completed=None,
             attempts=0, latest=None):
    return {
        'protocol': 1, 'wave_id': 11, 'source_id': 2, 'project_id': 3,
        'run_id': 4, 'source': {'name': 'source-a',
            'migration_project_id': 3}, 'project': {'name': 'project-a'},
        'run': {'source_id': 2, 'status': 'RUNNING',
            'restore_tier': tier, 'restore_days': 4,
            'scheduled_restores': True},
        'wave': {
            'source_id': 2, 'name': 'wave-a', 'status': status,
            'created_at': (NOW - timedelta(hours=2)).isoformat(),
            'pipeline_run_id': 4,
            'planned_restore_at': (NOW - timedelta(hours=1)).isoformat(),
            'planned_transfer_start_at': None,
            'predicted_restore_first_seconds': 3600.0,
            'predicted_transfer_seconds': 120.0,
            'restore_observed_at': None, 'first_restore_available_at': None,
            'last_restore_available_at': None,
            'transfer_observed_started_at': None,
            'transfer_observed_completed_at': None,
            'restore_submission_deadline_at': None,
            'restore_tier': tier, 'planner_mode': 'DYNAMIC',
        },
        'objects': {
            'total_objects': total, 'total_bytes': total * 1024,
            'restored_objects': restored,
            'transferred_objects': transferred,
            'restore_requested_at': request,
            'first_available_at': first,
            'last_available_at': available,
            'transfer_started_at': transfer_started,
            'transfer_completed_at': transfer_completed,
            'nearest_pending_expiry_at': None,
        },
        'task': {'latest_task_id': 9, 'latest_task_state': 'RUNNING'},
        'attempts': {'restore_attempt_count': attempts,
            'latest_restore_attempt': latest},
    }


def test_scheduled_wave_uses_persisted_state_for_capacity_hold():
    value = material()
    projection = {'materialized_at': NOW - timedelta(hours=2),
        'projected_at': NOW + timedelta(hours=3), 'basis': 'ELIGIBILITY'}
    governance = {'occupied': 2, 'capacity': 2, 'backlog_seconds': 10,
        'maximum_buffer_seconds': 100}

    result = public.compose(value, now=NOW, projection=projection,
                            governance=governance)

    assert result['status'] == 'RESTORE_SCHEDULED'
    assert result['restore_waiting_for_capacity'] is True
    assert result['restore_hold_reason'] == 'RESTORE_SLOT_CAPACITY'
    assert result['projected_restore_submission_at'] == NOW + timedelta(hours=3)
    assert [phase['kind'] for phase in result['phases']] == [
        'QUEUE', 'QUEUE', 'RESTORE']
    assert [phase['planned'] for phase in result['phases']] == [False, True, True]


def test_active_restore_exposes_observed_and_forecast_window():
    requested = NOW - timedelta(hours=2)
    value = material(status='RESTORING', restored=1, request=requested,
                     first=NOW - timedelta(hours=1), attempts=1,
                     latest={'id': 7, 'created_at': requested})

    result = public.compose(value, now=NOW)

    assert result['status'] == 'RESTORING'
    assert result['restore_requested_at'] == requested
    assert result['restore_elapsed_seconds'] == 2 * 3600
    restore = [phase for phase in result['phases'] if phase['kind'] == 'RESTORE']
    assert len(restore) == 2
    assert restore[0]['planned'] is False
    assert restore[1]['planned'] is True
    assert restore[1]['end_at'] == requested + timedelta(hours=48)
    assert restore[0]['wave_tooltip']['restore']['percent'] == 50


def test_overdue_restore_gets_extension_without_fake_saving():
    requested = NOW - timedelta(hours=49)
    value = material(status='RESTORING', request=requested, attempts=1,
                     latest={'id': 7, 'created_at': requested})

    result = public.compose(value, now=NOW)

    extension = next(phase for phase in result['phases']
                     if phase.get('forecast_extension'))
    assert extension['start_at'] == requested + timedelta(hours=48)
    assert extension['end_at'] == NOW
    assert extension['planned'] is True
    assert extension['wave_tooltip']['restore']['reference_exceeded'] is True
    assert not [phase for phase in result['phases']
                if phase['kind'] == 'RESTORE_SAVING']


def test_completed_early_restore_preserves_time_saved_contract():
    requested = NOW - timedelta(hours=40)
    available = NOW - timedelta(hours=4)
    value = material(status='RESTORED', restored=2, request=requested,
                     first=available, available=available, attempts=1,
                     latest={'id': 7, 'created_at': requested})

    result = public.compose(value, now=NOW)

    restore = next(phase for phase in result['phases']
                   if phase['kind'] == 'RESTORE')
    saving = next(phase for phase in result['phases']
                  if phase['kind'] == 'RESTORE_SAVING')
    assert restore['continues_to_time_saved'] is True
    assert saving['continues_from_restore'] is True
    assert saving['elapsed_seconds'] == 12 * 3600
    assert saving['wave_tooltip']['restore']['completed'] is True
    assert saving['wave_tooltip']['restore']['time_saved_seconds'] == 12 * 3600


def test_retry_uses_latest_attempt_and_marks_preserved_delivery():
    old_request = NOW - timedelta(days=3)
    latest = NOW - timedelta(minutes=30)
    value = material(status='RESTORING', restored=2, transferred=1,
                     request=old_request, first=old_request, attempts=2,
                     latest={'id': 22, 'created_at': latest})

    result = public.compose(value, now=NOW)

    assert result['restore_requested_at'] == latest
    assert result['first_restore_available_at'] is None
    assert result['work_progress'] == {
        'percent': 75, 'phase': 'Entrega preservada',
        'label': '75% Entrega preservada', 'restored_objects': 2,
        'transferred_objects': 1, 'total_objects': 2,
    }


def test_transfer_fields_and_pure_deterministic_composition():
    started = NOW - timedelta(minutes=3)
    value = material(status='TRANSFER_DRAINING', restored=2, transferred=1,
                     request=NOW - timedelta(hours=20),
                     first=NOW - timedelta(hours=19),
                     available=NOW - timedelta(hours=18),
                     transfer_started=started, attempts=1,
                     latest={'id': 7, 'created_at': NOW - timedelta(hours=20)})
    before = deepcopy(value)

    first = public.compose(value, now=NOW)
    second = public.compose(value, now=NOW)

    assert first == second
    assert value == before
    assert first['status'] == 'TRANSFERRING'
    assert first['transfer_elapsed_seconds'] == 180
    assert first['transfer_calendar_elapsed_seconds'] == 180
    assert first['transfer_forecast_basis'] == 'EXCLUSIVE_LANE_SERVICE'
    assert first['work_progress']['label'] == '75% Transferindo'
