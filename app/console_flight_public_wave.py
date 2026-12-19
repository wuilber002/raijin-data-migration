"""Pure public wave DTO composition from one verified private material."""
from datetime import datetime, timedelta, timezone

from app.console_read_facts import timestamp


ACTIVE_RESTORE = frozenset(('RESTORE_REQUESTED',
                            'RESTORE_REQUEST_ACCEPTED', 'RESTORING'))
COMPLETED = frozenset(('COMPLETED', 'TRANSFERRED', 'VERIFIED'))


def _time(value):
    value = timestamp(value)
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def _public_time(value):
    """Keep the legacy ORM datetime shape while decoding private packets."""
    return value if isinstance(value, datetime) else _time(value)


def _service_window(tier):
    return (48 if str(tier or 'STANDARD').upper() == 'BULK' else 12) * 3600


def _phase(kind, start, end, *, planned=False, expected_seconds=None,
           elapsed_seconds=None, bytes_transferred=0, object_count=0,
           entry_reason=None, exit_reason=None, nearest_expiry_at=None):
    start, end = _time(start), _time(end)
    if not start or not end or end <= start:
        return None
    return dict(kind=kind, start_at=start, end_at=end, planned=planned,
        expected_seconds=expected_seconds, bytes_transferred=bytes_transferred,
        object_count=object_count, entry_reason=entry_reason,
        exit_reason=exit_reason, nearest_expiry_at=_time(nearest_expiry_at),
        elapsed_seconds=(max(0, int(elapsed_seconds))
            if elapsed_seconds is not None else
            (0 if planned else max(0, int((end - start).total_seconds())))))


def compose(material, *, now, projection=None, governance=None):
    """Reproduce the public per-wave contract without database or clock I/O."""
    wave = material['wave']
    objects = material['objects']
    attempts = material['attempts']
    projection = projection or {}
    governance = governance or {}
    effective_now = _time(now)
    total = max(0, int(objects['total_objects']))
    restored = min(total, max(0, int(objects['restored_objects'])))
    transferred = min(total, max(0, int(objects['transferred_objects'])))
    progress = None
    if total:
        percent = min(100, max(0, int(round(
            100 * (restored + transferred) / (2 * total)))))
        label = ('Concluído' if transferred >= total else
                 'Transferindo' if transferred > 0 or restored >= total
                 else 'Restaurando')
        progress = dict(percent=percent, phase=label,
            label=f'{percent}% {label}', restored_objects=restored,
            transferred_objects=transferred, total_objects=total)

    persisted_status = wave['status']
    status = persisted_status
    retry = attempts['restore_attempt_count'] > 1
    latest_attempt = attempts['latest_restore_attempt']
    request_at = _time(objects['restore_requested_at'])
    first_available = _time(objects['first_available_at'])
    available = _time(objects['last_available_at'])
    transfer_started = _time(objects['transfer_started_at'])
    transfer_completed = _time(objects['transfer_completed_at'])
    if persisted_status == 'RESTORE_SCHEDULED':
        request_at = first_available = available = None
        transfer_started = transfer_completed = None
    elif retry and persisted_status in ACTIVE_RESTORE and latest_attempt is not None:
        request_at = _time(latest_attempt['created_at'])
        first_available = available = transfer_started = transfer_completed = None
    if (persisted_status not in COMPLETED
            and (retry or persisted_status == 'RESTORE_SCHEDULED')
            and progress and transferred > 0):
        progress = dict(progress, phase='Entrega preservada',
                        label=f"{progress['percent']}% Entrega preservada")

    projected_at = _time(projection.get('projected_at'))
    planned_restore = _time(wave['planned_restore_at'])
    queue_end = request_at or projected_at or planned_restore
    queue_start = _time(wave['created_at'])
    if queue_start and queue_end and queue_start > queue_end:
        queue_start = queue_end
    phases = []
    if request_at:
        queued = _phase('QUEUE', queue_start, queue_end,
            entry_reason='wave materializada no horizonte dinâmico',
            exit_reason='submissão AWS observada')
        if queued:
            phases.append(queued)
    else:
        historical_end = min(queue_end, effective_now) if queue_end else None
        historical = _phase('QUEUE', queue_start, historical_end,
            entry_reason='wave materializada no horizonte dinâmico',
            exit_reason='tempo decorrido até a atualização do painel')
        if historical:
            phases.append(historical)
        future_start = max(queue_start, effective_now) if queue_start else effective_now
        future = _phase('QUEUE', future_start, queue_end, planned=True,
            entry_reason='projeção a partir do relógio atual',
            exit_reason='primeiro slot de restore projetado')
        if future:
            phases.append(future)

    restore_start = request_at or projected_at or planned_restore
    reference = _service_window(wave['restore_tier'])
    expected_available = (restore_start + timedelta(seconds=reference)
                          if restore_start else None)
    restore_end = (available or effective_now) if request_at else expected_available
    elapsed = (max(0, int((restore_end - restore_start).total_seconds()))
               if restore_start and restore_end else 0)
    baseline_end = expected_available
    normal_end = min(restore_end, baseline_end) if restore_end and baseline_end else restore_end
    restore = _phase('RESTORE', restore_start, normal_end,
        planned=not bool(request_at), expected_seconds=reference,
        elapsed_seconds=elapsed,
        entry_reason=('submissão AWS observada' if request_at
                      else 'janela calculada a partir do primeiro slot projetado'))
    if restore:
        restore.update(restore_tier=wave['restore_tier'],
            reference_seconds=reference, restore_window_started=bool(request_at),
            restore_window_started_at=restore_start)
        phases.append(restore)
    if request_at and baseline_end and restore_end and restore_end > baseline_end:
        extension = _phase('RESTORE', baseline_end, restore_end, planned=True,
            expected_seconds=reference, elapsed_seconds=elapsed)
        if extension:
            extension.update(forecast_extension=True,
                restore_tier=wave['restore_tier'], reference_seconds=reference,
                restore_window_started=True,
                restore_window_started_at=restore_start)
            phases.append(extension)
    if request_at and available and baseline_end and available < baseline_end:
        saving = _phase('RESTORE_SAVING', available, baseline_end,
            expected_seconds=reference,
            elapsed_seconds=int((baseline_end - available).total_seconds()))
        if saving:
            if restore:
                restore['continues_to_time_saved'] = True
            saving.update(continues_from_restore=True, time_saved=True,
                planned=False, restore_tier=wave['restore_tier'],
                reference_seconds=reference)
            phases.append(saving)
    if request_at and not available and expected_available:
        forecast = _phase('RESTORE', restore_end, expected_available,
            planned=True, expected_seconds=reference, elapsed_seconds=elapsed)
        if forecast:
            forecast.update(restore_tier=wave['restore_tier'],
                reference_seconds=reference, restore_window_started=True,
                restore_window_started_at=restore_start)
            phases.append(forecast)

    if transfer_started and not transfer_completed:
        status = 'TRANSFERRING'
    elif request_at and not available:
        status = 'RESTORING'
    elif available and not transfer_started:
        status = 'RESTORED'
    restore_percent = int(round(100 * restored / total)) if total else 0
    transfer_percent = int(round(100 * transferred / total)) if total else 0
    restore_completed = bool(total and restored >= total and available)
    exceeded = bool(request_at and not restore_completed and baseline_end
                    and effective_now > baseline_end)
    saved_seconds = (max(0, int((baseline_end - available).total_seconds()))
                     if restore_completed and baseline_end and available
                     and available < baseline_end else 0)
    tooltip = dict(wave_id=material['wave_id'], wave_name=wave['name'],
        status=status, restore=dict(planned=not bool(request_at),
            started=bool(request_at), percent=restore_percent,
            tier=wave['restore_tier'], reference_seconds=reference,
            elapsed_seconds=elapsed if request_at else None,
            available_objects=restored, total_objects=total,
            completed=restore_completed, reference_exceeded=exceeded,
            time_saved_seconds=saved_seconds),
        transfer=dict(percent=transfer_percent,
            transferred_objects=transferred, total_objects=total,
            started=bool(transfer_started),
            completed=bool(total and transferred >= total),
            nearest_pending_expiry_at=_time(
                objects['nearest_pending_expiry_at'])))
    for item in phases:
        if item['kind'] in ('RESTORE', 'RESTORE_SAVING'):
            item['wave_tooltip'] = dict(tooltip, highlight=(
                'tempo economizado confirmado após o restore.'
                if item.get('time_saved') else
                'previsão estendida após a janela de referência.'
                if item.get('forecast_extension') else
                'previsão de conclusão do restore em andamento.'
                if item.get('planned') and request_at else
                'previsão de restore; ainda não submetida à AWS.'
                if item.get('planned') else 'período observado de restore.'))

    waiting = bool(not request_at and persisted_status == 'RESTORE_SCHEDULED'
                   and planned_restore and planned_restore <= effective_now)
    lead = max(0, int(wave['predicted_restore_first_seconds'] or reference))
    backlog_at_first = max(0, int(governance.get('backlog_seconds', 0)) - lead)
    hold_reason = None
    if waiting:
        if int(governance.get('occupied', 0)) >= int(governance.get('capacity', 0)) > 0:
            hold_reason = 'RESTORE_SLOT_CAPACITY'
        elif backlog_at_first >= int(governance.get('maximum_buffer_seconds', 0)) > 0:
            hold_reason = 'CONTINUOUS_LANE_MAX_BUFFER'
        else:
            hold_reason = 'GOVERNANCE_PENDING'
    return dict(wave_id=material['wave_id'], wave_name=wave['name'],
        source_name=material['source']['name'],
        created_at=_public_time(wave['created_at']),
        total_files=total, total_bytes=int(objects['total_bytes']),
        pipeline_run_id=material['run_id'], status=status,
        task_state=material['task']['latest_task_state'],
        started_at=request_at or transfer_started,
        completed_at=transfer_completed if status in COMPLETED else None,
        planned_restore_at=_public_time(wave['planned_restore_at']),
        restore_eligible_at=_public_time(wave['planned_restore_at']),
        restore_submission_deadline_at=_public_time(
            wave['restore_submission_deadline_at']),
        restore_materialized_at=_time(projection.get('materialized_at')),
        projected_restore_submission_at=projected_at,
        restore_projection_basis=projection.get('basis'),
        restore_waiting_for_capacity=waiting, restore_hold_reason=hold_reason,
        restore_slots_occupied=governance.get('occupied'),
        restore_slots_capacity=governance.get('capacity'),
        continuous_lane_backlog_seconds=governance.get('backlog_seconds'),
        continuous_lane_max_buffer_seconds=governance.get(
            'maximum_buffer_seconds'), restore_requested_at=request_at,
        first_restore_available_at=first_available,
        expected_first_restore_available_at=expected_available,
        restore_available_at=available, restore_elapsed_seconds=(elapsed
            if request_at else None), expected_restore_available_at=expected_available,
        work_progress=progress,
        planned_transfer_start_at=_public_time(
            wave['planned_transfer_start_at']),
        transfer_started_at=transfer_started,
        transfer_completed_at=transfer_completed,
        transfer_effective_start_at=transfer_started,
        transfer_start_inferred=False,
        transfer_elapsed_seconds=(max(0, int(((transfer_completed or effective_now)
            - transfer_started).total_seconds())) if transfer_started else None),
        predicted_transfer_seconds=int(wave['predicted_transfer_seconds'] or 0),
        predicted_transfer_service_seconds=int(
            wave['predicted_transfer_seconds'] or 0),
        transfer_calendar_elapsed_seconds=(max(0, int(((transfer_completed
            or effective_now) - transfer_started).total_seconds()))
            if transfer_started else None),
        transfer_forecast_basis='EXCLUSIVE_LANE_SERVICE', phases=phases)
