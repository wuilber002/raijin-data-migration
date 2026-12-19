"""Pure public flight-board envelope over verified private scope material."""
from datetime import timedelta

from app import console_flight_public_wave as public_wave


def _time(value):
    return public_wave._time(value)


def _request(material):
    wave, objects, attempts = (material['wave'], material['objects'],
                               material['attempts'])
    if wave['status'] == 'RESTORE_SCHEDULED':
        return None
    if (attempts['restore_attempt_count'] > 1
            and wave['status'] in public_wave.ACTIVE_RESTORE
            and attempts['latest_restore_attempt'] is not None):
        return _time(attempts['latest_restore_attempt']['created_at'])
    return _time(objects['restore_requested_at'])


def restore_projections(materials, *, now):
    """Reproduce the current slot projection without reading mutable state."""
    clock = _time(now)
    groups = {}
    for material in materials:
        key = (('run', material['run_id']) if material['run_id'] is not None
               else ('source', material['source_id']))
        groups.setdefault(key, []).append(material)
    output = {}
    for values in groups.values():
        releases, scheduled = [], []
        for material in values:
            wave = material['wave']
            request = _request(material)
            available = _time(material['objects']['last_available_at'])
            if (request and not available
                    and wave['status'] in public_wave.ACTIVE_RESTORE):
                reference = request + timedelta(
                    seconds=public_wave._service_window(wave['restore_tier']))
                releases.append(max(reference, clock))
            elif request is None and wave['status'] == 'RESTORE_SCHEDULED':
                scheduled.append(material)
        releases.sort()
        scheduled.sort(key=lambda item: (
            _time(item['wave']['created_at']), item['wave_id']))
        for material in scheduled:
            wave = material['wave']
            eligible = _time(wave['planned_restore_at']) or clock
            materialized = _time(wave['created_at']) or eligible
            if releases:
                projected = max(clock, eligible, releases.pop(0))
                basis = 'EARLIEST_ACTIVE_RESTORE_SLOT'
            else:
                projected = max(clock, eligible)
                basis = 'ELIGIBILITY'
            releases.append(projected + timedelta(
                seconds=public_wave._service_window(wave['restore_tier'])))
            releases.sort()
            output[material['wave_id']] = {
                'materialized_at': materialized,
                'projected_at': projected,
                'basis': basis,
            }
    return output


def _forecast_at(values, materials, *, now, sampled_at):
    """Move one frozen ready-backlog forecast to the requested public clock.

    Queue order, rates, durations and expiry evidence stay frozen.  The legacy
    compositor anchors an undispatched ready queue at each request's ``now``;
    shifting the complete per-source schedule by the same delta reproduces
    that clock without rereading mutable queue rows.
    """
    if type(values) is not list:
        raise ValueError('Invalid public forecast collection')
    if not values:
        return []
    clock, sampled = _time(now), _time(sampled_at)
    if clock is None or sampled is None:
        raise ValueError('Ready forecast requires its frozen sample clock')
    owners = {item['wave_id']: item['source_id'] for item in materials}
    delta = clock - sampled
    output = []
    for value in values:
        if (type(value) is not dict
                or value.get('wave_id') not in owners
                or value.get('planned') is not True
                or value.get('time_basis') != 'READY_BACKLOG_PROJECTION'):
            raise ValueError('Ready forecast ownership changed')
        start, end = _time(value.get('start_at')), _time(value.get('end_at'))
        if start is None or end is None or end <= start:
            raise ValueError('Ready forecast interval changed')
        output.append(dict(value, start_at=start + delta,
                           end_at=end + delta))
    return output


def compose(*, scope, materials, observed_phases, forecast_phases, now,
            source_id=None, project_id=None, source_name=None,
            idle_breakdown=None, active_pipeline=False,
            governance_by_run=None, forecast_sampled_at=None):
    """Compose a complete scope only when every requested wave is present."""
    if (type(scope) is not dict or set(scope) != {'wave_ids', 'truncated'}
            or type(scope['wave_ids']) is not list
            or len(scope['wave_ids']) > 500
            or type(scope['truncated']) is not bool
            or type(materials) is not list
            or type(observed_phases) is not list
            or type(forecast_phases) is not list):
        raise ValueError('Invalid public flight-board scope')
    ids = scope['wave_ids']
    if (any(type(identity) is not int or identity <= 0 for identity in ids)
            or len(ids) != len(set(ids))):
        raise ValueError('Invalid public flight-board membership')
    by_id = {}
    for material in materials:
        identity = material.get('wave_id') if type(material) is dict else None
        if type(identity) is not int or identity in by_id:
            raise ValueError('Invalid public flight-board material')
        by_id[identity] = material
    if set(by_id) != set(ids):
        raise ValueError('Incomplete public flight-board material')
    governance_by_run = governance_by_run or {}
    projections = restore_projections(materials, now=now)
    waves = []
    # Scope membership is selected newest-first, while the legacy compositor
    # deliberately calculates/renders by planned transfer start (NULLS LAST)
    # and wave identity.  Preserve that public contract without changing the
    # frozen membership set.
    ordered_ids = sorted(ids, key=lambda identity: (
        _time(by_id[identity]['wave']['planned_transfer_start_at']) is None,
        _time(by_id[identity]['wave']['planned_transfer_start_at'])
        or _time('1970-01-01T00:00:00+00:00'), identity))
    for identity in ordered_ids:
        material = by_id[identity]
        governance = governance_by_run.get(str(material['run_id']), {}) \
            if material['run_id'] is not None else {}
        waves.append(public_wave.compose(material, now=now,
            projection=projections.get(identity), governance=governance))
    forecast = _forecast_at(forecast_phases, materials, now=now,
                            sampled_at=forecast_sampled_at)
    by_wave = {wave['wave_id']: wave for wave in waves}
    forecast_bounds = {}
    for item in forecast:
        wave_id = item['wave_id']
        start, end = _time(item['start_at']), _time(item['end_at'])
        prior = forecast_bounds.get(wave_id)
        forecast_bounds[wave_id] = (start, end) if prior is None else (
            min(prior[0], start), max(prior[1], end))
    for wave_id, (start, end) in forecast_bounds.items():
        by_wave[wave_id]['transfer_queue_projected_start_at'] = start
        by_wave[wave_id]['transfer_queue_projected_end_at'] = end
    lane = list(observed_phases) + forecast
    lane.sort(key=lambda item: (_time(item['start_at']), _time(item['end_at']),
                               bool(item['planned'])))
    points = [point for item in lane for point in
              (_time(item['start_at']), _time(item['end_at']))]
    points.extend(point for wave in waves for item in wave['phases'] for point
                  in (_time(item['start_at']), _time(item['end_at'])))
    clock = _time(now)
    first = min(points) if points else None
    last = max(points) if points else None
    submitted = [wave['started_at'] for wave in waves
                 if wave['started_at'] is not None]
    timeline_start = min(submitted) if submitted else (first or clock)
    content_end = last or clock + timedelta(hours=1)
    padding = 2 * 24 * 60 * 60 if active_pipeline else 0
    return {
        'waves': waves,
        'transfer_lane': {'enabled': True, 'phases': lane,
                          'idle_breakdown': idle_breakdown},
        'generated_at': clock, 'source_id': source_id,
        'project_id': project_id, 'source_name': source_name,
        'timeline_start_at': timeline_start,
        'timeline_content_end_at': content_end,
        'timeline_future_padding_seconds': padding,
        'timeline_end_at': content_end + timedelta(seconds=padding),
        'truncated': scope['truncated'],
    }
