"""Read-only evidence. A publication is not permission to dispatch."""
import re
from sqlalchemy.exc import NoResultFound
from app import restore_slack as slack


def limits():
    from app import express_import, express_sample_contract as contract
    from app import raiju_throughput as rates, raiju_multipart as mp
    from app.raiju_slot_policy import Budget
    return dict(available=True, schema=1,
        express=dict(max_files=express_import.MAX_FILES, max_wave_bytes=express_import.TB,
                     max_batch_parts=contract.MAX_BATCH_PARTS,
                     checkpoint_guard_s=contract.DISPATCH_CHECKPOINT_GUARD_SECONDS,
                     measurement_ttl_s=slack.TTL.total_seconds(), samples=slack.SAMPLES,
                     rate_factor=slack.RATE_SAFETY_FACTOR, restore_margin_s=slack.MARGIN),
        multipart=dict(max_parts_per_worker=mp.MAX_PARTS_IN_FLIGHT,
                       initial_slots=Budget.INITIAL, minimum_target=Budget.MINIMUM,
                       maximum_target=Budget.MAXIMUM, target_per_worker=Budget.PER_WORKER,
                       evaluation_s=Budget.WINDOW_SECONDS, cooldown_s=Budget.COOLDOWN_SECONDS,
                       busy_ratio=Budget.BUSY_RATIO, latency_ratio=Budget.LATENCY_RATIO,
                       probe_minimum_rate_ratio=Budget.MIN_GAIN),
        display=dict(cadence_s=rates.STEP, normal_window_s=rates.WINDOW,
                     multipart_window_s=rates.MULTIPART_WINDOW,
                     accepted_bytes_scope='attempt', window_bytes_scope='rolling',
                     idle_ms_since='attempt start or last confirmed progress'))


def numbers(data, names):
    return {key: data[key] for key in names.split() if type(data.get(key)) in (int, float)}


def capacity(session):
    from app import main, console_read_models as models
    now = main.utcnow()
    connection = session.connection()
    samples = slack.recent_samples(connection)
    result = dict(available=True, captured_at=now, live_basis=slack.sample_basis(samples),
                  basis_fields=['measurement_id','observed_at','mbps'])
    try:
        point = models.read_snapshot(connection, slack.SCOPE, 0, max_bytes=262144)
    except (NoResultFound, models.ProjectionUnavailable):
        return dict(result, publication='UNAVAILABLE')
    result.update(publication=point['availability'], version=point.get('version'),
                  computed_at=point.get('computed_at'))
    data = point.get('payload')
    if not isinstance(data, dict):
        return result
    from app.express_admission import awaiting_capture
    capture = {}
    capture['pending'] = awaiting_capture(session, data, evidence=capture)
    result['restore_capture'] = capture
    for key in ('reason', 'pending_uncertainty', 'occupancy_uncertainty'):
        code = data.get(key)
        if isinstance(code, str) and re.fullmatch('[A-Z][A-Z0-9_]{0,63}', code):
            result[key] = code
    for key in ('observed_at', 'sample_at', 'valid_until'):
        if data.get(key):
            result[key] = slack.timestamp(data[key])
    if 'valid_until' in result:
        result['remaining_s'] = (result['valid_until']-now).total_seconds()
    if 'sample_at' in result:
        result['sample_age_s'] = (now-result['sample_at']).total_seconds()
    result.update(numbers(data, 'healthy_samples conservative_mbps protected_mbps free_mbps '
                          'minimum_slack_seconds bandwidth_limit_mbps pending_restore_bytes restored_bytes'))
    basis = data.get('sample_basis')
    if isinstance(basis, list) and len(basis) == slack.SAMPLES:
        result['basis_matches'] = basis == result['live_basis']
        result['published_basis'] = [[i, slack.timestamp(at), rate] for i, at, rate in basis
                                     if type(i) is int and type(rate) in (int, float)]
    result['rate_inputs'] = numbers(data.get('rate_inputs') or {}, 'active_forecast_mbps bandwidth_cap_mbps')
    busy = data.get('occupancy') or {}
    result['occupancy'] = numbers(busy, 'additional_bytes leased_objects multipart_objects')
    result['accounted_batches'] = [
        dict(queue_item_id=int(k), batch_id=v) for k,v in (busy.get('batches') or {}).items()
        if re.fullmatch('[0-9]{1,19}', k) and type(v) is int][:slack.MAX_ACTIVE]
    windows = data.get('windows') or []
    result['windows'] = [dict(numbers(w, 'remaining_bytes cumulative_bytes pending_restore_bytes slack_seconds'),
                              expires_at=slack.timestamp(w['expires_at'])) for w in windows[:slack.MAX_GROUPS]]
    result['more_windows'] = len(windows) > slack.MAX_GROUPS
    return result
