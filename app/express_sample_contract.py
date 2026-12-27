"""Shared physical measurement requirements for Express and offline review."""
from datetime import timedelta
import hashlib
from math import ceil, isclose, isfinite
import re

TTL = timedelta(seconds=30)
SAMPLES = 3
RATE_SAFETY_FACTOR = .9
MAX_SAMPLE_GAP = 60
REFERENCE_FILE_BYTES = 50_000_000_000
MAX_BATCH_PARTS = 4
# Provisional test guard, not a production calibration or pilot approval.
DISPATCH_CHECKPOINT_GUARD_SECONDS = 5
CRITICAL_WAVE_LIMIT = 10
MAX_WAVE_ID = 2**63 - 1
MAX_RESTORE_EVENTS = 10000
PENDING_UNCERTAINTY_REASONS = frozenset({
    'INTERRUPTED_SUBMISSION',
    'GROUP_LIMIT', 'UNKNOWN_CLASS', 'INVALID_VOLUME', 'MISSING_REQUEST_TIME',
    'OVERLAPPING_EXPIRY', 'FUTURE_REQUEST_TIME', 'INVALID_RETENTION', 'MISSING_WAVE',
})
OCCUPANCY_UNCERTAINTY_REASONS = frozenset({
    'SCOPED_CAPTURE', 'LEASE_LIMIT', 'DUPLICATE_LEASE_OBJECT', 'ACTIVE_WITHOUT_LEASE',
    'INVALID_QUEUE_EVIDENCE', 'MISSING_QUEUE_EVIDENCE', 'INVALID_OBJECT_EVIDENCE',
    'OBJECT_LEASE_MISMATCH', 'FORECAST_VOLUME_MISMATCH', 'ARCHIVE_EXPIRY_UNCONFIRMED',
    'MISSING_OBJECT_EVIDENCE',
})


def grant_snapshot(value):
    if value is None:
        return None
    controls = {'preparation', 'dispatch'}
    current = controls | {'multipart_reserved'}
    if not isinstance(value, dict) or set(value) not in (controls, current, current | {'previous_dispatch_held'}):
        raise ValueError('Invalid grant snapshot')
    if 'multipart_reserved' in value and type(value['multipart_reserved']) is not bool:
        raise ValueError('Invalid multipart reservation flag')
    for name in controls:
        item = value[name]
        if not isinstance(item, dict) or set(item) != {'state', 'revision'}:
            raise ValueError('Invalid grant fields')
        state, change = item['state'], item['revision']
        if (state not in ('ABSENT', 'REVOKED', 'UNREVOKED', 'UNCONFIRMED')
                or type(change) is not int or not 0 <= change < 2**63
                or (state == 'ABSENT') != (change == 0)):
            raise ValueError('Invalid grant state')
    if 'previous_dispatch_held' in value and (
            value['dispatch']['state'] != 'REVOKED' or type(value['previous_dispatch_held']) is not bool):
        raise ValueError('Invalid previous dispatch flag')
    return value


def previous_dispatch_hold(point):
    """Older revoked observations cannot prove a clear handoff."""
    if not point or point['dispatch']['state'] == 'UNCONFIRMED':
        return None
    if point['dispatch']['state'] == 'REVOKED':
        return point.get('previous_dispatch_held')
    return False


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError('Repeated field')
    return fields


def first_file_limits_match(scope):
    """Apply the same exact singleton limits before and after observation."""
    from app.raiju_multipart import DIRECT_SHA_LIMIT

    size = scope.get('bytes')
    if type(size) is not int or not DIRECT_SHA_LIMIT < size <= 10 * 1024**4:
        return False
    if any(type(scope.get(key)) is not int or not 0 < scope[key] < 2**63
           for key in ('project_id', 'source_id', 'job_id')):
        return False
    return all(type(scope.get(key)) is int and scope[key] == expected for key, expected in (
        ('objects', 1), ('waves', 1), ('max_objects', 1), ('max_bytes', size),
        ('below_multipart_objects', 0), ('below_multipart_bytes', 0),
        ('direct_copy_limit_bytes', DIRECT_SHA_LIMIT)))


def observation_tag(candidate_fingerprint, size_bytes):
    """Correlate a simulation with a local FirstBatch request, not an approval."""
    if (not isinstance(candidate_fingerprint, str) or not re.fullmatch('[0-9a-f]{64}', candidate_fingerprint)
            or type(size_bytes) is not int or not 0 < size_bytes < 2**63):
        raise ValueError('Invalid candidate identity')
    payload = f'raijin-express-observation-v1:{size_bytes}:{candidate_fingerprint}'
    return hashlib.sha256(payload.encode('ascii')).hexdigest()


def prepared_observation_tag(fingerprint, candidate_tag, job_id, size_bytes):
    """Keep batch identity separate from the pre-discovery proposal."""
    if (any(not isinstance(v, str) or not re.fullmatch('[0-9a-f]{64}', v)
            for v in (fingerprint, candidate_tag))
            or any(type(v) is not int or not 0 < v < 2**63 for v in (job_id, size_bytes))):
        raise ValueError('Invalid prepared scope')
    payload = f'raijin-express-prepared-v1:{job_id}:{size_bytes}:{candidate_tag}:{fingerprint}'
    return hashlib.sha256(payload.encode('ascii')).hexdigest()


def limiting_rate_inputs(inputs, conservative_mbps):
    """Return the input rates only when they reconcile to the published rate."""
    if (not isinstance(inputs, dict) or set(inputs) != {'lane_samples_mbps', 'bandwidth_cap_mbps', 'active_forecast_mbps'}
            or not isinstance(inputs['lane_samples_mbps'], list) or len(inputs['lane_samples_mbps']) != SAMPLES):
        return None
    rates = inputs['lane_samples_mbps'] + [inputs[key] for key in ('bandwidth_cap_mbps', 'active_forecast_mbps')
                                          if inputs[key] is not None]
    if any(type(value) not in (float, int) or not 0 < value <= 1_000_000 or not isfinite(value) for value in rates):
        return None
    return inputs if isclose(min(rates) * RATE_SAFETY_FACTOR, conservative_mbps, rel_tol=1e-9) else None


def protected_load(inputs, cumulative_bytes, rate, seconds_to_deadline, slack):
    """Explain only a cost that reproduces the published critical window."""
    if not isinstance(inputs, dict) or set(inputs) != {'additional_occupied_bytes', 'margin_seconds'}:
        return None
    extra, margin = inputs['additional_occupied_bytes'], inputs['margin_seconds']
    if any(type(value) is not int or value < 0 for value in (extra, margin)):
        return None
    try:
        # Match observe(): round the combined charge once, not each component.
        charged = cumulative_bytes + extra
        available = seconds_to_deadline - margin
        cost = ceil(charged * 8 / 1_000_000 / rate)
        without = available - ceil(cumulative_bytes * 8 / 1_000_000 / rate)
        if available - cost != slack:
            return None
    except ArithmeticError:
        return None
    return dict(additional_occupied_bytes=extra, margin_seconds=margin,
                charged_bytes=charged, copy_seconds=cost,
                slack_without_occupancy_seconds=without,
                occupancy_tipped_window=without > 0 >= slack)


def critical_wave_breakdown(data, cumulative_bytes):
    """Check bounded attribution independently of the scheduling decision."""
    if not isinstance(data, dict) or set(data) != {'wave_count', 'other_bytes', 'waves'}:
        return None
    count, other, rows = data['wave_count'], data['other_bytes'], data['waves']
    if (type(count) is not int or not 1 <= count <= 1024 or type(other) is not int or other < 0
            or not isinstance(rows, list) or len(rows) != min(count, CRITICAL_WAVE_LIMIT)
            or (other > 0) != (count > len(rows))):
        return None
    seen, prior, total = set(), None, other
    for row in rows:
        if not isinstance(row, dict) or set(row) != {'wave_id', 'restored_bytes', 'pending_bytes'}:
            return None
        identity, restored, pending = row['wave_id'], row['restored_bytes'], row['pending_bytes']
        if (type(identity) is not int or not 0 < identity <= MAX_WAVE_ID or identity in seen
                or any(type(value) is not int or value < 0 for value in (restored, pending))
                or restored + pending <= 0):
            return None
        order = (-(restored + pending), identity)
        if prior is not None and order <= prior:
            return None
        seen.add(identity)
        prior = order
        total += restored + pending
    return data if total == cumulative_bytes else None
