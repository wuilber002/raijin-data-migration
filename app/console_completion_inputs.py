"""Exact, bounded point metadata for the source-completion producer.

These private packets are captured by the ordinary Root, before its legacy
second-resolution aliases are encoded. In particular, restored_at is NOT
conditioned on restore_requested_at: the completion report takes independent
MIN/MAX values. No GET, schema migration or absent-packet read starts a replay.

The packet is an input, not a source report or a coverage certificate. Batch
decision texts, immutable context frames and their producer are separate work;
consumers must not combine these packets with later live configuration.
"""

import json
import math

from app import console_completion_windows as windows

VERSION = 1
MAX_BASIS = 65536
MAX_PACKET = 800000  # Includes JSON's worst-case escaping of the bounded basis.
# Suffix ? means nullable. No missing field is silently converted to a default.
FIELDS = {
    'objects': dict(source_id='id', wave_id='id?', size_bytes='count', state='text32',
        is_current_revision='bool', delivery_integrity_status='text64?',
        restore_requested_at='time?', restored_at='time?', transfer_elapsed_seconds='number?'),
    'transfer_queue_items': dict(source_id='id', wave_id='id?', object_id='id',
        available_at='time?', attempts='count'),
    'waves': dict(source_id='id', restore_tier='text16', planned_restore_at='time?',
        predicted_restore_complete_seconds='number?', transfer_observed_completed_at='time?'),
    'sources': dict(status='text32', completion_estimate_created_at='time?',
        completion_estimated_transfer_seconds='number?', completion_estimate_json='basis?',
        destination_validation_status='text32?', destination_validation_at='time?',
        destination_missing_count='count', destination_size_mismatch_count='count',
        destination_metadata_mismatch_count='count', destination_extra_count='count'),
    'runtime_settings': dict(max_throughput_mbps='count', continuous_transfer_min_marginal_gain_mbps='number?'),
    'transfer_lane_measurements': dict(source_id='id', observed_at='time', aggregate_mbps='number',
        active_workers='count'),
    'transfer_lane_segments': dict(source_id='id', wave_id='id?', queue_item_id='id',
        started_at='time', completed_at='time?', bytes_transferred='count'),
    'transfer_dispatch_batches': dict(source_id='id', wave_id='id?', started_at='time', worker_target='count',
        observed_lane_mbps='number?', observed_per_raiju_mbps='number?', host_capacity_factor='number?',
        marginal_gain_mbps='number?', completion_throttle_retry='bool', completion_marginal_gain='bool'),
}
KINDS = tuple(FIELDS)
REASONS = ('autoscale_reason', 'host_capacity_reason', 'reason')
FLAGS = frozenset(('completion_throttle_retry', 'completion_marginal_gain'))
BASIS_FIELDS = frozenset(('schema', 'link_mbps', 'planning_mbps', 'planning_basis', 'restore_forecast',
    'restore_max_slots', 'restore_confidence', 'planner'))


class InputUpgradePending(ValueError):
    """An explicit, bounded administrative replay has not supplied this input."""


def columns(kind, available, selected=()):
    """Fixed point-query projection; bound the only Text before the driver."""
    result = []
    for name in FIELDS.get(kind, ()):
        if name in FLAGS or name not in available or name in selected:
            continue
        if name == 'completion_estimate_json':
            result.extend((f'CASE WHEN length({name})<={MAX_BASIS} THEN {name} ELSE NULL END AS {name}',
                f'COALESCE(length({name})>{MAX_BASIS},false) AS completion_basis_oversized'))
        else:
            result.append(name)
    if kind == 'transfer_dispatch_batches' and set(REASONS) <= set(available):
        # Classify the complete point text in SQL; do not download arbitrary
        # Texts or classify only their previews. Match join(filter(None,...))
        # including a keyword spanning two nonempty reason fields.
        joined = "coalesce(autoscale_reason,'')" + ''.join(
            f" || CASE WHEN {field} IS NOT NULL AND {field}<>'' THEN ' ' || {field} ELSE '' END"
            for field in REASONS[1:])
        lowered = 'lower('+joined+')'
        result.extend((f"({lowered} LIKE '%throttl%' OR {lowered} LIKE '%retry%') AS completion_throttle_retry",
            f"({lowered} LIKE '%marginal gain%') AS completion_marginal_gain"))
    return result


def _basis(value):
    # Keep the complete public estimate, including version/forecast fields;
    # neither a preview nor a current-setting fallback is frozen evidence.
    if isinstance(value, str):
        if len(value) > MAX_BASIS:
            raise ValueError('Oversized completion estimate basis')
        value = json.loads(value, parse_constant=lambda _value: _invalid_number())
    if not isinstance(value, dict):
        raise ValueError('Completion estimate basis must be an object')
    # This is the application-owned public contract, not arbitrary source
    # metadata. Preserve it whole or quarantine it; never keep unknown keys
    # that could contain endpoint/PAR/credential configuration.
    if not set(value) <= BASIS_FIELDS:
        raise ValueError('Unknown completion estimate fields')
    if 'schema' in value and (type(value['schema']) is not int or value['schema'] not in (1, 2, 3)):
        raise ValueError('Unsupported completion estimate schema')
    for name, item in value.items():
        if item is None and name != 'schema':
            continue  # Legacy link/planning NULL selects the frozen runtime fallback.
        if name == 'restore_forecast':
            if (not isinstance(item, dict) or not set(item) <= {'bulk', 'standard'}
                    or any(not isinstance(forecast, dict) or not set(forecast) <= {'first_seconds', 'complete_seconds'}
                        or any(type(seconds) not in (int, float) for seconds in forecast.values())
                        for forecast in item.values())):
                raise ValueError('Unknown completion restore forecast')
        elif name in {'planning_basis', 'restore_confidence', 'planner'}:
            if not isinstance(item, str):
                raise ValueError('Invalid completion estimate label')
        elif type(item) not in (int, float):
            raise ValueError('Invalid completion estimate scalar')
    count = 0

    def validate(item, depth=0):
        nonlocal count
        count += 1
        if count > 4096 or depth > 16:
            raise ValueError('Completion estimate basis exceeds its structural budget')
        if isinstance(item, dict):
            for key, child in item.items():
                if not isinstance(key, str):
                    raise ValueError('Invalid completion estimate key')
                validate(child, depth+1)
        elif isinstance(item, list):
            for child in item:
                validate(child, depth+1)
        elif type(item) is float:
            if not math.isfinite(item):
                raise ValueError('Non-finite completion estimate number')
        elif item is not None and type(item) not in (str, int, bool):
            raise ValueError('Invalid completion estimate value')

    validate(value)
    # Stable deep copy, with no retained caller-owned nested dict/list.
    raw = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(',', ':'), sort_keys=True)
    if len(raw) > MAX_BASIS:
        raise ValueError('Oversized completion estimate basis')
    return json.loads(raw)


def _invalid_number():
    raise ValueError('Non-finite completion estimate number')


def _field(value, spec):
    nullable = spec.endswith('?')
    spec = spec.rstrip('?')
    if value is None:
        if not nullable:
            raise ValueError('Missing required completion metadata')
        return None
    if spec == 'time':
        return windows._time(value).isoformat()
    if spec in {'id', 'count'}:
        if type(value) is not int or not (1 if spec == 'id' else 0) <= value < 2**63:
            raise ValueError('Invalid completion integer')
        return value
    if spec == 'number':
        if type(value) not in (int, float) or not math.isfinite(float(value)):
            raise ValueError('Invalid completion number')
        return float(value)
    if spec == 'bool':
        # SQLite raw SQL yields 0/1 whereas psycopg yields bool.
        if type(value) is not bool and (type(value) is not int or value not in (0, 1)):
            raise ValueError('Invalid completion boolean')
        return bool(value)
    if spec.startswith('text'):
        if not isinstance(value, str) or not (0 if nullable else 1) <= len(value) <= int(spec[4:]):
            raise ValueError('Invalid completion text')
        return value
    if spec == 'basis':
        return _basis(value)
    raise ValueError('Unknown completion field type')


def encode(kind, row):
    """Known-invalid data quarantines this input only, not operational apply."""
    if kind not in FIELDS:
        return {}
    try:
        if row.get('completion_basis_oversized'):
            raise ValueError('Oversized completion estimate basis')
        values = {name: _field(row[name], spec) for name, spec in FIELDS[kind].items()}
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
        values = None
    return dict(completion_input_version=VERSION, completion_input=values)


def packet(kind, payload):
    """Fail closed for absent/future/invalid inputs; never infer zero evidence."""
    if kind not in FIELDS:
        raise ValueError('Unknown completion input kind')
    if (not isinstance(payload, dict) or type(payload.get('completion_input_version')) is not int
            or payload['completion_input_version'] != VERSION):
        raise InputUpgradePending('Completion input requires explicit bounded replay')
    values = payload.get('completion_input')
    if not isinstance(values, dict) or set(values) != set(FIELDS[kind]):
        raise ValueError('Invalid applied completion input')
    result = encode(kind, values)['completion_input']
    if (result is None or json.dumps(result, sort_keys=True, allow_nan=False)
            != json.dumps(values, sort_keys=True, allow_nan=False)):
        raise ValueError('Invalid applied completion input')
    return result
