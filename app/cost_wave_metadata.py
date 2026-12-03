"""Reversible financial wave inputs; no names, manifests or provider payloads."""

from app import console_cost_inputs as inputs

VERSION = 1
FIELDS = frozenset(('source_id', 'restore_tier', 'restore_days'))
PACKET_FIELDS = FIELDS | {'version', 'input_version', 'signature'}


class WaveMetadataUpgradePending(ValueError):
    pass


def _valid(row):
    return (type(row.get('source_id')) is int and row['source_id'] > 0
        and isinstance(row.get('restore_tier'), str) and 0 < len(row['restore_tier']) <= 16
        and type(row.get('restore_days')) is int and 0 <= row['restore_days'] <= 2**31-1)


def encode(row):
    """Invalid current input is known invalid, not an endlessly replayed hole."""
    result = dict(cost_wave_version=VERSION)
    if _valid(row):
        result.update(cost_wave_tier=row['restore_tier'], cost_wave_days=row['restore_days'])
    return result


def needs_replay(payload):
    return (not isinstance(payload, dict) or type(payload.get('cost_wave_version')) is not int
        or payload['cost_wave_version'] != VERSION or type(payload.get('cost_input_version')) is not int
        or payload['cost_input_version'] != inputs.VERSION)


def packet(payload):
    if needs_replay(payload):
        raise WaveMetadataUpgradePending('Reversible wave metadata needs bounded replay')
    row = dict(source_id=payload.get('s'), restore_tier=payload.get('cost_wave_tier'),
        restore_days=payload.get('cost_wave_days'))
    signature = inputs.signature('waves', row)
    if (not _valid(row) or type(payload.get('cost_input_version')) is not int or payload['cost_input_version'] != inputs.VERSION
            or not signature or signature != payload.get('cost_input_signature')):
        raise ValueError('Invalid reversible financial wave metadata')
    return dict(version=VERSION, input_version=inputs.VERSION, signature=signature, **row)


def validate(value):
    if not isinstance(value, dict) or set(value) != PACKET_FIELDS or not _valid(value):
        raise ValueError('Invalid frozen financial wave packet')
    if (type(value['version']) is not int or type(value['input_version']) is not int
            or value['version'] != VERSION or value['input_version'] != inputs.VERSION or value['signature'] != inputs.signature(
            'waves', {field:value[field] for field in FIELDS})):
        raise ValueError('Frozen financial wave packet identity changed')
    return value
