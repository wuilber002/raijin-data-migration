"""Reversible parent financial contributions, not another price estimator.

Wave estimates remain authoritative for tariffs, units and rounding. Parents
sum their already-rounded decimal amounts in integer micro-units (observed
GiB-months in nano-units), with explicit null/completeness counters. One old
contribution can be removed before its replacement without walking siblings.
Only fixed scalar fields survive in a contribution/checkpoint; no provider
response, price reference, object key, credential or settings row belongs here.
"""

from decimal import Decimal, localcontext
import hashlib
import json
import math

AGGREGATE_VERSION = 1
TOTALS = ('one_time', 'recurring_monthly', 'optional_deep_audit')
COUNTS = ('waves', 'estimated_objects', 'incomplete_waves', 'observed_objects',
    'observed_in_progress_objects', 'observed_incomplete_waves', 'observed_cost_nulls')
FIELDS = frozenset((*COUNTS, 'observed_gib_nanos', 'observed_cost_micros',
    *(f'{name}_{suffix}' for name in TOTALS for suffix in ('micros', 'nulls', 'incomplete'))))


def basis_version(*, namespace, scope, identity, financial_version, quantity_generation,
                  quantity_policy_version, part_mib):
    """Immutable financial policy identity, not the changing object counter.

    A price/ownership policy epoch or quantity-generation change invalidates a
    candidate. Ordinary transfer deltas must instead compensate its already-
    visited waves; restarting its cursor on each copy would starve completion.
    The candidate's fixed reference time is recorded separately from this key.
    """
    if not isinstance(namespace, str) or not 1 <= len(namespace) <= 64 or scope not in {'source', 'project'}:
        raise ValueError('Invalid parent cost namespace or scope')
    if not _count(identity) or type(financial_version) is not int or financial_version < 0:
        raise ValueError('Invalid parent cost financial epoch')
    if (not isinstance(quantity_generation, str) or len(quantity_generation) != 32 or
            any(char not in '0123456789abcdef' for char in quantity_generation)):
        raise ValueError('Invalid parent cost quantity generation')
    if not _count(quantity_policy_version) or type(part_mib) is not int or not 16 <= part_mib <= 512:
        raise ValueError('Invalid parent cost quantity policy')
    values = dict(version=AGGREGATE_VERSION, namespace=namespace, scope=scope, identity=identity,
        financial_version=financial_version, quantity_generation=quantity_generation,
        quantity_policy_version=quantity_policy_version, part_mib=part_mib)
    return hashlib.sha256(json.dumps(values, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _count(value):
    if type(value) is not int or value < 0:
        raise ValueError('Invalid parent cost counter')
    return value


def _flag(value):
    if type(value) is not bool:
        raise ValueError('Invalid parent cost completeness')
    return value


def _units(value, places):
    try:
        valid = type(value) in (int, float) and value >= 0 and math.isfinite(value)
    except OverflowError:
        valid = False
    if not valid:
        raise ValueError('Invalid parent cost amount')
    # A finite IEEE number has at most 309 integer digits. No shared Decimal
    # context, implicit precision loss or arbitrary user-supplied string input.
    with localcontext() as context:
        context.prec = 400
        scaled = Decimal(str(value)).scaleb(places)
        if scaled != scaled.to_integral_value():
            raise ValueError('Unsupported wave cost precision')
        return int(scaled)


def _number(units, places):
    with localcontext() as context:
        context.prec = 400
        value = float(Decimal(units).scaleb(-places))
    if not math.isfinite(value):
        raise ValueError('Parent cost amount exceeds public numeric range')
    return value


def contribution(estimate):
    """Fixed-shape packet for one already-priced wave; never price objects."""
    identity = _count(estimate['wave_id'])
    if not identity:
        raise ValueError('Invalid wave cost identity')
    currency = _currency(estimate['currency'])
    values = dict(waves=1, estimated_objects=_count(estimate['quantities']['objects']),
        incomplete_waves=int(not _flag(estimate['complete'])))
    for name in TOTALS:
        amount = estimate['totals'][name]
        values.update({f'{name}_micros': 0 if amount is None else _units(amount, 6),
            f'{name}_nulls': int(amount is None),
            f'{name}_incomplete': int(not _flag(estimate['total_completeness'][name]))})
    observed = estimate['observed_temporary_restore']
    cost = observed['cost']
    values.update(observed_objects=_count(observed['objects']),
        observed_in_progress_objects=_count(observed['in_progress_objects']),
        observed_incomplete_waves=int(not _flag(observed['complete'])),
        observed_gib_nanos=_units(observed['gib_months'], 9),
        observed_cost_micros=0 if cost is None else _units(cost, 6), observed_cost_nulls=int(cost is None))
    validate(values)
    return dict(version=AGGREGATE_VERSION, wave_id=identity, currency=currency, metrics=values)


def validate(values):
    if not isinstance(values, dict) or set(values) != FIELDS:
        raise ValueError('Unsupported parent cost contribution')
    for value in values.values():
        _count(value)
    waves = values['waves']
    flags = ('incomplete_waves', 'observed_incomplete_waves', 'observed_cost_nulls',
        *(f'{name}_{suffix}' for name in TOTALS for suffix in ('nulls', 'incomplete')))
    if any(values[key] > waves for key in flags) or (not waves and any(values.values())):
        raise ValueError('Invalid parent cost aggregate invariant')


def combine(values, packet, *, sign=1):
    """Return a compensated copy; invalid subtraction never mutates the caller."""
    if type(sign) is not int or sign not in (-1, 1):
        raise ValueError('Invalid parent cost contribution sign')
    validate_packet(packet)
    validate(values)
    result = {name: values[name]+sign*packet['metrics'][name] for name in FIELDS}
    validate(result)
    return result


def empty():
    return {name: 0 for name in FIELDS}


def _currency(value):
    if not isinstance(value, str) or not 3 <= len(value) <= 8 or not value.isascii() or not value.isalpha():
        raise ValueError('Invalid wave cost currency')
    return value


def validate_packet(packet):
    if (not isinstance(packet, dict) or set(packet) != {'version', 'wave_id', 'currency', 'metrics'} or
            type(packet['version']) is not int or packet['version'] != AGGREGATE_VERSION):
        raise ValueError('Unsupported parent cost packet')
    if not _count(packet['wave_id']):
        raise ValueError('Invalid wave cost identity')
    _currency(packet['currency'])
    validate(packet['metrics'])
    if packet['metrics']['waves'] != 1:
        raise ValueError('A cost packet requires exactly one wave')


def wave_row(packet):
    """Existing source table row, ready to persist without a full wave DTO."""
    validate_packet(packet)
    values = packet['metrics']
    return dict(wave_id=packet['wave_id'],
        one_time=None if values['one_time_nulls'] else _number(values['one_time_micros'], 6),
        complete=not values['incomplete_waves'])


def source_contract(values, *, source_id, source_name, connection_label, first_currency,
                    unassigned_objects, unassigned_bytes, wave_estimates):
    """Existing source contract; caller supplies persisted ordered detail rows.

    Currency is deliberately that of the earliest wave, as in the existing
    API. This kernel neither converts currencies nor silently changes that
    legacy rule. A publisher must validate its financial input epoch.
    """
    validate(values)
    unassigned_objects, unassigned_bytes = _count(unassigned_objects), _count(unassigned_bytes)
    waves = values['waves']
    if not _count(source_id) or not isinstance(source_name, str) or (connection_label is not None and not isinstance(connection_label, str)):
        raise ValueError('Invalid source cost metadata')
    if waves:
        _currency(first_currency)
    return dict(source_id=source_id, source_name=source_name, connection_label=connection_label,
        currency=first_currency if waves else 'USD', waves=waves, estimated_objects=values['estimated_objects'],
        unassigned_objects=unassigned_objects, unassigned_bytes=unassigned_bytes,
        complete=bool(waves) and not unassigned_objects and not values['incomplete_waves'],
        totals={name: _number(values[f'{name}_micros'], 6) if waves and not values[f'{name}_nulls'] else None for name in TOTALS},
        observed_temporary_restore=dict(objects=values['observed_objects'],
            in_progress_objects=values['observed_in_progress_objects'],
            gib_months=_number(values['observed_gib_nanos'], 9),
            cost=_number(values['observed_cost_micros'], 6) if waves and not values['observed_cost_nulls'] else None,
            complete=bool(waves) and not values['observed_incomplete_waves']),
        total_completeness={name: bool(waves) and not values[f'{name}_incomplete'] for name in TOTALS},
        wave_estimates=wave_estimates)


def project_contract(values, *, first_currency):
    """Project totals intentionally differ from empty/nullable source totals."""
    validate(values)
    if values['waves']:
        _currency(first_currency)
    return dict(currency=first_currency if values['waves'] else 'USD', waves=values['waves'],
        **{name: _number(values[f'{name}_micros'], 6) for name in TOTALS},
        complete=not values['incomplete_waves'],
        note='Soma de estimativas por wave; custos não são rateados entre sources.')
