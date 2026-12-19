"""Bounded scalar inputs required by the future private flight-board DTO.

These values are copied by the ordinary Root transaction.  They deliberately
exclude object history, credentials and arbitrary provider text.  A packet is
only same-point input evidence: it does not approve the private reader or
claim equivalence with the public DTO.
"""
from datetime import datetime
import math

from sqlalchemy import select, update

from app import console_read_facts as facts


VERSION = 3
MAX_TEXT = 128
FIELDS = {
    'sources': {
        'name': 'text128',
        'migration_project_id': 'id?',
    },
    'migration_projects': {
        'name': 'text128',
    },
    'waves': {
        'source_id': 'id',
        'name': 'text128',
        'status': 'text64',
        'created_at': 'time',
        'pipeline_run_id': 'id?',
        'planned_restore_at': 'time?',
        'planned_transfer_start_at': 'time?',
        'predicted_restore_first_seconds': 'number?',
        'predicted_transfer_seconds': 'number?',
        'restore_observed_at': 'time?',
        'first_restore_available_at': 'time?',
        'last_restore_available_at': 'time?',
        'transfer_observed_started_at': 'time?',
        'transfer_observed_completed_at': 'time?',
        'restore_submission_deadline_at': 'time?',
        'restore_tier': 'text16',
        'planner_mode': 'text32',
    },
    'dynamic_pipeline_runs': {
        'source_id': 'id',
        'status': 'text32',
        'restore_tier': 'text16',
        'restore_days': 'count',
        'scheduled_restores': 'bool',
    },
    'runtime_settings': {
        'max_throughput_mbps': 'count',
        'continuous_transfer_target_buffer_seconds': 'count',
        'continuous_transfer_max_buffer_seconds': 'count',
        'dynamic_restore_max_slots': 'count',
    },
}
KINDS = tuple(FIELDS)


class InputUpgradePending(ValueError):
    """The bounded metadata replay has not populated this ledger row yet."""


def columns(kind, available, selected=()):
    """Return fixed, aliased columns and bound every copied text in SQL."""
    result = []
    for name, spec in FIELDS.get(kind, {}).items():
        if name not in available:
            continue
        alias = 'flight_dto_' + name
        if alias in selected:
            continue
        if spec.rstrip('?').startswith('text'):
            maximum = int(spec.rstrip('?')[4:])
            result.append(f'substr({name},1,{maximum + 1}) AS {alias}')
        else:
            result.append(f'{name} AS {alias}')
    return result


def _field(value, spec):
    nullable = spec.endswith('?')
    kind = spec.rstrip('?')
    if value is None:
        if not nullable:
            raise ValueError('Missing flight-board DTO input')
        return None
    if kind == 'time':
        if not isinstance(value, (datetime, str)):
            raise ValueError('Invalid flight-board DTO timestamp')
        stamp = facts.timestamp(value)
        if stamp is None:
            raise ValueError('Invalid flight-board DTO timestamp')
        return stamp.isoformat()
    if kind in {'id', 'count'}:
        minimum = 1 if kind == 'id' else 0
        if type(value) is not int or not minimum <= value < 2**63:
            raise ValueError('Invalid flight-board DTO integer')
        return value
    if kind == 'bool':
        # Textual SQL used by the bounded Root path returns SQLite booleans as
        # 0/1. Normalize only those exact values; packet() still rejects a
        # stored noncanonical integer because its rebuilt value is bool.
        if type(value) is int and value in (0, 1):
            return bool(value)
        if type(value) is not bool:
            raise ValueError('Invalid flight-board DTO boolean')
        return value
    if kind == 'number':
        if type(value) not in (int, float) or isinstance(value, bool) or not math.isfinite(float(value)):
            raise ValueError('Invalid flight-board DTO number')
        return float(value)
    if kind.startswith('text'):
        maximum = int(kind[4:])
        if type(value) is not str or not 1 <= len(value) <= maximum:
            raise ValueError('Invalid flight-board DTO text')
        return value
    raise ValueError('Unknown flight-board DTO field')


def encode(kind, row):
    if kind not in FIELDS:
        return {}
    value = {}
    try:
        for name, spec in FIELDS[kind].items():
            alias = 'flight_dto_' + name
            raw = row[alias] if alias in row else row[name]
            value[name] = _field(raw, spec)
    except (KeyError, TypeError, ValueError, OverflowError):
        value = None
    return {'flight_dto_input_version': VERSION, 'flight_dto_input': value}


def needs_replay(payload, kind):
    return (kind in FIELDS and (
        type(payload.get('flight_dto_input_version')) is not int
        or payload['flight_dto_input_version'] != VERSION
    ))


def packet(kind, payload):
    if kind not in FIELDS or needs_replay(payload, kind):
        raise InputUpgradePending('FLIGHT_DTO_INPUT_REPLAY_REQUIRED')
    value = payload.get('flight_dto_input')
    if type(value) is not dict or set(value) != set(FIELDS[kind]):
        raise ValueError('FLIGHT_DTO_INPUT_INVALID')
    # Reuse the encoder as the canonical deep validation and normalization.
    encoded = encode(kind, value)
    if encoded['flight_dto_input'] != value:
        raise ValueError('FLIGHT_DTO_INPUT_INVALID')
    return dict(value)


def prepare_upgrade(connection, kinds=None):
    """Replay only finite scalar-owner tables through the existing Root."""
    from app import console_read_models as rm

    selected = KINDS if kinds is None else tuple(kinds)
    if (not selected or any(kind not in KINDS for kind in selected)
            or len(set(selected)) != len(selected)):
        raise ValueError('Invalid flight-board DTO replay kinds')

    owners = list(connection.scalars(select(rm.control.c.tenant_id).where(
        rm.control.c.id.in_((1, 2)), rm.control.c.capture_enabled.is_(True)
    )))
    if not owners:
        return
    connection.execute(update(facts.checkpoint).where(
        facts.checkpoint.c.tenant_id.in_(owners),
        facts.checkpoint.c.entity_type.in_(selected),
    ).values(cursor_id=0, done=False))
