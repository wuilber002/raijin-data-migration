"""Small applied planning inputs for paged source reports, never live ORM."""
from datetime import datetime
from app import console_read_facts as facts

VERSION = 1
FIELDS = ('planned_restore_at', 'planned_transfer_start_at')


def columns(kind, available):
    return [f'{name} AS source_report_{name}' for name in FIELDS if name in available] if kind == 'waves' else []


def encode(kind, row):
    if kind != 'waves':
        return {}
    value = {}
    try:
        for name in FIELDS:
            key = 'source_report_'+name
            raw = row[key] if key in row else row[name]
            if raw is not None and (not isinstance(raw,(datetime,str)) or isinstance(raw,str) and len(raw)>64):
                raise ValueError('Invalid planning timestamp type')
            stamp = facts.timestamp(raw)
            value[name] = stamp.isoformat() if stamp else None
    except (KeyError, ValueError, TypeError, OverflowError):
        value = None  # Known invalid, not an endless metadata replay.
    return dict(source_report_planning_version=VERSION, source_report_planning=value)


def needs_replay(payload):
    return type(payload.get('source_report_planning_version')) is not int or payload['source_report_planning_version'] != VERSION


def packet(payload):
    if needs_replay(payload):
        raise ValueError('SOURCE_REPORT_PLANNING_REPLAY_REQUIRED')
    value = payload.get('source_report_planning')
    if type(value) is not dict or set(value) != set(FIELDS):
        raise ValueError('SOURCE_REPORT_PLANNING_INVALID')
    if any(item is not None and (type(item) is not str or len(item)>64) for item in value.values()):
        raise ValueError('SOURCE_REPORT_PLANNING_INVALID')
    if encode('waves', value)['source_report_planning'] != value:
        raise ValueError('SOURCE_REPORT_PLANNING_INVALID')
    return dict(value)


def prepare(connection):
    """Two control slots only; no waves/objects enumeration or reader rollout."""
    from sqlalchemy import select, update
    from app import console_read_models as rm
    for slot in (1, 2):
        tenant = connection.scalar(select(rm.control.c.tenant_id).where(rm.control.c.id == slot))
        if tenant:
            connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.tenant_id == tenant,
                facts.checkpoint.c.entity_type == 'waves').values(cursor_id=0, done=False))
