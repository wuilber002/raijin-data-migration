"""Compensable report counters from existing captured metadata identities.

No history is scanned by a reader. The ordinary Root replacement transaction
subtracts the old packet and adds the new one. Missing upgrade coverage and
malformed domain counters are explicit unavailability, never invented zeros.
"""

import json

from sqlalchemy import func, select, update

VERSION = 1
FIELDS = {
    'transfer_lane_segments': ('bytes_transferred',),
    'transfer_dispatch_batches': (),
    'restore_attempts': ('batch_describe_requests', 'completion_report_list_requests',
        'completion_report_get_requests'),
}
KINDS = tuple(FIELDS)
# Attempts have no source_id. Source reports fold their current waves in a
# paged producer instead of trusting a denormalized owner after a wave move.
SCOPES = {kind: ('wave',) if kind == 'restore_attempts' else ('source', 'wave') for kind in KINDS}
MAX_PACKET = 4096


def encode(kind, row):
    if kind not in FIELDS:
        return {}
    values = {'objects': 1}
    for field in FIELDS[kind]:
        value = row.get(field)
        value = 0 if value is None else value
        if field not in row or type(value) is not int or value < 0:
            # Preserve operational consolidation, but block report promotion
            # until this identity is repaired/replaced/deleted normally.
            values = {'objects': 1, 'invalid_objects': 1}
            break
        if value:
            values[field] = value
    return dict(report_statistics_version=VERSION, report_statistics_values=values)


def contributions(kind, payload):
    if not payload or kind not in FIELDS or payload.get('report_statistics_version') != VERSION:
        return {}
    values = payload.get('report_statistics_values')
    allowed = {'objects', 'invalid_objects', *FIELDS[kind]}
    if (not isinstance(values, dict) or not set(values) <= allowed or values.get('objects') != 1
            or any(type(value) is not int or value < 0 for value in values.values())):
        values = {'objects': 1, 'invalid_objects': 1}
    return {(scope, payload[key], 'report:'+kind): dict(values)
        for scope, key in (('source', 's'), ('wave', 'w')) if scope in SCOPES[kind] and payload.get(key) is not None}


def prepare_upgrade(connection):
    """Request only three bounded metadata-ledger replays, for every namespace."""
    from app import console_read_facts as facts
    connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.entity_type.in_(KINDS))
        .values(cursor_id=0, done=False))


def ready(connection, current):
    from app import console_read_models as rm
    if (current['tenant_id'] != rm.state(connection)['tenant_id'] or not current['baseline_complete']
            or current['state'] != 'SHADOW' or not current['capture_enabled']):
        return False
    for table, done in ((rm.bootstrap, 'enumerated'), (rm.facts.checkpoint, 'done')):
        states = dict(connection.execute(select(table.c.entity_type, table.c[done]).where(
            table.c.tenant_id == current['tenant_id'], table.c.entity_type.in_(KINDS))).all())
        if set(states) != set(KINDS) or not all(states.values()):
            return False
    return True


def totals(connection, current, kind, scope, identity):
    """A single compact derived-cell PK read after bounded coverage checks."""
    from app import console_read_models as rm
    if kind not in FIELDS or scope not in SCOPES[kind] or type(identity) is not int or identity <= 0:
        raise ValueError('Invalid report statistics scope')
    if not rm.scopes.covers_reader(connection, scope, identity) or not ready(connection, current):
        raise rm.ProjectionUnavailable('Contadores do relatório aguardando consolidação.')
    table = rm.cells
    raw = connection.scalar(select(func.substr(table.c.metrics_json, 1, MAX_PACKET+1)).where(
        table.c.tenant_id == current['tenant_id'], table.c.scope_type == scope,
        table.c.scope_id == identity, table.c.dimension == 'report:'+kind))
    try:
        if raw is not None and len(raw) > MAX_PACKET:
            raise ValueError('Oversized report counter packet')
        values = json.loads(raw) if raw is not None else {}
        if (not isinstance(values, dict) or not set(values) <= {'objects', 'invalid_objects', *FIELDS[kind]}
                or any(type(value) is not int or value < 0 for value in values.values())
                or values.get('invalid_objects') or (raw is not None and not values.get('objects'))):
            raise ValueError('Invalid report counter packet')
    except (ValueError, TypeError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Contadores do relatório indisponíveis; necessária revisão administrativa.') from error
    return {field: values.get(field, 0) for field in ('objects', *FIELDS[kind])}
