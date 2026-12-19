"""Exact private restore occupancy from applied Root cells and ownership.

This is a bounded composition reader over already-applied projections.  It
does not inspect operational objects, tasks, waves or settings and does not
admit public reads.
"""
import json

from sqlalchemy import and_, func, or_, select

from app import console_flight_run_waves as ownership
from app import console_read_models as rm
from app import console_source_raw_epochs as raw


ACTIVE = ownership.ACTIVE_RESTORE
SCHEDULED = 'RESTORE_SCHEDULED'
OBJECT_DIMENSIONS = tuple('current:' + state + ':' for state in ACTIVE)
TASK_DIMENSIONS = frozenset((
    'meta:tasks:READY:SUBMIT_BATCH_RESTORE',
    'meta:tasks:RUNNING:SUBMIT_BATCH_RESTORE'))
MAX_CELL = 4096


def _identity(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError('Invalid private restore governance identity')
    return value


def _count(value):
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError('Invalid private restore governance count')
    return value


def _metrics(value):
    if type(value) is not str or len(value) > MAX_CELL:
        raise raw.Unavailable('FLIGHT_RESTORE_GOVERNANCE_CELL_INCOMPATIBLE')
    try:
        result = json.loads(value)
    except (ValueError, TypeError, RecursionError) as error:
        raise raw.Unavailable(
            'FLIGHT_RESTORE_GOVERNANCE_CELL_INCOMPATIBLE') from error
    if type(result) is not dict:
        raise raw.Unavailable('FLIGHT_RESTORE_GOVERNANCE_CELL_INCOMPATIBLE')
    return result


def _basis(capacity_basis):
    try:
        values = capacity_basis['rates']
        result = {}
        for source, rate_mbps, basis in values:
            source = _identity(source)
            if (source in result or type(rate_mbps) not in (int, float)
                    or isinstance(rate_mbps, bool) or rate_mbps <= 0
                    or basis not in ('DURABLE_LANE_HISTORY', 'ACTIVE_SNAPSHOT',
                                     'CONFIGURED_LIMIT',
                                     'UNCAPPED_COLD_START_ESTIMATE')):
                raise ValueError
            result[source] = (float(rate_mbps) * 1_000_000 / 8, basis)
        return result
    except (KeyError, TypeError, ValueError, OverflowError) as error:
        raise raw.Unavailable(
            'FLIGHT_RESTORE_GOVERNANCE_CAPACITY_INCOMPATIBLE') from error


def _occupancy(connection, current, run_ids):
    """Return exact active counts, remaining bytes and submitted wave counts."""
    active = {run_id: count for run_id, count in connection.execute(select(
        ownership.rows.c.run_id, func.count(ownership.rows.c.wave_id)).where(
            ownership.rows.c.tenant_id == current['tenant_id'],
            ownership.rows.c.valid.is_(True),
            ownership.rows.c.run_id.in_(run_ids),
            ownership.rows.c.status.in_(ACTIVE)).group_by(
                ownership.rows.c.run_id))}
    query = select(ownership.rows.c.run_id, ownership.rows.c.wave_id,
        ownership.rows.c.status, rm.cells.c.dimension,
        func.substr(rm.cells.c.metrics_json, 1, MAX_CELL + 1)).join(
            rm.cells, and_(
                rm.cells.c.tenant_id == ownership.rows.c.tenant_id,
                rm.cells.c.scope_type == 'wave',
                rm.cells.c.scope_id == ownership.rows.c.wave_id)).where(
            ownership.rows.c.tenant_id == current['tenant_id'],
            ownership.rows.c.valid.is_(True),
            ownership.rows.c.run_id.in_(run_ids),
            or_(and_(ownership.rows.c.status.in_(ACTIVE),
                    or_(*(rm.cells.c.dimension.startswith(prefix)
                          for prefix in OBJECT_DIMENSIONS))),
                and_(ownership.rows.c.status == SCHEDULED,
                     rm.cells.c.dimension.in_(TASK_DIMENSIONS))))
    remaining = dict.fromkeys(run_ids, 0)
    submitted = {run_id: set() for run_id in run_ids}
    for run_id, wave_id, status, dimension, value in connection.execute(query):
        metrics = _metrics(value)
        objects = _count(metrics.get('objects', 0))
        if status in ACTIVE:
            remaining[run_id] += _count(metrics.get('bytes', 0))
            if remaining[run_id] >= 2**63:
                raise raw.Unavailable(
                    'FLIGHT_RESTORE_GOVERNANCE_CELL_INCOMPATIBLE')
        elif objects:
            submitted[run_id].add(wave_id)
    return ({run_id: int(active.get(run_id, 0)) for run_id in run_ids},
            remaining,
            {run_id: len(submitted[run_id]) for run_id in run_ids})


def snapshot(connection, current, runs, settings, capacity_basis,
             backlog_by_source):
    """Build the public policy's exact frozen inputs and resulting context."""
    if not ownership.ready(connection, current):
        raise raw.Unavailable('FLIGHT_RESTORE_GOVERNANCE_NOT_READY')
    if type(runs) is not dict or type(settings) is not dict:
        raise ValueError('Invalid private restore governance inputs')
    run_ids = sorted(_identity(value) for value in runs)
    rates = _basis(capacity_basis)
    active, remaining, submitted = _occupancy(
        connection, current, run_ids) if run_ids else ({}, {}, {})
    try:
        configured = max(2, min(4, _count(
            settings['dynamic_restore_max_slots'])))
        maximum = max(_count(settings[
            'continuous_transfer_target_buffer_seconds']), _count(settings[
                'continuous_transfer_max_buffer_seconds']))
        result = {}
        for run_id in run_ids:
            run = runs[run_id]
            source = _identity(run['source_id'])
            if source not in rates or source not in backlog_by_source:
                raise ValueError
            lane_bps, basis = rates[source]
            backlog_bytes = _count(backlog_by_source[source]['remaining_bytes'])
            backlog_seconds = int(backlog_bytes / max(1.0, lane_bps))
            capacity = 2
            restore_seconds = 48 * 3600 if run['restore_tier'] == 'BULK' else 12 * 3600
            target = _count(settings[
                'continuous_transfer_target_buffer_seconds'])
            retention = max(1, _count(run['restore_days'])) * 24 * 3600
            protected = backlog_seconds + remaining[run_id] / max(1.0, lane_bps)
            if (configured > 2 and basis == 'DURABLE_LANE_HISTORY'
                    and retention > restore_seconds + target
                    and protected < restore_seconds + target):
                capacity = min(configured, 3)
            result[str(run_id)] = dict(capacity=capacity,
                occupied=active[run_id] + submitted[run_id],
                backlog_seconds=backlog_seconds,
                maximum_buffer_seconds=maximum,
                active_restore_waves=active[run_id],
                submitted_restore_waves=submitted[run_id],
                active_remaining_bytes=remaining[run_id])
        return result
    except (KeyError, TypeError, ValueError, OverflowError) as error:
        raise raw.Unavailable(
            'FLIGHT_RESTORE_GOVERNANCE_INPUT_INCOMPATIBLE') from error
