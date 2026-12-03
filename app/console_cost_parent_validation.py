"""Durable same-point financial comparison inside the admitted Root budget.

Reservations stop only NEW financial report frames. Business queues, AWS jobs
and delta application continue. Existing frames finish; a pair starts together
at reconciled inputs, then COW protects both observations while traffic runs.
"""

from contextlib import nullcontext
import json
import uuid

from sqlalchemy import delete, or_, select, update

from app import console_cost_parent_state as state, console_cost_parent_driver as driver
from app import console_cost_parent_comparison as comparison, console_cost_frames as frames

LIVE = ('RESERVED', 'CAPTURING', 'COMPARING')


def get(connection, execution):
    return connection.execute(select(state.comparisons).where(
        state.comparisons.c.execution_id == execution)).mappings().first()


def active(connection, execution):
    row = get(connection, execution)
    return row if row and row['state'] in LIVE else None


def diagnostics(connection, execution):
    """Constant-size ADMIN checkpoint, excluding report/context JSON bodies."""
    table = state.comparisons
    row = connection.execute(select(*(table.c[name] for name in (
        'comparison_id', 'scope_type', 'scope_id', 'state', 'reference_at', 'phase', 'cursor_id',
        'context_count', 'wave_count', 'error_code', 'created_at', 'updated_at'))).where(
            table.c.execution_id == execution)).mappings().first()
    return dict(row) if row else None


def pinned(connection, tenant, document):
    table = state.comparisons
    return connection.execute(select(table.c.execution_id).where(table.c.state.in_(LIVE), or_(
        (table.c.active_tenant == tenant) & (table.c.active_document == document),
        (table.c.candidate_tenant == tenant) & (table.c.candidate_document == document))).limit(1)).first() is not None


def release(connection, row, outcome, *, error=None):
    """Release only this comparison's reservations. No business state writes."""
    from app import console_read_models as rm
    if outcome not in {'MATCH', 'MISMATCH', 'ERROR', 'CANCELLED'}:
        raise ValueError('Invalid financial comparison outcome')
    connection.execute(update(state.control).where(state.control.c.tenant_id.in_(
        (row['active_tenant'], row['candidate_tenant'])), state.control.c.comparison_id == row['comparison_id'])
        .values(comparison_id=None))
    _set(connection, row, state=outcome, error_code=error, updated_at=rm.now())


def cancel(connection, execution):
    row = active(connection, execution)
    if row:
        release(connection, row, 'CANCELLED')


def _set(connection, row, **values):
    connection.execute(update(state.comparisons).where(state.comparisons.c.execution_id == row['execution_id'],
        state.comparisons.c.comparison_id == row['comparison_id']).values(**values))


def _lanes(connection, job):
    from app import console_read_models as rm, console_generation_context as namespace
    result = []
    for private in (False, True):
        with namespace.candidate() if private else nullcontext():
            current = rm.state(connection)
            expected = job['candidate_tenant' if private else 'active_tenant']
            if current['tenant_id'] != expected:
                raise ValueError('Financial comparison namespace changed')
            row = state.head(connection, expected)
            if not row or not row['enabled'] or not row['quantity_demand']:
                raise ValueError('Financial comparison producer is not enabled')
            result.append((dict(current), dict(row)))
    return result


def reserve(connection, job, scope, identity, at):
    """One constant-size pair reservation; no scope enumeration in this call."""
    from app import console_generation_context as namespace
    namespace.require_active()
    if scope not in {'source', 'project'} or type(identity) is not int or identity <= 0:
        raise ValueError('Invalid financial comparison scope')
    previous = active(connection, job['execution_id'])
    if previous:
        if previous['scope_type'] != scope or previous['scope_id'] != identity:
            raise ValueError('Another financial comparison owns the reservation')
        return
    lanes = _lanes(connection, job)
    if any(row['comparison_id'] is not None for _, row in lanes):
        raise ValueError('Financial comparison lane is reserved')
    connection.execute(delete(state.comparisons).where(state.comparisons.c.execution_id == job['execution_id']))
    token = uuid.uuid4().hex
    connection.execute(state.comparisons.insert().values(execution_id=job['execution_id'], comparison_id=token,
        scope_type=scope, scope_id=identity, active_tenant=job['active_tenant'], candidate_tenant=job['candidate_tenant'],
        state='RESERVED', phase='contexts', cursor_id=0, context_count=0, wave_count=0, created_at=at, updated_at=at))
    for current, _ in lanes:
        connection.execute(update(state.control).where(state.control.c.tenant_id == current['tenant_id'])
            .values(comparison_id=token))


def clone_intent(connection, active, candidate):
    """Explicit rebuild request copies a tiny producer intent, not any totals."""
    row = state.head(connection, active['tenant_id'])
    if row and row['enabled']:
        connection.execute(state.control.insert().values(tenant_id=candidate['tenant_id'], enabled=True,
            quantity_demand=True, epoch=0, sequence=0, turn=0, index_phase='REPLAY', index_cursor=0,
            broadcast_requested=1, broadcast_started=0, broadcast_cursor=0, broadcast_done=0, failures=0))


def _start_pair(connection, job, row, lanes, at):
    from app import console_generation_validation as validation, console_generation_context as namespace
    if any(control['active_scope'] or control['index_phase'] != 'DONE' or
            control['broadcast_done'] < control['broadcast_requested'] for _, control in lanes):
        return 0
    if validation.blocked(connection, at):
        return 0
    values = dict(state='CAPTURING', reference_at=at, updated_at=at)
    for private, (current, control) in zip((False, True), lanes):
        with namespace.candidate() if private else nullcontext():
            if frames.capturing(connection, current):
                raise ValueError('Unowned financial comparison frame')
            state.enqueue(connection, current, {(row['scope_type'], row['scope_id'])}, at, wake=True)
            item = state.get_job(connection, current['tenant_id'], row['scope_type'], row['scope_id'])
            if item['phase'] != 'QUEUED':
                raise ValueError('Financial comparison job is not idle')
            driver._start(connection, dict(current, version=current['version']+1), item, control, at)
            item = state.get_job(connection, current['tenant_id'], row['scope_type'], row['scope_id'])
            if not item or item['phase'] != 'SOURCE':
                raise ValueError('Financial comparison scope is not covered')
            prefix = 'candidate' if private else 'active'
            values[prefix+'_document'], values[prefix+'_frame'] = item['document_generation'], item['frame_generation']
    _set(connection, row, **values)
    return 1


def _capture(connection, row, lanes, at):
    from app import console_read_models as rm, console_generation_context as namespace
    points, pending = [], False
    for private, (current, _) in zip((False, True), lanes):
        with namespace.candidate() if private else nullcontext():
            prefix = 'candidate' if private else 'active'
            frame = frames.get(connection, current, row[prefix+'_frame'])
            if frame is None or frame['state'] not in {'CAPTURING', 'SEALED'}:
                raise ValueError('Financial comparison frame was aborted')
            if frame['state'] == 'CAPTURING':
                pending = True
                continue
            point = comparison.describe(connection, current, row['scope_type'], row['scope_id'])
            if point['document'] != row[prefix+'_document'] or point['frame'] != row[prefix+'_frame']:
                raise ValueError('Financial comparison document changed')
            points.append(point)
    if pending:
        return 0
    comparison.comparable(*points)
    _set(connection, row, state='COMPARING', active_point_json=rm.dumps(points[0]),
        candidate_point_json=rm.dumps(points[1]), active_hash=points[0]['header_hash'],
        candidate_hash=points[1]['header_hash'], updated_at=at)
    if points[0]['header'] != points[1]['header']:
        release(connection, row, 'MISMATCH', error='HEADER_MISMATCH')
    return 1


def _compare(connection, row, lanes, at, limit):
    from app import console_cost_inputs as inputs, console_generation_context as namespace
    values = []
    for private, (current, _) in zip((False, True), lanes):
        with namespace.candidate() if private else nullcontext():
            point = json.loads(row['candidate_point_json' if private else 'active_point_json'])
            manifest = connection.execute(select(state.documents.c.document_generation, state.documents.c.frame_generation,
                state.documents.c.header_hash).where(state.key(state.documents, current['tenant_id'],
                    row['scope_type'], row['scope_id']))).first()
            if manifest is None or tuple(manifest) != (point['document'], point['frame'], point['header_hash']):
                raise ValueError('Financial comparison publication moved while reserved')
            values.append(comparison.page(connection, current, point, phase=row['phase'],
                after=row['cursor_id'], limit=min(limit, 100)))
    left, right = values
    # One comparison unit is one pair of matching logical IDs (or paired EOF),
    # not an unbounded report. At most 100 pairs even with a larger Root budget.
    used = max(left['used'], right['used'])
    hashes = [inputs.digest([row[prefix+'_hash'], value['values']]) for prefix, value in
        zip(('active', 'candidate'), values)]
    changes = dict(active_hash=hashes[0], candidate_hash=hashes[1], updated_at=at)
    if left != right:
        _set(connection, row, **changes)
        release(connection, row, 'MISMATCH', error='FROZEN_INPUT_MISMATCH')
        return used
    count = row['context_count' if row['phase'] == 'contexts' else 'wave_count']+len(left['values'])
    changes['context_count' if row['phase'] == 'contexts' else 'wave_count'] = count
    changes['cursor_id'] = left['cursor']
    if left['done']:
        if row['phase'] == 'contexts':
            if row['scope_type'] == 'source' and count != 1:
                raise ValueError('Financial source context count changed')
            changes.update(phase='waves', cursor_id=0)
        else:
            expected = json.loads(row['active_point_json'])['header']['waves']
            if count != expected:
                raise ValueError('Financial comparison part count changed')
            _set(connection, row, **changes)
            release(connection, row, 'MATCH')
            return used
    _set(connection, row, **changes)
    return used


def advance(connection, job, at, limit):
    """Continue across ticks/reboots; bounded savepoint failure never stops Root."""
    from app import console_generation_context as namespace
    namespace.require_active()
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError('Invalid financial comparison budget')
    row = active(connection, job['execution_id'])
    if not row:
        return 0
    try:
        with connection.begin_nested():
            lanes = _lanes(connection, job)
            if any(control['comparison_id'] != row['comparison_id'] for _, control in lanes):
                raise ValueError('Financial comparison reservation changed')
            if row['state'] == 'RESERVED':
                return _start_pair(connection, job, row, lanes, at)
            if row['state'] == 'CAPTURING':
                return _capture(connection, row, lanes, at)
            return _compare(connection, row, lanes, at, limit)
    except Exception as error:
        release(connection, row, 'ERROR', error=type(error).__name__[:80])
        return 1
