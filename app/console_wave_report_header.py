"""Private report composition from applied cells and indexed temporal facts.

Only the admitted Root builder may use this adapter. It does not register a
public reader: diagnostics and paginated history must be ready before the
complete report can be promoted. No original inventory/backlog query belongs
here, including a fallback for an old or missing quantitative generation.
"""

from collections import defaultdict
import json
import math

from sqlalchemy import func, select

from app import console_read_facts as facts
from app import console_report_statistics as statistics
from app import console_report_vectors as vectors

MAX_HEADER_DIMENSIONS = 256
MAX_CELL_PACKET = 16384


def _groups(view, wave_id):
    from app import console_read_models as rm
    table = rm.cells
    owner = (table.c.tenant_id == view.tenant, table.c.scope_type == 'wave', table.c.scope_id == wave_id)
    groups = {}
    # Separate PK ranges, not an owner-only scan followed by a Python filter.
    # A wave may have a growing number of attempt:<id> dimensions, none of
    # which belongs in its fixed-size numeric header.
    for prefix in ('all:', 'meta:tasks:FAILED:', 'meta:tasks:READY:', 'meta:tasks:RUNNING:'):
        # Linguistic PostgreSQL collations do not order ':' before ';' the
        # same way SQLite's binary collation does. Bound on the last LETTER
        # instead, then check the fixed reserved prefix inside that PK range.
        stem = prefix[:-1]
        ceiling = stem[:-1]+chr(ord(stem[-1])+1)
        rows = view.connection.execute(select(table.c.dimension,
            func.substr(table.c.metrics_json, 1, MAX_CELL_PACKET+1)).where(*owner,
                table.c.dimension >= stem, table.c.dimension < ceiling,
                func.substr(table.c.dimension, 1, len(prefix)) == prefix)
            .order_by(table.c.dimension).limit(MAX_HEADER_DIMENSIONS+1)).all()
        if len(rows) > MAX_HEADER_DIMENSIONS:
            raise rm.ProjectionUnavailable('Dimensões do cabeçalho excedem o envelope de publicação.')
        groups.update(rows)
    raw = view.connection.scalar(select(func.substr(table.c.metrics_json, 1, MAX_CELL_PACKET+1))
        .where(*owner, table.c.dimension == 'queue:REAPPROVAL_REQUIRED'))
    if raw is not None:
        groups['queue:REAPPROVAL_REQUIRED'] = raw
    try:
        for dimension, raw in groups.items():
            if not isinstance(raw, str) or len(raw) > MAX_CELL_PACKET:
                raise ValueError('Oversized header counter packet')
            values = json.loads(raw)
            if (not isinstance(values, dict) or type(values.get('objects')) is not int or values['objects'] <= 0
                    or any(type(value) not in (int, float) or value < 0 or
                        type(value) is float and not math.isfinite(value) for value in values.values())
                    or ('bytes' in values and type(values['bytes']) is not int)):
                raise ValueError('Invalid header counter packet')
            groups[dimension] = values
    except (ValueError, TypeError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Contadores do cabeçalho indisponíveis; nenhum cálculo foi iniciado.') from error
    return groups


def add_tier(tiers, name, count, size, transferred, transferred_size):
    name = name or 'UNKNOWN'
    entry = tiers.setdefault(name, dict(storage_class=name, objects=0, bytes=0,
                                        transferred_objects=0, transferred_bytes=0))
    entry['objects'] += count
    entry['bytes'] += int(size)
    entry['transferred_objects'] += transferred
    entry['transferred_bytes'] += int(transferred_size)


def compose(view, wave_id, at):
    from app import console_read_models as rm, console_read_panels as panels
    if panels.current(view.session) is not view:
        raise RuntimeError('Report header requires the private builder context')
    if type(wave_id) is not int or wave_id <= 0:
        raise ValueError('Invalid wave report identity')
    current = rm.state(view.connection)
    if current['tenant_id'] != view.tenant or not facts.ready(view.connection, view.tenant):
        raise rm.ProjectionUnavailable('Cabeçalho do relatório aguardando fatos completos.')
    quantitative = vectors.read(view.connection, current, 'wave', wave_id)
    values = quantitative['values']
    groups = _groups(view, wave_id)
    totals = defaultdict(int)
    by_state = defaultdict(int)
    tiers = {}
    failed_tasks = pending_tasks = pending_restore_tasks = 0
    for dimension, metrics in groups.items():
        if dimension.startswith('all:') and metrics.get('objects'):
            _, state, tier = dimension.split(':', 2)
            by_state[state] += metrics['objects']
            add_tier(tiers, tier, metrics['objects'], metrics.get('bytes', 0),
                     metrics.get('transferred_objects', 0), metrics.get('transferred_bytes', 0))
            for field, value in metrics.items():
                totals[field] += value
        elif dimension.startswith('meta:tasks:'):
            _, _, state, kind = dimension.split(':', 3)
            if state == 'FAILED':
                failed_tasks += metrics['objects']
            elif state in {'READY', 'RUNNING'}:
                pending_tasks += metrics['objects']
                if kind in {'SUBMIT_BATCH_RESTORE', 'POLL_RESTORE'}:
                    pending_restore_tasks += metrics['objects']
    if (sum(by_state.values()) != values['objects'] or totals['bytes'] != values['bytes']):
        raise rm.ProjectionUnavailable('Cabeçalho do relatório aguarda a mesma revisão dos contadores.')
    edge = lambda field, last=False: facts.edge(view.connection, view.tenant,
        'objects', 'wave', wave_id, field, last=last)
    started, completed = edge('started_at'), edge('completed_at', True)
    elapsed = max(0, int(((completed or facts.timestamp(at))-started).total_seconds())) if started else None
    segments = statistics.totals(view.connection, current, 'transfer_lane_segments', 'wave', wave_id)
    batches = statistics.totals(view.connection, current, 'transfer_dispatch_batches', 'wave', wave_id)
    attempts = statistics.totals(view.connection, current, 'restore_attempts', 'wave', wave_id)
    reapproval = groups.get('queue:REAPPROVAL_REQUIRED', {})
    verified, failed = values['integrity_verified_objects'], values['integrity_failed_objects']
    return dict(
        object_states=dict(by_state), objects=values['objects'], bytes=values['bytes'],
        storage_tiers=[tiers[key] for key in sorted(tiers)],
        restore_requirement=dict(required=bool(values['archive_objects']),
            archive_objects=values['archive_objects'], archive_bytes=values['archive_bytes']),
        summary=dict(transfer_elapsed_seconds=elapsed, transfer_time_basis='WALL_CLOCK',
            transfer_started_at=started, transfer_completed_at=completed,
            worker_effort_seconds=int(totals['elapsed_seconds']),
            transferred_files=totals['transferred_objects'], transferred_bytes=totals['transferred_bytes'],
            failed_objects=totals['failed_objects'], failed_tasks=failed_tasks,
            failures_or_errors=totals['failed_objects']+failed_tasks),
        # SQL's two independent predicates can overlap. Preserve that legacy
        # contract; do not silently clamp its pending value or imply an audit.
        integrity=dict(verified=verified, failed=failed, pending=values['objects']-verified-failed),
        integrity_last_at=edge('verified_at', True),
        restore_timing=view.timing(wave_id, totals=totals),
        restore_reapproval=dict(affected_objects=reapproval.get('objects', 0),
            affected_bytes=reapproval.get('bytes', 0)),
        batch_evidence_polling=dict(describe_requests=attempts['batch_describe_requests'],
            completion_report_list_requests=attempts['completion_report_list_requests'],
            completion_report_get_requests=attempts['completion_report_get_requests']),
        lane_statistics=dict(segments=segments['objects'], bytes_transferred=segments['bytes_transferred'],
            dispatch_batches=batches['objects']),
        pending_tasks=pending_tasks, pending_restore_tasks=pending_restore_tasks,
        quantitative_generation=quantitative['generation'], quantitative_version=quantitative['version'])
