"""Bounded pipeline-history inputs inside the existing Root transaction.

Wave membership contributes once to one exact private cell per pipeline run.
Per-wave restore/transfer extrema reuse the existing sparse timestamp indexes.
No public reader, admission, lifecycle mutation or additional consolidator is
registered here. A future parent must fence complete input coverage before
using these points; their presence alone is not permission to roll out a GET.
"""
import json

from sqlalchemy import func, select, update

from app import console_read_facts as facts

VERSION = 1
FAMILY = 'pipeline-wave'
SCOPE = 'ui/'+FAMILY
MAX_POINT = 2048
SUCCEEDED = frozenset(('COMPLETED', 'VERIFIED', 'TRANSFERRED'))


def encode(kind, row):
    # Minimal adapters/old selected columns are UNKNOWN, not known unassigned.
    if kind != 'waves' or 'pipeline_run_id' not in row:
        return {}
    identity = row['pipeline_run_id']
    valid = identity is None or type(identity) is int and 0 < identity < 2**63
    status = row.get('status')
    valid_status = type(status) is str and 0 < len(status) <= 64
    return dict(pipeline_statistics_version=VERSION, pipeline_run_id=identity if valid else None,
        pipeline_statistics_invalid=not valid or not valid_status,
        pipeline_wave_completed=valid_status and status in SUCCEEDED)


def contributions(payload):
    if (not payload or type(payload.get('pipeline_statistics_version')) is not int
            or payload['pipeline_statistics_version'] != VERSION):
        return {}
    if payload.get('pipeline_statistics_invalid') is True:
        source = payload.get('s')
        # An invalid run identity cannot be charged to an arbitrary run. One
        # compensable source-local unknown blocks all its pipeline counters.
        return {('global', 0, f'pipeline-invalid:{source}'): {'objects': 1}} \
            if type(source) is int and 0 < source < 2**63 else {}
    if payload.get('pipeline_statistics_invalid') is not False or payload.get('pipeline_run_id') is None:
        return {}
    identity = payload['pipeline_run_id']
    if type(identity) is not int or not 0 < identity < 2**63 or type(payload.get('pipeline_wave_completed')) is not bool:
        raise ValueError('Invalid pipeline statistics contribution')
    return {('global', 0, f'pipeline-waves:{identity}'): {
        'objects': 1, 'completed_waves': int(payload['pipeline_wave_completed'])}}


def prepare_upgrade(connection):
    """Rewind small wave metadata only, in active capture namespaces only."""
    from app import console_read_models as rm
    owners = select(rm.control.c.tenant_id).where(rm.control.c.id.in_((1, 2)), rm.control.c.capture_enabled.is_(True))
    connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.tenant_id.in_(owners),
        facts.checkpoint.c.entity_type == 'waves').values(cursor_id=0, done=False))
    connection.execute(update(facts.panel_bootstrap).where(facts.panel_bootstrap.c.tenant_id.in_(owners))
        .values(wave_cursor=0, waves_done=False))


def _fail():
    from app import console_read_models as rm
    raise rm.ProjectionUnavailable('Insumos de histórico de pipelines em preparação ou incompatíveis.')


def counts(view, identity, *, require_caught_up=True):
    """Two exact cell PKs (unknown guard + totals), never an HTTP API."""
    from app import main, console_read_models as rm, console_read_panels as panels
    if panels.current(view.session) is not view or type(identity) is not int or not 0 < identity < 2**63:
        raise ValueError('Pipeline inputs require the admitted Root builder')
    from app import console_source_report_pages as pages
    pages._check(view)
    current = rm.state(view.connection)
    if (current['tenant_id'] != view.tenant or not current['baseline_complete']
            or not current['capture_enabled'] or current['state'] != 'SHADOW'):
        _fail()
    source = view.connection.scalar(select(main.DynamicPipelineRun.source_id).where(main.DynamicPipelineRun.id == identity))
    if source is None:
        raise LookupError('Pipeline run not found')
    if not rm.scopes.source_allowed(view.connection, source):
        _fail()
    checkpoint = view.connection.scalar(select(facts.checkpoint.c.done).where(
        facts.checkpoint.c.tenant_id == view.tenant, facts.checkpoint.c.entity_type == 'waves'))
    if checkpoint is not True:
        _fail()
    if require_caught_up and rm.capture_namespace.pending(view.connection, view.tenant, entity_type='waves'):
        _fail()
    invalid = view.connection.scalar(select(func.substr(rm.cells.c.metrics_json, 1, MAX_POINT+1)).where(
        rm.cells.c.tenant_id == view.tenant, rm.cells.c.scope_type == 'global', rm.cells.c.scope_id == 0,
        rm.cells.c.dimension == f'pipeline-invalid:{source}'))
    if invalid is not None:
        _fail()  # Even malformed unknown evidence must never become zero.
    raw = view.connection.scalar(select(func.substr(rm.cells.c.metrics_json, 1, MAX_POINT+1)).where(
        rm.cells.c.tenant_id == view.tenant, rm.cells.c.scope_type == 'global', rm.cells.c.scope_id == 0,
        rm.cells.c.dimension == f'pipeline-waves:{identity}'))
    try:
        if raw is not None and len(raw) > MAX_POINT:
            _fail()
        value = json.loads(raw) if raw is not None else {}
        if (type(value) is not dict or not set(value) <= {'objects', 'completed_waves'}
                or any(type(item) is not int or not 0 <= item < 2**63 for item in value.values())
                or value.get('completed_waves', 0) > value.get('objects', 0)
                or raw is not None and not value.get('objects')):
            _fail()
        result = dict(waves=value.get('objects', 0), completed_waves=value.get('completed_waves', 0))
        pages._check(view)
        return result
    except (ValueError, TypeError, RecursionError):
        _fail()


def build_wave(view, identity):
    """One paid wave publication, no run-wide wave/object traversal."""
    from app import console_read_models as rm, console_source_report_pages as pages
    from app.console_export_report_values import MAX_WAVE_LEDGER
    pages._check(view)
    raw = view.connection.scalar(select(func.substr(rm.ledger.c.payload_json, 1, MAX_WAVE_LEDGER+1)).where(
        rm.ledger.c.tenant_id == view.tenant, rm.ledger.c.entity_type == 'waves', rm.ledger.c.entity_id == identity))
    if raw is None:
        return None
    try:
        if len(raw) > MAX_WAVE_LEDGER:
            _fail()
        packet = json.loads(raw)
        if (type(packet.get('pipeline_statistics_version')) is not int or packet['pipeline_statistics_version'] != VERSION
                or packet.get('pipeline_statistics_invalid') is not False):
            _fail()
        run = packet.get('pipeline_run_id')
        if run is None:
            return None
        if (type(run) is not int or not 0 < run < 2**63 or type(packet.get('s')) is not int
                or packet['s'] < 1 or type(packet.get('t')) is not str or not 0 < len(packet['t']) <= 64
                or type(packet.get('pipeline_wave_completed')) is not bool
                or packet['pipeline_wave_completed'] != (packet['t'] in SUCCEEDED)):
            _fail()
        if not rm.scopes.source_allowed(view.connection, packet['s']):
            return None
        # Transfer time is object truth, NOT lane intervals, service prediction or the
        # historical source maximum that survives deletion/reprocessing.
        last = facts.edge(view.connection, view.tenant, 'objects', 'wave', identity, 'completed_at', last=True)
        started = facts.edge(view.connection, view.tenant, 'objects', 'wave', identity, 'requested_at')
        result = dict(protocol=VERSION, wave_id=identity, source_id=packet['s'],
            pipeline_run_id=run, completed=packet['pipeline_wave_completed'],
            started_at=started, last_transfer_at=last)
        pages._json(result, MAX_POINT)
        pages._check(view)
        return result
    except (ValueError, TypeError, KeyError, RecursionError, OverflowError):
        _fail()
