"""Sparse, compensable timeline selectors over already-applied metadata.

History size must not determine the cost of opening or publishing a wave
report. Root replaces these fixed aliases in its ordinary facts transaction;
readers use indexed extrema and at most one submitted-attempt point lookup.
No provider bodies, manifest keys or Batch result rows are copied here.
"""

import hashlib
import json
from types import SimpleNamespace

from sqlalchemy import func, select, update

from app import console_read_facts as facts

VERSION = 1
KINDS = ('events', 'discovery_jobs', 'restore_attempts')
EVENTS = {
    'BATCH_RESTORE_SUBMITTED': 'report_batch_submitted',
    'RESTORE_REQUEST_ACCEPTED': 'report_restore_accepted',
    'RESTORE_REQUEST_FAILED': 'report_restore_failed',
}
INVENTORY = 'report_inventory_completions'
MANIFESTED = 'report_manifested_attempts'
SUBMITTED = 'report_submitted_attempts'
PROBE = 'INTELLIGENT_TIERING_ARCHIVE_PROBE'
MAX_PACKET = 16384


def _digest(value):
    return hashlib.sha256(value.encode()).hexdigest() if isinstance(value, str) and value else None


def encode(kind, row):
    if kind not in KINDS:
        return {}
    value = dict(report_timeline_version=VERSION)
    if kind == 'discovery_jobs':
        # SQL `mode != probe` excludes NULL too. Do not broaden that predicate.
        value['report_inventory_complete'] = bool(row.get('state') == 'SUCCEEDED'
            and row.get('completed_at') is not None and row.get('mode') is not None
            and row['mode'] not in (PROBE, 'INCREMENTAL_PREFIX'))
    elif kind == 'restore_attempts':
        value.update(report_manifested=bool(row.get('report_manifest_present',row.get('manifest_key'))),
            report_submitted=bool(row.get('job_id')), report_job_digest=_digest(row.get('job_id')))
    return value


def aliases(kind, payload):
    """Include None tombstones so correction/reparent/delete removes old aliases."""
    current = payload if payload and payload.get('report_timeline_version') == VERSION else None
    if kind == 'events':
        return {alias: current if current and current.get('kind') == event else None
            for event, alias in EVENTS.items()}
    if kind == 'discovery_jobs':
        return {INVENTORY: current if current and current.get('report_inventory_complete') is True else None}
    if kind == 'restore_attempts':
        return {MANIFESTED: current if current and current.get('report_manifested') is True else None,
            SUBMITTED: current if current and current.get('report_submitted') is True else None}
    return {}


def prepare_upgrade(connection):
    # Re-resolve only old metadata packets through Root's bounded replay.
    # Migration/startup does not inspect any growing history or rebuild facts.
    connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.entity_type.in_(KINDS))
        .values(cursor_id=0, done=False))


def ready(connection, current):
    from app import console_read_models as rm
    if (current['tenant_id'] != rm.state(connection)['tenant_id'] or not current['baseline_complete']
            or not current['capture_enabled'] or current['state'] != 'SHADOW'):
        return False
    for table, done in ((rm.bootstrap, 'enumerated'), (facts.checkpoint, 'done')):
        rows = dict(connection.execute(select(table.c.entity_type, table.c[done]).where(
            table.c.tenant_id == current['tenant_id'], table.c.entity_type.in_(KINDS))).all())
        if set(rows) != set(KINDS) or not all(rows.values()):
            return False
    return True


def inputs(view, wave):
    from app import main, console_read_models as rm, console_read_panels as panels
    if panels.current(view.session) is not view:
        raise RuntimeError('Timeline requires the private report builder context')
    current = rm.state(view.connection)
    if (current['tenant_id'] != view.tenant or not ready(view.connection, current)
            or not rm.scopes.covers_reader(view.connection, 'wave', wave.id)):
        raise rm.ProjectionUnavailable('Marcos da timeline aguardando consolidação completa.')
    event_times = {event: (facts.edge(view.connection, view.tenant, alias, 'wave', wave.id, 'observed_at'),
        facts.edge(view.connection, view.tenant, alias, 'wave', wave.id, 'observed_at', last=True))
        for event, alias in EVENTS.items()}
    table = facts.facts
    discovery_at = view.connection.scalar(select(table.c.completed_at).where(table.c.tenant_id == view.tenant,
        table.c.entity_type == INVENTORY, table.c.source_id == wave.source_id,
        table.c.completed_at.is_not(None), table.c.completed_at <= facts.timestamp(wave.created_at))
        .order_by(table.c.completed_at.desc()).limit(1))
    manifested = facts.recent(view.connection, view.tenant, MANIFESTED, 'wave', wave.id, limit=1)
    submitted = facts.recent(view.connection, view.tenant, SUBMITTED, 'wave', wave.id, limit=1)
    attempt = None
    if submitted:
        row = view.connection.execute(select(main.RestoreAttempt.id, main.RestoreAttempt.wave_id,
            func.substr(main.RestoreAttempt.job_id,1,129).label('job_id'))
            .where(main.RestoreAttempt.id == submitted[0])).mappings().first()
        attempt = SimpleNamespace(**row) if row is not None else None
        raw = view.connection.scalar(select(func.substr(rm.ledger.c.payload_json, 1, MAX_PACKET+1)).where(
            rm.ledger.c.tenant_id == view.tenant, rm.ledger.c.entity_type == 'restore_attempts',
            rm.ledger.c.entity_id == submitted[0]))
        try:
            if not isinstance(raw, str) or len(raw) > MAX_PACKET:
                raise ValueError('Missing applied timeline attempt')
            payload = json.loads(raw)
            if (not isinstance(payload, dict) or payload.get('report_timeline_version') != VERSION
                    or payload.get('w') != wave.id or attempt is None or attempt.wave_id != wave.id
                    or not payload.get('report_submitted') or not attempt.job_id or len(attempt.job_id)>128
                    or payload.get('report_job_digest') != _digest(attempt.job_id)):
                raise ValueError('Timeline attempt changed before consolidation')
        except (ValueError, TypeError, RecursionError) as error:
            raise rm.ProjectionUnavailable('Tentativa da timeline aguardando a mesma revisão aplicada.') from error
    return dict(event_times=event_times, discovery_at=facts.timestamp(discovery_at),
        manifested=bool(manifested), submitted=attempt)
