"""Operator health snapshot. No inventory, remote calls or scheduling writes."""
import json
import logging
import re
import threading
import time

from sqlalchemy import func, select, text

from app import aws_auth_blocker as auth
from app.aws_call_audit import redact_aws_message
from app.console_restore_monitor import TRANSFERRING, RESTORING, SCHEDULED


def safe_message(value):
    value = redact_aws_message(value)
    if re.search(r'(?i)private.key|secret|access.key|authorization|password|token\s*[:=]|credential|signature|ocid1\.|s3://', value):
        return None
    return value or None


def collect(session):
    from app.main import Wave, Source, Task, Event, utcnow
    blocks = session.execute(select(auth.blocks).where(auth.blocks.c.state == 'BLOCKED')).mappings().all()
    sources = auth.affected_sources(session, blocks)
    incidents, owners = [], {}
    messages = {}
    if blocks:
        for msg in session.scalars(select(Event.message).where(Event.kind == 'AWS_AUTH_EVIDENCE')
                                   .order_by(Event.id.desc()).limit(500)):
            key, _, detail = msg.partition(' ')
            messages.setdefault(key, safe_message(detail))
    for block in blocks:
        affected = sources[block['context_key']]
        if not affected:
            continue
        incident = {k: block[k] for k in ('connection_id', 'aws_region', 'operation', 'error_code',
                                          'request_id', 'last_failure_at')}
        incident.update(message=messages.get(block['incident_id']), source_ids=[s.id for s in affected])
        for source in affected:
            owners[source.id] = len(incidents)
        incidents.append(incident)

    waves = dict(session.execute(select(Wave.id, Wave.source_id).join(Source, Wave.source_id == Source.id)
        .where(Source.archived_at.is_(None), Wave.status.in_(TRANSFERRING + RESTORING + SCHEDULED +
            ('RESTORE_REQUEST_FAILED', 'RESTORE_REAPPROVAL_REQUIRED', 'FAILED', 'TRANSFERRED_WITH_ERRORS')))
        ).all())
    issues = {wid: dict(severity='danger', incident=owners[sid]) for wid, sid in waves.items() if sid in owners}
    # Never resurrect an older error after a new attempt of the same kind.
    latest = select(func.max(Task.id)).where(Task.wave_id.in_(select(Wave.id).where(
        Wave.status.not_in(('COMPLETED', 'VERIFIED', 'SUPERSEDED', 'PAUSED')))),
        Task.kind.in_(('POLL_RESTORE', 'SUBMIT_BATCH_RESTORE', 'PREPARE_STANDARD', 'TRANSFER_CONTINUOUS'))
        ).group_by(Task.wave_id, Task.kind)
    for wid, kind, state, error, failures in session.execute(
            select(Task.wave_id, Task.kind, Task.state, Task.error, Task.failure_count)
            .where(Task.id.in_(latest), Task.state.in_(('FAILED', 'READY'))).order_by(Task.id.desc())):
        if wid not in waves or (state == 'READY' and (not failures or not error)):
            continue
        if error in ('RestorePollMaintenancePause', 'AWS authentication context blocked; operator validation/unlock required'):
            continue
        issue = issues.setdefault(wid, {})
        if issue.get('task') and (state != 'FAILED' or issue['severity'] == 'danger'):
            continue
        issue.update(task=kind, severity='danger' if state == 'FAILED' or 'incident' in issue else 'warning')
        issue['detail'] = safe_message(error) if (error or '').startswith('ClientError (') else None
    from app import restore_recovery
    for wid in session.scalars(restore_recovery.missing()):
        if wid in waves:
            issues.setdefault(wid, {}).update(severity='danger', missing_restore=True)
    from app.express_dispatch_control import pending_legacy_dispatch
    pending = pending_legacy_dispatch(session)
    if pending and waves.get(pending[0]) == pending[1]['source_id']:
        wid, recovery = pending
        issues.setdefault(wid, {}).update(severity='danger', legacy_dispatch=recovery)
    # Read only worker-produced page summaries, never scan the object inventory.
    recovery = {}
    polls = select(func.max(Task.id)).where(Task.wave_id.in_(waves),
        Task.kind == 'POLL_RESTORE').group_by(Task.wave_id)
    latest_pages = select(func.max(Event.id)).where(Event.kind == restore_recovery.SUMMARY,
        Event.wave_id.in_(waves)).group_by(Event.wave_id)
    for wid, raw, at, tid, state, error in session.execute(
            select(Event.wave_id, Event.message, Event.created_at, Task.id, Task.state, Task.error)
            .join(Task, Task.wave_id == Event.wave_id)
            .where(Event.id.in_(latest_pages), Task.id.in_(polls))):
        try:
            page = json.loads(raw)
        except (TypeError, ValueError):
            continue
        if (not isinstance(page, dict) or page.get('task') != tid
                or not all(isinstance(page.get(k), dict) for k in ('counts', 'reasons'))):
            continue
        held = state == 'FAILED' and (error or '').startswith(restore_recovery.HOLD)
        recovery[wid] = dict(at=at, counts=page['counts'], reasons=page['reasons'], held=held)
        if held:
            issue = issues.setdefault(wid, {})
            issue.pop('missing_restore', None)
            issue.update(severity='danger', evidence_hold=True)
    return dict(at=utcnow(), incidents=incidents, waves=issues, recovery=recovery)


_lock = threading.Lock()
_snapshot = None
_next = 0


def cached(factory):
    """Single flight per API process, retaining the last successful snapshot."""
    global _next
    if time.monotonic() >= _next and _lock.acquire(False):
        def refresh():
            global _snapshot, _next
            try:
                with factory() as session:
                    if session.get_bind().dialect.name == 'postgresql':
                        session.execute(text("SET LOCAL statement_timeout = '3s'"))
                    _snapshot = collect(session)
            except Exception as exc:
                logging.getLogger(__name__).warning("Wave health unavailable: %s", type(exc).__name__)
            finally:
                _next = time.monotonic() + 15
                _lock.release()
        threading.Thread(target=refresh, name='wave-health', daemon=True).start()
    return _snapshot
