"""Bounded drill-down on durable queue decisions, without inventory scans."""
import json
from collections import defaultdict

from sqlalchemy import select, text

REPORT_LIMIT = 500
STATES = ('RETRY_WAIT', 'MULTIPART_RESUME')
EXPRESS_REFRESH = frozenset(('NEW_INPUT', 'UNAVAILABLE', 'RESTORE_CAPTURE_PENDING',
                             'RECOVERING', 'MEASUREMENT_WINDOW_SHORT',
                             'STALE_BUDGET', 'UNKNOWN_VERSION', 'NO_PART_FITS', 'NO_COMMIT_WINDOW',
                             'LEASE_BUSY', 'CONTROLLER_UNAVAILABLE', 'APPROVAL_BUSY', 'PEER_WINDOW_BUSY',
                             'OCCUPANCY_UNCERTAIN', 'STALE_SAMPLES'))
EXPRESS_HOLDS = EXPRESS_REFRESH | {'RESTORE_RISK', 'INSUFFICIENT_SLACK', 'DISPATCH_PAUSED',
                                   'LEASE_LOST', 'AUTHORITY_WINDOW_SHORT'}
RESUME_REASONS = EXPRESS_HOLDS | frozenset(('LEASE_EXPIRED', 'COOPERATIVE_CHECKPOINT', 'OPERATOR_RETRY',
                            'EXPRESS_WINDOW_CLOSED', 'EXPRESS_CREATE_UNCONFIRMED'))


def details_dict(raw):
    try:
        values = json.loads(raw or '{}')
    except (TypeError, ValueError):
        return {}
    return values if isinstance(values, dict) else {}


def remember_resume(item, reason):
    values = details_dict(item.priority_details_json)
    values['resume_reason'] = reason
    item.priority_details_json = json.dumps(values, sort_keys=True)


def reason_for(state, raw, decision):
    evidence = details_dict(raw)
    decision = (decision or '').lower()
    if state == 'MULTIPART_RESUME':
        if decision == 'express_create_unconfirmed':
            return 'EXPRESS_CREATE_UNCONFIRMED'
        reason = evidence.get('resume_reason')
        if isinstance(reason, str) and reason in RESUME_REASONS:
            return reason
        if decision.startswith('raiju lease expired;'):
            return 'LEASE_EXPIRED'
        if decision.startswith('cooperative maintenance/shutdown checkpoint;'):
            return 'COOPERATIVE_CHECKPOINT'
        if decision.startswith('operator approved copy-only retry'):
            return 'OPERATOR_RETRY'
        # An older failure does not explain a current cooperative resume.
        return 'RESUME_UNRECORDED'
    failure = evidence.get('last_transfer_error')
    failure = failure if isinstance(failure, dict) else {}
    provider = failure.get('oci')
    provider = provider if isinstance(provider, dict) else {}
    message = failure.get('message')
    message = message.lower() if isinstance(message, str) else ''
    if not message and decision.startswith('retry after transfer error:'):
        message = decision
    if (str(provider.get('http_status')) == '401' or decision.startswith('oci 401:')
            or 'http 401' in message and 'oci' in message):
        return 'OCI_AUTH'
    if any(term in message for term in ('timeout', 'timed out', 'deadline exceeded')):
        return 'TIMEOUT'
    if any(term in message for term in ('connection', 'network', 'broken pipe', 'short s3 range')):
        return 'CONNECTION'
    if failure or decision.startswith('retry after transfer error:'):
        return 'TRANSFER_ERROR'
    return 'RETRY_UNRECORDED'


def snapshot(session, now):
    from app.main import ObjectRecord, Source, TransferQueueItem as Queue

    if session.get_bind().dialect.name == 'postgresql':
        session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        session.execute(text("SET LOCAL statement_timeout = '3s'"))
        session.execute(text("SET LOCAL max_parallel_workers_per_gather = 0"))
    groups = defaultdict(lambda: {'bytes': 0, 'files': []})
    truncated = False
    for state in STATES:
        # The indexed state bounds the read. The PK join fetches names only
        # for returned queue rows, never by scanning ObjectRecord.
        queued = select(Queue.id, Queue.source_id, Queue.wave_id, Queue.object_id,
                        Queue.size_bytes, Queue.retry_at, Queue.attempts,
                        Queue.priority_details_json, Queue.decision_reason).join(
            Source, Source.id == Queue.source_id
        ).where(Queue.state == state, Source.archived_at.is_(None)).limit(REPORT_LIMIT + 1).subquery()
        rows = session.execute(select(queued, ObjectRecord.object_key, Source.name.label('source_name'))
            .join(Source, Source.id == queued.c.source_id)
            .outerjoin(ObjectRecord, ObjectRecord.id == queued.c.object_id)).mappings().all()
        truncated |= len(rows) > REPORT_LIMIT
        for row in rows[:REPORT_LIMIT]:
            group = groups[reason_for(state, row.priority_details_json, row.decision_reason)]
            group['bytes'] += row.size_bytes
            group['files'].append({key: row[key] for key in (
                'id', 'object_key', 'source_name', 'wave_id', 'size_bytes', 'retry_at', 'attempts')} | {'state': state})
    return {'as_of': now, 'truncated': truncated, 'limit_per_state': REPORT_LIMIT, 'groups': [
        {'reason': reason, 'bytes': group['bytes'],
         'files': sorted(group['files'], key=lambda row: row['id'])}
        for reason, group in sorted(groups.items(), key=lambda entry: (-len(entry[1]['files']), entry[0]))
    ]}
