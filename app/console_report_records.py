"""Applied, bounded metadata pages for wave reports, owned by the Root.

These are public report fields, not provider response bodies or credentials.
Oversized text is a preview with explicit lengths; full text must be accessed
separately in bounded chunks. No history enumeration happens at read time.
"""

import hashlib
import json
from datetime import datetime, timezone
from types import SimpleNamespace

from sqlalchemy import (BigInteger, Column, DateTime, Index, MetaData, String,
                        Table, Text, delete, func, select, tuple_, update)

from app import console_read_facts as facts

VERSION = 1
PAGE_SIZE = 50
MAX_PAGE = 100
TEXT_LIMIT = 2048
MAX_PACKET = 131072
FIELDS = {
    'tasks': ('kind', 'state', 'attempts', 'error'),
    'restore_attempts': ('job_id', 'aws_region', 'job_status', 'expected_objects',
        'succeeded_objects', 'failed_objects', 'manifest_key', 'report_manifest_key',
        'batch_describe_requests', 'completion_report_list_requests',
        'completion_report_get_requests', 'failure_summary', 'created_at', 'completed_at'),
    'transfer_lane_segments': ('worker_slot', 'started_at', 'completed_at',
        'bytes_transferred', 'object_count', 'entry_reason', 'exit_reason', 'nearest_expiry_at'),
    'transfer_dispatch_batches': ('state', 'priority_band', 'priority_score', 'object_limit',
        'byte_limit', 'object_count', 'bytes_planned', 'worker_target', 'reason',
        'preempted_batch_id', 'started_at', 'completed_at'),
}
KINDS = tuple(FIELDS)
TEXT_FIELDS = frozenset(('kind', 'state', 'error', 'job_id', 'aws_region', 'job_status',
    'manifest_key', 'report_manifest_key', 'failure_summary', 'entry_reason', 'exit_reason',
    'priority_band', 'reason'))
TEXT_LIMITS = dict(kind=80, state=80, job_id=129, aws_region=64, job_status=64, priority_band=16)
NUMERIC_FIELDS = frozenset(('attempts', 'expected_objects', 'succeeded_objects', 'failed_objects',
    'batch_describe_requests', 'completion_report_list_requests', 'completion_report_get_requests',
    'worker_slot', 'bytes_transferred', 'object_count', 'priority_score', 'object_limit',
    'byte_limit', 'bytes_planned', 'worker_target', 'preempted_batch_id'))
NULLABLE_NUMBERS = frozenset(('worker_slot', 'preempted_batch_id'))
TEMPORAL = frozenset(('transfer_lane_segments', 'transfer_dispatch_batches'))
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

metadata = MetaData()
records = Table('console_report_records', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('entity_type', String(64), primary_key=True),
    Column('entity_id', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, nullable=False),
    Column('record_kind', String(80)),
    Column('order_at', DateTime(timezone=True), nullable=False),
    Column('payload_json', Text, nullable=False),
    Index('ix_console_report_records_wave_id', 'tenant_id', 'entity_type', 'wave_id', 'entity_id'),
    Index('ix_console_report_records_wave_time', 'tenant_id', 'entity_type', 'wave_id', 'order_at', 'entity_id'),
    Index('ix_console_report_records_wave_kind', 'tenant_id', 'entity_type', 'wave_id', 'record_kind', 'entity_id'))


def columns(kind, available):
    """Fixed SQL projections bound text before crossing the driver boundary."""
    output = []
    for field in FIELDS.get(kind, ()):
        if field not in available:
            continue
        if field in TEXT_FIELDS:
            limit = TEXT_LIMITS.get(field, TEXT_LIMIT)
            output.extend((f'substr({field},1,{limit}) AS {field}',
                f'length({field}) AS report_text_length_{field}'))
        else:
            output.append(field)
    return output


def encode(kind, row):
    if kind not in FIELDS:
        return {}
    body, lengths = {}, {}
    try:
        for field in FIELDS[kind]:
            if field not in row:
                raise ValueError('Missing report field')
            value = row[field]
            if field in TEXT_FIELDS:
                if value is not None and not isinstance(value, str):
                    raise ValueError('Invalid report text')
                size = row.get('report_text_length_'+field, len(value) if value is not None else 0) or 0
                if type(size) is not int or size < 0:
                    raise ValueError('Invalid report text length')
                limit = TEXT_LIMITS.get(field, TEXT_LIMIT)
                value = value[:limit] if value is not None else None
                if size > limit:
                    lengths[field] = size
            elif field in NUMERIC_FIELDS:
                if value is None and field not in NULLABLE_NUMBERS:
                    value = 0
                if value is not None and (type(value) is not int or value < 0):
                    raise ValueError('Invalid report number')
            elif value is not None:
                value = facts.timestamp(value).isoformat()
            body[field] = value
        if kind in TEMPORAL and body['started_at'] is None:
            raise ValueError('Missing report order timestamp')
        record = dict(fields=body, text_lengths=lengths)
    except (TypeError, ValueError, OverflowError):
        record = None  # Quarantine this reader, never turn malformed evidence into an empty history.
    # The ordinary applied ledger retains a digest, not a second body copy.
    # Existing strict timeline/Batch ledger readers keep their small packets.
    raw = json.dumps(record, sort_keys=True, separators=(',', ':'), allow_nan=False)
    result = dict(report_record_version=VERSION, report_record=record,
        report_record_digest=hashlib.sha256(raw.encode()).hexdigest())
    if kind == 'transfer_lane_segments' and 'queue_item_id' in row:
        queue_id = row['queue_item_id']
        result['report_queue_item_id'] = queue_id if type(queue_id) is int and 0 < queue_id < 2**63 else None
    return result


def ledger_payload(payload):
    return {key: value for key, value in payload.items() if key != 'report_record'} if payload else payload


def sync(connection, tenant, changes):
    from app import console_read_models as rm
    from app import console_flight_board_inputs as board
    rows, removed = [], []
    for (kind, identity), payload in changes.items():
        if kind not in FIELDS:
            continue
        if not payload or payload.get('w') is None:
            removed.append((kind, identity))
            continue
        record = payload.get('report_record') if payload.get('report_record_version') == VERSION else None
        fields = record['fields'] if record else {}
        order_at = facts.timestamp(fields.get('started_at')) or EPOCH
        if kind == 'restore_attempts' and board._attempt_version(payload):
            try:
                order_at = board.attempt_time(payload)
            except (ValueError, TypeError, KeyError, OverflowError):
                pass  # The compensable board invalid counter blocks its point.
        rows.append(dict(tenant_id=tenant, entity_type=kind, entity_id=identity,
            wave_id=payload['w'], record_kind=fields.get('kind'),
            order_at=order_at,
            payload_json=rm.dumps(record)))
    if rows:
        rm._upsert(connection, records, rows, ('tenant_id', 'entity_type', 'entity_id'),
            ('wave_id', 'record_kind', 'order_at', 'payload_json'), bulk_parameters=True)
    if removed:
        connection.execute(delete(records).where(records.c.tenant_id == tenant, rm.entity_predicate(records, removed)))


def prepare_upgrade(connection):
    connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.entity_type.in_(KINDS))
        .values(cursor_id=0, done=False))


def ready(connection, current):
    from app import console_read_models as rm
    if (current['tenant_id'] != rm.state(connection)['tenant_id'] or not current['baseline_complete']
            or current['state'] != 'SHADOW' or not current['capture_enabled']):
        return False
    for table, field in ((rm.bootstrap, 'enumerated'), (facts.checkpoint, 'done')):
        states = dict(connection.execute(select(table.c.entity_type, table.c[field]).where(
            table.c.tenant_id == current['tenant_id'], table.c.entity_type.in_(KINDS))).all())
        if set(states) != set(KINDS) or not all(states.values()):
            return False
    return True


def _decode(kind, row):
    from app import console_read_models as rm
    try:
        raw = row['body']
        if not isinstance(raw, str) or len(raw) > MAX_PACKET:
            raise ValueError('Oversized report metadata')
        record = json.loads(raw)
        if not isinstance(record, dict) or set(record) != {'fields', 'text_lengths'}:
            raise ValueError('Missing report metadata')
        body, lengths = record['fields'], record['text_lengths']
        if (not isinstance(body, dict) or set(body) != set(FIELDS[kind]) or not isinstance(lengths, dict)
                or not set(lengths) <= TEXT_FIELDS or any(type(size) is not int or size <= 0 for size in lengths.values())):
            raise ValueError('Invalid report metadata')
        # Validate bounded preview types again, without treating unknown data as zero.
        if encode(kind, dict(body, **{'report_text_length_'+key: size for key, size in lengths.items()}))['report_record'] != record:
            raise ValueError('Invalid report preview')
        if kind in TEMPORAL and facts.timestamp(body['started_at']) != facts.timestamp(row['order_at']):
            raise ValueError('Report order and displayed timestamp disagree')
        return SimpleNamespace(id=row['entity_id'], wave_id=row['wave_id'], **body,
            report_text_lengths=lengths)
    except (ValueError, TypeError, KeyError, RecursionError, OverflowError) as error:
        raise rm.ProjectionUnavailable('Histórico do relatório indisponível; necessária revisão administrativa.') from error


def page(connection, current, wave_id, kind, *, after=None, limit=PAGE_SIZE, record_kind=None):
    """Indexed keyset with one lookahead. Descending selection matches recent history.

    Private compositors reverse tasks and intervals for chronological display;
    attempts remain newest first. All historical rows remain addressable.
    """
    from app import console_read_models as rm
    if (kind not in FIELDS or type(wave_id) is not int or wave_id < 1 or type(limit) is not int
            or not 1 <= limit <= MAX_PAGE or (record_kind is not None and kind != 'tasks')):
        raise ValueError('Invalid report metadata page')
    if not ready(connection, current) or not rm.scopes.covers_reader(connection, 'wave', wave_id):
        raise rm.ProjectionUnavailable('Históricos do relatório aguardando consolidação completa.')
    return _page_rows(connection, current, wave_id, kind, after=after, limit=limit, record_kind=record_kind)


def _page_rows(connection, current, wave_id, kind, *, after=None, limit=PAGE_SIZE, record_kind=None):
    """Pure persisted page; public callers must prove signed coverage first."""
    if (kind not in FIELDS or type(wave_id) is not int or wave_id < 1 or type(limit) is not int
            or not 1 <= limit <= MAX_PAGE or (record_kind is not None and kind != 'tasks')):
        raise ValueError('Invalid report metadata page')
    query = select(records.c.entity_id, records.c.wave_id, records.c.order_at,
        func.substr(records.c.payload_json, 1, MAX_PACKET+1).label('body')).where(
            records.c.tenant_id == current['tenant_id'], records.c.entity_type == kind, records.c.wave_id == wave_id)
    if record_kind is not None:
        query = query.where(records.c.record_kind == record_kind)
    temporal = kind in TEMPORAL
    if after is not None:
        if (not isinstance(after, dict) or set(after) != ({'id', 'at'} if temporal else {'id'})
                or type(after.get('id')) is not int or after['id'] < 1):
            raise ValueError('Invalid report metadata cursor')
        if temporal:
            if not isinstance(after['at'], str) or len(after['at']) > 40:
                raise ValueError('Invalid report timestamp')
            stamp = facts.timestamp(after['at'])
            if stamp is None:
                raise ValueError('Missing report timestamp')
            query = query.where(tuple_(records.c.order_at, records.c.entity_id) < tuple_(stamp, after['id']))
        else:
            query = query.where(records.c.entity_id < after['id'])
    query = query.order_by(*((records.c.order_at.desc(), records.c.entity_id.desc()) if temporal else (records.c.entity_id.desc(),)))
    rows = list(connection.execute(query.limit(limit+1)).mappings())
    values = [_decode(kind, row) for row in rows]  # Validate the lookahead too.
    position = None
    if len(rows) > limit:
        row = rows[limit-1]
        position = dict(id=row['entity_id'])
        if temporal:
            position['at'] = facts.timestamp(row['order_at']).isoformat()
    return dict(items=values[:limit], next=position)
