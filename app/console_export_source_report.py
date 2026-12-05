"""Deterministic bounded CSV parts from a sealed native source-report input.

No source/wave/inventory lookup, no legacy serializer, no cloud access. Header,
QUOTE_MINIMAL, CRLF, integer precision, NULL and timestamp spelling match the
existing source report. Only fixed-size typed scalars enter csv.writer.
"""
import csv
import hashlib
import io
import json

from sqlalchemy import select

from app import console_export_inputs as source, console_export_jobs as jobs
from app.console_export_store import PART_BYTES, Part
from app.console_read_facts import timestamp

HEADER = ('source', 'wave_id', 'wave_name', 'status', 'objects', 'bytes',
    'transferred_objects', 'transferred_bytes', 'failed_objects', 'restore_requested_at',
    'first_available_at', 'all_available_at', 'restore_elapsed_seconds',
    'predicted_transfer_service_seconds', 'transfer_calendar_elapsed_seconds', 'transfer_forecast_basis')
FIELDS = ('wave_id', 'wave_name', 'status', 'objects', 'bytes', 'transferred_objects',
    'transferred_bytes', 'failed_objects', 'restore', 'predicted_transfer_service_seconds',
    'transfer_calendar_elapsed_seconds', 'transfer_forecast_basis')
TIMES = ('requested_at', 'first_available_at', 'last_available_at')
ROW_BYTES = 16384


def _checkpoint(value, rows):
    if value == {}:
        return dict(v=1, row=0, header=False, last_wave_id=0)
    if (type(value) is not dict or set(value) != {'v', 'row', 'header', 'last_wave_id'}
            or type(value['v']) is not int or value['v'] != 1 or type(value['header']) is not bool
            or not jobs._int(value['row'], 0, rows) or not jobs._int(value['last_wave_id'])
            or not value['header'] and (value['row'] or value['last_wave_id'])
            or (value['row'] == 0) != (value['last_wave_id'] == 0)):
        raise jobs.Unavailable('EXPORT_REPORT_CHECKPOINT_INCOMPATIBLE')
    return dict(value)


def verifier(job_id):
    """Native proof tied to exactly one owning job, not a caller's namespace."""
    def verify(connection, candidate, checkpoint, *, complete):
        expected = source.point(connection, job_id)
        if candidate != expected:
            return False
        state = _checkpoint(checkpoint, expected['rows'])
        return not complete or state['header'] and state['row'] == expected['rows']
    return verify


def _number(reader, node, *, nullable=False, minimum=0, maximum=2**127-1):
    # PostgreSQL SUM(bigint) is numeric, not bigint; totals may legitimately
    # exceed 64 bits. Keep exact integers, never round via a float.
    value = reader.scalar(node, kind='number', max_chars=39)
    if value is None and nullable:
        return None
    if not jobs._int(value, minimum, maximum):
        raise jobs.Unavailable('EXPORT_REPORT_NUMBER_INCOMPATIBLE')
    return value


def _string(reader, node, maximum):
    value = reader.scalar(node, kind='string', max_chars=maximum*12+2)
    if type(value) is not str or not 1 <= len(value) <= maximum:
        raise jobs.Unavailable('EXPORT_REPORT_STRING_INCOMPATIBLE')
    return value


def _row(connection, frame, cursor, reader, budget):
    budget.pay(1, 2048+ROW_BYTES)
    wave = connection.execute(select(*source._node_columns()).where(source.nodes.c.input_id == frame['input_id'],
        source.nodes.c.parent_id == frame['waves_node'], source.nodes.c.member_index == cursor['row']).limit(1)).mappings().first()
    if wave is None or wave['kind'] != 'object':
        raise jobs.Unavailable('EXPORT_REPORT_ROW_MISSING')
    fields = source._fields(connection, frame, wave['node_id'], FIELDS, budget)
    identity = _number(reader, fields['wave_id'], minimum=1, maximum=2**63-1)
    if identity <= cursor['last_wave_id']:
        raise jobs.Unavailable('EXPORT_REPORT_ROW_ORDER')
    if fields['restore']['kind'] != 'object':
        raise jobs.Unavailable('EXPORT_REPORT_RESTORE_INCOMPATIBLE')
    timing = source._fields(connection, frame, fields['restore']['node_id'], (*TIMES, 'restore_elapsed_seconds'), budget)
    dates = []
    for key in TIMES:
        value = reader.scalar(timing[key], kind='string', max_chars=128)
        if value is not None and (type(value) is not str or not 1 <= len(value) <= 64):
            raise jobs.Unavailable('EXPORT_REPORT_DATE_INCOMPATIBLE')
        try:
            dates.append(str(timestamp(value)) if value else '')
        except (ValueError, OverflowError, TypeError):
            raise jobs.Unavailable('EXPORT_REPORT_DATE_INCOMPATIBLE') from None
    values = [_string(reader, fields['wave_name'], 128), _string(reader, fields['status'], 64)]
    values += [_number(reader, fields[key]) for key in ('objects', 'bytes', 'transferred_objects', 'transferred_bytes', 'failed_objects')]
    values += dates + [_number(reader, timing['restore_elapsed_seconds'], nullable=True),
        _number(reader, fields['predicted_transfer_service_seconds']),
        _number(reader, fields['transfer_calendar_elapsed_seconds'], nullable=True),
        _string(reader, fields['transfer_forecast_basis'], 128)]
    return identity, values


def _csv(values):
    content = io.StringIO(newline='')
    csv.writer(content).writerow(values)
    result = content.getvalue().encode('utf-8')
    if len(result) > ROW_BYTES:
        raise jobs.Unavailable('EXPORT_REPORT_ROW_BYTE_ADMISSION')
    return result


def build(connection, job_id, checkpoint, budget, *, max_bytes=PART_BYTES):
    """One paid part. Replaying a committed intent must reuse its end cursor.

    Return None only at certified EOF. Admission exhaustion before a full row
    leaves the caller's checkpoint intact; no partial row is ever emitted.
    The caller owns plan/commit transaction boundaries and lease renewal.
    """
    source._root_budget(connection, budget)
    if not jobs._int(max_bytes, ROW_BYTES, PART_BYTES):
        raise ValueError('Invalid report part budget')
    proof = source.point(connection, job_id)
    frame = source._frame(connection, job_id)
    state = _checkpoint(checkpoint, proof['rows'])
    if state['header'] and state['row'] == proof['rows']:
        return None
    budget.pay(size=source.FRAME_UNIT_BYTES)
    reader = source.Reader(connection, frame, budget)
    fields = source._fields(connection, frame, frame['source_node'], ('name',), budget)
    name = _string(reader, fields['name'], 128)
    body = bytearray()
    if not state['header']:
        budget.pay(1, ROW_BYTES)
        body.extend(_csv(HEADER))
        state['header'] = True
    while state['row'] < proof['rows'] and len(body)+ROW_BYTES <= max_bytes:
        try:
            identity, values = _row(connection, frame, state, reader, budget)
        except source.Deferred:
            if not body:
                raise
            break
        encoded = _csv([name, identity, *values])
        body.extend(encoded)
        state.update(row=state['row']+1, last_wave_id=identity)
    if not body:
        raise source.Deferred('EXPORT_REPORT_UNIT_EXHAUSTED')
    return bytes(body), state


@jobs._atomic
def plan(connection, lease, budget):
    """Persist expected bytes/end cursor; publication MUST use a later txn."""
    row = jobs._held(connection, lease)
    if row['state'] != 'BUILDING' or row['kind'] != 'source-report':
        raise jobs.Unavailable('EXPORT_REPORT_JOB_INCOMPATIBLE')
    previous = jobs._intent(connection, lease.job_id, row['next_part'])
    if previous is not None:
        return lease  # A restart must commit the exact previous plan first.
    result = build(connection, lease.job_id, row['checkpoint'], budget)
    if result is None:
        return lease
    body, checkpoint = result
    part = Part(row['next_part'], len(body), hashlib.sha256(body).hexdigest())
    return jobs.plan_part(connection, lease, part, checkpoint)


@jobs._atomic
def commit(connection, lease, store, budget):
    """Regenerate exactly the admitted row range, independent of new budgets."""
    row = jobs._held(connection, lease)
    intent = jobs._intent(connection, lease.job_id, row['next_part'])
    if intent is None or intent['state'] != 'PLANNED':
        raise jobs.Unavailable('EXPORT_PART_PLAN_MISSING')
    target = json.loads(intent['checkpoint_json'])
    # Byte length alone cannot define a row boundary. Use the planned cursor
    # as the explicit stopping point, so a larger later unit cannot append.
    source._root_budget(connection, budget)
    frame = source._frame(connection, lease.job_id)
    source.point(connection, lease.job_id)
    state = _checkpoint(row['checkpoint'], frame['row_count'])
    target = _checkpoint(target, frame['row_count'])
    if (not target['header'] or target['row'] < state['row']
            or target == state or target['row'] == state['row'] and state['header']):
        raise jobs.Unavailable('EXPORT_REPORT_PLAN_CURSOR')
    reader = source.Reader(connection, frame, budget)
    budget.pay(size=source.FRAME_UNIT_BYTES)
    fields = source._fields(connection, frame, frame['source_node'], ('name',), budget)
    name = _string(reader, fields['name'], 128)
    body = bytearray()
    if not state['header']:
        budget.pay(1, ROW_BYTES)
        body.extend(_csv(HEADER)); state['header'] = True
    while state['row'] < target['row']:
        identity, values = _row(connection, frame, state, reader, budget)
        encoded = _csv([name, identity, *values])
        if len(body)+len(encoded) > intent['size_bytes']:
            raise jobs.Unavailable('EXPORT_REPORT_PLAN_INTEGRITY')
        body.extend(encoded); state.update(row=state['row']+1, last_wave_id=identity)
    if state != target or len(body) != intent['size_bytes']:
        raise jobs.Unavailable('EXPORT_REPORT_PLAN_INTEGRITY')
    return jobs.commit_part(connection, lease, store, bytes(body), verifier=verifier(lease.job_id))
