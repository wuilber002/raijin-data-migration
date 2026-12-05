"""Deterministic CSV artifacts from the scalable frozen report rows.

Uses the existing job/part/manifest journal, not another file delivery pipeline.
The old JSON-input adapter remains separate for already admitted legacy jobs.
Runtime selection is deliberately not changed by importing this module.
"""
import hashlib
import json

from sqlalchemy import func, select

from app import console_export_inputs as inputs, console_export_jobs as jobs
from app import console_export_report_snapshot as frozen
from app import console_export_source_report as legacy
from app.console_export_store import PART_BYTES, Part

VERSION = 2
FIELDS = {'v', 'row', 'header', 'last_wave_id', 'input_chain'}


def _checkpoint(value, frame):
    if value == {}:
        return dict(v=VERSION, row=0, header=False, last_wave_id=0, input_chain=frame['initial_chain'])
    if (type(value) is not dict or set(value) != FIELDS or type(value['v']) is not int or value['v'] != VERSION
            or type(value['header']) is not bool or not jobs._int(value['row'], 0, frame['row_count'])
            or not jobs._int(value['last_wave_id']) or not jobs._hex(value['input_chain'], 64)
            or not value['header'] and (value['row'] or value['last_wave_id'])
            or (value['row'] == 0) != (value['last_wave_id'] == 0)
            or value['row'] == 0 and value['input_chain'] != frame['initial_chain']):
        raise jobs.Unavailable('EXPORT_NATIVE_REPORT_CHECKPOINT')
    return dict(value)


def _proof(connection, identity, candidate, checkpoint, *, complete):
    expected = frozen.point(connection, identity)
    if candidate != expected:
        return False
    frame = frozen._frame(connection, identity)
    state = _checkpoint(checkpoint, frame)
    if state['row']:
        boundary = connection.execute(select(frozen.rows.c.wave_id,
            func.substr(frozen.rows.c.chain, 1, 65)).where(frozen.rows.c.input_id == identity,
                frozen.rows.c.ordinal == state['row']-1)).first()
        if boundary is None or boundary != (state['last_wave_id'], state['input_chain']):
            return False
    if not complete:
        return True
    if not state['header'] or state['row'] != frame['row_count']:
        return False
    end = hashlib.sha256(bytes.fromhex(state['input_chain'])+b'EOF'+str(state['row']).encode()).hexdigest()
    extra = connection.execute(select(frozen.rows.c.ordinal).where(frozen.rows.c.input_id == identity,
        frozen.rows.c.ordinal >= state['row']).order_by(frozen.rows.c.ordinal).limit(1)).first()
    return end == frame['chain'] and extra is None


def verifier(identity):
    def verify(connection, candidate, checkpoint, *, complete):
        return _proof(connection, identity, candidate, checkpoint, complete=complete)
    return verify


def build(connection, identity, checkpoint, budget, *, max_bytes=PART_BYTES, stop=None):
    """One bounded part; an explicit end cursor makes committed replay exact."""
    inputs._root_budget(connection, budget)
    if not jobs._int(max_bytes, legacy.ROW_BYTES, PART_BYTES):
        raise ValueError('Invalid native report part size')
    budget.pay(size=frozen.FRAME_BYTES)
    point = frozen.point(connection, identity)
    frame = frozen._frame(connection, identity)
    state = _checkpoint(checkpoint, frame)
    proof = verifier(identity)
    if not proof(connection, point, state, complete=False):
        raise jobs.Unavailable('EXPORT_NATIVE_REPORT_BOUNDARY')
    if stop is None and proof(connection, point, state, complete=True):
        return None
    target = _checkpoint(stop, frame) if stop is not None else None
    if target is not None and (not target['header'] or target['row'] < state['row']
            or target == state or target['row'] == state['row'] and state['header']):
        raise jobs.Unavailable('EXPORT_NATIVE_REPORT_PLAN_CURSOR')
    body = bytearray()
    if not state['header']:
        budget.pay(1, legacy.ROW_BYTES)
        body.extend(legacy._csv(legacy.HEADER))
        state['header'] = True
    last_row = target['row'] if target is not None else frame['row_count']
    while state['row'] < last_row and len(body)+legacy.ROW_BYTES <= max_bytes:
        try:
            page = frozen.read_rows(connection, identity, budget, after=state['row'], chain=state['input_chain'], limit=1)
        except inputs.Deferred:
            if target is not None or not body:
                raise
            break
        if len(page['rows']) != 1:
            raise jobs.Unavailable('EXPORT_NATIVE_REPORT_ROW_MISSING')
        row = page['rows'][0]
        if not jobs._int(row[1], state['last_wave_id']+1):
            raise jobs.Unavailable('EXPORT_NATIVE_REPORT_ROW_ORDER')
        body.extend(legacy._csv(row))
        state.update(row=page['after'], input_chain=page['chain'], last_wave_id=row[1])
    if target is not None and state != target:
        raise jobs.Unavailable('EXPORT_NATIVE_REPORT_PLAN_INTEGRITY')
    if not body:
        raise inputs.Deferred('EXPORT_NATIVE_REPORT_UNIT_EXHAUSTED')
    return bytes(body), state


@jobs._atomic
def bind(connection, lease):
    row = jobs._held(connection, lease)
    if row['kind'] != 'source-report' or row['state'] != 'PREPARING':
        raise jobs.Unavailable('EXPORT_NATIVE_REPORT_JOB')
    return jobs.bind_point(connection, lease, frozen.point(connection, lease.job_id), verifier=verifier(lease.job_id))


@jobs._atomic
def plan(connection, lease, budget):
    row = jobs._held(connection, lease)
    if row['kind'] != 'source-report' or row['state'] != 'BUILDING':
        raise jobs.Unavailable('EXPORT_NATIVE_REPORT_JOB')
    if jobs._intent(connection, lease.job_id, row['next_part']) is not None:
        return lease
    result = build(connection, lease.job_id, row['checkpoint'], budget)
    if result is None:
        return lease
    body, checkpoint = result
    return jobs.plan_part(connection, lease, Part(row['next_part'], len(body), hashlib.sha256(body).hexdigest()), checkpoint)


@jobs._atomic
def commit(connection, lease, store, budget):
    row = jobs._held(connection, lease)
    intent = jobs._intent(connection, lease.job_id, row['next_part'])
    if intent is None or intent['state'] != 'PLANNED':
        raise jobs.Unavailable('EXPORT_PART_PLAN_MISSING')
    result = build(connection, lease.job_id, row['checkpoint'], budget, max_bytes=PART_BYTES,
        stop=json.loads(intent['checkpoint_json']))
    body, checkpoint = result
    if len(body) != intent['size_bytes'] or hashlib.sha256(body).hexdigest() != intent['sha256']:
        raise jobs.Unavailable('EXPORT_NATIVE_REPORT_PLAN_INTEGRITY')
    return jobs.commit_part(connection, lease, store, body, verifier=verifier(lease.job_id))
