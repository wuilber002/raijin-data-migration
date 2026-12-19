"""Private bounded persistence for an unfenced original-board reference.

No scheduler, HTTP route or reader promotion is installed by this module.
Even a completed fold is not a freshness or consistency certificate.
"""
import hashlib
import json
import re
from datetime import datetime

from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, Text, func, select, text, update

from app import console_flight_board_reference as reference
from app import console_read_facts as facts
from app import console_source_raw_epochs as raw

PROTOCOL = 2
metadata = MetaData()
jobs = Table('console_board_reference_jobs', metadata,
    Column('source_id', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('tenant_id', String(64), nullable=False),
    Column('generation', String(32), nullable=False),
    Column('execution_id', String(32), nullable=False),
    Column('guard_digest', String(64), nullable=True),
    Column('checkpoint_json', Text, nullable=False))


def _identity(source, wave, generation, execution):
    if (not raw.originals._integer(source, minimum=1) or not raw.originals._integer(wave, minimum=1)
            or any(type(value) is not str or not re.fullmatch(r'[a-f0-9]{32}', value)
                   for value in (generation, execution))):
        raise ValueError('Invalid board reference job identity')


def _check(connection, current):
    from app import console_read_models as rm
    raw._admitted(connection)
    if not rm._lock(connection):
        raise raw.Unavailable('BOARD_REFERENCE_ROOT_BUSY')
    actual = rm.state(connection)
    if (type(current.get('tenant_id')) is not str or not 1 <= len(current['tenant_id']) <= 64
            or (actual['tenant_id'], actual['generation']) != (current['tenant_id'], current['generation'])
            or actual['state'] != 'SHADOW' or not actual['capture_enabled'] or not actual['baseline_complete']):
        raise raw.Unavailable('BOARD_REFERENCE_GENERATION_UNAVAILABLE')


def _read(connection, source, wave, *, lock):
    query = select(jobs.c.protocol, jobs.c.tenant_id, jobs.c.generation, jobs.c.execution_id, jobs.c.guard_digest,
        func.substr(jobs.c.checkpoint_json, 1, reference.MAX_CHECKPOINT + 1).label('checkpoint_json')).where(
            jobs.c.source_id == source, jobs.c.wave_id == wave)
    if lock:
        query = query.with_for_update()
    return connection.execute(query).mappings().first()


def _digest_valid(value):
    return value is None or type(value) is str and re.fullmatch(r'[a-f0-9]{64}', value) is not None


def _decode(row, source, wave, tenant, generation, execution, guard_digest):
    _identity(source, wave, generation, execution)
    if row is None:
        raise raw.Unavailable('BOARD_REFERENCE_JOB_NOT_FOUND')
    if (type(tenant) is not str or not 1 <= len(tenant) <= 64
            or type(row['protocol']) is not int or row['protocol'] != PROTOCOL or row['tenant_id'] != tenant
            or row['generation'] != generation or row['execution_id'] != execution
            or not _digest_valid(guard_digest) or not _digest_valid(row['guard_digest'])
            or row['guard_digest'] != guard_digest):
        raise raw.Unavailable('BOARD_REFERENCE_JOB_CONFLICT_PRESERVED')
    try:
        return reference.decode_checkpoint(row['checkpoint_json'], generation=generation,
                                           execution_id=execution, wave_id=wave)
    except (ValueError, TypeError) as error:
        raise raw.Unavailable('BOARD_REFERENCE_CHECKPOINT_INCOMPATIBLE') from error


def start(connection, current, source, wave, execution, *, budget_seconds=2., max_bytes=None, _guard_digest=None):
    """Start once or resume the same identity; never replace another job."""
    _check(connection, current)
    generation = current['generation']
    _identity(source, wave, generation, execution)
    if not _digest_valid(_guard_digest):
        raise ValueError('Invalid board reference guard identity')
    row = _read(connection, source, wave, lock=True)
    if row is not None:
        return _decode(row, source, wave, current['tenant_id'], generation, execution, _guard_digest)
    state = reference.admitted_start(connection, source, wave, budget_seconds=budget_seconds, max_bytes=max_bytes)
    encoded = reference.encode_checkpoint(state, generation=generation, execution_id=execution)
    _check(connection, current)
    connection.execute(jobs.insert().values(source_id=source, wave_id=wave, protocol=PROTOCOL, tenant_id=current['tenant_id'],
        generation=generation, execution_id=execution, guard_digest=_guard_digest, checkpoint_json=encoded))
    return state


def advance(connection, current, source, wave, execution, *, limit=100, budget_seconds=2., max_bytes=None,
            prefer_wave_index=False, _guard_digest=None):
    """Fold one original page and save its checkpoint in the caller's transaction."""
    _check(connection, current)
    generation = current['generation']
    state = _decode(_read(connection, source, wave, lock=True), source, wave, current['tenant_id'], generation, execution, _guard_digest)
    if state['done']:
        return state
    rows = reference.admitted_page(connection, source, wave, state['cursor'], ceiling=state['ceiling'],
                                   limit=limit, budget_seconds=budget_seconds, max_bytes=max_bytes,
                                   prefer_wave_index=prefer_wave_index)
    result = reference.advance(state, rows, limit)
    encoded = reference.encode_checkpoint(result, generation=generation, execution_id=execution)
    _check(connection, current)
    changed = connection.execute(update(jobs).where(jobs.c.source_id == source, jobs.c.wave_id == wave,
        jobs.c.tenant_id == current['tenant_id'], jobs.c.generation == generation,
        jobs.c.execution_id == execution, jobs.c.protocol == PROTOCOL,
        jobs.c.guard_digest.is_(None) if _guard_digest is None else jobs.c.guard_digest == _guard_digest)
        .values(checkpoint_json=encoded)).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_REFERENCE_JOB_CONFLICT_PRESERVED')
    return result


def compare_object_times(connection, current, source, wave, execution, *, _guard_digest=None):
    """Report bounded differences only; equality is explicitly not certification."""
    from app import console_flight_board_inputs as inputs, console_read_panels as panels, console_source_report_pages as pages
    _check(connection, current)
    state = _decode(_read(connection, source, wave, lock=True), source, wave,
                    current['tenant_id'], current['generation'], execution, _guard_digest)
    if not state['done']:
        raise raw.Unavailable('BOARD_REFERENCE_INCOMPLETE')
    with panels.building(connection, current['tenant_id']) as view:
        point = inputs.build(view, wave)
        totals = pages._totals(view, wave, metrics=('objects', 'bytes')) if point is not None else None
    if (type(point) is not dict or type(point.get('protocol')) is not int or point['protocol'] != inputs.VERSION
            or type(point.get('source_id')) is not int or point['source_id'] != source
            or type(point.get('wave_id')) is not int or point['wave_id'] != wave
            or type(point.get('object_times')) is not dict):
        raise raw.Unavailable('BOARD_REFERENCE_POINT_UNAVAILABLE')
    expected = reference.result(state)
    counts = ('total_objects', 'restored_objects', 'transferred_objects')
    fields = (*counts, *inputs.TIMES)
    values = point['object_times']
    if set(values) != set(fields):
        raise raw.Unavailable('BOARD_REFERENCE_POINT_INCOMPATIBLE')
    try:
        if (type(totals['objects']) is not int or totals['objects'] != values['total_objects']
                or type(totals['bytes']) is not int or not 0 <= totals['bytes'] < 2**127):
            raise ValueError('Invalid projected byte total')
        for field in counts:
            if type(values[field]) is not int or not 0 <= values[field] < 2**127:
                raise ValueError('Invalid count')
        if max(values['restored_objects'], values['transferred_objects']) > values['total_objects']:
            raise ValueError('Inconsistent count')
        if any(value is not None and not isinstance(value, (str, datetime))
               or isinstance(value, str) and not 1 <= len(value) <= 64
               for value in (values[field] for field in inputs.TIMES)):
            raise ValueError('Invalid timestamp')
        normalized = {field: values[field] if field in counts else facts.timestamp(values[field]) for field in fields}
    except (TypeError, ValueError, OverflowError) as error:
        raise raw.Unavailable('BOARD_REFERENCE_POINT_INCOMPATIBLE') from error
    differences = [field for field in fields if normalized[field] != expected[field]]
    if totals['bytes'] != expected['total_bytes']:
        differences.append('total_bytes')
    _check(connection, current)
    return {'scope': 'OBJECT_TIMES_UNFENCED', 'agreement': not differences,
            'different_fields': differences, 'coverage_verified': False, 'reader_approved': False,
            'not_compared': ['attempts', 'lane', 'forecast']}


def _guarded(connection, current, source, receipt, operation):
    """Check a real stored anchor around one unit; not a commit-time fence."""
    from app import console_flight_board_epoch as board, console_source_raw_closure as closure
    _check(connection, current)
    # A transaction-wide snapshot would hide concurrent commits from the
    # second check. READ COMMITTED is necessary but not a commit-time fence.
    if connection.scalar(text("SELECT current_setting('transaction_isolation')")) != 'read committed':
        raise raw.Unavailable('BOARD_REFERENCE_ISOLATION_UNSUPPORTED')
    try:
        closure.validate_receipt(receipt, current, source)
    except (ValueError, TypeError, KeyError) as error:
        raise raw.Unavailable('BOARD_REFERENCE_CLOSURE_INCOMPATIBLE') from error
    encoded = json.dumps(receipt, sort_keys=True, separators=(',', ':'), ensure_ascii=True, allow_nan=False)
    digest = hashlib.sha256(encoded.encode('ascii')).hexdigest()
    with connection.begin_nested():
        if not board.stored_candidate_matches_receipt(connection, current, receipt):
            raise raw.Unavailable('BOARD_REFERENCE_CLOSURE_CHANGED')
        result = operation(receipt['execution_id'], digest)
        if not board.stored_candidate_matches_receipt(connection, current, receipt):
            raise raw.Unavailable('BOARD_REFERENCE_CLOSURE_CHANGED')
        return result


def guarded_start(connection, current, source, wave, receipt, *, budget_seconds=2., max_bytes=None):
    return _guarded(connection, current, source, receipt,
        lambda execution, digest: start(connection, current, source, wave, execution,
                                budget_seconds=budget_seconds, max_bytes=max_bytes, _guard_digest=digest))


def guarded_advance(connection, current, source, wave, receipt, *, limit=100, budget_seconds=2., max_bytes=None,
                    prefer_wave_index=False):
    return _guarded(connection, current, source, receipt,
        lambda execution, digest: advance(connection, current, source, wave, execution,
                                  limit=limit, budget_seconds=budget_seconds, max_bytes=max_bytes,
                                  prefer_wave_index=prefer_wave_index, _guard_digest=digest))


def guarded_compare_object_times(connection, current, source, wave, receipt):
    return _guarded(connection, current, source, receipt,
        lambda execution, digest: compare_object_times(connection, current, source, wave, execution, _guard_digest=digest))
