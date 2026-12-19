"""Private bounded persistence for an unfenced original-board reference.

No scheduler, HTTP route or reader promotion is installed by this module.
Even a completed fold is not a freshness or consistency certificate.
"""
import hashlib
import json
import re
from datetime import datetime

from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, Text, delete, func, inspect, select, text, update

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


def guarded_restart_changed(connection, current, source, wave, receipt, *, budget_seconds=2., max_bytes=None):
    """Atomically replace a preparation bound to an older completed closure.

    The new closure anchor is checked before and after the replacement. Every
    dependent private checkpoint must either belong to the old object pass or
    be absent; unfamiliar/mixed identities are preserved and rejected.
    """
    from app import console_flight_board_attempt_jobs as attempts
    from app import console_flight_board_attempt_verify as verification

    def replace(execution, digest):
        old = _read(connection, source, wave, lock=True)
        if old is None:
            raise raw.Unavailable('BOARD_REFERENCE_RESTART_NOT_FOUND')
        if (type(old['protocol']) is not int or old['protocol'] != PROTOCOL
                or old['tenant_id'] != current['tenant_id'] or old['generation'] != current['generation']
                or not _digest_valid(old['guard_digest']) or old['guard_digest'] is None):
            raise raw.Unavailable('BOARD_REFERENCE_RESTART_CONFLICT_PRESERVED')
        if old['execution_id'] == execution or old['guard_digest'] == digest:
            raise raw.Unavailable('BOARD_REFERENCE_RESTART_REQUIRES_CHANGED_CLOSURE')
        old_execution = old['execution_id']
        _decode(old, source, wave, current['tenant_id'], current['generation'],
                old_execution, old['guard_digest'])
        dependencies = []
        catalog = inspect(connection)
        # Keep the verifier's lock order: first pass before second pass.
        first = (attempts._read(connection, source, wave)
                 if catalog.has_table(attempts.jobs.name) else None)
        if first is not None:
            state = attempts._decode(first, current, source, wave, old_execution, True)
        second = (verification._row(connection, source, wave)
                  if catalog.has_table(verification.verifications.name) else None)
        if second is not None:
            if first is None or not state['done']:
                raise raw.Unavailable('BOARD_REFERENCE_RESTART_DEPENDENCY_CONFLICT_PRESERVED')
            first_digest = hashlib.sha256(first['checkpoint_json'].encode('utf-8')).hexdigest()
            stamp, _ = verification._decode(second, current, source, wave, old_execution, first_digest)
            # Check format and tracking, not freshness: the old stamp may be stale.
            if stamp.get('tracking') != receipt['tracking']:
                raise raw.Unavailable('BOARD_REFERENCE_RESTART_DEPENDENCY_CONFLICT_PRESERVED')
            raw.validate_stamp(stamp)
            dependencies.append(('verification', verification.verifications))
        if first is not None:
            dependencies.append(('attempts', attempts.jobs))
        # Delete in dependency order, then replace the object frontier. The
        # enclosing guarded savepoint rolls everything back on any later check.
        for _name, table in dependencies:
            deleted = connection.execute(delete(table).where(table.c.source_id == source,
                table.c.wave_id == wave, table.c.tenant_id == current['tenant_id'],
                table.c.generation == current['generation'], table.c.execution_id == old_execution))
            if deleted.rowcount != 1:
                raise raw.Unavailable('BOARD_REFERENCE_RESTART_DEPENDENCY_CONFLICT_PRESERVED')
        removed = connection.execute(delete(jobs).where(jobs.c.source_id == source, jobs.c.wave_id == wave,
            jobs.c.protocol == PROTOCOL, jobs.c.tenant_id == current['tenant_id'],
            jobs.c.generation == current['generation'], jobs.c.execution_id == old_execution,
            jobs.c.guard_digest == old['guard_digest'])).rowcount
        if removed != 1:
            raise raw.Unavailable('BOARD_REFERENCE_RESTART_CONFLICT_PRESERVED')
        state = start(connection, current, source, wave, execution, budget_seconds=budget_seconds,
                      max_bytes=max_bytes, _guard_digest=digest)
        return {'state': state, 'restarted_from_execution': old_execution,
                'retired_dependencies': [name for name, _table in dependencies],
                'coverage_verified': False, 'reader_approved': False}

    return _guarded(connection, current, source, receipt, replace)


def prepare_object_unit(connection, current, source, wave, *, work_budget, budget_seconds=2.,
                        max_bytes=None, prefer_wave_index=False):
    """Consume one private unit under the caller's Root transaction and deadline.

    Charge a control unit plus the full reserved page, even on a short read.
    A restart reserves three retirements and a frontier instead of a page.
    Only the live closure selects the execution; never accept a caller's cursor.
    """
    from app import console_source_raw_closure as closure
    if type(work_budget) is not int or not 1 <= work_budget <= 1000 or type(prefer_wave_index) is not bool:
        raise ValueError('Invalid board preparation budget')
    _check(connection, current)
    receipt = closure.receipt(connection, current, source)
    execution = receipt['execution_id']
    _identity(source, wave, current['generation'], execution)
    row = _read(connection, source, wave, lock=False)
    options = dict(budget_seconds=budget_seconds, max_bytes=max_bytes)
    result = dict(coverage_verified=False, reader_approved=False, execution_id=execution)
    if row is not None and row['execution_id'] != execution:
        if work_budget < 5:
            return dict(result, phase='DEFERRED', used=1, required=5)
        restarted = guarded_restart_changed(connection, current, source, wave, receipt, **options)
        return dict(result, **restarted, phase='RESTARTED', used=3+len(restarted['retired_dependencies']))
    if work_budget < 2:
        return dict(result, phase='DEFERRED', used=1, required=2)
    if row is None:
        state = guarded_start(connection, current, source, wave, receipt, **options)
        return dict(result, phase='STARTED', state=state, used=2)
    limit = min(work_budget-1, raw.originals.MAX_PAGE)
    state = guarded_advance(connection, current, source, wave, receipt, limit=limit,
                            prefer_wave_index=prefer_wave_index, **options)
    return dict(result, phase='OBJECTS_DONE' if state['done'] else 'OBJECTS',
                state=state, used=limit+1)


def guarded_advance(connection, current, source, wave, receipt, *, limit=100, budget_seconds=2., max_bytes=None,
                    prefer_wave_index=False):
    return _guarded(connection, current, source, receipt,
        lambda execution, digest: advance(connection, current, source, wave, execution,
                                  limit=limit, budget_seconds=budget_seconds, max_bytes=max_bytes,
                                  prefer_wave_index=prefer_wave_index, _guard_digest=digest))


def guarded_compare_object_times(connection, current, source, wave, receipt):
    return _guarded(connection, current, source, receipt,
        lambda execution, digest: compare_object_times(connection, current, source, wave, execution, _guard_digest=digest))
