"""Private second pass over task originals; never a reader certificate.

The optional task hook and this two-pass comparison remain private. They are
not installed by migrations or startup. Closure v2 may provide task coverage;
the older enrolled mode remains available for isolated experiments.
"""
import hashlib
import json

from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, Text, func, select, text, update

from app import console_flight_board_task_jobs as jobs
from app import console_flight_board_task_reference as reference
from app import console_flight_board_reference_jobs as board_jobs
from app import console_source_raw_epochs as raw

PROTOCOL = 1
MAX_STAMP = 512
metadata = MetaData()
verifications = Table('console_board_task_verifications', metadata,
    Column('source_id', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('tenant_id', String(64), nullable=False),
    Column('generation', String(32), nullable=False),
    Column('execution_id', String(32), nullable=False),
    Column('first_digest', String(64), nullable=False),
    Column('stamp_json', String(MAX_STAMP), nullable=False),
    Column('checkpoint_json', Text, nullable=False))


def _first(connection, current, source, wave, execution):
    row = jobs._read(connection, source, wave)
    if row is None or type(row['enroll_tasks']) is not bool:
        raise raw.Unavailable('BOARD_TASK_REFERENCE_NOT_FOUND')
    state = jobs._decode(row, current, source, wave, execution,
                         row['enroll_tasks'])
    if not state['done']:
        raise raw.Unavailable('BOARD_TASK_REFERENCE_INCOMPLETE')
    digest = hashlib.sha256(row['checkpoint_json'].encode('utf-8')).hexdigest()
    return state, digest


def _row(connection, source, wave):
    return connection.execute(select(verifications.c.protocol, verifications.c.tenant_id,
        verifications.c.generation, verifications.c.execution_id, verifications.c.first_digest,
        verifications.c.stamp_json,
        func.substr(verifications.c.checkpoint_json, 1, reference.MAX_CHECKPOINT + 1).label('checkpoint_json'))
        .where(verifications.c.source_id == source, verifications.c.wave_id == wave)
        .with_for_update()).mappings().first()


def _decode(row, current, source, wave, execution, digest):
    if (row is None or type(row['protocol']) is not int or row['protocol'] != PROTOCOL
            or row['tenant_id'] != current['tenant_id'] or row['generation'] != current['generation']
            or row['execution_id'] != execution or row['first_digest'] != digest):
        raise raw.Unavailable('BOARD_TASK_VERIFY_CONFLICT_PRESERVED')
    try:
        if type(row['stamp_json']) is not str or len(row['stamp_json']) > MAX_STAMP:
            raise ValueError('Invalid task verification stamp')
        stamp = json.loads(row['stamp_json'], object_pairs_hook=reference._pairs)
        if type(stamp) is not dict or stamp.get('source_id') != source:
            raise ValueError('Invalid task verification scope')
        state = reference.decode_checkpoint(row['checkpoint_json'], generation=current['generation'],
                                            execution_id=execution, wave_id=wave)
        return stamp, state
    except (ValueError, TypeError, KeyError, RecursionError) as error:
        raise raw.Unavailable('BOARD_TASK_VERIFY_INCOMPATIBLE') from error


def _live(connection, stamp):
    if connection.scalar(text("SELECT current_setting('transaction_isolation')")) != 'read committed':
        raise raw.Unavailable('BOARD_TASK_VERIFY_ISOLATION_UNSUPPORTED')
    jobs._require_hook(connection, True)
    if not raw.unchanged(connection, stamp):
        raise raw.Unavailable('BOARD_TASK_VERIFY_CHANGED')


def start(connection, current, source, wave, execution, *, work_budget,
          budget_seconds=2., max_bytes=None):
    if type(work_budget) is not int or not 2 <= work_budget <= 1000:
        raise ValueError('Invalid task verification start budget')
    jobs._require_storage(connection, include_verification=True)
    board_jobs._check(connection, current)
    _first_state, digest = _first(connection, current, source, wave, execution)
    row = _row(connection, source, wave)
    if row is not None:
        stamp, state = _decode(row, current, source, wave, execution, digest)
        _live(connection, stamp)
        return dict(state=state, used=1)
    options = {'budget_seconds': budget_seconds}
    if max_bytes is not None:
        options['max_bytes'] = max_bytes
    with connection.begin_nested():
        jobs._require_hook(connection, True)
        stamp = raw.snapshot(connection, source)
        state = reference.admitted_start(connection, source, wave, **options)
        _live(connection, stamp)
        encoded = reference.encode_checkpoint(state, generation=current['generation'], execution_id=execution)
        board_jobs._check(connection, current)
        connection.execute(verifications.insert().values(source_id=source, wave_id=wave,
            protocol=PROTOCOL, tenant_id=current['tenant_id'], generation=current['generation'],
            execution_id=execution, first_digest=digest,
            stamp_json=json.dumps(stamp, sort_keys=True, separators=(',', ':')),
            checkpoint_json=encoded))
    return dict(state=state, used=2)


def restart_changed(connection, current, source, wave, execution, *, work_budget,
                    budget_seconds=2., max_bytes=None):
    """Restart only the second pass after its live stamp changes."""
    if type(work_budget) is not int or not 2 <= work_budget <= 1000:
        raise ValueError('Invalid task verification restart budget')
    jobs._require_storage(connection, include_verification=True)
    board_jobs._check(connection, current)
    _first_state, digest = _first(connection, current, source, wave, execution)
    old_stamp, _state = _decode(_row(connection, source, wave), current, source, wave, execution, digest)
    options = {'budget_seconds': budget_seconds}
    if max_bytes is not None:
        options['max_bytes'] = max_bytes
    with connection.begin_nested():
        jobs._require_hook(connection, True)
        stamp = raw.snapshot(connection, source)
        if stamp == old_stamp:
            raise raw.Unavailable('BOARD_TASK_VERIFY_NOT_CHANGED')
        state = reference.admitted_start(connection, source, wave, **options)
        _live(connection, stamp)
        encoded = reference.encode_checkpoint(state, generation=current['generation'], execution_id=execution)
        board_jobs._check(connection, current)
        changed = connection.execute(update(verifications).where(
            verifications.c.source_id == source, verifications.c.wave_id == wave,
            verifications.c.protocol == PROTOCOL, verifications.c.tenant_id == current['tenant_id'],
            verifications.c.generation == current['generation'], verifications.c.execution_id == execution,
            verifications.c.first_digest == digest).values(
                stamp_json=json.dumps(stamp, sort_keys=True, separators=(',', ':')),
                checkpoint_json=encoded)).rowcount
        if changed != 1:
            raise raw.Unavailable('BOARD_TASK_VERIFY_CONFLICT_PRESERVED')
    return dict(state=state, used=2, coverage_verified=False, reader_approved=False)


def advance(connection, current, source, wave, execution, *, work_budget, limit=100,
            budget_seconds=2., max_bytes=None):
    if (type(work_budget) is not int or not 2 <= work_budget <= 1000
            or type(limit) is not int or not 1 <= limit <= raw.originals.MAX_PAGE):
        raise ValueError('Invalid task verification page budget')
    jobs._require_storage(connection, include_verification=True)
    board_jobs._check(connection, current)
    _first_state, digest = _first(connection, current, source, wave, execution)
    stamp, state = _decode(_row(connection, source, wave), current, source, wave, execution, digest)
    _live(connection, stamp)
    if state['done']:
        return dict(state=state, used=1)
    page_limit = min(limit, work_budget - 1)
    options = {'budget_seconds': budget_seconds}
    if max_bytes is not None:
        options['max_bytes'] = max_bytes
    with connection.begin_nested():
        rows = reference.admitted_page(connection, source, wave, state['cursor'],
                                       ceiling=state['ceiling'], limit=page_limit, **options)
        state = reference.advance(state, rows, page_limit)
        _live(connection, stamp)
        encoded = reference.encode_checkpoint(state, generation=current['generation'], execution_id=execution)
        board_jobs._check(connection, current)
        changed = connection.execute(update(verifications).where(
            verifications.c.source_id == source, verifications.c.wave_id == wave,
            verifications.c.protocol == PROTOCOL, verifications.c.tenant_id == current['tenant_id'],
            verifications.c.generation == current['generation'], verifications.c.execution_id == execution,
            verifications.c.first_digest == digest).values(checkpoint_json=encoded)).rowcount
        if changed != 1:
            raise raw.Unavailable('BOARD_TASK_VERIFY_CONFLICT_PRESERVED')
    return dict(state=state, used=1 + len(rows))


def compare(connection, current, source, wave, execution):
    jobs._require_storage(connection, include_verification=True)
    board_jobs._check(connection, current)
    first, digest = _first(connection, current, source, wave, execution)
    stamp, second = _decode(_row(connection, source, wave), current, source, wave, execution, digest)
    if not second['done']:
        raise raw.Unavailable('BOARD_TASK_VERIFY_INCOMPLETE')
    _live(connection, stamp)
    return dict(agreement=reference.result(first) == reference.result(second),
                coverage_verified=False, reader_approved=False,
                scope='TASKS_TWO_PASS_EXPERIMENTAL')


def prepare_unit(connection, current, source, wave, execution, *, work_budget,
                 budget_seconds=2., max_bytes=None, enroll_tasks=True):
    """Consume one enrolled first/second-pass step under the Root budget."""
    if (type(work_budget) is not int or not 2 <= work_budget <= 1000
            or type(enroll_tasks) is not bool):
        raise ValueError('Invalid task verification budget')
    jobs._require_storage(connection, include_verification=True)
    board_jobs._check(connection, current)
    board_jobs._identity(source, wave, current['generation'], execution)
    args = connection, current, source, wave, execution
    options = dict(work_budget=work_budget - 1, budget_seconds=budget_seconds,
                   max_bytes=max_bytes)

    def outcome(phase, used=1, **extra):
        return dict(phase=phase, used=used, coverage_verified=False,
                    reader_approved=False, **extra)

    if raw.pending(connection, source):
        return outcome('REPLAY_PENDING')
    first = jobs._read(connection, source, wave)
    second = _row(connection, source, wave)
    if first is None:
        if second is not None:
            raise raw.Unavailable('BOARD_TASK_VERIFY_CONFLICT_PRESERVED')
        required = 5 if enroll_tasks else 3
        if work_budget < required:
            return outcome('DEFERRED')
        if enroll_tasks:
            step = jobs.start_enrolled(*args, **options)
            return outcome('TASKS_STARTED', 1 + step['used'], state=step['state'])
        state = jobs.start(*args, budget_seconds=budget_seconds,
                           max_bytes=max_bytes)
        return outcome('TASKS_STARTED', 3, state=state)
    mode = first['enroll_tasks']
    state = jobs._decode(first, current, source, wave, execution, mode)
    if not state['done']:
        if second is not None:
            raise raw.Unavailable('BOARD_TASK_VERIFY_CONFLICT_PRESERVED')
        required = 4 if mode else 3
        if work_budget < required:
            return outcome('DEFERRED')
        if mode:
            step = jobs.advance_enrolled(*args, **options)
            state, used = step['state'], 1 + step['used']
        else:
            limit = min(raw.originals.MAX_PAGE, work_budget - 1)
            state = jobs.advance(*args, limit=limit,
                budget_seconds=budget_seconds, max_bytes=max_bytes)
            used = 1 + limit
        return outcome('TASKS_DRAIN' if state['done'] else 'TASKS', used,
                       state=state)
    if work_budget < 3:
        return outcome('DEFERRED')
    if second is None:
        step = start(*args, **options)
        return outcome('TASK_VERIFY_STARTED', 1 + step['used'], state=step['state'])
    digest = hashlib.sha256(first['checkpoint_json'].encode('utf-8')).hexdigest()
    stamp, check = _decode(second, current, source, wave, execution, digest)
    _live(connection, stamp)
    if not check['done']:
        step = advance(*args, **options)
        return outcome('TASK_VERIFY_PAGE', 1 + step['used'], state=step['state'])
    comparison = compare(*args)
    projection = jobs.compare(*args, enroll_tasks=mode)
    _live(connection, stamp)
    return outcome('TASKS_COMPARED', 3, comparison=comparison, projection=projection)
