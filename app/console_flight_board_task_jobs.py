"""Private resumable task reference; never a coverage or publication receipt."""
import hashlib
import json

from sqlalchemy import BigInteger, Boolean, Column, Integer, MetaData, String, Table, Text, delete, func, inspect, select, text, update

from app import console_flight_board_task_reference as reference
from app import console_flight_board_reference_jobs as board_jobs
from app import console_source_raw_epochs as raw

PROTOCOL = 2
metadata = MetaData()
jobs = Table('console_board_task_reference_jobs', metadata,
    Column('source_id', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('tenant_id', String(64), nullable=False),
    Column('generation', String(32), nullable=False),
    Column('execution_id', String(32), nullable=False),
    Column('enroll_tasks', Boolean, nullable=False),
    Column('checkpoint_json', Text, nullable=False))


def _require_storage(connection, *, include_verification=False):
    """Exact optional envelope, locked only for this admitted transaction."""
    if type(include_verification) is not bool:
        raise ValueError('Invalid task storage contract scope')
    expected = [jobs]
    if include_verification:
        from app import console_flight_board_task_verify as verification
        expected.append(verification.verifications)
    cache = connection.info.setdefault('console_board_task_storage_contracts', {})
    transaction = connection.get_transaction()
    key = (transaction, include_verification)
    if cache.get(key):
        return
    catalog = inspect(connection)
    if any(not catalog.has_table(table.name) for table in expected):
        raise raw.Unavailable('BOARD_TASK_SCHEMA_UNAVAILABLE')
    if connection.dialect.name == 'postgresql':
        schema = raw._schema(connection)
        connection.execute(text('LOCK TABLE ' + ','.join(raw._qualified(schema, table.name)
                                                          for table in expected) + ' IN ACCESS SHARE MODE'))
    for table in expected:
        actual = {column['name']: column for column in catalog.get_columns(table.name)}
        if (set(actual) != set(table.c.keys())
                or catalog.get_pk_constraint(table.name).get('constrained_columns')
                != [column.name for column in table.primary_key]):
            raise raw.Unavailable('BOARD_TASK_SCHEMA_INCOMPATIBLE')
        for column in table.c:
            field = actual[column.name]
            compatible = isinstance(field['type'], type(column.type))
            if connection.dialect.name == 'sqlite' and isinstance(column.type, BigInteger):
                compatible = isinstance(field['type'], Integer)
            if isinstance(column.type, String) and not isinstance(column.type, Text):
                compatible = compatible and field['type'].length == column.type.length
            if not compatible or field['nullable'] != column.nullable:
                raise raw.Unavailable('BOARD_TASK_SCHEMA_INCOMPATIBLE')
        if connection.dialect.name == 'postgresql':
            physical = connection.execute(text('''SELECT c.relpersistence,c.relkind,i.indisvalid,i.indisready,
                i.indislive,i.indisunique,i.indisprimary,i.indpred IS NULL,i.indexprs IS NULL,am.amname,
                ARRAY(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY k(attnum,n)
                  JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.attnum ORDER BY k.n)
                FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary
                JOIN pg_class x ON x.oid=i.indexrelid JOIN pg_am am ON am.oid=x.relam
                WHERE n.nspname=current_schema() AND c.relname=:table'''), {'table': table.name}).first()
            if (not physical or tuple(physical[:10]) != ('p', 'r', True, True, True, True, True, True, True, 'btree')
                    or list(physical[10]) != [column.name for column in table.primary_key]):
                raise raw.Unavailable('BOARD_TASK_SCHEMA_INCOMPATIBLE')
    cache[key] = True


def _read(connection, source, wave, *, lock=True):
    query = select(jobs.c.protocol, jobs.c.tenant_id, jobs.c.generation, jobs.c.execution_id, jobs.c.enroll_tasks,
        func.substr(jobs.c.checkpoint_json, 1, reference.MAX_CHECKPOINT + 1).label('checkpoint_json')).where(
            jobs.c.source_id == source, jobs.c.wave_id == wave)
    if lock:
        query = query.with_for_update()
    return connection.execute(query).mappings().first()


def _decode(row, current, source, wave, execution, enroll_tasks=False):
    board_jobs._identity(source, wave, current['generation'], execution)
    if (row is None or type(row['protocol']) is not int or row['protocol'] != PROTOCOL
            or row['tenant_id'] != current['tenant_id'] or row['generation'] != current['generation']
            or row['execution_id'] != execution or type(enroll_tasks) is not bool
            or type(row['enroll_tasks']) is not bool or row['enroll_tasks'] is not enroll_tasks):
        raise raw.Unavailable('BOARD_TASK_REFERENCE_CONFLICT_PRESERVED')
    try:
        return reference.decode_checkpoint(row['checkpoint_json'], generation=current['generation'],
                                           execution_id=execution, wave_id=wave)
    except (ValueError, TypeError) as error:
        raise raw.Unavailable('BOARD_TASK_REFERENCE_CHECKPOINT_INCOMPATIBLE') from error


def _require_hook(connection, enroll_tasks):
    if enroll_tasks:
        from app import console_flight_board_task_epoch as task
        if not task.ready(connection):
            raise raw.Unavailable('BOARD_TASK_HOOK_NOT_READY')


def _start(connection, current, source, wave, execution, *, budget_seconds, max_bytes,
           enroll_tasks, max_work=None):
    board_jobs._check(connection, current)
    if type(enroll_tasks) is not bool:
        raise ValueError('Invalid task enrollment mode')
    _require_storage(connection)
    row = _read(connection, source, wave)
    if row is not None:
        state = _decode(row, current, source, wave, execution, enroll_tasks)
        _require_hook(connection, enroll_tasks)
        return state, 1
    if enroll_tasks and max_work is not None and max_work < 4:
        raise ValueError('Insufficient enrolled task start budget')
    _require_hook(connection, enroll_tasks)
    options = {'budget_seconds': budget_seconds}
    if max_bytes is not None:
        options['max_bytes'] = max_bytes
    with connection.begin_nested():
        state = reference.admitted_start(connection, source, wave, **options)
        if enroll_tasks:
            raw.enroll(connection, source, [('waves', wave), ('wave-objects', wave)])
        encoded = reference.encode_checkpoint(state, generation=current['generation'], execution_id=execution)
        board_jobs._check(connection, current)
        connection.execute(jobs.insert().values(source_id=source, wave_id=wave, protocol=PROTOCOL,
            tenant_id=current['tenant_id'], generation=current['generation'], execution_id=execution,
            enroll_tasks=enroll_tasks, checkpoint_json=encoded))
    return state, 4 if enroll_tasks else 2


def start(connection, current, source, wave, execution, *, budget_seconds=2., max_bytes=None,
          enroll_tasks=False):
    if enroll_tasks is not False:
        raise ValueError('Use the explicitly budgeted enrolled task start')
    state, _used = _start(connection, current, source, wave, execution,
                          budget_seconds=budget_seconds, max_bytes=max_bytes,
                          enroll_tasks=False)
    return state


def start_enrolled(connection, current, source, wave, execution, *, work_budget,
                   budget_seconds=2., max_bytes=None):
    if type(work_budget) is not int or not 1 <= work_budget <= 1000:
        raise ValueError('Invalid enrolled task start budget')
    state, used = _start(connection, current, source, wave, execution,
                         budget_seconds=budget_seconds, max_bytes=max_bytes,
                         enroll_tasks=True, max_work=work_budget)
    return dict(state=state, used=used)


def _advance(connection, current, source, wave, execution, *, limit, budget_seconds,
             max_bytes, enroll_tasks, max_work=None):
    board_jobs._check(connection, current)
    _require_storage(connection)
    state = _decode(_read(connection, source, wave), current, source, wave, execution, enroll_tasks)
    _require_hook(connection, enroll_tasks)
    if state['done']:
        return state, 1
    options = {'budget_seconds': budget_seconds}
    if max_bytes is not None:
        options['max_bytes'] = max_bytes
    with connection.begin_nested():
        rows = reference.admitted_page(connection, source, wave, state['cursor'], ceiling=state['ceiling'],
                                       limit=limit, **options)
        state = reference.advance(state, rows, limit)
        identities = [('tasks', row['id']) for row in rows if row['wave_id'] == wave]
        if max_work is not None and 1 + len(rows) + len(identities) > max_work:
            raise RuntimeError('Task work budget exceeded')
        if enroll_tasks and identities:
            raw.enroll_and_replay(connection, source, [], identities, experimental_tasks=True)
        encoded = reference.encode_checkpoint(state, generation=current['generation'], execution_id=execution)
        board_jobs._check(connection, current)
        changed = connection.execute(update(jobs).where(jobs.c.source_id == source, jobs.c.wave_id == wave,
            jobs.c.protocol == PROTOCOL, jobs.c.tenant_id == current['tenant_id'],
            jobs.c.generation == current['generation'], jobs.c.execution_id == execution,
            jobs.c.enroll_tasks.is_(enroll_tasks)).values(checkpoint_json=encoded)).rowcount
        if changed != 1:
            raise raw.Unavailable('BOARD_TASK_REFERENCE_CONFLICT_PRESERVED')
    return state, 1 + len(rows) + len(identities)


def advance(connection, current, source, wave, execution, *, limit=100, budget_seconds=2.,
            max_bytes=None, enroll_tasks=False):
    if enroll_tasks is not False:
        raise ValueError('Use the explicitly budgeted enrolled task advance')
    state, _used = _advance(connection, current, source, wave, execution, limit=limit,
                            budget_seconds=budget_seconds, max_bytes=max_bytes,
                            enroll_tasks=False)
    return state


def advance_enrolled(connection, current, source, wave, execution, *, work_budget,
                     limit=100, budget_seconds=2., max_bytes=None):
    if (type(work_budget) is not int or not 3 <= work_budget <= 1000
            or type(limit) is not int or not 1 <= limit <= raw.originals.MAX_PAGE):
        raise ValueError('Invalid enrolled task work budget')
    page_limit = min(limit, (work_budget - 1) // 2)
    state, used = _advance(connection, current, source, wave, execution, limit=page_limit,
                           budget_seconds=budget_seconds, max_bytes=max_bytes,
                           enroll_tasks=True, max_work=work_budget)
    if used > work_budget:
        raise RuntimeError('Task work budget exceeded')
    return dict(state=state, used=used)


def compare(connection, current, source, wave, execution, *, enroll_tasks=False):
    from app import console_flight_board_inputs as inputs, console_read_panels as panels
    board_jobs._check(connection, current)
    _require_storage(connection)
    state = _decode(_read(connection, source, wave), current, source, wave, execution, enroll_tasks)
    _require_hook(connection, enroll_tasks)
    if not state['done']:
        raise raw.Unavailable('BOARD_TASK_REFERENCE_INCOMPLETE')
    with panels.building(connection, current['tenant_id']) as view:
        point = inputs.build(view, wave)
    if (type(point) is not dict or point.get('protocol') != inputs.VERSION
            or point.get('source_id') != source or point.get('wave_id') != wave):
        raise raw.Unavailable('BOARD_TASK_POINT_UNAVAILABLE')
    expected = reference.result(state)
    actual = {'latest_task_id': point.get('latest_task_id'), 'latest_task_state': point.get('latest_task_state')}
    if ((actual['latest_task_id'] is None) != (actual['latest_task_state'] is None)
            or actual['latest_task_id'] is not None and (type(actual['latest_task_id']) is not int
                or not 0 < actual['latest_task_id'] < 2**63
                or type(actual['latest_task_state']) is not str or not 1 <= len(actual['latest_task_state']) <= 80)):
        raise raw.Unavailable('BOARD_TASK_POINT_INCOMPATIBLE')
    different = [field for field in expected if actual[field] != expected[field]]
    return dict(scope='TASK_HEAD_UNFENCED', agreement=not different, different_fields=different,
                coverage_verified=False, reader_approved=False,
                not_compared=['objects', 'attempts', 'lane', 'forecast'])


def prepare_unit(connection, current, source, wave, execution, *, work_budget,
                 budget_seconds=2., max_bytes=None, compare_completed=False):
    """Consume at most one original page or one comparison under Root budget."""
    if (type(work_budget) is not int or not 1 <= work_budget <= 1000
            or type(compare_completed) is not bool):
        raise ValueError('Invalid task preparation budget')
    board_jobs._check(connection, current)
    _require_storage(connection)
    row = _read(connection, source, wave)
    result = dict(coverage_verified=False, reader_approved=False, execution_id=execution)
    if row is None:
        if work_budget < 2:
            return dict(result, phase='DEFERRED', used=1, required=2)
        state = start(connection, current, source, wave, execution,
                      budget_seconds=budget_seconds, max_bytes=max_bytes)
        return dict(result, phase='TASKS_STARTED', used=2, state=state)
    state = _decode(row, current, source, wave, execution, False)
    if state['done']:
        if compare_completed:
            if work_budget < 2:
                return dict(result, phase='DEFERRED', used=1, required=2)
            result['comparison'] = compare(connection, current, source, wave, execution)
            return dict(result, phase='TASKS_COMPARED', used=2, state=state)
        return dict(result, phase='TASKS_DONE', used=1, state=state)
    if work_budget < 2:
        return dict(result, phase='DEFERRED', used=1, required=2)
    limit = min(work_budget - 1, raw.originals.MAX_PAGE)
    state = advance(connection, current, source, wave, execution, limit=limit,
                    budget_seconds=budget_seconds, max_bytes=max_bytes)
    return dict(result, phase='TASKS_DONE' if state['done'] else 'TASKS', used=limit + 1, state=state)


def prepare_bound_unit(connection, current, source, wave, *, work_budget,
                       budget_seconds=2., max_bytes=None):
    """Resume a task chain already bound to a completed object checkpoint.

    After the first enrolled task page, its own replay receipts intentionally
    age the source closure.  Subsequent pages use the immutable execution
    identity of the stored object/task checkpoints plus the task-specific
    pending barrier and verifier instead of requiring a new source closure.
    """
    if type(work_budget) is not int or not 2 <= work_budget <= 1000:
        raise ValueError('Invalid bound task preparation budget')
    board_jobs._check(connection, current)
    _require_storage(connection)
    row = _read(connection, source, wave)
    if row is None:
        raise raw.Unavailable('BOARD_TASK_BOUND_REFERENCE_NOT_FOUND')
    execution = row['execution_id']
    _decode(row,current,source,wave,execution,row['enroll_tasks'])
    object_row = board_jobs._read(connection, source, wave, lock=True)
    if object_row is None or object_row['execution_id'] != execution or object_row['guard_digest'] is None:
        raise raw.Unavailable('BOARD_TASK_BOUND_OBJECT_CONFLICT_PRESERVED')
    object_state = board_jobs._decode(object_row, source, wave, current['tenant_id'],
                                      current['generation'], execution, object_row['guard_digest'])
    if not object_state['done']:
        raise raw.Unavailable('BOARD_TASK_OBJECT_REFERENCE_INCOMPLETE')
    from app import console_flight_board_task_verify as verification
    return verification.prepare_unit(connection, current, source, wave, execution,
                                     work_budget=work_budget, budget_seconds=budget_seconds,
                                     max_bytes=max_bytes)


def guarded_prepare_unit(connection, current, source, wave, receipt, *, work_budget,
                         budget_seconds=2., max_bytes=None, compare_completed=False):
    """Bind task work to a live closure anchor, without claiming coverage.

    Task enrollment deliberately creates raw replay receipts.  A generic
    before/after closure guard would therefore reject its own write and make
    progress impossible.  Validate the stored closure immediately before the
    unit, then rely on the task hook, pending-replay barrier and second pass
    for task mutations.  This remains experimental and cannot approve readers.
    """
    if (type(work_budget) is not int or not 1 <= work_budget <= 1000
            or type(compare_completed) is not bool):
        raise ValueError('Invalid guarded task preparation budget')

    def operation(execution, _digest):
        from app import console_flight_board_task_verify as verification
        has_verification = inspect(connection).has_table(verification.verifications.name)
        _require_storage(connection, include_verification=has_verification)
        object_row = board_jobs._read(connection, source, wave, lock=True)
        object_state = board_jobs._decode(object_row, source, wave, current['tenant_id'],
                                          current['generation'], execution, _digest)
        if not object_state['done']:
            raise raw.Unavailable('BOARD_TASK_OBJECT_REFERENCE_INCOMPLETE')
        row = _read(connection, source, wave)
        if row is not None and row['execution_id'] != execution:
            try:
                _decode(row,current,source,wave,row['execution_id'],
                        row['enroll_tasks'])
            except raw.Unavailable as error:
                raise raw.Unavailable('BOARD_TASK_RESTART_CONFLICT_PRESERVED') from error
            check = verification._row(connection, source, wave) if has_verification else None
            if check is not None:
                if not _decode(row,current,source,wave,row['execution_id'],
                               row['enroll_tasks'])['done']:
                    raise raw.Unavailable('BOARD_TASK_RESTART_CONFLICT_PRESERVED')
                digest = hashlib.sha256(row['checkpoint_json'].encode('utf-8')).hexdigest()
                verification._decode(check, current, source, wave, row['execution_id'], digest)
            retirements = 1 + (1 if check is not None else 0)
            required = retirements + 4
            if work_budget < required:
                return dict(phase='DEFERRED', used=1, required=required,
                            coverage_verified=False, reader_approved=False, execution_id=execution)
            old_execution = row['execution_id']
            with connection.begin_nested():
                if check is not None:
                    removed_check = connection.execute(delete(verification.verifications).where(
                        verification.verifications.c.source_id == source,
                        verification.verifications.c.wave_id == wave,
                        verification.verifications.c.protocol == verification.PROTOCOL,
                        verification.verifications.c.tenant_id == current['tenant_id'],
                        verification.verifications.c.generation == current['generation'],
                        verification.verifications.c.execution_id == old_execution)).rowcount
                    if removed_check != 1:
                        raise raw.Unavailable('BOARD_TASK_RESTART_CONFLICT_PRESERVED')
                removed = connection.execute(delete(jobs).where(jobs.c.source_id == source,
                    jobs.c.wave_id == wave, jobs.c.protocol == PROTOCOL,
                    jobs.c.tenant_id == current['tenant_id'], jobs.c.generation == current['generation'],
                    jobs.c.execution_id == old_execution)).rowcount
                if removed != 1:
                    raise raw.Unavailable('BOARD_TASK_RESTART_CONFLICT_PRESERVED')
                started = start_enrolled(connection, current, source, wave, execution,
                                         work_budget=work_budget - retirements,
                                         budget_seconds=budget_seconds, max_bytes=max_bytes)
            return dict(phase='TASKS_RESTARTED', used=retirements + started['used'], state=started['state'],
                        restarted_from_execution=old_execution, execution_id=execution,
                        coverage_verified=False, reader_approved=False)
        return verification.prepare_unit(connection, current, source, wave, execution,
                                         work_budget=work_budget, budget_seconds=budget_seconds,
                                         max_bytes=max_bytes,enroll_tasks=False)

    from app import console_flight_board_epoch as board
    from app import console_source_raw_closure as closure
    board_jobs._check(connection, current)
    if connection.scalar(text("SELECT current_setting('transaction_isolation')")) != 'read committed':
        raise raw.Unavailable('BOARD_TASK_ISOLATION_UNSUPPORTED')
    try:
        closure.validate_receipt(receipt, current, source)
    except (ValueError, TypeError, KeyError) as error:
        raise raw.Unavailable('BOARD_TASK_CLOSURE_INCOMPATIBLE') from error
    encoded = json.dumps(receipt, sort_keys=True, separators=(',', ':'),
                         ensure_ascii=True, allow_nan=False)
    digest = hashlib.sha256(encoded.encode('ascii')).hexdigest()
    with connection.begin_nested():
        if not board.stored_candidate_matches_receipt(connection, current, receipt):
            raise raw.Unavailable('BOARD_TASK_CLOSURE_CHANGED')
        result = operation(receipt['execution_id'], digest)
        board_jobs._check(connection, current)
        return result
