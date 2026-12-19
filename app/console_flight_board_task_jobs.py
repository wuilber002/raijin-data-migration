"""Private resumable task reference; never a coverage or publication receipt."""
from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, Text, delete, func, inspect, select, text, update

from app import console_flight_board_task_reference as reference
from app import console_flight_board_reference_jobs as board_jobs
from app import console_source_raw_epochs as raw

PROTOCOL = 1
metadata = MetaData()
jobs = Table('console_board_task_reference_jobs', metadata,
    Column('source_id', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('tenant_id', String(64), nullable=False),
    Column('generation', String(32), nullable=False),
    Column('execution_id', String(32), nullable=False),
    Column('checkpoint_json', Text, nullable=False))


def _require_storage(connection):
    """Exact optional envelope, locked only for this admitted transaction."""
    cache = connection.info.setdefault('console_board_task_storage_contracts', {})
    transaction = connection.get_transaction()
    if cache.get(transaction):
        return
    catalog = inspect(connection)
    if not catalog.has_table(jobs.name):
        raise raw.Unavailable('BOARD_TASK_SCHEMA_UNAVAILABLE')
    if connection.dialect.name == 'postgresql':
        schema = raw._schema(connection)
        connection.execute(text('LOCK TABLE ' + raw._qualified(schema, jobs.name) + ' IN ACCESS SHARE MODE'))
    actual = {column['name']: column for column in catalog.get_columns(jobs.name)}
    if (set(actual) != set(jobs.c.keys())
            or catalog.get_pk_constraint(jobs.name).get('constrained_columns')
            != [column.name for column in jobs.primary_key]):
        raise raw.Unavailable('BOARD_TASK_SCHEMA_INCOMPATIBLE')
    for column in jobs.c:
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
            WHERE n.nspname=current_schema() AND c.relname=:table'''), {'table': jobs.name}).first()
        if (not physical or tuple(physical[:10]) != ('p', 'r', True, True, True, True, True, True, True, 'btree')
                or list(physical[10]) != [column.name for column in jobs.primary_key]):
            raise raw.Unavailable('BOARD_TASK_SCHEMA_INCOMPATIBLE')
    cache[transaction] = True


def _read(connection, source, wave, *, lock=True):
    query = select(jobs.c.protocol, jobs.c.tenant_id, jobs.c.generation, jobs.c.execution_id,
        func.substr(jobs.c.checkpoint_json, 1, reference.MAX_CHECKPOINT + 1).label('checkpoint_json')).where(
            jobs.c.source_id == source, jobs.c.wave_id == wave)
    if lock:
        query = query.with_for_update()
    return connection.execute(query).mappings().first()


def _decode(row, current, source, wave, execution):
    board_jobs._identity(source, wave, current['generation'], execution)
    if (row is None or type(row['protocol']) is not int or row['protocol'] != PROTOCOL
            or row['tenant_id'] != current['tenant_id'] or row['generation'] != current['generation']
            or row['execution_id'] != execution):
        raise raw.Unavailable('BOARD_TASK_REFERENCE_CONFLICT_PRESERVED')
    try:
        return reference.decode_checkpoint(row['checkpoint_json'], generation=current['generation'],
                                           execution_id=execution, wave_id=wave)
    except (ValueError, TypeError) as error:
        raise raw.Unavailable('BOARD_TASK_REFERENCE_CHECKPOINT_INCOMPATIBLE') from error


def start(connection, current, source, wave, execution, *, budget_seconds=2., max_bytes=None):
    board_jobs._check(connection, current)
    _require_storage(connection)
    row = _read(connection, source, wave)
    if row is not None:
        return _decode(row, current, source, wave, execution)
    options = {'budget_seconds': budget_seconds}
    if max_bytes is not None:
        options['max_bytes'] = max_bytes
    state = reference.admitted_start(connection, source, wave, **options)
    encoded = reference.encode_checkpoint(state, generation=current['generation'], execution_id=execution)
    board_jobs._check(connection, current)
    connection.execute(jobs.insert().values(source_id=source, wave_id=wave, protocol=PROTOCOL,
        tenant_id=current['tenant_id'], generation=current['generation'], execution_id=execution,
        checkpoint_json=encoded))
    return state


def advance(connection, current, source, wave, execution, *, limit=100, budget_seconds=2., max_bytes=None):
    board_jobs._check(connection, current)
    _require_storage(connection)
    state = _decode(_read(connection, source, wave), current, source, wave, execution)
    if state['done']:
        return state
    options = {'budget_seconds': budget_seconds}
    if max_bytes is not None:
        options['max_bytes'] = max_bytes
    rows = reference.admitted_page(connection, source, wave, state['cursor'], ceiling=state['ceiling'],
                                   limit=limit, **options)
    state = reference.advance(state, rows, limit)
    encoded = reference.encode_checkpoint(state, generation=current['generation'], execution_id=execution)
    board_jobs._check(connection, current)
    changed = connection.execute(update(jobs).where(jobs.c.source_id == source, jobs.c.wave_id == wave,
        jobs.c.protocol == PROTOCOL, jobs.c.tenant_id == current['tenant_id'],
        jobs.c.generation == current['generation'], jobs.c.execution_id == execution)
        .values(checkpoint_json=encoded)).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_TASK_REFERENCE_CONFLICT_PRESERVED')
    return state


def compare(connection, current, source, wave, execution):
    from app import console_flight_board_inputs as inputs, console_read_panels as panels
    board_jobs._check(connection, current)
    _require_storage(connection)
    state = _decode(_read(connection, source, wave), current, source, wave, execution)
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
    state = _decode(row, current, source, wave, execution)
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


def guarded_prepare_unit(connection, current, source, wave, receipt, *, work_budget,
                         budget_seconds=2., max_bytes=None, compare_completed=False):
    """Bind each page to the live source closure, without claiming task coverage."""
    if type(work_budget) is not int or not 1 <= work_budget <= 1000:
        raise ValueError('Invalid guarded task preparation budget')

    def operation(execution, _digest):
        _require_storage(connection)
        object_row = board_jobs._read(connection, source, wave, lock=True)
        object_state = board_jobs._decode(object_row, source, wave, current['tenant_id'],
                                          current['generation'], execution, _digest)
        if not object_state['done']:
            raise raw.Unavailable('BOARD_TASK_OBJECT_REFERENCE_INCOMPLETE')
        row = _read(connection, source, wave)
        if row is not None and row['execution_id'] != execution:
            try:
                _decode(row, current, source, wave, row['execution_id'])
            except raw.Unavailable as error:
                raise raw.Unavailable('BOARD_TASK_RESTART_CONFLICT_PRESERVED') from error
            if work_budget < 3:
                return dict(phase='DEFERRED', used=1, required=3,
                            coverage_verified=False, reader_approved=False, execution_id=execution)
            old_execution = row['execution_id']
            with connection.begin_nested():
                removed = connection.execute(delete(jobs).where(jobs.c.source_id == source,
                    jobs.c.wave_id == wave, jobs.c.protocol == PROTOCOL,
                    jobs.c.tenant_id == current['tenant_id'], jobs.c.generation == current['generation'],
                    jobs.c.execution_id == old_execution)).rowcount
                if removed != 1:
                    raise raw.Unavailable('BOARD_TASK_RESTART_CONFLICT_PRESERVED')
                state = start(connection, current, source, wave, execution,
                              budget_seconds=budget_seconds, max_bytes=max_bytes)
            return dict(phase='TASKS_RESTARTED', used=3, state=state,
                        restarted_from_execution=old_execution, execution_id=execution,
                        coverage_verified=False, reader_approved=False)
        return prepare_unit(connection, current, source, wave, execution, work_budget=work_budget,
                            budget_seconds=budget_seconds, max_bytes=max_bytes,
                            compare_completed=compare_completed)

    return board_jobs._guarded(connection, current, source, receipt, operation)
