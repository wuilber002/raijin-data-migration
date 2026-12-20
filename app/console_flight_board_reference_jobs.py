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


def _storage_cache(connection, name):
    """Retain only the current lock lifetime, never all pooled transactions."""
    transaction = connection.get_nested_transaction() or connection.get_transaction()
    if transaction is None:
        return set()
    owner, seen = connection.info.get(name, (None, None))
    if owner is not transaction:
        seen = set()
        connection.info[name] = (transaction, seen)
    return seen


def _require_storage(connection, *, include_object=True, include_attempts=False):
    """Fail closed on absent, partial or future private checkpoint schemas."""
    from app import console_flight_board_attempt_jobs as attempts
    from app import console_flight_board_attempt_verify as verification
    if type(include_object) is not bool or type(include_attempts) is not bool or not (include_object or include_attempts):
        raise ValueError('Invalid board storage contract scope')
    expected = [*( (jobs,) if include_object else ()),
                *( (attempts.jobs, verification.verifications) if include_attempts else ())]
    cache = _storage_cache(connection, 'console_board_storage_contracts')
    key = (include_object, include_attempts)
    if key in cache:
        return
    _validate_tables(connection, expected, 'BOARD_REFERENCE_SCHEMA')
    cache.add(key)


def require_all_references(connection):
    """Inspect all private reference checkpoints under one set of DDL locks."""
    from app import console_flight_board_attempt_jobs as attempts
    from app import console_flight_board_attempt_verify as attempt_verify
    from app import console_flight_board_task_jobs as tasks
    from app import console_flight_board_task_verify as task_verify

    references = _storage_cache(connection, 'console_board_storage_contracts')
    task_checks = _storage_cache(connection, 'console_board_task_storage_contracts')
    if (True, True) in references or True in task_checks:
        # One group was already locked during this turn. Validate only the
        # remaining group, preserving the ordinary per-family diagnostics.
        _require_storage(connection, include_attempts=True)
        tasks._require_storage(connection, include_verification=True)
        return
    _validate_tables(connection, [jobs, attempts.jobs, attempt_verify.verifications,
                                  tasks.jobs, task_verify.verifications], 'BOARD_REFERENCE_SCHEMA')
    # Publish neither proof until the entire schema has been checked. The
    # transaction/savepoint identity bounds their lifetime to the DDL locks.
    references.update(((True, True), (True, False), (False, True)))
    task_checks.update((True, False))


def validate_indexed_storage(connection, tables, code):
    """PostgreSQL only: validate a fixed family of plain B-tree indexes."""
    _validate_tables(connection, tables, code)
    expected = {(table.name, index.name): (tuple(index.columns.keys()), bool(index.unique))
                for table in tables for index in table.indexes}
    if not expected:
        return
    rows = connection.execute(text('''
        SELECT c.relname, x.relname, i.indisunique,
               ARRAY(SELECT a.attname::text
                     FROM unnest(i.indkey) WITH ORDINALITY AS k(attnum, n)
                     JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum
                     ORDER BY k.n)
        FROM pg_index i JOIN pg_class x ON x.oid=i.indexrelid
        JOIN pg_class c ON c.oid=i.indrelid
        JOIN pg_namespace ns ON ns.oid=c.relnamespace
        JOIN pg_am am ON am.oid=x.relam
        WHERE ns.nspname=current_schema() AND pg_catalog.pg_table_is_visible(c.oid)
          AND x.relname=ANY(CAST(:names AS name[]))
          AND i.indisvalid AND i.indisready AND i.indislive AND am.amname='btree'
          AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indnkeyatts=i.indnatts
    '''), dict(names=sorted(name for _, name in expected)))
    actual = {(table, name): (tuple(keys), unique) for table, name, unique, keys in rows}
    if actual != expected:
        raise raw.Unavailable(code + '_INCOMPATIBLE')


def _validate_tables(connection, expected, code):
    """Inspect a fixed group of private tables once under the same DDL locks."""
    if connection.dialect.name == 'postgresql':
        names = [table.name for table in expected]
        namespace, count = connection.execute(text('''SELECT current_schema(), count(*)
            FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
            WHERE n.nspname=current_schema() AND c.relname=ANY(CAST(:names AS name[]))'''),
            {'names': names}).one()
        if not namespace or count != len(names):
            raise raw.Unavailable(code + '_UNAVAILABLE')
        schema = connection.dialect.identifier_preparer.quote(namespace)
        connection.execute(text('LOCK TABLE ' + ','.join(raw._qualified(schema, table.name) for table in expected)
                                + ' IN ACCESS SHARE MODE'))
        # Keep the physical key checks alongside the column contract. Reject
        # shadows from other namespaces, domains and unexpected modifiers.
        rows = connection.execute(text('''
            SELECT c.relname, a.attname, pg_catalog.format_type(a.atttypid,a.atttypmod),
                   a.attnotnull,
                   ARRAY(SELECT k.attname::text FROM unnest(i.indkey) WITH ORDINALITY key(attnum,n)
                         JOIN pg_attribute k ON k.attrelid=c.oid AND k.attnum=key.attnum ORDER BY key.n)
            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
            JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary
            JOIN pg_class x ON x.oid=i.indexrelid JOIN pg_am am ON am.oid=x.relam
            WHERE n.nspname=current_schema() AND c.relname=ANY(CAST(:names AS name[]))
              AND pg_catalog.pg_table_is_visible(c.oid)
              AND c.relpersistence='p' AND c.relkind='r' AND am.amname='btree'
              AND i.indisvalid AND i.indisready AND i.indislive AND i.indisunique
              AND i.indpred IS NULL AND i.indexprs IS NULL
        '''), {'names': names})
        actual = {(name, field): (kind, required, tuple(pk))
                  for name, field, kind, required, pk in rows}
        contract = {(table.name, column.name): (
            column.type.compile(dialect=connection.dialect).lower().replace('varchar(', 'character varying('),
            not column.nullable, tuple(table.primary_key.columns.keys()))
            for table in expected for column in table.c}
        if actual != contract:
            raise raw.Unavailable(code + '_INCOMPATIBLE')
        return
    catalog = inspect(connection)
    for table in expected:
        if not catalog.has_table(table.name):
            raise raw.Unavailable(code + '_UNAVAILABLE')
        actual = {column['name']: column for column in catalog.get_columns(table.name)}
        if (set(actual) != set(table.c.keys())
                or catalog.get_pk_constraint(table.name).get('constrained_columns')
                != [column.name for column in table.primary_key]):
            raise raw.Unavailable(code + '_INCOMPATIBLE')
        for column in table.c:
            field = actual[column.name]
            compatible = isinstance(field['type'], type(column.type))
            if connection.dialect.name == 'sqlite' and isinstance(column.type, BigInteger):
                compatible = isinstance(field['type'], Integer)
            if isinstance(column.type, String) and not isinstance(column.type, Text):
                compatible = compatible and field['type'].length == column.type.length
            if not compatible or field['nullable'] != column.nullable:
                raise raw.Unavailable(code + '_INCOMPATIBLE')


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
    from app import console_flight_board_task_jobs as tasks
    from app import console_flight_board_task_verify as task_verification
    from app import console_flight_board_composition as composition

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
        composed = None
        if catalog.has_table(composition.manifests.name):
            composition.preflight(connection, mandatory=True)
            composed = composition._read(connection, source, wave)
            if composed is not None:
                composition.validate_retirement(composed, source, wave,
                    current['tenant_id'], current['generation'], old_execution)
        task = None
        task_check = None
        if catalog.has_table(tasks.jobs.name):
            has_task_verification = catalog.has_table(task_verification.verifications.name)
            tasks._require_storage(connection, include_verification=has_task_verification)
            task = tasks._read(connection, source, wave)
            if task is not None:
                task_state = tasks._decode(task, current, source, wave, old_execution,
                                           task['enroll_tasks'])
            if has_task_verification:
                task_check = task_verification._row(connection, source, wave)
                if task_check is not None:
                    # Both modes produce verified checkpoints. Retirement
                    # validates their identity; it never grants reader access.
                    if task is None or not task_state['done']:
                        raise raw.Unavailable('BOARD_REFERENCE_RESTART_TASK_STATE_CONFLICT_PRESERVED')
                    task_digest = hashlib.sha256(task['checkpoint_json'].encode('utf-8')).hexdigest()
                    task_stamp, _ = task_verification._decode(task_check, current, source, wave,
                                                               old_execution, task_digest)
                    if task_stamp.get('tracking') != receipt['tracking']:
                        raise raw.Unavailable('BOARD_REFERENCE_RESTART_TASK_TRACKING_CONFLICT_PRESERVED')
                    raw.validate_stamp(task_stamp)
        # Keep the verifier's lock order: first pass before second pass.
        first = (attempts._read(connection, source, wave)
                 if catalog.has_table(attempts.jobs.name) else None)
        if first is not None:
            state = attempts._decode(first, current, source, wave, old_execution,
                                     first['enroll_attempts'])
        second = (verification._row(connection, source, wave)
                  if catalog.has_table(verification.verifications.name) else None)
        if second is not None:
            if first is None or not state['done']:
                raise raw.Unavailable('BOARD_REFERENCE_RESTART_ATTEMPT_STATE_CONFLICT_PRESERVED')
            first_digest = hashlib.sha256(first['checkpoint_json'].encode('utf-8')).hexdigest()
            stamp, _ = verification._decode(second, current, source, wave, old_execution, first_digest)
            # Check format and tracking, not freshness: the old stamp may be stale.
            if stamp.get('tracking') != receipt['tracking']:
                raise raw.Unavailable('BOARD_REFERENCE_RESTART_ATTEMPT_TRACKING_CONFLICT_PRESERVED')
            raw.validate_stamp(stamp)
            dependencies.append(('verification', verification.verifications))
        if first is not None:
            dependencies.append(('attempts', attempts.jobs))
        if task_check is not None:
            dependencies.append(('task-verification', task_verification.verifications))
        if task is not None:
            dependencies.append(('tasks', tasks.jobs))
        if composed is not None:
            dependencies.insert(0, ('composition', composition.manifests))
        # Delete in dependency order, then replace the object frontier. The
        # enclosing guarded savepoint rolls everything back on any later check.
        for _name, table in dependencies:
            deleted = connection.execute(delete(table).where(table.c.source_id == source,
                table.c.wave_id == wave, table.c.tenant_id == current['tenant_id'],
                table.c.generation == current['generation'], table.c.execution_id == old_execution))
            if deleted.rowcount != 1:
                raise raw.Unavailable('BOARD_REFERENCE_RESTART_DELETE_' + _name.upper() + '_CONFLICT')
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


def _retire_obsolete_generation(connection, current, source, wave, row, *, work_budget):
    """Retire one fully-known private chain left by an older Root generation.

    These tables are keyed by ``(source_id, wave_id)`` and therefore cannot be
    handed to the namespace cleanup worker, whose contract requires
    ``tenant_id`` as the leading primary key.  The chain is bounded to one
    object checkpoint and its optional task and two attempt checkpoints.  Unknown,
    malformed or mixed-version rows are preserved rather than guessed.
    """
    from app import console_flight_board_attempt_jobs as attempts
    from app import console_flight_board_attempt_verify as verification
    from app import console_flight_board_task_jobs as tasks
    from app import console_flight_board_task_verify as task_verification
    from app import console_flight_board_composition as composition

    old_tenant, old_generation, old_execution = (row['tenant_id'], row['generation'], row['execution_id'])
    if (old_tenant, old_generation) == (current['tenant_id'], current['generation']):
        raise raw.Unavailable('BOARD_REFERENCE_RETIRE_CURRENT_GENERATION')
    if (type(old_tenant) is not str or not 1 <= len(old_tenant) <= 64
            or type(row['protocol']) is not int or row['protocol'] != PROTOCOL
            or not _digest_valid(row['guard_digest']) or row['guard_digest'] is None):
        raise raw.Unavailable('BOARD_REFERENCE_RETIRE_CONFLICT_PRESERVED')
    try:
        _decode(row, source, wave, old_tenant, old_generation, old_execution, row['guard_digest'])
    except raw.Unavailable as error:
        raise raw.Unavailable('BOARD_REFERENCE_RETIRE_CONFLICT_PRESERVED') from error

    catalog = inspect(connection)
    composed = None
    if catalog.has_table(composition.manifests.name):
        composition.preflight(connection, mandatory=True)
        composed = composition._read(connection, source, wave)
        if composed is not None:
            composition.validate_retirement(composed, source, wave, old_tenant,
                old_generation, old_execution)
    task = None
    task_check = None
    if catalog.has_table(tasks.jobs.name):
        has_task_verification = catalog.has_table(task_verification.verifications.name)
        tasks._require_storage(connection, include_verification=has_task_verification)
        task = tasks._read(connection, source, wave)
        if has_task_verification:
            task_check = task_verification._row(connection, source, wave)
    first = attempts._read(connection, source, wave) if catalog.has_table(attempts.jobs.name) else None
    second = (verification._row(connection, source, wave)
              if catalog.has_table(verification.verifications.name) else None)
    dependencies = []
    first_digest = None
    if task is not None:
        try:
            if (type(task['protocol']) is not int or task['protocol'] != tasks.PROTOCOL
                    or task['tenant_id'] != old_tenant or task['generation'] != old_generation
                    or task['execution_id'] != old_execution or type(task['enroll_tasks']) is not bool):
                raise ValueError('Mixed task checkpoint identity')
            task_state = tasks.reference.decode_checkpoint(task['checkpoint_json'], generation=old_generation,
                                                           execution_id=old_execution, wave_id=wave)
        except (ValueError, TypeError, KeyError, RecursionError) as error:
            raise raw.Unavailable('BOARD_REFERENCE_RETIRE_DEPENDENCY_CONFLICT_PRESERVED') from error
    if task_check is not None:
        if task is None or not task_state['done']:
            raise raw.Unavailable('BOARD_REFERENCE_RETIRE_DEPENDENCY_CONFLICT_PRESERVED')
        try:
            task_digest = hashlib.sha256(task['checkpoint_json'].encode('utf-8')).hexdigest()
            if (type(task_check['protocol']) is not int or task_check['protocol'] != task_verification.PROTOCOL
                    or task_check['tenant_id'] != old_tenant or task_check['generation'] != old_generation
                    or task_check['execution_id'] != old_execution
                    or task_check['first_digest'] != task_digest):
                raise ValueError('Mixed task verification identity')
            task_stamp = json.loads(task_check['stamp_json'], object_pairs_hook=tasks.reference._pairs)
            raw.validate_stamp(task_stamp)
            tasks.reference.decode_checkpoint(task_check['checkpoint_json'], generation=old_generation,
                                              execution_id=old_execution, wave_id=wave)
        except (ValueError, TypeError, KeyError, RecursionError) as error:
            raise raw.Unavailable('BOARD_REFERENCE_RETIRE_DEPENDENCY_CONFLICT_PRESERVED') from error
    if first is not None:
        try:
            if (type(first['protocol']) is not int or first['protocol'] != attempts.PROTOCOL
                    or first['tenant_id'] != old_tenant or first['generation'] != old_generation
                    or first['execution_id'] != old_execution or type(first['enroll_attempts']) is not bool):
                raise ValueError('Mixed attempt checkpoint identity')
            attempts.reference.decode_checkpoint(first['checkpoint_json'], generation=old_generation,
                                                 execution_id=old_execution, wave_id=wave)
            first_digest = hashlib.sha256(first['checkpoint_json'].encode('utf-8')).hexdigest()
        except (ValueError, TypeError, KeyError, RecursionError) as error:
            raise raw.Unavailable('BOARD_REFERENCE_RETIRE_DEPENDENCY_CONFLICT_PRESERVED') from error
        dependencies.append(('attempts', attempts.jobs))
    if second is not None:
        if first is None:
            raise raw.Unavailable('BOARD_REFERENCE_RETIRE_DEPENDENCY_CONFLICT_PRESERVED')
        try:
            if (type(second['protocol']) is not int or second['protocol'] != verification.PROTOCOL
                    or second['tenant_id'] != old_tenant or second['generation'] != old_generation
                    or second['execution_id'] != old_execution or second['first_digest'] != first_digest
                    or type(second['stamp_json']) is not str
                    or len(second['stamp_json']) > verification.MAX_STAMP):
                raise ValueError('Mixed verification checkpoint identity')
            stamp = json.loads(second['stamp_json'], object_pairs_hook=verification.reference._pairs)
            if type(stamp) is not dict or stamp.get('source_id') != source:
                raise ValueError('Invalid verification stamp scope')
            raw.validate_stamp(stamp)
            verification.reference.decode_checkpoint(second['checkpoint_json'], generation=old_generation,
                                                      execution_id=old_execution, wave_id=wave)
        except (ValueError, TypeError, KeyError, RecursionError) as error:
            raise raw.Unavailable('BOARD_REFERENCE_RETIRE_DEPENDENCY_CONFLICT_PRESERVED') from error
        dependencies.insert(0, ('verification', verification.verifications))
    if task_check is not None:
        dependencies.append(('task-verification', task_verification.verifications))
    if task is not None:
        dependencies.append(('tasks', tasks.jobs))
    if composed is not None:
        dependencies.insert(0, ('composition', composition.manifests))

    required = 3 + len(dependencies)
    if work_budget < required:
        return {'retired': False, 'required': required, 'dependencies': [name for name, _table in dependencies]}
    for _name, table in dependencies:
        removed = connection.execute(delete(table).where(table.c.source_id == source, table.c.wave_id == wave,
            table.c.tenant_id == old_tenant, table.c.generation == old_generation,
            table.c.execution_id == old_execution)).rowcount
        if removed != 1:
            raise raw.Unavailable('BOARD_REFERENCE_RETIRE_DEPENDENCY_CONFLICT_PRESERVED')
    removed = connection.execute(delete(jobs).where(jobs.c.source_id == source, jobs.c.wave_id == wave,
        jobs.c.protocol == PROTOCOL, jobs.c.tenant_id == old_tenant, jobs.c.generation == old_generation,
        jobs.c.execution_id == old_execution, jobs.c.guard_digest == row['guard_digest'])).rowcount
    if removed != 1:
        raise raw.Unavailable('BOARD_REFERENCE_RETIRE_CONFLICT_PRESERVED')
    return {'retired': True, 'required': required, 'dependencies': [name for name, _table in dependencies],
            'tenant_id': old_tenant, 'generation': old_generation, 'execution_id': old_execution}


def prepare_object_unit(connection, current, source, wave, *, work_budget, budget_seconds=2.,
                        max_bytes=None, prefer_wave_index=False, compare_completed=False,
                        _scope_receipt=None):
    """Consume one private unit under the caller's Root transaction and deadline.

    Charge a control unit plus the full reserved page, even on a short read.
    A restart reserves three retirements and a frontier instead of a page.
    Only the live closure selects the execution; never accept a caller's cursor.
    """
    from app import console_source_raw_closure as closure
    if (type(work_budget) is not int or not 1 <= work_budget <= 1000
            or type(prefer_wave_index) is not bool or type(compare_completed) is not bool):
        raise ValueError('Invalid board preparation budget')
    _check(connection, current)
    _require_storage(connection)
    try:
        # The scope already acquired the live receipt for this unit. Never
        # skip the stored anchor checks around the actual page operation.
        receipt = (closure.receipt(connection, current, source)
                   if _scope_receipt is None else
                   closure.validate_receipt(_scope_receipt, current, source))
    except (closure.Changed, raw.Unavailable):
        raise
    except (ValueError, TypeError, KeyError, RecursionError, OverflowError) as exc:
        raise raw.Unavailable('BOARD_REFERENCE_CLOSURE_INCOMPATIBLE') from exc
    execution = receipt['execution_id']
    _identity(source, wave, current['generation'], execution)
    row = _read(connection, source, wave, lock=True)
    options = dict(budget_seconds=budget_seconds, max_bytes=max_bytes)
    result = dict(coverage_verified=False, reader_approved=False, execution_id=execution)
    if row is not None and (row['tenant_id'], row['generation']) != (current['tenant_id'], current['generation']):
        with connection.begin_nested():
            retired = _retire_obsolete_generation(connection, current, source, wave, row,
                                                  work_budget=work_budget)
            if not retired['retired']:
                return dict(result, phase='DEFERRED', used=1, required=retired['required'])
            state = guarded_start(connection, current, source, wave, receipt, **options)
        return dict(result, phase='GENERATION_RESTARTED', state=state, used=retired['required'],
                    retired_generation=retired['generation'], retired_execution=retired['execution_id'],
                    retired_dependencies=retired['dependencies'])
    if row is not None and row['execution_id'] != execution:
        required = 5
        from app import console_flight_board_composition as composition
        from app import console_flight_board_task_jobs as task_jobs
        from app import console_flight_board_task_verify as task_verification
        if inspect(connection).has_table(composition.manifests.name):
            composition.preflight(connection, mandatory=True)
            if composition._read(connection, source, wave) is not None:
                required += 1
        if inspect(connection).has_table(task_jobs.jobs.name):
            has_task_verification = inspect(connection).has_table(task_verification.verifications.name)
            task_jobs._require_storage(connection, include_verification=has_task_verification)
            if task_jobs._read(connection, source, wave) is not None:
                required += 1
            if has_task_verification and task_verification._row(connection, source, wave) is not None:
                required += 1
        if work_budget < required:
            return dict(result, phase='DEFERRED', used=1, required=required)
        restarted = guarded_restart_changed(connection, current, source, wave, receipt, **options)
        return dict(result, **restarted, phase='RESTARTED', used=3+len(restarted['retired_dependencies']))
    if work_budget < 2:
        return dict(result, phase='DEFERRED', used=1, required=2)
    if row is None:
        state = guarded_start(connection, current, source, wave, receipt, **options)
        return dict(result, phase='STARTED', state=state, used=2)
    limit = min(work_budget-1, raw.originals.MAX_PAGE)

    def resume(active, digest):
        snapshot = _decode(row, source, wave, current['tenant_id'], current['generation'], active, digest)
        if snapshot['done']:
            if compare_completed:
                if work_budget < 2:
                    return snapshot, 1
                # A resumed EOF costs one control unit and one bounded
                # projection. Reuse the same receipt and guard both reads.
                result['comparison'] = compare_object_times(connection, current, source, wave,
                                                            active, _guard_digest=digest)
                return snapshot, 2
            return snapshot, 1
        return advance(connection, current, source, wave, active, limit=limit, _guard_digest=digest,
                       prefer_wave_index=prefer_wave_index, **options), limit+1
    state, used = _guarded(connection, current, source, receipt, resume)
    phase = ('DEFERRED' if state['done'] and compare_completed and work_budget < 2
             else 'OBJECTS_COMPARED' if 'comparison' in result
             else 'OBJECTS_DONE' if state['done'] else 'OBJECTS')
    return dict(result, phase=phase,
                state=state, used=used)


def _attempt_turn(connection, current, source, wave, reserved, seconds, *, _scope_receipt=None):
    from app import console_flight_board_attempt_verify as verification

    if reserved < 3:
        return dict(phase='DEFERRED', used=1, reader_approved=False, coverage_verified=False)
    if raw.pending(connection, source):
        return dict(phase='REPLAY_PENDING', used=1, reader_approved=False, coverage_verified=False)
    # Finish any outstanding object page first. Do not advance two pages,
    # or recheck the closure after deliberately creating pending replay inputs.
    # The next cycle must reacquire the live receipt before continuing.
    status = prepare_object_unit(connection, current, source, wave, work_budget=reserved,
                                 budget_seconds=seconds, _scope_receipt=_scope_receipt)
    if status['phase'] != 'OBJECTS_DONE' or status['used'] != 1:
        return status
    result = verification.prepare_unit(connection, current, source, wave, status['execution_id'],
                                       work_budget=reserved-1, budget_seconds=seconds,
                                       enroll_attempts=False)
    result['used'] += 1
    return result


def _task_turn(connection, current, source, wave, reserved, seconds):
    from app import console_flight_board_task_jobs as tasks
    from app import console_source_raw_closure as closure
    if raw.pending(connection, source):
        return dict(phase='REPLAY_PENDING', used=1,
                    reader_approved=False, coverage_verified=False)
    if inspect(connection).has_table(tasks.jobs.name):
        tasks._require_storage(connection)
        if tasks._read(connection, source, wave) is not None:
            return tasks.prepare_bound_unit(connection, current, source, wave,
                                            work_budget=reserved, budget_seconds=seconds)
    receipt = closure.receipt(connection, current, source)
    return tasks.guarded_prepare_unit(connection, current, source, wave, receipt,
                                      work_budget=reserved, budget_seconds=seconds,
                                      compare_completed=True)


def residual_turn(connection, current, target, remaining, *, _scope_receipt=None):
    """One explicitly requested page, isolated from the preceding Root work."""
    import time
    from sqlalchemy.exc import DBAPIError
    from app import console_source_raw_closure as closure
    from app import console_flight_board_inputs as inputs, console_read_models as rm

    if type(remaining) is not int or not 2 <= remaining <= 1000:
        raise ValueError('Invalid residual Root budget')
    if (type(target) is not tuple or len(target) not in (2, 3)
            or (len(target) == 3 and target[2] not in ('attempts', 'tasks'))
            or not all(raw.originals._integer(key, minimum=1) for key in target[:2])):
        raise ValueError('Invalid board target')
    reserved = min(remaining, raw.originals.MAX_PAGE + 1)
    try:
        with connection.begin_nested():
            deadline = connection.info['console_projection_budget'][1]
            seconds = min(2., deadline - time.monotonic())
            if seconds < .01:
                raise raw.Unavailable('RAW_EPOCH_TIME_BUDGET')
            prior = connection.execute(text(
                "SELECT current_setting('statement_timeout'), current_setting('lock_timeout')")).one()
            if len(target) == 3 and target[2] == 'attempts':
                result = _attempt_turn(connection, current, *target[:2], reserved, seconds,
                                       _scope_receipt=_scope_receipt)
            elif len(target) == 3:
                result = _task_turn(connection, current, *target[:2], reserved, seconds)
            else:
                result = prepare_object_unit(connection, current, *target, work_budget=reserved,
                                             budget_seconds=seconds, compare_completed=True,
                                             _scope_receipt=_scope_receipt)
            connection.execute(text("SELECT set_config('statement_timeout', :stmt, true), "
                                    "set_config('lock_timeout', :lock, true)"),
                               dict(stmt=prior[0], lock=prior[1]))
            return {key: result[key] for key in ('phase', 'used', 'reader_approved', 'coverage_verified',
                                                  'comparison', 'projection','error_code') if key in result}
    except closure.Changed:
        return dict(phase='CLOSURE_CHANGED', used=1, reader_approved=False, coverage_verified=False)
    except (inputs.InputsPending, rm.membership.MembershipPending):
        return dict(phase='PROJECTION_PENDING', used=reserved, reader_approved=False, coverage_verified=False)
    except rm.ProjectionUnavailable:
        return dict(phase='PROJECTION_UNAVAILABLE', used=reserved, reader_approved=False, coverage_verified=False)
    except (raw.Unavailable, raw.originals.OriginalInputUnavailable, DBAPIError) as exc:
        if isinstance(exc, DBAPIError) and (exc.connection_invalidated or
                getattr(exc.orig, 'sqlstate', None) not in {'42P01', '55P03', '57014'}):
            raise
        code=('DBAPI_ERROR' if isinstance(exc,DBAPIError) else str(exc))
        return dict(phase='UNAVAILABLE',used=reserved,reader_approved=False,
                    coverage_verified=False,error_code=code[:64])


def guarded_advance(connection, current, source, wave, receipt, *, limit=100, budget_seconds=2., max_bytes=None,
                    prefer_wave_index=False):
    return _guarded(connection, current, source, receipt,
        lambda execution, digest: advance(connection, current, source, wave, execution,
                                  limit=limit, budget_seconds=budget_seconds, max_bytes=max_bytes,
                                  prefer_wave_index=prefer_wave_index, _guard_digest=digest))


def guarded_compare_object_times(connection, current, source, wave, receipt):
    return _guarded(connection, current, source, receipt,
        lambda execution, digest: compare_object_times(connection, current, source, wave, execution, _guard_digest=digest))
