"""Private manifest joining one sealed lane to verified board references.

This module only records bounded comparison evidence.  It is deliberately not
installed by migrations/startup, has no scheduler or HTTP route and never
certifies coverage or approves a reader.
"""
import hashlib
import json
import re
import time

from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, Text, inspect, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError

from app import console_flight_board_reference_jobs as objects
from app import console_flight_board_attempt_jobs as attempts
from app import console_flight_board_attempt_verify as attempt_verify
from app import console_flight_board_task_jobs as tasks
from app import console_flight_board_task_verify as task_verify
from app import console_flight_lane_builds as lanes
from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp

PROTOCOL = 1
MAX_MANIFEST = 16384
metadata = MetaData()
manifests = Table('console_board_composition_manifests', metadata,
    Column('source_id', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('tenant_id', String(64), nullable=False),
    Column('generation', String(32), nullable=False),
    Column('execution_id', String(32), nullable=False),
    Column('lane_generation', String(32), nullable=False),
    Column('manifest_json', Text, nullable=False))


def _digest(value):
    if type(value) is not str:
        raise ValueError('Composition input is not text')
    return hashlib.sha256(value.encode('utf-8')).hexdigest()


def _json(value):
    encoded = json.dumps(value, sort_keys=True, separators=(',', ':'),
                         ensure_ascii=True, allow_nan=False)
    if len(encoded) > MAX_MANIFEST:
        raise ValueError('Composition manifest exceeds budget')
    return encoded


def _shape(connection, table):
    catalog = inspect(connection)
    if not catalog.has_table(table.name):
        raise raw.Unavailable('BOARD_COMPOSITION_SCHEMA_UNAVAILABLE')
    actual = {column['name']: column for column in catalog.get_columns(table.name)}
    if (set(actual) != set(table.c.keys())
            or catalog.get_pk_constraint(table.name).get('constrained_columns')
            != [column.name for column in table.primary_key]):
        raise raw.Unavailable('BOARD_COMPOSITION_SCHEMA_INCOMPATIBLE')
    for column in table.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if connection.dialect.name == 'sqlite' and isinstance(column.type, BigInteger):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String) and not isinstance(column.type, Text):
            compatible = compatible and field['type'].length == column.type.length
        if not compatible or field['nullable'] != column.nullable:
            raise raw.Unavailable('BOARD_COMPOSITION_SCHEMA_INCOMPATIBLE')
    if connection.dialect.name == 'postgresql':
        schema = raw._schema(connection)
        connection.execute(text('LOCK TABLE ' + raw._qualified(schema, table.name)
                                + ' IN ACCESS SHARE MODE'))
        physical = connection.execute(text('''SELECT c.relpersistence,c.relkind,
            i.indisvalid,i.indisready,i.indislive,i.indisunique,i.indisprimary,
            i.indpred IS NULL,i.indexprs IS NULL,am.amname,
            ARRAY(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY k(attnum,n)
              JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.attnum ORDER BY k.n)
            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary
            JOIN pg_class x ON x.oid=i.indexrelid JOIN pg_am am ON am.oid=x.relam
            WHERE n.nspname=current_schema() AND c.relname=:table'''),
            {'table': table.name}).first()
        if (not physical
                or tuple(physical[:10]) != ('p', 'r', True, True, True, True,
                                            True, True, True, 'btree')
                or list(physical[10]) != [column.name for column in table.primary_key]):
            raise raw.Unavailable('BOARD_COMPOSITION_SCHEMA_INCOMPATIBLE')


def preflight(connection, *, mandatory=False):
    """Validate the exact private table shape without creating anything."""
    present = inspect(connection).has_table(manifests.name)
    if not present and not mandatory:
        return False
    _shape(connection, manifests)
    return True


def install(connection):
    """Explicit test/experiment installation; never called by application boot."""
    if not preflight(connection):
        metadata.create_all(connection)


def _require_storage(connection):
    objects._require_storage(connection, include_object=True, include_attempts=True)
    tasks._require_storage(connection, include_verification=True)
    lanes.preflight(connection, mandatory=True)
    _shape(connection, manifests)


def _identity(source, wave, execution, lane_generation):
    objects._identity(source, wave, '0' * 32, execution)
    if type(lane_generation) is not str or re.fullmatch(r'[a-f0-9]{32}', lane_generation) is None:
        raise ValueError('Invalid lane generation')


def _lane_digest(job):
    sampled_at = timestamp(job['sampled_at'])
    if sampled_at is None:
        raise raw.Unavailable('BOARD_COMPOSITION_LANE_UNAVAILABLE')
    body = dict(protocol=job['protocol'], tenant_id=job['tenant_id'],
        generation=job['generation'], root_generation=job['root_generation'],
        source_version=job['source_version'], sampled_at=sampled_at.isoformat(),
        cohort=job['cohort'], frontiers=job['frontiers'], cursor=job['cursor'])
    return _digest(_json(body))


def _lane_packet(connection, current, source, wave, lane_generation):
    job = lanes._get(connection, current, lane_generation)
    if (job['protocol'] != 2 or job['state'] != 'DONE' or job['phase'] != 'DONE'
            or job['root_generation'] != current['generation']
            or job['source_version'] != current['version']):
        raise raw.Unavailable('BOARD_COMPOSITION_LANE_UNAVAILABLE')
    member = [item for item in job['cohort']
              if item['id'] == wave and item['source_id'] == source]
    if len(member) != 1:
        raise raw.Unavailable('BOARD_COMPOSITION_WAVE_NOT_ENROLLED')
    return job, _lane_digest(job)


def _evidence(connection, current, source, wave, execution):
    object_row = objects._read(connection, source, wave, lock=True)
    if object_row is None or object_row['guard_digest'] is None:
        raise raw.Unavailable('BOARD_COMPOSITION_OBJECT_REFERENCE_UNAVAILABLE')
    object_state = objects._decode(object_row, source, wave, current['tenant_id'],
        current['generation'], execution, object_row['guard_digest'])
    if not object_state['done']:
        raise raw.Unavailable('BOARD_COMPOSITION_OBJECT_REFERENCE_INCOMPLETE')

    attempt_row = attempts._read(connection, source, wave)
    attempt_state = attempts._decode(attempt_row, current, source, wave, execution, True)
    attempt_check = attempt_verify._row(connection, source, wave)
    attempt_digest = _digest(attempt_row['checkpoint_json'])
    attempt_stamp, attempt_second = attempt_verify._decode(attempt_check, current,
        source, wave, execution, attempt_digest)

    task_row = tasks._read(connection, source, wave)
    task_state = tasks._decode(task_row, current, source, wave, execution, True)
    task_check = task_verify._row(connection, source, wave)
    task_digest = _digest(task_row['checkpoint_json'])
    task_stamp, task_second = task_verify._decode(task_check, current, source,
        wave, execution, task_digest)
    if not all(state['done'] for state in (attempt_state, attempt_second,
                                           task_state, task_second)):
        raise raw.Unavailable('BOARD_COMPOSITION_REFERENCE_INCOMPLETE')

    comparisons = {
        'objects': objects.compare_object_times(connection, current, source, wave,
            execution, _guard_digest=object_row['guard_digest']),
        'attempts_projection': attempts.compare(connection, current, source, wave,
            execution, enroll_attempts=True),
        'attempts_two_pass': attempt_verify.compare(connection, current, source,
            wave, execution),
        'tasks_projection': tasks.compare(connection, current, source, wave,
            execution, enroll_tasks=True),
        'tasks_two_pass': task_verify.compare(connection, current, source, wave,
            execution),
    }
    if any(result.get('agreement') is not True for result in comparisons.values()):
        raise raw.Unavailable('BOARD_COMPOSITION_REFERENCE_DISAGREEMENT')
    # Both second passes use the source epoch.  Recheck after every comparison
    # so an intervening replay cannot be hidden in the persisted manifest.
    attempt_verify._live(connection, attempt_stamp)
    task_verify._live(connection, task_stamp)
    return dict(
        object_checkpoint=_digest(object_row['checkpoint_json']),
        object_guard=object_row['guard_digest'],
        attempt_first=attempt_digest,
        attempt_second=_digest(attempt_check['checkpoint_json']),
        attempt_stamp=_digest(attempt_check['stamp_json']),
        task_first=task_digest,
        task_second=_digest(task_check['checkpoint_json']),
        task_stamp=_digest(task_check['stamp_json']))


def _recheck_evidence(connection, current, source, wave, execution, evidence):
    attempt_row = attempt_verify._row(connection, source, wave)
    task_row = task_verify._row(connection, source, wave)
    attempt_stamp, _ = attempt_verify._decode(attempt_row, current, source, wave,
        execution, evidence['attempt_first'])
    task_stamp, _ = task_verify._decode(task_row, current, source, wave,
        execution, evidence['task_first'])
    attempt_verify._live(connection, attempt_stamp)
    task_verify._live(connection, task_stamp)


def _read(connection, source, wave):
    return connection.execute(select(manifests).where(
        manifests.c.source_id == source, manifests.c.wave_id == wave)
        .with_for_update()).mappings().first()


def _lock_object(connection, source, wave):
    if objects._read(connection, source, wave, lock=True) is None:
        raise raw.Unavailable('BOARD_COMPOSITION_OBJECT_REFERENCE_UNAVAILABLE')


def _validate_manifest(value, source, wave):
    evidence_fields = {'object_checkpoint', 'object_guard', 'attempt_first',
        'attempt_second', 'attempt_stamp', 'task_first', 'task_second', 'task_stamp'}
    if (type(value) is not dict
            or set(value) != {'protocol', 'scope', 'source_id', 'wave_id',
                'lane_digest', 'evidence', 'commit_fenced',
                'coverage_verified', 'reader_approved'}
            or value['protocol'] != PROTOCOL
            or type(value['commit_fenced']) is not bool
            or value['scope'] != ('BOARD_COMPOSITION_COMMIT_FENCED_EXPERIMENTAL'
                if value['commit_fenced'] else 'BOARD_COMPOSITION_EXPERIMENTAL')
            or value['source_id'] != source or value['wave_id'] != wave
            or value['coverage_verified'] is not False
            or value['reader_approved'] is not False
            or type(value['lane_digest']) is not str
            or re.fullmatch(r'[a-f0-9]{64}', value['lane_digest']) is None
            or type(value['evidence']) is not dict
            or set(value['evidence']) != evidence_fields
            or any(type(digest) is not str or re.fullmatch(r'[a-f0-9]{64}', digest) is None
                   for digest in value['evidence'].values())):
        raise raw.Unavailable('BOARD_COMPOSITION_CONFLICT_PRESERVED')


def validate_retirement(row, source, wave, tenant, generation, execution):
    """Validate a known manifest before the owning reference chain retires."""
    if (row is None or row['protocol'] != PROTOCOL or row['tenant_id'] != tenant
            or row['generation'] != generation or row['execution_id'] != execution
            or type(row['lane_generation']) is not str
            or re.fullmatch(r'[a-f0-9]{32}', row['lane_generation']) is None
            or type(row['manifest_json']) is not str
            or len(row['manifest_json']) > MAX_MANIFEST):
        raise raw.Unavailable('BOARD_COMPOSITION_CONFLICT_PRESERVED')
    try:
        decoded = json.loads(row['manifest_json'])
    except (ValueError, TypeError, RecursionError) as error:
        raise raw.Unavailable('BOARD_COMPOSITION_CONFLICT_PRESERVED') from error
    _validate_manifest(decoded, source, wave)
    if _json(decoded) != row['manifest_json']:
        raise raw.Unavailable('BOARD_COMPOSITION_CONFLICT_PRESERVED')
    return decoded


def _decode(row, expected):
    if (row is None or row['protocol'] != PROTOCOL
            or any(row[key] != expected[key] for key in (
                'tenant_id', 'generation', 'execution_id', 'lane_generation'))
            or type(row['manifest_json']) is not str
            or len(row['manifest_json']) > MAX_MANIFEST):
        raise raw.Unavailable('BOARD_COMPOSITION_CONFLICT_PRESERVED')
    try:
        decoded = json.loads(row['manifest_json'])
    except (ValueError, TypeError, RecursionError) as error:
        raise raw.Unavailable('BOARD_COMPOSITION_CONFLICT_PRESERVED') from error
    _validate_manifest(decoded, expected['manifest']['source_id'],
                       expected['manifest']['wave_id'])
    if _json(decoded) != row['manifest_json'] or decoded != expected['manifest']:
        raise raw.Unavailable('BOARD_COMPOSITION_CONFLICT_PRESERVED')
    return decoded


def _compose(connection, current, source, wave, execution, lane_generation, *,
             commit_fenced):
    if type(commit_fenced) is not bool:
        raise ValueError('Invalid composition fence state')
    _identity(source, wave, execution, lane_generation)
    objects._check(connection, current)
    _require_storage(connection)
    _lane_job, lane_digest = _lane_packet(connection, current, source, wave,
                                          lane_generation)
    # Match retirement's lock order: object frontier, then composition, then
    # attempt/task dependencies.  Re-reading the object row in _evidence keeps
    # its full decoder in one place while retaining the existing row lock.
    _lock_object(connection, source, wave)
    row = _read(connection, source, wave)
    evidence = _evidence(connection, current, source, wave, execution)
    manifest = dict(protocol=PROTOCOL,
        scope=('BOARD_COMPOSITION_COMMIT_FENCED_EXPERIMENTAL'
               if commit_fenced else 'BOARD_COMPOSITION_EXPERIMENTAL'),
        source_id=source, wave_id=wave, lane_digest=lane_digest,
        evidence=evidence, commit_fenced=commit_fenced,
        coverage_verified=False, reader_approved=False)
    expected = dict(tenant_id=current['tenant_id'], generation=current['generation'],
        execution_id=execution, lane_generation=lane_generation, manifest=manifest)
    if row is None:
        try:
            with connection.begin_nested():
                connection.execute(manifests.insert().values(source_id=source,
                    wave_id=wave, protocol=PROTOCOL,
                    tenant_id=current['tenant_id'], generation=current['generation'],
                    execution_id=execution, lane_generation=lane_generation,
                    manifest_json=_json(manifest)))
        except IntegrityError as error:
            raise raw.Unavailable('BOARD_COMPOSITION_CONFLICT_PRESERVED') from error
    else:
        _decode(row, expected)
    # The lane and both source epochs must still identify the same inputs after
    # persistence.  This is deliberately weaker than a commit-time fence.
    if _lane_packet(connection, current, source, wave, lane_generation)[1] != lane_digest:
        raise raw.Unavailable('BOARD_COMPOSITION_LANE_CHANGED')
    _recheck_evidence(connection, current, source, wave, execution, evidence)
    return manifest


def compose(connection, current, source, wave, execution, lane_generation):
    """Persist one exact, still-unapproved and unfenced composition manifest."""
    return _compose(connection, current, source, wave, execution, lane_generation,
                    commit_fenced=False)


def _commit_fence(connection):
    """Hold the experimental original/hook/change fence until outer commit."""
    from app import console_flight_board_epoch as object_epoch
    from app import console_flight_board_attempt_epoch as attempt_epoch
    from app import console_flight_board_task_epoch as task_epoch

    if connection.dialect.name != 'postgresql':
        raise raw.Unavailable('BOARD_COMPOSITION_FENCE_POSTGRES_REQUIRED')
    schema = raw._schema(connection)
    kinds = sorted({*raw.TRACKED, 'restore_attempts', 'tasks'})
    functions = sorted({raw.NOTIFY, *(raw.PREFIX + kind for kind in raw.TRACKED),
        attempt_epoch.FUNCTION, attempt_epoch.NOTIFY,
        task_epoch.FUNCTION, task_epoch.NOTIFY})
    try:
        for kind in kinds:
            connection.execute(text('LOCK TABLE ' + raw._qualified(schema, kind)
                                    + ' IN SHARE UPDATE EXCLUSIVE MODE NOWAIT'))
        rows = list(connection.execute(text('''SELECT p.proname,p.oid::text
            FROM pg_catalog.pg_proc p
            JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
            WHERE n.nspname=current_schema() AND p.proname=ANY(:names)
            ORDER BY p.oid FOR SHARE OF p NOWAIT'''), {'names': functions}))
        if len(rows) != len(functions) or {row[0] for row in rows} != set(functions):
            raise raw.Unavailable('BOARD_COMPOSITION_FENCE_FUNCTIONS_INCOMPATIBLE')
        if (not object_epoch.ready(connection) or not attempt_epoch.ready(connection)
                or not task_epoch.ready(connection)):
            raise raw.Unavailable('BOARD_COMPOSITION_FENCE_HOOKS_UNAVAILABLE')
        # Every covered trigger writes this table. SHARE conflicts with its
        # ROW EXCLUSIVE DML lock, closing the final validation-to-commit gap.
        connection.execute(text('LOCK TABLE ' + raw._qualified(schema, raw.changes.name)
                                + ' IN SHARE MODE NOWAIT'))
    except DBAPIError as error:
        if error.connection_invalidated:
            raise
        raise raw.Unavailable('BOARD_COMPOSITION_FENCE_BUSY') from error


def compose_fenced_in_own_transaction(engine, source, wave, execution,
                                      lane_generation, *, budget_seconds=2.,
                                      _after_compose=None):
    """Commit a private manifest under a short global raw-change fence.

    The fence is intentionally opt-in and not scheduled or installed.  It can
    briefly block operational trigger writes and therefore cannot be promoted
    without contention measurements and an explicit rollout decision.
    """
    from app import console_read_models as rm
    if (type(budget_seconds) not in (int, float) or isinstance(budget_seconds, bool)
            or not .1 <= float(budget_seconds) <= 30.
            or _after_compose is not None and not callable(_after_compose)):
        raise ValueError('Invalid composition fence budget')
    with rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):
            raise raw.Unavailable('BOARD_COMPOSITION_ROOT_BUSY')
        connection.info['console_projection_budget'] = (
            connection.get_transaction(), time.monotonic() + float(budget_seconds))
        connection.execute(text("SET LOCAL lock_timeout='100ms'"))
        connection.execute(text("SELECT set_config('statement_timeout', :timeout, true)"),
                           {'timeout': str(max(100, int(float(budget_seconds) * 1000))) + 'ms'})
        current = rm.state(connection)
        objects._check(connection, current)
        _require_storage(connection)
        _commit_fence(connection)
        manifest = _compose(connection, current, source, wave, execution,
                            lane_generation, commit_fenced=True)
        finalized = (_after_compose(connection, current, manifest)
                     if _after_compose is not None else None)
        return dict(manifest=manifest, commit_fenced=True,
                    coverage_verified=False, reader_approved=False,
                    **({} if _after_compose is None
                       else {'finalized': finalized}))


def cohort_status(connection, current, lane_generation):
    """Report exact manifest enrollment for a lane; never certify the reader."""
    _require_storage(connection)
    job = lanes._get(connection, current, lane_generation)
    if (job['protocol'] != 2 or job['state'] != 'DONE'
            or job['root_generation'] != current['generation']
            or job['source_version'] != current['version']):
        raise raw.Unavailable('BOARD_COMPOSITION_LANE_UNAVAILABLE')
    lane_digest = _lane_digest(job)
    missing = []
    fenced = True
    for member in job['cohort']:
        row = _read(connection, member['source_id'], member['id'])
        if row is None:
            missing.append(member['id'])
            continue
        value = validate_retirement(row, member['source_id'], member['id'],
            current['tenant_id'], current['generation'], row['execution_id'])
        if (row['tenant_id'] != current['tenant_id']
                or row['generation'] != current['generation']
                or row['lane_generation'] != lane_generation
                or value.get('lane_digest') != lane_digest):
            raise raw.Unavailable('BOARD_COMPOSITION_COHORT_CONFLICT')
        fenced = fenced and value['commit_fenced']
    return dict(scope='BOARD_COMPOSITION_EXPERIMENTAL', complete=not missing,
        missing_wave_ids=missing, commit_fenced=not missing and fenced,
        coverage_verified=False, reader_approved=False)
