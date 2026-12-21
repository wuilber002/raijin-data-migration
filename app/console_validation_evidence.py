"""Bounded last-probe evidence. GET never probes, refreshes or repairs it.

Not another statistics producer: explicit operational commands collect these
results, independently of Root's inventory/totals and the CSV artifact store.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import re
from threading import Lock
from uuid import uuid4

from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, Integer,
    MetaData, String, Table, Text, func, inspect, select, text)
from sqlalchemy.exc import SQLAlchemyError

MAX_BODY = 128*1024
MAX_TOTAL = 8*1024**2
MAX_RECORDS = 5001
LOCK_ID = 818001701
_local_lock = Lock()
metadata = MetaData()
control = Table('console_validation_control', metadata,
    Column('id', Integer, primary_key=True),
    Column('total_bytes', Integer, nullable=False),
    Column('records', Integer, nullable=False),
    CheckConstraint('id=1', name='ck_console_validation_singleton'),
    CheckConstraint('total_bytes>=0 AND total_bytes<=8388608', name='ck_console_validation_bytes'),
    CheckConstraint('records>=0 AND records<=5001', name='ck_console_validation_records'))
results = Table('console_validation_results', metadata,
    Column('kind', String(24), primary_key=True),
    Column('scope_id', BigInteger, primary_key=True),
    Column('request_key', String(32), nullable=False),
    Column('actor_id', BigInteger, nullable=False),
    Column('state', String(16), nullable=False),
    Column('attempted_at', DateTime(timezone=True), nullable=False),
    Column('checked_at', DateTime(timezone=True)),
    Column('body', Text),
    Column('size_bytes', Integer, nullable=False),
    Column('error_code', String(48)),
    CheckConstraint("kind='readiness' OR kind='oci-iam'", name='ck_console_validation_kind'),
    CheckConstraint('scope_id>=0', name='ck_console_validation_scope'),
    CheckConstraint("state='RUNNING' OR state='COMPLETED' OR state='FAILED'", name='ck_console_validation_state'),
    CheckConstraint('size_bytes>=0 AND size_bytes<=131072', name='ck_console_validation_body'))


class Unavailable(ValueError):
    pass


def now():
    return datetime.now(timezone.utc)


def utc(value):
    # SQLite drops timezone metadata from values written by now(); never send
    # a naive UTC clock for the browser to reinterpret in its local timezone.
    return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc) if value else None


def register_tables(target):
    for table in metadata.sorted_tables:
        table.to_metadata(target)


def preflight(connection, *, mandatory=False):
    catalog = inspect(connection)
    present = {t.name for t in metadata.sorted_tables if catalog.has_table(t.name)}
    if not present and not mandatory:
        return False
    if present != set(metadata.tables):
        raise ValueError('Validation evidence schema absent or partial')
    def normalize(value):
        value=re.sub(r'::(?:bigint|integer|text|character varying)', '', value.lower())
        return re.sub(r'[\s()]', '', value)
    for table in metadata.sorted_tables:
        columns = {c['name']:c for c in catalog.get_columns(table.name)}
        if set(columns) != set(table.c.keys()):
            raise ValueError('Validation evidence fields incompatible')
        for expected in table.c:
            actual = columns[expected.name]
            kind = Integer if isinstance(expected.type, BigInteger) and connection.dialect.name=='sqlite' else type(expected.type)
            if (not isinstance(actual['type'], kind) or actual['nullable']!=expected.nullable
                    or isinstance(expected.type, String) and actual['type'].length!=expected.type.length
                    or isinstance(expected.type, DateTime) and connection.dialect.name=='postgresql' and not actual['type'].timezone):
                raise ValueError('Validation evidence types incompatible')
        if catalog.get_pk_constraint(table.name)['constrained_columns'] != [c.name for c in table.primary_key]:
            raise ValueError('Validation evidence identity incompatible')
        expected_checks = {c.name:normalize(str(c.sqltext)) for c in table.constraints if isinstance(c, CheckConstraint)}
        if ({c['name']:normalize(c['sqltext']) for c in catalog.get_check_constraints(table.name)}!=expected_checks
                or catalog.get_foreign_keys(table.name) or catalog.get_unique_constraints(table.name)):
            raise ValueError('Validation evidence constraints incompatible')
    return True


def install(connection):
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)
    if connection.scalar(select(control.c.id).where(control.c.id==1)) is None:
        connection.execute(control.insert().values(id=1, total_bytes=0, records=0))


@contextmanager
def transaction(engine, *, readonly=False):
    with engine.begin() as c:
        if c.dialect.name=='postgresql':
            if readonly:
                c.exec_driver_sql('SET TRANSACTION READ ONLY')
            c.exec_driver_sql("SET LOCAL statement_timeout='2s'")
            c.exec_driver_sql("SET LOCAL lock_timeout='250ms'")
        yield c


def key(kind, scope_id):
    if kind not in {'readiness', 'oci-iam'} or type(scope_id) is not int or not 0<=scope_id<2**63 or kind=='oci-iam' and scope_id:
        raise Unavailable('VALIDATION_SCOPE_INVALID')
    return (results.c.kind==kind, results.c.scope_id==scope_id)


def _counter(c):
    row = c.execute(select(control).where(control.c.id==1).with_for_update()).mappings().first()
    if row is None:
        raise Unavailable('VALIDATION_NOT_INSTALLED')
    if (type(row['total_bytes']) is not int or not 0<=row['total_bytes']<=MAX_TOTAL
            or type(row['records']) is not int or not 0<=row['records']<=MAX_RECORDS):
        raise Unavailable('VALIDATION_EVIDENCE_INVALID')
    return row


def claim(c, kind, scope_id, request_key, actor_id):
    if not isinstance(request_key,str) or not re.fullmatch('[0-9a-f]{32}',request_key):
        raise Unavailable('VALIDATION_REQUEST_INVALID')
    counter = _counter(c)
    row = c.execute(select(results.c.request_key, results.c.actor_id, results.c.state).where(*key(kind,scope_id))).mappings().first()
    if row and row['request_key']==request_key and row['actor_id']==actor_id:
        return False  # Includes unknown/interrupted RUNNING, never replay probes implicitly.
    values = dict(request_key=request_key, actor_id=actor_id, attempted_at=now(), state='RUNNING', error_code=None)
    if row:
        c.execute(results.update().where(*key(kind,scope_id)).values(**values))
    else:
        if counter['records']>=MAX_RECORDS:
            raise Unavailable('VALIDATION_CATALOG_FULL')
        c.execute(results.insert().values(kind=kind, scope_id=scope_id, size_bytes=0, **values))
        c.execute(control.update().where(control.c.id==1).values(records=counter['records']+1))
    return True


def complete(c, kind, scope_id, request_key, actor_id, payload):
    if (not isinstance(payload,dict) or type(payload.get('ready')) is not bool
            or not isinstance(payload.get('checks'),list)):
        raise Unavailable('VALIDATION_EVIDENCE_INVALID')
    body = json.dumps(payload, sort_keys=True, separators=(',',':'), ensure_ascii=False, allow_nan=False)
    size = len(body.encode())
    if size>MAX_BODY:
        raise Unavailable('VALIDATION_RESULT_TOO_LARGE')
    counter = _counter(c)
    row = c.execute(select(results.c.size_bytes).where(*key(kind,scope_id),
        results.c.request_key==request_key, results.c.actor_id==actor_id,
        results.c.state=='RUNNING').with_for_update()).mappings().one_or_none()
    if row is None:
        raise Unavailable('VALIDATION_FENCE_CHANGED')
    total = counter['total_bytes']-row['size_bytes']+size
    if total>MAX_TOTAL:
        raise Unavailable('VALIDATION_STORAGE_FULL')
    c.execute(results.update().where(*key(kind,scope_id)).values(body=body, size_bytes=size,
        checked_at=now(), state='COMPLETED', error_code=None))
    c.execute(control.update().where(control.c.id==1).values(total_bytes=total))


def fail(c, kind, scope_id, request_key, actor_id, code):
    allowed = {'VALIDATION_RESULT_TOO_LARGE','VALIDATION_STORAGE_FULL','VALIDATION_PROBE_FAILED','VALIDATION_FENCE_CHANGED'}
    c.execute(results.update().where(*key(kind,scope_id), results.c.request_key==request_key,
        results.c.actor_id==actor_id, results.c.state=='RUNNING').values(
        state='FAILED', error_code=code if code in allowed else 'VALIDATION_PROBE_FAILED'))


def read(c, kind, scope_id):
    row = c.execute(select(*[func.substr(column,1,MAX_BODY+1).label('body') if column.name=='body' else column
        for column in results.c]).where(*key(kind,scope_id))).mappings().first()
    point = {}
    if row and (not 0<=row['size_bytes']<=MAX_BODY or row['body'] is None
            and (row['size_bytes']!=0 or row['state']=='COMPLETED')):
        raise Unavailable('VALIDATION_EVIDENCE_INVALID')
    if row and row['body'] is not None:
        if len(row['body'].encode())!=row['size_bytes'] or row['checked_at'] is None:
            raise Unavailable('VALIDATION_EVIDENCE_INVALID')
        try:
            point = json.loads(row['body'])
            if not isinstance(point,dict) or type(point.get('ready')) is not bool or not isinstance(point.get('checks'),list):
                raise ValueError()
        except (ValueError, TypeError):
            raise Unavailable('VALIDATION_EVIDENCE_INVALID') from None
    return dict(point or {'ready':False,'checks':[]}, evidence=dict(
        state=row['state'] if row else 'NOT_COLLECTED', current_validation=False,
        origin='PERSISTED_LAST_PROBE' if point else 'NOT_COLLECTED',
        checked_at=utc(row['checked_at']) if row else None, attempted_at=utc(row['attempted_at']) if row else None,
        error_code=row['error_code'] if row else None,
        note='Resultado histórico; esta leitura não valida permissões atuais nem autoriza operações.'))


@contextmanager
def probe_lock(engine):
    """One explicit probe, no row transaction across SDK IO; lost-session fence."""
    if engine.dialect.name!='postgresql':
        acquired = _local_lock.acquire(blocking=False)
        try:
            yield (lambda:True) if acquired else None
        finally:
            if acquired:
                _local_lock.release()
        return
    with engine.connect().execution_options(isolation_level='AUTOCOMMIT') as c:
        acquired = bool(c.scalar(text('SELECT pg_try_advisory_lock(:key)'), {'key':LOCK_ID}))
        try:
            if not acquired:
                yield None
                return
            nonce = uuid4().hex
            c.execute(text("SELECT set_config('raijin.validation_nonce',:value,false)"), {'value':nonce})
            yield lambda:c.scalar(text("SELECT current_setting('raijin.validation_nonce',true)"))==nonce
        finally:
            if acquired:
                try:
                    if not c.scalar(text('SELECT pg_advisory_unlock(:key)'), {'key':LOCK_ID}):
                        c.invalidate()
                except SQLAlchemyError:
                    c.invalidate()
