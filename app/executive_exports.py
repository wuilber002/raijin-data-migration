"""Small durable executive CSV jobs, consuming only the shared published point.

No scheduler, PAR, cloud calls, inventory SQL, bootstrap or second consolidator.
Bodies live in PostgreSQL/SQLite with explicit byte, row, queue and history caps.
Each writer holds the singleton only for one bounded transaction. Generation is
atomic: a failed attempt cannot replace a previously valid artifact.
"""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re
import uuid

from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, Index, Integer,
    LargeBinary, MetaData, String, Table, UniqueConstraint, exists, func, inspect, or_, select, text, update)
from sqlalchemy.exc import DBAPIError

from app import executive_summary_csv as csv
from app import executive_copy_estimate as estimates
from app import executive_export_policy as policy

MAX_BODY = 8*1024**2
MAX_POINT = 16*1024**2
MAX_SOURCES = 5000
MAX_TOTAL_BYTES = 64*1024**2
MAX_JOBS = 128
MAX_ACTIVE = 32
# Multi-million-object preparation can legitimately exceed the pilot's6h cap.
MAX_ATTEMPTS = 10080
RETENTION = timedelta(days=7)
ACTIVE = ('QUEUED', 'WAITING')
metadata = MetaData()
control = Table('executive_export_control', metadata,
    Column('id', Integer, primary_key=True),
    Column('artifact_bytes', BigInteger, nullable=False, server_default='0'),
    CheckConstraint('artifact_bytes>=0 AND artifact_bytes<=67108864', name='ck_executive_export_quota'))
jobs = Table('executive_export_jobs', metadata,
    Column('id', String(32), primary_key=True),
    Column('project_id', BigInteger, nullable=False),
    Column('owner_id', BigInteger, nullable=False),
    Column('request_key', String(32), nullable=False),
    Column('state', String(16), nullable=False),
    Column('requested_at', DateTime(timezone=True), nullable=False),
    Column('updated_at', DateTime(timezone=True), nullable=False),
    Column('available_at', DateTime(timezone=True), nullable=False),
    Column('expires_at', DateTime(timezone=True), nullable=False),
    Column('attempts', Integer, nullable=False),
    Column('error_code', String(80)),
    Column('artifact_id', String(32)),
    UniqueConstraint('owner_id', 'request_key', name='uq_executive_export_request'),
    Index('ix_executive_export_due', 'state', 'available_at', 'id'),
    Index('ix_executive_export_project', 'project_id', 'requested_at', 'id'))
artifacts = Table('executive_export_artifacts', metadata,
    Column('id', String(32), primary_key=True),
    Column('project_id', BigInteger, nullable=False),
    Column('generation', String(32), nullable=False),
    Column('data_version', BigInteger, nullable=False),
    Column('computed_at', String(40), nullable=False),
    Column('created_at', DateTime(timezone=True), nullable=False),
    Column('expires_at', DateTime(timezone=True), nullable=False),
    Column('filename', String(255), nullable=False),
    Column('rows', Integer, nullable=False),
    Column('size_bytes', Integer, nullable=False),
    Column('sha256', String(64), nullable=False),
    Column('body', LargeBinary, nullable=False),
    CheckConstraint('size_bytes>=0 AND size_bytes<=8388608 AND length(body)=size_bytes', name='ck_executive_csv_body'),
    Index('ix_executive_csv_project', 'project_id', 'created_at', 'id'),
    Index('ix_executive_csv_expiry', 'expires_at', 'id'))


class Unavailable(ValueError):
    pass


def now():
    return datetime.now(timezone.utc)


def utc(value):
    return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc)


def identity(value):
    return type(value) is str and re.fullmatch('[0-9a-f]{32}', value) is not None


def register_tables(target):
    for table in metadata.sorted_tables:
        table.to_metadata(target)


def install(connection):
    # Explicit migration only, never called by requests/worker/import/startup GET.
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)
    connection.execute(text('INSERT INTO executive_export_control (id,artifact_bytes) VALUES (1,0) ON CONFLICT (id) DO NOTHING'))


def preflight(connection, *, mandatory=False):
    """Catalog-only: lost/incompatible receipted tables are never recreated."""
    catalog = inspect(connection)
    present = {table.name for table in metadata.tables.values() if catalog.has_table(table.name)}
    if not present and not mandatory:
        return False
    if present != set(metadata.tables):
        raise ValueError('Executive export schema is absent or partial')
    for table in metadata.tables.values():
        columns = {c['name']:c for c in catalog.get_columns(table.name)}
        if set(columns) != set(table.c.keys()):
            raise ValueError('Executive export fields are incompatible')
        if catalog.get_pk_constraint(table.name)['constrained_columns'] != [c.name for c in table.primary_key]:
            raise ValueError('Executive export identity is incompatible')
        for expected in table.c:
            actual = columns[expected.name]
            compatible = isinstance(actual['type'], type(expected.type))
            if isinstance(expected.type, BigInteger) and connection.dialect.name == 'sqlite':
                compatible = isinstance(actual['type'], Integer)
            if isinstance(expected.type, String):
                compatible = compatible and actual['type'].length == expected.type.length
            if isinstance(expected.type, DateTime) and connection.dialect.name == 'postgresql':
                compatible = compatible and actual['type'].timezone
            if not compatible or actual['nullable'] != expected.nullable:
                raise ValueError('Executive export field policy is incompatible')
        indices = {i['name']:i for i in catalog.get_indexes(table.name)}
        for expected in table.indexes:
            actual = indices.get(expected.name)
            if not actual or actual['column_names'] != [c.name for c in expected.columns] or actual.get('unique'):
                raise ValueError('Executive export index is incompatible')
            if any(actual.get('dialect_options', {}).get(k) is not None for k in ('sqlite_where','postgresql_where')):
                raise ValueError('Executive export partial index is incompatible')
        expected_unique = {tuple(c.name for c in constraint.columns) for constraint in table.constraints if isinstance(constraint, UniqueConstraint)}
        if {tuple(c['column_names']) for c in catalog.get_unique_constraints(table.name)} != expected_unique:
            raise ValueError('Executive export uniqueness is incompatible')
        def normalized(sql):
            sql = re.sub(r'::(?:bigint|integer)', '', sql.lower())
            return re.sub(r'[\s()]', '', sql)
        expected_checks = {c.name:normalized(str(c.sqltext)) for c in table.constraints if isinstance(c, CheckConstraint)}
        actual_checks = {c['name']:normalized(c['sqltext']) for c in catalog.get_check_constraints(table.name)}
        if actual_checks != expected_checks or catalog.get_foreign_keys(table.name):
            raise ValueError('Executive export limits are incompatible')
    return True


@contextmanager
def transaction(engine, *, readonly=False, coherent=False):
    if coherent and engine.dialect.name == 'postgresql':
        engine = engine.execution_options(isolation_level='REPEATABLE READ')
    with engine.begin() as connection:
        if connection.dialect.name == 'postgresql':
            if readonly:
                connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            connection.exec_driver_sql("SET LOCAL lock_timeout='250ms'")
            connection.exec_driver_sql("SET LOCAL statement_timeout='2000ms'")
        elif not readonly and not connection.connection.driver_connection.in_transaction:
            connection.exec_driver_sql('BEGIN IMMEDIATE')
        yield connection


def lock(connection):
    row = connection.execute(select(control).where(control.c.id == 1).with_for_update()).mappings().first()
    if row is None:
        raise Unavailable('EXECUTIVE_EXPORT_NOT_INSTALLED')
    return row


def _cleanup(connection, at):
    # All writers serialize on control; this caps the complete catalog and GC.
    later = artifacts.alias('later_executive_artifact')
    has_newer = exists(select(later.c.id).where(later.c.project_id == artifacts.c.project_id,
        or_(later.c.created_at > artifacts.c.created_at,
            (later.c.created_at == artifacts.c.created_at) & (later.c.id > artifacts.c.id))))
    latest = select(artifacts.c.id).where(~has_newer)
    newer_job = jobs.alias('newer_executive_receipt')
    superseded_receipt = exists(select(newer_job.c.id).where(
        newer_job.c.owner_id == jobs.c.owner_id, newer_job.c.project_id == jobs.c.project_id,
        newer_job.c.state == 'READY',
        or_(newer_job.c.requested_at > jobs.c.requested_at,
            (newer_job.c.requested_at == jobs.c.requested_at) & (newer_job.c.id > jobs.c.id))))
    # Keep the last valid body AND its owning receipt even past the ordinary
    # history window. Quotas remain finite; failures cannot erase the last CSV.
    connection.execute(jobs.delete().where(jobs.c.expires_at <= at,
        or_(jobs.c.artifact_id.is_(None), ~jobs.c.artifact_id.in_(latest), superseded_receipt)))
    expired = list(connection.execute(select(artifacts.c.id, artifacts.c.size_bytes).where(
        artifacts.c.expires_at <= at, has_newer).limit(MAX_JOBS)))
    if expired:
        connection.execute(jobs.update().where(jobs.c.artifact_id.in_([r.id for r in expired])).values(
            state='EXPIRED', error_code='EXECUTIVE_CSV_EXPIRED'))
        connection.execute(artifacts.delete().where(artifacts.c.id.in_([r.id for r in expired])))
        connection.execute(control.update().where(control.c.id == 1).values(
            artifact_bytes=control.c.artifact_bytes-sum(r.size_bytes for r in expired)))


def enqueue(connection, project_id, owner_id, request_key):
    if type(project_id) is not int or project_id <= 0 or type(owner_id) is not int or owner_id < 0 or not identity(request_key):
        raise Unavailable('EXECUTIVE_EXPORT_REQUEST_INVALID')
    lock(connection)
    existing = connection.execute(select(jobs).where(jobs.c.owner_id == owner_id,
        jobs.c.request_key == request_key)).mappings().first()
    if existing:
        if existing['project_id'] != project_id:
            raise Unavailable('EXECUTIVE_EXPORT_REQUEST_CONFLICT')
        return dict(existing)
    at = now()
    _cleanup(connection, at)
    cached = reusable(connection, project_id, at)
    total = connection.scalar(select(func.count()).select_from(jobs))
    active = connection.scalar(select(func.count()).select_from(jobs).where(jobs.c.state.in_(ACTIVE)))
    if total >= MAX_JOBS or cached is None and active >= MAX_ACTIVE:
        raise Unavailable('EXECUTIVE_EXPORT_QUEUE_FULL')
    values = dict(id=uuid.uuid4().hex, project_id=project_id, owner_id=owner_id,
        request_key=request_key, state='QUEUED', requested_at=at, updated_at=at,
        available_at=at, expires_at=at+RETENTION, attempts=0, error_code=None, artifact_id=None)
    connection.execute(jobs.insert().values(**values))
    # Cache hits read metadata only, never snapshots or inventories from HTTP.
    if cached:
        values.update(state='READY', artifact_id=cached['id'])
        connection.execute(jobs.update().where(jobs.c.id == values['id']).values(
            state='READY', artifact_id=cached['id']))
    return values


def reusable(connection, project_id, at):
    minutes = policy.get(connection)['minimum_age_minutes']
    return connection.execute(select(artifacts.c.id, artifacts.c.created_at).where(
        artifacts.c.project_id == project_id, artifacts.c.created_at <= at,
        # Older files remain downloadable but do not satisfy new requests.
        func.substr(artifacts.c.body, 1, len(csv.HEADER_BYTES)) == csv.HEADER_BYTES,
        artifacts.c.created_at > at-timedelta(minutes=minutes)).order_by(
        artifacts.c.created_at.desc(), artifacts.c.id.desc()).limit(1)).mappings().first()


def get(connection, job_id, owner_id):
    if not identity(job_id):
        raise Unavailable('EXECUTIVE_EXPORT_NOT_FOUND')
    row = connection.execute(select(jobs).where(jobs.c.id == job_id, jobs.c.owner_id == owner_id)).mappings().first()
    if row is None:
        raise Unavailable('EXECUTIVE_EXPORT_NOT_FOUND')
    return dict(row)


def describe(connection, row):
    values = {name: row[name] for name in ('id', 'project_id', 'state', 'requested_at', 'updated_at', 'expires_at', 'error_code')}
    latest_id = connection.scalar(select(artifacts.c.id).where(artifacts.c.project_id == row['project_id'])
        .order_by(artifacts.c.created_at.desc(), artifacts.c.id.desc()).limit(1)) if row['artifact_id'] else None
    retained = row['artifact_id'] is not None and row['artifact_id'] == latest_id
    if utc(row['expires_at']) <= now() and not retained:
        values.update(state='EXPIRED', error_code='EXECUTIVE_CSV_EXPIRED')
    if retained:
        values['expires_at'] = None
    values.update(size_bytes=None, rows=None, data_version=None, data_generation=None, data_as_of=None,
        generated_at=None, reuse_until=None, reused=False, download_url=None, csv_version=None)
    if row['artifact_id'] and values['state'] == 'READY':
        artifact = connection.execute(select(*[c for c in artifacts.c if c.name != 'body'],
            func.substr(artifacts.c.body, 1, len(csv.HEADER_BYTES)).label('header')).where(
            artifacts.c.id == row['artifact_id'], or_(artifacts.c.expires_at > now(), artifacts.c.id == latest_id))).mappings().first()
        if artifact:
            values.update(size_bytes=artifact['size_bytes'], rows=artifact['rows'], data_version=str(artifact['data_version']),
                csv_version=(csv.CSV_VERSION if bytes(artifact['header']) == csv.HEADER_BYTES else
                             2 if bytes(artifact['header']).startswith(csv.V2_HEADER_BYTES) else 1),
                data_generation=artifact['generation'], data_as_of=artifact['computed_at'],
                generated_at=artifact['created_at'],
                reuse_until=utc(artifact['created_at'])+timedelta(minutes=policy.get(connection)['minimum_age_minutes']),
                reused=utc(artifact['created_at']) < utc(row['requested_at']),
                download_url=f"/api/executive-exports/{row['id']}/download")
        else:
            values.update(state='EXPIRED', error_code='EXECUTIVE_CSV_EXPIRED')
    return values


def cancel(connection, job_id, owner_id):
    lock(connection)
    row = get(connection, job_id, owner_id)
    if row['state'] in ACTIVE:
        connection.execute(jobs.update().where(jobs.c.id == job_id).values(state='CANCELLED', updated_at=now()))
    return get(connection, job_id, owner_id)


def due(connection):
    return connection.scalar(select(jobs.c.id).where(jobs.c.state.in_(ACTIVE),
        jobs.c.available_at <= now()).order_by(jobs.c.available_at, jobs.c.id).limit(1)) is not None


def _filename(name):
    # No project name ever becomes a path; download names are bounded ASCII.
    name = re.sub('[^A-Za-z0-9._-]+', '-', name).strip('.-')[:180] or 'project'
    return name+'-report.csv'


def _advance(connection):
    from app import console_read_models as producer
    lock(connection)
    at = now()
    _cleanup(connection, at)
    row = connection.execute(select(jobs).where(jobs.c.state.in_(ACTIVE),
        jobs.c.available_at <= at).order_by(jobs.c.available_at, jobs.c.id).limit(1)).mappings().first()
    if row is None:
        return False
    result = dict(updated_at=at, attempts=row['attempts']+1)
    try:
        cached = reusable(connection, row['project_id'], at)
        if cached:
            connection.execute(jobs.update().where(jobs.c.id == row['id']).values(**result,
                state='READY', artifact_id=cached['id'], error_code=None))
            return True
        # No unrelated reader flags are promoted. Contract checks still apply.
        if (not policy.get(connection)['automatic_summaries']
                and not producer.route_enabled(connection, 'executive', row['project_id'])):
            raise Unavailable('EXECUTIVE_MODEL_NOT_PROMOTED')
        point = producer.published_payload(connection, 'executive', row['project_id'], max_bytes=MAX_POINT,
            require_current_at=utc(row['requested_at']), isolate_sources=True)
        if point.get('project_id') != row['project_id']:
            raise Unavailable('EXECUTIVE_SNAPSHOT_INVALID')
        if type(point.get('source_count')) is not int or point['source_count'] > MAX_SOURCES:
            raise Unavailable('EXECUTIVE_EXPORT_SOURCE_LIMIT')
        artifact = csv.render(point, copy_points=estimates.read_published_sources(
            connection, row['project_id'], point))
        if len(artifact.body) > MAX_BODY:
            raise Unavailable('EXECUTIVE_EXPORT_SIZE_LIMIT')
        used = connection.scalar(select(control.c.artifact_bytes).where(control.c.id == 1))
        previous = list(connection.execute(select(artifacts.c.id, artifacts.c.size_bytes).where(
            artifacts.c.project_id == row['project_id']).limit(MAX_JOBS)))
        released = sum(item.size_bytes for item in previous)
        if used-released+len(artifact.body) > MAX_TOTAL_BYTES:
            raise Unavailable('EXECUTIVE_EXPORT_STORAGE_FULL')
        artifact_id = uuid.uuid4().hex
        connection.execute(artifacts.insert().values(id=artifact_id, project_id=row['project_id'],
            generation=artifact.generation, data_version=artifact.version, computed_at=artifact.computed_at,
            created_at=at, expires_at=at+RETENTION, filename=_filename(artifact.project_name), rows=artifact.rows,
            size_bytes=len(artifact.body), sha256=artifact.sha256, body=artifact.body))
        connection.execute(control.update().where(control.c.id == 1).values(
            artifact_bytes=control.c.artifact_bytes-released+len(artifact.body)))
        if previous:
            old_ids = [item.id for item in previous]
            connection.execute(jobs.update().where(jobs.c.artifact_id.in_(old_ids)).values(
                state='EXPIRED', artifact_id=None, error_code='EXECUTIVE_CSV_REPLACED', updated_at=at))
            connection.execute(artifacts.delete().where(artifacts.c.id.in_(old_ids)))
        result.update(state='READY', artifact_id=artifact_id, error_code=None)
        _cleanup(connection, at)
    except (producer.ProjectionUnavailable, csv.Unavailable, Unavailable, RecursionError) as error:
        code = str(error)
        if not re.fullmatch('EXECUTIVE_[A-Z_]{1,65}', code):
            code = 'EXECUTIVE_SNAPSHOT_NOT_AVAILABLE'
        terminal = code in {'EXECUTIVE_EXPORT_SOURCE_LIMIT', 'EXECUTIVE_EXPORT_SIZE_LIMIT', 'EXECUTIVE_SNAPSHOT_INVALID'}
        terminal = terminal or result['attempts'] >= MAX_ATTEMPTS
        result.update(state='FAILED' if terminal else 'WAITING', error_code=code,
            available_at=at+timedelta(seconds=min(60, 5*result['attempts'])))
    connection.execute(jobs.update().where(jobs.c.id == row['id']).values(**result))
    return True


def advance(engine):
    """One small consumer turn in the existing controller's consolidator lane."""
    from app import maintenance
    with transaction(engine, readonly=True) as connection:
        if not due(connection):
            return False
    token = maintenance.admit(engine, 'console-consolidator')
    if token is None:
        return False
    try:
        with transaction(engine, coherent=True) as connection:
            return _advance(connection)
    except DBAPIError:
        # Transaction rollback preserves the queue and previous valid artifacts.
        # Normal controller polling retries; never persist SQL/binds/provider URLs.
        return False
    finally:
        maintenance.finish(engine, token, 'console-consolidator')


def download(connection, job_id, owner_id):
    row = get(connection, job_id, owner_id)
    if describe(connection, row)['download_url'] is None:
        raise Unavailable('EXECUTIVE_EXPORT_NOT_READY')
    artifact = connection.execute(select(artifacts.c.filename, artifacts.c.size_bytes, artifacts.c.sha256,
        func.substr(artifacts.c.body, 1, MAX_BODY+1).label('body')).where(
        artifacts.c.id == row['artifact_id'])).mappings().one()
    body = bytes(artifact['body'])
    if len(body) > MAX_BODY or len(body) != artifact['size_bytes'] or hashlib.sha256(body).hexdigest() != artifact['sha256']:
        raise Unavailable('EXECUTIVE_EXPORT_ARTIFACT_INVALID')
    return artifact['filename'], body
