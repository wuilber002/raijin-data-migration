"""Durable primitives for isolated permission probes.

Callers own transactions and must enforce the maintenance barrier at
admission and claim time. No provider operation is performed here.
"""
from datetime import datetime, timedelta, timezone
import hashlib
import json
import uuid

from sqlalchemy import Column, DateTime, Index, Integer, MetaData, String, Table, Text, inspect, insert, select, update
from sqlalchemy.exc import IntegrityError

metadata = MetaData()
jobs = Table('aws_permission_probe_jobs', metadata,
    Column('id', String(32), primary_key=True),
    Column('project_id', Integer, nullable=False, index=True),
    Column('source_id', Integer, nullable=False),
    Column('scope', String(16), nullable=False),
    Column('permission', String(80), nullable=False),
    Column('prefix', Text, nullable=True),
    Column('context_fingerprint', String(64), nullable=False),
    # NULL on completion releases the unique reservation for a later retry.
    Column('active_key', String(64), nullable=True, unique=True),
    Column('state', String(16), nullable=False),
    Column('version', Integer, nullable=False),
    Column('created_at', DateTime(timezone=True), nullable=False),
    Column('updated_at', DateTime(timezone=True), nullable=False),
    Column('lease_owner', String(32), nullable=True),
    Column('lease_until', DateTime(timezone=True), nullable=True),
    Column('result_json', Text, nullable=True))
Index('ix_aws_permission_probe_jobs_work', jobs.c.state, jobs.c.lease_until, jobs.c.created_at)
Index('ix_aws_permission_probe_jobs_context', jobs.c.project_id, jobs.c.context_fingerprint, jobs.c.updated_at)
batches = Table('aws_permission_probe_batches', metadata,
    Column('id', String(32), primary_key=True),
    Column('project_id', Integer, nullable=False, index=True),
    Column('created_at', DateTime(timezone=True), nullable=False))
batch_items = Table('aws_permission_probe_batch_items', metadata,
    Column('batch_id', String(32), primary_key=True),
    Column('position', Integer, primary_key=True),
    Column('job_id', String(32), nullable=False))


def install(connection):
    metadata.create_all(connection)


def preflight(connection, *, mandatory=False):
    catalog = inspect(connection)
    present = [catalog.has_table(table.name) for table in (jobs, batches, batch_items)]
    if not any(present):
        if mandatory:
            raise ValueError('Permission probe job schema missing')
        return False
    if not all(present):
        raise ValueError('Permission probe batch schema incomplete')
    actual = {item['name']: item for item in catalog.get_columns(jobs.name)}
    if set(actual) != set(jobs.c.keys()):
        raise ValueError('Permission probe job schema incompatible')
    for column in jobs.c:
        current = actual[column.name]
        if not isinstance(current['type'], type(column.type)) or current['nullable'] != column.nullable:
            raise ValueError('Permission probe job column incompatible')
        if isinstance(column.type, String) and current['type'].length != column.type.length:
            raise ValueError('Permission probe job column length incompatible')
    if catalog.get_pk_constraint(jobs.name).get('constrained_columns') != ['id']:
        raise ValueError('Permission probe job primary key incompatible')
    if not any(item.get('column_names') == ['active_key'] for item in catalog.get_unique_constraints(jobs.name)):
        raise ValueError('Permission probe job reservation constraint missing')
    for table, primary in ((batches, ['id']), (batch_items, ['batch_id', 'position'])):
        columns = {item['name']: item for item in catalog.get_columns(table.name)}
        if set(columns) != set(table.c.keys()) or catalog.get_pk_constraint(table.name).get('constrained_columns') != primary:
            raise ValueError('Permission probe batch schema incompatible')
        for column in table.c:
            current = columns[column.name]
            if not isinstance(current['type'], type(column.type)) or current['nullable'] != column.nullable:
                raise ValueError('Permission probe batch column incompatible')
            if isinstance(column.type, String) and current['type'].length != column.type.length:
                raise ValueError('Permission probe batch column length incompatible')
    return True


def create_batch(connection, *, project_id, specs, now=None):
    """Atomically group a bounded set of independent, deduplicated probes."""
    if not specs or len(specs) > 1024:
        raise ValueError('Invalid batch size')
    now = now or datetime.now(timezone.utc)
    batch_id = uuid.uuid4().hex
    connection.execute(insert(batches).values(id=batch_id, project_id=project_id, created_at=now))
    ids = []
    for position, spec in enumerate(specs):
        row, _ = enqueue(connection, project_id=project_id, now=now, **spec)
        connection.execute(insert(batch_items).values(batch_id=batch_id, position=position, job_id=row['id']))
        ids.append(row['id'])
    return batch_id, ids


def active_key(project_id, source_id, permission, prefix, context_fingerprint, scope='SOURCE'):
    payload = [project_id, source_id, scope, permission, prefix, context_fingerprint]
    return hashlib.sha256(json.dumps(payload, ensure_ascii=True, separators=(',', ':')).encode()).hexdigest()


def enqueue(connection, *, project_id, source_id, permission, prefix, context_fingerprint, scope='SOURCE', now=None):
    """Reserve a unique active check. Concurrent callers must retry on unique conflict."""
    from app.aws_permission_probes import SOURCE_PROBES, CONNECTION_PROBES
    catalog = {'SOURCE': SOURCE_PROBES, 'CONNECTION': CONNECTION_PROBES}.get(scope, {})
    if permission not in catalog or not isinstance(context_fingerprint, str) or len(context_fingerprint) != 64:
        raise ValueError('Invalid probe or context')
    if prefix is not None and (not isinstance(prefix, str) or len(prefix) > 1024):
        raise ValueError('Invalid prefix')
    now = now or datetime.now(timezone.utc)
    key = active_key(project_id, source_id, permission, prefix, context_fingerprint, scope)
    existing = connection.execute(select(jobs).where(jobs.c.active_key == key)).mappings().first()
    if existing:
        return dict(existing), True
    row = dict(id=uuid.uuid4().hex, project_id=project_id, source_id=source_id, scope=scope,
               permission=permission, prefix=prefix, context_fingerprint=context_fingerprint,
               active_key=key, state='QUEUED', version=1, created_at=now, updated_at=now)
    try:
        with connection.begin_nested():
            connection.execute(insert(jobs).values(**row))
    except IntegrityError:
        existing = connection.execute(select(jobs).where(jobs.c.active_key == key)).mappings().first()
        if existing is None:
            raise
        return dict(existing), True
    return row, False


def claim(connection, job_id, owner, *, now=None, lease_seconds=120):
    """Claim queued/expired work atomically; a stale owner cannot finish it."""
    if not isinstance(owner, str) or not 1 <= len(owner) <= 32 or not 1 <= lease_seconds <= 900:
        raise ValueError('Invalid lease')
    now = now or datetime.now(timezone.utc)
    eligible = (jobs.c.state == 'QUEUED') | ((jobs.c.state == 'RUNNING') & (jobs.c.lease_until < now))
    result = connection.execute(update(jobs).where(jobs.c.id == job_id, eligible).values(
        state='RUNNING', version=jobs.c.version + 1, lease_owner=owner,
        lease_until=now + timedelta(seconds=lease_seconds), updated_at=now))
    return result.rowcount == 1


def finish(connection, job_id, owner, result, *, now=None):
    now = now or datetime.now(timezone.utc)
    encoded = json.dumps(result, ensure_ascii=True, separators=(',', ':'), default=str)
    if len(encoded) > 16384:
        raise ValueError('Probe result too large')
    changed = connection.execute(update(jobs).where(
        jobs.c.id == job_id, jobs.c.state == 'RUNNING', jobs.c.lease_owner == owner,
        jobs.c.lease_until >= now).values(state='COMPLETED', version=jobs.c.version + 1,
            active_key=None, lease_owner=None, lease_until=None, result_json=encoded, updated_at=now))
    return changed.rowcount == 1


def renew(connection, job_id, owner, *, now=None, lease_seconds=120):
    now = now or datetime.now(timezone.utc)
    if not 1 <= lease_seconds <= 900:
        raise ValueError('Invalid lease')
    changed = connection.execute(update(jobs).where(
        jobs.c.id == job_id, jobs.c.state == 'RUNNING', jobs.c.lease_owner == owner,
        jobs.c.lease_until >= now).values(lease_until=now + timedelta(seconds=lease_seconds)))
    return changed.rowcount == 1
