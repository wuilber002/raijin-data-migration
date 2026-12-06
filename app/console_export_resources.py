"""Explicit export admission and fair work directory, not HTTP authorization.

One locked singleton serializes quota mutations. Owner counters and one
reservation per job avoid aggregating the growing jobs table on requests.
Reservations include READY/failed/cancelled data UNTIL physical retirement.
There is intentionally no accounting-only release operation.
"""
from dataclasses import asdict, dataclass, fields
from datetime import timedelta
import hashlib
import json
import re

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer,
    MetaData, String, Table, func, select, update)

from app import console_export_jobs as jobs

VERSION = 1
metadata = MetaData()
control = Table('console_export_resource_control', metadata,
    Column('id', Integer, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('tenant_id', String(64), nullable=False), Column('enabled', Boolean, nullable=False),
    Column('revision', BigInteger, nullable=False), Column('binding', String(64), nullable=False),
    Column('policy_json', String(4096), nullable=False), Column('policy_sha256', String(64), nullable=False),
    Column('reserved_jobs', BigInteger, nullable=False), Column('output_bytes', BigInteger, nullable=False),
    Column('input_bytes', BigInteger, nullable=False), Column('updated_at', DateTime(timezone=True), nullable=False))
owners = Table('console_export_resource_owners', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('owner_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False), Column('reserved_jobs', BigInteger, nullable=False),
    Column('output_bytes', BigInteger, nullable=False), Column('input_bytes', BigInteger, nullable=False))
reservations = Table('console_export_reservations', metadata,
    Column('job_id', String(32), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('tenant_id', String(64), nullable=False), Column('owner_id', BigInteger, nullable=False),
    Column('output_bytes', BigInteger, nullable=False), Column('input_bytes', BigInteger, nullable=False),
    Column('state', String(16), nullable=False), Column('next_at', DateTime(timezone=True), nullable=False),
    Column('last_served_revision', BigInteger, nullable=False),
    Column('last_served_at', DateTime(timezone=True), nullable=False), Column('wait_code', String(64)),
    Index('ix_console_export_reservation_due', 'tenant_id', 'protocol', 'state', 'next_at', 'last_served_revision', 'job_id'))


@dataclass(frozen=True)
class Policy:
    global_jobs: int = 16
    owner_jobs: int = 4
    global_output_bytes: int = 16*1024**3
    owner_output_bytes: int = 8*1024**3
    global_input_bytes: int = 4*1024**3
    owner_input_bytes: int = 1024**3
    min_free_bytes: int = 1024**3
    retry_seconds: int = 5
    max_retention_seconds: int = 7*86400

    def __post_init__(self):
        if (any(not jobs._int(value, 1) for value in asdict(self).values())
                or self.owner_jobs > self.global_jobs or self.owner_output_bytes > self.global_output_bytes
                or self.owner_input_bytes > self.global_input_bytes or self.retry_seconds > 300
                or self.max_retention_seconds > 2**31-1):
            raise jobs.Unavailable('EXPORT_POLICY_INVALID')


def _policy(raw, digest):
    if type(raw) is not str or len(raw) > 4096 or not jobs._hex(digest, 64) or hashlib.sha256(raw.encode()).hexdigest() != digest:
        raise jobs.Unavailable('EXPORT_POLICY_INCOMPATIBLE')
    try:
        value = json.loads(raw)
        if type(value) is not dict or set(value) != {field.name for field in fields(Policy)}:
            raise ValueError()
        policy = Policy(**value)
        if jobs._json(asdict(policy), 4096) != raw:
            raise ValueError()
        return policy
    except (TypeError, ValueError):
        raise jobs.Unavailable('EXPORT_POLICY_INCOMPATIBLE') from None


def _counters(row):
    return all(jobs._int(row[key]) for key in ('reserved_jobs', 'output_bytes', 'input_bytes'))


def state(connection, *, locked=False):
    query = select(*jobs._columns(control)).where(control.c.id == 1)
    row = connection.execute(query.with_for_update() if locked else query).mappings().first()
    if row is None:
        return None
    if (row['protocol'] != VERSION or type(row['protocol']) is not int or not jobs._tenant(row['tenant_id'])
            or type(row['enabled']) is not bool or not jobs._int(row['revision'], 1, 2**63-2)
            or not jobs._hex(row['binding'], 64) or not _counters(row)):
        raise jobs.Unavailable('EXPORT_RESOURCE_CONTROL_INCOMPATIBLE')
    return dict(row, policy=_policy(row['policy_json'], row['policy_sha256']))


@jobs._atomic
def configure(connection, *, tenant, binding, enabled, policy):
    """Admitted administrator only; never called by migration/startup/GET."""
    if not jobs._tenant(tenant) or not jobs._hex(binding, 64) or type(enabled) is not bool or not isinstance(policy, Policy):
        raise jobs.Unavailable('EXPORT_RESOURCE_CONFIGURATION_INVALID')
    # Serialize even first use; ON CONFLICT alone cannot protect configuration
    # supplied concurrently by two administrative processes.
    if connection.dialect.name == 'postgresql':
        connection.exec_driver_sql('SELECT pg_advisory_xact_lock(818001697)')
    row = state(connection, locked=True)
    raw = jobs._json(asdict(policy), 4096)
    values = dict(protocol=VERSION, tenant_id=tenant, binding=binding, enabled=enabled,
        policy_json=raw, policy_sha256=hashlib.sha256(raw.encode()).hexdigest(), updated_at=jobs.now())
    if row is None:
        connection.execute(control.insert().values(id=1, revision=1, reserved_jobs=0, output_bytes=0, input_bytes=0, **values))
    else:
        if row['tenant_id'] != tenant or row['binding'] != binding and row['reserved_jobs']:
            raise jobs.Unavailable('EXPORT_RESOURCE_BINDING_IN_USE')
        connection.execute(update(control).where(control.c.id == 1).values(**values, revision=row['revision']+1))
    return state(connection)


def _owner(connection, tenant, owner):
    row = connection.execute(select(*jobs._columns(owners)).where(owners.c.tenant_id == tenant, owners.c.owner_id == owner)).mappings().first()
    if row is not None and (row['protocol'] != VERSION or type(row['protocol']) is not int or not _counters(row)):
        raise jobs.Unavailable('EXPORT_RESOURCE_OWNER_INCOMPATIBLE')
    return dict(row) if row is not None else dict(tenant_id=tenant, owner_id=owner, protocol=VERSION,
        reserved_jobs=0, output_bytes=0, input_bytes=0)


def reservation(connection, identity):
    if not jobs._hex(identity):
        raise jobs.Unavailable('EXPORT_JOB_ID_INVALID')
    row = connection.execute(select(*jobs._columns(reservations)).where(reservations.c.job_id == identity)).mappings().first()
    if row is None:
        return None
    if (row['protocol'] != VERSION or type(row['protocol']) is not int or not jobs._tenant(row['tenant_id'])
            or not jobs._int(row['owner_id']) or not jobs._int(row['output_bytes'], 1)
            or not jobs._int(row['input_bytes'], 1) or not jobs._int(row['last_served_revision'])
            or row['state'] not in {'LIVE', 'RETIRING', 'RELEASED'}
            or row['wait_code'] is not None and (type(row['wait_code']) is not str
                or re.fullmatch('[A-Z][A-Z0-9_]{0,63}', row['wait_code']) is None)):
        raise jobs.Unavailable('EXPORT_RESERVATION_INCOMPATIBLE')
    return dict(row)


@jobs._atomic
def request(connection, *, binding, owner, kind, scope, request_key, byte_limit, input_limit, retention_seconds):
    """Bounded admission; no filesystem, inventory, aggregate query or work."""
    if (not jobs._int(owner) or not jobs._scope(kind, scope) or not jobs._hex(request_key)
            or not jobs._int(byte_limit, 1) or not jobs._int(input_limit, 1)
            or not jobs._int(retention_seconds, 1, 2**31-1)):
        raise jobs.Unavailable('EXPORT_REQUEST_INVALID')
    row = state(connection, locked=True)
    if row is None or row['binding'] != binding:
        raise jobs.Unavailable('EXPORT_RESOURCES_UNCONFIGURED')
    identity = connection.scalar(select(jobs.jobs.c.job_id).where(jobs.jobs.c.tenant_id == row['tenant_id'],
        jobs.jobs.c.owner_id == owner, jobs.jobs.c.request_key == request_key))
    if identity is not None:
        previous = reservation(connection, identity)
        if (previous is None or (previous['tenant_id'], previous['owner_id'], previous['output_bytes'], previous['input_bytes'])
                != (row['tenant_id'], owner, byte_limit, input_limit)):
            raise jobs.Unavailable('EXPORT_REQUEST_CONFLICT')
        return jobs.request(connection, tenant=row['tenant_id'], owner=owner, kind=kind, scope=scope,
            request_key=request_key, byte_limit=byte_limit, retention_seconds=retention_seconds)
    if not row['enabled']:
        raise jobs.Unavailable('EXPORT_RESOURCES_DISABLED')
    policy = row['policy']
    if retention_seconds > policy.max_retention_seconds:
        raise jobs.Unavailable('EXPORT_RETENTION_ADMISSION_EXCEEDED')
    account = _owner(connection, row['tenant_id'], owner)
    if any(account[key] > row[key] for key in ('reserved_jobs', 'output_bytes', 'input_bytes')):
        raise jobs.Unavailable('EXPORT_RESOURCE_ACCOUNTING_INCOMPATIBLE')
    for value, maximum in ((row['reserved_jobs']+1, policy.global_jobs), (account['reserved_jobs']+1, policy.owner_jobs),
            (row['output_bytes']+byte_limit, policy.global_output_bytes), (account['output_bytes']+byte_limit, policy.owner_output_bytes),
            (row['input_bytes']+input_limit, policy.global_input_bytes), (account['input_bytes']+input_limit, policy.owner_input_bytes)):
        if value > maximum:
            raise jobs.Unavailable('EXPORT_AGGREGATE_QUOTA_EXCEEDED')
    created = jobs.request(connection, tenant=row['tenant_id'], owner=owner, kind=kind, scope=scope,
        request_key=request_key, byte_limit=byte_limit, retention_seconds=retention_seconds)
    at = jobs.now()
    connection.execute(reservations.insert().values(job_id=created['job_id'], protocol=VERSION,
        tenant_id=row['tenant_id'], owner_id=owner, output_bytes=byte_limit, input_bytes=input_limit,
        state='LIVE', next_at=at, last_served_at=at, last_served_revision=0))
    connection.execute(update(control).where(control.c.id == 1).values(reserved_jobs=row['reserved_jobs']+1,
        output_bytes=row['output_bytes']+byte_limit, input_bytes=row['input_bytes']+input_limit,
        revision=row['revision']+1, updated_at=at))
    values = dict(account, reserved_jobs=account['reserved_jobs']+1,
        output_bytes=account['output_bytes']+byte_limit, input_bytes=account['input_bytes']+input_limit)
    from app import console_read_models as rm
    rm._upsert(connection, owners, values, ('tenant_id', 'owner_id'), ('reserved_jobs', 'output_bytes', 'input_bytes'))
    return created


def native_membership(connection, column, native):
    """Partition the existing fair directory; never enroll or adopt a job.

    Absence is the known historical Root-only deployment. Partial/future
    native journals must not fall through to a different producer or GC.
    """
    if native is None:
        return True
    if type(native) is not bool:
        raise jobs.Unavailable('EXPORT_DIRECTORY_MODE_INVALID')
    from app import console_export_pg_attempts as attempts
    present = attempts._present(connection)
    if not any(present):
        if attempts.required(connection):
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
        return not native
    if not all(present) or not attempts.ready(connection):
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
    enrolled = select(attempts.attempts.c.job_id).where(attempts.attempts.c.job_id == column).exists()
    return enrolled if native else ~enrolled


def next_job(connection, current, at, *, native=None):
    identity = connection.scalar(select(func.substr(reservations.c.job_id, 1, 33)).where(reservations.c.tenant_id == current['tenant_id'],
        reservations.c.protocol == VERSION, reservations.c.state == 'LIVE', reservations.c.next_at <= at,
        native_membership(connection, reservations.c.job_id, native)).order_by(reservations.c.next_at,
        reservations.c.last_served_revision, reservations.c.job_id).limit(1))
    if identity is not None and not jobs._hex(identity):
        raise jobs.Unavailable('EXPORT_DIRECTORY_INCOMPATIBLE')
    return identity


def served(connection, identity, *, next_at, wait_code=None, retiring=False):
    previous = reservation(connection, identity)
    owner = state(connection, locked=True)
    if previous is None or owner is None or previous['tenant_id'] != owner['tenant_id']:
        raise jobs.Unavailable('EXPORT_RESERVATION_MISSING')
    if wait_code is not None and re.fullmatch('[A-Z][A-Z0-9_]{0,63}', wait_code) is None:
        raise jobs.Unavailable('EXPORT_WAIT_CODE_INVALID')
    connection.execute(update(reservations).where(reservations.c.job_id == identity).values(
        next_at=next_at, last_served_at=jobs.now(), last_served_revision=owner['revision']+1,
        wait_code=wait_code, state='RETIRING' if retiring else 'LIVE'))
    connection.execute(update(control).where(control.c.id == 1).values(revision=owner['revision']+1, updated_at=jobs.now()))


@jobs._atomic
def cancel(connection, identity, *, owner):
    row = state(connection, locked=True)
    if row is None:
        return False
    changed = jobs.cancel(connection, identity, tenant=row['tenant_id'], owner=owner)
    if changed:
        served(connection, identity, next_at=jobs.now())
    return changed


@jobs._atomic
def expire(connection, identity):
    """Metadata fence only; never release accounting or remove an artifact."""
    owner = state(connection, locked=True)
    if owner is None:
        return False
    connection.execute(select(jobs.jobs.c.job_id).where(jobs.jobs.c.job_id == identity).with_for_update())
    row = jobs._get(connection, identity)
    allocation = reservation(connection, identity)
    if row is None or allocation is None or row['tenant_id'] != owner['tenant_id']:
        raise jobs.Unavailable('EXPORT_RESERVATION_MISSING')
    if jobs._time(row['expires_at']) > jobs.now():
        return False
    if row['revision'] >= 2**63-1:
        raise jobs.Unavailable('EXPORT_REVISION_EXHAUSTED')
    connection.execute(update(jobs.jobs).where(jobs.jobs.c.job_id == identity).values(state='EXPIRED',
        revision=row['revision']+1, lease_token=None, lease_until=None, updated_at=max(jobs.now(), jobs._time(row['updated_at']))))
    served(connection, identity, next_at=jobs.now(), retiring=True)
    return True
