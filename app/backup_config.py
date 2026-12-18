"""Validated singleton configuration for OCI-backed PostgreSQL backups.

The namespace comes from the trusted OCI discovery callback, never the client.
This module intentionally does not perform host commands or schedule jobs.
"""
from __future__ import annotations

from datetime import datetime, timezone
import re

from sqlalchemy import (BigInteger, Boolean, CheckConstraint, Column, DateTime,
                        Index, Integer, MetaData, String, Table, insert, inspect, select, update)

from app.executive_cron import Invalid as InvalidCron, Schedule

metadata = MetaData()
configuration = Table(
    'postgres_backup_configuration', metadata,
    Column('id', Integer, primary_key=True),
    Column('revision', BigInteger, nullable=False),
    Column('namespace', String(256), nullable=False),
    Column('tenancy_id', String(255), nullable=False),
    Column('region', String(64), nullable=False),
    Column('bucket', String(256), nullable=False),
    Column('automatic_prefix', String(512), nullable=False),
    Column('update_prefix', String(512), nullable=False),
    Column('restore_prefix', String(512), nullable=False),
    Column('automatic_enabled', Boolean, nullable=False),
    Column('cron', String(160), nullable=False),
    Column('timezone', String(80), nullable=False),
    Column('next_due_at', DateTime(timezone=True)),
    Column('manual_request_id', String(32)),
    Column('manual_requested_at', DateTime(timezone=True)),
    Column('updated_at', DateTime(timezone=True), nullable=False),
    Column('updated_by', BigInteger, nullable=False),
    CheckConstraint('id = 1', name='ck_postgres_backup_configuration_singleton'),
    CheckConstraint('revision >= 1', name='ck_postgres_backup_configuration_revision'),
)
executions = Table(
    'postgres_backup_executions', metadata,
    Column('id', String(32), primary_key=True),
    Column('kind', String(16), nullable=False),
    Column('state', String(16), nullable=False),
    Column('configuration_revision', BigInteger, nullable=False),
    Column('scheduled_for', DateTime(timezone=True)),
    Column('request_id', String(32)),
    Column('started_at', DateTime(timezone=True), nullable=False),
    Column('finished_at', DateTime(timezone=True)),
    Column('object_name', String(1024)),
    Column('size_bytes', BigInteger),
    Column('sha256', String(64)),
    Column('crc32c', String(8)),
    Column('error_code', String(64)),
    Column('provider_code', String(80)),
    Column('provider_status', Integer),
    Column('provider_request_id', String(128)),
    CheckConstraint("kind IN ('daily', 'update', 'restore')", name='ck_postgres_backup_execution_kind'),
    CheckConstraint("state IN ('PREPARING', 'UPLOADING', 'VERIFYING', 'VERIFIED', 'SUCCEEDED', 'FAILED')",
                    name='ck_postgres_backup_execution_state'),
    Index('ix_postgres_backup_execution_request', 'request_id', unique=True),
    Index('ix_postgres_backup_execution_started', 'started_at'),
    Index('ix_postgres_backup_execution_kind_started', 'kind', 'started_at'),
)


class InvalidConfiguration(ValueError):
    pass


class ConfigurationConflict(ValueError):
    pass


def register_tables(target):
    for table in metadata.sorted_tables:
        table.to_metadata(target)


def preflight(connection, *, mandatory=False, crc_mandatory=False):
    catalog = inspect(connection)
    present = [catalog.has_table(table.name) for table in metadata.sorted_tables]
    if not any(present):
        if mandatory:
            raise ValueError('backup configuration schema missing')
        return False
    if not all(present):
        raise ValueError('backup schema partial')
    normalize = lambda text: re.sub(r'[\s()]', '', str(text).lower())
    for table in metadata.sorted_tables:
        columns = {row['name']: row for row in catalog.get_columns(table.name)}
        expected_columns = set(table.c.keys())
        if table.name == executions.name and not crc_mandatory and 'crc32c' not in columns:
            expected_columns.remove('crc32c')
        if set(columns) != expected_columns:
            raise ValueError('backup schema columns differ')
        for expected in table.c:
            if expected.name not in columns:
                continue
            actual = columns[expected.name]
            compatible = isinstance(actual['type'], type(expected.type))
            if isinstance(expected.type, BigInteger) and connection.dialect.name == 'sqlite':
                compatible = isinstance(actual['type'], Integer)
            if isinstance(expected.type, String):
                compatible = compatible and actual['type'].length == expected.type.length
            if isinstance(expected.type, DateTime) and connection.dialect.name == 'postgresql':
                compatible = compatible and actual['type'].timezone
            if not compatible or actual['nullable'] != expected.nullable:
                raise ValueError('backup schema column types differ')
        if catalog.get_pk_constraint(table.name)['constrained_columns'] != [item.name for item in table.primary_key]:
            raise ValueError('backup schema primary key differs')
        expected_checks = {item.name: normalize(item.sqltext) for item in table.constraints
                           if isinstance(item, CheckConstraint)}
        if connection.dialect.name == 'postgresql' and table.name == executions.name:
            # PostgreSQL canonically reflects an IN check on varchar as ANY
            # over a text array; compare its complete expression, not merely
            # constraint names, so a weakened guard cannot pass preflight.
            for column, values in (('kind', ('daily', 'update', 'restore')),
                                   ('state', ('PREPARING', 'UPLOADING', 'VERIFYING', 'VERIFIED', 'SUCCEEDED', 'FAILED'))):
                literals = ','.join("'%s'::character varying" % value for value in values)
                expected_checks['ck_postgres_backup_execution_' + column] = normalize(
                    f'{column}::text = ANY (ARRAY[{literals}]::text[])')
        actual_checks = {item['name']: normalize(item['sqltext'])
                         for item in catalog.get_check_constraints(table.name)}
        if actual_checks != expected_checks:
            raise ValueError('backup schema constraints differ')
        if catalog.get_foreign_keys(table.name) or catalog.get_unique_constraints(table.name):
            raise ValueError('unexpected backup schema constraints')
        actual_indexes = {item['name']: item for item in catalog.get_indexes(table.name)}
        expected_indexes = {item.name: item for item in table.indexes}
        if set(actual_indexes) != set(expected_indexes):
            raise ValueError('backup schema indexes differ')
        for name, expected in expected_indexes.items():
            actual = actual_indexes[name]
            if (actual['column_names'] != [item.name for item in expected.columns]
                    or bool(actual['unique']) != expected.unique
                    or any(actual.get('dialect_options', {}).get(k) is not None
                           for k in ('postgresql_where', 'sqlite_where'))):
                raise ValueError('backup schema index differs')
    return True


def install(connection):
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)


def _text(value, name, maximum):
    if not isinstance(value, str) or not value or len(value) > maximum:
        raise InvalidConfiguration(name)
    if value != value.strip() or any(ord(c) < 32 or ord(c) == 127 for c in value):
        raise InvalidConfiguration(name)
    return value


def validate_prefix(value):
    value = _text(value, 'prefix', 512)
    if value.startswith('/') or value.endswith('/') or any(part in {'', '.', '..'} for part in value.split('/')):
        raise InvalidConfiguration('prefix')
    return value


def validate(payload, *, discovered_namespace, discovered_tenancy):
    """Validate user input and attach server-discovered tenancy identity."""
    fields = {'region', 'bucket', 'automatic_prefix', 'update_prefix', 'restore_prefix',
              'automatic_enabled', 'cron', 'timezone'}
    if not isinstance(payload, dict) or set(payload) != fields:
        raise InvalidConfiguration('fields')
    namespace = _text(discovered_namespace, 'namespace', 256)
    tenancy = _text(discovered_tenancy, 'tenancy', 255)
    region = _text(payload['region'], 'region', 64)
    if not re.fullmatch(r'[a-z0-9]+(?:-[a-z0-9]+)+', region):
        raise InvalidConfiguration('region')
    bucket = _text(payload['bucket'], 'bucket', 256)
    if '/' in bucket or '\\' in bucket:
        raise InvalidConfiguration('bucket')
    automatic_prefix = validate_prefix(payload['automatic_prefix'])
    update_prefix = validate_prefix(payload['update_prefix'])
    restore_prefix = validate_prefix(payload['restore_prefix'])
    # Distinct, non-overlapping prefixes prevent lifecycle rules from applying
    # to a different backup type than the operator intended.
    prefixes = (automatic_prefix, update_prefix, restore_prefix)
    for index, prefix in enumerate(prefixes):
        for other in prefixes[index + 1:]:
            if prefix == other or prefix.startswith(other + '/') or other.startswith(prefix + '/'):
                raise InvalidConfiguration('overlapping_prefixes')
    if type(payload['automatic_enabled']) is not bool:
        raise InvalidConfiguration('automatic_enabled')
    try:
        schedule = Schedule(payload['cron'], payload['timezone'])
    except (InvalidCron, TypeError, KeyError) as exc:
        raise InvalidConfiguration('schedule') from exc
    return dict(namespace=namespace, tenancy_id=tenancy, region=region, bucket=bucket,
                automatic_prefix=automatic_prefix, update_prefix=update_prefix, restore_prefix=restore_prefix,
                automatic_enabled=payload['automatic_enabled'], cron=schedule.expression,
                timezone=payload['timezone'])


def get(connection):
    row = connection.execute(select(configuration).where(configuration.c.id == 1)).mappings().first()
    return dict(row) if row else None


def update_ready(row):
    """Configuration admission only; never claims bucket write permission."""
    if not row:
        return False
    fields = ('region', 'bucket', 'automatic_prefix', 'update_prefix', 'restore_prefix',
              'automatic_enabled', 'cron', 'timezone')
    try:
        validate({name: row[name] for name in fields},
                 discovered_namespace=row['namespace'], discovered_tenancy=row['tenancy_id'])
        return True
    except (InvalidConfiguration, KeyError, TypeError):
        return False


def save(connection, values, *, expected_revision, actor_id, now=None):
    """Optimistic revision guard; caller wraps this and audit in one transaction."""
    if type(expected_revision) is not int or expected_revision < 0 or type(actor_id) is not int or actor_id < 0:
        raise InvalidConfiguration('revision_or_actor')
    if expected_revision:
        locked = connection.execute(select(configuration.c.revision, configuration.c.manual_request_id).where(
            configuration.c.id == 1).with_for_update()).mappings().first()
        if not locked or locked['revision'] != expected_revision:
            raise ConfigurationConflict('configuration changed')
        if locked['manual_request_id']:
            raise ConfigurationConflict('backup requested')
    active = connection.execute(select(executions.c.id).where(
        executions.c.state.in_(['PREPARING', 'UPLOADING', 'VERIFYING', 'VERIFIED']))).first()
    if active:
        raise ConfigurationConflict('backup in progress')
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise InvalidConfiguration('time')
    next_due = Schedule(values['cron'], values['timezone']).next(now) if values['automatic_enabled'] else None
    values = dict(values, updated_by=actor_id, updated_at=now, next_due_at=next_due)
    if expected_revision == 0:
        # Use a nested transaction so a singleton uniqueness conflict doesn't
        # poison the caller's enclosing transaction on PostgreSQL.
        from sqlalchemy.exc import IntegrityError
        try:
            with connection.begin_nested():
                connection.execute(insert(configuration).values(id=1, revision=1, **values))
        except IntegrityError as exc:
            raise ConfigurationConflict('configuration changed') from exc
    else:
        result = connection.execute(update(configuration).where(
            configuration.c.id == 1, configuration.c.revision == expected_revision
        ).values(revision=expected_revision + 1, **values))
        if result.rowcount != 1:
            raise ConfigurationConflict('configuration changed')
    return get(connection)
