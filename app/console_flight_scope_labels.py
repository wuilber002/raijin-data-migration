"""Frozen labels for private flight-board scopes, including empty scopes.

Labels are copied only from Root's applied scalar ledger when a scope owner is
admitted.  This module has no operational-table fallback, route, scheduler or
reader approval.
"""
import re

from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
                        String, Table, func, inspect, select)

from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp


PROTOCOL = 1
MAX_NAME = 128
SCOPE_TYPES = frozenset(('GLOBAL', 'SOURCE', 'RUN', 'PROJECT'))
metadata = MetaData()
labels = Table('console_flight_scope_labels', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('source_version', BigInteger, nullable=False),
    Column('scope_type', String(16), nullable=False),
    Column('scope_id', BigInteger, nullable=False),
    Column('source_name', String(MAX_NAME)),
    Column('captured_at', DateTime(timezone=True), nullable=False),
    Index('ix_flight_scope_label_owner', 'tenant_id', 'scope_type',
          'scope_id', 'source_version'))


def _shape(connection):
    catalog = inspect(connection)
    if not catalog.has_table(labels.name):
        raise raw.Unavailable('FLIGHT_SCOPE_LABEL_STORAGE_UNAVAILABLE')
    actual = {column['name']: column
              for column in catalog.get_columns(labels.name)}
    if (set(actual) != set(labels.c.keys())
            or catalog.get_pk_constraint(labels.name).get(
                'constrained_columns')
            != [column.name for column in labels.primary_key]):
        raise raw.Unavailable('FLIGHT_SCOPE_LABEL_STORAGE_INCOMPATIBLE')
    for column in labels.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if connection.dialect.name == 'sqlite' and isinstance(
                column.type, BigInteger):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String):
            compatible = compatible and field['type'].length == column.type.length
        if (isinstance(column.type, DateTime)
                and connection.dialect.name == 'postgresql'):
            compatible = compatible and field['type'].timezone
        if not compatible or field['nullable'] != column.nullable:
            raise raw.Unavailable('FLIGHT_SCOPE_LABEL_STORAGE_INCOMPATIBLE')
    indices = {item['name']: item['column_names']
               for item in catalog.get_indexes(labels.name)}
    if any(indices.get(index.name) != [column.name
            for column in index.columns] for index in labels.indexes):
        raise raw.Unavailable('FLIGHT_SCOPE_LABEL_STORAGE_INCOMPATIBLE')


def preflight(connection, *, mandatory=False):
    if not inspect(connection).has_table(labels.name):
        if mandatory:
            raise raw.Unavailable('FLIGHT_SCOPE_LABEL_STORAGE_UNAVAILABLE')
        return False
    _shape(connection)
    return True


def install(connection):
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)


def empty(connection):
    preflight(connection, mandatory=True)
    return connection.execute(select(labels).limit(1)).first() is None


def _validate(value, current, *, generation=None, scope_type=None,
              scope_id=None, source_version=None):
    try:
        row = dict(value)
        invalid = (row['protocol'] != PROTOCOL
            or row['tenant_id'] != current['tenant_id']
            or type(row['generation']) is not str
            or re.fullmatch(r'[a-f0-9]{32}', row['generation']) is None
            or row['root_generation'] != current['generation']
            or type(row['source_version']) is not int
            or not 0 <= row['source_version'] <= current['version']
            or row['scope_type'] not in SCOPE_TYPES
            or type(row['scope_id']) is not int
            or (row['scope_type'] == 'GLOBAL') != (row['scope_id'] == 0)
            or row['scope_type'] != 'GLOBAL' and row['scope_id'] <= 0
            or (row['scope_type'] in ('SOURCE', 'PROJECT'))
            != (row['source_name'] is not None)
            or row['source_name'] is not None and (
                type(row['source_name']) is not str
                or not 1 <= len(row['source_name']) <= MAX_NAME)
            or timestamp(row['captured_at']) is None
            or generation is not None and row['generation'] != generation
            or scope_type is not None and row['scope_type'] != scope_type
            or scope_id is not None and row['scope_id'] != scope_id
            or source_version is not None
            and row['source_version'] != source_version)
    except (KeyError, TypeError, ValueError, OverflowError):
        invalid = True
    if invalid:
        raise raw.Unavailable('FLIGHT_SCOPE_LABEL_INCOMPATIBLE')
    return row


def freeze(connection, current, *, generation, scope_type, scope_id,
           source_version):
    """Copy one bounded label from the exact applied Root ledger."""
    preflight(connection, mandatory=True)
    if (type(generation) is not str
            or re.fullmatch(r'[a-f0-9]{32}', generation) is None
            or scope_type not in SCOPE_TYPES
            or type(scope_id) is not int
            or (scope_type == 'GLOBAL') != (scope_id == 0)
            or scope_type != 'GLOBAL' and scope_id <= 0
            or type(source_version) is not int
            or source_version != current['version']):
        raise ValueError('Invalid private flight scope label')
    existing = connection.execute(select(labels).where(
        labels.c.tenant_id == current['tenant_id'],
        labels.c.generation == generation)).mappings().first()
    if existing is not None:
        return _validate(existing, current, generation=generation,
            scope_type=scope_type, scope_id=scope_id,
            source_version=source_version)
    name = None
    if scope_type in ('SOURCE', 'PROJECT'):
        from app import console_flight_private_materials as materials
        kind = 'sources' if scope_type == 'SOURCE' else 'migration_projects'
        name = materials._payload(connection, current, kind, scope_id)['name']
    connection.execute(labels.insert().values(
        tenant_id=current['tenant_id'], generation=generation,
        protocol=PROTOCOL, root_generation=current['generation'],
        source_version=source_version, scope_type=scope_type,
        scope_id=scope_id, source_name=name, captured_at=func.now()))
    return get(connection, current, generation=generation,
               scope_type=scope_type, scope_id=scope_id,
               source_version=source_version)


def get(connection, current, *, generation, scope_type=None, scope_id=None,
        source_version=None):
    preflight(connection, mandatory=True)
    row = connection.execute(select(labels).where(
        labels.c.tenant_id == current['tenant_id'],
        labels.c.generation == generation)).mappings().first()
    if row is None:
        raise raw.Unavailable('FLIGHT_SCOPE_LABEL_UNAVAILABLE')
    return _validate(row, current, generation=generation,
        scope_type=scope_type, scope_id=scope_id,
        source_version=source_version)
