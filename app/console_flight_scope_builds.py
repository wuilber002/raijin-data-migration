"""Durable private owner for one exact public flight-board scope.

Enrollment reads only the applied scope index.  It does not inspect operational
tables, start a lane, schedule public work or approve a reader.  Later bounded
units may attach references/capacity/lane evidence to this immutable cohort.
"""
import json
import re
import uuid

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer,
                        MetaData, String, Table, Text, func, inspect, select)

from app import console_flight_scope_waves as scope_waves
from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp


PROTOCOL = 1
MAX_MEMBERSHIP = 65536
SCOPE_TYPES = frozenset(('GLOBAL', 'SOURCE', 'RUN', 'PROJECT'))
PHASES = frozenset(('ADMITTED', 'REFERENCES', 'CAPACITY', 'LANE', 'DTO',
                    'VERIFY', 'DONE'))
metadata = MetaData()
heads = Table('console_flight_scope_build_heads', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('scope_type', String(16), primary_key=True),
    Column('scope_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('generation', String(32), nullable=False))
builds = Table('console_flight_scope_builds', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('generation', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('source_version', BigInteger, nullable=False),
    Column('scope_type', String(16), nullable=False),
    Column('scope_id', BigInteger, nullable=False),
    Column('state', String(16), nullable=False),
    Column('phase', String(16), nullable=False),
    Column('sampled_at', DateTime(timezone=True), nullable=False),
    Column('wave_count', Integer, nullable=False),
    Column('source_count', Integer, nullable=False),
    Column('truncated', Boolean, nullable=False),
    Column('membership_json', Text, nullable=False),
    Column('error_code', String(80)),
    Index('ix_flight_scope_build_due', 'tenant_id', 'root_generation',
          'state', 'generation'),
    Index('ix_flight_scope_build_owner', 'tenant_id', 'scope_type',
          'scope_id', 'source_version'))


def _shape(connection, table):
    catalog = inspect(connection)
    if not catalog.has_table(table.name):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_STORAGE_UNAVAILABLE')
    actual = {column['name']: column
              for column in catalog.get_columns(table.name)}
    if (set(actual) != set(table.c.keys())
            or catalog.get_pk_constraint(table.name).get(
                'constrained_columns')
            != [column.name for column in table.primary_key]):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_STORAGE_INCOMPATIBLE')
    for column in table.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if connection.dialect.name == 'sqlite' and isinstance(
                column.type, BigInteger):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String) and not isinstance(column.type, Text):
            compatible = compatible and field['type'].length == column.type.length
        if (isinstance(column.type, DateTime)
                and connection.dialect.name == 'postgresql'):
            compatible = compatible and field['type'].timezone
        if not compatible or field['nullable'] != column.nullable:
            raise raw.Unavailable('FLIGHT_SCOPE_BUILD_STORAGE_INCOMPATIBLE')
    indices = {item['name']: item['column_names']
               for item in catalog.get_indexes(table.name)}
    if any(indices.get(index.name) != [column.name
            for column in index.columns] for index in table.indexes):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_STORAGE_INCOMPATIBLE')


def preflight(connection, *, mandatory=False):
    catalog = inspect(connection)
    present = [catalog.has_table(table.name) for table in metadata.sorted_tables]
    if not any(present) and not mandatory:
        return False
    if not all(present):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_STORAGE_INCOMPATIBLE')
    for table in metadata.sorted_tables:
        _shape(connection, table)
    return True


def install(connection):
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)


def empty(connection):
    preflight(connection, mandatory=True)
    return all(connection.execute(select(table).limit(1)).first() is None
               for table in (heads, builds))


def _scope(*, source_id=None, run_id=None, project_id=None):
    selected = [('SOURCE', source_id), ('RUN', run_id),
                ('PROJECT', project_id)]
    selected = [(kind, identity) for kind, identity in selected
                if identity is not None]
    if len(selected) > 1 or any(type(identity) is not int or identity <= 0
                                for _kind, identity in selected):
        raise ValueError('Invalid private flight-board scope')
    return selected[0] if selected else ('GLOBAL', 0)


def _decode_membership(value):
    if type(value) is not str or len(value) > MAX_MEMBERSHIP:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_MEMBERSHIP_INCOMPATIBLE')
    try:
        values = json.loads(value)
    except (ValueError, TypeError, RecursionError) as error:
        raise raw.Unavailable(
            'FLIGHT_SCOPE_BUILD_MEMBERSHIP_INCOMPATIBLE') from error
    if (type(values) is not list or len(values) > scope_waves.MAX_SCOPE_WAVES
            or any(type(item) is not dict
                   or set(item) != {'wave_id', 'source_id'}
                   or type(item['wave_id']) is not int
                   or not 0 < item['wave_id'] < 2**63
                   or type(item['source_id']) is not int
                   or not 0 < item['source_id'] < 2**63
                   for item in values)
            or len({item['wave_id'] for item in values}) != len(values)):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_MEMBERSHIP_INCOMPATIBLE')
    return values


def _get(connection, current, generation):
    if (type(generation) is not str
            or re.fullmatch(r'[a-f0-9]{32}', generation) is None):
        raise ValueError('Invalid private flight scope build identity')
    row = connection.execute(select(*(func.substr(column, 1,
        MAX_MEMBERSHIP + 1).label(column.name)
        if column.name == 'membership_json' else column for column in builds.c))
        .where(builds.c.tenant_id == current['tenant_id'],
               builds.c.generation == generation)).mappings().first()
    if (not row or row['protocol'] != PROTOCOL
            or row['root_generation'] != current['generation']
            or type(row['source_version']) is not int
            or not 0 <= row['source_version'] <= current['version']
            or row['scope_type'] not in SCOPE_TYPES
            or type(row['scope_id']) is not int
            or (row['scope_type'] == 'GLOBAL') != (row['scope_id'] == 0)
            or row['scope_type'] != 'GLOBAL' and row['scope_id'] <= 0
            or row['state'] not in ('BUILDING', 'DONE', 'ABORTED')
            or row['phase'] not in PHASES
            or (row['state'] == 'DONE') != (row['phase'] == 'DONE')
            or timestamp(row['sampled_at']) is None
            or type(row['wave_count']) is not int
            or type(row['source_count']) is not int
            or not 0 <= row['wave_count'] <= scope_waves.MAX_SCOPE_WAVES
            or not 0 <= row['source_count'] <= row['wave_count']
            or type(row['truncated']) is not bool):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_INCOMPATIBLE')
    members = _decode_membership(row['membership_json'])
    if (len(members) != row['wave_count']
            or len({item['source_id'] for item in members})
            != row['source_count']):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_INCOMPATIBLE')
    return dict(row, membership=members)


def _members(connection, current, *, source_id=None, run_id=None,
             project_id=None):
    page = scope_waves.page(connection, current, source_id=source_id,
                            run_id=run_id, project_id=project_id)
    identities = page['wave_ids']
    rows = list(connection.execute(select(scope_waves.waves.c.wave_id,
        scope_waves.waves.c.source_id).where(
        scope_waves.waves.c.tenant_id == current['tenant_id'],
        scope_waves.waves.c.valid.is_(True),
        scope_waves.waves.c.wave_id.in_(identities)))) if identities else []
    owners = {wave_id: source for wave_id, source in rows}
    if set(owners) != set(identities):
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_MEMBERSHIP_CHANGED')
    return ([{'wave_id': identity, 'source_id': owners[identity]}
             for identity in identities], page['truncated'])


def begin(connection, current, *, source_id=None, run_id=None,
          project_id=None):
    """Freeze one exact applied membership without starting expensive work."""
    preflight(connection, mandatory=True)
    scope_type, scope_id = _scope(source_id=source_id, run_id=run_id,
                                  project_id=project_id)
    members, truncated = _members(connection, current, source_id=source_id,
                                  run_id=run_id, project_id=project_id)
    encoded = json.dumps(members, sort_keys=True, separators=(',', ':'))
    if len(encoded) > MAX_MEMBERSHIP:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_MEMBERSHIP_TOO_LARGE')
    existing = connection.execute(select(heads.c.generation).where(
        heads.c.tenant_id == current['tenant_id'],
        heads.c.scope_type == scope_type,
        heads.c.scope_id == scope_id)).scalar()
    if existing is not None:
        job = _get(connection, current, existing)
        if (job['source_version'] == current['version']
                and job['membership'] == members
                and job['truncated'] == truncated
                and job['state'] != 'ABORTED'):
            return job
    generation = uuid.uuid4().hex
    connection.execute(builds.insert().values(
        tenant_id=current['tenant_id'], generation=generation,
        protocol=PROTOCOL, root_generation=current['generation'],
        source_version=current['version'], scope_type=scope_type,
        scope_id=scope_id, state='BUILDING', phase='ADMITTED',
        sampled_at=func.now(), wave_count=len(members),
        source_count=len({item['source_id'] for item in members}),
        truncated=truncated, membership_json=encoded, error_code=None))
    from app import console_read_models as rm
    rm._upsert(connection, heads, dict(tenant_id=current['tenant_id'],
        scope_type=scope_type, scope_id=scope_id, protocol=PROTOCOL,
        generation=generation), ('tenant_id', 'scope_type', 'scope_id'),
        ('protocol', 'generation'))
    return _get(connection, current, generation)


def current(connection, state, *, source_id=None, run_id=None,
            project_id=None):
    """Return only the private owner; this is not a public DTO reader."""
    scope_type, scope_id = _scope(source_id=source_id, run_id=run_id,
                                  project_id=project_id)
    generation = connection.scalar(select(heads.c.generation).where(
        heads.c.tenant_id == state['tenant_id'],
        heads.c.scope_type == scope_type, heads.c.scope_id == scope_id,
        heads.c.protocol == PROTOCOL))
    if generation is None:
        raise raw.Unavailable('FLIGHT_SCOPE_BUILD_NOT_ADMITTED')
    return _get(connection, state, generation)
