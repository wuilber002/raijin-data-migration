"""Applied bounded wave index for exact private flight-board scopes."""
from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer,
                        MetaData, String, Table, and_, delete, inspect, select,
                        update)

from app import console_flight_dto_inputs as inputs
from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp


PROTOCOL = 1
PLANNER_MODES = frozenset(('DYNAMIC', 'IMPORT_PIPELINE'))
MAX_SCOPE_WAVES = 500
metadata = MetaData()
sources = Table('console_flight_scope_sources', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('source_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('valid', Boolean, nullable=False),
    Column('project_id', BigInteger),
    Index('ix_flight_scope_source_project', 'tenant_id', 'project_id',
          'source_id'))
waves = Table('console_flight_scope_waves', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('valid', Boolean, nullable=False),
    Column('source_id', BigInteger),
    Column('run_id', BigInteger),
    Column('planner_mode', String(32)),
    Column('status', String(64)),
    Column('created_at', DateTime(timezone=True)),
    Index('ix_flight_scope_global', 'tenant_id', 'planner_mode', 'created_at',
          'wave_id'),
    Index('ix_flight_scope_source', 'tenant_id', 'source_id', 'planner_mode',
          'created_at', 'wave_id'),
    Index('ix_flight_scope_run', 'tenant_id', 'run_id', 'planner_mode',
          'created_at', 'wave_id'),
    Index('ix_flight_scope_invalid', 'tenant_id', 'valid', 'wave_id'))
controls = Table('console_flight_scope_controls', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('done', Boolean, nullable=False))


def _shape(connection, table, columns, primary, indexes):
    actual = {column['name']: column for column in columns}
    if (set(actual) != set(table.c.keys())
            or primary.get('constrained_columns')
            != [column.name for column in table.primary_key]):
        raise raw.Unavailable('FLIGHT_SCOPE_STORAGE_INCOMPATIBLE')
    for column in table.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if connection.dialect.name == 'sqlite' and isinstance(column.type, BigInteger):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String):
            compatible = compatible and field['type'].length == column.type.length
        if (isinstance(column.type, DateTime)
                and connection.dialect.name == 'postgresql'):
            compatible = compatible and field['type'].timezone
        if not compatible or field['nullable'] != column.nullable:
            raise raw.Unavailable('FLIGHT_SCOPE_STORAGE_INCOMPATIBLE')
    indices = {index['name']: index['column_names']
               for index in indexes}
    if any(indices.get(index.name) != [column.name for column in index.columns]
           for index in table.indexes):
        raise raw.Unavailable('FLIGHT_SCOPE_STORAGE_INCOMPATIBLE')


def preflight(connection, *, mandatory=False):
    catalog = inspect(connection)
    present = [catalog.has_table(table.name) for table in metadata.sorted_tables]
    if not any(present) and not mandatory:
        return False
    if not all(present):
        raise raw.Unavailable('FLIGHT_SCOPE_STORAGE_INCOMPATIBLE')
    names = list(metadata.tables)
    columns = catalog.get_multi_columns(filter_names=names)
    primary = catalog.get_multi_pk_constraint(filter_names=names)
    indexes = catalog.get_multi_indexes(filter_names=names)
    for table in metadata.sorted_tables:
        key = (None, table.name)
        _shape(connection, table, columns.get(key, ()), primary.get(key, {}),
               indexes.get(key, ()))
    return True


def install(connection):
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection, mandatory=True)


def empty(connection):
    preflight(connection, mandatory=True)
    return all(connection.execute(select(table).limit(1)).first() is None
               for table in (sources, waves, controls))


def request(connection, current):
    row = connection.execute(select(controls).where(
        controls.c.tenant_id == current['tenant_id'])).mappings().first()
    if row is None:
        connection.execute(controls.insert().values(
            tenant_id=current['tenant_id'], protocol=PROTOCOL,
            root_generation=current['generation'], done=False))
        return True
    if (row['protocol'] != PROTOCOL
            or row['root_generation'] != current['generation']
            or type(row['done']) is not bool):
        raise raw.Unavailable('FLIGHT_SCOPE_CONTROL_INCOMPATIBLE')
    return False


def _packet(kind, payload):
    try:
        return inputs.packet(kind, payload)
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return None


def sync(connection, current, changes):
    """Apply only source/wave scalars accepted in this Root transaction."""
    from app import console_read_models as rm
    source_values, source_removed = [], []
    wave_values, wave_removed = [], []
    for (kind, identity), payload in changes.items():
        if kind == 'sources':
            if payload is None:
                source_removed.append(identity)
                continue
            scalar = _packet(kind, payload)
            source_values.append(dict(tenant_id=current['tenant_id'],
                source_id=identity, protocol=PROTOCOL, valid=scalar is not None,
                project_id=scalar['migration_project_id'] if scalar else None))
        elif kind == 'waves':
            if payload is None:
                wave_removed.append(identity)
                continue
            scalar = _packet(kind, payload)
            wave_values.append(dict(tenant_id=current['tenant_id'],
                wave_id=identity, protocol=PROTOCOL, valid=scalar is not None,
                source_id=scalar['source_id'] if scalar else None,
                run_id=scalar['pipeline_run_id'] if scalar else None,
                planner_mode=scalar['planner_mode'] if scalar else None,
                status=scalar['status'] if scalar else None,
                created_at=timestamp(scalar['created_at']) if scalar else None))
    if source_values:
        rm._upsert(connection, sources, source_values,
            ('tenant_id', 'source_id'), ('protocol', 'valid', 'project_id'),
            bulk_parameters=True)
    if wave_values:
        rm._upsert(connection, waves, wave_values, ('tenant_id', 'wave_id'),
            ('protocol', 'valid', 'source_id', 'run_id', 'planner_mode',
             'status', 'created_at'), bulk_parameters=True)
    if source_removed:
        connection.execute(delete(sources).where(
            sources.c.tenant_id == current['tenant_id'],
            sources.c.source_id.in_(source_removed)))
    if wave_removed:
        connection.execute(delete(waves).where(
            waves.c.tenant_id == current['tenant_id'],
            waves.c.wave_id.in_(wave_removed)))
    return len(source_values) + len(source_removed) + len(wave_values) + len(wave_removed)


def _control(connection, current):
    row = connection.execute(select(controls).where(
        controls.c.tenant_id == current['tenant_id'])).mappings().first()
    if (row is None or row['protocol'] != PROTOCOL
            or row['root_generation'] != current['generation']
            or type(row['done']) is not bool):
        raise raw.Unavailable('FLIGHT_SCOPE_CONTROL_INCOMPATIBLE')
    return row


def work_pending(connection, current):
    from app import console_read_facts as facts
    from app import console_read_models as rm
    if _control(connection, current)['done']:
        return False
    complete = {kind: connection.scalar(select(facts.checkpoint.c.done).where(
        facts.checkpoint.c.tenant_id == current['tenant_id'],
        facts.checkpoint.c.entity_type == kind)) for kind in ('sources', 'waves')}
    queued = connection.execute(select(rm.changes.c.entity_id).where(
        rm.changes.c.tenant_id == current['tenant_id'],
        rm.changes.c.entity_type.in_(('sources', 'waves'))).limit(1)).first()
    return all(value is True for value in complete.values()) and queued is None


def advance(connection, current):
    if _control(connection, current)['done']:
        return 0
    if not work_pending(connection, current):
        return 0
    invalid = connection.execute(select(waves.c.wave_id).where(
        waves.c.tenant_id == current['tenant_id'], waves.c.valid.is_(False))
        .union_all(select(sources.c.source_id).where(
            sources.c.tenant_id == current['tenant_id'],
            sources.c.valid.is_(False))).limit(1)).first()
    if invalid:
        raise raw.Unavailable('FLIGHT_SCOPE_INPUT_INCOMPATIBLE')
    changed = connection.execute(update(controls).where(
        controls.c.tenant_id == current['tenant_id'],
        controls.c.protocol == PROTOCOL,
        controls.c.root_generation == current['generation'],
        controls.c.done.is_(False)).values(done=True)).rowcount
    if changed != 1:
        raise raw.Unavailable('FLIGHT_SCOPE_CONTROL_CONFLICT')
    return 1


def ready(connection, current):
    return _control(connection, current)['done']


def page(connection, current, *, source_id=None, run_id=None, project_id=None,
         limit=MAX_SCOPE_WAVES):
    """Return the newest exact scope membership; caller may reorder output."""
    if (not ready(connection, current) or type(limit) is not int
            or not 1 <= limit <= MAX_SCOPE_WAVES):
        raise raw.Unavailable('FLIGHT_SCOPE_NOT_READY')
    selected = [value is not None for value in (source_id, run_id, project_id)]
    if sum(selected) > 1 or any(value is not None and
            (type(value) is not int or value <= 0)
            for value in (source_id, run_id, project_id)):
        raise ValueError('Invalid private flight-board scope')
    query = select(waves.c.wave_id).where(
        waves.c.tenant_id == current['tenant_id'], waves.c.valid.is_(True),
        waves.c.planner_mode.in_(PLANNER_MODES))
    if source_id is not None:
        query = query.where(waves.c.source_id == source_id)
    elif run_id is not None:
        query = query.where(waves.c.run_id == run_id)
    elif project_id is not None:
        query = query.join(sources, and_(
            sources.c.tenant_id == waves.c.tenant_id,
            sources.c.source_id == waves.c.source_id,
            sources.c.valid.is_(True), sources.c.project_id == project_id))
    values = list(connection.scalars(query.order_by(
        waves.c.created_at.desc(), waves.c.wave_id.desc()).limit(limit + 1)))
    return {'wave_ids': values[:limit], 'truncated': len(values) > limit}
