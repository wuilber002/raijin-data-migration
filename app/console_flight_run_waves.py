"""Applied run-to-wave ownership for exact private restore governance."""
import json

from sqlalchemy import (BigInteger, Boolean, Column, Index, Integer, MetaData,
                        String, Table, delete, inspect, select, update)

from app import console_flight_dto_inputs as inputs
from app import console_source_raw_epochs as raw


PROTOCOL = 1
ACTIVE_RESTORE = frozenset(('RESTORE_REQUESTED',
                            'RESTORE_REQUEST_ACCEPTED', 'RESTORING'))
metadata = MetaData()
rows = Table('console_flight_run_waves', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('valid', Boolean, nullable=False),
    Column('source_id', BigInteger),
    Column('run_id', BigInteger),
    Column('status', String(64)),
    Index('ix_flight_run_wave_status', 'tenant_id', 'run_id', 'status',
          'wave_id'),
    Index('ix_flight_run_wave_invalid', 'tenant_id', 'valid', 'wave_id'))
controls = Table('console_flight_run_wave_controls', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('done', Boolean, nullable=False))


def _shape(connection, table, columns, primary, indexes):
    actual = {column['name']: column for column in columns}
    if (set(actual) != set(table.c.keys())
            or primary.get('constrained_columns')
            != [column.name for column in table.primary_key]):
        raise raw.Unavailable('FLIGHT_RUN_WAVE_STORAGE_INCOMPATIBLE')
    for column in table.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if connection.dialect.name == 'sqlite' and isinstance(column.type, BigInteger):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String):
            compatible = compatible and field['type'].length == column.type.length
        if not compatible or field['nullable'] != column.nullable:
            raise raw.Unavailable('FLIGHT_RUN_WAVE_STORAGE_INCOMPATIBLE')
    indices = {index['name']: index['column_names']
               for index in indexes}
    if any(indices.get(index.name) != [column.name for column in index.columns]
           for index in table.indexes):
        raise raw.Unavailable('FLIGHT_RUN_WAVE_STORAGE_INCOMPATIBLE')


def preflight(connection, *, mandatory=False):
    catalog = inspect(connection)
    present = [catalog.has_table(table.name) for table in metadata.sorted_tables]
    if not any(present) and not mandatory:
        return False
    if not all(present):
        raise raw.Unavailable('FLIGHT_RUN_WAVE_STORAGE_INCOMPATIBLE')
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
               for table in (rows, controls))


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
        raise raw.Unavailable('FLIGHT_RUN_WAVE_CONTROL_INCOMPATIBLE')
    return False


def _scalar(payload):
    try:
        return inputs.packet('waves', payload)
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError,
            json.JSONDecodeError):
        return None


def sync(connection, current, changes):
    """Apply wave ownership after the Root ledger has accepted the packet."""
    from app import console_read_models as rm
    wave_ids = sorted(identity for kind, identity in changes if kind == 'waves')
    if not wave_ids:
        return 0
    values, removed = [], []
    for identity in wave_ids:
        payload = changes.get(('waves', identity))
        scalar = _scalar(payload) if payload is not None else None
        if payload is None or scalar is not None and scalar['pipeline_run_id'] is None:
            removed.append(identity)
            continue
        valid = scalar is not None
        values.append(dict(tenant_id=current['tenant_id'], wave_id=identity,
            protocol=PROTOCOL, valid=valid,
            source_id=scalar['source_id'] if valid else None,
            run_id=scalar['pipeline_run_id'] if valid else None,
            status=scalar['status'] if valid else None))
    if values:
        rm._upsert(connection, rows, values, ('tenant_id', 'wave_id'),
            ('protocol', 'valid', 'source_id', 'run_id', 'status'),
            bulk_parameters=True)
    if removed:
        connection.execute(delete(rows).where(
            rows.c.tenant_id == current['tenant_id'],
            rows.c.wave_id.in_(removed)))
    return len(wave_ids)


def _control(connection, current):
    row = connection.execute(select(controls).where(
        controls.c.tenant_id == current['tenant_id'])).mappings().first()
    if (row is None or row['protocol'] != PROTOCOL
            or row['root_generation'] != current['generation']
            or type(row['done']) is not bool):
        raise raw.Unavailable('FLIGHT_RUN_WAVE_CONTROL_INCOMPATIBLE')
    return row


def work_pending(connection, current):
    from app import console_read_models as rm
    from app import console_read_facts as facts
    row = _control(connection, current)
    if row['done']:
        return False
    checkpoint = connection.scalar(select(facts.checkpoint.c.done).where(
        facts.checkpoint.c.tenant_id == current['tenant_id'],
        facts.checkpoint.c.entity_type == 'waves'))
    queued = connection.execute(select(rm.changes.c.entity_id).where(
        rm.changes.c.tenant_id == current['tenant_id'],
        rm.changes.c.entity_type == 'waves').limit(1)).first()
    return checkpoint is True and queued is None


def advance(connection, current):
    row = _control(connection, current)
    if row['done']:
        return 0
    if not work_pending(connection, current):
        return 0
    if connection.execute(select(rows.c.wave_id).where(
            rows.c.tenant_id == current['tenant_id'],
            rows.c.valid.is_(False)).limit(1)).first():
        raise raw.Unavailable('FLIGHT_RUN_WAVE_INPUT_INCOMPATIBLE')
    changed = connection.execute(update(controls).where(
        controls.c.tenant_id == current['tenant_id'],
        controls.c.protocol == PROTOCOL,
        controls.c.root_generation == current['generation'],
        controls.c.done.is_(False)).values(done=True)).rowcount
    if changed != 1:
        raise raw.Unavailable('FLIGHT_RUN_WAVE_CONTROL_CONFLICT')
    return 1


def ready(connection, current):
    return _control(connection, current)['done'] and not connection.execute(
        select(rows.c.wave_id).where(
            rows.c.tenant_id == current['tenant_id'],
            rows.c.valid.is_(False)).limit(1)).first()


def run_rows(connection, current, run_id, statuses=None):
    if type(run_id) is not int or run_id <= 0 or not ready(connection, current):
        raise raw.Unavailable('FLIGHT_RUN_WAVE_NOT_READY')
    query = select(rows.c.wave_id, rows.c.source_id, rows.c.status).where(
        rows.c.tenant_id == current['tenant_id'], rows.c.run_id == run_id,
        rows.c.valid.is_(True))
    if statuses is not None:
        if (not isinstance(statuses, (set, frozenset, tuple, list))
                or not statuses or any(type(value) is not str for value in statuses)):
            raise ValueError('Invalid flight run wave statuses')
        query = query.where(rows.c.status.in_(statuses))
    return [dict(row) for row in connection.execute(
        query.order_by(rows.c.wave_id)).mappings()]
