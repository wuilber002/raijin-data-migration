"""Exact incremental remaining-byte totals for private flight governance.

The applied queue index owns active membership; the Root object packet owns
copy progress.  This module joins only their bounded numeric identities and
keeps a compensated per-source total in the same Root transaction.  It never
reads object keys or operational queue rows and has no public reader.
"""
import json

from sqlalchemy import (BigInteger, Boolean, Column, Index, Integer, MetaData,
                        String, Table, delete, func, inspect, select, update)

from app import console_queue_index as queue
from app import console_source_raw_epochs as raw


PROTOCOL = 1
MAX_LEDGER = 65536
ACTIVE = frozenset(('AVAILABLE', 'READY', 'LEASED', 'MULTIPART_RESUME',
                    'RETRY_WAIT'))
metadata = MetaData()
items = Table('console_flight_backlog_items', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('queue_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('valid', Boolean, nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('object_id', BigInteger, nullable=False),
    Column('size_bytes', BigInteger),
    Column('progress_bytes', BigInteger),
    Column('remaining_bytes', BigInteger),
    Index('ix_flight_backlog_source', 'tenant_id', 'source_id', 'queue_id'),
    Index('ix_flight_backlog_invalid', 'tenant_id', 'valid', 'queue_id'))
totals = Table('console_flight_backlog_totals', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('source_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('object_count', BigInteger, nullable=False),
    Column('size_bytes', BigInteger, nullable=False),
    Column('progress_bytes', BigInteger, nullable=False),
    Column('remaining_bytes', BigInteger, nullable=False))
replays = Table('console_flight_backlog_replays', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('cursor_id', BigInteger, nullable=False),
    Column('done', Boolean, nullable=False))


def _shape(connection, table):
    catalog = inspect(connection)
    if not catalog.has_table(table.name):
        raise raw.Unavailable('FLIGHT_BACKLOG_STORAGE_UNAVAILABLE')
    actual = {column['name']: column for column in catalog.get_columns(table.name)}
    if (set(actual) != set(table.c.keys())
            or catalog.get_pk_constraint(table.name).get('constrained_columns')
            != [column.name for column in table.primary_key]):
        raise raw.Unavailable('FLIGHT_BACKLOG_STORAGE_INCOMPATIBLE')
    for column in table.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if connection.dialect.name == 'sqlite' and isinstance(column.type, BigInteger):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String):
            compatible = compatible and field['type'].length == column.type.length
        if not compatible or field['nullable'] != column.nullable:
            raise raw.Unavailable('FLIGHT_BACKLOG_STORAGE_INCOMPATIBLE')
    indices = {index['name']: index['column_names']
               for index in catalog.get_indexes(table.name)}
    if any(indices.get(index.name) != [column.name for column in index.columns]
           for index in table.indexes):
        raise raw.Unavailable('FLIGHT_BACKLOG_STORAGE_INCOMPATIBLE')


def preflight(connection, *, mandatory=False):
    catalog = inspect(connection)
    present = [catalog.has_table(table.name) for table in metadata.sorted_tables]
    if not any(present) and not mandatory:
        return False
    if not all(present):
        raise raw.Unavailable('FLIGHT_BACKLOG_STORAGE_INCOMPATIBLE')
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
               for table in (items, totals, replays))


def request(connection, current):
    """Enroll a metadata-only replay; this performs no queue enumeration."""
    preflight(connection, mandatory=True)
    row = connection.execute(select(replays).where(
        replays.c.tenant_id == current['tenant_id'])).mappings().first()
    if row is None:
        connection.execute(replays.insert().values(
            tenant_id=current['tenant_id'], protocol=PROTOCOL,
            root_generation=current['generation'], cursor_id=0, done=False))
        return True
    if (row['protocol'] != PROTOCOL
            or row['root_generation'] != current['generation']
            or type(row['cursor_id']) is not int or row['cursor_id'] < 0
            or type(row['done']) is not bool):
        raise raw.Unavailable('FLIGHT_BACKLOG_REPLAY_INCOMPATIBLE')
    return False


def _packet(raw_value):
    if type(raw_value) is not str or len(raw_value) > MAX_LEDGER:
        return None
    try:
        value = json.loads(raw_value)
    except (ValueError, TypeError, RecursionError):
        return None
    if (type(value) is not dict or value.get('panel_version') != 1
            or type(value.get('s')) is not int or value['s'] <= 0
            or type(value.get('b')) is not int or value['b'] < 0
            or type(value.get('p', 0)) is not int or value.get('p', 0) < 0):
        return None
    return value


def _values(connection, current, queue_ids):
    from app import console_read_models as rm
    if not queue_ids:
        return {}
    positions = {row['entity_id']: dict(row) for row in connection.execute(
        select(queue.positions).where(
            queue.positions.c.tenant_id == current['tenant_id'],
            queue.positions.c.entity_id.in_(queue_ids))).mappings()}
    object_ids = sorted({row['object_id'] for row in positions.values()})
    payloads = {identity: raw_value for identity, raw_value in connection.execute(
        select(rm.ledger.c.entity_id,
               func.substr(rm.ledger.c.payload_json, 1, MAX_LEDGER + 1)).where(
            rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'objects',
            rm.ledger.c.entity_id.in_(object_ids)))} if object_ids else {}
    result = {}
    for identity in queue_ids:
        position = positions.get(identity)
        if position is None or position['state'] not in ACTIVE:
            result[identity] = None
            continue
        packet = _packet(payloads.get(position['object_id']))
        valid = bool(packet and packet['s'] == position['source_id']
                     and packet.get('w') == position['wave_id'])
        progress = min(position['size_bytes'], packet.get('p', 0)) if valid else None
        result[identity] = dict(tenant_id=current['tenant_id'], queue_id=identity,
            protocol=PROTOCOL, valid=valid, source_id=position['source_id'],
            object_id=position['object_id'],
            size_bytes=position['size_bytes'] if valid else None,
            progress_bytes=progress,
            remaining_bytes=position['size_bytes'] - progress if valid else None)
    return result


def _measure(row):
    if row is None or not row['valid']:
        return (0, 0, 0, 0)
    return (1, row['size_bytes'], row['progress_bytes'], row['remaining_bytes'])


def _apply(connection, current, values):
    from app import console_read_models as rm
    identities = sorted(values)
    old = {row['queue_id']: dict(row) for row in connection.execute(
        select(items).where(items.c.tenant_id == current['tenant_id'],
                           items.c.queue_id.in_(identities))).mappings()}
    deltas = {}
    for identity in identities:
        before, after = old.get(identity), values[identity]
        if before is not None:
            delta = tuple(-value for value in _measure(before))
            deltas[before['source_id']] = tuple(
                a + b for a, b in zip(deltas.get(before['source_id'], (0, 0, 0, 0)), delta))
        if after is not None:
            delta = _measure(after)
            deltas[after['source_id']] = tuple(
                a + b for a, b in zip(deltas.get(after['source_id'], (0, 0, 0, 0)), delta))
    removed = [identity for identity, value in values.items() if value is None]
    saved = [value for value in values.values() if value is not None]
    if saved:
        rm._upsert(connection, items, saved, ('tenant_id', 'queue_id'),
            ('protocol', 'valid', 'source_id', 'object_id', 'size_bytes',
             'progress_bytes', 'remaining_bytes'), bulk_parameters=True)
    if removed:
        connection.execute(delete(items).where(
            items.c.tenant_id == current['tenant_id'],
            items.c.queue_id.in_(removed)))
    for source_id, delta in deltas.items():
        row = connection.execute(select(totals).where(
            totals.c.tenant_id == current['tenant_id'],
            totals.c.source_id == source_id).with_for_update()).mappings().first()
        before = (0, 0, 0, 0) if row is None else tuple(
            row[name] for name in ('object_count', 'size_bytes',
                                   'progress_bytes', 'remaining_bytes'))
        result = tuple(a + b for a, b in zip(before, delta))
        if any(value < 0 for value in result):
            raise raw.Unavailable('FLIGHT_BACKLOG_TOTAL_UNDERFLOW')
        values_row = dict(tenant_id=current['tenant_id'], source_id=source_id,
            protocol=PROTOCOL, object_count=result[0], size_bytes=result[1],
            progress_bytes=result[2], remaining_bytes=result[3])
        rm._upsert(connection, totals, values_row,
            ('tenant_id', 'source_id'), ('protocol', 'object_count',
             'size_bytes', 'progress_bytes', 'remaining_bytes'))


def sync(connection, current, changes):
    """Refresh changed queues and queues owning changed objects."""
    preflight(connection, mandatory=True)
    queue_ids = {identity for kind, identity in changes
                 if kind == 'transfer_queue_items'}
    object_ids = [identity for kind, identity in changes if kind == 'objects']
    if object_ids:
        queue_ids.update(connection.scalars(select(queue.positions.c.entity_id).where(
            queue.positions.c.tenant_id == current['tenant_id'],
            queue.positions.c.object_id.in_(object_ids))))
    if queue_ids:
        _apply(connection, current, _values(connection, current,
                                             sorted(queue_ids)))
    return len(queue_ids)


def work_pending(connection, current):
    preflight(connection, mandatory=True)
    row = connection.execute(select(replays).where(
        replays.c.tenant_id == current['tenant_id'])).mappings().first()
    if row is None:
        return False
    if (row['protocol'] != PROTOCOL
            or row['root_generation'] != current['generation']):
        raise raw.Unavailable('FLIGHT_BACKLOG_REPLAY_INCOMPATIBLE')
    return not row['done']


def advance(connection, current, limit=100):
    """Replay one ordered page of the small applied queue index."""
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError('Invalid flight backlog replay limit')
    row = connection.execute(select(replays).where(
        replays.c.tenant_id == current['tenant_id']).with_for_update()
        ).mappings().first()
    if row is None or not work_pending(connection, current):
        return 0
    ids = list(connection.scalars(select(queue.positions.c.entity_id).where(
        queue.positions.c.tenant_id == current['tenant_id'],
        queue.positions.c.entity_id > row['cursor_id'])
        .order_by(queue.positions.c.entity_id).limit(limit)))
    _apply(connection, current, _values(connection, current, ids))
    done = len(ids) < limit
    connection.execute(update(replays).where(
        replays.c.tenant_id == current['tenant_id']).values(
            cursor_id=ids[-1] if ids else row['cursor_id'], done=done))
    return max(1, len(ids))


def source_total(connection, current, source_id):
    """Return one exact aggregate only after replay and invalid rows clear."""
    if (type(source_id) is not int or source_id <= 0
            or work_pending(connection, current)):
        raise raw.Unavailable('FLIGHT_BACKLOG_NOT_READY')
    invalid = connection.execute(select(items.c.queue_id).where(
        items.c.tenant_id == current['tenant_id'],
        items.c.source_id == source_id, items.c.valid.is_(False)).limit(1)).first()
    if invalid:
        raise raw.Unavailable('FLIGHT_BACKLOG_INPUT_INCOMPATIBLE')
    row = connection.execute(select(totals).where(
        totals.c.tenant_id == current['tenant_id'],
        totals.c.source_id == source_id)).mappings().first()
    if row is None:
        return dict(object_count=0, size_bytes=0, progress_bytes=0,
                    remaining_bytes=0)
    if (row['protocol'] != PROTOCOL
            or any(type(row[name]) is not int or row[name] < 0
                   for name in ('object_count', 'size_bytes',
                                'progress_bytes', 'remaining_bytes'))
            or row['remaining_bytes'] != row['size_bytes'] - row['progress_bytes']):
        raise raw.Unavailable('FLIGHT_BACKLOG_TOTAL_INCOMPATIBLE')
    return {name: row[name] for name in ('object_count', 'size_bytes',
                                         'progress_bytes', 'remaining_bytes')}
