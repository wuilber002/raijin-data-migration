"""Bounded, transactional inventory accounting owned by discovery ingestion.

Not a console consolidator: these receipts advance with the same transaction as
the object mutations and S3/file cursor. Old caches are never trusted implicitly.
Only the first uncertified inventory needs a paced keyset baseline; completion
copies a small class vector, without scanning objects.
"""
import json

from sqlalchemy import BigInteger, Boolean, Column, Integer, MetaData, String, Table, Text
from sqlalchemy import and_, delete, insert, inspect, select, tuple_, update


metadata = MetaData()
receipts = Table('discovery_inventory_statistics', metadata,
    Column('source_id', Integer, primary_key=True),
    Column('job_id', BigInteger, nullable=True),
    Column('baseline_complete', Boolean, nullable=False),
    Column('certified', Boolean, nullable=False),
    Column('cursor_key', String(1024), nullable=True),
    Column('cursor_id', BigInteger, nullable=False),
    Column('classes_json', Text, nullable=False))
PAGE_ROWS = 500
MAX_CLASSES = 256
MAX_VECTOR_BYTES = 65536


def register_tables(target):
    receipts.to_metadata(target)


def preflight(connection, *, mandatory=False):
    inspector = inspect(connection)
    if not inspector.has_table(receipts.name):
        if mandatory:
            raise ValueError('Discovery statistics receipt is absent')
        return
    columns = {column['name']: column for column in inspector.get_columns(receipts.name)}
    if set(columns) != set(receipts.c.keys()):
        raise ValueError('Discovery statistics receipt is incompatible')
    if inspector.get_pk_constraint(receipts.name)['constrained_columns'] != ['source_id']:
        raise ValueError('Discovery statistics ownership is incompatible')
    for expected in receipts.c:
        actual = columns[expected.name]
        compatible = isinstance(actual['type'], type(expected.type))
        if isinstance(expected.type, BigInteger) and connection.dialect.name == 'sqlite':
            compatible = isinstance(actual['type'], Integer)
        if type(expected.type) is Integer:
            compatible = isinstance(actual['type'], Integer) and not isinstance(actual['type'], BigInteger)
        if isinstance(expected.type, String):
            compatible = compatible and actual['type'].length == expected.type.length
        if not compatible or actual['nullable'] != expected.nullable:
            raise ValueError('Discovery statistics field is incompatible')


def invalidate(session, source_id):
    """Every independent numeric inventory writer invalidates in its own tx."""
    session.execute(delete(receipts).where(receipts.c.source_id == source_id))


def _read(session, source_id):
    return session.execute(select(receipts).where(receipts.c.source_id == source_id)).mappings().one_or_none()


def _vector(raw):
    if len(raw.encode('utf-8')) > MAX_VECTOR_BYTES:
        raise ValueError('Discovery class vector exceeds budget')
    value = json.loads(raw)
    if not isinstance(value, dict) or len(value) > MAX_CLASSES:
        raise ValueError('Discovery class vector is incompatible')
    for key, pair in value.items():
        if (not isinstance(key, str) or len(key) > 128 or not isinstance(pair, list) or len(pair) != 2
                or any(type(number) is not int or number < 0 for number in pair)):
            raise ValueError('Discovery class vector is incompatible')
    return value


def _encode(value):
    raw = json.dumps(value, sort_keys=True, separators=(',', ':'))
    _vector(raw)
    return raw


def _add(value, storage_class, count, size):
    key = str(storage_class or 'UNKNOWN').upper()
    pair = value.setdefault(key, [0, 0])
    pair[0] += count
    pair[1] += size
    if pair == [0, 0]:
        del value[key]


def prepare(session, source, job):
    """Caller owns source/job locks; no inventory read or commit here."""
    row = _read(session, source.id)
    identity = job.id if job else None
    if not row or not (row['certified'] or (row['job_id'] == identity and row['baseline_complete'])):
        indices = inspect(session.connection()).get_indexes('objects')
        if not any(index['column_names'] == ['source_id', 'object_key', 'id'] and
                   index.get('dialect_options', {}).get('postgresql_where') is None and
                   index.get('dialect_options', {}).get('sqlite_where') is None and
                   index.get('dialect_options', {}).get('postgresql_using') in (None, 'btree')
                   for index in indices):
            raise RuntimeError('Discovery baseline requires the existing (source_id, object_key, id) index; no inventory scan or automatic index build was attempted')
    if row and row['job_id'] == identity and not row['certified']:
        return
    if row and row['certified']:
        session.execute(update(receipts).where(receipts.c.source_id == source.id).values(
            job_id=identity, certified=False, baseline_complete=True))
    else:
        invalidate(session, source.id)
        session.execute(insert(receipts).values(source_id=source.id, job_id=identity,
            certified=False, baseline_complete=False, cursor_key=None, cursor_id=0, classes_json='{}'))


def baseline_page(session, source, job, objects):
    """At most 500 physical rows, including historical revisions before filter.

    The existing (source_id, object_key, id) index supports this seek. Filtering
    current revisions after LIMIT avoids walking millions of superseded rows in
    one SQL statement. Same-source independent inventory writers are excluded
    for the entire active job, including resource/maintenance holds.
    """
    row = _owned(session, source.id, job)
    if row['baseline_complete']:
        return True
    condition = objects.c.source_id == source.id
    if row['cursor_key'] is not None:
        condition = and_(condition, tuple_(objects.c.object_key, objects.c.id) >
                         tuple_(row['cursor_key'], row['cursor_id']))
    page = session.execute(select(objects.c.id, objects.c.object_key, objects.c.is_current_revision,
        objects.c.storage_class, objects.c.size_bytes).where(condition)
        .order_by(objects.c.object_key, objects.c.id).limit(PAGE_ROWS)).all()
    value = _vector(row['classes_json'])
    for item in page:
        if item.is_current_revision:
            _add(value, item.storage_class, 1, int(item.size_bytes))
    done = len(page) < PAGE_ROWS
    session.execute(update(receipts).where(receipts.c.source_id == source.id).values(
        classes_json=_encode(value), baseline_complete=done,
        cursor_key=page[-1].object_key if page else row['cursor_key'],
        cursor_id=page[-1].id if page else row['cursor_id']))
    return done


def _owned(session, source_id, job):
    row = _read(session, source_id)
    if not row or row['job_id'] != (job.id if job else None) or row['certified']:
        raise ValueError('Discovery statistics checkpoint is not owned by this job')
    return row


def apply(session, source_id, job, deltas):
    row = _owned(session, source_id, job)
    if not row['baseline_complete']:
        raise ValueError('Discovery statistics baseline is incomplete')
    value = _vector(row['classes_json'])
    for storage_class, count, size in deltas:
        _add(value, storage_class, count, size)
    session.execute(update(receipts).where(receipts.c.source_id == source_id).values(classes_json=_encode(value)))


def finish(session, source, job):
    row = _owned(session, source.id, job)
    if not row['baseline_complete']:
        raise ValueError('Discovery statistics baseline is incomplete')
    value = _vector(row['classes_json'])
    classes = [dict(storage_class=key, objects=pair[0], bytes=pair[1]) for key, pair in sorted(value.items())]
    source.discovery_inventory_objects = sum(item['objects'] for item in classes)
    source.discovery_size_bytes = sum(item['bytes'] for item in classes)
    source.discovery_storage_classes_json = json.dumps(classes, sort_keys=True)
    session.execute(update(receipts).where(receipts.c.source_id == source.id).values(certified=True))


def account_merge(session, source_id, job, deltas):
    row = _read(session, source_id)
    if job and row and row['job_id'] == job.id and not row['certified']:
        apply(session, source_id, job, deltas)
    else:
        invalidate(session, source_id)
