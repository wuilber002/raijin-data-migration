"""Five detailed legacy CSV contracts over one read-only native snapshot.

No HTTP execution, admission, aggregate read model or artifact publication.
Normal rows use a server cursor and bounded inline projections; only overflow
cells make indexed fragment queries, on that SAME snapshot. There is no
business-sized cap on Text cells and no Python list of all objects/events.
"""
from dataclasses import dataclass
import csv
import io
from urllib.parse import quote, quote_from_bytes

from sqlalchemy import BigInteger, Boolean, Column, DateTime, Integer, MetaData, String, Table, Text, func, literal, select
from sqlalchemy.dialects.postgresql import aggregate_order_by

from app import console_export_pg_cells as cells, console_export_pg_point as point
from app.console_export_pg_snapshot import Unavailable


INLINE_CHARS = 4096
BATCH_ROWS = 128
CHUNK_BYTES = 65536
# Exactly Python str.isspace(), including the C0 separators stripped by the
# existing source-prefix normalizer. SQL's one-argument btrim is NOT equivalent.
WHITESPACE = '\t\n\v\f\r\x1c\x1d\x1e\x1f \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000'
HEADERS = {
    'source-inventory': ('object_key', 'destination_object_key', 'version_id', 'size_bytes', 'etag',
        'storage_class', 'archive_status', 'last_modified', 'state', 'delivery_evidence',
        'delivery_evidence_at', 'wave_id', 'metadata_json', 'tags_json'),
    'project-inventory': ('project', 'source', 's3_bucket', 'aws_region', 's3_prefixes', 'destination_bucket',
        'destination_prefix', 'object_key', 'destination_object_key', 'version_id', 'size_bytes',
        'storage_class', 'state', 'wave_id'),
    'tasks': ('id', 'wave_id', 'kind', 'state', 'attempts', 'available_at', 'lease_expires_at', 'worker_id', 'error'),
    'events': ('id', 'created_at', 'kind', 'source_name', 'source_id', 'wave_name', 'wave_id', 'message'),
}

# Read projections only, NOT installation metadata. Importing a dedicated
# exporter must not import the web application, its ORM bootstrap or SDKs.
# Tests compare these field types with the application's actual models.
_projection_metadata = MetaData()
TABLES = {
    'projects': Table('migration_projects', _projection_metadata,
        Column('id', BigInteger), Column('name', String(128))),
    'sources': Table('sources', _projection_metadata, Column('id', Integer), Column('name', String(128)),
        Column('s3_bucket', String(255)), Column('s3_prefix', String(1024)), Column('aws_region', String(64)),
        Column('destination_bucket', String(255)), Column('destination_prefix', String(1024)),
        Column('migration_project_id', BigInteger)),
    'prefixes': Table('source_prefixes', _projection_metadata,
        Column('source_id', Integer), Column('prefix', String(1024))),
    'objects': Table('objects', _projection_metadata, Column('id', BigInteger), Column('source_id', Integer),
        Column('is_current_revision', Boolean), Column('object_key', String(2048)),
        Column('destination_object_key', String(2048)), Column('version_id', String(1024)), Column('size_bytes', BigInteger),
        Column('etag', String(128)), Column('storage_class', String(64)), Column('archive_status', String(32)),
        Column('last_modified', DateTime(timezone=True)), Column('state', String(32)),
        Column('delivery_integrity_status', String(32)), Column('delivery_integrity_verified_at', DateTime(timezone=True)),
        Column('wave_id', BigInteger), Column('metadata_json', Text), Column('tags_json', Text)),
    'waves': Table('waves', _projection_metadata,
        Column('id', BigInteger), Column('source_id', Integer), Column('name', String(128))),
    'recovery': Table('wave_recovery_snapshots', _projection_metadata,
        Column('wave_id', BigInteger), Column('manifest_csv', Text)),
    'tasks': Table('tasks', _projection_metadata, Column('id', BigInteger), Column('wave_id', BigInteger),
        Column('kind', String(32)), Column('state', String(16)), Column('attempts', Integer),
        Column('available_at', DateTime(timezone=True)), Column('lease_expires_at', DateTime(timezone=True)),
        Column('worker_id', String(128)), Column('error', Text)),
    'events': Table('events', _projection_metadata, Column('id', BigInteger), Column('source_id', Integer),
        Column('wave_id', BigInteger), Column('created_at', DateTime(timezone=True)),
        Column('kind', String(64)), Column('message', Text)),
}


@dataclass(frozen=True)
class Chunk:
    body: bytes
    rows: int = 0  # Completed DATA records, excluding a header.


def _iso(value):
    return value.isoformat() if value is not None else ''


def _blank_zero(value):
    return value or ''


def _line(values):
    output = io.StringIO(newline='')
    csv.writer(output, lineterminator='\n').writerow(values)
    return output.getvalue().encode('utf-8')


def _field(value):
    value = '' if value is None else str(value)
    body = value.encode('utf-8')
    return b'"' + body.replace(b'"', b'""') + b'"' if any(char in value for char in ',"\n') else body


class _URI:
    def __init__(self, cell):
        self.cell = cell

    def csv_fragments(self):
        # Percent-encoding individual UTF-8 fragments is identical to quote()
        # over the whole key; the resulting alphabet needs no CSV quoting.
        for body in self.cell.fragments():
            yield quote_from_bytes(body, safe='/').encode('ascii')


def _row(values):
    if not any(hasattr(value, 'csv_fragments') for value in values):
        yield Chunk(_line(values), 1)
        return
    for index, value in enumerate(values):
        if index:
            yield Chunk(b',')
        if hasattr(value, 'csv_fragments'):
            for body in value.csv_fragments():
                if body:
                    yield Chunk(body)
        else:
            body = _field(value)
            if body:
                yield Chunk(body)
    yield Chunk(b'\n', 1)


def _scope(snapshot, table, identity, code):
    try:
        return snapshot._bounded_one(select(table.c.id).where(table.c.id == identity))[0]
    except Unavailable as error:
        if str(error) == 'EXPORT_SNAPSHOT_ROW_MISSING':
            raise Unavailable(code) from None
        raise


def _rows(snapshot, base, key, fields, *, prefix=(), manifest=False):
    """fields are (SQL expression, scalar formatter). Only text is fragmented."""
    projection = [key]
    layouts = []
    for expression, formatter in fields:
        start = len(projection)
        if isinstance(expression.type, String):
            bound = min(INLINE_CHARS, expression.type.length or INLINE_CHARS)
            projection.extend((func.substr(expression, 1, bound), func.char_length(expression)))
            layouts.append((start, bound, expression, formatter))
        else:
            projection.append(expression)
            layouts.append((start, None, expression, formatter))
    query = base.with_only_columns(*projection, maintain_column_froms=True)
    batches = snapshot.batches(query, batch_rows=BATCH_ROWS)
    try:
        for batch in batches:
            for selected in batch:
                values = list(prefix)
                for start, bound, expression, formatter in layouts:
                    value = selected[start]
                    if bound is not None and selected[start + 1] is not None and selected[start + 1] > bound:
                        locator = base.with_only_columns(expression, maintain_column_froms=True).order_by(None).where(key == selected[0])
                        value = cells.prepare(snapshot, locator)
                    elif formatter is not None:
                        value = formatter(value)
                    values.append(value)
                if manifest:
                    # Bucket is the prefix, followed by key and nullable version.
                    values[1] = _URI(values[1]) if isinstance(values[1], cells.Cell) else quote(values[1], safe='/')
                    if values[-1] in (None, ''):
                        values.pop()
                yield from _row(values)
    finally:
        batches.close()


def _prefixes(source, prefixes):
    normalized = func.ltrim(func.btrim(func.coalesce(prefixes.c.prefix, ''), WHITESPACE), '/').collate('C')
    unique = select(normalized.label('prefix')).where(prefixes.c.source_id == source).distinct().subquery()
    ordered = select(unique.c.prefix, func.lag(unique.c.prefix).over(order_by=unique.c.prefix.collate('C')).label('previous')).subquery()
    return select(func.string_agg(ordered.c.prefix, aggregate_order_by(literal(';'), ordered.c.prefix.collate('C'))).label('body'),
        func.coalesce(func.bool_or(func.starts_with(ordered.c.prefix, ordered.c.previous)), False).label('overlap')).subquery()


def _project(snapshot, tables, scope):
    project, sources, prefixes, objects = (tables[name] for name in ('projects', 'sources', 'prefixes', 'objects'))
    _scope(snapshot, project, scope, 'EXPORT_PROJECT_NOT_FOUND')
    name = snapshot._bounded_one(select(project.c.name).where(project.c.id == scope))[0]
    yield Chunk(_line(HEADERS['project-inventory']))
    after = None
    while True:
        # One indexed source at a time; do not keep a second server cursor or
        # a project-sized cache of routing/prefix metadata open beside objects.
        page = select(sources.c.id).where(sources.c.migration_project_id == scope)
        if after is not None:
            page = page.where(sources.c.id > after)
        page = page.order_by(sources.c.id).limit(1).subquery()
        found = snapshot._bounded_one(select(func.max(page.c.id)))[0]
        if found is None:
            return
        after = found
        aggregate = _prefixes(found, prefixes)
        legacy = func.ltrim(func.btrim(func.coalesce(sources.c.s3_prefix, ''), WHITESPACE), '/')
        prefix_value = func.coalesce(aggregate.c.body, legacy)
        meta = snapshot._bounded_one(select(sources.c.name, sources.c.s3_bucket, sources.c.aws_region,
            sources.c.destination_bucket, sources.c.destination_prefix,
            func.substr(prefix_value, 1, INLINE_CHARS), func.char_length(prefix_value), aggregate.c.overlap)
            .select_from(sources.join(aggregate, literal(True))).where(sources.c.id == found))
        if meta[7]:
            raise Unavailable('EXPORT_SOURCE_PREFIXES_INVALID')
        prefix_cell = meta[5]
        if meta[6] > INLINE_CHARS:
            prefix_cell = cells.prepare(snapshot, select(prefix_value)
                .select_from(sources.join(aggregate, literal(True))).where(sources.c.id == found))
        destination_prefix = str(meta[4] or '').strip().strip('/')
        if '\x00' in destination_prefix:
            raise Unavailable('EXPORT_SOURCE_PREFIXES_INVALID')
        constant = (name, meta[0], meta[1], meta[2], prefix_cell, meta[3], destination_prefix)
        base = select(objects.c.id).where(objects.c.source_id == found, objects.c.is_current_revision.is_(True))
        base = base.order_by(objects.c.object_key)
        fields = [(objects.c.object_key, None), (_destination(objects), None), (objects.c.version_id, None),
            (objects.c.size_bytes, None), (objects.c.storage_class, None), (objects.c.state, None), (objects.c.wave_id, _blank_zero)]
        yield from _rows(snapshot, base, objects.c.id, fields, prefix=constant)


def _destination(objects):
    return func.coalesce(func.nullif(objects.c.destination_object_key, ''), objects.c.object_key)


class _Records:
    """Bounded record counter for a preserved CSV; never parses a whole field."""
    def __init__(self):
        self.quoted = self.pending_cr = self.content = False

    def feed(self, body, *, final):
        count = 0
        for byte in body:
            if byte == 34:
                self.quoted = not self.quoted
            if not self.quoted and byte in (10, 13):
                count += not (byte == 10 and self.pending_cr)
                self.pending_cr = byte == 13
                self.content = False
            else:
                self.pending_cr = False
                self.content = True
        if final and self.content:
            count += 1
        return count


def _manifest(snapshot, tables, scope):
    waves, sources, objects, recovery = (tables[name] for name in ('waves', 'sources', 'objects', 'recovery'))
    _scope(snapshot, waves, scope, 'EXPORT_WAVE_NOT_FOUND')
    saved = snapshot._bounded_one(select(func.count()).select_from(recovery).where(recovery.c.wave_id == scope))[0]
    if saved:
        cell = cells.prepare(snapshot, select(recovery.c.manifest_csv).where(recovery.c.wave_id == scope))
        count, received = _Records(), 0
        for body in cell.fragments():
            received += len(body)
            yield Chunk(body, count.feed(body, final=received == cell.size_bytes))
        return
    bucket = snapshot._bounded_one(select(sources.c.s3_bucket).select_from(waves.join(sources,
        waves.c.source_id == sources.c.id)).where(waves.c.id == scope))[0]
    base = select(objects.c.id).where(objects.c.wave_id == scope).order_by(objects.c.object_key)
    # Deliberately ALL assigned wave objects, including superseded revisions.
    yield from _rows(snapshot, base, objects.c.id,
        [(objects.c.object_key, None), (objects.c.version_id, None)], prefix=(bucket,), manifest=True)


def _generate(snapshot, kind, scope):
    tables = TABLES
    if kind == 'project-inventory':
        yield from _project(snapshot, tables, scope)
        return
    if kind == 'wave-manifest':
        yield from _manifest(snapshot, tables, scope)
        return
    if kind == 'source-inventory':
        _scope(snapshot, tables['sources'], scope, 'EXPORT_SOURCE_NOT_FOUND')
        table = tables['objects']
        base = select(table.c.id).where(table.c.source_id == scope, table.c.is_current_revision.is_(True)).order_by(table.c.object_key)
        fields = [(table.c.object_key, None), (_destination(table), None), (table.c.version_id, None),
            (table.c.size_bytes, None), (table.c.etag, None), (table.c.storage_class, None),
            (table.c.archive_status, None), (table.c.last_modified, _iso), (table.c.state, None),
            (table.c.delivery_integrity_status, None), (table.c.delivery_integrity_verified_at, _iso),
            (table.c.wave_id, _blank_zero), (table.c.metadata_json, None), (table.c.tags_json, None)]
    elif kind == 'tasks':
        table = tables['tasks']
        base = select(table.c.id).order_by(table.c.id)
        fields = [(table.c.id, None), (table.c.wave_id, None), (table.c.kind, None), (table.c.state, None),
            (table.c.attempts, None), (table.c.available_at, _iso), (table.c.lease_expires_at, _iso),
            (table.c.worker_id, None), (table.c.error, None)]
    else:
        table, sources, waves = (tables[name] for name in ('events', 'sources', 'waves'))
        wave_source = sources.alias('wave_source')
        joined = table.outerjoin(sources, table.c.source_id == sources.c.id).outerjoin(waves,
            table.c.wave_id == waves.c.id).outerjoin(wave_source, waves.c.source_id == wave_source.c.id)
        base = select(table.c.id).select_from(joined).order_by(table.c.created_at.desc(), table.c.id.desc())
        fields = [(table.c.id, None), (table.c.created_at, _iso), (table.c.kind, None),
            (func.coalesce(sources.c.name, wave_source.c.name), None),
            (func.coalesce(sources.c.id, wave_source.c.id), _blank_zero), (waves.c.name, None),
            (table.c.wave_id, _blank_zero), (table.c.message, None)]
    yield Chunk(_line(HEADERS[kind]))
    yield from _rows(snapshot, base, table.c.id, fields)


class Stream:
    """Single-use producer. Only natural EOF plus the final check sets complete."""
    def __init__(self, snapshot, kind, scope):
        if (type(kind) is not str or kind not in point.KINDS or type(scope) is not int
                or not 0 <= scope < 2**63 or (scope == 0) != (kind in {'tasks', 'events'})):
            raise Unavailable('EXPORT_CSV_SCOPE_INVALID')
        self.snapshot, self.kind, self.scope = snapshot, kind, scope
        self.rows = self.size_bytes = 0
        self.complete = self._started = False

    def chunks(self):
        if self._started:
            raise Unavailable('EXPORT_CSV_SINGLE_USE')
        self._started = True
        self.snapshot.check()
        source = _generate(self.snapshot, self.kind, self.scope)
        try:
            for item in source:
                for offset in range(0, len(item.body), CHUNK_BYTES):
                    body = item.body[offset:offset + CHUNK_BYTES]
                    final = offset + len(body) == len(item.body)
                    rows = item.rows if final else 0
                    self.size_bytes += len(body)
                    self.rows += rows
                    yield Chunk(body, rows)
            self.snapshot.check()
            self.complete = True
        finally:
            source.close()
