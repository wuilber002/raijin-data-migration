"""Sparse positive-segment candidates, replaced only by the admitted Root.

The board deduplicates positive bytes by queue *within the selected waves*.
Keep wave and queue identities distinct and order by exact (started_at,id),
not surrogate ID. This is an input selector, not the final lane union, queue
admission, or a second consolidator. Historical report order is unchanged.
"""
import json

from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
    String, Table, delete, func, inspect, select, text, tuple_)

from app import console_completion_inputs as completion
from app.console_read_facts import timestamp

VERSION = 1
KIND = 'transfer_lane_segments'
DIMENSION = 'board:segments'
EXPIRY_DIMENSION = 'board:segment-expiry'
MAX_PACKET = 2048
MAX_PAGE = 8  # SQL-bounded report + 3 dependency packets stay below 11MiB.
MAX_LEDGER = 65536
metadata = MetaData()
positives = Table('console_flight_positive_segments', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('entity_id', BigInteger, primary_key=True),
    Column('source_id', BigInteger, nullable=False),
    Column('wave_id', BigInteger, nullable=False),
    Column('queue_id', BigInteger, nullable=False),
    Column('started_at', DateTime(timezone=True), nullable=False),
    Index('ix_flight_positive_wave_queue', 'tenant_id', 'wave_id', 'queue_id', 'started_at', 'entity_id'),
    Index('ix_flight_positive_source', 'tenant_id', 'source_id', 'entity_id'))


def preflight(connection, *, mandatory=False):
    inspector = inspect(connection)
    if not inspector.has_table(positives.name):
        if mandatory: raise ValueError('Positive lane selector is absent')
        return False
    columns = {column['name']:column for column in inspector.get_columns(positives.name)}
    if (set(columns) != set(positives.c.keys()) or set(inspector.get_pk_constraint(positives.name)['constrained_columns'])
            != {'tenant_id', 'entity_id'}):
        raise ValueError('Positive lane selector is incompatible')
    for expected in positives.c:
        column = columns[expected.name]
        actual, wanted = column['type'], expected.type
        compatible = isinstance(actual, type(wanted))
        if isinstance(wanted, BigInteger) and connection.dialect.name == 'sqlite':
            compatible = isinstance(actual, Integer)
        if isinstance(wanted, String): compatible = compatible and actual.length == wanted.length
        if isinstance(wanted, DateTime) and connection.dialect.name == 'postgresql':
            compatible = compatible and actual.timezone
        if not compatible or column['nullable'] != expected.nullable:
            raise ValueError('Positive lane selector field is incompatible')
    indices = {index['name']:index['column_names'] for index in inspector.get_indexes(positives.name)}
    if any(indices.get(index.name) != [column.name for column in index.columns] for index in positives.indexes):
        raise ValueError('Positive lane selector index is incompatible')
    return True


def install(connection):
    inspector = inspect(connection)
    revision = connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) \
        if inspector.has_table('raijin_schema_revisions') else 0
    if not preflight(connection, mandatory=(revision or 0) >= 112):
        metadata.create_all(connection)


def known(payload):
    return bool(payload and type(payload.get('board_lane_version')) is int
        and payload['board_lane_version'] == VERSION)


def encode(kind, row):
    if kind != KIND:
        return {}
    value = dict(board_lane_version=VERSION)
    if 'nearest_expiry_at' in row:
        try:
            expiry = dict(at=completion._field(row['nearest_expiry_at'],'time?'))
        except (ValueError, TypeError, OverflowError):
            expiry = None  # Known invalid is not an absent/unknown protocol.
        value.update(board_lane_expiry_version=1, board_lane_expiry=expiry)
    return value


def expiry_known(value):
    return bool(value and type(value.get('board_lane_expiry_version')) is int
        and value['board_lane_expiry_version'] == 1)


def expiry(value):
    if not expiry_known(value):
        raise completion.InputUpgradePending('Board lane expiry replay pending')
    item = value.get('board_lane_expiry')
    if (type(item) is not dict or set(item) != {'at'} or item['at'] is not None
            and (type(item['at']) is not str or len(item['at']) > 48 or timestamp(item['at']) is None)):
        raise ValueError('Invalid board lane expiry')
    return timestamp(item['at'])


def packet(payload):
    value = completion.packet(KIND, payload)
    if value['source_id'] != payload.get('s') or value['wave_id'] != payload.get('w'):
        raise ValueError('Positive lane ownership disagrees')
    return value


def contributions(payload):
    if not known(payload) or payload.get('w') is None:
        return {}
    value = dict(objects=1)
    try:
        item = packet(payload)
        value['positive_segments'] = int(item['bytes_transferred'] > 0)
    except (ValueError, TypeError, KeyError, OverflowError):
        value['invalid_objects'] = 1
    result = {('wave', payload['w'], DIMENSION): value}
    if expiry_known(payload):
        coverage = dict(objects=1)
        try:expiry(payload)
        except (ValueError, TypeError, KeyError, OverflowError):coverage['invalid_objects']=1
        result[('wave',payload['w'],EXPIRY_DIMENSION)]=coverage
    return result


def sync(connection, current, changes):
    from app import console_read_models as rm
    selected = {identity:value for (kind, identity), value in changes.items() if kind == KIND}
    if not selected: return
    rm.failure_groups._owned(connection, current)
    rows, removed = [], []
    for identity, value in selected.items():
        try:
            item = packet(value) if known(value) and value.get('w') is not None else None
        except (ValueError, TypeError, KeyError, OverflowError):
            item = None  # The compensable invalid counter blocks publication.
        if item is None or item['bytes_transferred'] <= 0:
            removed.append(identity)
        else:
            rows.append(dict(tenant_id=current['tenant_id'], entity_id=identity,
                source_id=item['source_id'], wave_id=item['wave_id'], queue_id=item['queue_item_id'],
                started_at=timestamp(item['started_at'])))
    if rows:
        rm._upsert(connection, positives, rows, ('tenant_id', 'entity_id'),
            ('source_id', 'wave_id', 'queue_id', 'started_at'), bulk_parameters=True)
    if removed:
        connection.execute(delete(positives).where(positives.c.tenant_id == current['tenant_id'],
            positives.c.entity_id.in_(removed)))


def counts(view, wave):
    """Bounded metadata coverage; no zero inferred from an unpopulated index."""
    from app import console_read_models as rm, console_read_facts as facts
    from app import console_source_report_pages as pages, console_report_statistics as statistics
    from app.console_flight_board_inputs import InputsPending
    current = pages._check(view)
    if not current['baseline_complete'] or not current['capture_enabled'] or current['state'] != 'SHADOW':
        raise InputsPending(KIND)
    if type(wave) is not int or not 0 < wave < 2**63:
        raise ValueError('Invalid lane wave identity')
    for table, done in ((rm.bootstrap, 'enumerated'), (facts.checkpoint, 'done')):
        if view.connection.scalar(select(table.c[done]).where(table.c.tenant_id == view.tenant,
                table.c.entity_type == KIND)) is not True:
            raise InputsPending(KIND)
    def cell(dimension, allowed, *, allow_invalid=False):
        table = rm.cells
        raw = view.connection.scalar(select(func.substr(table.c.metrics_json, 1, MAX_PACKET+1)).where(
            table.c.tenant_id == view.tenant, table.c.scope_type == 'wave', table.c.scope_id == wave,
            table.c.dimension == dimension))
        try:
            value = json.loads(raw) if raw is not None else {}
            if (type(value) is not dict or not set(value) <= allowed
                    or raw is not None and (len(raw) > MAX_PACKET or not value.get('objects'))
                    or any(type(item) is not int or not 0 <= item < 2**127 for item in value.values())
                    or max(value.get('invalid_objects', 0), value.get('positive_segments', 0)) > value.get('objects', 0)
                    or not allow_invalid and value.get('invalid_objects', 0)):
                raise ValueError('Invalid lane counter')
            return value
        except (ValueError, TypeError, RecursionError) as error:
            raise rm.ProjectionUnavailable('Metadados da lane incompatíveis; nenhum histórico foi consultado.') from error
    # Invalid unrelated request/report values do not invent zero candidates.
    total = cell('report:'+KIND, {'objects', 'invalid_objects', *statistics.FIELDS[KIND]}, allow_invalid=True).get('objects', 0)
    covered = cell(DIMENSION, {'objects', 'invalid_objects', 'positive_segments'})
    if covered.get('objects', 0) < total: raise InputsPending(KIND)
    if covered.get('objects', 0) != total:
        raise rm.ProjectionUnavailable('Cobertura da lane incompatível.')
    if total == 0 and view.connection.scalar(select(facts.facts.c.entity_id).where(
            facts.facts.c.tenant_id == view.tenant, facts.facts.c.entity_type == KIND,
            facts.facts.c.wave_id == wave).order_by(facts.facts.c.entity_id).limit(1)) is not None:
        # An old/missing counter cell cannot certify an empty history while
        # the already-applied temporal catalog knows a segment of this wave.
        raise InputsPending(KIND)
    pages._check(view)
    return dict(segments=total, positive_segments=covered.get('positive_segments', 0))


def _source(view, wave):
    from app import console_read_models as rm
    from app.console_export_report_values import MAX_WAVE_LEDGER
    raw = view.connection.scalar(select(func.substr(rm.ledger.c.payload_json, 1, MAX_WAVE_LEDGER+1)).where(
        rm.ledger.c.tenant_id == view.tenant, rm.ledger.c.entity_type == 'waves', rm.ledger.c.entity_id == wave))
    try:
        if raw is None or len(raw) > MAX_WAVE_LEDGER: raise ValueError('Unknown lane wave')
        source = json.loads(raw)['s']
        if type(source) is not int or not 0 < source < 2**63: raise ValueError('Unknown lane source')
    except (ValueError, TypeError, KeyError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Wave da lane fora da cobertura aplicada.') from error
    if not rm.scopes.source_allowed(view.connection, source):
        raise rm.ProjectionUnavailable('Wave da lane fora da cobertura aplicada.')
    return source


def head(view, wave, queue):
    """Latest positive candidate in ONE wave; never collapse cross-wave scope.

    The final board must combine these candidates using its selected-wave
    order and inner queue join. This helper does not claim that a queue still
    exists, nor publish a lane interval or a byte/object total by itself.
    """
    from app import console_source_report_pages as pages
    if type(queue) is not int or not 0 < queue < 2**63:
        raise ValueError('Invalid lane queue identity')
    counts(view, wave)
    _source(view, wave)
    row = view.connection.execute(select(positives.c.entity_id, positives.c.started_at).where(
        positives.c.tenant_id == view.tenant, positives.c.wave_id == wave, positives.c.queue_id == queue)
        .order_by(positives.c.started_at.desc(), positives.c.entity_id.desc()).limit(1)).first()
    pages._check(view)
    return dict(id=row[0], started_at=timestamp(row[1])) if row else None


def _packets(view, kind, identities):
    """One bounded batch of applied PKs, returning explicit absent identities."""
    from app import console_read_models as rm
    values = dict.fromkeys(identities)
    if not values:
        return values
    table = rm.ledger
    for identity, raw in view.connection.execute(select(table.c.entity_id,
            func.substr(table.c.payload_json, 1, MAX_LEDGER+1)).where(table.c.tenant_id == view.tenant,
                table.c.entity_type == kind, table.c.entity_id.in_(values))):
        try:
            if type(raw) is not str or len(raw) > MAX_LEDGER:
                raise ValueError('Oversized board lane dependency')
            value = json.loads(raw)
            item = completion.packet(kind, value)
            if item['source_id'] != value.get('s') or item['wave_id'] != value.get('w'):
                raise ValueError('Board lane dependency owner mismatch')
            if kind == KIND and not known(value):
                raise ValueError('Board lane dependency replay pending')
            # Never expose the rest of a ledger body to the lane compositor.
            values[identity] = dict(completion_input_version=completion.VERSION, completion_input=item)
        except (ValueError, TypeError, KeyError, RecursionError, OverflowError) as error:
            raise rm.ProjectionUnavailable('Dependência da lane inválida; nenhum original foi consultado.') from error
    return values


def segment_page(view, wave, *, cursor=None, limit=MAX_PAGE):
    """One applied-point unit, NOT a cross-transaction snapshot/certificate.

    The temporal index pays every physical segment, including queue orphans;
    filtering joined rows before LIMIT could walk arbitrary history. Queue
    and outer-object dependencies are fixed PK batches from the SAME ledger.
    Caller must freeze these inputs, membership and total before combining
    different units, and commit this cursor with its output. GETs must never
    use this helper. A short/missing index cannot certify an empty history.
    """
    from app import console_read_models as rm, console_report_records as records
    from app import console_source_report_pages as pages
    current = pages._check(view)
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE:
        raise ValueError('Invalid board lane page budget')
    if cursor is None:
        position, consumed = None, 0
    else:
        if (type(cursor) is not dict or set(cursor) != {'protocol','tenant','generation','wave_id','after','consumed'}
                or type(cursor['protocol']) is not int or cursor['protocol'] != 1
                or cursor['tenant'] != view.tenant or cursor['generation'] != current['generation']
                or type(cursor['wave_id']) is not int or cursor['wave_id'] != wave
                or type(cursor['consumed']) is not int or not 0 < cursor['consumed'] < 2**127
                or type(cursor['after']) is not dict or set(cursor['after']) != {'at', 'id'}
                or type(cursor['after']['id']) is not int or not 0 < cursor['after']['id'] < 2**63
                or type(cursor['after']['at']) is not str or len(cursor['after']['at']) > 48):
            raise ValueError('Invalid board lane page cursor')
        position, consumed = cursor['after'], cursor['consumed']
        if timestamp(position['at']) is None:
            raise ValueError('Missing board lane page timestamp')
    total = counts(view, wave)['segments']
    _source(view, wave)
    table = records.records
    query = select(table.c.entity_id, table.c.wave_id, table.c.order_at,
        func.substr(table.c.payload_json, 1, records.MAX_PACKET+1).label('body')).where(
            table.c.tenant_id == view.tenant, table.c.entity_type == KIND, table.c.wave_id == wave)
    if position is not None:
        query = query.where(tuple_(table.c.order_at, table.c.entity_id)
            > tuple_(timestamp(position['at']), position['id']))
    rows = list(view.connection.execute(query.order_by(table.c.order_at, table.c.entity_id).limit(limit)).mappings())
    seen = consumed+len(rows)
    if seen > total or len(rows) < limit and seen != total:
        raise rm.ProjectionUnavailable('Índice da lane incompleto; nenhum prefixo foi publicado como histórico completo.')
    segments = _packets(view, KIND, [row['entity_id'] for row in rows])
    items = []
    for row in rows:
        stored = segments[row['entity_id']]
        if stored is None:
            raise rm.ProjectionUnavailable('Segmento da lane ausente no ponto aplicado.')
        item = completion.packet(KIND, stored)
        report = records._decode(KIND, row)
        if (item['wave_id'] != wave or timestamp(item['started_at']) != timestamp(report.started_at)
                or timestamp(item['completed_at']) != timestamp(report.completed_at)
                or item['bytes_transferred'] != report.bytes_transferred):
            raise rm.ProjectionUnavailable('Ordem e metadados da lane divergem no ponto aplicado.')
        items.append(dict(id=row['entity_id'], wave_id=wave, queue_item_id=item['queue_item_id'],
            started_at=item['started_at'], completed_at=item['completed_at'],
            bytes_transferred=item['bytes_transferred'], nearest_expiry_at=report.nearest_expiry_at))
    queues = _packets(view, 'transfer_queue_items', sorted({item['queue_item_id'] for item in items}))
    object_ids = sorted({value['completion_input']['object_id'] for value in queues.values() if value is not None})
    objects = _packets(view, 'objects', object_ids)
    after = dict(at=timestamp(rows[-1]['order_at']).isoformat(), id=rows[-1]['entity_id']) if rows else position
    pages._check(view)
    return dict(items=items, queues=queues, objects=objects, total_segments=total,
        cursor=dict(protocol=1,tenant=view.tenant,generation=current['generation'],wave_id=wave,
            after=after,consumed=seen) if after is not None else None, done=len(rows) < limit)
