"""Sparse positive-segment candidates, replaced only by the admitted Root.

The board deduplicates positive bytes by queue *within the selected waves*.
Keep wave and queue identities distinct and order by exact (started_at,id),
not surrogate ID. This is an input selector, not the final lane union, queue
admission, or a second consolidator. Historical report order is unchanged.
"""
import json

from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
    String, Table, delete, func, inspect, select, text)

from app import console_completion_inputs as completion
from app.console_read_facts import timestamp

VERSION = 1
KIND = 'transfer_lane_segments'
DIMENSION = 'board:segments'
MAX_PACKET = 2048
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
    return dict(board_lane_version=VERSION) if kind == KIND else {}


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
    return {('wave', payload['w'], DIMENSION): value}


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


def head(view, wave, queue):
    """Latest positive candidate in ONE wave; never collapse cross-wave scope.

    The final board must combine these candidates using its selected-wave
    order and inner queue join. This helper does not claim that a queue still
    exists, nor publish a lane interval or a byte/object total by itself.
    """
    from app import console_source_report_pages as pages, console_read_models as rm
    from app.console_export_report_values import MAX_WAVE_LEDGER
    if type(queue) is not int or not 0 < queue < 2**63:
        raise ValueError('Invalid lane queue identity')
    counts(view, wave)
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
    row = view.connection.execute(select(positives.c.entity_id, positives.c.started_at).where(
        positives.c.tenant_id == view.tenant, positives.c.wave_id == wave, positives.c.queue_id == queue)
        .order_by(positives.c.started_at.desc(), positives.c.entity_id.desc()).limit(1)).first()
    pages._check(view)
    return dict(id=row[0], started_at=timestamp(row[1])) if row else None
