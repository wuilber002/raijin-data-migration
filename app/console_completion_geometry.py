"""Typed, source-owned temporal inputs from the existing Root transaction.

Source-only decisions are intentionally independent of wave-report records:
wave_id may be NULL. No provider Text, report body or credential is copied.
Readers stay closed until an explicit bounded metadata replay has drained.
"""

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer,
    MetaData, String, Table, delete, select, tuple_, update)

from app import console_completion_windows as windows

VERSION = 1
KINDS = frozenset({'transfer_lane_segments', 'transfer_dispatch_batches'})
metadata = MetaData()
rows = Table('console_completion_geometry', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('entity_type', String(64), primary_key=True),
    Column('entity_id', BigInteger, primary_key=True), Column('source_id', BigInteger),
    Column('wave_id', BigInteger), Column('queue_item_id', BigInteger), Column('protocol', Integer, nullable=False),
    Column('valid', Boolean, nullable=False), Column('started_at', DateTime(timezone=True), nullable=False),
    Column('completed_at', DateTime(timezone=True)), Column('bytes_transferred', BigInteger),
    Index('ix_console_completion_source_time', 'tenant_id', 'entity_type', 'source_id', 'started_at', 'entity_id'))
_incompatible = (rows.c.protocol != VERSION) | rows.c.source_id.is_(None)
Index('ix_console_completion_incompatible', rows.c.tenant_id, rows.c.entity_type, rows.c.entity_id,
    postgresql_where=_incompatible, sqlite_where=_incompatible)
replays = Table('console_completion_replays', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('entity_type', String(64), primary_key=True),
    Column('protocol', Integer, nullable=False), Column('root_generation', String(32), nullable=False),
    Column('cursor_id', BigInteger, nullable=False), Column('ceiling_id', BigInteger, nullable=False),
    Column('enumerated', Boolean, nullable=False), Column('done', Boolean, nullable=False))


def _check(connection, current, kind, limit):
    from app import console_wave_report_frames as frames
    if type(kind) is not str or kind not in KINDS or type(limit) is not int or not 1 <= limit <= windows.MAX_PAGE:
        raise ValueError('Invalid completion geometry page')
    frames._check(connection, current)


def _key(table, current, kind):
    return table.c.tenant_id == current['tenant_id'], table.c.entity_type == kind


def _control(connection, current, kind):
    return connection.execute(select(replays).where(*_key(replays, current, kind))).mappings().first()


def sync(connection, current, changes):
    """Root's existing ledger flush owns this numeric index in the same TX."""
    from app import console_read_models as rm, console_report_records as records
    selected = {key: value for key, value in changes.items() if key[0] in KINDS}
    if not selected:
        return
    rm.failure_groups._owned(connection, current)
    future = set(connection.execute(select(rows.c.entity_type, rows.c.entity_id).where(
        rows.c.tenant_id == current['tenant_id'], rm.entity_predicate(rows, selected), rows.c.protocol != VERSION)))
    protected = {kind for kind in KINDS if (row := _control(connection, current, kind)) and row['protocol'] != VERSION}
    output, removed = [], []
    for (kind, identity), payload in selected.items():
        if (kind, identity) in future or kind in protected:
            continue  # Old code must not overwrite/delete future metadata.
        if not payload:
            removed.append((kind, identity))
            continue
        record = payload.get('report_record') if payload.get('report_record_version') == records.VERSION else None
        fields = record['fields'] if record else {}
        source, queue_id = payload.get('s'), payload.get('report_queue_item_id')
        source = source if type(source) is int and 0 < source < 2**63 else None
        queue_id = queue_id if type(queue_id) is int and 0 < queue_id < 2**63 else None
        output.append(dict(tenant_id=current['tenant_id'], entity_type=kind, entity_id=identity, source_id=source,
            wave_id=payload.get('w'), queue_item_id=queue_id, protocol=VERSION,
            valid=bool(record and source is not None and (kind != 'transfer_lane_segments' or queue_id is not None)),
            started_at=rm.facts.timestamp(fields.get('started_at')) or records.EPOCH,
            completed_at=rm.facts.timestamp(fields.get('completed_at')), bytes_transferred=fields.get('bytes_transferred')))
    if output:
        rm._upsert(connection, rows, output, ('tenant_id', 'entity_type', 'entity_id'),
            ('source_id', 'wave_id', 'queue_item_id', 'protocol', 'valid', 'started_at', 'completed_at', 'bytes_transferred'),
            bulk_parameters=True)
    if removed:
        connection.execute(delete(rows).where(rows.c.tenant_id == current['tenant_id'], rm.entity_predicate(rows, removed)))


def ready(connection, current, kind):
    from app import console_read_models as rm
    row = _control(connection, current, kind)
    if (not row or row['protocol'] != VERSION or row['root_generation'] != current['generation']
            or not row['done'] or not row['enumerated'] or not current['baseline_complete']):
        return False
    if connection.scalar(select(rows.c.entity_id).where(*_key(rows, current, kind), _incompatible).limit(1)) is not None:
        return False
    return True  # After initial coverage, read one coherent applied point.


def request_replay(connection, current, kind, *, limit=100):
    """Enqueue a finite ledger-PK page, preserving bootstrap and future protocols.

    No input Text/original is read here. The ordinary consumer resolves rows
    later. Frozen ceiling, enqueue and cursor share the caller's transaction.
    Completion also requires that the admitted lane has drained those inputs.
    """
    from app import console_read_models as rm
    _check(connection, current, kind, limit)
    if current['state'] != 'SHADOW' or not current['baseline_complete'] or not current['capture_enabled']:
        raise rm.ProjectionUnavailable('Replay de geometria aguarda baseline/captura consolidados.')
    row = _control(connection, current, kind)
    if row and (row['protocol'] != VERSION or row['root_generation'] != current['generation']):
        raise rm.ProjectionUnavailable('Protocolo/geração de replay incompatível; metadados preservados.')
    if row and row['done']:
        return 0  # Ordinary traffic must not reopen a completed coverage pass.
    if row is None:
        ceiling = connection.scalar(select(rm.ledger.c.entity_id).where(*_key(rm.ledger, current, kind))
            .order_by(rm.ledger.c.entity_id.desc()).limit(1)) or 0
        connection.execute(replays.insert().values(tenant_id=current['tenant_id'], entity_type=kind, protocol=VERSION,
            root_generation=current['generation'], cursor_id=0, ceiling_id=ceiling, enumerated=False, done=False))
        row = _control(connection, current, kind)
    identities = []
    if not row['enumerated']:
        identities = list(connection.scalars(select(rm.ledger.c.entity_id).where(*_key(rm.ledger, current, kind),
            rm.ledger.c.entity_id > row['cursor_id'], rm.ledger.c.entity_id <= row['ceiling_id'])
            .order_by(rm.ledger.c.entity_id).limit(limit)))
        if identities:
            at = rm.now()
            rm._upsert(connection, rm.changes, [dict(tenant_id=current['tenant_id'], entity_type=kind,
                entity_id=identity, bootstrap=False, queued_at=at, changed_at=at) for identity in identities],
                ('tenant_id', 'entity_type', 'entity_id'), ('changed_at',), bulk_parameters=True)
        connection.execute(update(replays).where(*_key(replays, current, kind)).values(
            cursor_id=identities[-1] if identities else row['cursor_id'], enumerated=len(identities) < limit))
    pending = connection.scalar(select(rm.changes.c.entity_id).where(
        rm.changes.c.tenant_id.in_(rm.failure_groups._input_tenants(current)),
        rm.changes.c.entity_type == kind).limit(1)) is not None
    updated = _control(connection, current, kind)
    connection.execute(update(replays).where(*_key(replays, current, kind)).values(done=updated['enumerated'] and not pending))
    _check(connection, current, kind, limit)
    return len(identities)


def page(connection, current, source, kind, *, after=None, limit=100):
    """Root-only ordered geometry. Open ends need the original fallback later."""
    from app import console_read_models as rm
    if type(source) is not int or not 0 < source < 2**63:
        raise ValueError('Invalid completion geometry source')
    if after is not None and (not isinstance(after, tuple) or len(after) != 2 or type(after[1]) is not int
            or not 0 < after[1] < 2**63 or windows._time(after[0]) is None):
        raise ValueError('Invalid completion geometry cursor')
    _check(connection, current, kind, limit)
    if not rm.scopes.source_allowed(connection, source):
        raise rm.ProjectionUnavailable('Source fora da cobertura do consolidador.')
    if not ready(connection, current, kind):
        raise rm.ProjectionUnavailable('Geometria aguarda replay explícito e aplicação dos metadados.')
    query = select(rows).where(*_key(rows, current, kind), rows.c.source_id == source)
    if after is not None:
        query = query.where(tuple_(rows.c.started_at, rows.c.entity_id) > (windows._time(after[0]), after[1]))
    selected = list(connection.execute(query.order_by(rows.c.started_at, rows.c.entity_id).limit(limit+1)).mappings())
    if any(row['valid'] is not True for row in selected[:limit]):
        raise rm.ProjectionUnavailable('Metadados de geometria incompatíveis; necessária revisão administrativa.')
    items = [dict(entity_id=row['entity_id'], wave_id=row['wave_id'], queue_item_id=row['queue_item_id'],
        started_at=windows._time(row['started_at']), completed_at=windows._time(row['completed_at']),
        bytes_transferred=row['bytes_transferred']) for row in selected[:limit]]
    _check(connection, current, kind, limit)
    return dict(items=items, next_after=(items[-1]['started_at'], items[-1]['entity_id']) if len(selected) > limit else None)
