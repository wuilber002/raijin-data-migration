"""Typed, source-owned temporal inputs from the existing Root transaction.

Source-only decisions are intentionally independent of wave-report records:
wave_id may be NULL. No provider Text, report body or credential is copied.
Readers stay closed until an explicit bounded metadata replay has drained.
"""

import json

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer,
    MetaData, String, Table, Text, delete, func, inspect, select, text, tuple_, update)

from app import console_completion_windows as windows

VERSION = 1
REPLAY_VERSION = 2
MAX_RECEIPT_BYTES = 21001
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
    Column('enumerated', Boolean, nullable=False), Column('done', Boolean, nullable=False),
    Column('waiting_json', Text, nullable=False, server_default=text("'[]'")))


def install(connection):
    """Empty DDL/constant checkpoint repair only; no input enumeration."""
    metadata.create_all(connection)
    if 'waiting_json' not in {column['name'] for column in inspect(connection).get_columns(replays.name)}:
        connection.execute(text("ALTER TABLE console_completion_replays ADD COLUMN waiting_json TEXT NOT NULL DEFAULT '[]'"))
    # Known v1 coverage was conservative but valid once done. An unfinished
    # pass has no per-page receipts, so safely restart its finite old ceiling.
    known = (replays.c.protocol == 1, replays.c.cursor_id >= 0,
        replays.c.cursor_id <= replays.c.ceiling_id, replays.c.ceiling_id >= 0,
        replays.c.ceiling_id <= windows.MAX_COUNT, replays.c.waiting_json == '[]',
        (~replays.c.done) | replays.c.enumerated)
    connection.execute(update(replays).where(*known, replays.c.done.is_(True)).values(protocol=REPLAY_VERSION))
    connection.execute(update(replays).where(*known, replays.c.done.is_(False)).values(
        protocol=REPLAY_VERSION, cursor_id=0, enumerated=False, waiting_json='[]'))


def _check(connection, current, kind, limit):
    from app import console_wave_report_frames as frames
    if type(kind) is not str or kind not in KINDS or type(limit) is not int or not 1 <= limit <= windows.MAX_PAGE:
        raise ValueError('Invalid completion geometry page')
    frames._check(connection, current)


def _key(table, current, kind):
    return table.c.tenant_id == current['tenant_id'], table.c.entity_type == kind


def _control(connection, current, kind):
    columns = [column if column.name != 'waiting_json' else
        func.substr(column, 1, MAX_RECEIPT_BYTES+1).label(column.name) for column in replays.c]
    return connection.execute(select(*columns).where(*_key(replays, current, kind))).mappings().first()


def diagnostics(connection, current):
    """Two fixed checkpoint keys only; never a request to enumerate inputs."""
    from app import console_read_models as rm
    kinds = {}
    for kind in sorted(KINDS):
        row = _control(connection, current, kind)
        if row is None:
            kinds[kind] = None
            continue
        item = {key:value for key, value in row.items() if key != 'waiting_json'}
        item.update(state='INCOMPATIBLE', waiting_receipts=None, receipt_sample=[], receipts_more=False)
        if row['protocol'] == REPLAY_VERSION and row['root_generation'] == current['generation']:
            try:
                waiting = _waiting(row)
                item.update(state='APPLIED_RECEIPTS' if row['done'] else 'WAITING_RECEIPTS' if waiting else 'PENDING',
                    waiting_receipts=len(waiting), receipt_sample=waiting[:20], receipts_more=len(waiting) > 20)
            except rm.ProjectionUnavailable:
                item['state'] = 'INVALID_CHECKPOINT'
        kinds[kind] = item
    return dict(protocol=VERSION, replay_protocol=REPLAY_VERSION, readers_enabled=False, kinds=kinds)


def prepare(engine):
    """Explicitly seed finite replay; the admitted Root continues the work."""
    import time
    from app import console_read_models as rm, console_generation_admin as admin
    rm.generation_context.require_active()
    with admin.admitted(engine), rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):
            raise rm.ProjectionUnavailable('Aguarde o checkpoint atual do Root.')
        rm.generation_rebuild.require_idle(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+2)
        current = rm.state(connection)
        for kind in sorted(KINDS):
            request_replay(connection, current, kind, limit=1)
        return diagnostics(connection, current)


def _waiting(row):
    from app import console_read_models as rm
    try:
        raw = row['waiting_json']
        if not isinstance(raw, str) or len(raw) > MAX_RECEIPT_BYTES:
            raise ValueError('Oversized completion receipts')
        ids = json.loads(raw)
        if (not isinstance(ids, list) or len(ids) > windows.MAX_PAGE or len(set(ids)) != len(ids)
                or type(row['cursor_id']) is not int or type(row['ceiling_id']) is not int
                or not 0 <= row['cursor_id'] <= row['ceiling_id'] < 2**63
                or any(type(identity) is not int or not 0 < identity <= row['cursor_id'] for identity in ids)
                or row['done'] and (ids or not row['enumerated'])):
            raise ValueError('Invalid completion receipts')
        return ids
    except (ValueError, TypeError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Recibos de replay incompatíveis; checkpoint preservado.') from error


def _next(connection, current):
    from app import console_read_models as rm
    if current['state'] != 'SHADOW' or not current['baseline_complete'] or not current['capture_enabled']:
        return None
    for kind in sorted(KINDS):
        row = _control(connection, current, kind)
        if row and row['protocol'] == REPLAY_VERSION and row['root_generation'] == current['generation'] and not row['done']:
            try:
                if not _waiting(row):
                    return kind
            except rm.ProjectionUnavailable:
                pass  # Preserve malformed checkpoints without a busy loop.
    return None


def work_pending(connection, current):
    """Absent intent, future metadata and a waiting consumer do not spin."""
    return _next(connection, current) is not None


def guarded_advance(connection, current, limit):
    """Pay EOF transitions too; expired savepoints never consume the cursor."""
    from app import console_read_models as rm
    # Validate before entering a savepoint; invalid budgets are programming errors.
    if type(limit) is not int or not 1 <= limit <= windows.MAX_PAGE:
        raise ValueError('Invalid completion replay budget')
    try:
        with connection.begin_nested():
            kind = _next(connection, current)
            if kind is None:
                return 0
            return max(1, request_replay(connection, current, kind, limit=limit))
    except rm.ProjectionUnavailable:
        return 0


def sync(connection, current, changes):
    """Root's existing ledger flush owns this numeric index in the same TX."""
    from app import console_read_models as rm, console_report_records as records
    selected = {key: value for key, value in changes.items() if key[0] in KINDS}
    if not selected:
        return
    rm.failure_groups._owned(connection, current)
    previous = {(row['entity_type'], row['entity_id']):dict(row) for row in connection.execute(select(rows).where(
        rows.c.tenant_id == current['tenant_id'], rm.entity_predicate(rows, selected))).mappings()}
    future = {key for key, row in previous.items() if row['protocol'] != VERSION}
    from app import console_completion_frames
    console_completion_frames.observe(connection, current, selected, previous)
    controls = {kind:_control(connection, current, kind) for kind in KINDS}
    protected = {kind for kind, row in controls.items() if row and row['protocol'] != REPLAY_VERSION}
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
    # A receipt only follows the index replacement/removal in this same TX.
    # New inbox entries (even the same ID after this commit) are ordinary
    # changes, not reasons to re-open finite initial coverage.
    for kind, control in controls.items():
        if not control or kind in protected or control['root_generation'] != current['generation'] or control['done']:
            continue
        try:
            waiting = _waiting(control)
        except rm.ProjectionUnavailable:
            continue
        remaining = [identity for identity in waiting if (kind, identity) not in selected or (kind, identity) in future]
        if remaining != waiting:
            connection.execute(update(replays).where(*_key(replays, current, kind))
                .values(waiting_json=rm.dumps(remaining)))


def ready(connection, current, kind):
    from app import console_read_models as rm
    row = _control(connection, current, kind)
    if (not row or row['protocol'] != REPLAY_VERSION or row['root_generation'] != current['generation']
            or not row['done'] or not row['enumerated'] or not current['baseline_complete']):
        return False
    try:
        if _waiting(row):
            return False
    except rm.ProjectionUnavailable:
        return False
    if connection.scalar(select(rows.c.entity_id).where(*_key(rows, current, kind), _incompatible).limit(1)) is not None:
        return False
    return True  # After initial coverage, read one coherent applied point.


def request_replay(connection, current, kind, *, limit=100):
    """Enqueue a finite ledger-PK page, preserving bootstrap and future protocols.

    No input Text/original is read here. The ordinary consumer resolves rows
    later. Frozen ceiling, enqueue and cursor share the caller's transaction.
    Completion requires receipts for these exact IDs, not global inbox idle.
    """
    from app import console_read_models as rm
    _check(connection, current, kind, limit)
    if current['state'] != 'SHADOW' or not current['baseline_complete'] or not current['capture_enabled']:
        raise rm.ProjectionUnavailable('Replay de geometria aguarda baseline/captura consolidados.')
    row = _control(connection, current, kind)
    if row and (row['protocol'] != REPLAY_VERSION or row['root_generation'] != current['generation']):
        raise rm.ProjectionUnavailable('Protocolo/geração de replay incompatível; metadados preservados.')
    if row and _waiting(row):
        return 0
    if row and row['done']:
        return 0  # Ordinary traffic must not reopen a completed coverage pass.
    if row is None:
        ceiling = connection.scalar(select(rm.ledger.c.entity_id).where(*_key(rm.ledger, current, kind))
            .order_by(rm.ledger.c.entity_id.desc()).limit(1)) or 0
        connection.execute(replays.insert().values(tenant_id=current['tenant_id'], entity_type=kind, protocol=REPLAY_VERSION,
            root_generation=current['generation'], cursor_id=0, ceiling_id=ceiling, enumerated=False, done=False, waiting_json='[]'))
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
            cursor_id=identities[-1] if identities else row['cursor_id'], enumerated=len(identities) < limit,
            waiting_json=rm.dumps(identities)))
    updated = _control(connection, current, kind)
    connection.execute(update(replays).where(*_key(replays, current, kind)).values(done=updated['enumerated'] and not _waiting(updated)))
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
