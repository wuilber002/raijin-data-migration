"""Transactional copy receipts and retained per-source success evidence.

Producers append independent receipts, never lock a shared per-source counter.
The admitted active consolidator folds maxima and removes receipts atomically
with their inbox ack. Retained history is input evidence, not rebuildable cache.
"""

from sqlalchemy import BigInteger, Boolean, Column, DateTime, Index, Integer, MetaData, String, Table, delete, select, true, update

from app import console_generation_context as context
from app.console_read_facts import timestamp

metadata = MetaData()
RECEIPTS = 'console_transfer_receipts'
HISTORY = 'console_transfer_history'
KINDS = (RECEIPTS, HISTORY)
FIELDS = {RECEIPTS: ('source_id', 'object_id', 'transferred_at'), HISTORY: ('source_id', 'last_transfer_unix')}
receipts = Table(RECEIPTS, metadata,
    Column('id', BigInteger().with_variant(Integer, 'sqlite'), primary_key=True, autoincrement=True),
    Column('source_id', BigInteger, nullable=False),
    Column('object_id', BigInteger, nullable=False),
    Column('transferred_at', DateTime(timezone=True), nullable=False),
    Index('ix_console_transfer_receipts_source', 'source_id', 'id'))
history = Table(HISTORY, metadata,
    Column('source_id', BigInteger, primary_key=True, autoincrement=False),
    Column('last_transfer_unix', BigInteger, nullable=False))
bootstrap = Table('console_transfer_history_bootstrap', metadata,
    Column('capture_tenant_id', String(64), primary_key=True),
    Column('input_tenant_id', String(64), primary_key=True),
    Column('cursor_source_id', BigInteger, nullable=False),
    Column('done', Boolean, nullable=False))


def encode(kind, row):
    if not row:
        return None
    values = {'s': row['source_id'], 'panel_version': 1, 'transfer_evidence_version': 1}
    values['transfer_unix'] = (int(timestamp(row['transferred_at']).timestamp()) if kind == RECEIPTS
        else int(row['last_transfer_unix']))
    return values


def _supported(names):
    return {'id', 'source_id', 'state', 'transferred_at'} <= names


def postgres_trigger(names, new_scope, old_scope):
    if not _supported(names):
        return ''
    valid = f"NEW.state IN ('TRANSFERRED','VERIFIED') AND NEW.transferred_at IS NOT NULL AND ({new_scope})"
    append = f'INSERT INTO {RECEIPTS}(source_id,object_id,transferred_at) VALUES(NEW.source_id,NEW.id,NEW.transferred_at);'
    previous = f'INSERT INTO {RECEIPTS}(source_id,object_id,transferred_at) VALUES(OLD.source_id,OLD.id,OLD.transferred_at);'
    return f"""IF TG_OP='INSERT' THEN
      IF {valid} THEN {append} END IF;
    ELSIF TG_OP='UPDATE' THEN
      IF OLD.transferred_at IS NOT NULL AND ({old_scope})
          AND (OLD.transferred_at IS DISTINCT FROM NEW.transferred_at OR OLD.source_id IS DISTINCT FROM NEW.source_id)
          THEN {previous} END IF;
      IF {valid} AND (OLD.transferred_at IS DISTINCT FROM NEW.transferred_at
          OR OLD.source_id IS DISTINCT FROM NEW.source_id
          OR NOT COALESCE(OLD.state IN ('TRANSFERRED','VERIFIED'),false)) THEN {append} END IF;
    ELSIF TG_OP='DELETE' THEN
      IF OLD.transferred_at IS NOT NULL AND ({old_scope}) THEN {previous} END IF;
    END IF;"""


def sqlite_trigger(names, operation, new_scope, old_scope):
    if not _supported(names):
        return ''
    old = f'INSERT INTO {RECEIPTS}(source_id,object_id,transferred_at) SELECT OLD.source_id,OLD.id,OLD.transferred_at WHERE OLD.transferred_at IS NOT NULL AND ({old_scope})'
    if operation == 'DELETE':
        return old+';'
    valid = f"NEW.state IN ('TRANSFERRED','VERIFIED') AND NEW.transferred_at IS NOT NULL AND ({new_scope})"
    if operation == 'UPDATE':
        valid += " AND (OLD.transferred_at IS NOT NEW.transferred_at OR OLD.source_id IS NOT NEW.source_id OR COALESCE(OLD.state,'') NOT IN ('TRANSFERRED','VERIFIED'))"
    preserve = old+' AND (OLD.transferred_at IS NOT NEW.transferred_at OR OLD.source_id IS NOT NEW.source_id);' if operation == 'UPDATE' else ''
    return preserve+f'INSERT INTO {RECEIPTS}(source_id,object_id,transferred_at) SELECT NEW.source_id,NEW.id,NEW.transferred_at WHERE {valid};'


def prepare(connection, current):
    if context.slot() != 1:
        return
    from app import console_read_models as models, console_capture_namespace as capture
    canonical = current.get('capture_tenant_id') or current['tenant_id']
    rows = [dict(capture_tenant_id=canonical, input_tenant_id=owner, cursor_source_id=0, done=False)
        for owner in capture.input_tenants(current) if connection.execute(select(bootstrap.c.input_tenant_id).where(
            bootstrap.c.capture_tenant_id == canonical, bootstrap.c.input_tenant_id == owner)).first() is None]
    if rows:
        models._upsert(connection, bootstrap, rows, ('capture_tenant_id', 'input_tenant_id'), ('cursor_source_id', 'done'))


def ready_expression(current):
    if context.slot() != 1:
        return true()  # A private generation must not fold shared evidence.
    from app import console_capture_namespace as capture
    canonical = current.get('capture_tenant_id') or current['tenant_id']
    complete = true()
    for owner in capture.input_tenants(current):
        complete = complete & select(bootstrap.c.done).where(bootstrap.c.capture_tenant_id == canonical,
            bootstrap.c.input_tenant_id == owner, bootstrap.c.done.is_(True)).exists()
    return complete


def ready(connection, current):
    return context.slot() != 1 or connection.scalar(select(ready_expression(current)))


def _maxima(connection, values):
    """One writer under the consolidator advisory lock; one row per source."""
    from app import console_read_models as models
    if not values:
        return
    previous = dict(connection.execute(select(history.c.source_id, history.c.last_transfer_unix)
        .where(history.c.source_id.in_(values))).all())
    rows = [dict(source_id=source, last_transfer_unix=value) for source, value in sorted(values.items())
        if source not in previous or value > previous[source]]
    if rows:
        models._upsert(connection, history, rows, ('source_id',), ('last_transfer_unix',))


def fold(connection, current, batch):
    if context.slot() != 1:
        return
    values = dict(batch.get('history', {}))
    copied = batch.get('transfer_receipts', {})
    for payload in copied.values():
        if payload and payload.get('transfer_unix') is not None:
            source, completed = payload['s'], payload['transfer_unix']
            values[source] = max(values.get(source, completed), completed)
    _maxima(connection, values)
    if copied:
        # The generic receipt DELETE trigger can refresh an already selected
        # inbox key. Its ack is in this same transaction; an unselected key is
        # intentionally left for a later, harmless missing-row re-evaluation.
        connection.execute(delete(receipts).where(receipts.c.id.in_(copied)))


def advance(connection, current, limit, *, touched=None):
    """Import previously known maxima, never original objects, in bounded pages."""
    if context.slot() != 1 or limit <= 0:
        return 0
    from app import console_read_models as models, console_capture_namespace as capture
    prepare(connection, current)
    canonical = current.get('capture_tenant_id') or current['tenant_id']
    row = None
    for owner in capture.input_tenants(current):
        row = connection.execute(select(bootstrap).where(bootstrap.c.capture_tenant_id == canonical,
            bootstrap.c.input_tenant_id == owner, bootstrap.c.done.is_(False))).mappings().first()
        if row:
            break
    if not row:
        return 0
    page = list(connection.execute(select(models.history.c.source_id, models.history.c.last_transfer_unix).where(
        models.history.c.tenant_id == row['input_tenant_id'], models.history.c.source_id > row['cursor_source_id'])
        .order_by(models.history.c.source_id).limit(limit)))
    _maxima(connection, dict(page))
    if touched is not None:
        touched.update(source for source, _ in page)
    connection.execute(update(bootstrap).where(bootstrap.c.capture_tenant_id == canonical,
        bootstrap.c.input_tenant_id == row['input_tenant_id']).values(
            cursor_source_id=page[-1][0] if page else row['cursor_source_id'], done=len(page) < limit))
    return max(1, len(page))


def latest(connection, current, source_id):
    from app import console_read_models as models
    values = [connection.scalar(select(history.c.last_transfer_unix).where(history.c.source_id == source_id)),
        connection.scalar(select(models.history.c.last_transfer_unix).where(
            models.history.c.tenant_id == current['tenant_id'], models.history.c.source_id == source_id))]
    return max((value for value in values if value is not None), default=None)
