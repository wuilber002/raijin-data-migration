"""Immutable full decision reasons, with explicit writer resource admission.

Ordinary capture reads revision metadata only. Triggers rotate an opaque epoch
on assignments, without copying, parsing or comparing the original Texts. A
separate admitted writer freezes the two public curve fields. Old documents
survive replacement/deletion of the operational batch and namespace cleanup.
Neither a reader nor installation starts normalization or enables a panel.
"""

import hashlib
import json
import time
import uuid

from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, Integer,
    LargeBinary, MetaData, String, Table, Text, UniqueConstraint, func, inspect, select, text, tuple_)

from app.console_recovery_fragments import PART_CHARS, INITIAL_CHAIN, _hex, chain
from app.console_failure_artifacts import _states

VERSION = 1
ZERO = '0'*32
TRIGGER = 'console_completion_text_revision'
LOCK_ID = 818001662
FIELDS = ('host_capacity_reason', 'autoscale_reason')
TRACKED = ('id', 'source_id', 'wave_id', *FIELDS)
DEFAULT_MAX_BYTES = 16*1024*1024
MAX_BYTES = 2*(2**30-1)
MAX_DESCRIPTOR = 2048
MAX_PAGE = 1000
metadata = MetaData()
control = Table('console_completion_text_control', metadata,
    Column('id', Integer, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('tracking', String(32), nullable=False))
epochs = Table('console_completion_text_epochs', metadata,
    Column('batch_id', BigInteger, primary_key=True), Column('revision', String(32), nullable=False))
documents = Table('console_completion_text_documents', metadata,
    Column('artifact_id', String(32), primary_key=True), Column('batch_id', BigInteger, nullable=False),
    Column('protocol', Integer, nullable=False), Column('source_id', BigInteger, nullable=False),
    Column('wave_id', BigInteger), Column('tracking', String(32), nullable=False),
    Column('revision', String(32), nullable=False), Column('chars', BigInteger, nullable=False),
    Column('parts', BigInteger, nullable=False), Column('checksum', String(64), nullable=False),
    Column('signature', String(64), nullable=False), Column('created_at', DateTime(timezone=True), nullable=False),
    UniqueConstraint('batch_id', 'tracking', 'revision', name='uq_console_completion_text_revision'))
fragments = Table('console_completion_text_fragments', metadata,
    Column('artifact_id', String(32), primary_key=True), Column('part_id', BigInteger, primary_key=True),
    Column('body', Text, nullable=False), Column('checksum', String(64), nullable=False),
    CheckConstraint(f'length(body)<={PART_CHARS}', name='ck_console_completion_text_part'))


def _clock():
    return time.monotonic()


def _guards(connection):
    return [(table, operation, value) for table in (documents, fragments)
        for operation, value in _states(connection, table.name, table.name+'_immutable', ('UPDATE', 'DELETE'))]


def ready(connection):
    if not inspect(connection).has_table(control.name): return False
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    states = _states(connection, 'transfer_dispatch_batches', TRIGGER, ('INSERT', 'UPDATE', 'DELETE'), separate=True)
    return bool(row and row['protocol'] == VERSION and _hex(row['tracking'])
        and all(value == 'O' for _, value in states) and all(value == 'O' for _, _, value in _guards(connection)))


def install(connection):
    """Empty tables and cheap revision guards only; never backfill bodies."""
    from app import console_read_models as rm
    metadata.create_all(connection)
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    if row and (row['protocol'] != VERSION or not _hex(row['tracking'])): return False
    if not inspect(connection).has_table('transfer_dispatch_batches'): return False
    if not set(TRACKED) <= {column['name'] for column in inspect(connection).get_columns('transfer_dispatch_batches')}:
        return False
    states = _states(connection, 'transfer_dispatch_batches', TRIGGER, ('INSERT', 'UPDATE', 'DELETE'), separate=True)
    guards = _guards(connection)
    if row is None or any(value != 'O' for _, value in states) or any(value != 'O' for _, _, value in guards):
        rm._upsert(connection, control, dict(id=1, protocol=VERSION, tracking=uuid.uuid4().hex),
            ('id',), ('protocol', 'tracking'))
    random = 'md5(random()::text||clock_timestamp()::text)' if connection.dialect.name == 'postgresql' else 'lower(hex(randomblob(16)))'
    def notify(alias):
        return f'''INSERT INTO console_completion_text_epochs(batch_id,revision) VALUES({alias}.id,{random})
          ON CONFLICT(batch_id) DO UPDATE SET revision=excluded.revision;'''
    for operation, value in states:
        if value is not None: continue  # Never re-enable an operator-disabled trigger.
        action = operation+(' OF '+','.join(TRACKED) if operation == 'UPDATE' else '')
        if connection.dialect.name == 'postgresql':
            connection.execute(text(f'''CREATE OR REPLACE FUNCTION {TRIGGER}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              BEGIN IF TG_OP<>'INSERT' THEN {notify('OLD')} END IF;
              IF TG_OP<>'DELETE' THEN {notify('NEW')} END IF; RETURN NULL; END $fn$'''))
            connection.execute(text(f'CREATE TRIGGER {TRIGGER}_{operation.lower()} AFTER {action} ON transfer_dispatch_batches '
                f'FOR EACH ROW EXECUTE FUNCTION {TRIGGER}()'))
        else:
            notices = (notify('OLD') if operation != 'INSERT' else '')+(notify('NEW') if operation != 'DELETE' else '')
            connection.execute(text(f'CREATE TRIGGER {TRIGGER}_{operation.lower()} AFTER {action} ON transfer_dispatch_batches '
                f'BEGIN {notices} END'))
    for table, operation, value in guards:
        if value is not None: continue
        name = table.name+'_immutable'
        if connection.dialect.name == 'postgresql':
            connection.execute(text(f'''CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              BEGIN RAISE EXCEPTION 'Immutable completion decision text'; END $fn$'''))
            connection.execute(text(f'CREATE TRIGGER {name} BEFORE UPDATE OR DELETE ON {table.name} '
                f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
        else:
            connection.execute(text(f"CREATE TRIGGER {name}_{operation.lower()} BEFORE {operation} ON {table.name} "
                "BEGIN SELECT RAISE(ABORT,'Immutable completion decision text'); END"))
    return ready(connection)


def columns():
    """Use in the SAME point SELECT as the numeric batch, not a later stamp."""
    return ["(SELECT protocol FROM console_completion_text_control WHERE id=1) AS completion_text_protocol",
        "(SELECT tracking FROM console_completion_text_control WHERE id=1) AS completion_text_tracking",
        "coalesce((SELECT revision FROM console_completion_text_epochs WHERE batch_id=transfer_dispatch_batches.id),'"+ZERO+
        "') AS completion_text_revision"]


def _stamp(identity, row):
    values = dict(v=VERSION, batch_id=identity, source_id=row['source_id'], wave_id=row['wave_id'],
        tracking=row['completion_text_tracking'], revision=row['completion_text_revision'])
    if (type(row['completion_text_protocol']) is not int or row['completion_text_protocol'] != VERSION
            or type(identity) is not int or not 0 < identity < 2**63
            or type(values['source_id']) is not int or not 0 < values['source_id'] < 2**63
            or (values['wave_id'] is not None and (type(values['wave_id']) is not int or not 0 < values['wave_id'] < 2**63))
            or not _hex(values['tracking']) or not _hex(values['revision'])):
        raise ValueError('Invalid completion text identity')
    return values


def stamp(connection, identity):
    from app import console_read_models as rm
    if type(identity) is not int or not 0 < identity < 2**63: raise ValueError('Invalid batch identity')
    if not ready(connection): raise rm.ProjectionUnavailable('Textos de conclusão aguardam rastreamento íntegro.')
    row = connection.execute(text('SELECT source_id,wave_id,'+','.join(columns())+
        ' FROM transfer_dispatch_batches WHERE id=:identity'), dict(identity=identity)).mappings().first()
    return _stamp(identity, row) if row else None


def descriptor(row):
    """Strict immutable metadata, also safe to pin inside an applied packet."""
    if (not isinstance(row, dict) or set(row) != {'v', 'artifact_id', 'batch_id', 'source_id', 'wave_id',
            'tracking', 'revision', 'chars', 'parts', 'checksum', 'signature'}
            or type(row['v']) is not int or row['v'] != VERSION or not _hex(row['artifact_id'])
            or not _hex(row['checksum'], 64) or not _hex(row['signature'], 64)
            or any(type(row[name]) is not int or not 1 <= row[name] < 2**63 for name in ('chars', 'parts'))
            or row['parts'] != (row['chars']+PART_CHARS-1)//PART_CHARS):
        raise ValueError('Invalid completion text descriptor')
    _stamp(row['batch_id'], dict(source_id=row['source_id'], wave_id=row['wave_id'],
        completion_text_protocol=VERSION, completion_text_tracking=row['tracking'], completion_text_revision=row['revision']))
    return dict(row)


def _reference(row, before):
    from app import console_read_models as rm
    if row is None: return None  # Explicitly pending, not a NULL/empty reason.
    try:
        result = descriptor(dict(v=row['protocol'], **{name:row[name] for name in (
            'artifact_id','batch_id','source_id','wave_id','tracking','revision','chars','parts','checksum','signature')}))
        if any(result[name] != value for name, value in before.items()): raise ValueError('Text point mismatch')
        return result
    except (ValueError, KeyError, TypeError) as error:
        raise rm.ProjectionUnavailable('Referência do texto histórico incompatível.') from error


def reference(connection, before):
    """Look up the exact point revision; a later head is NEVER a fallback."""
    if before is None: return None
    row = connection.execute(select(documents).where(documents.c.batch_id == before['batch_id'],
        documents.c.tracking == before['tracking'], documents.c.revision == before['revision'])).mappings().first()
    return _reference(row, before)


def packet(connection, identity, row):
    """Root-only metadata attachment; unavailable tracking does not poison numbers."""
    from app import console_read_models as rm
    try: ref = reference(connection, _stamp(identity, row))
    except (ValueError, KeyError, TypeError, rm.ProjectionUnavailable): ref = None
    return dict(completion_text_version=VERSION, completion_text_ref=ref)


def packets(connection, rows):
    """One bounded composite-key metadata seek per Root page, not N+1 reads."""
    from app import console_read_models as rm
    if not isinstance(rows, list) or len(rows) > MAX_PAGE: raise ValueError('Invalid completion text page')
    ids = [row['id'] for row in rows]
    if len(set(ids)) != len(ids) or any(type(identity) is not int or not 0 < identity < 2**63 for identity in ids):
        raise ValueError('Invalid completion text page identities')
    result = {identity:dict(completion_text_version=VERSION, completion_text_ref=None) for identity in ids}
    points = {}
    for row in rows:
        try: points[row['id']] = _stamp(row['id'], row)
        except (ValueError, KeyError, TypeError): continue
    keys = [(point['batch_id'], point['tracking'], point['revision']) for point in points.values()]
    found = connection.execute(select(documents).where(tuple_(documents.c.batch_id, documents.c.tracking,
        documents.c.revision).in_(keys)).limit(len(keys)+1)).mappings() if keys else ()
    for row in found:
        try: result[row['batch_id']]['completion_text_ref'] = _reference(row, points[row['batch_id']])
        except (ValueError, KeyError, TypeError, rm.ProjectionUnavailable): continue
    return result


def pinned(connection, ref, *, batch_id, source_id, wave_id):
    """Caller must authorize the frozen parent; an artifact ID alone is not enough."""
    from app import console_read_models as rm
    try:
        ref = descriptor(ref)
        if (ref['batch_id'], ref['source_id'], ref['wave_id']) != (batch_id, source_id, wave_id):
            raise ValueError('Wrong completion text parent')
        before = {key:ref[key] for key in ('v','batch_id','source_id','wave_id','tracking','revision')}
        if reference(connection, before) != ref: raise ValueError('Frozen completion text mismatch')
        return ref
    except (ValueError, KeyError, TypeError) as error:
        raise rm.ProjectionUnavailable('Texto congelado ausente ou incompatível.') from error


def part(connection, ref, ordinal):
    from app import console_read_models as rm
    ref = descriptor(ref)
    if type(ordinal) is not int or not 0 <= ordinal < ref['parts']: raise ValueError('Invalid decision text part')
    row = connection.execute(select(func.substr(fragments.c.body, 1, PART_CHARS+1), fragments.c.checksum).where(
        fragments.c.artifact_id == ref['artifact_id'], fragments.c.part_id == ordinal)).first()
    if row is None: raise rm.ProjectionUnavailable('Parte do texto histórico ausente.')
    body, checksum = row
    if (not isinstance(body, str) or not body.isascii() or len(body) != min(PART_CHARS, ref['chars']-ordinal*PART_CHARS)
            or not _hex(checksum, 64) or hashlib.sha256(body.encode('ascii')).hexdigest() != checksum):
        raise rm.ProjectionUnavailable('Parte do texto histórico incompatível.')
    return body, checksum


def _normalize(connection, identity, max_bytes, check):
    from app import main, console_read_models as rm
    check(); before = stamp(connection, identity)
    if before is None: raise rm.ProjectionUnavailable('Batch de decisão não encontrado.')
    existing = reference(connection, before)
    if existing:
        check()
        if stamp(connection, identity) != before: raise rm.ProjectionUnavailable('A decisão mudou durante a consulta.')
        return dict(state='NORMALIZED', batch_id=identity, changed=False, artifact_id=existing['artifact_id'])
    table = main.TransferDispatchBatch.__table__
    # Explicit administration, not a GET. A shared row lock pins one admitted
    # batch, never its source, queue or inventory. Admission precedes body I/O.
    if connection.scalar(select(table.c.id).where(table.c.id == identity).with_for_update(read=True)) is None:
        raise rm.ProjectionUnavailable('Batch alterado antes da normalização.')
    if stamp(connection, identity) != before: raise rm.ProjectionUnavailable('A decisão mudou antes da captura.')
    size = lambda column: func.octet_length(column) if connection.dialect.name == 'postgresql' else func.length(column.cast(LargeBinary))
    sizes = connection.execute(select(*(func.coalesce(size(table.c[field]), 0).label(field) for field in FIELDS))
        .where(table.c.id == identity)).mappings().one()
    check(); total = sum(sizes.values())
    if total > max_bytes:
        return dict(state='ADMISSION_REQUIRED', batch_id=identity, max_bytes=max_bytes, total_bytes=total, changed=False)
    values = dict(connection.execute(select(*(table.c[field] for field in FIELDS)).where(table.c.id == identity)).mappings().one())
    if any(value is not None and not isinstance(value, str) for value in values.values()):
        raise rm.ProjectionUnavailable('Texto da decisão incompatível.')
    actual = 0
    for value in values.values():
        for start in range(0, len(value or ''), PART_CHARS):
            check(); actual += len(value[start:start+PART_CHARS].encode('utf-8'))
    if actual != total: raise rm.ProjectionUnavailable('Admissão do texto mudou.')
    raw = json.dumps(values, ensure_ascii=True, sort_keys=True, separators=(',', ':'))
    artifact, checksum, buffer = uuid.uuid4().hex, INITIAL_CHAIN, []
    for ordinal, start in enumerate(range(0, len(raw), PART_CHARS)):
        check(); body = raw[start:start+PART_CHARS]
        digest = hashlib.sha256(body.encode('ascii')).hexdigest(); checksum = chain(checksum, ordinal, body, digest)
        buffer.append(dict(artifact_id=artifact, part_id=ordinal, body=body, checksum=digest))
        if len(buffer) == 64: connection.execute(fragments.insert(), buffer); buffer.clear()
    if buffer: connection.execute(fragments.insert(), buffer)
    check()
    if stamp(connection, identity) != before: raise rm.ProjectionUnavailable('A decisão mudou durante a captura.')
    connection.execute(documents.insert().values(artifact_id=artifact, batch_id=identity, protocol=VERSION,
        source_id=before['source_id'], wave_id=before['wave_id'], tracking=before['tracking'], revision=before['revision'],
        chars=len(raw), parts=(len(raw)+PART_CHARS-1)//PART_CHARS, checksum=checksum,
        signature=hashlib.sha256(raw.encode('ascii')).hexdigest(), created_at=rm.now()))
    # Canonical capture commits with a bounded metadata refresh. The ordinary
    # Root remains the only writer of the ledger and its same-point contexts.
    current = connection.execute(select(rm.control).where(rm.control.c.id == 1)).mappings().first() \
        if inspect(connection).has_table(rm.control.name) else None
    if current and current['capture_enabled'] and rm.scopes.source_allowed(connection, before['source_id']):
        at = rm.now()
        rm._upsert(connection, rm.changes, dict(tenant_id=current['capture_tenant_id'],
            entity_type='transfer_dispatch_batches', entity_id=identity, bootstrap=False, queued_at=at, changed_at=at),
            ('tenant_id','entity_type','entity_id'), ('changed_at',))
    check()
    return dict(state='NORMALIZED', batch_id=identity, changed=True, artifact_id=artifact, canonical_bytes=len(raw))


def normalize(engine, identity, *, max_bytes=DEFAULT_MAX_BYTES, budget_seconds=2.0):
    """Explicit one-batch writer; normal readers/startup never invoke this."""
    from app import console_read_models as rm, console_generation_admin as admin
    from app import console_archive_normalize as admission
    rm.generation_context.require_active()
    admission._options(identity, max_bytes, budget_seconds)
    if max_bytes > MAX_BYTES: raise ValueError('Decision texts exceed physical Text admission')
    with admin.admitted(engine, component='console-completion-text-normalizer'):
        deadline = _clock()+budget_seconds
        with rm.projection_transaction(engine) as connection:
            admission._policy(connection, budget_seconds)
            if connection.dialect.name == 'postgresql' and not connection.scalar(
                    text('SELECT pg_try_advisory_xact_lock(:key)'), dict(key=LOCK_ID)):
                return dict(state='BUSY', batch_id=identity)
            bucket = None
            def check():
                nonlocal bucket
                remaining = deadline-_clock()
                if remaining <= 0: raise rm.ProjectionUnavailable('Orçamento do texto encerrado; publicação preservada.')
                current = int(remaining)
                if connection.dialect.name == 'postgresql' and current != bucket:
                    connection.execute(text(f"SET LOCAL statement_timeout='{max(1,int(remaining*1000))}ms'")); bucket = current
            return _normalize(connection, identity, max_bytes, check)


def diagnostics(connection):
    """Constant-size metadata only, not a document count or a preparation job."""
    if not inspect(connection).has_table(control.name):
        return dict(installed=False, ready=False, automatic_normalization=False)
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    return dict(installed=row is not None, protocol=row['protocol'] if row else None,
        ready=ready(connection), automatic_normalization=False, default_max_bytes=DEFAULT_MAX_BYTES,
        part_chars=PART_CHARS, public_reader_enabled=False)
