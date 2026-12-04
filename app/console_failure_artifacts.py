"""Immutable canonical failure evidence, independent of projection namespaces.

Metadata triggers only track revisions; they NEVER copy/parse provider Texts.
Normalization is an admitted writer, not a GET/startup conversion. Root can
later consume its bounded metadata, previews and fixed-size immutable parts.
"""

import hashlib
import json
import time
import uuid

from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, Integer,
    MetaData, String, Table, Text, func, inspect, select, text)

from app import console_failure_codec as codec
from app.console_recovery_fragments import PART_CHARS, INITIAL_CHAIN, _hex, chain

VERSION = 1
ZERO = '0'*32
LOCK_ID = 818001660
DEFAULT_MAX_BYTES = 16*1024*1024
MAX_BYTES = 2*(2**30-1)
TRIGGER = 'console_failure_input_revision'
metadata = MetaData()
control = Table('console_failure_capture_control', metadata,
    Column('id', Integer, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('tracking', String(32), nullable=False))
epochs = Table('console_failure_input_epochs', metadata,
    Column('item_id', BigInteger, primary_key=True), Column('revision', String(32), nullable=False))
documents = Table('console_failure_documents', metadata,
    Column('artifact_id', String(32), primary_key=True), Column('item_id', BigInteger, nullable=False),
    Column('protocol', Integer, nullable=False), Column('stamp_json', Text, nullable=False),
    Column('chars', BigInteger, nullable=False), Column('parts', BigInteger, nullable=False),
    Column('signature', String(64), nullable=False), Column('checksum', String(64), nullable=False),
    Column('preview_checksum', String(64), nullable=False),
    Column('preview_json', Text, nullable=False), Column('created_at', DateTime(timezone=True), nullable=False),
    CheckConstraint('length(stamp_json)<=1024', name='ck_console_failure_stamp'),
    CheckConstraint(f'length(preview_json)<={codec.MAX_PACKET}', name='ck_console_failure_preview'))
fragments = Table('console_failure_fragments', metadata,
    Column('artifact_id', String(32), primary_key=True), Column('part_id', BigInteger, primary_key=True),
    Column('body', Text, nullable=False), Column('checksum', String(64), nullable=False),
    CheckConstraint(f'length(body)<={PART_CHARS}', name='ck_console_failure_part'))
heads = Table('console_failure_source_heads', metadata,
    Column('item_id', BigInteger, primary_key=True), Column('artifact_id', String(32), nullable=False))


def _states(connection, table, trigger, operations, *, separate=False):
    if connection.dialect.name == 'postgresql' and not separate:
        value = connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) '
            'AND tgname=:name AND NOT tgisinternal'), dict(table=table, name=trigger))
        return [(None, value)]
    if connection.dialect.name == 'postgresql':
        return [(operation, connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) '
            'AND tgname=:name AND NOT tgisinternal'), dict(table=table, name=trigger+'_'+operation.lower()))) for operation in operations]
    if connection.dialect.name != 'sqlite': raise ValueError('Unsupported failure evidence database')
    return [(operation, 'O' if connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' "
        'AND tbl_name=:table AND name=:name)'), dict(table=table, name=trigger+'_'+operation.lower())) else None)
        for operation in operations]


def _guards(connection):
    return [(table, operation, value) for table in (documents, fragments)
        for operation, value in _states(connection, table.name, table.name+'_immutable', ('UPDATE', 'DELETE'))]


def ready(connection):
    if not inspect(connection).has_table(control.name): return False
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    return bool(row and row['protocol'] == VERSION and _hex(row['tracking'])
        and inspect(connection).has_table('transfer_queue_items')
        and all(value == 'O' for _, value in _states(connection, 'transfer_queue_items', TRIGGER, ('INSERT', 'UPDATE', 'DELETE'), separate=True))
        and all(value == 'O' for _, _, value in _guards(connection)))


def install(connection):
    """Only empty metadata/triggers; no original body reads, backfill or flags."""
    from app import console_read_models as rm
    metadata.create_all(connection)
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    if row and (row['protocol'] != VERSION or not _hex(row['tracking'])): return False
    present = (inspect(connection).has_table('transfer_queue_items') and
        {'id', 'source_id', 'wave_id', 'state', 'priority_details_json', 'decision_reason'} <=
        {column['name'] for column in inspect(connection).get_columns('transfer_queue_items')})
    states = _states(connection, 'transfer_queue_items', TRIGGER, ('INSERT', 'UPDATE', 'DELETE'), separate=True) if present else []
    guards = _guards(connection)
    if row is None or any(value != 'O' for _, value in states) or any(value != 'O' for _, _, value in guards):
        rm._upsert(connection, control, dict(id=1, protocol=VERSION, tracking=uuid.uuid4().hex),
            ('id',), ('protocol', 'tracking'))
    random = 'md5(random()::text||clock_timestamp()::text)' if connection.dialect.name == 'postgresql' else 'lower(hex(randomblob(16)))'
    def notify(alias):
        return f'''INSERT INTO console_failure_input_epochs(item_id,revision)
          SELECT {alias}.id,{random} WHERE {alias}.state='FAILED'
          ON CONFLICT(item_id) DO UPDATE SET revision=excluded.revision;'''
    fields = ('id', 'source_id', 'wave_id', 'state', 'priority_details_json', 'decision_reason')
    for operation, value in states:
        if value is not None: continue  # Never re-enable an administratively disabled guard.
        if connection.dialect.name == 'postgresql':
            connection.execute(text(f'''CREATE OR REPLACE FUNCTION {TRIGGER}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              BEGIN IF TG_OP='UPDATE' THEN
                IF OLD.state<>'FAILED' AND NEW.state<>'FAILED' THEN RETURN NULL; END IF;
                IF ROW({','.join('OLD.'+field for field in fields)}) IS NOT DISTINCT FROM
                   ROW({','.join('NEW.'+field for field in fields)}) THEN RETURN NULL; END IF;
              END IF;
              IF TG_OP<>'INSERT' THEN {notify('OLD')} END IF;
              IF TG_OP<>'DELETE' THEN {notify('NEW')} END IF;
              RETURN NULL; END $fn$'''))
            condition = ("NEW.state='FAILED'" if operation == 'INSERT' else "OLD.state='FAILED'" if operation == 'DELETE' else
                "CASE WHEN OLD.state='FAILED' OR NEW.state='FAILED' THEN NOT (ROW("+
                ','.join('OLD.'+field for field in fields)+') IS NOT DISTINCT FROM ROW('+
                ','.join('NEW.'+field for field in fields)+')) ELSE FALSE END')
            connection.execute(text(f'CREATE TRIGGER {TRIGGER}_{operation.lower()} AFTER {operation} ON transfer_queue_items '
                f'FOR EACH ROW WHEN ({condition}) EXECUTE FUNCTION {TRIGGER}()'))
        else:
            condition = ("NEW.state='FAILED'" if operation == 'INSERT' else "OLD.state='FAILED'" if operation == 'DELETE' else
                "(OLD.state='FAILED' OR NEW.state='FAILED') AND NOT ("+
                ' AND '.join(f'OLD.{field} IS NEW.{field}' for field in fields)+')')
            notices = (notify('OLD') if operation != 'INSERT' else '')+(notify('NEW') if operation != 'DELETE' else '')
            connection.execute(text(f'CREATE TRIGGER {TRIGGER}_{operation.lower()} AFTER {operation} ON transfer_queue_items'
                f' WHEN {condition} BEGIN {notices} END'))
    for table, operation, value in guards:
        if value is not None: continue
        name = table.name+'_immutable'
        if connection.dialect.name == 'postgresql':
            connection.execute(text(f'''CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              BEGIN RAISE EXCEPTION 'Immutable failure evidence'; END $fn$'''))
            connection.execute(text(f'CREATE TRIGGER {name} BEFORE UPDATE OR DELETE ON {table.name} '
                f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
        else:
            connection.execute(text(f"CREATE TRIGGER {name}_{operation.lower()} BEFORE {operation} ON {table.name} "
                "BEGIN SELECT RAISE(ABORT,'Immutable failure evidence'); END"))
    return ready(connection)


def stamp(connection, identity):
    from app import main, console_read_models as rm
    if type(identity) is not int or not 0 < identity < 2**63: raise ValueError('Invalid failure item ID')
    if not ready(connection): raise rm.ProjectionUnavailable('Evidência de falha aguarda rastreamento íntegro.')
    table = main.TransferQueueItem.__table__
    row = connection.execute(select(table.c.source_id, table.c.wave_id, table.c.state).where(table.c.id == identity)).first()
    if row is None or row.state != 'FAILED': return None
    tracking = connection.scalar(select(control.c.tracking).where(control.c.id == 1))
    revision = connection.scalar(select(epochs.c.revision).where(epochs.c.item_id == identity)) or ZERO
    if not _hex(revision) or any(type(value) is not int or value < 1 for value in (row.source_id, row.wave_id)):
        raise rm.ProjectionUnavailable('Identidade da evidência de falha incompatível.')
    return dict(v=VERSION, item_id=identity, source_id=row.source_id, wave_id=row.wave_id,
        tracking=tracking, revision=revision)


def document(connection, identity):
    """Small current canonical metadata only; no provider body/preview load."""
    from app import console_read_models as rm
    before = stamp(connection, identity)
    if before is None: return None
    artifact = connection.scalar(select(heads.c.artifact_id).where(heads.c.item_id == identity))
    if artifact is None: raise rm.ProjectionUnavailable('Evidência de falha aguarda normalização admitida.')
    columns = [column for column in documents.c if column.name not in {'preview_json', 'stamp_json'}]
    row = connection.execute(select(*columns, func.substr(documents.c.stamp_json, 1, 1025).label('stamp_json'))
        .where(documents.c.artifact_id == artifact)).mappings().first()
    try:
        if (not _hex(artifact) or row is None or row['protocol'] != VERSION or row['item_id'] != identity
                or not isinstance(row['stamp_json'], str) or len(row['stamp_json']) > 1024 or json.loads(row['stamp_json']) != before
                or any(type(row[field]) is not int or row[field] < 1 for field in ('chars', 'parts'))
                or row['parts'] != (row['chars']+PART_CHARS-1)//PART_CHARS
                or not _hex(row['signature'], 64) or not _hex(row['checksum'], 64) or not _hex(row['preview_checksum'], 64)):
            raise ValueError('Incompatible canonical failure metadata')
    except (ValueError, TypeError, KeyError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Evidência de falha alterada/incompatível; original preservado.') from error
    if stamp(connection, identity) != before: raise rm.ProjectionUnavailable('A evidência de falha mudou durante a leitura.')
    return dict(row)


def preview(connection, doc):
    from app import console_read_models as rm
    raw = connection.scalar(select(func.substr(documents.c.preview_json, 1, codec.MAX_PACKET+1))
        .where(documents.c.artifact_id == doc['artifact_id']))
    try:
        if (not isinstance(raw, str) or len(raw) > codec.MAX_PACKET or not raw.isascii()
                or hashlib.sha256(raw.encode('ascii')).hexdigest() != doc['preview_checksum']):
            raise ValueError('Invalid failure preview size/checksum')
        value = json.loads(raw)
        if (not isinstance(value, dict) or set(value) != {'protocol', 'evidence', 'complete', 'details', 'additional_details'}
                or type(value['protocol']) is not int or value['protocol'] != codec.VERSION
                or not isinstance(value['evidence'], dict) or type(value['complete']) is not bool
                or type(value['additional_details']) is not bool or not isinstance(value['details'], list)
                or len(value['details']) > codec.MAX_MARKERS):
            raise ValueError('Invalid failure preview packet')
        return value
    except (ValueError, TypeError, KeyError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Prévia de falha incompatível; consulte a evidência completa.') from error


def pinned_document(connection, artifact, identity, signature, *, wave_id, source_id):
    """Immutable metadata after a caller has authorized its parent/sample.

    Unlike document(), this must survive a newer failure or original deletion.
    An artifact ID alone is deliberately insufficient to bind the evidence.
    """
    columns = [column for column in documents.c if column.name not in {'preview_json', 'stamp_json'}]
    row = connection.execute(select(*columns, func.substr(documents.c.stamp_json, 1, 1025).label('stamp_json'))
        .where(documents.c.artifact_id == artifact)).mappings().first()
    return decode_pinned_document(row, artifact, identity, signature, wave_id=wave_id, source_id=source_id)


def decode_pinned_document(row, artifact, identity, signature, *, wave_id, source_id):
    """Pure metadata decoder; callers must first prove the pinned parent.

    The generation comparator can join a bounded group catalog to these same
    immutable documents without doing one database round trip per group.
    This is not an authorization boundary or a preview/body decoder.
    """
    from app import console_read_models as rm
    try:
        stamp = json.loads(row['stamp_json']) if row and isinstance(row['stamp_json'], str) and len(row['stamp_json']) <= 1024 else None
        if (not _hex(artifact) or not _hex(signature, 64) or row is None or row['protocol'] != VERSION
                or row['artifact_id'] != artifact or row['item_id'] != identity or row['signature'] != signature or not isinstance(stamp, dict)
                or set(stamp) != {'v', 'item_id', 'source_id', 'wave_id', 'tracking', 'revision'}
                or stamp['v'] != VERSION or stamp['item_id'] != identity or stamp['wave_id'] != wave_id
                or stamp['source_id'] != source_id or not _hex(stamp['tracking']) or not _hex(stamp['revision'])
                or any(type(row[field]) is not int or row[field] < 1 for field in ('chars', 'parts'))
                or row['parts'] != (row['chars']+PART_CHARS-1)//PART_CHARS
                or not _hex(row['checksum'], 64) or not _hex(row['preview_checksum'], 64)):
            raise ValueError('Invalid pinned failure metadata')
    except (ValueError, TypeError, KeyError, RecursionError) as error:
        raise rm.ProjectionUnavailable('Evidência congelada incompatível; última versão preservada.') from error
    return dict(row)


def part(connection, doc, ordinal):
    from app import console_read_models as rm
    if type(ordinal) is not int or not 0 <= ordinal < doc['parts']: raise ValueError('Invalid failure part')
    row = connection.execute(select(func.substr(fragments.c.body, 1, PART_CHARS+1), fragments.c.checksum).where(
        fragments.c.artifact_id == doc['artifact_id'], fragments.c.part_id == ordinal)).first()
    if row is None: raise rm.ProjectionUnavailable('Fragmento da evidência de falha ausente.')
    body, checksum = row
    if (not isinstance(body, str) or not body.isascii() or len(body) != min(PART_CHARS, doc['chars']-ordinal*PART_CHARS)
            or not _hex(checksum, 64) or hashlib.sha256(body.encode('ascii')).hexdigest() != checksum):
        raise rm.ProjectionUnavailable('Fragmento da evidência de falha incompatível.')
    return body, checksum


def _record(connection, identity, before, bodies, at, check):
    from app import console_read_models as rm
    check()
    value = codec.encode(bodies, check=check)
    artifact, checksum, buffer = uuid.uuid4().hex, INITIAL_CHAIN, []
    for ordinal, start in enumerate(range(0, len(value['canonical']), PART_CHARS)):
        check(); body = value['canonical'][start:start+PART_CHARS]
        digest = hashlib.sha256(body.encode('ascii')).hexdigest(); checksum = chain(checksum, ordinal, body, digest)
        buffer.append(dict(artifact_id=artifact, part_id=ordinal, body=body, checksum=digest))
        if len(buffer) == 64: connection.execute(fragments.insert(), buffer); buffer.clear()
    if buffer: connection.execute(fragments.insert(), buffer)
    check()
    if stamp(connection, identity) != before: raise rm.ProjectionUnavailable('A falha mudou durante a normalização.')
    connection.execute(documents.insert().values(artifact_id=artifact, item_id=identity, protocol=VERSION,
        stamp_json=rm.dumps(before), chars=len(value['canonical']), parts=(len(value['canonical'])+PART_CHARS-1)//PART_CHARS,
        signature=value['signature'], checksum=checksum, preview_json=value['preview'],
        preview_checksum=hashlib.sha256(value['preview'].encode('ascii')).hexdigest(), created_at=at))
    rm._upsert(connection, heads, dict(item_id=identity, artifact_id=artifact), ('item_id',), ('artifact_id',))
    check()
    return dict(state='NORMALIZED', item_id=identity, artifact_id=artifact, changed=True, canonical_bytes=len(value['canonical']))


def _normalize_item(connection, identity, *, max_bytes, check, rebuild=False, scope_guard=None, skip_locked=False):
    from app import main, console_read_models as rm
    check()
    before = stamp(connection, identity)
    if before is None: raise rm.ProjectionUnavailable('Somente itens FAILED podem ter evidência normalizada.')
    if scope_guard is not None and not scope_guard(before):
        raise rm.ProjectionUnavailable('Item de falha fora da cobertura física do Root; conteúdo não lido.')
    artifact = connection.scalar(select(heads.c.artifact_id).where(heads.c.item_id == identity))
    if artifact is not None:
        protocol = connection.scalar(select(documents.c.protocol).where(documents.c.artifact_id == artifact))
        if protocol != VERSION: raise rm.ProjectionUnavailable('Protocolo de evidência desconhecido; não será substituído.')
        try: existing = document(connection, identity)
        except rm.ProjectionUnavailable: existing = None
        if existing is not None and not rebuild:
            check(); return dict(state='NORMALIZED', item_id=identity, changed=False, artifact_id=existing['artifact_id'])
    table = main.TransferQueueItem.__table__
    # The predicate cannot acquire a retained lock on a LEASED transfer even
    # when that state changes after the first metadata observation.
    if connection.scalar(select(table.c.id).where(table.c.id == identity, table.c.state == 'FAILED')
            .with_for_update(read=True, skip_locked=skip_locked)) is None:
        raise rm.ProjectionUnavailable('Item FAILED alterado ou ocupado; nenhuma evidência substituída.')
    if stamp(connection, identity) != before: raise rm.ProjectionUnavailable('A revisão da falha mudou antes da leitura.')
    fields = ('priority_details_json', 'decision_reason')
    from sqlalchemy import LargeBinary
    size = lambda column: func.octet_length(column) if connection.dialect.name == 'postgresql' else func.length(column.cast(LargeBinary))
    sizes = connection.execute(select(*(func.coalesce(size(table.c[field]), 0).label(field) for field in fields))
        .where(table.c.id == identity)).mappings().one()
    check(); total = sum(sizes.values())
    if total > max_bytes: return dict(state='ADMISSION_REQUIRED', item_id=identity, max_bytes=max_bytes, total_bytes=total, changed=False)
    bodies = dict(connection.execute(select(*(table.c[field] for field in fields)).where(table.c.id == identity)).mappings().one())
    actual = 0
    for value in bodies.values():
        if value is not None and not isinstance(value, str): raise rm.ProjectionUnavailable('Texto da falha incompatível.')
        for start in range(0, len(value or ''), PART_CHARS):
            check(); actual += len(value[start:start+PART_CHARS].encode('utf-8'))
    if actual != total: raise rm.ProjectionUnavailable('Admissão da evidência de falha mudou.')
    return _record(connection, identity, before, bodies, rm.now(), check)


def capture_small(connection, identity):
    """Root caller only: fixed 64 KiB input, inherited TX/deadline.

    This module does not schedule work or enable the report producer. Large input
    explicitly returns ADMISSION_REQUIRED instead of growing Root's budget.
    """
    from app import console_read_models as rm
    rm.generation_context.require_active()
    budget = connection.info.get('console_projection_budget')
    if not budget or budget[0] is not connection.get_transaction():
        raise RuntimeError('Bounded failure capture requires the admitted Root transaction')
    def check():
        if time.monotonic() >= budget[1]: raise rm.ProjectionUnavailable('Orçamento do Root encerrado; falha preservada.')
    check()
    if connection.dialect.name == 'postgresql' and not connection.scalar(
            text('SELECT pg_try_advisory_xact_lock(:key)'), dict(key=LOCK_ID)):
        return dict(state='BUSY', item_id=identity)
    return _normalize_item(connection, identity, max_bytes=65536, check=check,
        scope_guard=lambda reference: rm.scopes.source_allowed(connection, reference['source_id']), skip_locked=True)


def diagnostics(connection, current=None):
    if not inspect(connection).has_table(control.name): return dict(installed=False, ready=False, automatic_normalization=False)
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    root_enabled = False
    if current is not None:
        from app import console_report_vectors
        intent = console_report_vectors.head(connection, current['tenant_id'])
        root_enabled = bool(intent and intent['enabled'] and current['capture_enabled']
            and current['baseline_complete'] and current['state'] == 'SHADOW')
    return dict(installed=row is not None, ready=ready(connection), protocol=row['protocol'] if row else None,
        tracking=row['tracking'] if row and _hex(row['tracking']) else None,
        automatic_normalization=root_enabled, root_capture_max_bytes=65536)


def normalize(engine, identity, *, max_bytes=DEFAULT_MAX_BYTES, budget_seconds=2.0, rebuild=False):
    """Explicit one-item administration; no API/Root/startup invokes this."""
    from app import console_read_models as rm, console_generation_admin as admin
    from app import console_archive_normalize as admission
    rm.generation_context.require_active()
    admission._options(identity, max_bytes, budget_seconds)
    if max_bytes > MAX_BYTES: raise ValueError('Failure input exceeds physical Text admission')
    if type(rebuild) is not bool: raise ValueError('Failure evidence rebuild must be explicit boolean')
    with admin.admitted(engine, component='console-failure-normalizer'):
        deadline = time.monotonic()+budget_seconds
        with rm.projection_transaction(engine) as connection:
            admission._policy(connection, budget_seconds)
            if connection.dialect.name == 'postgresql' and not connection.scalar(
                    text('SELECT pg_try_advisory_xact_lock(:key)'), dict(key=LOCK_ID)):
                return dict(state='BUSY', item_id=identity)
            bucket = None
            def check():
                nonlocal bucket
                remaining = deadline-time.monotonic()
                if remaining <= 0: raise rm.ProjectionUnavailable('Orçamento de normalização da falha encerrado; transação preservada.')
                current = int(remaining)
                if connection.dialect.name == 'postgresql' and current != bucket:
                    connection.execute(text(f"SET LOCAL statement_timeout='{max(1,int(remaining*1000))}ms'")); bucket = current
            check()
            return _normalize_item(connection, identity, max_bytes=max_bytes, check=check, rebuild=rebuild)
