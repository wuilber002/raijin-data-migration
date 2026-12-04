"""Immutable bounded-source mirrors of saved recovery evidence.

The recovery mutation may record its already-serialized evidence in this new
format in the same transaction. Legacy Texts remain untouched. This is capture,
not console aggregation: Root alone builds its namespaced indexes later. No
GET/startup copies a growing Text, and namespace GC never removes these inputs.
"""

import hashlib
import json
import logging
import uuid

from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, Index, Integer, MetaData,
    String, Table, Text, func, inspect, select, text)

VERSION = 1
PART_CHARS = 8192
FIELDS = ('report_json', 'objects_json', 'manifest_csv')
ZERO = '0'*32
INITIAL_CHAIN = hashlib.sha256(b'raijin-recovery-fragments-v1').hexdigest()
metadata = MetaData()
control = Table('console_recovery_capture_control', metadata,
    Column('id', Integer, primary_key=True), Column('protocol', Integer, nullable=False),
    Column('tracking', String(32), nullable=False))
epochs = Table('console_recovery_capture_epochs', metadata,
    Column('wave_id', BigInteger, primary_key=True), Column('revision', String(32), nullable=False))
documents = Table('console_recovery_documents', metadata,
    Column('artifact_id', String(32), primary_key=True), Column('wave_id', BigInteger, nullable=False),
    Column('kind', String(32), nullable=False), Column('protocol', Integer, nullable=False),
    Column('stamp_json', Text, nullable=False), Column('chars', BigInteger, nullable=False),
    Column('bytes', BigInteger, nullable=False), Column('parts', BigInteger, nullable=False),
    Column('checksum', String(64), nullable=False), Column('created_at', DateTime(timezone=True), nullable=False),
    Index('ix_console_recovery_document_owner', 'wave_id', 'kind', 'artifact_id'),
    CheckConstraint('length(stamp_json)<=1024', name='ck_console_recovery_document_stamp'))
fragments = Table('console_recovery_fragments', metadata,
    Column('artifact_id', String(32), primary_key=True), Column('part_id', BigInteger, primary_key=True),
    Column('body', Text, nullable=False), Column('checksum', String(64), nullable=False),
    CheckConstraint(f'length(body)<={PART_CHARS}', name='ck_console_recovery_fragment_size'))
heads = Table('console_recovery_source_heads', metadata,
    Column('wave_id', BigInteger, primary_key=True), Column('kind', String(32), primary_key=True),
    Column('artifact_id', String(32), nullable=False))
TRIGGER = 'console_recovery_source_revision'


def _hex(value, size=32):
    return isinstance(value, str) and len(value) == size and all(char in '0123456789abcdef' for char in value)


def _states(connection):
    if not inspect(connection).has_table('wave_recovery_snapshots'):
        return []
    if connection.dialect.name == 'postgresql':
        value = connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) '
            'AND tgname=:name AND NOT tgisinternal'), dict(table='wave_recovery_snapshots', name=TRIGGER))
        return [(None, value)]
    if connection.dialect.name == 'sqlite':
        return [(operation, 'O' if connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' "
            'AND tbl_name=:table AND name=:name)'), dict(table='wave_recovery_snapshots',
                name=TRIGGER+'_'+operation.lower())) else None) for operation in ('INSERT', 'UPDATE', 'DELETE')]
    raise ValueError('Unsupported recovery fragment database')


def _immutable_states(connection):
    states = []
    for table in (documents, fragments):
        name = table.name+'_immutable'
        if connection.dialect.name == 'postgresql':
            value = connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) '
                'AND tgname=:name AND NOT tgisinternal'),dict(table=table.name,name=name))
            states.append((table,name,None,value))
        else:
            for operation in ('update','delete'):
                value = connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' "
                    'AND tbl_name=:table AND name=:name)'),dict(table=table.name,name=name+'_'+operation))
                states.append((table,name,operation,'O' if value else None))
    return states


def ready(connection):
    if not inspect(connection).has_table(control.name):
        return False
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    states = _states(connection)
    return bool(row and row['protocol'] == VERSION and _hex(row['tracking']) and states
        and all(value == 'O' for _, value in states) and all(value=='O' for *_,value in _immutable_states(connection)))


def install(connection):
    """Empty input tables/metadata only; no original body read or conversion."""
    from app import console_read_models as rm
    metadata.create_all(connection)
    row = connection.execute(select(control).where(control.c.id == 1)).mappings().first()
    if row and (row['protocol'] != VERSION or not _hex(row['tracking'])):
        return False
    states = _states(connection)
    immutable = _immutable_states(connection)
    if row is None or any(value != 'O' for _, value in states) or any(value != 'O' for *_, value in immutable):
        rm._upsert(connection, control, dict(id=1, protocol=VERSION, tracking=uuid.uuid4().hex), ('id',), ('protocol', 'tracking'))
    random = 'md5(random()::text||clock_timestamp()::text)' if connection.dialect.name == 'postgresql' else 'lower(hex(randomblob(16)))'
    def notify(alias):
        return f'''INSERT INTO console_recovery_capture_epochs(wave_id,revision) VALUES({alias}.wave_id,{random})
          ON CONFLICT(wave_id) DO UPDATE SET revision=excluded.revision;'''
    for operation, value in states:
        if value is not None:
            continue  # Do not override an operator-disabled trigger.
        if connection.dialect.name == 'postgresql':
            connection.execute(text(f'''CREATE OR REPLACE FUNCTION {TRIGGER}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              BEGIN IF TG_OP<>'INSERT' THEN {notify('OLD')} END IF;
              IF TG_OP<>'DELETE' THEN {notify('NEW')} END IF; RETURN NULL; END $fn$'''))
            connection.execute(text(f'CREATE TRIGGER {TRIGGER} AFTER INSERT OR UPDATE OR DELETE ON wave_recovery_snapshots '
                f'FOR EACH ROW EXECUTE FUNCTION {TRIGGER}()'))
        else:
            notifications = (notify('OLD') if operation != 'INSERT' else '')+(notify('NEW') if operation != 'DELETE' else '')
            connection.execute(text(f'CREATE TRIGGER {TRIGGER}_{operation.lower()} AFTER {operation} ON wave_recovery_snapshots '
                f'BEGIN {notifications} END'))
    # The new representation is append-only. Original legacy rows keep their
    # existing policy; replacement uses a NEW artifact, never edits old bytes.
    for table,name,operation,value in immutable:
        if value is not None:
            continue
        if connection.dialect.name == 'postgresql':
            connection.execute(text(f'''CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              BEGIN RAISE EXCEPTION 'Immutable recovery artifact'; END $fn$'''))
            connection.execute(text(f'CREATE TRIGGER {name} BEFORE UPDATE OR DELETE ON {table.name} '
                f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
        else:
            connection.execute(text(f"CREATE TRIGGER {name}_{operation} BEFORE {operation.upper()} ON {table.name} "
                "BEGIN SELECT RAISE(ABORT,'Immutable recovery artifact'); END"))
    return ready(connection)


def stamp(connection, wave):
    """Original identity/metadata/epoch only, never the three original Texts."""
    from app import console_read_models as rm, main
    if type(wave) is not int or not 0 < wave < 2**63:
        raise ValueError('Invalid recovery wave')
    if not ready(connection):
        raise rm.ProjectionUnavailable('Histórico aguardando rastreamento íntegro da captura.')
    table = main.WaveRecoverySnapshot.__table__
    row = connection.execute(select(table.c.successor_run_id, table.c.created_at).where(table.c.wave_id == wave)).first()
    if row is None:
        return None
    epoch = connection.scalar(select(epochs.c.revision).where(epochs.c.wave_id == wave)) or ZERO
    tracking = connection.scalar(select(control.c.tracking).where(control.c.id == 1))
    if (not _hex(epoch) or not _hex(tracking) or rm.facts.timestamp(row.created_at) is None
            or type(row.successor_run_id) is not int or row.successor_run_id <= 0):
        raise rm.ProjectionUnavailable('Revisão do histórico incompatível.')
    return dict(v=VERSION, wave=wave, tracking=tracking, revision=epoch,
        successor_run_id=row.successor_run_id, created_at=rm.facts.timestamp(row.created_at).isoformat())


def chain(previous, ordinal, body, checksum):
    encoded = body.encode('utf-8')
    return hashlib.sha256((previous+':'+str(ordinal)+':'+str(len(body))+':'+str(len(encoded))+':'+checksum).encode()).hexdigest()


def record(connection, wave, bodies, at, *, check=None):
    """Capture known serialized evidence; caller owns the recovery transaction.

    Bounded write batches, not a converter that reads an original large Text.
    All three fields and their pointer swap must commit with the original row.
    Explicit administrative conversion may pass a budget guard; ordinary
    recovery capture keeps its caller's existing transaction semantics.
    """
    from app import console_read_models as rm
    if check is not None and not callable(check):
        raise ValueError('Invalid recovery capture budget guard')
    if check is not None:check()
    if not isinstance(bodies, dict) or set(bodies) != set(FIELDS) or any(not isinstance(value, str) for value in bodies.values()):
        raise ValueError('Invalid recovery evidence fields')
    before = stamp(connection, wave)
    if before is None:
        raise rm.ProjectionUnavailable('Captura original de recuperação ausente.')
    selected = {}
    for kind in FIELDS:
        artifact, body = uuid.uuid4().hex, bodies[kind]
        buffer, total_bytes, checksum, count = [], 0, INITIAL_CHAIN, 0
        for start in range(0, len(body), PART_CHARS):
            if check is not None:check()
            part = body[start:start+PART_CHARS]
            digest = hashlib.sha256(part.encode('utf-8')).hexdigest()
            checksum = chain(checksum, count, part, digest)
            total_bytes += len(part.encode('utf-8'))
            buffer.append(dict(artifact_id=artifact, part_id=count, body=part, checksum=digest))
            count += 1
            if len(buffer) == 64:
                connection.execute(fragments.insert(), buffer); buffer.clear()
                if check is not None:check()
        if buffer:
            connection.execute(fragments.insert(), buffer)
        if check is not None:check()
        connection.execute(documents.insert().values(artifact_id=artifact, wave_id=wave, kind=kind,
            protocol=VERSION, stamp_json=rm.dumps(before), chars=len(body), bytes=total_bytes, parts=count,
            checksum=checksum, created_at=at))
        selected[kind] = artifact
    if stamp(connection, wave) != before:
        raise rm.ProjectionUnavailable('Captura alterada durante a persistência dos fragmentos.')
    if check is not None:check()
    rm._upsert(connection, heads, [dict(wave_id=wave, kind=kind, artifact_id=artifact) for kind, artifact in selected.items()],
        ('wave_id', 'kind'), ('artifact_id',), bulk_parameters=True)
    # A compatibility-only schema can contain the registered control table
    # without an initialized Root singleton. Capture evidence independently;
    # enqueue only when the canonical active control actually exists.
    current = (connection.execute(select(rm.control).where(rm.control.c.id == 1)).mappings().first()
        if inspect(connection).has_table(rm.control.name) else None)
    if current and current['capture_enabled']:
        # Canonical inbox survives cutover. Root mirrors it to its candidate;
        # this capture writer never writes a candidate projection directly.
        rm.enqueue(connection, dict(current, tenant_id=current.get('capture_tenant_id') or current['tenant_id']),
            'wave_recovery_snapshots', wave)
    return selected


def maybe_record(connection, wave, bodies, at):
    """Compatibility: optional normalized capture cannot cancel the recovery."""
    try:
        with connection.begin_nested():
            if not ready(connection):
                return None
            return record(connection, wave, bodies, at)
    except Exception as error:
        logging.getLogger(__name__).warning('Normalized recovery capture unavailable (%s)', type(error).__name__)
        return None  # Original evidence/recovery remains authoritative and atomic.


def bundle(connection, wave):
    from app import console_read_models as rm
    before = stamp(connection, wave)
    if before is None:
        return None
    refs = dict(connection.execute(select(heads.c.kind, heads.c.artifact_id)
        .where(heads.c.wave_id == wave).limit(len(FIELDS)+1)).all())
    if set(refs) != set(FIELDS):
        raise rm.ProjectionUnavailable('Histórico legado aguardando conversão explícita para fragmentos.')
    result = {}
    for kind in FIELDS:
        artifact = refs[kind]
        if not _hex(artifact):
            raise rm.ProjectionUnavailable('Referência de arquivo histórico inválida.')
        row = connection.execute(select(*(func.substr(column, 1, 1025).label(column.name)
            if column.name == 'stamp_json' else column for column in documents.c))
            .where(documents.c.artifact_id == artifact)).mappings().first()
        try:
            if (row is None or row['protocol'] != VERSION or row['wave_id'] != wave or row['kind'] != kind
                    or len(row['stamp_json']) > 1024 or json.loads(row['stamp_json']) != before
                    or any(type(row[field]) is not int or not 0 <= row[field] < 2**63 for field in ('chars','bytes','parts'))
                    or row['parts'] != (row['chars']+PART_CHARS-1)//PART_CHARS or not _hex(row['checksum'],64)
                    or not row['chars'] <= row['bytes'] <= row['chars']*4):
                raise ValueError('Incompatible recovery artifact')
        except (TypeError, ValueError, KeyError, RecursionError) as error:
            raise rm.ProjectionUnavailable('Arquivo histórico incompatível; evidência original preservada.') from error
        result[kind] = {key: row[key] for key in ('artifact_id','chars','bytes','parts','checksum')}
    if stamp(connection, wave) != before:
        raise rm.ProjectionUnavailable('Histórico alterado durante a leitura dos metadados.')
    return dict(stamp=before, fields=result)


def part(connection, document, ordinal):
    """One immutable PK, source capped before entering Python, no blob offset."""
    from app import console_read_models as rm
    if type(ordinal) is not int or not 0 <= ordinal < document['parts']:
        raise ValueError('Invalid bounded recovery part')
    row = connection.execute(select(func.substr(fragments.c.body, 1, PART_CHARS+1), fragments.c.checksum)
        .where(fragments.c.artifact_id == document['artifact_id'], fragments.c.part_id == ordinal)).first()
    if row is None:
        raise rm.ProjectionUnavailable('Fragmento de evidência ausente.')
    body, digest = row
    expected = min(PART_CHARS, document['chars']-ordinal*PART_CHARS)
    if (not isinstance(body, str) or len(body) != expected or not _hex(digest,64)
            or hashlib.sha256(body.encode('utf-8')).hexdigest() != digest):
        raise rm.ProjectionUnavailable('Fragmento de evidência incompatível.')
    return body, digest
