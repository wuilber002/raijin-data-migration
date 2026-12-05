"""Job-owned, frozen inputs for generated exports; no HTTP/capture hook.

The first native adapter freezes an ALREADY published source-report panel.
It never calls its legacy serializer, reads inventory, or holds an MVCC
snapshot between units. A single INSERT..SELECT copies header and body from
one publication. Subsequent units normalize and index that private copy.

Admission is explicit: both the raw copy and every subsequent read/write are
charged before crossing the driver. The temporary whole-body normalizer has
an 8 MiB admission ceiling; it is not the future inventory/Text producer.
There is deliberately no worker enrollment or public fallback here.
"""

from dataclasses import dataclass
import hashlib
import json
import math
import time

from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime,
    Integer, LargeBinary, MetaData, String, Table, Text, UniqueConstraint,
    cast, func, inspect, literal, select, text, update)

from app import console_archive_json as parser, console_export_jobs as jobs

VERSION = 1
PART_CHARS = 8192
MAX_RAW_BYTES = 8 * 1024**2
MAX_UNIT_BYTES = 16 * 1024**2
FRAME_UNIT_BYTES = 4*parser.MAX_CHECKPOINT+65536
INITIAL_CHAIN = hashlib.sha256(b'raijin-generated-export-input-v1').hexdigest()
STATES = {'NORMALIZING', 'INDEXING', 'READY', 'RETIRING'}
metadata = MetaData()
frames = Table('console_export_inputs', metadata,
    Column('input_id', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('tenant_id', String(64), nullable=False),
    Column('kind', String(32), nullable=False), Column('scope_id', BigInteger, nullable=False),
    Column('root_namespace', String(64), nullable=False),
    Column('root_generation', String(32), nullable=False),
    Column('root_version', BigInteger, nullable=False), Column('root_contract', Integer, nullable=False),
    Column('sampled_at', DateTime(timezone=True), nullable=False),
    Column('captured_at', DateTime(timezone=True), nullable=False),
    Column('state', String(16), nullable=False), Column('raw_body', Text),
    Column('raw_chars', BigInteger, nullable=False), Column('raw_bytes', BigInteger, nullable=False),
    Column('next_fragment', BigInteger, nullable=False), Column('chain', String(64), nullable=False),
    Column('parser_json', Text, nullable=False), Column('verified_parts', BigInteger, nullable=False),
    Column('verified_bytes', BigInteger, nullable=False), Column('verified_chain', String(64), nullable=False),
    Column('part_sha256', String(64)), Column('node_count', BigInteger, nullable=False),
    Column('source_node', BigInteger), Column('waves_node', BigInteger), Column('row_count', BigInteger),
    Column('input_sha256', String(64)),
    CheckConstraint(f'raw_bytes>0 AND raw_bytes<={MAX_RAW_BYTES}', name='ck_console_export_input_size'),
    CheckConstraint(f'length(parser_json)<={parser.MAX_CHECKPOINT}', name='ck_console_export_input_parser'))
fragments = Table('console_export_input_parts', metadata,
    Column('input_id', String(32), primary_key=True), Column('ordinal', BigInteger, primary_key=True),
    Column('body', Text, nullable=False), Column('sha256', String(64), nullable=False),
    CheckConstraint(f'length(body)<={PART_CHARS}', name='ck_console_export_input_part_size'))
nodes = Table('console_export_input_nodes', metadata,
    Column('input_id', String(32), primary_key=True), Column('node_id', BigInteger, primary_key=True),
    Column('parent_id', BigInteger), Column('key_json', String(parser.MAX_KEY_RAW)),
    Column('member_index', BigInteger), Column('kind', String(16), nullable=False),
    Column('start', BigInteger, nullable=False), Column('end', BigInteger, nullable=False),
    Column('items', BigInteger), Column('chars', BigInteger),
    UniqueConstraint('input_id', 'parent_id', 'key_json', name='uq_console_export_input_field'),
    UniqueConstraint('input_id', 'parent_id', 'member_index', name='uq_console_export_input_member'))


class Deferred(jobs.Unavailable):
    """This paid unit cannot admit more work; preserve its previous cursor."""


@dataclass
class Budget:
    entities: int
    bytes: int
    deadline: float
    used_entities: int = 0
    used_bytes: int = 0

    def __post_init__(self):
        if (not jobs._int(self.entities, 1, 1000) or not jobs._int(self.bytes, 1, MAX_UNIT_BYTES)
                or type(self.deadline) not in (float, int) or not math.isfinite(self.deadline)
                or self.used_entities != 0 or self.used_bytes != 0):
            raise ValueError('Invalid export input budget')

    def pay(self, entities=0, size=0):
        if not jobs._int(entities) or not jobs._int(size):
            raise ValueError('Invalid export input charge')
        if (time.monotonic() >= self.deadline or self.used_entities+entities > self.entities
                or self.used_bytes+size > self.bytes):
            raise Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
        self.used_entities += entities
        self.used_bytes += size


def _guards(connection):
    """Small catalog only; never repair an operator-disabled guard on read."""
    result = []
    for table in (frames, fragments, nodes):
        for operation in ('update', 'delete') if table is frames else ('insert', 'update', 'delete'):
            name = table.name+'_'+operation+'_guard'
            if connection.dialect.name == 'postgresql':
                enabled = connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE '
                    'tgrelid=to_regclass(:table) AND tgname=:name AND NOT tgisinternal'),
                    dict(table=table.name, name=name))
            else:
                enabled = 'O' if connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master "
                    "WHERE type='trigger' AND tbl_name=:table AND name=:name)"),
                    dict(table=table.name, name=name)) else None
            result.append((table, operation, name, enabled))
    return result


def ready(connection):
    return inspect(connection).has_table(frames.name) and all(value == 'O' for *_, value in _guards(connection))


def install(connection):
    """Empty tables and integrity guards only. No enrollment or input copy."""
    metadata.create_all(connection)
    immutable = ('input_id', 'protocol', 'tenant_id', 'kind', 'scope_id', 'root_namespace',
        'root_generation', 'root_version', 'root_contract', 'sampled_at', 'captured_at', 'raw_chars', 'raw_bytes')
    # Fixed SQL identifiers below belong exclusively to this module.
    for table, operation, name, enabled in _guards(connection):
        if enabled is not None:
            continue
        if table is frames:
            if operation == 'delete':
                invalid = "OLD.protocol<>1 OR OLD.state<>'RETIRING'"
            else:
                equal = ' OR '.join(f'NEW.{key} IS DISTINCT FROM OLD.{key}' for key in immutable)
                after = [column.name for column in frames.c if column.name != 'state']
                changed = ' OR '.join(f'NEW.{key} IS DISTINCT FROM OLD.{key}' for key in after)
                invalid = (f"({equal}) OR OLD.protocol<>1 OR NEW.state NOT IN "
                    "('NORMALIZING','INDEXING','READY','RETIRING') OR "
                    f"(OLD.state IN ('READY','RETIRING') AND (({changed}) OR "
                    "NEW.state NOT IN (OLD.state,'RETIRING'))) OR "
                    "(OLD.state='INDEXING' AND NEW.state='NORMALIZING') OR "
                    "(OLD.state='NORMALIZING' AND NEW.state='READY') OR "
                    "(NEW.raw_body IS DISTINCT FROM OLD.raw_body AND NOT "
                    "(OLD.state='NORMALIZING' AND NEW.state='INDEXING' AND NEW.raw_body IS NULL))")
        elif operation == 'update':
            invalid = 'TRUE'
        else:
            alias = 'NEW' if operation == 'insert' else 'OLD'
            expected = ('NORMALIZING' if table is fragments else 'INDEXING') if operation == 'insert' else 'RETIRING'
            invalid = ("NOT EXISTS(SELECT 1 FROM console_export_inputs WHERE input_id="
                f"{alias}.input_id AND protocol=1 AND state='{expected}')")
        if connection.dialect.name == 'postgresql':
            connection.execute(text(f'''CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$
                BEGIN IF {invalid} THEN RAISE EXCEPTION 'Invalid frozen export input mutation'; END IF;
                RETURN {'OLD' if operation == 'delete' else 'NEW'}; END $fn$'''))
            connection.execute(text(f'CREATE TRIGGER {name} BEFORE {operation.upper()} ON {table.name} '
                f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
        else:
            invalid = invalid.replace(' IS DISTINCT FROM ', ' IS NOT ')
            connection.execute(text(f'CREATE TRIGGER {name} BEFORE {operation.upper()} ON {table.name} '
                f"WHEN {invalid} BEGIN SELECT RAISE(ABORT,'Invalid frozen export input mutation'); END"))
    return ready(connection)


def _delete_guard(connection):
    name = frames.name+'_delete_guard'
    if connection.dialect.name == 'postgresql':
        return connection.execute(text('SELECT t.tgenabled, substr(p.prosrc,1,2049) FROM pg_trigger t '
            'JOIN pg_proc p ON p.oid=t.tgfoid WHERE t.tgrelid=to_regclass(:table) '
            'AND t.tgname=:name AND NOT t.tgisinternal'), dict(table=frames.name, name=name)).first()
    value = connection.scalar(text("SELECT substr(sql,1,2049) FROM sqlite_master WHERE type='trigger' AND tbl_name=:table AND name=:name"),
        dict(table=frames.name, name=name))
    return ('O', value) if value is not None else None


def _delete_guard_body(connection, *, hardened):
    condition = "OLD.protocol<>1 OR OLD.state<>'RETIRING'" if hardened else "OLD.state<>'RETIRING'"
    if connection.dialect.name == 'postgresql':
        return f"BEGIN IF {condition} THEN RAISE EXCEPTION 'Invalid frozen export input mutation'; END IF; RETURN OLD; END"
    return (f'CREATE TRIGGER {frames.name}_delete_guard BEFORE DELETE ON {frames.name} '
        f"WHEN {condition} BEGIN SELECT RAISE(ABORT,'Invalid frozen export input mutation'); END")


def retirement_ready(connection):
    if not ready(connection):
        return False
    row = _delete_guard(connection)
    normalize = lambda value: ' '.join(value.split()).rstrip(';')
    return bool(row and row[0] == 'O' and normalize(row[1]) == normalize(_delete_guard_body(connection, hardened=True)))


def harden_retirement_guard(connection):
    """Revision98: replace only the enabled, exact known96 DELETE guard.

    Never relabel data, override an operator-disabled/custom/future guard, or
    repair anything from a reader. Unknown definitions simply block retention.
    """
    row = _delete_guard(connection)
    normalize = lambda value: ' '.join(value.split()).rstrip(';')
    if row and row[0] == 'O' and normalize(row[1]) == normalize(_delete_guard_body(connection, hardened=False)):
        name = frames.name+'_delete_guard'
        if connection.dialect.name == 'postgresql':
            body = _delete_guard_body(connection, hardened=True)
            connection.execute(text(f'CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn${body}$fn$'))
        else:
            connection.execute(text(f'DROP TRIGGER {name}'))
            connection.execute(text(_delete_guard_body(connection, hardened=True)))
    return retirement_ready(connection)


def _frame(connection, identity):
    from app import console_read_models as rm
    if not jobs._hex(identity):
        raise jobs.Unavailable('EXPORT_INPUT_ID_INVALID')
    columns = [func.substr(c, 1, parser.MAX_CHECKPOINT+1).label(c.name) if c.name == 'parser_json'
        else func.substr(c, 1, c.type.length+1).label(c.name) if isinstance(c.type, String) else c
        for c in frames.c if c.name != 'raw_body']
    row = connection.execute(select(*columns).where(frames.c.input_id == identity)).mappings().first()
    if row is None:
        return None
    if (type(row['protocol']) is not int or row['protocol'] != VERSION or row['state'] not in STATES
            or not jobs._tenant(row['tenant_id']) or not jobs._tenant(row['root_namespace'])
            or not jobs._hex(row['root_generation']) or row['kind'] != 'source-report'
            or not jobs._int(row['scope_id'], 1) or not jobs._int(row['root_version'])
            or type(row['root_contract']) is not int or row['root_contract'] != rm.CONTRACT_VERSION
            or not jobs._int(row['raw_bytes'], 1, MAX_RAW_BYTES)
            or not jobs._int(row['raw_chars'], 1, row['raw_bytes'])
            or row['raw_bytes'] > 4*row['raw_chars']
            or any(not jobs._int(row[key]) for key in ('next_fragment', 'verified_parts', 'verified_bytes', 'node_count'))
            or not jobs._hex(row['chain'], 64) or not jobs._hex(row['verified_chain'], 64)):
        raise jobs.Unavailable('EXPORT_INPUT_INCOMPATIBLE')
    parser.restore(row['parser_json'])
    count = (row['raw_chars']+PART_CHARS-1)//PART_CHARS
    if (row['next_fragment'] > count or row['verified_parts'] > row['next_fragment']
            or row['verified_bytes'] > row['raw_bytes'] or row['node_count'] > row['raw_chars']
            or row['state'] == 'READY' and (row['verified_parts'] != count or row['next_fragment'] != count
                or row['verified_bytes'] != row['raw_bytes'] or row['verified_chain'] != row['chain']
                or not jobs._int(row['source_node'], 1, row['node_count'])
                or not jobs._int(row['waves_node'], 1, row['node_count'])
                or not jobs._int(row['row_count'], 0, row['node_count']) or not jobs._hex(row['input_sha256'], 64))):
        raise jobs.Unavailable('EXPORT_INPUT_INCOMPATIBLE')
    return dict(row)


def _chain(previous, ordinal, body, digest):
    return hashlib.sha256((previous+':'+str(ordinal)+':'+str(len(body.encode('utf-8')))+':'+digest).encode('ascii')).hexdigest()


def _root_budget(connection, budget):
    paid = connection.info.get('console_projection_budget')
    if (not isinstance(budget, Budget) or paid is None or paid[0] is not connection.get_transaction()
            or budget.deadline > paid[1]):
        raise jobs.Unavailable('EXPORT_ROOT_UNIT_REQUIRED')
    budget.pay()


@jobs._atomic
def capture_source_report(connection, lease, current, budget):
    """Root-only native capture. Retrying the same job never adopts newer data."""
    from app import console_read_models as rm
    _root_budget(connection, budget)
    row = jobs._held(connection, lease)
    if row['kind'] != 'source-report' or row['state'] != 'PREPARING':
        raise jobs.Unavailable('EXPORT_INPUT_REQUEST_INCOMPATIBLE')
    if not ready(connection):
        raise jobs.Unavailable('EXPORT_INPUT_GUARD_UNAVAILABLE')
    budget.pay(size=FRAME_UNIT_BYTES)
    existing = _frame(connection, lease.job_id)
    if existing is not None:
        if (existing['tenant_id'], existing['kind'], existing['scope_id']) != (row['tenant_id'], row['kind'], row['scope_id']):
            raise jobs.Unavailable('EXPORT_INPUT_OWNER_MISMATCH')
        return existing
    # Read policy only AFTER acquiring the Root lock. A prior consolidator or
    # operator may have committed suspension/rebuild just before acquisition.
    if not rm._lock(connection):
        raise Deferred('EXPORT_ROOT_POINT_NOT_READY')
    authoritative = rm.state(connection)
    if (any(current[key] != authoritative[key] for key in ('tenant_id', 'generation', 'version', 'state', 'capture_enabled', 'baseline_complete'))
            or current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']):
        raise Deferred('EXPORT_ROOT_POINT_NOT_READY')
    snapshot = rm.snapshots
    condition = (snapshot.c.tenant_id == current['tenant_id'], snapshot.c.scope_type == 'ui/source-report',
        snapshot.c.scope_id == row['scope_id'], snapshot.c.generation == current['generation'],
        snapshot.c.contract_version == rm.CONTRACT_VERSION, snapshot.c.version <= current['version'], snapshot.c.version >= 0)
    size = func.octet_length(snapshot.c.payload_json) if connection.dialect.name == 'postgresql' else func.length(cast(snapshot.c.payload_json, LargeBinary))
    # Only lengths cross the driver. A second MVCC statement may observe a
    # newer publication; its own WHERE enforces the same byte/version caps.
    admitted = connection.execute(select(size).where(*condition)).scalar_one_or_none()
    if admitted is None:
        raise Deferred('EXPORT_ROOT_PUBLICATION_PENDING')
    if not jobs._int(admitted, 1, MAX_RAW_BYTES):
        raise jobs.Unavailable('EXPORT_INPUT_BYTE_ADMISSION_EXCEEDED')
    budget.pay(1, admitted)
    columns = ['input_id', 'protocol', 'tenant_id', 'kind', 'scope_id', 'root_namespace', 'root_generation',
        'root_version', 'root_contract', 'sampled_at', 'captured_at', 'state', 'raw_body', 'raw_chars', 'raw_bytes',
        'next_fragment', 'chain', 'parser_json', 'verified_parts', 'verified_bytes', 'verified_chain', 'node_count']
    values = [literal(lease.job_id), literal(VERSION), literal(row['tenant_id']), literal(row['kind']), literal(row['scope_id']),
        snapshot.c.tenant_id, snapshot.c.generation, snapshot.c.version, snapshot.c.contract_version, snapshot.c.computed_at,
        literal(jobs.now(), type_=DateTime(timezone=True)), literal('NORMALIZING'), snapshot.c.payload_json,
        func.length(snapshot.c.payload_json), size, literal(0), literal(INITIAL_CHAIN), literal(parser.checkpoint(parser.initial())),
        literal(0), literal(0), literal(INITIAL_CHAIN), literal(0)]
    result = connection.execute(frames.insert().from_select(columns,
        select(*values).where(*condition, size > 0, size <= admitted)).returning(frames.c.input_id)).scalar_one_or_none()
    if result != lease.job_id:
        raise Deferred('EXPORT_ROOT_PUBLICATION_CHANGED')
    return _frame(connection, lease.job_id)


def _part(connection, frame, ordinal, budget):
    count = (frame['raw_chars']+PART_CHARS-1)//PART_CHARS
    if not jobs._int(ordinal, 0, count-1):
        raise jobs.Unavailable('EXPORT_INPUT_PART_CURSOR')
    budget.pay(size=4*min(PART_CHARS, frame['raw_chars']-ordinal*PART_CHARS)+64)
    row = connection.execute(select(func.substr(fragments.c.body, 1, PART_CHARS+1), func.substr(fragments.c.sha256, 1, 65))
        .where(fragments.c.input_id == frame['input_id'], fragments.c.ordinal == ordinal)).first()
    if row is None:
        raise jobs.Unavailable('EXPORT_INPUT_PART_MISSING')
    body, digest = row
    if (type(body) is not str or len(body) != min(PART_CHARS, frame['raw_chars']-ordinal*PART_CHARS)
            or not jobs._hex(digest, 64) or hashlib.sha256(body.encode('utf-8')).hexdigest() != digest):
        raise jobs.Unavailable('EXPORT_INPUT_PART_INTEGRITY')
    return body, digest


def _normalize(connection, frame, budget):
    # Full bounded read is charged EACH unit, not hidden behind an offset
    # substring over PostgreSQL TOAST. No unbounded json.loads of this body.
    budget.pay(size=frame['raw_bytes'])
    raw = connection.scalar(select(func.substr(frames.c.raw_body, 1, MAX_RAW_BYTES+1))
        .where(frames.c.input_id == frame['input_id']))
    if (type(raw) is not str or len(raw) != frame['raw_chars'] or len(raw.encode('utf-8')) != frame['raw_bytes']):
        raise jobs.Unavailable('EXPORT_INPUT_RAW_INTEGRITY')
    count = (len(raw)+PART_CHARS-1)//PART_CHARS
    ordinal, chain = frame['next_fragment'], frame['chain']
    if not 0 <= ordinal < count:
        raise jobs.Unavailable('EXPORT_INPUT_PART_CURSOR')
    first = ordinal
    while ordinal < count:
        body = raw[ordinal*PART_CHARS:(ordinal+1)*PART_CHARS]
        try:
            budget.pay(1, len(body.encode('utf-8'))+128)
        except Deferred:
            if ordinal == first:
                raise
            break
        digest = hashlib.sha256(body.encode('utf-8')).hexdigest()
        connection.execute(fragments.insert().values(input_id=frame['input_id'], ordinal=ordinal, body=body, sha256=digest))
        chain = _chain(chain, ordinal, body, digest)
        ordinal += 1
    values = dict(next_fragment=ordinal, chain=chain)
    if ordinal == count:
        values.update(raw_body=None, state='INDEXING')
    connection.execute(update(frames).where(frames.c.input_id == frame['input_id']).values(**values))


def _fields(connection, frame, parent, keys, budget):
    budget.pay(size=len(keys)*1800)
    rows = list(connection.execute(select(*_node_columns()).where(nodes.c.input_id == frame['input_id'], nodes.c.parent_id == parent,
        nodes.c.key_json.in_([json.dumps(key, ensure_ascii=True) for key in keys])).limit(len(keys)+1)).mappings())
    result = {json.loads(value['key_json']): dict(value) for value in rows}
    if len(result) != len(keys) or set(result) != set(keys):
        raise jobs.Unavailable('EXPORT_INPUT_FIELDS_INCOMPLETE')
    return result


def _node_columns():
    return [func.substr(c, 1, c.type.length+1).label(c.name) if isinstance(c.type, String) else c for c in nodes.c]


class Reader:
    """Bounded scalar spans only; cache at most four fixed-size fragments."""
    def __init__(self, connection, frame, budget):
        self.connection, self.frame, self.budget = connection, frame, budget
        self.cache = {}

    def scalar(self, node, *, kind, max_chars):
        if (node['kind'] not in ({kind, 'null'} if kind in {'number', 'string'} else {kind})
                or not jobs._int(node['start'], 0, self.frame['raw_chars']-1)
                or not jobs._int(node['end'], node['start']+1, self.frame['raw_chars'])
                or node['end']-node['start'] > max_chars):
            raise jobs.Unavailable('EXPORT_INPUT_SCALAR_INCOMPATIBLE')
        start, end = node['start'], node['end']
        values = []
        for ordinal in range(start//PART_CHARS, (end-1)//PART_CHARS+1):
            if ordinal not in self.cache:
                if len(self.cache) == 4:
                    self.cache.pop(next(iter(self.cache)))
                self.cache[ordinal] = _part(self.connection, self.frame, ordinal, self.budget)[0]
            body = self.cache[ordinal]
            values.append(body[max(0, start-ordinal*PART_CHARS):min(PART_CHARS, end-ordinal*PART_CHARS)])
        try:
            return json.loads(''.join(values))
        except (ValueError, RecursionError):
            raise jobs.Unavailable('EXPORT_INPUT_SCALAR_INCOMPATIBLE') from None


def _seal(connection, frame, state, budget):
    budget.pay(1, 256)
    root = connection.execute(select(nodes.c.kind).where(nodes.c.input_id == frame['input_id'], nodes.c.node_id == 1)).scalar()
    if root != 'object' or state['offset'] != frame['raw_chars'] or not state['root_done']:
        raise jobs.Unavailable('EXPORT_INPUT_DOCUMENT_INCOMPLETE')
    fields = _fields(connection, frame, 1, ('source', 'waves'), budget)
    source, waves = fields['source'], fields['waves']
    if source['kind'] != 'object' or waves['kind'] != 'array' or not jobs._int(waves['items']):
        raise jobs.Unavailable('EXPORT_INPUT_REPORT_INCOMPATIBLE')
    identity = _fields(connection, frame, source['node_id'], ('id', 'name'), budget)
    reader = Reader(connection, frame, budget)
    identifier = reader.scalar(identity['id'], kind='number', max_chars=20)
    name = reader.scalar(identity['name'], kind='string', max_chars=128*12+2)
    if type(identifier) is not int or identifier != frame['scope_id'] or type(name) is not str or not 1 <= len(name) <= 128:
        raise jobs.Unavailable('EXPORT_INPUT_REPORT_OWNER_MISMATCH')
    document = dict(protocol=VERSION, input_id=frame['input_id'], tenant_id=frame['tenant_id'],
        root_namespace=frame['root_namespace'], root_generation=frame['root_generation'],
        root_version=frame['root_version'], root_contract=frame['root_contract'],
        kind=frame['kind'], scope_id=frame['scope_id'], sampled_at=jobs._time(frame['sampled_at']).isoformat(),
        chars=frame['raw_chars'], bytes=frame['raw_bytes'], chain=frame['chain'], rows=waves['items'])
    digest = hashlib.sha256(json.dumps(document, sort_keys=True, separators=(',', ':')).encode('ascii')).hexdigest()
    return dict(state='READY', source_node=source['node_id'], waves_node=waves['node_id'], row_count=waves['items'], input_sha256=digest)


def _index(connection, frame, budget):
    state = parser.restore(frame['parser_json'])
    ordinal = state['offset']//PART_CHARS
    count = (frame['raw_chars']+PART_CHARS-1)//PART_CHARS
    body, digest = ('', None) if ordinal == count else _part(connection, frame, ordinal, budget)
    values = dict(verified_parts=frame['verified_parts'], verified_bytes=frame['verified_bytes'],
        verified_chain=frame['verified_chain'], part_sha256=frame['part_sha256'])
    if ordinal < count:
        if ordinal == frame['verified_parts']:
            values.update(verified_parts=ordinal+1, verified_bytes=frame['verified_bytes']+len(body.encode('utf-8')),
                verified_chain=_chain(frame['verified_chain'], ordinal, body, digest), part_sha256=digest)
        elif ordinal != frame['verified_parts']-1 or digest != frame['part_sha256']:
            raise jobs.Unavailable('EXPORT_INPUT_INDEX_CURSOR')
    available = min(parser.MAX_NODES, budget.entities-budget.used_entities)
    if available < 1:
        raise Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
    # Reserve worst-case fixed node metadata before parsing, even when a step
    # spends its time inside a very large string and completes no node.
    available = min(available, (budget.bytes-budget.used_bytes)//1800)
    if available < 1:
        raise Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
    budget.pay(available, available*1800)
    step = parser.advance(state, body[state['offset'] % PART_CHARS:], max_nodes=available,
        eof=ordinal*PART_CHARS+len(body) == frame['raw_chars'], deadline=budget.deadline)
    budget.used_entities -= available-max(1, len(step['nodes']))
    budget.used_bytes -= (available-len(step['nodes']))*1800
    if step['nodes']:
        connection.execute(nodes.insert(), [dict(input_id=frame['input_id'], node_id=node['id'], parent_id=node['parent'],
            key_json=json.dumps(node['key'], ensure_ascii=True) if node['key'] is not None else None,
            member_index=node['index'], kind=node['kind'], start=node['start'], end=node['end'],
            items=node['items'], chars=node['chars']) for node in step['nodes']])
    values.update(parser_json=parser.checkpoint(step['state']), node_count=frame['node_count']+len(step['nodes']))
    if step['complete']:
        if (values['verified_parts'] != count or values['verified_bytes'] != frame['raw_bytes']
                or values['verified_chain'] != frame['chain'] or values['node_count'] != step['state']['sequence']):
            raise jobs.Unavailable('EXPORT_INPUT_COVERAGE_INCOMPLETE')
        # Sealing needs a few extra fixed lookups; if not admitted, COMMIT the
        # parsed EOF first and seal on its own later unit (do not reinsert it).
        values['parser_json'] = parser.checkpoint(step['state'])
    connection.execute(update(frames).where(frames.c.input_id == frame['input_id']).values(**values))


@jobs._atomic
def advance(connection, lease, budget):
    _root_budget(connection, budget)
    job = jobs._held(connection, lease)
    if job['state'] != 'PREPARING':
        raise jobs.Unavailable('EXPORT_INPUT_REQUEST_INCOMPATIBLE')
    if not ready(connection):
        raise jobs.Unavailable('EXPORT_INPUT_GUARD_UNAVAILABLE')
    budget.pay(size=FRAME_UNIT_BYTES)
    frame = _frame(connection, lease.job_id)
    if frame is None or (frame['tenant_id'], frame['kind'], frame['scope_id']) != (job['tenant_id'], job['kind'], job['scope_id']):
        raise jobs.Unavailable('EXPORT_INPUT_OWNER_MISMATCH')
    if frame['state'] == 'NORMALIZING':
        _normalize(connection, frame, budget)
    elif frame['state'] == 'INDEXING':
        state = parser.restore(frame['parser_json'])
        if state['root_done'] and state['offset'] == frame['raw_chars']:
            # root_done alone is not EOF: call parser once with physical EOF.
            proof = parser.advance(state, '', eof=True)
            if not proof['complete']:
                raise jobs.Unavailable('EXPORT_INPUT_DOCUMENT_INCOMPLETE')
            if (frame['verified_parts'] != (frame['raw_chars']+PART_CHARS-1)//PART_CHARS
                    or frame['verified_bytes'] != frame['raw_bytes'] or frame['verified_chain'] != frame['chain']
                    or frame['node_count'] != state['sequence']):
                raise jobs.Unavailable('EXPORT_INPUT_COVERAGE_INCOMPLETE')
            values = _seal(connection, frame, state, budget)
            connection.execute(update(frames).where(frames.c.input_id == frame['input_id']).values(**values))
        else:
            _index(connection, frame, budget)
    elif frame['state'] != 'READY':
        raise jobs.Unavailable('EXPORT_INPUT_RETIRED')
    return _frame(connection, lease.job_id)


def point(connection, job_id):
    """Small private descriptor; callers must still authorize the owning job."""
    if not ready(connection):
        raise jobs.Unavailable('EXPORT_INPUT_GUARD_UNAVAILABLE')
    frame = _frame(connection, job_id)
    if frame is None or frame['state'] != 'READY' or not jobs._hex(frame['input_sha256'], 64) or not jobs._int(frame['row_count']):
        raise Deferred('EXPORT_INPUT_NOT_READY')
    return dict(protocol=VERSION, tenant_id=frame['tenant_id'], root_namespace=frame['root_namespace'],
        root_generation=frame['root_generation'], root_version=frame['root_version'], input_id=job_id,
        input_sha256=frame['input_sha256'], kind=frame['kind'], scope_id=frame['scope_id'],
        sampled_at=jobs._time(frame['sampled_at']).isoformat(), rows=frame['row_count'])
