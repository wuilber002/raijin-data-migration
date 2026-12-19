"""Opt-in supplementary object change hook for future board comparisons.

Installation is an explicitly admitted operation, not startup/migration work.
It reuses the existing raw-epoch notification path. Installing this hook is
NOT a coverage receipt: every comparison still requires fresh enrollment,
replay and a two-pass closure after installation. No board reader is enabled.
The extra trigger runs on operational writes; its cost must be measured before
any production installation. This module has no automatic installation path.
"""
import hashlib
import json
from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, delete, func, inspect, select, text
from sqlalchemy.exc import DBAPIError

from app import console_source_raw_epochs as raw

VERSION = 1
CANDIDATE_VERSION = 2
TRIGGER = 'console_board_object_epoch_v1'
FIELDS = ('restore_expires_at', 'transfer_started_at', 'transferred_at')

anchor_metadata = MetaData()
anchors = Table('console_board_closure_anchors', anchor_metadata,
    Column('source_id', BigInteger, primary_key=True),
    Column('execution_id', String(32), primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('candidate_json', String(1024), nullable=False))


def preflight_anchor_storage(connection, *, mandatory=False):
    """Inspect only the bounded schema envelope; never repair unknown DDL."""
    catalog = inspect(connection)
    if not catalog.has_table(anchors.name):
        if mandatory: raise ValueError('Board anchor schema missing')
        return False
    columns = {item['name']: item for item in catalog.get_columns(anchors.name)}
    if set(columns) != set(anchors.c.keys()):
        raise ValueError('Board anchor columns incompatible')
    for expected in anchors.c:
        actual = columns[expected.name]
        type_ok = isinstance(actual['type'], type(expected.type)) or (
            connection.dialect.name == 'sqlite' and isinstance(expected.type, BigInteger)
            and isinstance(actual['type'], Integer))
        if (not type_ok or actual['nullable'] != expected.nullable
                or isinstance(expected.type, String) and actual['type'].length != expected.type.length):
            raise ValueError('Board anchor column incompatible')
    if catalog.get_pk_constraint(anchors.name).get('constrained_columns') != ['source_id', 'execution_id']:
        raise ValueError('Board anchor key incompatible')
    if connection.dialect.name == 'postgresql' and not raw._physical_ready(connection, target=anchor_metadata):
        raise ValueError('Board anchor physical schema incompatible')
    return True


def install_anchor_storage(connection):
    """Expand only an absent known table, without installing any raw hook."""
    if not preflight_anchor_storage(connection):
        anchor_metadata.create_all(connection)
    preflight_anchor_storage(connection, mandatory=True)


def prepare_anchor_storage(connection):
    """Explicit, admitted setup only; never replace an unfamiliar schema."""
    raw._admitted(connection)
    try:
        install_anchor_storage(connection)
    except ValueError as error:
        raise raw.Unavailable('BOARD_ANCHOR_SCHEMA_INCOMPATIBLE') from error


def store_candidate(connection, current, source):
    """Bind a pre-enrollment candidate to its locked closure transaction."""
    from app import console_source_raw_closure as closure
    raw._admitted(connection)
    if not raw._physical_ready(connection, target=anchor_metadata):
        raise raw.Unavailable('BOARD_ANCHOR_SCHEMA_INCOMPATIBLE')
    # Serialize against the Root's closure update: capturing after SEED is
    # forbidden even if another transaction observed its earlier state.
    row = connection.execute(select(closure.jobs.c.source_id).where(
        closure.jobs.c.source_id == source).with_for_update()).first()
    if row is None:
        raise raw.Unavailable('BOARD_EPOCH_CLOSURE_NOT_FOUND')
    candidate = capture_candidate(connection, current, source)
    encoded = json.dumps(candidate, separators=(',', ':'), sort_keys=True)
    existing = connection.execute(select(anchors.c.protocol, anchors.c.candidate_json).where(
        anchors.c.source_id == source, anchors.c.execution_id == candidate['execution_id'])).first()
    if existing:
        if existing.protocol != CANDIDATE_VERSION or existing.candidate_json != encoded:
            raise raw.Unavailable('BOARD_ANCHOR_CONFLICT_PRESERVED')
    else:
        connection.execute(anchors.insert().values(source_id=source, execution_id=candidate['execution_id'],
            protocol=CANDIDATE_VERSION, candidate_json=encoded))
    return candidate





def enroll_if_prepared(connection, current, source):
    """Bind at SEED only when the explicitly installed optional hook is ready."""
    raw._admitted(connection)
    if not inspect(connection).has_table(anchors.name):
        return False
    if not raw._physical_ready(connection, target=anchor_metadata):
        raise raw.Unavailable('BOARD_ANCHOR_SCHEMA_INCOMPATIBLE')
    if not ready(connection):
        return False
    store_candidate(connection, current, source)
    return True



def _hook_identity(connection):
    """Return catalog identities that change on hook or function replacement."""
    schema = raw._schema(connection)
    # Prevent trigger DDL between the readiness and identity checks. The
    # caller owns a short admitted transaction with a bounded lock timeout.
    connection.execute(text(f'LOCK TABLE {raw._qualified(schema, "objects")} IN ACCESS SHARE MODE'))
    if not ready(connection):
        raise raw.Unavailable('BOARD_EPOCH_HOOK_NOT_READY')
    row = connection.execute(text('''SELECT t.oid::text,t.xmin::text,p.oid::text,p.xmin::text
        FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_proc p ON p.oid=t.tgfoid
        WHERE n.nspname=current_schema() AND c.relname='objects'
          AND t.tgname=:trigger AND NOT t.tgisinternal'''), {'trigger': TRIGGER}).first()
    if not row or any(not isinstance(value, str) or not value.isascii() or not value.isdecimal()
                      or not 1 <= len(value) <= 10 for value in row):
        raise raw.Unavailable('BOARD_EPOCH_HOOK_IDENTITY_UNAVAILABLE')
    return list(row)


def _kernel_fingerprint(connection):
    """Bounded catalog identity, not a fence or a complete coverage proof."""
    kinds = sorted(raw.TRACKED)
    names = sorted([raw.NOTIFY, *(raw.PREFIX + kind for kind in kinds)])
    functions = list(connection.execute(text('''SELECT p.proname,p.oid::text,p.xmin::text
        FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
        WHERE n.nspname=current_schema() AND p.proname=ANY(:names)
        ORDER BY p.proname,p.oid'''), {'names': names}))
    triggers = list(connection.execute(text('''SELECT c.relname,t.oid::text,t.xmin::text,t.tgfoid::text
        FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname=current_schema() AND c.relname=ANY(:kinds)
          AND t.tgname=:prefix || c.relname AND NOT t.tgisinternal
        ORDER BY c.relname,t.oid'''), {'kinds': kinds, 'prefix': raw.PREFIX}))
    if (len(functions) != len(names) or {row[0] for row in functions} != set(names)
            or len(triggers) != len(kinds) or {row[0] for row in triggers} != set(kinds)
            or any(not isinstance(v, str) or not v.isascii() or not v.isdecimal() or not 1 <= len(v) <= 10
                   for row in functions + triggers for v in row[1:])):
        raise raw.Unavailable('BOARD_EPOCH_KERNEL_IDENTITY_UNAVAILABLE')
    encoded = json.dumps([sorted([list(row) for row in functions]), sorted([list(row) for row in triggers])],
                         separators=(',', ':'), ensure_ascii=True)
    return hashlib.sha256(encoded.encode('ascii')).hexdigest()


def capture_candidate(connection, current, source):
    """Capture an anchor before closure enrollment starts, not a coverage receipt.

    The caller must durably bind this exact candidate to the closure execution
    in the same transaction. Until that storage exists it cannot enable reads.
    """
    from app import console_source_raw_closure as closure
    raw._admitted(connection)
    identity = _hook_identity(connection)
    kernel = _kernel_fingerprint(connection)
    job = closure._decode(closure._row(connection, source), current)
    if (job['state'] != 'WORKING' or job['phase'] != 'SEED' or job['pass_id'] != 1
            or job['used_first'] != 0 or job['used_second'] != 0
            or job['coverage'] != {'1': {}, '2': {}}):
        raise raw.Unavailable('BOARD_EPOCH_CLOSURE_ALREADY_STARTED')
    closure._live(connection, current, job)
    return {'protocol': CANDIDATE_VERSION, 'source_id': source, 'root_generation': job['root_generation'],
            'execution_id': job['execution_id'], 'tracking': job['tracking'], 'hook': identity, 'kernel': kernel}


def _validate_candidate(candidate):
    fields = {'protocol', 'source_id', 'root_generation', 'execution_id', 'tracking', 'hook', 'kernel'}
    if (not isinstance(candidate, dict) or set(candidate) != fields
            or type(candidate['protocol']) is not int or candidate['protocol'] != CANDIDATE_VERSION
            or not raw.originals._integer(candidate['source_id'], minimum=1)
            or any(not raw._hex(candidate[name]) for name in ('root_generation', 'execution_id', 'tracking'))
            or not isinstance(candidate['kernel'], str) or len(candidate['kernel']) != 64
            or any(c not in '0123456789abcdef' for c in candidate['kernel'])
            or not isinstance(candidate['hook'], list) or len(candidate['hook']) != 4
            or any(not isinstance(value, str) or not value.isascii() or not value.isdecimal()
                   or not 1 <= len(value) <= 10 for value in candidate['hook'])):
        raise ValueError('Invalid board epoch candidate')



def candidate_matches_receipt(connection, current, candidate, receipt):
    """Check a candidate against a completed, unchanged closure; not a promotion."""
    from app import console_source_raw_closure as closure
    raw._admitted(connection)
    _validate_candidate(candidate)
    if candidate['root_generation'] != current.get('generation'):
        raise ValueError('Invalid board epoch candidate generation')
    closure.validate_receipt(receipt, current, candidate['source_id'])
    if any(candidate[name] != receipt[name] for name in ('source_id', 'root_generation', 'execution_id', 'tracking')):
        return False
    return (_hook_identity(connection) == candidate['hook']
            and _kernel_fingerprint(connection) == candidate['kernel']
            and closure.unchanged(connection, current, receipt))


def retire_old_candidates(connection, current, source, *, limit):
    """Explicit bounded source-local cleanup; never discard the current closure."""
    from app import console_source_raw_closure as closure, console_source_raw_preparation as preparation
    raw._admitted(connection)
    if not raw.originals._integer(source, minimum=1) or not raw.originals._integer(limit, minimum=1, maximum=raw.MAX_PAGE):
        raise ValueError('Invalid board anchor retirement scope')
    if not raw._physical_ready(connection, target=anchor_metadata):
        raise raw.Unavailable('BOARD_ANCHOR_SCHEMA_INCOMPATIBLE')
    locked = connection.execute(select(closure.jobs.c.source_id).where(
        closure.jobs.c.source_id == source).with_for_update()).first()
    if locked is None:
        raise raw.Unavailable('BOARD_EPOCH_CLOSURE_NOT_FOUND')
    active = closure._decode(closure._row(connection, source), current)['execution_id']
    rows = list(connection.execute(select(anchors.c.execution_id, anchors.c.protocol,
        func.substr(anchors.c.candidate_json, 1, 1025)).where(
        anchors.c.source_id == source, anchors.c.execution_id != active)
        .order_by(anchors.c.execution_id).limit(limit)))
    identities = []
    for execution, protocol, encoded in rows:
        try:
            if protocol != CANDIDATE_VERSION or not isinstance(encoded, str) or len(encoded) > 1024:
                raise ValueError('Invalid anchor envelope')
            candidate = json.loads(encoded, object_pairs_hook=preparation._unique)
            _validate_candidate(candidate)
            if candidate['source_id'] != source or candidate['execution_id'] != execution:
                raise ValueError('Invalid anchor identity')
        except (ValueError, TypeError, RecursionError) as error:
            raise raw.Unavailable('BOARD_ANCHOR_INCOMPATIBLE') from error
        identities.append(execution)
    if identities:
        raw._admitted(connection)
        connection.execute(delete(anchors).where(anchors.c.source_id == source,
            anchors.c.execution_id.in_(identities)))
    return len(identities)


def retire_if_prepared(connection, current, source, *, limit):
    """Run bounded retirement only when optional anchor storage exists."""
    raw._admitted(connection)
    if not inspect(connection).has_table(anchors.name):
        return 0
    return retire_old_candidates(connection, current, source, limit=limit)



def stored_candidate_matches_receipt(connection, current, receipt):
    """Validate persisted anchor and closure; this does not promote a reader."""
    from app import console_source_raw_closure as closure
    raw._admitted(connection)
    if not isinstance(receipt, dict):
        raise ValueError('Invalid board closure receipt')
    source = receipt.get('source_id')
    closure.validate_receipt(receipt, current, source)
    if not raw._physical_ready(connection, target=anchor_metadata):
        raise raw.Unavailable('BOARD_ANCHOR_SCHEMA_INCOMPATIBLE')
    row = connection.execute(select(anchors.c.protocol,
        func.substr(anchors.c.candidate_json, 1, 1025)).where(
        anchors.c.source_id == source, anchors.c.execution_id == receipt['execution_id'])).first()
    if row is None:
        return False
    if row[0] != CANDIDATE_VERSION or not isinstance(row[1], str) or len(row[1]) > 1024:
        raise raw.Unavailable('BOARD_ANCHOR_INCOMPATIBLE')
    from app import console_source_raw_preparation as preparation
    try:
        candidate = json.loads(row[1], object_pairs_hook=preparation._unique)
        return candidate_matches_receipt(connection, current, candidate, receipt)
    except (ValueError, TypeError, RecursionError) as error:
        raise raw.Unavailable('BOARD_ANCHOR_INCOMPATIBLE') from error


def experimental_fenced_candidate_matches_receipt(connection, current, receipt):
    """Private experiment; holds catalog and table locks to transaction end.

    This does not promote readers, grant privileges, or establish complete
    historical coverage. Never call it on the public read path. A caller
    must own the admitted transaction and commit any dependent action there.
    """
    raw._admitted(connection)
    if connection.dialect.name != 'postgresql':
        raise raw.Unavailable('BOARD_FENCE_POSTGRES_REQUIRED')
    if connection.scalar(text("SELECT current_setting('transaction_isolation')")) != 'read committed':
        raise raw.Unavailable('BOARD_FENCE_ISOLATION_UNSUPPORTED')
    schema = raw._schema(connection)
    kinds = sorted(raw.TRACKED)
    names = sorted([raw.NOTIFY, *(raw.PREFIX + kind for kind in kinds)])
    try:
        with connection.begin_nested() as savepoint:
            raw._admitted(connection)
            for kind in kinds:
                # ACCESS SHARE does not conflict with ALTER TABLE DISABLE
                # TRIGGER. This mode permits ordinary DML but conflicts with
                # VACUUM and other maintenance; it remains experimental.
                connection.execute(text(f'LOCK TABLE {raw._qualified(schema, kind)} IN SHARE UPDATE EXCLUSIVE MODE'))
            rows = list(connection.execute(text('''SELECT p.proname,p.oid::text
                FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
                WHERE n.nspname=current_schema() AND p.proname=ANY(:names)
                ORDER BY p.oid FOR SHARE OF p'''), {'names': names}))
            if len(rows) != len(names) or {row[0] for row in rows} != set(names):
                raise raw.Unavailable('BOARD_FENCE_FUNCTIONS_INCOMPATIBLE')
            matches = stored_candidate_matches_receipt(connection, current, receipt)
            if not matches:
                savepoint.rollback()
            return matches
    except DBAPIError as error:
        # Nested rollback releases partial locks and restores transaction use.
        raise raw.Unavailable('BOARD_FENCE_UNAVAILABLE') from error



def ready(connection):
    """Check the exact installed hook and its underlying versioned kernel."""
    if connection.dialect.name != 'postgresql' or not raw.ready(connection):
        return False
    row = connection.execute(text('''SELECT t.tgenabled,t.tgtype,t.tgqual IS NULL,t.tgnargs,
        p.proname,p.oid=to_regprocedure(format('%I.%I()',current_schema(),CAST(:function AS text))),
        ARRAY(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid=t.tgrelid
          AND a.attnum=ANY(t.tgattr::smallint[]) ORDER BY a.attname)
        FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_proc p ON p.oid=t.tgfoid
        WHERE n.nspname=current_schema() AND c.relname='objects'
          AND t.tgname=:trigger AND NOT t.tgisinternal'''),
        dict(function=raw.PREFIX+'objects', trigger=TRIGGER)).first()
    return bool(row and tuple(row[:6]) == ('O', 17, True, 0, raw.PREFIX+'objects', True)
                and row[6] == list(FIELDS))


def install(connection):
    """Install only the missing UPDATE hook; never replace unknown objects."""
    raw._admitted(connection)
    if not raw.ready(connection):
        raise raw.Unavailable('RAW_EPOCH_GUARDS_NOT_READY')
    columns = {item['name'] for item in inspect(connection).get_columns('objects')}
    if not set(FIELDS) <= columns:
        raise raw.Unavailable('BOARD_EPOCH_ORIGINAL_CONTRACT_MISSING')
    existing = connection.execute(text('''SELECT 1 FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema()
        AND c.relname='objects' AND t.tgname=:trigger AND NOT t.tgisinternal'''),
        dict(trigger=TRIGGER)).first()
    if existing:
        if not ready(connection): raise raw.Unavailable('BOARD_EPOCH_UNKNOWN_HOOK_PRESERVED')
        return {'installed': True, 'protocol': VERSION, 'coverage': False}
    schema = raw._schema(connection)
    with connection.begin_nested():
        connection.execute(text(f'CREATE TRIGGER "{TRIGGER}" AFTER UPDATE OF '
            + ','.join('"'+field+'"' for field in FIELDS)
            + f' ON {raw._qualified(schema, "objects")} FOR EACH ROW '
            + f'EXECUTE FUNCTION {raw._qualified(schema, raw.PREFIX+"objects")}()'))
        if not ready(connection): raise raw.Unavailable('BOARD_EPOCH_HOOK_INCOMPATIBLE')
    return {'installed': True, 'protocol': VERSION, 'coverage': False}
