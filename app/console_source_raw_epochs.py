"""Original-write epochs with inactive metadata, explicitly admitted hooks.

Migrations/install create empty metadata only. An explicitly admitted admin
transaction requests preparation; the existing Root installs the hooks.
It is not a complete source-reference fence: closure/enrollment, pending-event
drain, generation integration, performance acceptance and rollout remain gates.
Public source readers only probe fixed control/pending metadata for freshness;
they never install guards, replay or certify closure. Root drains explicitly
installed signals through its ordinary apply path. PostgreSQL implementation;
unsupported engines fail closed rather than use a weaker notification model.
"""
import json
import math
import time
from uuid import uuid4

from sqlalchemy import (BigInteger, CheckConstraint, Column, Identity, Index, Integer, MetaData,
    String, Table, bindparam, delete, func, inspect, select, text)
from sqlalchemy.exc import DBAPIError

from app import console_source_completion_originals as originals
from app import console_generation_context as generation_context

VERSION = 2
DEFAULT_FANOUT = 128
MAX_FANOUT = 1024
MAX_SUBSCRIBERS_JSON = 24576
MAX_PAGE = 100
MAX_FUNCTION = 16384
PREFIX = 'console_original_epoch_'
NOTIFY = PREFIX+'notify_v2'
HOLD_REASONS = {'RECEIPT_INCOMPATIBLE','SOURCE_EPOCH_UNAVAILABLE','ACK_UNAVAILABLE'}
TRACKED = dict(originals.FIELDS,
    sources=originals.SOURCE_FIELDS+('completion_estimate_json',),
    runtime_settings=originals.SETTINGS_FIELDS)
TRACKED['transfer_dispatch_batches'] += originals.TEXT_FIELDS
GROUPS = {'objects': ('wave-objects','wave_id'), 'transfer_lane_segments': ('queue-segments','queue_item_id')}
EXACT = {'objects','waves','transfer_queue_items'}
KINDS = {*EXACT,*[value[0] for value in GROUPS.values()]}
# Dedicated native replay receipts used by explicitly installed board hooks.
# Closure v2 consumes them, but no migration or startup installs those hooks.
EXPERIMENTAL_RECEIPT_KINDS = {'restore_attempts', 'tasks'}
metadata = MetaData()
control = Table('console_source_raw_epoch_control',metadata,
    Column('id',Integer,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('tracking',String(32),nullable=False),Column('fanout_limit',Integer,nullable=False),
    Column('installed_json',String(1024),nullable=False),
    Column('serve_tick',BigInteger,nullable=False,server_default=text('0')))
directories = Table('console_source_raw_directories',metadata,
    Column('source_id',BigInteger,primary_key=True),Column('tracking',String(32),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('state',String(16),nullable=False,server_default=text("'ACTIVE'")),
    Column('last_served',BigInteger,nullable=False,server_default=text('0')),
    Column('scan_json',String(2048),nullable=False,server_default=text("'{}'")),Column('error_code',String(64)),
    CheckConstraint('source_id>=0',name='ck_raw_directory_source'),
    Index('ix_source_raw_directory_due','protocol','tracking','state','last_served','source_id'))
keys = Table('console_source_raw_epoch_keys',metadata,
    Column('kind',String(64),primary_key=True),Column('identity_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('tracking',String(32),nullable=False),
    Column('subscribers_json',String(MAX_SUBSCRIBERS_JSON),nullable=False),
    CheckConstraint(f'length(subscribers_json)<={MAX_SUBSCRIBERS_JSON}',name='ck_raw_epoch_subscriber_envelope'))
epochs = Table('console_source_raw_epochs',metadata,
    Column('source_id',BigInteger,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('tracking',String(32),nullable=False),Column('cookie',String(32),nullable=False),
    Column('writer_xid',String(20)),
    CheckConstraint('source_id>=0',name='ck_raw_epoch_source_identity'))
changes = Table('console_source_raw_changes',metadata,
    Column('source_id',BigInteger,primary_key=True),Column('kind',String(64),primary_key=True),
    Column('identity_id',BigInteger,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('tracking',String(32),nullable=False),Column('cookie',String(32),nullable=False),
    Column('queue_seq',BigInteger,Identity(always=False),nullable=False),
    Column('schedule_state',String(16),nullable=False,server_default=text("'READY'")),
    Column('hold_reason',String(64)),
    CheckConstraint('source_id>=0 AND identity_id>0',name='ck_source_raw_change_identity'),
    Index('ix_source_raw_change_due','source_id','queue_seq','kind','identity_id'),
    Index('ix_source_raw_change_entity','kind','identity_id','source_id'),
    Index('ix_source_raw_change_root_due','source_id','protocol','tracking','schedule_state',
        'queue_seq','kind','identity_id'))


class Unavailable(ValueError): pass
class AdmissionRequired(Unavailable): pass


def install_metadata(connection,*,upgrade_retirement_indexes=False):
    """Expand-only empty tables/indexes; no hooks, request, capture or replay."""
    generation_context.require_active()
    if type(upgrade_retirement_indexes) is not bool:raise ValueError('Invalid raw metadata upgrade mode')
    from app import console_source_raw_preparation as preparation,console_source_raw_closure as closure
    for owner in (metadata,preparation.metadata,closure.metadata):owner.create_all(connection)
    # These additive retirement indexes also cover an explicitly prepared
    # pre-migration laboratory schema. Existing definitions are never replaced.
    if upgrade_retirement_indexes:
        for table in (closure.jobs,closure.members):
            retirement=[index for index in table.indexes
                if index.name and 'retired' in index.name]
            if len(retirement)!=1:
                raise ValueError('Invalid raw closure retirement index')
            retirement[0].create(connection,checkfirst=True)


def _hex(value):
    return isinstance(value,str) and len(value)==32 and all(char in '0123456789abcdef' for char in value)


def _json(value):return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False)


def requested(connection):
    """Empty migration metadata is OFF, not an implicit capture request.

    A surviving preparation receipt still makes a missing control an error;
    deleting that control must not silently downgrade an enrolled reader.
    Only fixed metadata PK probes belong here, never native rows or repairs.
    """
    if connection.dialect.name!='postgresql':return False
    from app import console_source_raw_preparation as preparation
    inspector=inspect(connection)
    tables=[table for table in (control,preparation.jobs) if inspector.has_table(table.name)]
    if not tables:return False
    try:
        with connection.begin_nested():
            return any(connection.execute(select(1).select_from(table).where(table.c.id==1)).first() for table in tables)
    except DBAPIError as error:
        if error.connection_invalidated:raise
        # Unknown existing metadata is not an implicit opt-out. Its owning
        # guard reports incompatibility without poisoning the Root/GET txn.
        return True


def _read_control(connection, *, physical_checked=False):
    # Read the original V1 envelope first so an old installation is refused
    # without referencing new columns or relabelling any old metadata.
    query=select(control.c.id,control.c.protocol,func.substr(control.c.tracking,1,33).label('tracking'),
        control.c.fanout_limit,func.substr(control.c.installed_json,1,1025).label('installed_json'))
    if physical_checked:
        query=query.add_columns(control.c.serve_tick)
    row=connection.execute(query.where(control.c.id==1)).mappings().first()
    if (row is None or row['id']!=1 or type(row['protocol']) is not int or row['protocol']!=VERSION
            or not _hex(row['tracking']) or not originals._integer(row['fanout_limit'],minimum=1,maximum=MAX_FANOUT)
            or not isinstance(row['installed_json'],str) or len(row['installed_json'])>1024):
        raise Unavailable('RAW_EPOCH_CONTROL_INCOMPATIBLE')
    kinds=json.loads(row['installed_json'])
    if (not isinstance(kinds,list) or any(not isinstance(kind,str) or kind not in TRACKED for kind in kinds)
            or kinds!=sorted(set(kinds))):raise Unavailable('RAW_EPOCH_CONTROL_INCOMPATIBLE')
    tick=row['serve_tick'] if physical_checked else connection.scalar(
        select(control.c.serve_tick).where(control.c.id==1))
    if not originals._integer(tick):raise Unavailable('RAW_EPOCH_CONTROL_INCOMPATIBLE')
    return dict(row,installed=kinds,serve_tick=tick)


def _scan_key(value):
    return (isinstance(value,list) and len(value)==3 and originals._integer(value[0],minimum=1)
        and isinstance(value[1],str) and 1<=len(value[1])<=64 and '\x00' not in value[1]
        and not any(0xD800<=ord(char)<=0xDFFF for char in value[1]) and originals._integer(value[2],minimum=1))


def scan_state(value):
    if not isinstance(value,str) or len(value)>2048:raise Unavailable('RAW_EPOCH_SCAN_INCOMPATIBLE')
    state=json.loads(value)
    if state=={}:return state
    if (not isinstance(state,dict) or set(state)!={'after','ceiling'} or not _scan_key(state['ceiling'])
            or state['after'] is not None and (not _scan_key(state['after']) or state['after'][0]>state['ceiling'][0])):
        raise Unavailable('RAW_EPOCH_SCAN_INCOMPATIBLE')
    return state


def _known_directory(row,current):
    try:
        return bool(row and row['protocol']==VERSION and row['tracking']==current['tracking']
            and originals._integer(row['source_id']) and row['state']=='ACTIVE' and row['error_code'] is None
            and originals._integer(row['last_served'],maximum=current['serve_tick'])
            and isinstance(scan_state(row['scan_json']),dict))
    except (Unavailable,ValueError,TypeError,KeyError):return False


def _ensure_directory(connection,current,source):
    from sqlalchemy.dialects.postgresql import insert
    row=connection.execute(select(directories).where(directories.c.source_id==source,
        directories.c.tracking==current['tracking'])).mappings().first()
    if row is None:
        connection.execute(insert(directories).values(source_id=source,tracking=current['tracking'],protocol=VERSION)
            .on_conflict_do_nothing(index_elements=[directories.c.source_id,directories.c.tracking]))
        row=connection.execute(select(directories).where(directories.c.source_id==source,
            directories.c.tracking==current['tracking'])).mappings().first()
    if not _known_directory(row,current):raise Unavailable('RAW_EPOCH_DIRECTORY_INCOMPATIBLE')


def prime_sources(connection,identities):
    """Explicit admitted legacy-owner warmup, no original-source enumeration."""
    _admitted(connection)
    if (not isinstance(identities,list) or len(identities)>MAX_PAGE or len(set(identities))!=len(identities)
            or any(not originals._integer(source) for source in identities)):raise ValueError('Invalid source warmup page')
    current=_read_control(connection)
    with connection.begin_nested():
        for source in identities:
            _admitted(connection);_ensure_directory(connection,current,source)
    return dict(primed=len(identities),matches=False)


def _admitted(connection):
    generation_context.require_active()
    entry=connection.info.get('console_projection_budget')
    if (not isinstance(entry,tuple) or len(entry)!=2 or entry[0] is None
            or entry[0] is not connection.get_transaction() or type(entry[1]) not in (int,float)
            or not math.isfinite(entry[1])):
        raise Unavailable('RAW_EPOCH_EXPLICIT_ADMISSION_REQUIRED')
    remaining=entry[1]-time.monotonic()
    if remaining<=0:raise Unavailable('RAW_EPOCH_TIME_BUDGET')
    if connection.dialect.name!='postgresql':raise Unavailable('RAW_EPOCH_ENGINE_UNSUPPORTED')
    # Enrollment should yield quickly to the operational transaction, rather
    # than wait long enough for a multi-key lock cycle to victimize a worker.
    connection.execute(text("SELECT set_config('lock_timeout','10ms',true), "
        "set_config('statement_timeout',:timeout,true)"),
        dict(timeout=f'{max(1,int(remaining*1000))}ms')).close()


def _schema(connection):
    name=connection.scalar(text('SELECT current_schema()'))
    if not isinstance(name,str) or not name or len(name)>63:raise Unavailable('RAW_EPOCH_SCHEMA_UNAVAILABLE')
    return connection.dialect.identifier_preparer.quote(name)


def _qualified(schema,name):return schema+'."'+name+'"'


def _subscribers(raw,limit):
    if not isinstance(raw,str) or len(raw)>MAX_SUBSCRIBERS_JSON:raise Unavailable('RAW_EPOCH_SUBSCRIBERS_INCOMPATIBLE')
    value=json.loads(raw)
    if (not isinstance(value,list) or any(not originals._integer(item,minimum=1) for item in value)
            or value!=sorted(set(value))):raise Unavailable('RAW_EPOCH_SUBSCRIBERS_INCOMPATIBLE')
    if len(value)>limit:raise AdmissionRequired('RAW_EPOCH_FANOUT_ADMISSION_REQUIRED')
    return value


def _ensure_epoch(connection,current,source):
    from sqlalchemy.dialects.postgresql import insert
    statement=insert(epochs).values(source_id=source,protocol=VERSION,tracking=current['tracking'],cookie=uuid4().hex)
    connection.execute(statement.on_conflict_do_nothing(index_elements=[epochs.c.source_id]))
    row=connection.execute(select(epochs).where(epochs.c.source_id==source)).mappings().first()
    if not _known_epoch(row,current):raise Unavailable('RAW_EPOCH_SOURCE_INCOMPATIBLE')


def _known_epoch(row,current):
    return bool(row and type(row['protocol']) is int and row['protocol']==VERSION
        and row['tracking']==current['tracking'] and _hex(row['cookie']) and (
            row['writer_xid'] is None or isinstance(row['writer_xid'],str) and row['writer_xid'].isascii()
            and row['writer_xid'].isdecimal() and str(int(row['writer_xid']))==row['writer_xid']
            and 0<int(row['writer_xid'])<2**64))


def prepare(connection,*,fanout_limit=DEFAULT_FANOUT):
    """Explicit empty metadata only. No domain enumeration or trigger install."""
    _admitted(connection)
    if not originals._integer(fanout_limit,minimum=1,maximum=MAX_FANOUT):raise ValueError('Invalid raw fanout admission')
    with connection.begin_nested():
        present=inspect(connection).has_table(control.name)
        if present:
            existing=connection.execute(select(1).select_from(control).limit(1)).first()
            if existing:
                current=_read_control(connection)
                if current['fanout_limit']!=fanout_limit:raise Unavailable('RAW_EPOCH_CONTRACT_CHANGE_REQUIRES_REBUILD')
                return current
        for table in (keys,epochs,changes,directories):
            if inspect(connection).has_table(table.name) and connection.execute(select(1).select_from(table).limit(1)).first():
                raise Unavailable('RAW_EPOCH_ORPHAN_METADATA_PRESERVED')
        metadata.create_all(connection)
        if not _physical_ready(connection):raise Unavailable('RAW_EPOCH_PHYSICAL_CONTRACT_PRESERVED')
        connection.execute(control.insert().values(id=1,protocol=VERSION,tracking=uuid4().hex,
            fanout_limit=fanout_limit,installed_json='[]'))
        current=_read_control(connection)
        _ensure_epoch(connection,current,0)
        _ensure_directory(connection,current,0)
        return current


def enroll(connection,source,dependencies):
    """One all-or-nothing admitted page; does not establish closure/readiness."""
    _admitted(connection)
    if (not originals._integer(source,minimum=1) or not isinstance(dependencies,list) or len(dependencies)>MAX_PAGE
            or any(not isinstance(key,tuple) or len(key)!=2 or key[0] not in KINDS
                or not originals._integer(key[1],minimum=1) for key in dependencies)
            or len(set(dependencies))!=len(dependencies)):
        raise ValueError('Invalid raw dependency page')
    current=_read_control(connection)
    if current['installed'] and not ready(connection,require_all=False):
        raise Unavailable('RAW_EPOCH_GUARDS_NOT_READY')
    schema=_schema(connection);table=_qualified(schema,keys.name)
    statement=text(f'''INSERT INTO {table} AS k(kind,identity_id,protocol,tracking,subscribers_json)
      VALUES(:kind,:identity,{VERSION},:tracking,:initial)
      ON CONFLICT(kind,identity_id) DO UPDATE SET subscribers_json=(
        SELECT jsonb_agg(v ORDER BY v)::text FROM (
          SELECT DISTINCT value::bigint AS v FROM jsonb_array_elements_text(k.subscribers_json::jsonb)
          UNION SELECT CAST(:source AS bigint)) all_sources)
      WHERE k.protocol={VERSION} AND k.tracking=:tracking
      RETURNING protocol,tracking,subscribers_json''')
    with connection.begin_nested():
        _ensure_epoch(connection,current,0);_ensure_epoch(connection,current,source)
        _ensure_directory(connection,current,source)
        for kind,identity in sorted(dependencies):
            _admitted(connection)
            before=connection.execute(select(keys.c.protocol,keys.c.tracking,
                func.substr(keys.c.subscribers_json,1,MAX_SUBSCRIBERS_JSON+1)).where(keys.c.kind==kind,keys.c.identity_id==identity)).first()
            if before:
                if before[0]!=VERSION or before[1]!=current['tracking']:raise Unavailable('RAW_EPOCH_KEY_INCOMPATIBLE')
                _subscribers(before[2],current['fanout_limit'])
            row=connection.execute(statement,dict(kind=kind,identity=identity,tracking=current['tracking'],
                initial=_json([source]),source=source)).mappings().first()
            if row is None:raise Unavailable('RAW_EPOCH_KEY_INCOMPATIBLE')
            _subscribers(row['subscribers_json'],current['fanout_limit'])
    return dict(enrolled=len(dependencies),source_id=source,tracking=current['tracking'],matches=False)


def enroll_and_replay(connection,source,dependencies,identities,*,experimental_attempts=False,
                      experimental_tasks=False):
    """One atomic dependency page plus unconditional native-input replay debt.

    Enrollment alone cannot relay a mutation that an unsubscribed owner's
    Root already consumed. Queue fresh identities even when no old signal
    survives. The SAME Root must apply/ACK them; this call never reads domain
    bodies, changes operational state, ACKs anything, or certifies closure.

    Exact replayable objects/waves/queues are subscribed automatically. Group
    subscriptions for ownership/membership remain an explicit closure-driver
    obligation. A later read-only verification pass must validate the complete
    dependency graph AFTER this replay debt drains, not reuse a pre-relay stamp.
    Restore-attempt and task replay are separate private opt-ins and require
    their respective hooks. Callers remain responsible for supplying and
    verifying the corresponding wave dependencies; these options do not add
    either category to the ordinary closure.
    """
    _admitted(connection)
    if (type(experimental_attempts) is not bool or type(experimental_tasks) is not bool
            or not originals._integer(source,minimum=1) or not isinstance(dependencies,list)
            or len(dependencies)>MAX_PAGE or any(not isinstance(key,tuple) or len(key)!=2
                or not isinstance(key[0],str) or key[0] not in KINDS
                or not originals._integer(key[1],minimum=1) for key in dependencies)
            or len(set(dependencies))!=len(dependencies)
            or not isinstance(identities,list) or not 1<=len(identities)<=MAX_PAGE
            or any(not isinstance(key,tuple) or len(key)!=2 or not isinstance(key[0],str)
                or (key[0] not in TRACKED
                    and not (experimental_attempts and key[0]=='restore_attempts')
                    and not (experimental_tasks and key[0]=='tasks'))
                or not originals._integer(key[1],minimum=1)
                or key[0]=='sources' and key[1]!=source
                or key[0]=='runtime_settings' and key[1]!=1 for key in identities)
            or len(set(identities))!=len(identities)):
        raise ValueError('Exact bounded enrollment and native replay page required')
    dependency_set=set(dependencies)|{key for key in identities if key[0] in EXACT}
    if len(dependency_set)>MAX_PAGE:raise ValueError('Combined dependency page exceeds admission')
    from sqlalchemy.dialects.postgresql import insert
    cookie=uuid4().hex
    with connection.begin_nested():
        # Only Root/admin owns this row; native writers never lock/read its
        # service clock. Pin the metadata lineage, not an operational source.
        connection.execute(select(control.c.id).where(control.c.id==1).with_for_update(read=True))
        if not ready(connection):raise Unavailable('RAW_EPOCH_RELAY_GUARDS_NOT_READY')
        experimental_ready=False
        experimental=[dict(kind=kind) for kind,_identity in identities
                      if kind in EXPERIMENTAL_RECEIPT_KINDS]
        if experimental:
            experimental_ready=_experimental_receipts_ready(connection,experimental)
            if not experimental_ready:
                suffix=('ATTEMPT' if {row['kind'] for row in experimental}=={'restore_attempts'}
                        else 'TASK' if {row['kind'] for row in experimental}=={'tasks'}
                        else 'EXPERIMENTAL')
                raise Unavailable(f'RAW_EPOCH_RELAY_{suffix}_HOOK_NOT_READY')
        current=_read_control(connection)
        enrolled=enroll(connection,source,sorted(dependency_set))
        scopes=set()
        for scope,kind,identity in sorted((0 if kind=='runtime_settings' else source,kind,identity)
                for kind,identity in identities):
            _admitted(connection)
            previous=connection.execute(select(changes).where(changes.c.source_id==scope,
                changes.c.kind==kind,changes.c.identity_id==identity).limit(1).with_for_update()).mappings().first()
            if previous:
                previous=_receipt(dict(previous),current,experimental_ready=experimental_ready)
                if previous['schedule_state']!='READY':raise Unavailable('RAW_EPOCH_RELAY_HELD_PRESERVED')
            statement=insert(changes).values(source_id=scope,kind=kind,identity_id=identity,
                protocol=VERSION,tracking=current['tracking'],cookie=cookie)
            # An absent row may have been inserted concurrently since our PK
            # probe. Validate its complete known scheduling envelope in SQL;
            # never overwrite a future/corrupt/HELD winner of that race.
            known=(changes.c.protocol==VERSION)&(changes.c.tracking==current['tracking'])&(
                changes.c.schedule_state=='READY')&changes.c.hold_reason.is_(None)&(
                changes.c.queue_seq>0)&changes.c.cookie.op('~')('^[0-9a-f]{32}$')
            statement=statement.on_conflict_do_update(index_elements=[changes.c.source_id,changes.c.kind,
                changes.c.identity_id],set_=dict(cookie=cookie,queue_seq=text('DEFAULT')),where=known).returning(*changes.c)
            row=connection.execute(statement).mappings().first()
            if row is None:raise Unavailable('RAW_EPOCH_RELAY_RECEIPT_PRESERVED')
            _receipt(dict(row),current,experimental_ready=experimental_ready)
            if row['cookie']!=cookie:raise Unavailable('RAW_EPOCH_RELAY_RECEIPT_CHANGED')
            scopes.add(scope)
    return dict(enrolled=enrolled['enrolled'],replayed=len(identities),source_id=source,
        scopes=sorted(scopes),tracking=current['tracking'],replay_cookie=cookie,
        matches=False,readers_enabled=False)


def prime_groups(connection,dependencies):
    """Admitted legacy-parent warmup, not original enumeration/activation.

    Before enabling a real installation, its preparation job must enumerate
    existing waves/queues in paid pages and call this. New parents prime their
    group in the same transaction. Do not enable an unwarmed live installation.
    """
    _admitted(connection)
    groups={value[0] for value in GROUPS.values()}
    if (not isinstance(dependencies,list) or len(dependencies)>MAX_PAGE
            or any(not isinstance(key,tuple) or len(key)!=2 or key[0] not in groups
                or not originals._integer(key[1],minimum=1) for key in dependencies)
            or len(set(dependencies))!=len(dependencies)):raise ValueError('Invalid raw group warmup page')
    from sqlalchemy.dialects.postgresql import insert
    current=_read_control(connection)
    with connection.begin_nested():
        for kind,identity in sorted(dependencies):
            _admitted(connection)
            statement=insert(keys).values(kind=kind,identity_id=identity,protocol=VERSION,
                tracking=current['tracking'],subscribers_json='[]')
            connection.execute(statement.on_conflict_do_nothing(index_elements=[keys.c.kind,keys.c.identity_id]))
            row=connection.execute(select(keys).where(keys.c.kind==kind,keys.c.identity_id==identity)).mappings().first()
            if not row or row['protocol']!=VERSION or row['tracking']!=current['tracking']:
                raise Unavailable('RAW_EPOCH_KEY_INCOMPATIBLE')
            _subscribers(row['subscribers_json'],current['fanout_limit'])
    return dict(primed=len(dependencies),matches=False)


def _notify_body(schema,current):
    key_table=_qualified(schema,keys.name);change_table=_qualified(schema,changes.name)
    directory_table=_qualified(schema,directories.name)
    tracking=current['tracking'];limit=current['fanout_limit']
    return f'''
DECLARE key_kind text; key_id bigint; raw text; subscribers bigint[]; targets bigint[];
        wanted bigint[]; identities bigint[]; grouping text; parent_group text; own_xid text; own_token text;
        affected bigint; expected bigint; scope_id bigint;
BEGIN
  own_xid:=pg_current_xact_id()::text;
  IF current_setting('raijin.original_epoch_writer_xid',true) IS DISTINCT FROM own_xid THEN
    own_token:=md5(random()::text||clock_timestamp()::text);
    PERFORM set_config('raijin.original_epoch_writer_xid',own_xid,true);
    PERFORM set_config('raijin.original_epoch_writer_token',own_token,true);
  ELSE own_token:=current_setting('raijin.original_epoch_writer_token',true); END IF;
  IF own_token IS NULL OR own_token!~'^[0-9a-f]{{32}}$'
    THEN RAISE EXCEPTION 'RAW_EPOCH_TRANSACTION_MARKER_INCOMPATIBLE' USING ERRCODE='55000'; END IF;
  -- A group born with its parent cannot force an unrelated file to wait on
  -- the first lazy INSERT of an otherwise-empty group registry row.
  parent_group:=CASE p_kind WHEN 'waves' THEN 'wave-objects' WHEN 'transfer_queue_items' THEN 'queue-segments' ELSE NULL END;
  IF parent_group IS NOT NULL AND p_new_id>0 THEN
    INSERT INTO {key_table}(kind,identity_id,protocol,tracking,subscribers_json)
      VALUES(parent_group,p_new_id,{VERSION},'{tracking}','[]') ON CONFLICT(kind,identity_id) DO NOTHING;
  END IF;
  grouping:=CASE p_kind WHEN 'objects' THEN 'wave-objects'
    WHEN 'transfer_lane_segments' THEN 'queue-segments' ELSE NULL END;
  targets:=ARRAY[]::bigint[];
  FOR key_kind,key_id IN SELECT k,i FROM (VALUES
    (CASE WHEN p_kind IN ('objects','waves','transfer_queue_items') THEN p_kind END,p_old_id),
    (CASE WHEN p_kind IN ('objects','waves','transfer_queue_items') THEN p_kind END,p_new_id),
    (grouping,p_old_group),(grouping,p_new_group)) x(k,i)
    WHERE k IS NOT NULL AND i>0 GROUP BY k,i ORDER BY k,i LOOP
    -- SHARE locks are compatible between operational writers of different
    -- objects in the same wave. They still exclude enrollment's UPDATE.
    -- Absence NEVER skips notification: unconditional UPSERT handles phantoms.
    SELECT subscribers_json INTO raw FROM {key_table} r WHERE r.kind=key_kind AND r.identity_id=key_id
      AND r.protocol={VERSION} AND r.tracking='{tracking}' FOR SHARE;
    IF NOT FOUND THEN
      INSERT INTO {key_table} AS r(kind,identity_id,protocol,tracking,subscribers_json)
        VALUES(key_kind,key_id,{VERSION},'{tracking}','[]')
        ON CONFLICT(kind,identity_id) DO UPDATE SET subscribers_json=r.subscribers_json
        WHERE r.protocol={VERSION} AND r.tracking='{tracking}' RETURNING subscribers_json INTO raw;
      IF NOT FOUND THEN RAISE EXCEPTION 'RAW_EPOCH_KEY_INCOMPATIBLE' USING ERRCODE='55000'; END IF;
    END IF;
    IF jsonb_typeof(raw::jsonb)<>'array' OR jsonb_array_length(raw::jsonb)>{limit}
      THEN RAISE EXCEPTION 'RAW_EPOCH_SUBSCRIBERS_INCOMPATIBLE' USING ERRCODE='55000'; END IF;
    SELECT coalesce(array_agg(DISTINCT value::bigint ORDER BY value::bigint),ARRAY[]::bigint[])
      INTO subscribers FROM jsonb_array_elements_text(raw::jsonb);
    IF EXISTS(SELECT 1 FROM unnest(subscribers) s WHERE s IS NULL OR s<=0)
       OR to_jsonb(subscribers)<>raw::jsonb
      THEN RAISE EXCEPTION 'RAW_EPOCH_SUBSCRIBERS_INCOMPATIBLE' USING ERRCODE='55000'; END IF;
    targets:=targets||subscribers;
  END LOOP;
  SELECT coalesce(array_agg(DISTINCT s ORDER BY s),ARRAY[]::bigint[]) INTO wanted
    FROM unnest(targets||ARRAY[p_old_source,p_new_source]) s
    WHERE s>0 OR (s=0 AND p_kind='runtime_settings');
  SELECT coalesce(array_agg(DISTINCT i ORDER BY i),ARRAY[]::bigint[]) INTO identities
    FROM unnest(ARRAY[p_old_id,p_new_id]) i WHERE i>0;
  FOR scope_id IN SELECT unnest(wanted) LOOP
    -- Membership is permanent for this tracking lineage. Plain existence
    -- reads never lock the Root-owned service clock/cursor. Warm legacy
    -- sources first; a new source primes its directory before children exist.
    -- Absence still falls through to unconditional INSERT, including old RR.
    IF NOT EXISTS(SELECT 1 FROM {directory_table} d WHERE d.source_id=scope_id AND d.tracking='{tracking}') THEN
      INSERT INTO {directory_table}(source_id,tracking,protocol) VALUES(scope_id,'{tracking}',{VERSION})
        ON CONFLICT(source_id,tracking) DO NOTHING;
    END IF;
  END LOOP;
  INSERT INTO {change_table} AS q(source_id,kind,identity_id,protocol,tracking,cookie)
    SELECT s,p_kind,i,{VERSION},'{tracking}',own_token FROM unnest(wanted) s CROSS JOIN unnest(identities) i
      WHERE s<>0 OR (p_kind='runtime_settings' AND i=1) ORDER BY s,i
    ON CONFLICT(source_id,kind,identity_id) DO UPDATE SET cookie=excluded.cookie,
      schedule_state='READY',hold_reason=NULL,
      queue_seq=CASE WHEN q.schedule_state='HELD' THEN excluded.queue_seq ELSE q.queue_seq END
      WHERE q.protocol={VERSION} AND q.tracking='{tracking}' AND q.cookie IS DISTINCT FROM excluded.cookie
        AND ((q.schedule_state='READY' AND q.hold_reason IS NULL) OR
          (q.schedule_state='HELD' AND q.hold_reason IN ('RECEIPT_INCOMPATIBLE','SOURCE_EPOCH_UNAVAILABLE','ACK_UNAVAILABLE')));
  GET DIAGNOSTICS affected=ROW_COUNT;
  SELECT count(*) INTO expected FROM unnest(wanted) s CROSS JOIN unnest(identities) i
    WHERE s<>0 OR (p_kind='runtime_settings' AND i=1);
  IF affected<>expected THEN
    -- Only same-transaction no-ops or unknown metadata need this check.
    -- A flattenable anti-join here can hash/scan the ENTIRE pending history
    -- once per native row. LIMIT makes each lateral lookup an exact PK seek.
    IF EXISTS(SELECT 1 FROM unnest(wanted) s CROSS JOIN unnest(identities) i
      LEFT JOIN LATERAL (SELECT q.protocol,q.tracking,q.cookie,q.schedule_state,q.hold_reason FROM {change_table} q
        WHERE q.source_id=s AND q.kind=p_kind AND q.identity_id=i LIMIT 1) receipt ON true
      WHERE (s<>0 OR (p_kind='runtime_settings' AND i=1)) AND
        (receipt.protocol IS DISTINCT FROM {VERSION} OR receipt.tracking IS DISTINCT FROM '{tracking}'
          OR receipt.cookie IS DISTINCT FROM own_token OR receipt.schedule_state IS DISTINCT FROM 'READY'
          OR receipt.hold_reason IS NOT NULL))
      THEN RAISE EXCEPTION 'RAW_EPOCH_CHANGE_INCOMPATIBLE' USING ERRCODE='55000'; END IF;
  END IF;
END;
'''


def _trigger_body(schema,kind):
    owner=lambda side: (f'CASE WHEN {side}.id=1 THEN 0 ELSE NULL END' if kind=='runtime_settings'
        else f'{side}.id' if kind=='sources'
        else f"CASE WHEN {side}.kind='CONTINUOUS_TRANSFER_LEASES_RECOVERED' THEN {side}.source_id ELSE NULL END" if kind=='events'
        else f'{side}.source_id')
    group=lambda side: f'{side}.{GROUPS[kind][1]}' if kind in GROUPS else 'NULL'
    notify=_qualified(schema,NOTIFY)
    return f'''
BEGIN
  IF TG_OP='INSERT' THEN PERFORM {notify}('{kind}',NULL,NEW.id,NULL,{owner('NEW')},NULL,{group('NEW')});
  ELSIF TG_OP='DELETE' THEN PERFORM {notify}('{kind}',OLD.id,NULL,{owner('OLD')},NULL,{group('OLD')},NULL);
  ELSE PERFORM {notify}('{kind}',OLD.id,NEW.id,{owner('OLD')},{owner('NEW')},{group('OLD')},{group('NEW')}); END IF;
  RETURN NULL;
END;
'''


def _trigger_sql(schema,kind):
    cols=','.join('"'+name+'"' for name in ('id',*TRACKED[kind]))
    name=PREFIX+kind
    return (f'CREATE TRIGGER "{name}" AFTER INSERT OR UPDATE OF {cols} OR DELETE ON {_qualified(schema,kind)} '
        f'FOR EACH ROW EXECUTE FUNCTION {_qualified(schema,name)}()')


def _functions(connection,names):
    return list(connection.execute(text('SELECT p.oid,p.proname,substr(p.prosrc,1,:bound) AS body,'
        'p.proargtypes::text AS arguments,p.prorettype::regtype::text AS returns,l.lanname,'
        'p.provolatile,p.proisstrict,p.prosecdef,p.proconfig,p.proretset,p.prokind,p.proleakproof '
        'FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang '
        'WHERE n.nspname=current_schema() AND p.proname IN :names ORDER BY p.proname,p.oid LIMIT :rows')
        .bindparams(bindparam('names',expanding=True)),
        dict(bound=MAX_FUNCTION+1,names=names,rows=len(names)+1)).mappings())


def _function_known(row,body,notify):
    return (row['body']==body and row['arguments']==('25 20 20 20 20 20 20' if notify else '')
        and row['returns']==('void' if notify else 'trigger') and row['lanname']=='plpgsql'
        and row['provolatile']=='v' and row['proisstrict'] is False and row['prosecdef'] is False
        and row['proconfig'] is None and row['proretset'] is False and row['prokind']=='f'
        and row['proleakproof'] is False)


def _create_function(connection,schema,name,body,*,notify=False):
    records=_functions(connection,[name])
    if records:
        if len(records)!=1 or not _function_known(records[0],body,notify):
            raise Unavailable('RAW_EPOCH_FUTURE_FUNCTION_PRESERVED')
        return
    arguments=('p_kind text,p_old_id bigint,p_new_id bigint,p_old_source bigint,'
        'p_new_source bigint,p_old_group bigint,p_new_group bigint') if notify else ''
    connection.execute(text(f'CREATE FUNCTION {_qualified(schema,name)}({arguments}) RETURNS '
        f'{"void" if notify else "trigger"} LANGUAGE plpgsql AS $raw_epoch${body}$raw_epoch$'))


def install(connection,*,kinds=None):
    """Explicit staged installer only; never called by create_schema/migration."""
    _admitted(connection)
    kinds=sorted(TRACKED) if kinds is None else kinds
    if (not isinstance(kinds,list) or not kinds or any(kind not in TRACKED for kind in kinds)
            or kinds!=sorted(set(kinds))):raise ValueError('Exact sorted original table set required')
    current=_read_control(connection);schema=_schema(connection)
    inspector=inspect(connection)
    with connection.begin_nested():
        for kind in kinds:
            _admitted(connection)
            columns={col['name'] for col in inspector.get_columns(kind)}
            if not {'id',*TRACKED[kind]}<=columns:raise Unavailable('RAW_EPOCH_ORIGINAL_CONTRACT_MISSING')
        _ensure_epoch(connection,current,0)
        _create_function(connection,schema,NOTIFY,_notify_body(schema,current),notify=True)
        for kind in kinds:
            _admitted(connection)
            name=PREFIX+kind
            existing=connection.execute(text('SELECT t.tgenabled FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid '
                'JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND c.relname=:kind '
                'AND t.tgname=:name AND NOT t.tgisinternal'),dict(kind=kind,name=name)).first()
            if existing:
                if existing[0]!='O':raise Unavailable('RAW_EPOCH_DISABLED_TRIGGER_PRESERVED')
                continue
            _create_function(connection,schema,name,_trigger_body(schema,kind))
            connection.execute(text(_trigger_sql(schema,kind)))
        all_kinds=sorted(set(current['installed'])|set(kinds))
        connection.execute(control.update().where(control.c.id==1).values(installed_json=_json(all_kinds)))
        if not ready(connection,require_all=False):raise Unavailable('RAW_EPOCH_TRIGGER_CONTRACT_MISMATCH')
    return dict(installed=all_kinds,tracking=current['tracking'],matches=False)


def _physical_ready(connection,*,target=None):
    """Fixed catalog envelopes, before any metadata body or pending queue read.

    A dropped/changed index must not turn a bounded LIMIT into a full-history
    sort. A future TEXT column must not bypass the declared VARCHAR envelope.
    Canonical signals cannot be unlogged or disappear on server restart.
    """
    tables=list((metadata if target is None else target).tables.values());names=[table.name for table in tables]
    expected={(table.name,column.name):(20 if isinstance(column.type,BigInteger)
        else 23 if isinstance(column.type,Integer) else 1043,
        column.type.length+4 if isinstance(column.type,String) else -1,
        not column.nullable,('a' if column.identity.always else 'd') if column.identity is not None else '')
        for table in tables for column in table.c}
    query=text('SELECT c.relname,a.attname,a.atttypid,a.atttypmod,a.attnotnull,a.attidentity,'
        'a.attgenerated,c.relpersistence,c.relkind FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid '
        'JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() '
        'AND c.relname IN :tables AND a.attname IN :columns AND a.attnum>0 AND NOT a.attisdropped LIMIT :bound')
    query=query.bindparams(bindparam('tables',expanding=True),bindparam('columns',expanding=True))
    rows=list(connection.execute(query,dict(tables=names,columns=sorted({key[1] for key in expected}),bound=len(expected)+1)))
    if (len(rows)!=len(expected) or any((row[0],row[1]) not in expected
            or tuple(row[2:6])!=expected[(row[0],row[1])] or tuple(row[6:])!=('','p','r') for row in rows)):return False
    indexes={(table.name,table.name+'_pkey'):(True,tuple(column.name for column in table.primary_key.columns))
        for table in tables}
    indexes.update({(table.name,index.name):(False,tuple(column.name for column in index.columns))
        for table in tables for index in table.indexes})
    query=text('SELECT t.relname,x.relname,i.indisvalid,i.indisready,i.indislive,i.indisunique,i.indisprimary,'
        'i.indpred IS NULL,i.indexprs IS NULL,am.amname,i.indnkeyatts,i.indnatts,i.indoption::smallint[], '
        'ARRAY(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY k(attnum,n) '
        'LEFT JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=k.attnum ORDER BY k.n),'
        'NOT EXISTS(SELECT 1 FROM unnest(i.indclass) k(opclass) JOIN pg_opclass o ON o.oid=k.opclass WHERE NOT o.opcdefault),'
        'i.indcollation::oid[],ARRAY(SELECT a.attcollation FROM unnest(i.indkey) WITH ORDINALITY k(attnum,n) '
        'LEFT JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=k.attnum ORDER BY k.n) '
        'FROM pg_index i JOIN pg_class t ON t.oid=i.indrelid JOIN pg_class x ON x.oid=i.indexrelid '
        'JOIN pg_namespace n ON n.oid=t.relnamespace JOIN pg_am am ON am.oid=x.relam '
        'WHERE n.nspname=current_schema() AND t.relname IN :tables AND x.relname IN :indexes LIMIT :bound')
    query=query.bindparams(bindparam('tables',expanding=True),bindparam('indexes',expanding=True))
    rows=list(connection.execute(query,dict(tables=names,indexes=[key[1] for key in indexes],bound=len(indexes)+1)))
    if len(rows)!=len(indexes):return False
    for row in rows:
        known=indexes.get((row[0],row[1]))
        if known is None:return False
        primary,columns=known;size=len(columns)
        if (tuple(row[2:10])!=(True,True,True,primary,primary,True,True,'btree')
                or tuple(row[10:12])!=(size,size) or row[12]!=[0]*size
                or row[13]!=list(columns) or row[14] is not True or row[15]!=row[16]):return False
    return True


def ready(connection,*,require_all=True):
    """Bounded catalog/PK metadata only; no domain scan or repair."""
    if connection.dialect.name!='postgresql':return False
    try:
        # The physical envelope checks every declared column and index in all
        # metadata tables, so a missing table already fails that single bounded
        # catalog check. Separate has_table probes only repeated the work.
        if not _physical_ready(connection):return False
        current=_read_control(connection,physical_checked=True);schema=_schema(connection)
        kinds=current['installed']
        if not kinds or require_all and kinds!=sorted(TRACKED):return False
        bodies=_functions(connection,[NOTIFY,*[PREFIX+kind for kind in kinds]])
        expected={NOTIFY:_notify_body(schema,current),**{PREFIX+kind:_trigger_body(schema,kind) for kind in kinds}}
        if len(bodies)!=len(expected) or any(not _function_known(row,expected[row['proname']],row['proname']==NOTIFY) for row in bodies):return False
        functions={row['proname']:row['oid'] for row in bodies}
        rows=connection.execute(text('SELECT c.relname,t.tgenabled,t.tgtype,t.tgfoid,t.tgqual IS NULL,t.tgnargs,'
                'ARRAY(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid=t.tgrelid '
                'AND a.attnum=ANY(t.tgattr::smallint[]) ORDER BY a.attname) FROM pg_trigger t '
                'JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace '
                'WHERE n.nspname=current_schema() AND c.relname=ANY(:kinds) '
                'AND t.tgname=:prefix || c.relname AND NOT t.tgisinternal'),
                dict(kinds=kinds,prefix=PREFIX)).all()
        triggers={row[0]:row[1:] for row in rows}
        if len(rows)!=len(kinds) or set(triggers)!=set(kinds):return False
        for kind in kinds:
            row=triggers[kind]
            if (not row or tuple(row[:5])!=('O',29,functions[PREFIX+kind],True,0)
                    or row[5]!=sorted({'id',*TRACKED[kind]})):return False
        return True
    except (Unavailable,ValueError,TypeError,KeyError):return False


def snapshot(connection,source):
    """Read-only, fixed-size identity; not a fence certificate or reader gate."""
    if not originals._integer(source,minimum=1):raise ValueError('Exact original source required')
    if not ready(connection):raise Unavailable('RAW_EPOCH_GUARDS_NOT_READY')
    current=_read_control(connection,physical_checked=True)
    # Read both identities, pending signals and writer marker at one SQL
    # snapshot. Do not cache across either side of a reference operation.
    query=select(epochs,directories,
        text("pg_current_xact_id_if_assigned()::text AS own_xid"),
        func.current_setting('raijin.original_epoch_writer_xid',True).label('writer_marker'),
        _pending_expression(source).label('has_pending')).select_from(epochs.outerjoin(
            directories,(directories.c.source_id==epochs.c.source_id)
            & (directories.c.tracking==current['tracking']))).where(epochs.c.source_id.in_([0,source]))
    rows={row[epochs.c.source_id]:row for row in connection.execute(query).mappings()}
    if set(rows)!={0,source} or any(not _known_epoch(row,current) for row in rows.values()):raise Unavailable('RAW_EPOCH_SOURCE_UNAVAILABLE')
    if any(not _known_directory({col.name:row[col] for col in directories.c},current)
           for row in rows.values()):
        raise Unavailable('RAW_EPOCH_DIRECTORY_UNAVAILABLE')
    own,marker=rows[0]['own_xid'],rows[0]['writer_marker']
    if own is not None and marker==own:
        raise Unavailable('RAW_EPOCH_OPERATIONAL_WRITER_NOT_REFERENCE')
    if rows[0]['has_pending']:raise Unavailable('RAW_EPOCH_PENDING')
    return dict(protocol=VERSION,tracking=current['tracking'],source_id=source,
        source_cookie=rows[source]['cookie'],settings_cookie=rows[0]['cookie'])


def validate_stamp(stamp):
    if (not isinstance(stamp,dict) or set(stamp)!={'protocol','tracking','source_id','source_cookie','settings_cookie'}
            or type(stamp['protocol']) is not int or stamp['protocol']!=VERSION
            or not originals._integer(stamp['source_id'],minimum=1)
            or any(not _hex(stamp[key]) for key in ('tracking','source_cookie','settings_cookie'))):
        raise Unavailable('RAW_EPOCH_STAMP_INCOMPATIBLE')


def unchanged(connection,stamp):
    validate_stamp(stamp)
    try:return snapshot(connection,stamp['source_id'])==stamp
    except Unavailable as error:
        if str(error)=='RAW_EPOCH_PENDING':return False
        raise


def pending(connection,source):
    """Two indexed prefix probes; never globally empty or COUNT(history)."""
    if not originals._integer(source,minimum=1):raise ValueError('Exact original source required')
    return bool(connection.scalar(select(_pending_expression(source))))


def _pending_expression(source):
    # Keep separate equality probes so even a large unrelated queue cannot
    # turn an IN + LIMIT into a sequential search for an absent source.
    def has(scope):
        return select(1).select_from(changes).where(changes.c.source_id==scope).exists()
    return has(0) | has(source)


def _experimental_receipts_ready(connection,rows):
    """One readiness check per bounded batch; ordinary receipts do no I/O."""
    kinds={row['kind'] for row in rows if isinstance(row,dict)
           and isinstance(row.get('kind'),str) and row['kind'] in EXPERIMENTAL_RECEIPT_KINDS}
    if not kinds:
        return False
    if connection is None:
        return False
    if 'restore_attempts' in kinds:
        from app import console_flight_board_attempt_epoch as attempt
        if not attempt.ready(connection):
            return False
    if 'tasks' in kinds:
        from app import console_flight_board_task_epoch as task
        if not task.ready(connection):
            return False
    return True


def _receipt(row,current,*,experimental_ready=False):
    names={'source_id','kind','identity_id','protocol','tracking','cookie','queue_seq','schedule_state','hold_reason'}
    if (not isinstance(row,dict) or set(row)!=names or not originals._integer(row['source_id'])
            or (row['kind'] not in TRACKED and row['kind'] not in EXPERIMENTAL_RECEIPT_KINDS)
            or not originals._integer(row['identity_id'],minimum=1)
            or type(row['protocol']) is not int or row['protocol']!=VERSION or row['tracking']!=current['tracking']
            or not _hex(row['cookie']) or not originals._integer(row['queue_seq'],minimum=1)
            or row['schedule_state'] not in {'READY','HELD'}
            or (row['hold_reason'] is not None if row['schedule_state']=='READY' else row['hold_reason'] not in HOLD_REASONS)
            or row['source_id']==0 and (row['kind']!='runtime_settings' or row['identity_id']!=1)):
        raise Unavailable('RAW_EPOCH_RECEIPT_INCOMPATIBLE')
    if row['kind'] in EXPERIMENTAL_RECEIPT_KINDS:
        if experimental_ready is not True:
            raise Unavailable('RAW_EPOCH_RECEIPT_INCOMPATIBLE')
    return dict(row)


def change_page(connection,source,*,limit=MAX_PAGE,lock=True):
    """Admitted input page for the SAME Root, not a new consolidator.

    Starts at the oldest surviving sequence every time. No high-ID cursor may
    skip a late commit. Acknowledgment requires the caller to apply the native
    identities within the same transaction first.
    """
    _admitted(connection)
    if (not originals._integer(source) or not originals._integer(limit,minimum=1,maximum=MAX_PAGE)
            or type(lock) is not bool):raise ValueError('Invalid raw change page')
    current=_read_control(connection)
    query=select(changes).where(changes.c.source_id==source).order_by(changes.c.queue_seq,changes.c.kind,changes.c.identity_id).limit(limit)
    if lock:query=query.with_for_update(skip_locked=True)
    rows=[dict(row) for row in connection.execute(query).mappings()]
    ready=_experimental_receipts_ready(connection,rows)
    return [_receipt(row,current,experimental_ready=ready) for row in rows]


def acknowledge(connection,receipts):
    """Only AFTER applying these native inputs in the enclosing Root unit.

    This low-level receipt operation does not prove that obligation or grant a
    comparison certificate. Changed/newer receipts are never acknowledged.
    """
    _admitted(connection)
    if not isinstance(receipts,list) or len(receipts)>MAX_PAGE:raise ValueError('Invalid raw receipts')
    current=_read_control(connection)
    ready=_experimental_receipts_ready(connection,receipts)
    receipts=[_receipt(row,current,experimental_ready=ready) for row in receipts]
    if any(row['schedule_state']!='READY' for row in receipts):raise Unavailable('RAW_EPOCH_HELD_NOT_APPLIED')
    identities=[(row['source_id'],row['kind'],row['identity_id']) for row in receipts]
    if len(identities)!=len(set(identities)):raise ValueError('Duplicate raw receipt')
    with connection.begin_nested():
        touched=set();count=0
        for row in receipts:
            _admitted(connection)
            deleted=connection.execute(delete(changes).where(*[
                changes.c[name]==row[name] for name in row])).rowcount
            if deleted:count+=deleted;touched.add(row['source_id'])
        for source in sorted(touched):
            _ensure_epoch(connection,current,source)
            updated=connection.execute(epochs.update().where(epochs.c.source_id==source,epochs.c.protocol==VERSION,
                epochs.c.tracking==current['tracking']).values(cookie=uuid4().hex,
                    writer_xid=connection.scalar(text('SELECT pg_current_xact_id()::text'))))
            if updated.rowcount!=1:raise Unavailable('RAW_EPOCH_SOURCE_INCOMPATIBLE')
    return dict(acknowledged=count,sources=sorted(touched),matches=False)


def hold(connection,rows,*,reason):
    """Quarantine owned V2 scheduling only; payload/tokens remain untouched.

    A malformed known-version body may be quarantined, never coerced into a
    valid receipt. Unknown protocol/tracking/state is not ours to modify.
    This neither applies native data nor clears any source's pending fence.
    """
    _admitted(connection)
    if not isinstance(rows,list) or len(rows)>MAX_PAGE or reason not in HOLD_REASONS:raise ValueError('Invalid raw hold')
    current=_read_control(connection);count=0
    with connection.begin_nested():
        for row in rows:
            _admitted(connection)
            if (not isinstance(row,dict) or set(row)!=set(changes.c.keys())
                    or type(row['protocol']) is not int or row['protocol']!=VERSION or row['tracking']!=current['tracking']
                    or row['schedule_state']!='READY' or row['hold_reason'] is not None
                    or not originals._integer(row['source_id']) or not originals._integer(row['identity_id'],minimum=1)
                    or not originals._integer(row['queue_seq'],minimum=1)
                    or not isinstance(row['kind'],str) or not 1<=len(row['kind'])<=64
                    or not isinstance(row['cookie'],str) or len(row['cookie'])>32):
                raise Unavailable('RAW_EPOCH_UNKNOWN_HOLD_PRESERVED')
            count+=connection.execute(changes.update().where(*[changes.c[name]==value for name,value in row.items()])
                .values(schedule_state='HELD',hold_reason=reason)).rowcount
    return count


def release_held(connection,receipts):
    """Explicit bounded release AFTER repair; does not apply or certify data.

    Exact known receipts and compatible source epochs are mandatory. A newer
    native token, a future body or unknown epoch is preserved. Released work
    joins the tail, so repeated releases cannot jump unrelated pending work.
    """
    _admitted(connection)
    if not isinstance(receipts,list) or len(receipts)>MAX_PAGE:raise ValueError('Invalid held receipts')
    current=_read_control(connection)
    ready=_experimental_receipts_ready(connection,receipts)
    receipts=[_receipt(row,current,experimental_ready=ready) for row in receipts]
    if any(row['schedule_state']!='HELD' for row in receipts):raise Unavailable('RAW_EPOCH_RELEASE_REQUIRES_HELD')
    identities=[(row['source_id'],row['kind'],row['identity_id']) for row in receipts]
    if len(identities)!=len(set(identities)):raise ValueError('Duplicate held receipt')
    with connection.begin_nested():
        for source in sorted({row['source_id'] for row in receipts}):
            row=connection.execute(select(epochs).where(epochs.c.source_id==source)).mappings().first()
            if not _known_epoch(row,current):raise Unavailable('RAW_EPOCH_SOURCE_INCOMPATIBLE')
        count=0
        for row in receipts:
            _admitted(connection)
            count+=connection.execute(changes.update().where(*[changes.c[name]==value for name,value in row.items()])
                .values(schedule_state='READY',hold_reason=None,queue_seq=text('DEFAULT'))).rowcount
    return dict(released=count,matches=False)
