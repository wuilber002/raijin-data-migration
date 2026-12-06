"""Cheap original-write revisions for lossless background export preparation.

This is NOT an export snapshot, immutable membership, retained body or EOF
certificate. A coordinator must still normalize/freeze every requested field,
fence membership and preserve before-images before admitting an artifact.

No migration/startup/GET installs these hooks. Explicit preparation changes
only metadata/guards; triggers write one small revision, never original Text.
Unmodified preexisting rows use ZERO only after known guards are installed.
Rows, deletes, low-ID inserts and primary-key changes receive fresh revisions.
Global input metadata is independent of replaceable Root namespaces.
"""
import json
import time
from contextlib import contextmanager
from uuid import uuid4

from sqlalchemy import BigInteger,Column,Integer,LargeBinary,MetaData,String,Table,case,event,func,inspect,literal,select,text
from sqlalchemy.exc import DBAPIError

from app import console_export_inputs as inputs,console_export_jobs as jobs

VERSION=1
ZERO='0'*32
PREFIX='console_export_original_'
MAX_BODY=16384
VERIFY_BYTES=128*1024
APPLIED_KEY='export_original_stamp'
APPLIED_BYTES=65536
MAX_APPLIED_PAGE=32
TRACKED={
    'objects':('id','source_id','wave_id','is_current_revision','object_key','destination_object_key',
        'version_id','size_bytes','etag','storage_class','archive_status','last_modified','state',
        'delivery_integrity_status','delivery_integrity_verified_at','metadata_json','tags_json'),
    'sources':('id','migration_project_id','name','s3_bucket','aws_region','s3_prefix',
        'destination_bucket','destination_prefix'),
    'source_prefixes':('id','source_id','prefix'),
    'migration_projects':('id','name'),
    'waves':('id','source_id','name'),
    'tasks':('id','wave_id','kind','state','attempts','available_at','lease_expires_at','worker_id','error'),
    'events':('id','created_at','kind','source_id','wave_id','message'),
    'wave_recovery_snapshots':('wave_id','successor_run_id','created_at','manifest_csv'),
}
PK={kind:fields[0] for kind,fields in TRACKED.items()}
OPERATIONS=('INSERT','UPDATE','DELETE')
metadata=MetaData()
control=Table('console_export_original_control',metadata,
    Column('id',Integer,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('tracking',String(32),nullable=False),Column('kinds_json',String(512),nullable=False))
epochs=Table('console_export_original_epochs',metadata,
    Column('kind',String(32),primary_key=True),Column('identity_id',BigInteger,primary_key=True),
    Column('revision',String(32),nullable=False))


def install_metadata(connection):
    """Empty tables only, no control row, original hooks, replay or enrollment."""
    metadata.create_all(connection)


def _names(kinds):
    if (not isinstance(kinds,(tuple,list,set,frozenset)) or not kinds or len(kinds)>len(TRACKED)
            or any(type(kind) is not str or kind not in TRACKED for kind in kinds)
            or len(set(kinds))!=len(kinds)):
        raise ValueError('Exact supported original kinds required')
    return tuple(sorted(kinds))


def _control(connection,*,locked=False):
    if not inspect(connection).has_table(control.name):return None
    query=select(control.c.protocol,func.substr(control.c.tracking,1,33).label('tracking'),
        func.substr(control.c.kinds_json,1,513).label('kinds_json'))\
        .where(control.c.id==1)
    row=connection.execute(query.with_for_update() if locked else query).mappings().first()
    if row is None:return None
    try:
        kinds=json.loads(row['kinds_json'])
        if (type(row['protocol']) is not int or row['protocol']!=VERSION or not jobs._hex(row['tracking'])
                or len(row['kinds_json'])>512 or type(kinds) is not list or list(_names(kinds))!=kinds):
            raise ValueError()
    except (TypeError,ValueError,RecursionError):
        raise jobs.Unavailable('EXPORT_ORIGINAL_CONTROL_INCOMPATIBLE') from None
    return dict(row,kinds=tuple(kinds))


def _schema(connection):
    if connection.dialect.name=='sqlite':return None
    if connection.dialect.name!='postgresql':raise jobs.Unavailable('EXPORT_ORIGINAL_ENGINE_UNSUPPORTED')
    value=connection.scalar(text('SELECT current_schema()'))
    if type(value) is not str or not value or len(value)>63:raise jobs.Unavailable('EXPORT_ORIGINAL_SCHEMA')
    return value


def _qualified(connection,schema,name):
    quote=connection.dialect.identifier_preparer.quote
    return quote(name) if schema is None else quote(schema)+'.'+quote(name)


def _notify(connection,schema,kind,alias,*,moved=False):
    target=_qualified(connection,schema,epochs.name)
    random='md5(random()::text||clock_timestamp()::text)' if schema is not None else 'lower(hex(randomblob(16)))'
    values=(f"SELECT '{kind}',{alias}.{PK[kind]},{random} WHERE OLD.{PK[kind]} IS NOT NEW.{PK[kind]} " if moved else
        f"VALUES('{kind}',{alias}.{PK[kind]},{random}) ")
    return f'INSERT INTO {target}(kind,identity_id,revision) '+values+'ON CONFLICT(kind,identity_id) DO UPDATE SET revision=excluded.revision;'


def _body(connection,schema,kind):
    old,new=_notify(connection,schema,kind,'OLD'),_notify(connection,schema,kind,'NEW')
    return (f"BEGIN IF TG_OP='DELETE' THEN {old} ELSIF TG_OP='INSERT' THEN {new} ELSE "
        f'IF OLD.{PK[kind]} IS DISTINCT FROM NEW.{PK[kind]} THEN {old} END IF; {new} END IF; RETURN NULL; END;')


def _trigger(connection,schema,kind,operation):
    name=PREFIX+kind+'_'+operation.lower()
    action=operation+(' OF '+','.join(TRACKED[kind]) if operation=='UPDATE' else '')
    target=_qualified(connection,schema,kind)
    if schema is not None:
        function=_qualified(connection,schema,PREFIX+kind)
        return name,f'CREATE TRIGGER {name} AFTER {action} ON {target} FOR EACH ROW EXECUTE FUNCTION {function}()'
    old,new=_notify(connection,None,kind,'OLD'),_notify(connection,None,kind,'NEW')
    # SQLite has separate event triggers. A same-ID UPDATE needs only one
    # replacement; a PK move must also invalidate the old identity.
    notices=old if operation=='DELETE' else new if operation=='INSERT' else _notify(connection,None,kind,'OLD',moved=True)+new
    return name,f'CREATE TRIGGER {name} AFTER {action} ON {target} BEGIN {notices} END'


def _normal(sql):
    # Preserve whitespace INSIDE quoted identifiers/literals. Collapsing it
    # could mistake a custom function targeting another schema for our guard.
    # Conservatively refuse reformatted/custom definitions instead of repair.
    return sql.strip().rstrip(';').rstrip()


def _kind_ready(connection,schema,kind):
    """Known enabled definitions, not just a trigger name or protocol flag."""
    if schema is None:
        for operation in OPERATIONS:
            name,expected=_trigger(connection,None,kind,operation)
            actual=connection.scalar(text("SELECT substr(sql,1,:maximum) FROM sqlite_master "
                "WHERE type='trigger' AND tbl_name=:table AND name=:name"),
                dict(maximum=MAX_BODY+1,table=kind,name=name))
            if type(actual) is not str or len(actual)>MAX_BODY or _normal(actual)!=_normal(expected):return False
        return True
    target=_qualified(connection,schema,kind)
    function=_qualified(connection,schema,PREFIX+kind)+'()'
    row=connection.execute(text('SELECT substr(p.prosrc,1,:maximum) AS body, '
        "l.lanname='plpgsql' AND p.prorettype='trigger'::regtype AND p.pronargs=0 "
        "AND NOT p.prosecdef AND NOT p.proisstrict AND p.proconfig IS NULL AND p.provolatile='v' AS known "
        'FROM pg_proc p JOIN pg_language l ON l.oid=p.prolang WHERE p.oid=to_regprocedure(:function)'),
        dict(maximum=MAX_BODY+1,function=function)).mappings().first()
    if (not row or row['known'] is not True or type(row['body']) is not str or len(row['body'])>MAX_BODY
            or _normal(row['body'])!=_normal(_body(connection,schema,kind))):return False
    attributes={name:number for name,number in connection.execute(text('SELECT attname,attnum FROM pg_attribute '
        'WHERE attrelid=to_regclass(:table) AND attnum>0 AND NOT attisdropped'),dict(table=target))}
    if not set(TRACKED[kind])<=attributes.keys():return False
    for operation in OPERATIONS:
        name,_expected=_trigger(connection,schema,kind,operation)
        actual=connection.execute(text('SELECT t.tgenabled,t.tgtype,substr(t.tgattr::text,1,1025) AS columns, '
            't.tgqual IS NULL AND t.tgnargs=0 AND octet_length(t.tgargs)=0 AND NOT t.tgisinternal '
            'AND NOT t.tgdeferrable AND NOT t.tginitdeferred AND t.tgconstraint=0 '
            'AND t.tgfoid=to_regprocedure(:function) AS known FROM pg_trigger t '
            'WHERE t.tgrelid=to_regclass(:table) AND t.tgname=:name'),
            dict(function=function,table=target,name=name)).mappings().first()
        expected=sorted(attributes[field] for field in TRACKED[kind]) if operation=='UPDATE' else []
        if (not actual or actual['tgenabled']!='O' or actual['known'] is not True
                or actual['tgtype']!={'INSERT':5,'UPDATE':17,'DELETE':9}[operation]
                or type(actual['columns']) is not str or len(actual['columns'])>1024):return False
        try:columns=sorted(int(value) for value in actual['columns'].split())
        except ValueError:return False
        if columns!=expected:return False
    return True


def ready(connection,*,kinds=None):
    try:current=_control(connection)
    except jobs.Unavailable:return False
    if current is None or not inspect(connection).has_table(epochs.name):return False
    requested=current['kinds'] if kinds is None else _names(kinds)
    if not set(requested)<=set(current['kinds']):return False
    schema=_schema(connection)
    return all(_kind_ready(connection,schema,kind) for kind in requested)


def _unit(connection,budget,entities):
    from app import console_generation_context
    console_generation_context.require_active()
    inputs._root_budget(connection,budget)
    budget.pay(entities,VERIFY_BYTES*entities)
    if connection.dialect.name=='postgresql':
        remaining=max(1,min(30000,int(1000*(budget.deadline-time.monotonic()))))
        connection.exec_driver_sql(f"SET LOCAL statement_timeout='{remaining}ms'")
        connection.exec_driver_sql("SET LOCAL lock_timeout='250ms'")


@contextmanager
def admitted_unit(connection,budget,entities,*,extra_bytes=0):
    """Same paid deadline for EVERY catalog/native SQL and final acknowledgement.

    Remove the guard before the caller's savepoint rollback/outer transaction
    cleanup; an exhausted budget must never prevent recovery of that unit.
    """
    _unit(connection,budget,entities)
    budget.pay(size=extra_bytes)
    def guard(_connection,cursor,_sql,*_args):
        budget.pay()
        if connection.dialect.name=='postgresql':
            remaining=max(1,min(30000,int(1000*(budget.deadline-time.monotonic()))))
            cursor.execute(f"SET LOCAL statement_timeout='{remaining}ms'")
    event.listen(connection,'before_cursor_execute',guard)
    try:
        yield
        budget.pay()
    finally:event.remove(connection,'before_cursor_execute',guard)


@jobs._atomic
def prepare(connection,budget,*,kinds=tuple(TRACKED)):
    """Explicit paid Root caller only. Never adopts/re-enables custom guards.

    Extending a known installation preserves its tracking identity. An absent,
    changed or disabled guard already declared installed requires intervention,
    not automatic repair or a reset that would make old rows look unchanged.
    """
    kinds=_names(kinds)
    with admitted_unit(connection,budget,len(TRACKED)):
        return _prepare(connection,budget,kinds)


def _prepare(connection,budget,kinds):
    from app import console_read_models as rm
    if not rm._lock(connection):raise inputs.Deferred('EXPORT_ORIGINAL_ROOT_BUSY')
    if not all(inspect(connection).has_table(table.name) for table in (control,epochs)):
        raise jobs.Unavailable('EXPORT_ORIGINAL_METADATA_REQUIRED')
    current=_control(connection,locked=True);schema=_schema(connection)
    previous=current['kinds'] if current else ()
    if current and not ready(connection):raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_INCOMPATIBLE')
    new=tuple(kind for kind in kinds if kind not in previous)
    for kind in new:
        if not inspect(connection).has_table(kind) or not set(TRACKED[kind])<={
                column['name'] for column in inspect(connection).get_columns(kind)}:
            raise jobs.Unavailable('EXPORT_ORIGINAL_SCHEMA_INCOMPATIBLE')
        for operation in OPERATIONS:
            name,_sql=_trigger(connection,schema,kind,operation)
            exists=connection.scalar(text('SELECT 1 FROM pg_trigger WHERE tgrelid=to_regclass(:table) AND tgname=:name'),
                dict(table=_qualified(connection,schema,kind),name=name)) if schema is not None else connection.scalar(
                text("SELECT 1 FROM sqlite_master WHERE type='trigger' AND name=:name"),dict(name=name))
            if exists:raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_ALREADY_EXISTS')
        if schema is not None and connection.scalar(text('SELECT to_regprocedure(:function)'),
                dict(function=_qualified(connection,schema,PREFIX+kind)+'()')) is not None:
            raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_ALREADY_EXISTS')
    for kind in new:
        budget.pay()
        if schema is not None:
            function=_qualified(connection,schema,PREFIX+kind)
            connection.execute(text(f'CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $export_epoch$'
                +_body(connection,schema,kind)+'$export_epoch$'))
        for operation in OPERATIONS:connection.execute(text(_trigger(connection,schema,kind,operation)[1]))
    value=dict(id=1,protocol=VERSION,tracking=current['tracking'] if current else uuid4().hex,
        kinds_json=json.dumps(sorted(set(previous)|set(kinds)),separators=(',',':')))
    rm._upsert(connection,control,value,('id',),('kinds_json',))
    if not ready(connection):raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_INCOMPATIBLE')
    return dict(protocol=VERSION,tracking=value['tracking'],kinds=sorted(set(previous)|set(kinds)),prepared=list(new))


def columns(kind,table):
    """Private stamp in the SAME SELECT as its original scalar/size inputs."""
    _names((kind,))
    if table.name!=kind or PK[kind] not in table.c:raise ValueError('Wrong original stamp table')
    return [select(control.c.protocol).where(control.c.id==1).scalar_subquery().label('export_original_protocol'),
        select(func.substr(control.c.tracking,1,33)).where(control.c.id==1).scalar_subquery().label('export_original_tracking'),
        func.coalesce(select(func.substr(epochs.c.revision,1,33)).where(epochs.c.kind==kind,
            epochs.c.identity_id==table.c[PK[kind]]).correlate(table).scalar_subquery(),literal(ZERO))
            .label('export_original_revision')]


def packet(kind,identity,row):
    _names((kind,))
    if (not jobs._int(identity,1) or row.get(PK[kind])!=identity or type(row.get(PK[kind])) is not int
            or type(row.get('export_original_protocol')) is not int or row['export_original_protocol']!=VERSION
            or not jobs._hex(row.get('export_original_tracking')) or not jobs._hex(row.get('export_original_revision'))):
        raise jobs.Unavailable('EXPORT_ORIGINAL_STAMP_INCOMPATIBLE')
    return dict(protocol=VERSION,kind=kind,identity_id=identity,tracking=row['export_original_tracking'],
        revision=row['export_original_revision'])


def root_columns(connection,kind):
    """Optional opaque revision in Root's ORIGINAL row SELECT, never later.

    Preparation remains explicit: absent, unprepared or damaged guards do not
    install/repair anything and cannot certify a row. Removing the stamp on a
    later apply invalidates an export fence without stopping numeric progress.
    Existing applied rows are NOT backfilled or certified by this helper.
    """
    if kind not in TRACKED or not inspect(connection).has_table(control.name):return ()
    try:
        with connection.begin_nested():
            if not ready(connection,kinds=(kind,)):return ()
    except DBAPIError as error:
        if error.connection_invalidated:raise
        # Optional export metadata must not poison the numeric Root TX.
        # Its paid/export reader still refuses the damaged installation.
        return ()
    # Root assembles fixed allowlisted SQL projections. Do not compile a
    # standalone SQLAlchemy scalar subquery here: without its outer SELECT it
    # would include the original table INSIDE the revision lookup as well.
    quote=connection.dialect.identifier_preparer.quote
    owner=quote(control.name);clock=quote(epochs.name);target=quote(kind)
    return (f'(SELECT protocol FROM {owner} WHERE id=1) AS export_original_protocol',
        f'(SELECT substr(tracking,1,33) FROM {owner} WHERE id=1) AS export_original_tracking',
        f"COALESCE((SELECT substr(revision,1,33) FROM {clock} WHERE kind='{kind}' "
        f"AND identity_id={target}.{quote(PK[kind])}),'{ZERO}') AS export_original_revision")


def root_packet(kind,row):
    """Only revisions selected with this row may enter its applied packet."""
    if 'export_original_protocol' not in row:return {}
    return {APPLIED_KEY:packet(kind,row.get(PK[kind]),row)}


def _applied_ids(kind,identities):
    _names((kind,))
    if (type(identities) not in (tuple,list) or not 1<=len(identities)<=MAX_APPLIED_PAGE
            or any(not jobs._int(identity,1) for identity in identities)
            or list(identities)!=sorted(set(identities))):
        raise ValueError('Exact ordered bounded applied identities required')


def _applied_root(connection,current):
    from app import console_read_models as rm
    if not rm._lock(connection):raise inputs.Deferred('EXPORT_ORIGINAL_ROOT_BUSY')
    actual=rm.state(connection)
    if (type(current) is not dict or any(current.get(key)!=actual[key]
            for key in ('tenant_id','generation','version')) or actual['state']!='SHADOW'
            or not actual['capture_enabled'] or not actual['baseline_complete']):
        raise inputs.Deferred('EXPORT_ORIGINAL_APPLIED_POINT_CHANGED')
    return actual


def _unique_pairs(pairs):
    result={}
    for key,value in pairs:
        if key in result:raise ValueError('Duplicate applied key')
        result[key]=value
    return result


def read_applied(connection,current,kind,identities,budget):
    """Bounded applied-ledger fences, NOT original values or an export point.

    Missing ledger identities and old packets without stamps remain explicit.
    This read does not enqueue/backfill or assert membership, retained Texts,
    COW, completeness or EOF. Only a separate coordinator can freeze those.
    """
    _applied_ids(kind,identities)
    # One guard verification per page. The factor includes UTF-8/driver/parser
    # working space; keep only stamps, never all decoded ledger bodies.
    with admitted_unit(connection,budget,1,extra_bytes=4*APPLIED_BYTES*len(identities)):
        budget.pay(len(identities)-1)
        actual=_applied_root(connection,current)
        # Inside consume(), control.version still names the previous boundary
        # until the logical unit finishes. Do not attach it to a dirty flush.
        transaction=connection.get_transaction()
        if (connection.info.get('console_export_copy_work',(None,0))[0] is transaction
                and connection.info.get('console_export_capture_boundary') is not transaction):
            raise inputs.Deferred('EXPORT_ORIGINAL_APPLIED_BOUNDARY_PENDING')
        if not ready(connection,kinds=(kind,)):raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_UNAVAILABLE')
        from app import console_read_models as rm
        body_column=rm.ledger.c.payload_json
        size=func.octet_length(body_column) if connection.dialect.name=='postgresql' else func.length(body_column.cast(LargeBinary))
        rows=connection.execute(select(rm.ledger.c.entity_id,
            case((size<=APPLIED_BYTES,body_column),else_=None)).where(
                rm.ledger.c.tenant_id==actual['tenant_id'],rm.ledger.c.entity_type==kind,
                rm.ledger.c.entity_id.in_(identities)).order_by(rm.ledger.c.entity_id))
        result={}
        for identity,body in rows:
            try:
                if type(body) is not str or len(body)>APPLIED_BYTES:raise ValueError()
                # Reserve UTF-8 bytes conservatively too: the ledger serializer
                # normally escapes non-ASCII, but custom bodies are not trusted.
                if len(body.encode('utf-8'))>APPLIED_BYTES:raise ValueError()
                value=json.loads(body,object_pairs_hook=_unique_pairs,parse_float=rm._finite_json_float,
                    parse_constant=rm._reject_json_constant)
                if type(value) is not dict:raise ValueError()
                stamp=validate(value[APPLIED_KEY]) if APPLIED_KEY in value else None
                if stamp and (stamp['kind']!=kind or stamp['identity_id']!=identity):raise ValueError()
            except (ValueError,TypeError,RecursionError,UnicodeError):
                raise jobs.Unavailable('EXPORT_ORIGINAL_APPLIED_PACKET_INCOMPATIBLE') from None
            result[identity]=stamp
        return dict(root_namespace=actual['tenant_id'],root_generation=actual['generation'],
            root_version=actual['version'],stamps=result,missing_ids=[identity for identity in identities if identity not in result])


@jobs._atomic
def request_applied_refresh(connection,current,kind,identities,budget):
    """Explicit paid background replay into the SAME Root inbox/apply path.

    No original scan/update, second consumer, reset of baseline or automatic
    backfill on read. IDs alone are a request, never a coverage certificate.
    Existing queued scope/bootstrap metadata survives coalescing. Internal
    work belongs to this physical generation; domain producers keep using
    their immutable canonical inbox.
    """
    _applied_ids(kind,identities)
    with admitted_unit(connection,budget,len(identities),extra_bytes=4096*len(identities)):
        actual=_applied_root(connection,current)
        if not ready(connection,kinds=(kind,)):raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_UNAVAILABLE')
        from app import console_read_models as rm
        stamp=rm.now()
        rm._upsert(connection,rm.changes,[dict(tenant_id=actual['tenant_id'],entity_type=kind,entity_id=identity,
            bootstrap=False,queued_at=stamp,changed_at=stamp) for identity in identities],
            ('tenant_id','entity_type','entity_id'),('changed_at',),bulk_parameters=True)
        return dict(queued=len(identities),root_namespace=actual['tenant_id'],root_generation=actual['generation'])


def stamp(connection,kind,identity,budget):
    _names((kind,))
    if not jobs._int(identity,1):raise ValueError('Exact positive original identity required')
    with admitted_unit(connection,budget,1):
        if not ready(connection,kinds=(kind,)):raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_UNAVAILABLE')
        # Only a typed PK is needed; no ORM entity or original Text is loaded.
        table=Table(kind,MetaData(),Column(PK[kind],BigInteger,primary_key=True))
        row=connection.execute(select(table.c[PK[kind]],*columns(kind,table))
            .where(table.c[PK[kind]]==identity)).mappings().first()
        return packet(kind,identity,row) if row else None


def validate(value):
    if (type(value) is not dict or set(value)!={'protocol','kind','identity_id','tracking','revision'}
            or type(value.get('protocol')) is not int or value['protocol']!=VERSION
            or type(value.get('kind')) is not str or value['kind'] not in TRACKED
            or not jobs._int(value.get('identity_id'),1) or not jobs._hex(value.get('tracking'))
            or not jobs._hex(value.get('revision'))):
        raise jobs.Unavailable('EXPORT_ORIGINAL_STAMP_INCOMPATIBLE')
    return dict(value)


def unchanged(connection,value,budget):
    """A row fence only; True is not a whole-source/export certificate."""
    expected=validate(value)
    return stamp(connection,expected['kind'],expected['identity_id'],budget)==expected
