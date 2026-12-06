"""Job-owned immutable blocks of normalized object records (private).

No public adapter, Root hook, migration or source snapshot is enrolled here.
Each block contains only an explicit bounded prefix of requested PKs; missing
or large rows must be resolved by the eventual membership/COW coordinator.
Append never binds a job point or marks an export READY. Inputs stay charged
until terminal-job physical retirement; there is no accounting-only release.
"""
import hashlib
import json

from sqlalchemy import (BigInteger,Column,Integer,LargeBinary,MetaData,String,Table,
    delete,func,inspect,select,text,update)

from app import console_export_jobs as jobs,console_export_inputs as inputs,console_export_resources as resources
from app import console_export_original_versions as original,console_export_inventory_values as values
from app import console_export_object_block as codec

VERSION=1
GUARD_BYTES=256*1024
META_BYTES=4096
FRAME_BYTES=4096
MAX_GUARD=16384
metadata=MetaData()
control=Table('console_export_object_control',metadata,Column('id',Integer,primary_key=True),
    Column('protocol',Integer,nullable=False))
owners=Table('console_export_object_owners',metadata,
    Column('job_id',String(32),primary_key=True),Column('protocol',Integer,nullable=False),
    Column('input_limit',BigInteger,nullable=False),Column('used_bytes',BigInteger,nullable=False),
    Column('next_ordinal',BigInteger,nullable=False))
blocks=Table('console_export_object_blocks',metadata,
    Column('job_id',String(32),primary_key=True),Column('ordinal',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('body',LargeBinary,nullable=False),
    Column('size_bytes',Integer,nullable=False),Column('sha256',String(64),nullable=False),
    Column('row_count',Integer,nullable=False),Column('requested_ids',String(2048),nullable=False),
    Column('object_ids',String(2048),nullable=False))


def _fenced(alias):
    return (f"EXISTS(SELECT 1 FROM console_export_jobs j JOIN console_export_reservations r ON r.job_id=j.job_id "
        f"WHERE j.job_id={alias}.job_id AND j.protocol=1 AND j.kind='source-inventory' "
        "AND j.state IN ('CANCELLED','FAILED','EXPIRED') AND r.protocol=1 AND r.state='RETIRING' "
        "AND r.tenant_id=j.tenant_id AND r.owner_id=j.owner_id)")


def _condition(table,operation):
    if table is blocks:
        if operation=='update':return 'TRUE'
        if operation=='delete':return 'NOT ('+_fenced('OLD')+')'
        return (f'NEW.protocol<>1 OR NEW.ordinal<0 OR NEW.size_bytes<1 OR NEW.size_bytes>{codec.BLOCK_BYTES} '
            'OR length(NEW.body)<>NEW.size_bytes '
            'OR NEW.row_count<1 OR NEW.row_count>64 OR NOT EXISTS(SELECT 1 FROM console_export_object_owners o '
            'JOIN console_export_jobs j ON j.job_id=o.job_id WHERE o.job_id=NEW.job_id AND o.protocol=1 '
            "AND o.next_ordinal=NEW.ordinal AND j.protocol=1 AND j.kind='source-inventory' AND j.state='PREPARING')")
    if operation=='insert':
        return (f'NEW.protocol<>1 OR NEW.input_limit<{FRAME_BYTES} OR NEW.used_bytes<>{FRAME_BYTES} OR NEW.next_ordinal<>0 '
            'OR NOT EXISTS(SELECT 1 FROM console_export_reservations r JOIN console_export_jobs j ON j.job_id=r.job_id '
            "WHERE r.job_id=NEW.job_id AND r.protocol=1 AND r.state='LIVE' AND r.input_bytes=NEW.input_limit "
            "AND j.protocol=1 AND j.kind='source-inventory' AND j.state='PREPARING' "
            'AND j.tenant_id=r.tenant_id AND j.owner_id=r.owner_id)')
    if operation=='delete':
        return ('NOT ('+_fenced('OLD')+') OR EXISTS(SELECT 1 FROM console_export_object_blocks b WHERE b.job_id=OLD.job_id)')
    return ('OLD.protocol<>1 OR NEW.protocol<>OLD.protocol OR NEW.job_id IS DISTINCT FROM OLD.job_id '
        'OR NEW.input_limit<>OLD.input_limit OR NEW.next_ordinal<>OLD.next_ordinal+1 '
        'OR NEW.used_bytes>NEW.input_limit OR NOT EXISTS(SELECT 1 FROM console_export_object_blocks b '
        f'WHERE b.job_id=OLD.job_id AND b.ordinal=OLD.next_ordinal AND b.protocol=1 '
        f'AND NEW.used_bytes=OLD.used_bytes+b.size_bytes+{META_BYTES})')


def _definitions(connection):
    for table in (owners,blocks):
        for operation in ('insert','update','delete'):
            name=table.name+'_'+operation+'_guard';condition=_condition(table,operation)
            if connection.dialect.name=='postgresql':
                body=(f"BEGIN IF {condition} THEN RAISE EXCEPTION 'Invalid object input mutation'; END IF; "
                    f"RETURN {'OLD' if operation=='delete' else 'NEW'}; END")
                create=(f'CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $object_input${body}$object_input$; '
                    f'CREATE TRIGGER {name} BEFORE {operation.upper()} ON {table.name} FOR EACH ROW EXECUTE FUNCTION {name}()')
            elif connection.dialect.name=='sqlite':
                body=(f'CREATE TRIGGER {name} BEFORE {operation.upper()} ON {table.name} '
                    f"WHEN {condition.replace(' IS DISTINCT FROM ',' IS NOT ')} BEGIN SELECT RAISE(ABORT,'Invalid object input mutation'); END")
                create=body
            else:raise jobs.Unavailable('EXPORT_OBJECT_INPUT_ENGINE')
            yield table,operation,name,body,create


def _existing(connection,table,name):
    if connection.dialect.name=='postgresql':
        return connection.execute(text('SELECT t.tgenabled,t.tgtype,substr(p.prosrc,1,:maximum), '
            "p.prorettype='trigger'::regtype AND p.pronargs=0 AND NOT p.prosecdef AND p.proconfig IS NULL "
            "AND p.provolatile='v' AND l.lanname='plpgsql' AND t.tgnargs=0 AND octet_length(t.tgargs)=0 "
            'AND t.tgqual IS NULL AND t.tgattr::text=\'\' AND NOT t.tgdeferrable AND NOT t.tginitdeferred '
            'AND t.tgfoid=to_regprocedure(:function) '
            'FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid JOIN pg_language l ON l.oid=p.prolang '
            'WHERE NOT t.tgisinternal AND t.tgrelid=to_regclass(:table) AND t.tgname=:name'),
            dict(maximum=MAX_GUARD+1,function=name+'()',table=table.name,name=name)).first()
    body=connection.scalar(text("SELECT substr(sql,1,:maximum) FROM sqlite_master WHERE type='trigger' AND tbl_name=:table AND name=:name"),
        dict(maximum=MAX_GUARD+1,table=table.name,name=name))
    return ('O',None,body,True) if body is not None else None


def ready(connection):
    inspector=inspect(connection)
    for table in (control,owners,blocks):
        if (not inspector.has_table(table.name)
                or {row['name'] for row in inspector.get_columns(table.name)}!=set(table.c.keys())
                or inspector.get_pk_constraint(table.name).get('constrained_columns')!=[column.name for column in table.primary_key]):
            return False
    marker=connection.scalar(select(control.c.protocol).where(control.c.id==1))
    if type(marker) is not int or marker!=VERSION:return False
    for table,operation,name,body,_create in _definitions(connection):
        state=_existing(connection,table,name)
        if (not state or state[0]!='O' or state[3] is not True or type(state[2]) is not str or len(state[2])>MAX_GUARD
                or original._normal(state[2])!=original._normal(body)
                or connection.dialect.name=='postgresql' and state[1]!={'insert':7,'update':19,'delete':11}[operation]):return False
    return True


@jobs._atomic
def install(connection):
    """Derived empty metadata/guards only. No original hooks or admission."""
    metadata.create_all(connection)
    marker=connection.scalar(select(control.c.protocol).where(control.c.id==1))
    if marker is not None:return marker==VERSION and ready(connection)
    if any(connection.execute(select(1).select_from(table).limit(1)).first() for table in (owners,blocks)):
        return False
    definitions=list(_definitions(connection))
    if any(_existing(connection,table,name) is not None for table,_op,name,_body,_create in definitions):return False
    if connection.dialect.name=='postgresql' and any(connection.scalar(text('SELECT to_regprocedure(:name)'),
            dict(name=name+'()')) is not None for _table,_op,name,_body,_create in definitions):return False
    for _table,_op,_name,_body,create in definitions:connection.execute(text(create))
    connection.execute(control.insert().values(id=1,protocol=VERSION))
    return ready(connection)


def _owner(connection,identity):
    row=connection.execute(select(owners).where(owners.c.job_id==identity)).mappings().first()
    if row and (type(row['protocol']) is not int or row['protocol']!=VERSION or not jobs._int(row['input_limit'],FRAME_BYTES)
            or not jobs._int(row['used_bytes'],FRAME_BYTES,row['input_limit']) or not jobs._int(row['next_ordinal'])
            or row['next_ordinal']==0 and row['used_bytes']!=FRAME_BYTES):
        raise jobs.Unavailable('EXPORT_OBJECT_INPUT_OWNER_INCOMPATIBLE')
    return dict(row) if row else None


def _block(connection,identity,ordinal,*,body=False):
    if not jobs._hex(identity) or not jobs._int(ordinal):raise ValueError('Exact object input block required')
    columns=[column for column in blocks.c if column.name!='body']
    columns=[func.substr(column,1,2049).label(column.name) if column.name in {'requested_ids','object_ids'}
        else func.substr(column,1,65).label(column.name) if column.name=='sha256' else column for column in columns]
    if body:columns.append(func.substr(blocks.c.body,1,codec.BLOCK_BYTES+1).label('body'))
    row=connection.execute(select(*columns).where(blocks.c.job_id==identity,blocks.c.ordinal==ordinal)).mappings().first()
    if row is None:return None
    try:
        requested=json.loads(row['requested_ids']);accepted=json.loads(row['object_ids'])
        if (type(row['protocol']) is not int or row['protocol']!=VERSION or not jobs._int(row['size_bytes'],1,codec.BLOCK_BYTES)
                or not jobs._hex(row['sha256'],64) or not jobs._int(row['row_count'],1,values.MAX_OBJECT_PAGE)
                or type(requested) is not list or type(accepted) is not list
                or not 1<=len(requested)<=values.MAX_OBJECT_PAGE or len(accepted)!=row['row_count']
                or any(not jobs._int(item,1) for item in [*requested,*accepted]) or requested!=sorted(set(requested))
                or accepted!=requested[:len(accepted)]):raise ValueError()
        if body and (type(row['body']) is not bytes or len(row['body'])!=row['size_bytes']):raise ValueError()
    except (ValueError,TypeError,RecursionError):raise jobs.Unavailable('EXPORT_OBJECT_INPUT_BLOCK_INCOMPATIBLE') from None
    return dict(row,requested=requested,accepted=accepted)


def _job(connection,lease,*,writing=False):
    job=jobs._held(connection,lease)
    if job['kind']!='source-inventory' or writing and job['state']!='PREPARING':
        raise jobs.Unavailable('EXPORT_OBJECT_INPUT_JOB_INCOMPATIBLE')
    allocation=resources.reservation(connection,job['job_id']);owner=resources.state(connection)
    if (not allocation or not owner or allocation['state']!='LIVE' or allocation['tenant_id']!=job['tenant_id']
            or allocation['owner_id']!=job['owner_id'] or owner['tenant_id']!=job['tenant_id']):
        raise jobs.Unavailable('EXPORT_OBJECT_INPUT_RESERVATION_MISSING')
    if not owner['enabled']:raise inputs.Deferred('EXPORT_RESOURCES_DISABLED')
    return job,allocation


@jobs._atomic
def append(connection,lease,ordinal,identities,budget,*,maximum=codec.BLOCK_BYTES,external_bytes=0):
    """Capture an explicit PK prefix once; retry returns the retained old block.

    Missing/large rows are never skipped. They stop the accepted prefix and
    remain explicit work for the parent coordinator. No whole-job EOF/point.
    """
    if (not jobs._int(ordinal) or not jobs._int(external_bytes)
            or type(identities) not in (list,tuple) or not 1<=len(identities)<=values.MAX_OBJECT_PAGE
            or any(not jobs._int(item,1) for item in identities) or list(identities)!=sorted(set(identities))):
        raise ValueError('Exact ordered bounded object block request required')
    with original.admitted_unit(connection,budget,0,extra_bytes=GUARD_BYTES+codec.BLOCK_BYTES):
        from app import console_read_models as rm
        if not rm._lock(connection):raise inputs.Deferred('EXPORT_OBJECT_INPUT_ROOT_BUSY')
        if not ready(connection):raise jobs.Unavailable('EXPORT_OBJECT_INPUT_GUARD_UNAVAILABLE')
        job,allocation=_job(connection,lease,writing=True)
        owner=_owner(connection,lease.job_id)
        previous=_block(connection,lease.job_id,ordinal)
        if previous:
            budget.pay(1)
            if not owner or owner['input_limit']!=allocation['input_bytes'] or ordinal>=owner['next_ordinal']:
                raise jobs.Unavailable('EXPORT_OBJECT_INPUT_DIRECTORY_INCOMPATIBLE')
            if previous['requested']!=list(identities):raise jobs.Unavailable('EXPORT_OBJECT_INPUT_REQUEST_CONFLICT')
            return _receipt(previous)
        if owner is None:
            if allocation['input_bytes']<FRAME_BYTES:raise jobs.Unavailable('EXPORT_OBJECT_INPUT_BYTE_ADMISSION')
            owner=dict(job_id=lease.job_id,protocol=VERSION,input_limit=allocation['input_bytes'],used_bytes=FRAME_BYTES,next_ordinal=0)
            connection.execute(owners.insert().values(**owner))
        if owner['input_limit']!=allocation['input_bytes'] or ordinal!=owner['next_ordinal']:
            raise jobs.Unavailable('EXPORT_OBJECT_INPUT_DIRECTORY_INCOMPATIBLE')
        page=values.object_records(connection,identities,budget)
        records={record['header']['values']['id']:record for record in page['records']}
        prefix=[];stop=None
        for identity in identities:
            record=records.get(identity)
            if record is None:stop=dict(object_id=identity,reason='MISSING');break
            if record['header']['values']['source_id']!=job['scope_id']:
                raise jobs.Unavailable('EXPORT_OBJECT_INPUT_SOURCE_MISMATCH')
            if record['large_fields']:stop=dict(object_id=identity,reason='STREAM_REQUIRED',fields=record['large_fields']);break
            prefix.append(record)
        if not prefix:return dict(state='WAITING',stop=stop,object_ids=[],ordinal=ordinal)
        packed=codec.pack(prefix,budget,maximum=maximum)
        if owner['used_bytes']+len(packed['body'])+META_BYTES+external_bytes>owner['input_limit']:
            raise jobs.Unavailable('EXPORT_OBJECT_INPUT_BYTE_ADMISSION')
        connection.execute(blocks.insert().values(job_id=lease.job_id,ordinal=ordinal,protocol=VERSION,
            body=packed['body'],size_bytes=len(packed['body']),sha256=packed['sha256'],row_count=len(packed['object_ids']),
            requested_ids=json.dumps(list(identities),separators=(',',':')),object_ids=json.dumps(packed['object_ids'],separators=(',',':'))))
        connection.execute(update(owners).where(owners.c.job_id==lease.job_id).values(
            used_bytes=owner['used_bytes']+len(packed['body'])+META_BYTES,next_ordinal=ordinal+1))
        return _receipt(_block(connection,lease.job_id,ordinal))


def _receipt(block):
    return dict(state='CAPTURED',job_id=block['job_id'],ordinal=block['ordinal'],sha256=block['sha256'],
        size_bytes=block['size_bytes'],object_ids=block['accepted'],remaining_ids=block['requested'][len(block['accepted']):])


def read(connection,lease,ordinal,checksum,budget):
    if not jobs._hex(checksum,64):raise ValueError('Exact frozen block checksum required')
    with original.admitted_unit(connection,budget,1,extra_bytes=GUARD_BYTES+codec.BLOCK_BYTES):
        if not ready(connection):raise jobs.Unavailable('EXPORT_OBJECT_INPUT_GUARD_UNAVAILABLE')
        job,allocation=_job(connection,lease)
        owner=_owner(connection,lease.job_id)
        if not owner or owner['input_limit']!=allocation['input_bytes'] or ordinal>=owner['next_ordinal']:
            raise jobs.Unavailable('EXPORT_OBJECT_INPUT_DIRECTORY_INCOMPATIBLE')
        block=_block(connection,lease.job_id,ordinal,body=True)
        if not block or block['sha256']!=checksum:raise jobs.Unavailable('EXPORT_OBJECT_INPUT_REFERENCE_MISMATCH')
        rows=codec.unpack(block['body'],checksum,budget)
        if ([row['header']['values']['id'] for row in rows]!=block['accepted']
                or any(row['header']['values']['source_id']!=job['scope_id'] for row in rows)):
            raise jobs.Unavailable('EXPORT_OBJECT_INPUT_SOURCE_MISMATCH')
        return rows


@jobs._atomic
def retire(connection,identity,budget,*,limit=8):
    """Physical input-only cleanup AFTER the parent's terminal resource fence.

    Does not release the parent's quota, remove output/download pins, or retire
    any live job. The future lifecycle dispatcher must prove all other cleanup.
    """
    if not jobs._hex(identity) or not jobs._int(limit,1,100):raise ValueError('Exact bounded input retirement required')
    with original.admitted_unit(connection,budget,0,extra_bytes=GUARD_BYTES):
        if not ready(connection):raise jobs.Unavailable('EXPORT_OBJECT_INPUT_GUARD_UNAVAILABLE')
        configured=resources.state(connection)
        if not configured or not configured['enabled']:raise inputs.Deferred('EXPORT_RESOURCES_DISABLED')
        connection.execute(select(jobs.jobs.c.job_id).where(jobs.jobs.c.job_id==identity).with_for_update())
        job=jobs._get(connection,identity);allocation=resources.reservation(connection,identity)
        if (not job or job['protocol']!=1 or job['kind']!='source-inventory' or job['state'] not in {'CANCELLED','FAILED','EXPIRED'}
                or not allocation or allocation['state']!='RETIRING' or allocation['tenant_id']!=job['tenant_id']
                or configured['tenant_id']!=job['tenant_id']
                or allocation['owner_id']!=job['owner_id']):
            raise jobs.Unavailable('EXPORT_OBJECT_INPUT_RETIREMENT_FENCE_REQUIRED')
        owner=_owner(connection,identity)
        if owner is None:
            if connection.execute(select(blocks.c.ordinal).where(blocks.c.job_id==identity).limit(1)).first():
                raise jobs.Unavailable('EXPORT_OBJECT_INPUT_DIRECTORY_INCOMPATIBLE')
            return dict(processed=0,done=True)
        ordinals=list(connection.scalars(select(blocks.c.ordinal).where(blocks.c.job_id==identity)
            .order_by(blocks.c.ordinal).limit(min(limit,budget.entities-budget.used_entities))))
        for ordinal in ordinals:
            budget.pay(1,4096);_block(connection,identity,ordinal)
            connection.execute(delete(blocks).where(blocks.c.job_id==identity,blocks.c.ordinal==ordinal))
        remaining=connection.execute(select(blocks.c.ordinal).where(blocks.c.job_id==identity).limit(1)).first()
        if not remaining:connection.execute(delete(owners).where(owners.c.job_id==identity))
        return dict(processed=len(ordinals),done=remaining is None)
