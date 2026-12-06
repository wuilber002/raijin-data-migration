"""Transactional generated-export lifecycle, not snapshot admission or HTTP.

The admitted coordinator owns transaction boundaries, policy, quotas and Root
budget. A producer verifier must prove frozen inputs (and EOF at completion).
There is deliberately no default/implicit verifier and no runtime enrollment.

Every part requires a COMMITTED intent before filesystem publication. Thus a
crash cannot leave a published part without the expected descriptor needed by
bounded recovery/retention. No body or original Text is copied into this journal.
"""
from dataclasses import dataclass,field
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import re
from functools import wraps
from uuid import uuid4

from sqlalchemy import (BigInteger, CheckConstraint, Column, DateTime, Index,
    Integer, MetaData, String, Table, UniqueConstraint, func, select, text, update)

from app.console_export_store import Part

VERSION=1
CHECKPOINT_BYTES=16384
POINT_BYTES=4096
INITIAL_CHAIN=hashlib.sha256(b'raijin.generated-export-parts-v1').hexdigest()
KINDS={'source-inventory','project-inventory','source-report','wave-manifest','tasks','events'}
ACTIVE={'PREPARING','BUILDING'}
STATES=ACTIVE|{'READY','CANCELLED','FAILED','EXPIRED'}
POINT_KEYS={'protocol','tenant_id','root_namespace','root_generation','root_version','input_id','input_sha256',
    'kind','scope_id','sampled_at','rows'}
metadata=MetaData()
jobs=Table('console_export_jobs',metadata,
    Column('job_id',String(32),primary_key=True),Column('protocol',Integer,nullable=False),
    Column('tenant_id',String(64),nullable=False),Column('owner_id',BigInteger,nullable=False),
    Column('request_key',String(32),nullable=False),Column('kind',String(32),nullable=False),
    Column('scope_id',BigInteger,nullable=False),Column('state',String(24),nullable=False),
    Column('revision',BigInteger,nullable=False),Column('requested_at',DateTime(timezone=True),nullable=False),
    Column('updated_at',DateTime(timezone=True),nullable=False),Column('completed_at',DateTime(timezone=True)),
    Column('expires_at',DateTime(timezone=True),nullable=False),Column('byte_limit',BigInteger,nullable=False),
    Column('point_json',String(POINT_BYTES)),Column('checkpoint_json',String(CHECKPOINT_BYTES),nullable=False),
    Column('next_part',BigInteger,nullable=False),Column('size_bytes',BigInteger,nullable=False),
    Column('chain_sha256',String(64),nullable=False),Column('lease_token',String(32)),
    Column('lease_until',DateTime(timezone=True)),Column('error_code',String(64)),
    Column('signing_generation',String(32)),Column('signature',String(64)),
    UniqueConstraint('tenant_id','owner_id','request_key',name='uq_console_export_request'),
    CheckConstraint('length(checkpoint_json)<=16384',name='ck_console_export_checkpoint'),
    CheckConstraint('point_json IS NULL OR length(point_json)<=4096',name='ck_console_export_point'),
    Index('ix_console_export_owner','tenant_id','owner_id','requested_at','job_id'),
    Index('ix_console_export_work','state','lease_until','job_id'),
    Index('ix_console_export_expiry','expires_at','job_id'))
parts=Table('console_export_parts',metadata,
    Column('job_id',String(32),primary_key=True),Column('ordinal',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('state',String(16),nullable=False),
    Column('size_bytes',Integer,nullable=False),Column('sha256',String(64),nullable=False),
    Column('checkpoint_json',String(CHECKPOINT_BYTES),nullable=False),
    Column('planned_transaction',String(64),nullable=False),
    CheckConstraint('length(checkpoint_json)<=16384',name='ck_console_export_part_checkpoint'))


class Unavailable(ValueError):pass


def _atomic(function):
    @wraps(function)
    def invoke(connection,*args,**kwargs):
        if connection.get_transaction() is None:
            raise Unavailable('EXPORT_WRITER_TRANSACTION_REQUIRED')
        # SQLite legacy transaction mode does not start its physical outer
        # transaction for SELECT/SAVEPOINT. Releasing a first SAVEPOINT must
        # never accidentally commit a planned intent on the caller's behalf.
        if connection.dialect.name=='sqlite' and not connection.connection.driver_connection.in_transaction:
            connection.exec_driver_sql('BEGIN')
        with connection.begin_nested():
            return function(connection,*args,**kwargs)
    return invoke


@dataclass(frozen=True)
class Lease:
    job_id:str
    token:str=field(repr=False)
    revision:int


def now():return datetime.now(timezone.utc)


def _time(value):
    if not isinstance(value,datetime):raise Unavailable('EXPORT_TIMESTAMP_INVALID')
    return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc)


def _int(value,minimum=0,maximum=2**63-1):return type(value) is int and minimum<=value<=maximum


def _hex(value,size=32):return type(value) is str and re.fullmatch('[0-9a-f]{'+str(size)+'}',value) is not None


def _tenant(value):
    return type(value) is str and 1<=len(value)<=64 and all(32<ord(char)<127 for char in value)


def _json(value,maximum):
    def quoted_size(value):
        size=2
        for char in value:
            code=ord(char)
            if 0xd800<=code<=0xdfff:raise Unavailable('EXPORT_CHECKPOINT_UNICODE')
            size+=(2 if char in '"\\\b\f\n\r\t' else 1 if 32<=code<127 else 6 if code<=0xffff else 12)
            if size>maximum:raise Unavailable('EXPORT_CHECKPOINT_BUDGET')
        return size
    # Reserve one minimum JSON byte for each unvisited child before extending
    # the stack. Refuse over-budget graphs BEFORE constructing an escaped JSON
    # string, not after allocating a potentially much larger representation.
    pending=[(value,0)];count=0;size=1
    while pending:
        item,depth=pending.pop();count+=1;size-=1;children=()
        if count>4096 or depth>16:raise Unavailable('EXPORT_CHECKPOINT_BUDGET')
        if type(item) is dict:
            if len(item)>64 or any(type(key) is not str or not 1<=len(key)<=64 for key in item):
                raise Unavailable('EXPORT_CHECKPOINT_SHAPE')
            size+=2+max(0,len(item)-1)+2*len(item)+sum(quoted_size(key) for key in item)
            children=item.values()
        elif type(item) is list:
            if len(item)>64:raise Unavailable('EXPORT_CHECKPOINT_SHAPE')
            size+=2+max(0,len(item)-1)+len(item);children=item
        elif type(item) is str:
            if len(item)>8192:raise Unavailable('EXPORT_CHECKPOINT_BUDGET')
            size+=quoted_size(item)
        elif item is None:size+=4
        elif type(item) is bool:size+=4 if item else 5
        elif _int(item):size+=len(str(item))
        else:
            raise Unavailable('EXPORT_CHECKPOINT_SHAPE')
        if size>maximum:raise Unavailable('EXPORT_CHECKPOINT_BUDGET')
        pending.extend((child,depth+1) for child in children)
    try:raw=json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=True,allow_nan=False)
    except (TypeError,ValueError):raise Unavailable('EXPORT_CHECKPOINT_SHAPE') from None
    if len(raw)!=size or len(raw)>maximum:raise Unavailable('EXPORT_CHECKPOINT_BUDGET')
    return raw


def _checkpoint(value):
    if type(value) is not dict:raise Unavailable('EXPORT_CHECKPOINT_SHAPE')
    return _json(value,CHECKPOINT_BYTES)


def _scope(kind,scope):
    return type(kind) is str and kind in KINDS and _int(scope) and (scope==0 if kind in {'tasks','events'} else scope>0)


def _point(row,value):
    if type(value) is dict and value.get('protocol') == 2:
        from app import console_export_pg_point as native
        if not native.valid(row,value):raise Unavailable('EXPORT_POINT_INCOMPATIBLE')
        return _json(value,POINT_BYTES)
    if (type(value) is not dict or set(value)!=POINT_KEYS or type(value['protocol']) is not int
            or value['protocol']!=VERSION or value['tenant_id']!=row['tenant_id']
            or not _tenant(value['root_namespace'])
            or value['kind']!=row['kind'] or type(value['scope_id']) is not int or value['scope_id']!=row['scope_id']
            or not _hex(value['root_generation']) or not _hex(value['input_id']) or not _hex(value['input_sha256'],64)
            or not _int(value['root_version']) or not _int(value['rows'])
            or type(value['sampled_at']) is not str or len(value['sampled_at'])>64):
        raise Unavailable('EXPORT_POINT_INCOMPATIBLE')
    try:sampled=datetime.fromisoformat(value['sampled_at'])
    except ValueError:raise Unavailable('EXPORT_POINT_INCOMPATIBLE') from None
    if sampled.tzinfo is None:raise Unavailable('EXPORT_POINT_INCOMPATIBLE')
    return _json(value,POINT_BYTES)


def _columns(table):
    # Even a corrupt SQLite/future Text cannot cross the driver unbounded.
    return [func.substr(column,1,column.type.length+1).label(column.name)
        if isinstance(column.type,String) else column for column in table.c]


def _get(connection,job):
    if not _hex(job):raise Unavailable('EXPORT_JOB_ID_INVALID')
    row=connection.execute(select(*_columns(jobs)).where(jobs.c.job_id==job)).mappings().first()
    return decode(row)


def decode(row):
    """Bounded selected row, also shared by owner-indexed metadata pages."""
    if row is None:return None
    if (type(row['protocol']) is not int or row['protocol']!=VERSION or not _tenant(row['tenant_id'])
            or not _int(row['owner_id']) or not _hex(row['request_key']) or not _scope(row['kind'],row['scope_id'])
            or row['state'] not in STATES or not _int(row['revision'],1) or not _int(row['byte_limit'],1)
            or not _int(row['next_part']) or not _int(row['size_bytes'],0,row['byte_limit'])
            or not _hex(row['chain_sha256'],64)
            or (row['lease_token'] is None)!=(row['lease_until'] is None)
            or row['lease_token'] is not None and not _hex(row['lease_token'])):
        raise Unavailable('EXPORT_JOB_INCOMPATIBLE')
    try:
        checkpoint=json.loads(row['checkpoint_json'])
        if _checkpoint(checkpoint)!=row['checkpoint_json']:raise ValueError()
        point=json.loads(row['point_json']) if row['point_json'] is not None else None
        if point is not None and _point(row,point)!=row['point_json']:raise ValueError()
    except (TypeError,ValueError):raise Unavailable('EXPORT_JOB_INCOMPATIBLE') from None
    if (row['state']=='PREPARING' and point is not None or row['state'] in {'BUILDING','READY'} and point is None
            or row['state'] not in ACTIVE and row['lease_token'] is not None
            or row['state'] in ACTIVE and row['completed_at'] is not None
            or row['state']=='READY' and row['completed_at'] is None):
        raise Unavailable('EXPORT_JOB_INCOMPATIBLE')
    from app.console_export_store import PART_BYTES
    if (not row['next_part']<=row['size_bytes']<=row['next_part']*PART_BYTES
            or (row['next_part']==0)!=(row['chain_sha256']==INITIAL_CHAIN)
            or row['error_code'] is not None and re.fullmatch('[A-Z][A-Z0-9_]{0,63}',row['error_code']) is None
            or row['state']=='PREPARING' and (checkpoint or row['next_part'] or row['size_bytes'])
            or row['state'] in ACTIVE and (row['signature'] is not None or row['signing_generation'] is not None or row['error_code'] is not None)
            or row['state']=='READY' and (not _hex(row['signature'],64) or not _hex(row['signing_generation']))):
        raise Unavailable('EXPORT_JOB_INCOMPATIBLE')
    return dict(row,checkpoint=checkpoint,point=point)


def get(connection,job,*,tenant,owner):
    """Metadata SELECT only. HTTP must separately serialize an authorized view."""
    if not _tenant(tenant) or not _int(owner):raise Unavailable('EXPORT_OWNER_INVALID')
    if not _hex(job):raise Unavailable('EXPORT_JOB_ID_INVALID')
    identity=connection.scalar(select(jobs.c.job_id).where(jobs.c.job_id==job,
        jobs.c.tenant_id==tenant,jobs.c.owner_id==owner))
    return _get(connection,identity) if identity else None


@_atomic
def request(connection,*,tenant,owner,kind,scope,request_key,byte_limit,retention_seconds):
    """Explicit writer only. Caller enforces aggregate quota before admission."""
    if (not _tenant(tenant) or not _int(owner) or not _scope(kind,scope) or not _hex(request_key)
            or not _int(byte_limit,1) or not _int(retention_seconds,1,2**31-1)):
        raise Unavailable('EXPORT_REQUEST_INVALID')
    stamp=now();job=uuid4().hex
    if connection.dialect.name=='postgresql':
        from sqlalchemy.dialects.postgresql import insert
    elif connection.dialect.name=='sqlite':
        from sqlalchemy.dialects.sqlite import insert
    else:raise Unavailable('EXPORT_DATABASE_UNSUPPORTED')
    connection.execute(insert(jobs).values(job_id=job,protocol=VERSION,tenant_id=tenant,owner_id=owner,
        request_key=request_key,kind=kind,scope_id=scope,state='PREPARING',revision=1,
        requested_at=stamp,updated_at=stamp,expires_at=stamp+timedelta(seconds=retention_seconds),byte_limit=byte_limit,
        checkpoint_json='{}',next_part=0,size_bytes=0,chain_sha256=INITIAL_CHAIN)
        .on_conflict_do_nothing(index_elements=['tenant_id','owner_id','request_key']))
    identity=connection.scalar(select(jobs.c.job_id).where(jobs.c.tenant_id==tenant,
        jobs.c.owner_id==owner,jobs.c.request_key==request_key))
    row=_get(connection,identity)
    if ((row['kind'],row['scope_id'],row['byte_limit'])!=(kind,scope,byte_limit)
            or (_time(row['expires_at'])-_time(row['requested_at'])).total_seconds()!=retention_seconds):
        raise Unavailable('EXPORT_REQUEST_CONFLICT')
    return row


def _lease(row):return Lease(row['job_id'],row['lease_token'],row['revision'])


@_atomic
def claim(connection,job):
    if not _hex(job):raise Unavailable('EXPORT_JOB_ID_INVALID')
    stamp=now()
    identity=connection.scalar(select(jobs.c.job_id).where(jobs.c.job_id==job,jobs.c.protocol==VERSION,
        jobs.c.state.in_(sorted(ACTIVE)),jobs.c.expires_at>stamp,
        (jobs.c.lease_until.is_(None))|(jobs.c.lease_until<=stamp)).with_for_update(skip_locked=True))
    if identity is None:return None
    row=_get(connection,identity)
    if row['revision']>=2**63-1:raise Unavailable('EXPORT_REVISION_EXHAUSTED')
    token=uuid4().hex
    changed=connection.execute(update(jobs).where(jobs.c.job_id==job,jobs.c.revision==row['revision'])
        .values(lease_token=token,lease_until=stamp+timedelta(seconds=30),revision=row['revision']+1,
                updated_at=max(stamp,_time(row['updated_at']))))
    if changed.rowcount!=1:raise Unavailable('EXPORT_JOB_CHANGED')
    return Lease(job,token,row['revision']+1)


def _held(connection,lease):
    if (not isinstance(lease,Lease) or not _hex(lease.job_id) or not _hex(lease.token)
            or not _int(lease.revision,1)):
        raise Unavailable('EXPORT_LEASE_INVALID')
    connection.execute(select(jobs.c.job_id).where(jobs.c.job_id==lease.job_id).with_for_update())
    row=_get(connection,lease.job_id)
    if (row is None or row['state'] not in ACTIVE or row['revision']!=lease.revision
            or row['lease_token']!=lease.token or row['lease_until'] is None
            or _time(row['lease_until'])<=now() or _time(row['expires_at'])<=now()):
        raise Unavailable('EXPORT_LEASE_STALE')
    if row['revision']>=2**63-1:raise Unavailable('EXPORT_REVISION_EXHAUSTED')
    return row


def _advance(connection,row,**values):
    stamp=now()
    result=connection.execute(update(jobs).where(jobs.c.job_id==row['job_id'],
        jobs.c.revision==row['revision'],jobs.c.lease_token==row['lease_token'],jobs.c.lease_until>stamp,
        jobs.c.expires_at>stamp,jobs.c.state.in_(sorted(ACTIVE)))
        .values(**dict(values,revision=row['revision']+1,updated_at=max(stamp,_time(row['updated_at'])))))
    if result.rowcount!=1:raise Unavailable('EXPORT_LEASE_STALE')
    return Lease(row['job_id'],row['lease_token'],row['revision']+1)


def _verify(connection,row,verifier,*,complete=False):
    point=json.loads(_json(row['point'],POINT_BYTES))
    checkpoint=json.loads(_checkpoint(row['checkpoint']))
    if not callable(verifier) or verifier(connection,point,checkpoint,complete=complete) is not True:
        raise Unavailable('EXPORT_FROZEN_INPUTS_UNPROVEN')


@_atomic
def bind_point(connection,lease,point,*,verifier):
    row=_held(connection,lease)
    if row['state']!='PREPARING':raise Unavailable('EXPORT_POINT_ALREADY_BOUND')
    raw=_point(row,point)
    _verify(connection,dict(row,point=json.loads(raw)),verifier)
    return _advance(connection,row,state='BUILDING',point_json=raw)


def _transaction(connection):
    if connection.get_transaction() is None:raise Unavailable('EXPORT_WRITER_TRANSACTION_REQUIRED')
    if connection.dialect.name=='postgresql':return 'pg:'+str(connection.scalar(text('SELECT txid_current()')))
    transaction=connection.get_transaction()
    value=connection.info.get('console_export_transaction')
    if value is None or value[0] is not transaction:
        value=(transaction,uuid4().hex);connection.info['console_export_transaction']=value
    return 'local:'+value[1]


def _intent(connection,job,ordinal):
    row=connection.execute(select(*_columns(parts)).where(parts.c.job_id==job,parts.c.ordinal==ordinal)).mappings().first()
    if row is None:return None
    from app.console_export_store import PART_BYTES
    if (row['protocol']!=VERSION or type(row['protocol']) is not int or row['state'] not in {'PLANNED','CONFIRMED'}
            or not _int(row['size_bytes'],1,PART_BYTES) or not _hex(row['sha256'],64)
            or type(row['planned_transaction']) is not str
            or re.fullmatch('(?:pg:[0-9]{1,20}|local:[0-9a-f]{32})',row['planned_transaction']) is None):
        raise Unavailable('EXPORT_PART_INTENT_INCOMPATIBLE')
    try:
        if _checkpoint(json.loads(row['checkpoint_json']))!=row['checkpoint_json']:raise ValueError()
    except ValueError:raise Unavailable('EXPORT_PART_INTENT_INCOMPATIBLE') from None
    return row


@_atomic
def plan_part(connection,lease,part,checkpoint):
    from app.console_export_store import PART_BYTES
    if (not isinstance(part,Part) or not _int(part.ordinal) or not _int(part.size_bytes,1,PART_BYTES)
            or not _hex(part.sha256,64)):
        raise Unavailable('EXPORT_PART_DESCRIPTOR_INVALID')
    raw=_checkpoint(checkpoint);row=_held(connection,lease)
    if row['state']!='BUILDING' or row['next_part']!=part.ordinal:raise Unavailable('EXPORT_PART_OUT_OF_ORDER')
    if row['size_bytes']+part.size_bytes>row['byte_limit']:raise Unavailable('EXPORT_BYTE_ADMISSION_EXCEEDED')
    previous=_intent(connection,lease.job_id,part.ordinal)
    if previous:
        if (previous['state'],previous['size_bytes'],previous['sha256'],previous['checkpoint_json'])!=('PLANNED',part.size_bytes,part.sha256,raw):
            raise Unavailable('EXPORT_PART_PLAN_CONFLICT')
        return lease
    connection.execute(parts.insert().values(job_id=lease.job_id,ordinal=part.ordinal,protocol=VERSION,state='PLANNED',
        size_bytes=part.size_bytes,sha256=part.sha256,checkpoint_json=raw,planned_transaction=_transaction(connection)))
    return _advance(connection,row)


@_atomic
def commit_part(connection,lease,store,body,*,verifier):
    row=_held(connection,lease)
    if row['state']!='BUILDING':raise Unavailable('EXPORT_POINT_NOT_BOUND')
    intent=_intent(connection,lease.job_id,row['next_part'])
    if intent is None or intent['state']!='PLANNED':raise Unavailable('EXPORT_PART_PLAN_REQUIRED')
    if intent['planned_transaction']==_transaction(connection):raise Unavailable('EXPORT_PART_PLAN_NOT_COMMITTED')
    if type(body) is not bytes or len(body)!=intent['size_bytes'] or hashlib.sha256(body).hexdigest()!=intent['sha256']:
        raise Unavailable('EXPORT_PART_REPLAY_CONFLICT')
    _verify(connection,row,verifier)
    part=store.write_part(lease.job_id,row['next_part'],body)
    if part!=Part(row['next_part'],intent['size_bytes'],intent['sha256']):raise Unavailable('EXPORT_PART_STORE_CONFLICT')
    chain=hashlib.sha256(_json(dict(previous=row['chain_sha256'],ordinal=part.ordinal,
        size_bytes=part.size_bytes,sha256=part.sha256),1024).encode('ascii')).hexdigest()
    result=connection.execute(update(parts).where(parts.c.job_id==lease.job_id,parts.c.ordinal==part.ordinal,
        parts.c.state=='PLANNED',parts.c.sha256==part.sha256).values(state='CONFIRMED'))
    if result.rowcount!=1:raise Unavailable('EXPORT_PART_PLAN_CONFLICT')
    return _advance(connection,row,next_part=part.ordinal+1,size_bytes=row['size_bytes']+part.size_bytes,
        chain_sha256=chain,checkpoint_json=intent['checkpoint_json'])


def _seal(row,generation):
    if (row['protocol']!=VERSION or type(row['protocol']) is not int or not _hex(row['job_id'])
            or not _tenant(row['tenant_id']) or not _int(row['owner_id']) or not _scope(row['kind'],row['scope_id'])
            or not _int(row['byte_limit'],1) or not _int(row['size_bytes'],0,row['byte_limit'])
            or not _int(row['next_part']) or not _hex(row['chain_sha256'],64) or not _hex(row['request_key'])):
        raise Unavailable('EXPORT_READY_MANIFEST_INCOMPATIBLE')
    if (type(row['point_json']) is not str or len(row['point_json'])>POINT_BYTES
            or type(row['checkpoint_json']) is not str or len(row['checkpoint_json'])>CHECKPOINT_BYTES):
        raise Unavailable('EXPORT_READY_MANIFEST_INCOMPATIBLE')
    try:
        if _point(row,json.loads(row['point_json']))!=row['point_json']:raise ValueError()
        if _checkpoint(json.loads(row['checkpoint_json']))!=row['checkpoint_json']:raise ValueError()
    except (TypeError,ValueError):raise Unavailable('EXPORT_READY_MANIFEST_INCOMPATIBLE') from None
    return _json({name:row[name] for name in ('job_id','protocol','tenant_id','owner_id','request_key','kind','scope_id',
        'byte_limit','point_json','next_part','size_bytes','chain_sha256')}|
        dict(requested_at=_time(row['requested_at']).isoformat(),expires_at=_time(row['expires_at']).isoformat(),
             completed_at=_time(row['completed_at']).isoformat(),
             checkpoint_sha256=hashlib.sha256(row['checkpoint_json'].encode('ascii')).hexdigest(),
             signing_generation=generation),8192)


@_atomic
def finish(connection,lease,*,verifier,signing_key,signing_generation):
    if not _hex(signing_key,64) or not _hex(signing_generation):raise Unavailable('EXPORT_SIGNING_KEY_INVALID')
    row=_held(connection,lease)
    if row['state']!='BUILDING' or _intent(connection,lease.job_id,row['next_part']) is not None:
        raise Unavailable('EXPORT_NOT_COMPLETE')
    _verify(connection,row,verifier,complete=True)
    row=dict(row,completed_at=max(now(),_time(row['updated_at'])))
    signature=hmac.new(bytes.fromhex(signing_key),('raijin.generated-export-v1:'+_seal(row,signing_generation)).encode('ascii'),hashlib.sha256).hexdigest()
    _advance(connection,row,state='READY',lease_token=None,lease_until=None,signature=signature,
        signing_generation=signing_generation,completed_at=row['completed_at'])
    return _get(connection,lease.job_id)


def verify_ready(row,*,signing_key,signing_generation):
    """Metadata only. Parts/EOF, authorization and download leases are separate."""
    if (row is None or row['state']!='READY' or _time(row['expires_at'])<=now()
            or not _hex(signing_key,64) or not _hex(signing_generation)
            or row['signing_generation']!=signing_generation or not _hex(row['signature'],64)):
        raise Unavailable('EXPORT_READY_MANIFEST_UNAVAILABLE')
    expected=hmac.new(bytes.fromhex(signing_key),('raijin.generated-export-v1:'+_seal(row,signing_generation)).encode('ascii'),hashlib.sha256).hexdigest()
    if not hmac.compare_digest(row['signature'],expected):raise Unavailable('EXPORT_READY_MANIFEST_INTEGRITY')
    return True


@_atomic
def release(connection,lease):
    row=_held(connection,lease)
    _advance(connection,row,lease_token=None,lease_until=None)


@_atomic
def cancel(connection,job,*,tenant,owner):
    row=get(connection,job,tenant=tenant,owner=owner)
    if row is None:return False
    if row['state'] not in ACTIVE:return False
    result=connection.execute(update(jobs).where(jobs.c.job_id==job,jobs.c.revision==row['revision'],
        jobs.c.tenant_id==tenant,jobs.c.owner_id==owner,jobs.c.protocol==VERSION,
        jobs.c.state.in_(sorted(ACTIVE))).values(state='CANCELLED',revision=row['revision']+1,
        lease_token=None,lease_until=None,updated_at=max(now(),_time(row['updated_at']))))
    if result.rowcount!=1:raise Unavailable('EXPORT_JOB_CHANGED')
    return True


@_atomic
def fail(connection,lease,error_code):
    if type(error_code) is not str or re.fullmatch('[A-Z][A-Z0-9_]{0,63}',error_code) is None:
        raise Unavailable('EXPORT_ERROR_CODE_INVALID')
    row=_held(connection,lease)
    _advance(connection,row,state='FAILED',error_code=error_code,lease_token=None,lease_until=None)


def output(engine,store,row,*,signing_key,signing_generation):
    """Pinned ready descriptor; caller must authorize/hold a download lease.

    Content-Length is mandatory at HTTP integration. No DB transaction spans
    client backpressure. The final part is withheld until complete size/chain
    verification, never yielding a successfully truncated or substituted CSV.
    This is not an HTTP endpoint and does not create its own download lease.
    The HTTP coordinator must also verify/authorize metadata before headers.
    """
    row=dict(row)
    verify_ready(row,signing_key=signing_key,signing_generation=signing_generation)
    checksum=INITIAL_CHAIN;size=0
    for ordinal in range(row['next_part']):
        with engine.connect() as connection:
            if connection.dialect.name=='postgresql':
                connection.exec_driver_sql('SET TRANSACTION READ ONLY')
                connection.exec_driver_sql("SET LOCAL statement_timeout='2000ms'")
                connection.exec_driver_sql("SET LOCAL lock_timeout='250ms'")
            intent=_intent(connection,row['job_id'],ordinal)
        if intent is None or intent['state']!='CONFIRMED':raise Unavailable('EXPORT_PART_METADATA_MISSING')
        part=Part(ordinal,intent['size_bytes'],intent['sha256'])
        body=store.read_part(row['job_id'],part)
        size+=len(body)
        checksum=hashlib.sha256(_json(dict(previous=checksum,ordinal=ordinal,size_bytes=len(body),
            sha256=part.sha256),1024).encode('ascii')).hexdigest()
        if size>row['size_bytes']:raise Unavailable('EXPORT_OUTPUT_SIZE_CHANGED')
        if ordinal==row['next_part']-1 and (size!=row['size_bytes'] or checksum!=row['chain_sha256']):
            raise Unavailable('EXPORT_OUTPUT_CHAIN_CHANGED')
        yield body
    if not row['next_part'] and (row['size_bytes'] or row['chain_sha256']!=INITIAL_CHAIN):
        raise Unavailable('EXPORT_EMPTY_OUTPUT_INCOMPATIBLE')
