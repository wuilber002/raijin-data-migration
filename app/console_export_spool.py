"""Bounded durable output accumulator, sharing the existing part journal.

At most one part is staged per job. Small immutable SQL chunks and one bounded
append-only tail survive Root yields; only a full part (or true EOF) gets a
filesystem intent. No file per row/unit, whole-export string or new worker.
No public adapter/enrollment or implicit schema/store creation lives here.
"""
import hashlib
import json

from sqlalchemy import (BigInteger,Column,Integer,LargeBinary,MetaData,String,
    Table,delete,func,select,update)

from app import console_export_jobs as jobs,console_export_inputs as inputs
from app import console_export_resources as resources,console_export_original_versions as admitted
from app.console_export_store import PART_BYTES,Part

VERSION=1
CHUNK_BYTES=16384
STEP_BYTES=65536
MAX_CHUNKS=PART_BYTES//CHUNK_BYTES
GUARD_BYTES=256*1024
ASSEMBLY_BYTES=5*PART_BYTES
FRAME_BYTES=65536
metadata=MetaData()
control=Table('console_export_spool_control',metadata,Column('id',Integer,primary_key=True),Column('protocol',Integer,nullable=False))
buffers=Table('console_export_spool_buffers',metadata,
    Column('job_id',String(32),primary_key=True),Column('protocol',Integer,nullable=False),
    Column('producer',String(64),nullable=False),Column('point_sha256',String(64),nullable=False),
    Column('part_limit',Integer,nullable=False),Column('part_ordinal',BigInteger,nullable=False),
    Column('state',String(16),nullable=False),Column('size_bytes',Integer,nullable=False),
    Column('chunk_count',Integer,nullable=False),Column('base_bytes',BigInteger,nullable=False),
    Column('start_json',String(jobs.CHECKPOINT_BYTES),nullable=False),
    Column('cursor_json',String(jobs.CHECKPOINT_BYTES),nullable=False),Column('sha256',String(64)))
chunks=Table('console_export_spool_chunks',metadata,
    Column('job_id',String(32),primary_key=True),Column('part_ordinal',BigInteger,primary_key=True),
    Column('ordinal',Integer,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('size_bytes',Integer,nullable=False),Column('body',LargeBinary,nullable=False),Column('sha256',String(64),nullable=False))


def _integrity(connection):
    from app import console_export_spool_integrity as integrity
    if not integrity.ready(connection):raise jobs.Unavailable('EXPORT_SPOOL_GUARD_UNAVAILABLE')


def _buffer(connection,identity):
    if not jobs._hex(identity):raise ValueError('Exact spool job required')
    row=connection.execute(select(*jobs._columns(buffers)).where(buffers.c.job_id==identity)).mappings().first()
    if row is None:return None
    try:
        start=json.loads(row['start_json']);cursor=json.loads(row['cursor_json'])
        if (type(row['protocol']) is not int or row['protocol']!=VERSION or not jobs._tenant(row['producer'])
                or not jobs._hex(row['point_sha256'],64) or not jobs._int(row['part_limit'],1,PART_BYTES)
                or not jobs._int(row['part_ordinal']) or row['state'] not in {'OPEN','PACKED','SEALED','DONE'}
                or not jobs._int(row['base_bytes']) or not jobs._int(row['size_bytes'],0,row['part_limit'])
                or not jobs._int(row['chunk_count'],0,MAX_CHUNKS)
                or row['chunk_count']!=(row['size_bytes']+CHUNK_BYTES-1)//CHUNK_BYTES
                or jobs._checkpoint(start)!=row['start_json'] or jobs._checkpoint(cursor)!=row['cursor_json']
                or row['state']=='SEALED' and (row['size_bytes']==0 or not jobs._hex(row['sha256'],64))
                or row['state']=='PACKED' and row['size_bytes']==0
                or row['state']!='SEALED' and row['sha256'] is not None
                or row['state']=='DONE' and (row['size_bytes'] or row['chunk_count'] or start!=cursor)):
            raise ValueError()
    except (ValueError,TypeError,RecursionError):raise jobs.Unavailable('EXPORT_SPOOL_BUFFER_INCOMPATIBLE') from None
    return dict(row,start=start,cursor=cursor)


def _point_hash(point):
    return hashlib.sha256(jobs._json(point,jobs.POINT_BYTES).encode('ascii')).hexdigest()


def staging_bytes(part_limit):
    """Conservative logical input reservation, NOT PostgreSQL physical bytes."""
    if not jobs._int(part_limit,1,PART_BYTES):raise ValueError('Bounded spool part required')
    return FRAME_BYTES+part_limit+((part_limit+CHUNK_BYTES-1)//CHUNK_BYTES)*512


def _held(connection,lease,producer):
    from app import console_read_models as rm
    if not rm._lock(connection):raise inputs.Deferred('EXPORT_SPOOL_ROOT_BUSY')
    _integrity(connection)
    job=jobs._held(connection,lease);allocation=resources.reservation(connection,lease.job_id);owner=resources.state(connection)
    if (job['state']!='BUILDING' or not allocation or not owner or allocation['state']!='LIVE'
            or (allocation['tenant_id'],allocation['owner_id'],allocation['output_bytes'])!=
                (job['tenant_id'],job['owner_id'],job['byte_limit']) or owner['tenant_id']!=job['tenant_id']):
        raise jobs.Unavailable('EXPORT_SPOOL_OWNER_MISMATCH')
    if not owner['enabled']:raise inputs.Deferred('EXPORT_RESOURCES_DISABLED')
    frame=_buffer(connection,lease.job_id)
    if frame and (frame['producer']!=producer.name or frame['point_sha256']!=_point_hash(job['point'])
            or frame['part_ordinal']!=job['next_part'] or frame['base_bytes']!=job['size_bytes']
            or frame['start']!=job['checkpoint']):
        raise jobs.Unavailable('EXPORT_SPOOL_BOUNDARY_MISMATCH')
    return job,frame


@jobs._atomic
def begin(connection,lease,producer,budget,*,part_bytes=PART_BYTES):
    if not jobs._int(part_bytes,1,PART_BYTES) or not jobs._tenant(producer.name):raise ValueError('Bounded spool producer required')
    with admitted.admitted_unit(connection,budget,1,extra_bytes=GUARD_BYTES):
        job,frame=_held(connection,lease,producer)
        if frame:
            if frame['part_limit']!=part_bytes:raise jobs.Unavailable('EXPORT_SPOOL_CONFIGURATION_CONFLICT')
            return frame
        if producer.verify(connection,job['point'],job['checkpoint'],complete=False) is not True:
            raise jobs.Unavailable('EXPORT_SPOOL_INPUTS_UNPROVEN')
        raw=jobs._checkpoint(job['checkpoint'])
        connection.execute(buffers.insert().values(job_id=lease.job_id,protocol=VERSION,producer=producer.name,
            point_sha256=_point_hash(job['point']),part_limit=part_bytes,part_ordinal=job['next_part'],state='OPEN',
            size_bytes=0,chunk_count=0,base_bytes=job['size_bytes'],start_json=raw,cursor_json=raw,sha256=None))
        return _buffer(connection,lease.job_id)


def _chunk(row):
    if (row is None or not jobs._hex(row['job_id']) or not jobs._int(row['part_ordinal'])
            or type(row['protocol']) is not int or row['protocol']!=VERSION or not jobs._int(row['ordinal'],0,MAX_CHUNKS-1)
            or not jobs._int(row['size_bytes'],1,CHUNK_BYTES) or type(row['body']) is not bytes
            or len(row['body'])!=row['size_bytes'] or not jobs._hex(row['sha256'],64)
            or hashlib.sha256(row['body']).hexdigest()!=row['sha256']):
        raise jobs.Unavailable('EXPORT_SPOOL_CHUNK_INCOMPATIBLE')
    return row


def _chunk_columns():
    return [func.substr(column,1,CHUNK_BYTES+1).label('body') if column.name=='body' else
        func.substr(column,1,column.type.length+1).label(column.name) if isinstance(column.type,String) else column for column in chunks.c]


def _append(connection,frame,body):
    offset=0
    while offset<len(body):
        tail=None
        if frame['chunk_count'] and frame['size_bytes']%CHUNK_BYTES:
            tail=_chunk(connection.execute(select(*_chunk_columns()).where(chunks.c.job_id==frame['job_id'],
                chunks.c.part_ordinal==frame['part_ordinal'],chunks.c.ordinal==frame['chunk_count']-1)).mappings().first())
            if tail['size_bytes']!=frame['size_bytes']%CHUNK_BYTES:raise jobs.Unavailable('EXPORT_SPOOL_TAIL_MISMATCH')
        count=min(CHUNK_BYTES-(tail['size_bytes'] if tail else 0),len(body)-offset)
        value=(tail['body'] if tail else b'')+body[offset:offset+count]
        fields=dict(protocol=VERSION,size_bytes=len(value),body=value,sha256=hashlib.sha256(value).hexdigest())
        if tail:
            connection.execute(update(chunks).where(chunks.c.job_id==frame['job_id'],chunks.c.part_ordinal==frame['part_ordinal'],
                chunks.c.ordinal==tail['ordinal']).values(**fields))
        else:
            connection.execute(chunks.insert().values(job_id=frame['job_id'],part_ordinal=frame['part_ordinal'],ordinal=frame['chunk_count'],**fields))
            frame['chunk_count']+=1
        frame['size_bytes']+=count;offset+=count
        connection.execute(update(buffers).where(buffers.c.job_id==frame['job_id']).values(
            size_bytes=frame['size_bytes'],chunk_count=frame['chunk_count']))


def _assemble(connection,frame,budget):
    budget.pay(size=ASSEMBLY_BYTES)
    rows=list(connection.execute(select(*_chunk_columns()).where(chunks.c.job_id==frame['job_id'],
        chunks.c.part_ordinal==frame['part_ordinal']).order_by(chunks.c.ordinal).limit(MAX_CHUNKS+1)).mappings())
    if len(rows)!=frame['chunk_count']:raise jobs.Unavailable('EXPORT_SPOOL_CHUNK_DIRECTORY')
    body=bytearray()
    for ordinal,raw in enumerate(rows):
        row=_chunk(raw)
        if row['ordinal']!=ordinal or (ordinal<len(rows)-1 and row['size_bytes']!=CHUNK_BYTES):
            raise jobs.Unavailable('EXPORT_SPOOL_CHUNK_DIRECTORY')
        body.extend(row['body'])
    if len(body)!=frame['size_bytes']:raise jobs.Unavailable('EXPORT_SPOOL_SIZE_MISMATCH')
    result=bytes(body)
    if frame['sha256'] is not None and hashlib.sha256(result).hexdigest()!=frame['sha256']:
        raise jobs.Unavailable('EXPORT_SPOOL_PART_CHECKSUM')
    return result


@jobs._atomic
def advance(connection,lease,producer,budget):
    with admitted.admitted_unit(connection,budget,0,extra_bytes=GUARD_BYTES+4*STEP_BYTES):
        job,frame=_held(connection,lease,producer)
        if frame is None:raise jobs.Unavailable('EXPORT_SPOOL_MISSING')
        if frame['state']=='PACKED':
            budget.pay(1);body=_assemble(connection,frame,budget)
            connection.execute(update(buffers).where(buffers.c.job_id==lease.job_id).values(
                state='SEALED',sha256=hashlib.sha256(body).hexdigest()))
            return dict(phase='SEALED',size_bytes=frame['size_bytes'])
        if frame['state']!='OPEN':return dict(phase=frame['state'],size_bytes=frame['size_bytes'])
        if producer.verify(connection,job['point'],frame['cursor'],complete=True) is True:
            if frame['size_bytes']:raise jobs.Unavailable('EXPORT_SPOOL_UNSEALED_EOF')
            budget.pay(1)
            connection.execute(update(buffers).where(buffers.c.job_id==lease.job_id).values(state='DONE'))
            return dict(phase='DONE',size_bytes=0)
        room=min(STEP_BYTES,frame['part_limit']-frame['size_bytes'],job['byte_limit']-frame['base_bytes']-frame['size_bytes'])
        if room<1:raise jobs.Unavailable('EXPORT_BYTE_ADMISSION_EXCEEDED')
        output=producer.step(connection,job['point'],frame['cursor'],budget,max_bytes=room)
        body=output['body'];cursor=output['checkpoint'];raw=jobs._checkpoint(cursor)
        if (type(body) is not bytes or not 1<=len(body)<=room or raw==frame['cursor_json']
                or producer.verify(connection,job['point'],cursor,complete=False) is not True):
            raise jobs.Unavailable('EXPORT_SPOOL_PRODUCER_INCOMPATIBLE')
        _append(connection,frame,body)
        connection.execute(update(buffers).where(buffers.c.job_id==lease.job_id).values(cursor_json=raw))
        frame.update(cursor=cursor,cursor_json=raw)
        eof=producer.verify(connection,job['point'],cursor,complete=True) is True
        if frame['size_bytes']==frame['part_limit'] or eof:
            # Hash/assembly belongs to the NEXT paid unit: a nearly exhausted
            # input-reader budget must not cause a permanent retry of this row.
            connection.execute(update(buffers).where(buffers.c.job_id==lease.job_id).values(state='PACKED'))
            return dict(phase='PACKED',size_bytes=frame['size_bytes'])
        return dict(phase='OPEN',size_bytes=frame['size_bytes'])


@jobs._atomic
def plan(connection,lease,producer,budget):
    with admitted.admitted_unit(connection,budget,1,extra_bytes=GUARD_BYTES):
        job,frame=_held(connection,lease,producer)
        if frame is None or frame['state']!='SEALED':raise jobs.Unavailable('EXPORT_SPOOL_NOT_SEALED')
        if producer.verify(connection,job['point'],frame['cursor'],complete=False) is not True:
            raise jobs.Unavailable('EXPORT_SPOOL_INPUTS_UNPROVEN')
        return jobs.plan_part(connection,lease,Part(frame['part_ordinal'],frame['size_bytes'],frame['sha256']),frame['cursor'])


@jobs._atomic
def publish(connection,lease,producer,store,budget,*,verifier):
    with admitted.admitted_unit(connection,budget,1,extra_bytes=GUARD_BYTES):
        job,frame=_held(connection,lease,producer)
        intent=jobs._intent(connection,lease.job_id,job['next_part'])
        if (frame is None or frame['state']!='SEALED' or not intent or intent['state']!='PLANNED'
                or (intent['size_bytes'],intent['sha256'],intent['checkpoint_json'])!=
                    (frame['size_bytes'],frame['sha256'],frame['cursor_json'])):
            raise jobs.Unavailable('EXPORT_SPOOL_INTENT_MISMATCH')
        if intent['planned_transaction']==jobs._transaction(connection):raise jobs.Unavailable('EXPORT_PART_PLAN_NOT_COMMITTED')
        body=_assemble(connection,frame,budget)
        store.create_job(lease.job_id)
        result=jobs.commit_part(connection,lease,store,body,verifier=verifier)
        # These exact bounded children have just been verified, including
        # protocol/hash/order. Never DELETE an unbounded job/prefix family.
        connection.execute(delete(chunks).where(chunks.c.job_id==lease.job_id,chunks.c.part_ordinal==frame['part_ordinal'],
            chunks.c.ordinal.in_(range(frame['chunk_count']))))
        connection.execute(update(buffers).where(buffers.c.job_id==lease.job_id).values(
            part_ordinal=frame['part_ordinal']+1,size_bytes=0,chunk_count=0,base_bytes=frame['base_bytes']+frame['size_bytes'],
            state='OPEN',sha256=None,start_json=frame['cursor_json']))
        return result


def complete(connection,job,*,producer):
    _integrity(connection);frame=_buffer(connection,job['job_id'])
    return bool(frame and frame['producer']==producer and frame['state']=='DONE' and frame['size_bytes']==frame['chunk_count']==0
        and frame['part_ordinal']==job['next_part'] and frame['base_bytes']==job['size_bytes']
        and frame['cursor']==frame['start']==job['checkpoint'] and frame['point_sha256']==_point_hash(job['point'])
        and connection.execute(select(chunks.c.ordinal).where(chunks.c.job_id==job['job_id']).limit(1)).first() is None)


@jobs._atomic
def retire(connection,identity,budget,*,limit=16):
    if not jobs._hex(identity) or not jobs._int(limit,1,MAX_CHUNKS):raise ValueError('Exact bounded spool retirement required')
    with admitted.admitted_unit(connection,budget,0,extra_bytes=GUARD_BYTES+limit*(CHUNK_BYTES+1024)):
        from app import console_read_models as rm
        if not rm._lock(connection):raise inputs.Deferred('EXPORT_SPOOL_ROOT_BUSY')
        _integrity(connection);owner=resources.state(connection);allocation=resources.reservation(connection,identity)
        connection.execute(select(jobs.jobs.c.job_id).where(jobs.jobs.c.job_id==identity).with_for_update())
        job=jobs._get(connection,identity)
        if not owner or not owner['enabled']:raise inputs.Deferred('EXPORT_RESOURCES_DISABLED')
        if (not job or job['state'] not in {'CANCELLED','FAILED','EXPIRED'} or not allocation or allocation['state']!='RETIRING'
                or (job['tenant_id'],job['owner_id'])!=(allocation['tenant_id'],allocation['owner_id'])
                or owner['tenant_id']!=job['tenant_id']):raise jobs.Unavailable('EXPORT_SPOOL_RETIREMENT_FENCE_REQUIRED')
        frame=_buffer(connection,identity)
        if frame and frame['point_sha256']!=_point_hash(job['point']):raise jobs.Unavailable('EXPORT_SPOOL_BOUNDARY_MISMATCH')
        count=min(limit,budget.entities-budget.used_entities)
        if count<1:raise inputs.Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
        rows=list(connection.execute(select(*_chunk_columns()).where(chunks.c.job_id==identity)
            .order_by(chunks.c.part_ordinal,chunks.c.ordinal).limit(count)).mappings())
        for raw in rows:
            budget.pay(1);row=_chunk(raw)
            connection.execute(delete(chunks).where(chunks.c.job_id==identity,chunks.c.part_ordinal==row['part_ordinal'],chunks.c.ordinal==row['ordinal']))
        if connection.execute(select(chunks.c.ordinal).where(chunks.c.job_id==identity).limit(1)).first():
            return dict(processed=len(rows),done=False)
        if frame:
            if min(limit-len(rows),budget.entities-budget.used_entities)<1:return dict(processed=len(rows),done=False)
            budget.pay(1);connection.execute(delete(buffers).where(buffers.c.job_id==identity))
            return dict(processed=len(rows)+1,done=True)
        return dict(processed=len(rows),done=True)
