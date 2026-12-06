"""Materialize a complete applied inventory BEFORE choosing its frozen point.

One explicit capture shares Root's lock/apply path; no new consolidator or
native inventory scan. Seed uses the source-indexed applied live membership.
Root changes repair that membership even behind the cursor. Retained bodies
must match the applied original stamp before becoming ready. Thus a native
edit before the first text read cannot create a fictitious old snapshot.

No public adapter, migration, preparation request or HTTP enrollment here.
Large records remain explicit pending work, never a partial SEALED inventory.
"""
import hashlib

from sqlalchemy import (BigInteger,Boolean,Column,DateTime,Index,Integer,MetaData,
    String,Table,UniqueConstraint,delete,func,inspect,literal_column,select,tuple_,update)

from app import console_export_jobs as jobs,console_export_inputs as inputs
from app import console_export_resources as resources,console_export_original_versions as originals
from app import console_export_object_inputs as bodies,console_export_object_block as codec

VERSION=1
FRAME_BYTES=16384
MEMBER_BYTES=1024
GUARD_BYTES=256*1024
PAGE=16
INITIAL=hashlib.sha256(b'raijin.inventory.materialization.v1').hexdigest()
metadata=MetaData()
control=Table('console_export_inventory_control',metadata,
    Column('id',Integer,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('next_frame',BigInteger,nullable=False),Column('active_job',String(32)))
frames=Table('console_export_inventory_frames',metadata,
    Column('job_id',String(32),primary_key=True),Column('protocol',Integer,nullable=False),
    Column('frame_number',BigInteger,nullable=False,unique=True),Column('tenant_id',String(64),nullable=False),
    Column('source_id',BigInteger,nullable=False),Column('root_namespace',String(64),nullable=False),
    Column('root_generation',String(32),nullable=False),Column('root_contract',Integer,nullable=False),Column('state',String(16),nullable=False),
    Column('frontier',BigInteger,nullable=False),Column('seed_after',BigInteger,nullable=False),
    Column('seed_done',Boolean,nullable=False),Column('live_count',BigInteger,nullable=False),
    Column('dirty_count',BigInteger,nullable=False),Column('meta_bytes',BigInteger,nullable=False),
    Column('input_limit',BigInteger,nullable=False),Column('root_version',BigInteger),
    Column('sampled_at',DateTime(timezone=True)),Column('seal_key',String(2048)),
    Column('seal_id',BigInteger,nullable=False),Column('seal_count',BigInteger,nullable=False),
    Column('initial_chain',String(64),nullable=False),Column('chain',String(64),nullable=False),
    Column('final_sha256',String(64)),Column('error_code',String(64)))
members=Table('console_export_inventory_members',metadata,
    Column('job_id',String(32),primary_key=True),Column('object_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('frame_number',BigInteger,nullable=False),
    Column('state',String(16),nullable=False),Column('ready',Boolean,nullable=False),
    Column('object_key',String(2048)),Column('block_ordinal',BigInteger),Column('row_index',Integer),
    Column('tracking',String(32)),Column('revision',String(32)),Column('key_charge',Integer,nullable=False),
    Column('ordinal',BigInteger),Column('chain',String(64)),
    UniqueConstraint('job_id','ordinal',name='uq_export_inventory_order'),
    Index('ix_export_inventory_work','job_id','state','object_id'),
    Index('ix_export_inventory_order','frame_number','ready','object_key','object_id'),
    Index('ix_export_inventory_block','job_id','block_ordinal','object_id'))
# Static literals also work with PostgreSQL generic prepared plans: bound
# state parameters cannot prove the predicate of a partial ordered index.
PENDING=members.c.state.in_([literal_column("'DIRTY'"),literal_column("'CAPTURED'"),literal_column("'REPLAY'")])
Index('ix_export_inventory_pending',members.c.job_id,members.c.object_id,
    postgresql_where=PENDING,sqlite_where=PENDING)


def _pending_query(identity,limit):
    return select(*_bounded(members)).where(members.c.job_id==identity,PENDING).order_by(members.c.object_id).limit(limit)


def _bounded(table):
    return [func.substr(column,1,column.type.length+1).label(column.name)
        if isinstance(column.type,String) else column for column in table.c]


def _frame(connection,identity):
    if not jobs._hex(identity):raise ValueError('Exact inventory job required')
    row=connection.execute(select(*_bounded(frames)).where(frames.c.job_id==identity)).mappings().first()
    if row is None:return None
    if (type(row['protocol']) is not int or row['protocol']!=VERSION
            or row['state'] not in {'CAPTURING','FROZEN','SEALED','ABORTED','RETIRING'}
            or not jobs._int(row['frame_number'],1) or not jobs._tenant(row['tenant_id'])
            or not jobs._tenant(row['root_namespace']) or not jobs._hex(row['root_generation'])
            or not jobs._int(row['root_contract'],1)
            or not jobs._int(row['source_id'],1) or not jobs._int(row['frontier'])
            or not jobs._int(row['seed_after'],0,row['frontier']) or type(row['seed_done']) is not bool
            or not jobs._int(row['live_count']) or not jobs._int(row['dirty_count'],0,row['live_count'])
            or not jobs._int(row['meta_bytes'],FRAME_BYTES,row['input_limit'])
            or not jobs._int(row['input_limit'],FRAME_BYTES) or not jobs._int(row['seal_count'],0,row['live_count'])
            or not jobs._int(row['seal_id']) or row['seal_key'] is not None and len(row['seal_key'])>2048
            or not jobs._hex(row['initial_chain'],64) or not jobs._hex(row['chain'],64)
            or row['state'] in {'FROZEN','SEALED'} and (not jobs._int(row['root_version'])
                or row['sampled_at'] is None or row['dirty_count'] or not row['seed_done'])
            or row['state']=='SEALED' and (row['seal_count']!=row['live_count'] or not jobs._hex(row['final_sha256'],64))):
        raise jobs.Unavailable('EXPORT_INVENTORY_FRAME_INCOMPATIBLE')
    return dict(row)


def _member(row):
    if row is None:return None
    row=dict(row)
    if (type(row['protocol']) is not int or row['protocol']!=VERSION or not jobs._hex(row['job_id'])
            or not jobs._int(row['object_id'],1) or not jobs._int(row['frame_number'],1)
            or row['state'] not in {'DIRTY','CAPTURED','REPLAY','READY','ABSENT'}
            or type(row['ready']) is not bool or row['ready']!=(row['state']=='READY')
            or not jobs._int(row['key_charge'],0,16384)
            or row['block_ordinal'] is not None and (not jobs._int(row['block_ordinal'])
                or not jobs._int(row['row_index'],0,63) or not jobs._hex(row['tracking']) or not jobs._hex(row['revision'])
                or type(row['object_key']) is not str or len(row['object_key'])>2048)
            or row['state'] in {'CAPTURED','REPLAY','READY'} and row['block_ordinal'] is None
            or row['ordinal'] is not None and (not jobs._int(row['ordinal']) or not jobs._hex(row['chain'],64))):
        raise jobs.Unavailable('EXPORT_INVENTORY_MEMBER_INCOMPATIBLE')
    return row


def _get_member(connection,identity,object_id):
    return _member(connection.execute(select(*_bounded(members)).where(
        members.c.job_id==identity,members.c.object_id==object_id)).mappings().first())


def busy(connection):
    if not inspect(connection).has_table(control.name):return False
    row=connection.execute(select(control).where(control.c.id==1)).mappings().first()
    if row is None:return False
    if type(row['protocol']) is not int or row['protocol']!=VERSION or not jobs._int(row['next_frame']):
        raise jobs.Unavailable('EXPORT_INVENTORY_CONTROL_INCOMPATIBLE')
    if row['active_job'] is not None and not jobs._hex(row['active_job']):
        raise jobs.Unavailable('EXPORT_INVENTORY_CONTROL_INCOMPATIBLE')
    return row['active_job'] is not None


def _integrity(connection):
    from app import console_export_inventory_integrity as integrity
    if not integrity.ready(connection) or not bodies.ready(connection):
        raise jobs.Unavailable('EXPORT_INVENTORY_GUARD_UNAVAILABLE')


def _owned(connection,current,lease,*,capturing=True):
    from app import console_read_models as rm
    job,allocation=bodies._job(connection,lease,writing=capturing)
    frame=_frame(connection,lease.job_id)
    if frame is None or (frame['tenant_id'],frame['source_id'],frame['input_limit'])!=(
            job['tenant_id'],job['scope_id'],allocation['input_bytes']):
        raise jobs.Unavailable('EXPORT_INVENTORY_OWNER_MISMATCH')
    if capturing:
        actual=originals._applied_root(connection,current)
        if ((actual['tenant_id'],actual['generation'])!=(frame['root_namespace'],frame['root_generation'])
                or frame['root_contract']!=rm.CONTRACT_VERSION):
            raise jobs.Unavailable('EXPORT_INVENTORY_ROOT_CHANGED')
        if frame['state']!='CAPTURING':raise jobs.Unavailable('EXPORT_INVENTORY_NOT_CAPTURING')
        if not originals.ready(connection,kinds=('objects',)):
            raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_UNAVAILABLE')
    return frame


def _save(connection,frame,**changes):
    owner=bodies._owner(connection,frame['job_id'])
    size=changes.get('meta_bytes',frame['meta_bytes'])+(owner['used_bytes'] if owner else 0)
    if size>frame['input_limit']:raise jobs.Unavailable('EXPORT_INVENTORY_INPUT_QUOTA')
    connection.execute(update(frames).where(frames.c.job_id==frame['job_id']).values(**changes));frame.update(changes)


def _put(connection,frame,previous,**changes):
    from app import console_read_models as rm
    if previous is None:
        row=dict(job_id=frame['job_id'],object_id=changes.pop('object_id'),protocol=VERSION,
            frame_number=frame['frame_number'],state='ABSENT',ready=False,object_key=None,
            block_ordinal=None,row_index=None,tracking=None,revision=None,key_charge=0,ordinal=None,chain=None)
    else:row=dict(previous)
    row.update(changes);row['ready']=row['state']=='READY';_member(row)
    old_live=previous is not None and previous['state']!='ABSENT'
    old_dirty=old_live and previous['state']!='READY'
    live=row['state']!='ABSENT';dirty=live and row['state']!='READY'
    extra=(MEMBER_BYTES if previous is None else 0)+row['key_charge']-(previous['key_charge'] if previous else 0)
    _save(connection,frame,live_count=frame['live_count']+int(live)-int(old_live),
        dirty_count=frame['dirty_count']+int(dirty)-int(old_dirty),meta_bytes=frame['meta_bytes']+extra)
    rm._upsert(connection,members,row,('job_id','object_id'),tuple(key for key in row if key not in {'job_id','object_id'}))
    return row


def _set_state(connection,frame,row,state):
    """Observer changes only the state; never fetch/copy an original key."""
    if row['state']==state:return
    old_live=row['state']!='ABSENT';old_dirty=old_live and row['state']!='READY'
    live=state!='ABSENT';dirty=live and state!='READY'
    _save(connection,frame,live_count=frame['live_count']+int(live)-int(old_live),
        dirty_count=frame['dirty_count']+int(dirty)-int(old_dirty))
    connection.execute(update(members).where(members.c.job_id==frame['job_id'],members.c.object_id==row['object_id'])
        .values(state=state,ready=state=='READY'))


def _quiet(connection):
    transaction=connection.get_transaction()
    if (connection.info.get('console_export_copy_work',(None,0))[0] is transaction
            and connection.info.get('console_export_capture_boundary') is not transaction):
        raise inputs.Deferred('EXPORT_INVENTORY_BOUNDARY_PENDING')


@jobs._atomic
def start(connection,current,lease,budget):
    from app import console_read_models as rm,console_export_report_snapshot as report
    with originals.admitted_unit(connection,budget,1,extra_bytes=GUARD_BYTES):
        actual=originals._applied_root(connection,current);_quiet(connection);_integrity(connection)
        job,allocation=bodies._job(connection,lease,writing=True)
        if _frame(connection,lease.job_id) is not None:return _owned(connection,current,lease)
        if bodies._owner(connection,lease.job_id) is not None:
            raise jobs.Unavailable('EXPORT_INVENTORY_INPUT_ALREADY_OWNED')
        if busy(connection) or (inspect(connection).has_table(report.control.name)
                and connection.scalar(select(report.control.c.input_id).where(report.control.c.id==1)) is not None):
            raise inputs.Deferred('EXPORT_CAPTURE_BUSY')
        if not originals.ready(connection,kinds=('objects',)):
            raise jobs.Unavailable('EXPORT_ORIGINAL_GUARD_UNAVAILABLE')
        if not rm.scopes.covers_reader(connection,'source',job['scope_id']):
            raise jobs.Unavailable('EXPORT_INVENTORY_SCOPE_UNAVAILABLE')
        complete=connection.execute(select(rm.inventory.checkpoint.c.objects_done,
            rm.inventory.checkpoint.c.sources_done).where(rm.inventory.checkpoint.c.tenant_id==actual['tenant_id'])).first()
        if not complete or not all(complete):raise inputs.Deferred('EXPORT_INVENTORY_MEMBERSHIP_PREPARING')
        source=connection.execute(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id==actual['tenant_id'],
            rm.ledger.c.entity_type=='sources',rm.ledger.c.entity_id==job['scope_id'])).first()
        if source is None:raise jobs.Unavailable('EXPORT_INVENTORY_SOURCE_MISSING')
        if allocation['input_bytes']<FRAME_BYTES:raise jobs.Unavailable('EXPORT_INVENTORY_INPUT_QUOTA')
        state=connection.execute(select(control).where(control.c.id==1).with_for_update()).mappings().one()
        if not jobs._int(state['next_frame'],0,2**63-2):raise jobs.Unavailable('EXPORT_INVENTORY_SEQUENCE_EXHAUSTED')
        live=rm.inventory.live
        frontier=connection.scalar(select(live.c.object_id).where(live.c.tenant_id==actual['tenant_id'],
            live.c.source_id==job['scope_id']).order_by(live.c.object_id.desc()).limit(1)) or 0
        frame=dict(job_id=lease.job_id,protocol=VERSION,frame_number=state['next_frame']+1,tenant_id=job['tenant_id'],
            source_id=job['scope_id'],root_namespace=actual['tenant_id'],root_generation=actual['generation'],
            root_contract=rm.CONTRACT_VERSION,
            state='CAPTURING',frontier=frontier,seed_after=0,seed_done=False,live_count=0,dirty_count=0,
            meta_bytes=FRAME_BYTES,input_limit=allocation['input_bytes'],root_version=None,sampled_at=None,
            seal_key=None,seal_id=0,seal_count=0,initial_chain=INITIAL,chain=INITIAL,final_sha256=None,error_code=None)
        connection.execute(frames.insert().values(**frame))
        connection.execute(update(control).where(control.c.id==1).values(next_frame=frame['frame_number'],active_job=lease.job_id))
        return frame


def _seed(connection,frame,budget,limit):
    from app import console_read_models as rm
    live=rm.inventory.live
    identities=list(connection.scalars(select(live.c.object_id).where(live.c.tenant_id==frame['root_namespace'],
        live.c.source_id==frame['source_id'],live.c.object_id>frame['seed_after'],live.c.object_id<=frame['frontier'])
        .order_by(live.c.object_id).limit(limit)))
    for identity in identities:
        budget.pay(1,4096)
        if _get_member(connection,frame['job_id'],identity) is None:
            _put(connection,frame,None,object_id=identity,state='DIRTY')
    if not identities:budget.pay(1)
    _save(connection,frame,seed_after=identities[-1] if identities else frame['seed_after'],seed_done=len(identities)<limit)
    return dict(phase='SEED',processed=max(1,len(identities)))


def _capture(connection,frame,lease,page,budget):
    owner=bodies._owner(connection,lease.job_id)
    if frame['meta_bytes']+(owner['used_bytes'] if owner else bodies.FRAME_BYTES)>frame['input_limit']:
        raise jobs.Unavailable('EXPORT_INVENTORY_INPUT_QUOTA')
    try:
        receipt=bodies.append(connection,lease,owner['next_ordinal'] if owner else 0,
            [row['object_id'] for row in page],budget,external_bytes=frame['meta_bytes'])
    except jobs.Unavailable as error:
        if str(error)=='EXPORT_OBJECT_INPUT_SOURCE_MISMATCH':return dict(phase='WAITING',reason='ROOT_LAGGING')
        raise
    if receipt['state']!='CAPTURED':return dict(phase='WAITING',reason=receipt['stop']['reason'])
    budget.pay(size=codec.BLOCK_BYTES)
    block=bodies._block(connection,lease.job_id,receipt['ordinal'],body=True)
    records=codec.unpack(block['body'],receipt['sha256'],budget)
    previous={row['object_id']:row for row in page}
    for index,record in enumerate(records):
        header=record['header'];value=header['values'];old=previous[value['id']]
        if not value['is_current_revision']:continue  # Root's pending change will remove/requeue it.
        charge=max(old['key_charge'],2*len(value['object_key'].encode('utf-8')))
        _put(connection,frame,old,state='CAPTURED',object_key=value['object_key'],block_ordinal=receipt['ordinal'],
            row_index=index,tracking=header['stamp']['tracking'],revision=header['stamp']['revision'],key_charge=charge)
    return dict(phase='CAPTURE',processed=len(records))


def _validate(connection,current,frame,page,budget):
    result=originals.read_applied(connection,current,'objects',[row['object_id'] for row in page],budget)
    for row in page:
        stamp=result['stamps'].get(row['object_id'])
        state=('REPLAY' if stamp is None else 'READY' if (stamp['tracking'],stamp['revision'])==
            (row['tracking'],row['revision']) else 'DIRTY')
        _put(connection,frame,row,state=state)
    return dict(phase='VALIDATE',processed=len(page))


def _freeze(connection,current,frame,budget):
    _quiet(connection);budget.pay(1,4096)
    if frame['dirty_count'] or not frame['seed_done']:raise jobs.Unavailable('EXPORT_INVENTORY_NOT_COMPLETE')
    if connection.execute(_pending_query(frame['job_id'],1)).first():
        raise jobs.Unavailable('EXPORT_INVENTORY_DIRTY_COUNT_MISMATCH')
    seed=dict(protocol=VERSION,tenant_id=frame['tenant_id'],root_namespace=frame['root_namespace'],
        root_generation=frame['root_generation'],root_contract=frame['root_contract'],root_version=current['version'],input_id=frame['job_id'],
        kind='source-inventory',scope_id=frame['source_id'],sampled_at=jobs._time(current['updated_at']).isoformat(),rows=frame['live_count'])
    chain=hashlib.sha256(jobs._json(seed,4096).encode()).hexdigest()
    _save(connection,frame,state='FROZEN',root_version=current['version'],sampled_at=current['updated_at'],
        initial_chain=chain,chain=chain)
    connection.execute(update(control).where(control.c.id==1,control.c.active_job==frame['job_id']).values(active_job=None))
    return dict(phase='FROZEN',processed=1)


def _reference(connection,row,budget):
    budget.pay(size=8192)
    block=bodies._block(connection,row['job_id'],row['block_ordinal'])
    if (not block or row['row_index']>=len(block['accepted']) or block['accepted'][row['row_index']]!=row['object_id']):
        raise jobs.Unavailable('EXPORT_INVENTORY_BLOCK_REFERENCE')
    return dict(object_id=row['object_id'],object_key=row['object_key'],block_ordinal=row['block_ordinal'],
        row_index=row['row_index'],sha256=block['sha256'],tracking=row['tracking'],revision=row['revision'])


def _seal(connection,frame,budget,limit):
    budget.pay(size=limit*32768)
    query=select(*_bounded(members)).where(members.c.frame_number==frame['frame_number'],members.c.ready.is_(True))
    if frame['seal_key'] is not None:query=query.where(tuple_(members.c.object_key,members.c.object_id)>(frame['seal_key'],frame['seal_id']))
    page=list(connection.execute(query.order_by(members.c.object_key,members.c.object_id).limit(limit)).mappings())
    for raw in page:
        budget.pay(1);row=_member(raw);reference=_reference(connection,row,budget)
        chain=hashlib.sha256(bytes.fromhex(frame['chain'])+jobs._json(reference,32768).encode()).hexdigest()
        connection.execute(update(members).where(members.c.job_id==frame['job_id'],members.c.object_id==row['object_id'])
            .values(ordinal=frame['seal_count'],chain=chain))
        _save(connection,frame,seal_count=frame['seal_count']+1,chain=chain,seal_key=row['object_key'],seal_id=row['object_id'])
    if not page:budget.pay(1)
    if len(page)<limit:
        if frame['seal_count']!=frame['live_count']:raise jobs.Unavailable('EXPORT_INVENTORY_ROW_COUNT_MISMATCH')
        digest=hashlib.sha256(bytes.fromhex(frame['chain'])+b'EOF'+str(frame['live_count']).encode()).hexdigest()
        _save(connection,frame,state='SEALED',final_sha256=digest)
    return dict(phase=frame['state'],processed=max(1,len(page)))


@jobs._atomic
def advance(connection,current,lease,budget,*,limit=PAGE):
    if not jobs._int(limit,1,PAGE):raise ValueError('Bounded inventory page required')
    with originals.admitted_unit(connection,budget,0,extra_bytes=GUARD_BYTES):
        from app import console_read_models as rm
        if not rm._lock(connection):raise inputs.Deferred('EXPORT_ORIGINAL_ROOT_BUSY')
        _integrity(connection);frame=_frame(connection,lease.job_id)
        if frame is None:raise jobs.Unavailable('EXPORT_INVENTORY_FRAME_MISSING')
        if frame['state']=='SEALED':bodies._job(connection,lease);return dict(phase='SEALED',processed=0)
        if frame['state']=='FROZEN':
            _owned(connection,current,lease,capturing=False)
            count=min(limit,budget.entities-budget.used_entities)
            if count<1:raise inputs.Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
            return _seal(connection,frame,budget,count)
        frame=_owned(connection,current,lease)
        count=min(limit,budget.entities-budget.used_entities)
        if count<1:raise inputs.Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
        budget.pay(size=count*8192)
        if not frame['seed_done']:return _seed(connection,frame,budget,count)
        # Alternate pending phases by the smallest identity, with one bounded
        # native batch. A CAPTURED row never monopolizes the DIRTY input lane.
        page=list(connection.execute(_pending_query(lease.job_id,count)).mappings())
        if not page:return _freeze(connection,current,frame,budget)
        page=[_member(row) for row in page];state=page[0]['state'];page=[row for row in page if row['state']==state]
        if state=='DIRTY':return _capture(connection,frame,lease,page,budget)
        if state=='CAPTURED':return _validate(connection,current,frame,page,budget)
        originals.request_applied_refresh(connection,current,'objects',[row['object_id'] for row in page],budget)
        for row in page:_put(connection,frame,row,state='CAPTURED')
        return dict(phase='REPLAY',processed=len(page))


def point(connection,identity):
    _integrity(connection)
    frame=_frame(connection,identity)
    if frame is None or frame['state']!='SEALED':raise jobs.Unavailable('EXPORT_INVENTORY_POINT_UNAVAILABLE')
    return dict(protocol=VERSION,tenant_id=frame['tenant_id'],root_namespace=frame['root_namespace'],
        root_generation=frame['root_generation'],root_version=frame['root_version'],input_id=identity,
        input_sha256=frame['final_sha256'],kind='source-inventory',scope_id=frame['source_id'],
        sampled_at=jobs._time(frame['sampled_at']).isoformat(),rows=frame['live_count'])


def read_rows(connection,lease,budget,*,after=0,limit=PAGE):
    if not jobs._int(after) or not jobs._int(limit,1,PAGE):raise ValueError('Exact bounded inventory cursor required')
    with originals.admitted_unit(connection,budget,0,extra_bytes=GUARD_BYTES):
        _integrity(connection);bodies._job(connection,lease)
        frame=_frame(connection,lease.job_id)
        if frame is None or frame['state']!='SEALED' or after>frame['live_count']:
            raise jobs.Unavailable('EXPORT_INVENTORY_POINT_UNAVAILABLE')
        count=min(limit,budget.entities-budget.used_entities)
        if count<1:raise inputs.Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
        budget.pay(size=count*32768)
        rows=list(connection.execute(select(*_bounded(members)).where(members.c.job_id==lease.job_id,
            members.c.ordinal>=after).order_by(members.c.ordinal).limit(count)).mappings())
        result=[];cached_ordinal=None;records=None
        for raw in rows:
            needed=codec.BLOCK_BYTES+codec.WORK_BYTES if raw['block_ordinal']!=cached_ordinal else 0
            if result and budget.bytes-budget.used_bytes<needed:break
            row=_member(raw);budget.pay(1)
            if row['ordinal']!=after+len(result):raise jobs.Unavailable('EXPORT_INVENTORY_ROW_GAP')
            if row['block_ordinal']!=cached_ordinal:
                budget.pay(size=codec.BLOCK_BYTES)
                block=bodies._block(connection,lease.job_id,row['block_ordinal'],body=True)
                if block is None:raise jobs.Unavailable('EXPORT_INVENTORY_BLOCK_MISSING')
                records=codec.unpack(block['body'],block['sha256'],budget);cached_ordinal=row['block_ordinal']
            if row['row_index']>=len(records):raise jobs.Unavailable('EXPORT_INVENTORY_BLOCK_REFERENCE')
            record=records[row['row_index']];header=record['header'];value=header['values'];stamp=header['stamp']
            if ((value['id'],value['object_key'],value['source_id'],value['is_current_revision'],stamp['tracking'],stamp['revision'])
                    !=(row['object_id'],row['object_key'],frame['source_id'],True,row['tracking'],row['revision'])):
                raise jobs.Unavailable('EXPORT_INVENTORY_BLOCK_REFERENCE')
            result.append(record)
        if not result and after<frame['live_count']:raise jobs.Unavailable('EXPORT_INVENTORY_ROW_GAP')
        return dict(records=result,after=after+len(result),done=after+len(result)==frame['live_count'])


def _abort(connection,identity,code):
    connection.execute(update(frames).where(frames.c.job_id==identity,frames.c.protocol==VERSION,
        frames.c.state=='CAPTURING').values(state='ABORTED',error_code=code))
    connection.execute(update(control).where(control.c.id==1,control.c.active_job==identity).values(active_job=None))


@jobs._atomic
def retire(connection,identity,budget,*,limit=PAGE):
    """Input-only physical retirement. Never releases global quota/outputs.

    The owning lifecycle must fence downloads and all other input/output
    families before releasing the reservation. Unknown rows/blocks hold this
    unit; known earlier units need not be repeated after a crash.
    """
    if not jobs._hex(identity) or not jobs._int(limit,1,PAGE):raise ValueError('Exact bounded inventory retirement required')
    with originals.admitted_unit(connection,budget,0,extra_bytes=GUARD_BYTES):
        from app import console_read_models as rm
        if not rm._lock(connection):raise inputs.Deferred('EXPORT_ORIGINAL_ROOT_BUSY')
        _integrity(connection);configured=resources.state(connection)
        if not configured or not configured['enabled']:raise inputs.Deferred('EXPORT_RESOURCES_DISABLED')
        connection.execute(select(jobs.jobs.c.job_id).where(jobs.jobs.c.job_id==identity).with_for_update())
        job=jobs._get(connection,identity);allocation=resources.reservation(connection,identity)
        if (not job or job['protocol']!=jobs.VERSION or job['kind']!='source-inventory'
                or job['state'] not in {'CANCELLED','FAILED','EXPIRED'} or not allocation or allocation['state']!='RETIRING'
                or (allocation['tenant_id'],allocation['owner_id'])!=(job['tenant_id'],job['owner_id'])
                or configured['tenant_id']!=job['tenant_id']):
            raise jobs.Unavailable('EXPORT_INVENTORY_RETIREMENT_FENCE_REQUIRED')
        frame=_frame(connection,identity)
        if frame is None:
            if (connection.execute(select(members.c.object_id).where(members.c.job_id==identity).limit(1)).first()
                    or bodies._owner(connection,identity) is not None
                    or connection.execute(select(bodies.blocks.c.ordinal).where(bodies.blocks.c.job_id==identity).limit(1)).first()):
                raise jobs.Unavailable('EXPORT_INVENTORY_RETIREMENT_ORPHANS')
            return dict(processed=0,done=True)
        if (frame['tenant_id'],frame['source_id'],frame['input_limit'])!=(job['tenant_id'],job['scope_id'],allocation['input_bytes']):
            raise jobs.Unavailable('EXPORT_INVENTORY_OWNER_MISMATCH')
        if frame['state']!='RETIRING':
            _save(connection,frame,state='RETIRING')
            connection.execute(update(control).where(control.c.id==1,control.c.active_job==identity).values(active_job=None))
        count=min(limit,budget.entities-budget.used_entities)
        if count<1:raise inputs.Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
        budget.pay(size=count*32768)
        page=list(connection.execute(select(*_bounded(members)).where(members.c.job_id==identity)
            .order_by(members.c.object_id).limit(count)).mappings())
        for raw in page:
            budget.pay(1);row=_member(raw)
            if row['block_ordinal'] is not None:_reference(connection,row,budget)
            connection.execute(delete(members).where(members.c.job_id==identity,members.c.object_id==row['object_id']))
        spent=len(page)
        if connection.execute(select(members.c.object_id).where(members.c.job_id==identity).limit(1)).first():
            return dict(processed=spent,done=False)
        if bodies._owner(connection,identity) is not None:
            remaining=min(limit-spent,budget.entities-budget.used_entities)
            if remaining<1:return dict(processed=spent,done=False)
            result=bodies.retire(connection,identity,budget,limit=remaining)
            spent+=result['processed']
            if not result['done']:return dict(processed=spent,done=False)
        elif connection.execute(select(bodies.blocks.c.ordinal).where(bodies.blocks.c.job_id==identity).limit(1)).first():
            raise jobs.Unavailable('EXPORT_INVENTORY_RETIREMENT_ORPHANS')
        if min(limit-spent,budget.entities-budget.used_entities)<1:return dict(processed=spent,done=False)
        budget.pay(1)
        connection.execute(delete(frames).where(frames.c.job_id==identity))
        return dict(processed=spent+1,done=True)


def observe_root(connection,current,batch):
    """One active materialization; no original reads or new Root consumer."""
    from app import console_generation_context as context,console_read_models as rm
    from app import console_export_runtime as runtime
    if context.slot()!=1 or not busy(connection):return 0
    identity=connection.scalar(select(control.c.active_job).where(control.c.id==1));frame=_frame(connection,identity)
    if frame is None or frame['state']!='CAPTURING':raise jobs.Unavailable('EXPORT_INVENTORY_CAPTURE_INCOMPATIBLE')
    job=jobs._get(connection,identity);configured=resources.state(connection);allocation=resources.reservation(connection,identity)
    if ((frame['root_namespace'],frame['root_generation'])!=(current['tenant_id'],current['generation'])
            or frame['root_contract']!=rm.CONTRACT_VERSION
            or not job or job['state']!='PREPARING' or jobs._time(job['expires_at'])<=jobs.now()
            or (job['kind'],job['tenant_id'],job['scope_id'])!=('source-inventory',frame['tenant_id'],frame['source_id'])
            or not configured or not configured['enabled'] or configured['tenant_id']!=frame['tenant_id']
            or not allocation or allocation['state']!='LIVE'
            or (allocation['tenant_id'],allocation['owner_id'],allocation['input_bytes'])!=
                (frame['tenant_id'],job['owner_id'],frame['input_limit'])):
        _abort(connection,identity,'EXPORT_INVENTORY_CAPTURE_ENDED');return 0
    if ('sources',frame['source_id']) in batch['ledger'] and not batch['ledger'][('sources',frame['source_id'])]:
        _abort(connection,identity,'EXPORT_INVENTORY_SOURCE_MISSING');return 0
    changes={identity:payload for (kind,identity),payload in batch['ledger'].items() if kind=='objects'}
    if not changes:return 0
    paid=connection.info.get('console_projection_budget');used=runtime._bytes_used(connection)
    if not paid or paid[0] is not connection.get_transaction():raise jobs.Unavailable('EXPORT_ROOT_UNIT_REQUIRED')
    prior=connection.info.get('console_export_copy_work',(None,0))
    prior_work=prior[1] if prior[0] is connection.get_transaction() else 0
    available=inputs.MAX_UNIT_BYTES-used
    if available<=GUARD_BYTES:
        _abort(connection,identity,'EXPORT_INPUT_UNIT_EXHAUSTED');return 0
    budget=inputs.Budget(min(1000,1+len(changes)),available,paid[1])
    try:
        _observe(connection,current,frame,changes,budget)
    except (inputs.Deferred,jobs.Unavailable):
        _abort(connection,identity,'EXPORT_INVENTORY_CAPTURE_INTERRUPTED')
    finally:runtime._pay_bytes(connection,budget.used_bytes)
    connection.info['console_export_copy_work']=(connection.get_transaction(),prior_work+budget.used_entities)
    return budget.used_entities


@jobs._atomic
def _observe(connection,current,frame,changes,budget):
    with originals.admitted_unit(connection,budget,0,extra_bytes=GUARD_BYTES):
        originals._applied_root(connection,current);_integrity(connection);budget.pay(size=len(changes)*2048)
        columns=[column for column in _bounded(members) if column.name!='object_key']
        existing={row['object_id']:dict(row) for row in connection.execute(select(*columns).where(
            members.c.job_id==frame['job_id'],members.c.object_id.in_(changes))).mappings()}
        for identity,payload in changes.items():
            old=existing.get(identity)
            if old and (type(old['protocol']) is not int or old['protocol']!=VERSION
                    or old['frame_number']!=frame['frame_number'] or old['state'] not in {'DIRTY','CAPTURED','REPLAY','READY','ABSENT'}
                    or type(old['ready']) is not bool or old['ready']!=(old['state']=='READY')
                    or old['block_ordinal'] is not None and (not jobs._int(old['block_ordinal'])
                        or not jobs._int(old['row_index'],0,63) or not jobs._hex(old['tracking']) or not jobs._hex(old['revision']))):
                raise jobs.Unavailable('EXPORT_INVENTORY_MEMBER_INCOMPATIBLE')
            inside=bool(payload and payload.get('s')==frame['source_id'] and payload.get('c'))
            if not inside and old is None:continue
            budget.pay(1,4096)
            if not inside:_set_state(connection,frame,old,'ABSENT');continue
            stamp=payload.get(originals.APPLIED_KEY)
            if stamp is not None:
                stamp=originals.validate(stamp)
                if stamp['kind']!='objects' or stamp['identity_id']!=identity:
                    raise jobs.Unavailable('EXPORT_INVENTORY_STAMP_MISMATCH')
            same=bool(old and old['block_ordinal'] is not None and stamp and
                (old['tracking'],old['revision'])==(stamp['tracking'],stamp['revision']))
            if old is None:_put(connection,frame,None,object_id=identity,state='DIRTY')
            else:_set_state(connection,frame,old,'READY' if same else 'DIRTY')
