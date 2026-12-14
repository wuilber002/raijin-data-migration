"""Explicit, durable HeadObject-only discovery for an import draft.

The existing discovery executor owns cloud I/O. API requests only enqueue,
inspect or cancel. Inventory insertion and its temporary hold commit together;
neither a pipeline nor a restore/transfer task is created by this module.
"""
from datetime import timedelta, timezone
import hashlib
import json
import time
import uuid

from fastapi import HTTPException
from botocore.config import Config
from sqlalchemy import (BigInteger, Column, DateTime, ForeignKey, Index, Integer,
    MetaData, String, Table, delete, inspect, select, update)

MODE='IMPORT_MISSING_KEYS'
TTL=timedelta(minutes=30)
BATCH=5
REQUEST_CONFIG=Config(connect_timeout=5,read_timeout=20,retries={'total_max_attempts':2,'mode':'standard'})
metadata=MetaData()
drafts=Table('import_discovery_drafts',metadata,
    Column('id',String(36),primary_key=True),Column('source_id',BigInteger,nullable=False,index=True),
    Column('owner_id',BigInteger,nullable=False),Column('job_id',BigInteger,nullable=False,unique=True),
    Column('content_hash',String(64),nullable=False),Column('source_hash',String(64),nullable=False),
    Column('state',String(20),nullable=False),Column('total',Integer,nullable=False),
    Column('completed',Integer,nullable=False),Column('found',Integer,nullable=False),
    Column('created_at',DateTime(timezone=True),nullable=False),
    Column('expires_at',DateTime(timezone=True),nullable=False))
items=Table('import_discovery_items',metadata,
    Column('draft_id',ForeignKey(drafts.c.id),primary_key=True),Column('sequence',Integer,primary_key=True),
    Column('object_key',String(2048),nullable=False),Column('state',String(24),nullable=False),
    Column('code',String(80)),Column('object_id',BigInteger),
    Index('ix_import_discovery_pending','draft_id','state','sequence'))
holds=Table('import_discovery_holds',metadata,
    Column('object_id',BigInteger,primary_key=True),
    Column('draft_id',ForeignKey(drafts.c.id),nullable=False,index=True),
    Column('expires_at',DateTime(timezone=True),nullable=False))


def register_tables(target):
    for table in metadata.sorted_tables:
        if table.name not in target.tables:table.to_metadata(target)


def preflight_schema(connection,*,mandatory=False):
    """Catalog-only upgrade guard; never adopt/repair a receipted partial family."""
    inspector=inspect(connection)
    present=[inspector.has_table(table.name) for table in metadata.sorted_tables]
    if not any(present) and not mandatory:return False
    if not all(present):raise ValueError('Exact-key discovery schema is absent or partial')
    for table in metadata.sorted_tables:
        columns={column['name']:column for column in inspector.get_columns(table.name)}
        if (set(columns)!=set(table.c.keys()) or inspector.get_pk_constraint(table.name)['constrained_columns']
                !=[column.name for column in table.primary_key]):
            raise ValueError('Exact-key discovery schema is incompatible')
        for expected in table.c:
            column=columns[expected.name];actual=column['type'];kind=expected.type
            compatible=isinstance(actual,type(kind))
            if isinstance(kind,BigInteger) and connection.dialect.name=='sqlite':compatible=isinstance(actual,Integer)
            if type(kind) is Integer:compatible=isinstance(actual,Integer) and not isinstance(actual,BigInteger)
            if isinstance(kind,String):compatible=compatible and actual.length==kind.length
            if isinstance(kind,DateTime) and connection.dialect.name=='postgresql':compatible=compatible and actual.timezone
            if column['nullable']!=expected.nullable or not compatible:
                raise ValueError('Exact-key discovery field type/nullability is incompatible')
        indices={index['name']:index for index in inspector.get_indexes(table.name)}
        for index in table.indexes:
            existing=indices.get(index.name)
            if (not existing or existing['column_names']!=[column.name for column in index.columns]
                    or bool(existing.get('unique'))!=bool(index.unique)):
                raise ValueError('Exact-key discovery index is incompatible')
            options=existing.get('dialect_options',{})
            if (any(options.get(key) is not None for key in ('postgresql_where','sqlite_where'))
                    or options.get('postgresql_using') not in (None,'btree')):
                raise ValueError('Exact-key discovery index policy is incompatible')
        expected_fks={(tuple(column.name for column in constraint.columns),constraint.referred_table.name,
            tuple(element.column.name for element in constraint.elements)) for constraint in table.foreign_key_constraints}
        actual_fks={(tuple(foreign['constrained_columns']),foreign['referred_table'],tuple(foreign['referred_columns']))
            for foreign in inspector.get_foreign_keys(table.name)}
        if expected_fks!=actual_fks:raise ValueError('Exact-key discovery ownership constraint is incompatible')
    if not any(unique['column_names']==['job_id'] for unique in inspector.get_unique_constraints(drafts.name)):
        raise ValueError('Exact-key discovery idempotency constraint is absent')
    return True


def install_schema(connection):
    if preflight_schema(connection):return
    metadata.create_all(connection)
    preflight_schema(connection,mandatory=True)


def stamp(value):
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def digest(value):
    return hashlib.sha256(json.dumps(value,ensure_ascii=False,separators=(',',':'),sort_keys=True).encode()).hexdigest()


def source_hash(source):
    from app import main as m
    return digest([source.s3_bucket,source.aws_region,m.source_prefix_values(source),source.destination_bucket,
        source.destination_prefix,source.aws_connection_id,source.aws_connection_region_id,
        source.aws_endpoint_snapshot_json,source.discovery_generation,bool(source.archived_at)])


def owner(request):
    principal=getattr(request.state,'console_principal',None) if request else None
    return int(principal['id']) if principal else 0  # Also supports explicitly disabled web auth.


def get(session,source_id,identity,*,actor=None,lock=False):
    query=select(drafts).where(drafts.c.id==identity,drafts.c.source_id==source_id)
    if lock:query=query.with_for_update()
    row=session.execute(query).mappings().first()
    if row is None or actor is not None and row['owner_id']!=actor:
        raise HTTPException(404,'Import discovery draft not found')
    return row


def blocked(model,at,own=None):
    condition=[holds.c.object_id==model.id,holds.c.expires_at>at]
    if own:condition.append(holds.c.draft_id!=own)
    return select(holds.c.object_id).where(*condition).exists()


def validate(session,source,payload,*,actor=None):
    from app import main as m
    identity=payload.discovery_draft_id
    if not identity:return None
    row=get(session,source.id,identity,actor=actor)
    keys,_=m.parse_prioritized_wave_import(payload.content,source.s3_bucket)
    if (row['state']!='COMPLETED' or stamp(row['expires_at'])<=m.utcnow()
            or row['content_hash']!=digest(keys) or row['source_hash']!=source_hash(source)):
        raise HTTPException(409,'Discovery draft expired, unfinished or changed; refresh the import and discover again')
    return row


def start(session,source_id,payload,actor,request_id):
    from app import main as m
    source=m.wave_configurations.lock_source(session,source_id,nowait=True)
    m.active_source_or_409(session,source_id);m.require_non_overlapping_source_scope(session,source)
    session.expire(source,['aws_connection','aws_connection_region'])
    m.require_source_region_alignment(source)
    from app import maintenance
    if maintenance.locked_control(session.connection(), shared=True)['active']:
        raise HTTPException(409,'Discovery is unavailable during maintenance')
    if m.aws_auth_blocker.is_blocked(session,source):
        raise HTTPException(409,'Correct and unlock the source AWS authentication before discovery')
    keys,_=m.parse_prioritized_wave_import(payload.content,source.s3_bucket)
    if any(len(key)>2048 or '\x00' in key or not m.source_key_in_scope(source,key) for key in keys):
        raise HTTPException(422,'Every import key must belong to the selected source prefixes and fit the inventory key limit')
    identity=str(uuid.UUID(request_id))
    old=session.execute(select(drafts).where(drafts.c.id==identity)).mappings().first()
    if old:
        if old['source_id']!=source_id or old['owner_id']!=actor or old['content_hash']!=digest(keys):
            raise HTTPException(409,'Discovery request identity already belongs to another import')
        return describe(session,source_id,identity,actor)
    if session.scalar(select(m.DiscoveryJob.id).where(m.DiscoveryJob.source_id==source_id,
            m.DiscoveryJob.state.in_(['READY','RUNNING'])).limit(1)):
        raise HTTPException(409,'A discovery job is already queued or running for this source')
    _selected,missing,_unavailable,_filtered=m.prioritized_wave_import_selection(session,source_id,keys)
    if not missing:raise HTTPException(409,'No missing objects remain; refresh the import preview')
    now=m.utcnow()
    job=m.DiscoveryJob(source_id=source_id,mode=MODE,checkpoint_target_objects=len(missing))
    session.add(job);session.flush()
    session.execute(drafts.insert().values(id=identity,source_id=source_id,owner_id=actor,job_id=job.id,
        content_hash=digest(keys),source_hash=source_hash(source),state='QUEUED',total=len(missing),
        completed=0,found=0,created_at=now,expires_at=now+TTL))
    for start in range(0,len(missing),500):
        session.execute(items.insert(),[dict(draft_id=identity,sequence=i+1,object_key=key,state='PENDING')
            for i,key in enumerate(missing[start:start+500],start=start)])
    m.record_event(session,'IMPORT_DISCOVERY_QUEUED',f'Exact-key discovery queued for {len(missing)} missing import object(s); no listing or transfer',source_id=source_id)
    session.commit()
    return describe(session,source_id,identity,actor)


def describe(session,source_id,identity,actor,after=0):
    from app import main as m
    row=get(session,source_id,identity,actor=actor)
    job=session.get(m.DiscoveryJob,row['job_id'])
    state='EXPIRED' if stamp(row['expires_at'])<=m.utcnow() and row['state'] not in ('CANCELLED','CONSUMED') else row['state']
    page=list(session.execute(select(items).where(items.c.draft_id==identity,items.c.sequence>after)
        .order_by(items.c.sequence).limit(101)).mappings())
    return dict(draft_id=identity,state=state,total=row['total'],completed=row['completed'],found=row['found'],
        expires_at=row['expires_at'],job_state=job.state,items=[dict(item) for item in page[:100]],
        next_after=page[99]['sequence'] if len(page)>100 else None)


def release(session,identity,state):
    session.execute(delete(holds).where(holds.c.draft_id==identity))
    session.execute(update(drafts).where(drafts.c.id==identity).values(state=state))


def cancel(session,source_id,identity,actor):
    from app import main as m
    m.wave_configurations.lock_source(session,source_id)
    row=get(session,source_id,identity,actor=actor,lock=True)
    if row['state']=='CONSUMED':raise HTTPException(409,'The import was already saved; cancellation cannot undo a pipeline')
    job=session.get(m.DiscoveryJob,row['job_id'])
    if job.state in ('READY','RUNNING'):
        job.state='CANCELLED';job.completed_at=m.utcnow();job.lease_expires_at=None
    release(session,identity,'CANCELLED');session.commit()
    return dict(cancelled=True)


def retry(session,source_id,identity,actor):
    """Explicit retry keeps earlier successes protected; never releases/reimports them."""
    from app import main as m
    source=m.wave_configurations.lock_source(session,source_id)
    m.active_source_or_409(session,source_id)
    session.expire(source,['aws_connection','aws_connection_region'])
    m.require_source_region_alignment(source)
    row=get(session,source_id,identity,actor=actor,lock=True)
    if row['state'] not in ('COMPLETED','FAILED') or stamp(row['expires_at'])<=m.utcnow() or row['source_hash']!=source_hash(source):
        raise HTTPException(409,'This draft cannot be retried; cancel and revalidate the import')
    if m.aws_auth_blocker.is_blocked(session,source):
        raise HTTPException(409,'Correct and unlock AWS authentication before retrying')
    job=session.get(m.DiscoveryJob,row['job_id'])
    if session.scalar(select(m.DiscoveryJob.id).where(m.DiscoveryJob.source_id==source_id,
            m.DiscoveryJob.id!=job.id,m.DiscoveryJob.state.in_(('READY','RUNNING'))).limit(1)):
        raise HTTPException(409,'Another discovery is already active for this source')
    changed=session.execute(update(items).where(items.c.draft_id==identity,
        items.c.state.in_(('NOT_FOUND','ACCESS_DENIED','TEMPORARY_FAILURE'))).values(state='PENDING',code=None)).rowcount
    if not changed and row['completed']==row['total']:
        raise HTTPException(409,'No failed key can be retried in this draft')
    session.execute(update(drafts).where(drafts.c.id==identity).values(state='QUEUED',completed=drafts.c.completed-changed))
    job.state='READY';job.available_at=m.utcnow();job.completed_at=None;job.lease_expires_at=None;job.worker_id=None;job.error=None
    job.checkpoint_objects_observed=row['completed']-changed
    m.record_event(session,'IMPORT_DISCOVERY_RETRY',f'Operator requested exact-key discovery retry; successful keys remain protected',source_id=source_id)
    session.commit()
    return describe(session,source_id,identity,actor)


def cache_insert(source,obj):
    """Delta only. Never scan a multi-million-row source for a few additions."""
    if source.discovery_inventory_objects is not None:source.discovery_inventory_objects+=1
    if source.discovery_size_bytes is not None:source.discovery_size_bytes+=obj.size_bytes
    if source.discovery_storage_classes_json is not None:
        classes=json.loads(source.discovery_storage_classes_json)
        entry=next((row for row in classes if row['storage_class']==obj.storage_class),None)
        if entry is None:
            entry=dict(storage_class=obj.storage_class,objects=0,bytes=0);classes.append(entry)
        entry['objects']+=1;entry['bytes']+=obj.size_bytes
        source.discovery_storage_classes_json=json.dumps(classes,sort_keys=True)


def classify(error):
    response=getattr(error,'response',{}) or {}
    status=(response.get('ResponseMetadata') or {}).get('HTTPStatusCode')
    code=str((response.get('Error') or {}).get('Code') or type(error).__name__)
    # Provider messages can contain URLs, credentials or request payloads.
    allowed={'404','NoSuchKey','NotFound','403','AccessDenied','InvalidAccessKeyId','InvalidClientTokenId',
        'ExpiredToken','SignatureDoesNotMatch','SlowDown','Throttling','ServiceUnavailable','InternalError'}
    safe=code if code in allowed else ('HTTP_'+str(status) if isinstance(status,int) else 'SDK_ERROR')
    if status==404 or code in ('404','NoSuchKey','NotFound'):return 'NOT_FOUND',safe
    if status==403 or code in ('403','AccessDenied'):return 'ACCESS_DENIED',safe
    return 'TEMPORARY_FAILURE',safe


def execute(session,source,settings,job):
    """One short durable batch on the existing executor, resumable per key."""
    from app import main as m, real_worker as worker
    draft=session.execute(select(drafts).where(drafts.c.job_id==job.id)).mappings().one()
    identity=draft['id'];source_id=source.id;job_id=job.id
    next_request=0.0;s3=None
    for _ in range(BATCH):
        if worker.worker_shutdown_requested():raise worker.GracefulWorkerShutdown('Exact-key discovery checkpoint')
        # Never keep a source/draft row lock across credential or S3 network I/O.
        source=m.wave_configurations.lock_source(session,source_id)
        draft=get(session,source_id,identity,lock=True)
        job=session.get(m.DiscoveryJob,job_id,populate_existing=True)
        if draft['state'] in ('CANCELLED','CONSUMED','EXPIRED') or stamp(draft['expires_at'])<=m.utcnow():
            release(session,identity,'EXPIRED' if draft['state'] not in ('CANCELLED','CONSUMED') else draft['state'])
            job=session.get(m.DiscoveryJob,job_id);job.state='CANCELLED';job.lease_expires_at=None
            job.completed_at=m.utcnow();session.commit();return
        if job.state!='RUNNING' or job.worker_id!=worker.WORKER_ID:
            session.rollback();return
        worker.ensure_discovery_job_active(session,job,lock=True)
        # A job may be running across multiple HeadObject requests. The
        # profile or observed region can change after it was admitted; never
        # reuse the cached SDK client to start another request in that case.
        session.refresh(source)
        session.expire(source, ['aws_connection', 'aws_connection_region'])
        # Expiring a relationship alone can reuse a stale related instance
        # already present in the session identity map.
        for related in (source.aws_connection, source.aws_connection_region):
            if related is not None:
                session.refresh(related)
        if not m.source_region_alignment(source)['ready']:
            message='Discovery aguardando alinhamento regional da source.'
            first_hold=job.error!=message
            job.state=m.TaskState.READY;job.worker_id=None;job.lease_expires_at=None
            job.available_at=m.utcnow()+timedelta(minutes=5);job.attempts=max(0,int(job.attempts or 0)-1)
            job.error=message
            if first_hold:
                m.record_event(session,'IMPORT_DISCOVERY_REGION_HELD',message,source_id=source_id)
            session.commit();return
        if job.error=='Discovery aguardando alinhamento regional da source.':
            job.error=None
        if source_hash(source)!=draft['source_hash'] or source.archived_at is not None:
            release(session,identity,'FAILED');job.state='FAILED';job.error='Source changed during exact-key discovery'
            job.lease_expires_at=None;job.completed_at=m.utcnow();session.commit();return
        item=session.execute(select(items).where(items.c.draft_id==identity,items.c.state=='PENDING')
            .order_by(items.c.sequence).limit(1)).mappings().first()
        if item is None:
            session.execute(update(drafts).where(drafts.c.id==identity).values(state='COMPLETED'))
            job.state='SUCCEEDED';job.lease_expires_at=None;job.completed_at=m.utcnow()
            m.record_event(session,'IMPORT_DISCOVERY_COMPLETED',f"Exact-key discovery completed: {draft['found']}/{draft['total']} found; awaiting explicit import confirmation",source_id=source_id)
            session.commit();return
        sequence,key=item['sequence'],item['object_key']
        session.execute(update(drafts).where(drafts.c.id==identity).values(state='RUNNING'))
        session.commit()
        failure=None
        try:
            if s3 is None:s3,_,_=worker.aws_clients(settings,source.aws_region,source,_request_config=REQUEST_CONFIG)
            bucket=source.s3_bucket
            interval=1/max(1,int(getattr(source.aws_connection,'discovery_requests_per_second',10) or 10))
            session.rollback()
            delay=next_request-time.monotonic()
            if delay>0:time.sleep(delay)
            try:response=s3.head_object(Bucket=bucket,Key=key)
            finally:next_request=time.monotonic()+interval
            if (type(response.get('ContentLength')) is not int or response['ContentLength']<0
                    or response.get('LastModified') is None):
                raise ValueError('HeadObject missing inventory metadata')
            result,code='FOUND',None
        except Exception as error:
            failure=error
            session.rollback()
            result,code=classify(error);response=None
        # Cancel/expiry/maintenance can arrive during HeadObject: recheck before
        # inserting, and atomically publish the object AND its exclusive hold.
        source=m.wave_configurations.lock_source(session,source_id)
        draft=get(session,source_id,identity,lock=True)
        job=session.get(m.DiscoveryJob,job_id,populate_existing=True)
        if draft['state']=='CANCELLED' or job.state!='RUNNING' or job.worker_id!=worker.WORKER_ID:session.rollback();return
        if stamp(draft['expires_at'])<=m.utcnow():
            release(session,identity,'EXPIRED');job.state='CANCELLED';job.lease_expires_at=None
            job.completed_at=m.utcnow();session.commit();return
        worker.ensure_discovery_job_active(session,job,lock=True)
        if source_hash(source)!=draft['source_hash']:
            release(session,identity,'FAILED');job.state='FAILED';job.error='Source changed during HeadObject'
            job.lease_expires_at=None;job.completed_at=m.utcnow();session.commit();return
        fatal=bool(failure is not None and (worker.aws_auth_blocker.record_failure(session,source,failure)
            or isinstance(failure,worker.aws_auth_blocker.AwsAuthBlocked)))
        obj=None
        if response is not None:
            obj=session.scalar(select(m.ObjectRecord).where(m.ObjectRecord.source_id==source_id,
                m.ObjectRecord.object_key==key,m.ObjectRecord.is_current_revision.is_(True)).with_for_update())
            if obj is None:
                obj=m.ObjectRecord(source_id=source_id,object_key=key,destination_object_key=m.resolve_destination_object_key(source,key),
                    size_bytes=response['ContentLength'],etag=str(response.get('ETag','')).strip('"') or None,
                    storage_class=response.get('StorageClass') or 'STANDARD',archive_status=response.get('ArchiveStatus'),
                    version_id=response.get('VersionId'),last_modified=response['LastModified'],state=m.ObjectState.DISCOVERED)
                from app import discovery_statistics
                discovery_statistics.invalidate(session, source.id)
                session.add(obj);session.flush();cache_insert(source,obj);job.objects_new+=1
            else:result='ALREADY_KNOWN'
            assigned=session.scalar(select(m.ImportPipelineItem.id).join(m.DynamicPipelineRun).where(
                m.ImportPipelineItem.object_id==obj.id,m.ImportPipelineItem.wave_id.is_(None),
                m.DynamicPipelineRun.status.not_in(m.wave_configurations.TERMINAL)).limit(1))
            if obj.state==m.ObjectState.DISCOVERED and obj.wave_id is None and assigned is None:
                existing=session.execute(select(holds).where(holds.c.object_id==obj.id)).mappings().first()
                if existing and stamp(existing['expires_at'])>m.utcnow() and existing['draft_id']!=identity:
                    result='UNAVAILABLE'
                else:
                    session.execute(delete(holds).where(holds.c.object_id==obj.id))
                    session.execute(holds.insert().values(object_id=obj.id,draft_id=identity,expires_at=draft['expires_at']))
            else:result='UNAVAILABLE'
        session.execute(update(items).where(items.c.draft_id==identity,items.c.sequence==sequence)
            .values(state=result,code=code,object_id=obj.id if obj else None))
        session.execute(update(drafts).where(drafts.c.id==identity).values(completed=drafts.c.completed+1,
            found=drafts.c.found+int(result in ('FOUND','ALREADY_KNOWN'))))
        job.checkpoint_objects_observed+=1;job.checkpoint_recorded_at=m.utcnow()
        job.lease_expires_at=m.utcnow()+timedelta(seconds=max(settings.task_lease_seconds,300))
        if fatal:
            session.execute(update(drafts).where(drafts.c.id==identity).values(state='FAILED'))
            job.state='FAILED';job.error='AWS authentication requires correction and administrative unlock'
            job.lease_expires_at=None;job.completed_at=m.utcnow()
        session.commit()
        if fatal:return
    m.wave_configurations.lock_source(session,source_id)
    job=session.get(m.DiscoveryJob,job_id,populate_existing=True)
    if job.state!='RUNNING' or job.worker_id!=worker.WORKER_ID:session.rollback();return
    job.state='READY';job.worker_id=None;job.lease_expires_at=None
    job.available_at=m.utcnow()+timedelta(seconds=1);session.commit()


def run(session,source,settings,job):
    from app import main as m,real_worker as worker
    identity=job.id
    try:
        if source is None:raise ValueError('Source no longer exists')
        execute(session,source,settings,job)
    except (worker.DiscoveryMaintenancePause,worker.DiscoveryJobCancelled):
        session.rollback()
    except worker.GracefulWorkerShutdown:
        session.rollback()
        if source is not None:m.wave_configurations.lock_source(session,source.id)
        current=session.get(m.DiscoveryJob,identity,populate_existing=True)
        if current and current.state=='RUNNING' and current.worker_id==worker.WORKER_ID:
            current.state='READY';current.worker_id=None;current.lease_expires_at=None
            session.commit()
        raise
    except Exception:
        session.rollback()
        if source is not None:m.wave_configurations.lock_source(session,source.id)
        current=session.get(m.DiscoveryJob,identity,populate_existing=True)
        if current and current.state=='RUNNING' and current.worker_id==worker.WORKER_ID:
            current.state='FAILED';current.error='Exact-key discovery failed; review the import and retry explicitly'
            current.lease_expires_at=None;current.completed_at=m.utcnow()
            session.execute(update(drafts).where(drafts.c.job_id==identity).values(state='FAILED'))
            session.commit()
