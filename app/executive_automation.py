"""Durable cron/metadata and conditional PAR publication in the existing lane."""
from contextlib import contextmanager
from datetime import timedelta
import base64
import hashlib
import threading
import time
import uuid

from sqlalchemy import select, text, or_, func
from sqlalchemy.exc import DBAPIError

from app import executive_exports as exports, executive_automation_store as store
from app import console_read_models as producer, executive_par as par, maintenance
from app.executive_cron import Schedule

UPLOAD_LOCK = 818001700
UPLOAD_COMPONENT = 'executive-csv-publication'
_sqlite_lock = threading.Lock()
PROBE = b'RAIJIN_EXECUTIVE_PAR_TEST\r\nread-write-and-overwrite-required\r\n'


def _update(connection, row, **values):
    connection.execute(store.work.update().where(store.work.c.project_id==row['project_id'],
        store.work.c.sequence==row['sequence']).values(updated_at=exports.now(),**values))


def _fail(connection, row, code):
    store._release_export(connection,row)
    _update(connection,row,state='FAILED',error_code=code,export_job_id=None,
        generation_state='FAILED' if row['generation_state']=='WAITING' else row['generation_state'])


def _generation(connection, row):
    at=exports.now()
    if exports.utc(row['deadline_at'])<=at:
        _fail(connection,row,'EXECUTIVE_PREPARATION_TIMEOUT'); return
    if not row['export_job_id']:
        current=producer.state(connection)
        if current['state']=='SUSPENDED':
            _update(connection,row,error_code='EXECUTIVE_SNAPSHOT_NOT_AVAILABLE',available_at=at+timedelta(seconds=30))
            return
        try:
            job=exports.enqueue(connection,row['project_id'],0,uuid.uuid4().hex)
        except exports.Unavailable as error:
            _update(connection,row,error_code=str(error),available_at=at+timedelta(seconds=30))
            return
        _update(connection,row,export_job_id=job['id'],error_code=None,available_at=at+timedelta(seconds=2))
        return
    job=connection.execute(select(exports.jobs).where(exports.jobs.c.id==row['export_job_id'],
        exports.jobs.c.owner_id==0)).mappings().first()
    if job is None:
        _update(connection,row,export_job_id=None,available_at=at+timedelta(seconds=2)); return
    if job['state']=='READY':
        store._release_export(connection,row)
        _update(connection,row,state='PENDING',generation_state='READY',artifact_id=job['artifact_id'],
            export_job_id=None,available_at=at,error_code=None)
    elif job['state'] in exports.ACTIVE:
        # Share the manual producer's project-local readiness and preserve the
        # internal receipt while preparation advances. The durable work's 24h
        # deadline bounds this cycle; a 15min cutoff would abort large sources.
        _update(connection,row,error_code=job['error_code'],available_at=at+timedelta(seconds=5))
    else:
        _fail(connection,row,job['error_code'] or 'EXECUTIVE_GENERATION_FAILED')


def _metadata_turn(connection):
    cfg=store.current(connection,locked=True); at=exports.now(); paid=0
    # Only absence of the admitted operation AND a free publisher lock proves
    # that the local IO unit ended. Age/heartbeat alone never reclaim a sender.
    orphan=connection.execute(select(store.work).outerjoin(maintenance.operations,
        maintenance.operations.c.id==store.work.c.operation_id).where(
        store.work.c.state=='UPLOADING',maintenance.operations.c.id.is_(None))
        .order_by(store.work.c.project_id).limit(1)).mappings().first()
    if orphan:
        if connection.dialect.name=='postgresql':
            available=bool(connection.scalar(text('SELECT pg_try_advisory_xact_lock(:key)'),{'key':UPLOAD_LOCK}))
        else:
            available=_sqlite_lock.acquire(blocking=False)
        try:
            if available:
                _update(connection,orphan,state='PENDING',operation_id=None,process_id=None,
                    available_at=at,error_code='PAR_RECONCILE_REQUIRED'); paid+=1
        finally:
            if available and connection.dialect.name!='postgresql':
                _sqlite_lock.release()
    # Coalesce ALL missed slots into one present cycle. Runtime floor also
    # protects unusual DST folds and edits/reboots from sub15-minute bursts.
    if (cfg['enabled'] and cfg['par_encrypted'] and cfg['next_due_at'] is not None
            and exports.utc(cfg['next_due_at'])<=at
            and (cfg['last_scheduled_at'] is None or at-exports.utc(cfg['last_scheduled_at'])>=timedelta(minutes=15))):
        store.start_cycle(connection,owner=0,request_key=uuid.uuid4().hex,cause='CRON')
        connection.execute(store.config.update().where(store.config.c.id==1).values(
            last_scheduled_at=at,next_due_at=Schedule(cfg['cron'],cfg['timezone']).next(at)))
        paid+=1
    elif (cfg['enabled'] and cfg['par_encrypted'] and cfg['next_due_at'] is not None
            and exports.utc(cfg['next_due_at'])<=at and cfg['last_scheduled_at'] is not None):
        floor=exports.utc(cfg['last_scheduled_at'])+timedelta(minutes=15)
        connection.execute(store.config.update().where(store.config.c.id==1).values(
            next_due_at=Schedule(cfg['cron'],cfg['timezone']).next(floor-timedelta(microseconds=1))))
        paid+=1
    stale=connection.execute(select(store.work).where(store.work.c.state.in_(('WAITING','PENDING')),
        store.work.c.config_revision!=cfg['revision']).order_by(store.work.c.project_id).limit(1)).mappings().first()
    if stale:
        store._release_export(connection,stale)
        _update(connection,stale,state='SUPERSEDED',export_job_id=None,error_code='AUTOMATION_CONFIG_CHANGED'); paid+=1
    cycle=connection.execute(select(store.cycles).where(store.cycles.c.state=='ENUMERATING')
        .order_by(store.cycles.c.created_at).limit(1)).mappings().first()
    if cycle:
        if cycle['config_revision']!=cfg['revision'] or not cfg['par_encrypted']:
            connection.execute(store.cycles.update().where(store.cycles.c.id==cycle['id']).values(
                state='SUPERSEDED',updated_at=at))
        else:
            predicate='' if cfg['include_archived'] else ' AND archived_at IS NULL'
            rows=list(connection.execute(text('SELECT id,name FROM migration_projects WHERE id>:cursor'+predicate+
                ' ORDER BY id LIMIT 16'),{'cursor':cycle['project_cursor']}).mappings())
            cursor=cycle['project_cursor']; count=0; state='ENUMERATING'; deadline=time.monotonic()+1
            for project in rows:
                if count and time.monotonic()>=deadline:
                    break
                try:
                    store.queue_project(connection,project['id'],project['name'],cycle['id'])
                except store.Unavailable:
                    state='LIMIT_REACHED'; break
                cursor=project['id']; count+=1
            if count==len(rows) and len(rows)<16:
                state='DISPATCHED'
            connection.execute(store.cycles.update().where(store.cycles.c.id==cycle['id']).values(
                project_cursor=cursor,enumerated=cycle['enumerated']+count,state=state,updated_at=at))
        paid+=1
    row=connection.execute(select(store.work).where(store.work.c.state=='WAITING',store.work.c.available_at<=at,
        store.work.c.config_revision==cfg['revision']).order_by(store.work.c.available_at,store.work.c.project_id)
        .limit(1)).mappings().first()
    if row:
        _generation(connection,row); paid+=1
    return bool(paid)


def advance(engine):
    with exports.transaction(engine,readonly=True) as c:
        cfg=store.current(c)
        scheduled=bool(cfg['enabled'] and cfg['par_encrypted'] and cfg['next_due_at']
            and exports.utc(cfg['next_due_at'])<=exports.now())
        queued=c.execute(select(store.cycles.c.id).where(store.cycles.c.state=='ENUMERATING').limit(1)).first()
        waiting=c.execute(select(store.work.c.project_id).where(or_(
            (store.work.c.state=='WAITING') & (store.work.c.available_at<=exports.now()),
            store.work.c.state.in_(('WAITING','PENDING')) & (store.work.c.config_revision!=cfg['revision']))).limit(1)).first()
        orphan=c.execute(select(store.work.c.project_id).outerjoin(maintenance.operations,
            maintenance.operations.c.id==store.work.c.operation_id).where(
            store.work.c.state=='UPLOADING',maintenance.operations.c.id.is_(None)).limit(1)).first()
        if not (scheduled or queued or waiting or orphan):
            return False
    token=maintenance.admit(engine,'console-consolidator')
    if token is None:
        return False
    try:
        with exports.transaction(engine) as c:
            return _metadata_turn(c)
    except DBAPIError:
        return False
    finally:
        maintenance.finish(engine,token,'console-consolidator')


@contextmanager
def publication_lock(engine):
    """Session advisory lock, not a transaction/row held through network IO.

    A random session nonce prevents a disconnected/reconnected publisher from
    issuing PUT with a lock it no longer owns. Conditional ETags fence even a
    remotely ambiguous request from a previous dead process.
    """
    if engine.dialect.name!='postgresql':
        held=_sqlite_lock.acquire(blocking=False)
        try:
            yield (lambda:True) if held else None
        finally:
            if held: _sqlite_lock.release()
        return
    c=engine.connect().execution_options(isolation_level='AUTOCOMMIT')
    held=False
    try:
        held=bool(c.scalar(text('SELECT pg_try_advisory_lock(:key)'),{'key':UPLOAD_LOCK}))
        if not held:
            yield None; return
        nonce=uuid.uuid4().hex
        c.execute(text("SELECT set_config('raijin.executive_upload_nonce',:value,false)"),{'value':nonce})
        def still_held():
            return c.scalar(text("SELECT current_setting('raijin.executive_upload_nonce',true)"))==nonce
        yield still_held
    finally:
        if held:
            try:
                if not c.scalar(text('SELECT pg_advisory_unlock(:key)'),{'key':UPLOAD_LOCK}):
                    c.invalidate()
            except DBAPIError:
                c.invalidate()
        c.close()


def _claim(engine, token):
    with exports.transaction(engine,coherent=True) as c:
        cfg=store.current(c,locked=True)
        row=c.execute(select(store.work).where(store.work.c.state=='PENDING',store.work.c.available_at<=exports.now(),
            store.work.c.config_revision==cfg['revision']).order_by(store.work.c.available_at,store.work.c.project_id)
            .limit(1)).mappings().first()
        if row is None or not cfg['par_encrypted']:
            return None
        row=dict(row)
        if exports.utc(row['deadline_at'])<=exports.now():
            _fail(c,row,'AUTOMATION_PUBLICATION_TIMEOUT'); return None
        target=c.execute(select(store.targets).where(store.targets.c.project_id==row['project_id'])).mappings().one()
        if row['project_id']==0:
            body=PROBE+row['generation_state'].encode()+b'\r\n'; data_as_of=exports.now().isoformat()
        else:
            artifact=c.execute(select(exports.artifacts.c.sha256,exports.artifacts.c.size_bytes,
                exports.artifacts.c.computed_at,func.substr(exports.artifacts.c.body,1,exports.MAX_BODY+1).label('body')).where(
                exports.artifacts.c.id==row['artifact_id'],exports.artifacts.c.project_id==row['project_id'])).mappings().first()
            if artifact is None:
                _update(c,row,state='WAITING',generation_state='WAITING',artifact_id=None,available_at=exports.now()); return None
            body=bytes(artifact['body']); data_as_of=artifact['computed_at']
            if len(body)>exports.MAX_BODY or len(body)!=artifact['size_bytes'] or hashlib.sha256(body).hexdigest()!=artifact['sha256']:
                _fail(c,row,'EXECUTIVE_EXPORT_ARTIFACT_INVALID'); return None
        # After an ambiguous third PUT, recovery gets one HEAD-only check,
        # never an unauthorised fourth PUT.
        row.update(operation_id=token,process_id=maintenance.PROCESS_ID,
            reconcile_only=row['attempts']>=3,attempts=min(3,row['attempts']+1))
        _update(c,row,state='UPLOADING',operation_id=token,process_id=maintenance.PROCESS_ID,
            attempts=row['attempts'],error_code=None)
        return dict(row=row,config=cfg,target=dict(target),body=body,data_as_of=data_as_of,
            sha256=hashlib.sha256(body).hexdigest())


def _fence(engine, claim):
    row=claim['row']
    with exports.transaction(engine,readonly=True,coherent=True) as c:
        cfg=store.current(c)
        current=c.execute(select(store.work).where(store.work.c.project_id==row['project_id'])).mappings().one()
        if cfg['revision']!=row['config_revision'] or not cfg['par_encrypted']:
            return 'AUTOMATION_CONFIG_CHANGED'
        if (current['sequence']!=row['sequence'] or current['operation_id']!=row['operation_id']
                or current['state']!='UPLOADING'):
            return 'AUTOMATION_FENCE_CHANGED'
        if c.scalar(select(maintenance.control.c.active).where(maintenance.control.c.id==1)) is not False:
            return 'MAINTENANCE_ACTIVE'
        if row['project_id']:
            latest=c.scalar(select(exports.artifacts.c.id).where(exports.artifacts.c.project_id==row['project_id'])
                .order_by(exports.artifacts.c.created_at.desc(),exports.artifacts.c.id.desc()).limit(1))
            if latest!=row['artifact_id']:
                return 'EXECUTIVE_ARTIFACT_CHANGED'
    return None


def _send(engine, claim, request, cipher, held, *, fence=None):
    row,cfg=claim['row'],claim['config']
    if fence is None:
        from app import executive_report_store as reports
        key=reports.target_key(cipher.decrypt(cfg['par_encrypted']),cfg['prefix'],claim['target']['filename'])
        with exports.transaction(engine,readonly=True) as c:
            if c.execute(select(reports.configs.c.id).where(reports.configs.c.target_key==key).limit(1)).first():
                return {'status':0,'code':'PAR_TARGET_CONFLICT'}
    url=par.object_url(cipher.decrypt(cfg['par_encrypted']),cfg['prefix'],claim['target']['filename'])
    head=request('HEAD',url,timeout=6)
    if head['status'] not in (200,404):
        return dict(head,code=head.get('code') or 'PAR_HTTP_'+str(head['status']))
    remote_sequence=int(head.get('sequence','0'))
    if remote_sequence>row['sequence']:
        return dict(head,code='PAR_REMOTE_NEWER')
    # Even an idempotent HEAD success must pass configuration/maintenance gates.
    reason=(fence or _fence)(engine,claim)
    if reason or not held():
        return {'status':0,'code':reason or 'AUTOMATION_LOCK_LOST'}
    if remote_sequence==row['sequence'] and head.get('sha256')==claim['sha256']:
        return dict(head,confirmed=True)
    if row.get('reconcile_only'):
        return {'status':head['status'],'code':'PAR_RETRIES_EXHAUSTED'}
    if head['status']==200 and not head.get('etag'):
        return {'status':200,'code':'PAR_ETAG_REQUIRED'}
    headers={'If-Match':head['etag']} if head['status']==200 else {'If-None-Match':'*'}
    headers.update({'opc-meta-raijin-sequence':str(row['sequence']),'opc-meta-raijin-sha256':claim['sha256'],
        'opc-meta-raijin-data-as-of':claim['data_as_of'],
        'Content-MD5':base64.b64encode(hashlib.md5(claim['body'],usedforsecurity=False).digest()).decode()})
    result=request('PUT',url,body=claim['body'],headers=headers,timeout=12)
    if row['project_id']==0 and head['status']==404 and result['status'] in (200,201):
        return dict(result,confirmed=False,code='PAR_OVERWRITE_CHECK_PENDING')
    return dict(result,confirmed=result['status'] in (200,201),
        code=None if result['status'] in (200,201) else result.get('code') or 'PAR_HTTP_'+str(result['status']))


def _settle(engine, claim, result):
    row=claim['row']; at=exports.now()
    with exports.transaction(engine) as c:
        cfg=store.current(c,locked=True)
        current=c.execute(select(store.work).where(store.work.c.project_id==row['project_id'])).mappings().one()
        if current['sequence']!=row['sequence'] or current['operation_id']!=row['operation_id']:
            return
        success=result.get('confirmed') is True
        code=result.get('code')
        if success:
            c.execute(store.targets.update().where(store.targets.c.project_id==row['project_id']).values(
                last_success_at=at,last_sequence=row['sequence'],last_sha256=claim['sha256'],
                last_data_as_of=claim['data_as_of'],last_config_revision=row['config_revision']))
        values=dict(operation_id=None,process_id=None,http_status=result['status'] or None,
            request_id=result.get('request_id'),error_code=code)
        if cfg['revision']!=row['config_revision'] or not cfg['par_encrypted']:
            values.update(state='SUPERSEDED',error_code='AUTOMATION_CONFIG_CHANGED')
        elif success:
            values.update(state='SUCCEEDED',error_code=None)
        elif code=='PAR_OVERWRITE_CHECK_PENDING':
            values.update(state='PENDING',generation_state='VERIFY_OVERWRITE',available_at=at+timedelta(seconds=2))
        elif code=='EXECUTIVE_ARTIFACT_CHANGED':
            values.update(state='WAITING',generation_state='WAITING',artifact_id=None,available_at=at)
        elif code=='MAINTENANCE_ACTIVE':
            values.update(state='PENDING',attempts=max(0,row['attempts']-1),available_at=at+timedelta(seconds=5))
        elif row['attempts']>=3 or code in ('PAR_REMOTE_NEWER','AUTOMATION_FENCE_CHANGED'):
            values.update(state='FAILED')
        else:
            values.update(state='PENDING',available_at=at+timedelta(seconds=60 if row['attempts']==1 else 300))
        _update(c,row,**values)


def publish(engine, *, request=None, cipher=None):
    with exports.transaction(engine,readonly=True) as c:
        cfg=store.current(c)
        if not cfg['par_encrypted']:
            return False
        if c.execute(select(store.work.c.project_id).where(store.work.c.state=='PENDING',
            store.work.c.config_revision==cfg['revision'],store.work.c.available_at<=exports.now()).limit(1)).first() is None:
            return False
    with publication_lock(engine) as held:
        if held is None:
            return False
        token=maintenance.admit(engine,UPLOAD_COMPONENT)
        if token is None:
            return False
        try:
            claim=_claim(engine,token)
            if claim is None:
                return False
            if cipher is None:
                from app.main import password
                cipher=par.Cipher(password)
            try:
                result=_send(engine,claim,request or par.request,cipher,held)
            except par.Invalid as error:
                result={'status':0,'code':str(error)}
            except Exception:
                result={'status':0,'code':'PAR_TRANSPORT_FAILED'}
            _settle(engine,claim,result)
            return True
        finally:
            maintenance.finish(engine,token,UPLOAD_COMPONENT)
