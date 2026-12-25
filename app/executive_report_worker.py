"""Bounded combined CSV consumer, sharing the existing producer/publisher lane."""
import csv
import hashlib
import io
import re
import uuid
from datetime import timedelta

from sqlalchemy import select,func
from app import executive_report_store as store,executive_exports as exports
from app import executive_summary_csv as renderer,console_read_models as producer
from app import executive_automation as publisher,executive_par as par,maintenance
from app import executive_export_policy as policy
from app.executive_cron import Schedule

# Scheduled/PAR reports are a separate published integration contract.
HEADERS=('PROJECT_ID','PROJECT_NAME',*renderer.V2_HEADERS)
MAX_ROWS=100000


def encoded(rows):
    stream=io.StringIO(newline='');csv.writer(stream,lineterminator='\r\n').writerows(rows)
    return stream.getvalue().encode('utf-8')


HEADER=b'\xef\xbb\xbf'+encoded([HEADERS])


def update(c,job,**values):
    c.execute(store.jobs.update().where(store.jobs.c.id==job['id']).values(updated_at=exports.now(),**values))


def fail(c,job,code):
    update(c,job,state='FAILED',error_code=code)
    c.execute(store.parts.delete().where(store.parts.c.job_id==job['id']))


def _advance(c):
    at=exports.now()
    cfg=c.execute(select(*store.CONFIG_FIELDS).where(store.configs.c.enabled.is_(True),store.configs.c.next_due_at<=at)
        .order_by(store.configs.c.next_due_at,store.configs.c.id).limit(1).with_for_update()).mappings().first()
    if cfg:
        if cfg['par_encrypted']:
            job=c.execute(select(store.jobs).where(store.jobs.c.id==cfg['current_job_id'])).mappings().first()
            if not job or job['state'] not in store.ACTIVE:store.enqueue(c,cfg['id'],cfg['revision'],uuid.uuid4().hex,cause='CRON')
        c.execute(store.configs.update().where(store.configs.c.id==cfg['id']).values(last_scheduled_at=at,
            next_due_at=Schedule(cfg['cron'],cfg['timezone']).next(at+timedelta(minutes=15)-timedelta(microseconds=1))))
        return True
    job=c.execute(select(store.jobs).where(store.jobs.c.state=='BUILDING',store.jobs.c.available_at<=at)
        .order_by(store.jobs.c.available_at,store.jobs.c.id).limit(1)).mappings().first()
    if not job:return False
    cfg=store.current(c,job['configuration_id'],locked=True)
    job=c.execute(select(store.jobs).where(store.jobs.c.id==job['id'])).mappings().one()
    if job['state']!='BUILDING':return False
    if cfg['revision']!=job['revision'] or cfg['current_job_id']!=job['id']:
        update(c,job,state='SUPERSEDED',error_code='REPORT_CONFIG_CHANGED')
        c.execute(store.parts.delete().where(store.parts.c.job_id==job['id']));return True
    if exports.utc(job['deadline_at'])<=at:fail(c,job,'REPORT_PREPARATION_TIMEOUT');return True
    project=c.scalar(select(store.projects.c.project_id).where(store.projects.c.configuration_id==cfg['id'],
        store.projects.c.project_id>job['project_cursor']).order_by(store.projects.c.project_id).limit(1))
    if project is not None:
        try:
            if not policy.get(c)['automatic_summaries'] and not producer.route_enabled(c,'executive',project):
                raise renderer.Unavailable('EXECUTIVE_MODEL_NOT_PROMOTED')
            point=producer.published_payload(c,'executive',project,max_bytes=exports.MAX_POINT,
                require_current_at=exports.utc(job['created_at']),isolate_sources=True)
            if point.get('project_id')!=project:raise renderer.Unavailable('EXECUTIVE_SNAPSHOT_INVALID')
            if type(point.get('source_count')) is not int or point['source_count']>exports.MAX_SOURCES:
                fail(c,job,'REPORT_SOURCE_LIMIT');return True
            artifact=renderer.render(point,legacy=True)
            reader=csv.reader(io.StringIO(artifact.body.decode('utf-8-sig'),newline=''))
            if tuple(next(reader))!=renderer.V2_HEADERS:raise renderer.Unavailable('EXECUTIVE_SNAPSHOT_INVALID')
            body=encoded(([str(project),renderer._safe(artifact.project_name),*row] for row in reader))
            if job['size_bytes']+len(body)+len(HEADER)>store.MAX_BODY or job['rows']+artifact.rows>MAX_ROWS:
                fail(c,job,'REPORT_SIZE_LIMIT');return True
            c.execute(store.parts.insert().values(job_id=job['id'],project_id=project,body=body,size_bytes=len(body)))
            update(c,job,project_cursor=project,projects_done=job['projects_done']+1,size_bytes=job['size_bytes']+len(body),
                rows=job['rows']+artifact.rows,data_as_of=min(job['data_as_of'],artifact.computed_at) if job['data_as_of'] else artifact.computed_at,
                error_code=None,available_at=at)
        except (producer.ProjectionUnavailable,renderer.Unavailable,RecursionError) as error:
            code=str(error)
            if isinstance(error,RecursionError) or code=='EXECUTIVE_SNAPSHOT_INVALID':
                fail(c,job,'REPORT_SNAPSHOT_INVALID')
            else:
                code=code if re.fullmatch('EXECUTIVE_[A-Z_]{1,65}',code) else 'REPORT_SUMMARY_PENDING'
                update(c,job,error_code=code,available_at=at+timedelta(seconds=10))
        return True
    count,size=c.execute(select(func.count(),func.coalesce(func.sum(store.parts.c.size_bytes),0)).where(store.parts.c.job_id==job['id'])).one()
    if count!=job['projects_total'] or size!=job['size_bytes'] or size+len(HEADER)>store.MAX_BODY:
        fail(c,job,'REPORT_ARTIFACT_INVALID');return True
    chunks=c.scalars(select(store.parts.c.body).where(store.parts.c.job_id==job['id']).order_by(store.parts.c.project_id))
    body=HEADER+b''.join(bytes(part) for part in chunks)
    if len(body)>store.MAX_BODY or len(body)!=job['size_bytes']+len(HEADER):fail(c,job,'REPORT_ARTIFACT_INVALID');return True
    c.execute(store.configs.update().where(store.configs.c.id==cfg['id']).values(file_body=body,file_size=len(body),file_rows=job['rows'],
        file_sha256=hashlib.sha256(body).hexdigest(),file_revision=job['revision'],file_sequence=job['sequence'],file_generated_at=at,file_data_as_of=job['data_as_of']))
    c.execute(store.parts.delete().where(store.parts.c.job_id==job['id']))
    update(c,job,state='READY' if cfg['par_encrypted'] else 'SUCCEEDED',size_bytes=len(body),error_code=None)
    return True


def advance(engine):
    with exports.transaction(engine,readonly=True) as c:
        due=c.execute(select(store.jobs.c.id).where(store.jobs.c.state=='BUILDING',store.jobs.c.available_at<=exports.now()).limit(1)).first()
        schedule=c.execute(select(store.configs.c.id).where(store.configs.c.enabled.is_(True),store.configs.c.next_due_at<=exports.now()).limit(1)).first()
    if not due and not schedule:return False
    token=maintenance.admit(engine,'console-consolidator')
    if token is None:return False
    try:
        with exports.transaction(engine,coherent=True) as c:return _advance(c)
    finally:maintenance.finish(engine,token,'console-consolidator')


def _claim(engine,token):
    with exports.transaction(engine) as c:
        job=c.execute(select(store.jobs).where(store.jobs.c.state=='READY',store.jobs.c.available_at<=exports.now())
            .order_by(store.jobs.c.available_at,store.jobs.c.id).limit(1)).mappings().first()
        if not job:return None
        cfg=store.current(c,job['configuration_id'],locked=True)
        job=dict(c.execute(select(store.jobs).where(store.jobs.c.id==job['id'])).mappings().one())
        if job['state']!='READY':return None
        if cfg['revision']!=job['revision'] or cfg['file_sequence']!=job['sequence']:
            update(c,job,state='SUPERSEDED',error_code='REPORT_CONFIG_CHANGED');return None
        if not cfg['par_encrypted']:update(c,job,state='SUCCEEDED',error_code=None);return None
        if exports.utc(job['deadline_at'])<=exports.now():fail(c,job,'REPORT_PUBLICATION_TIMEOUT');return None
        value=c.scalar(select(func.substr(store.configs.c.file_body,1,store.MAX_BODY+1)).where(store.configs.c.id==cfg['id']))
        body=bytes(value or b'')
        if len(body)!=cfg['file_size'] or len(body)>store.MAX_BODY or hashlib.sha256(body).hexdigest()!=cfg['file_sha256']:
            fail(c,job,'REPORT_ARTIFACT_INVALID');return None
        job.update(reconcile_only=job['attempts']>=3,attempts=min(3,job['attempts']+1),operation_id=token,config_revision=job['revision'],project_id=-1)
        update(c,job,state='UPLOADING',attempts=job['attempts'],operation_id=token,process_id=maintenance.PROCESS_ID,error_code=None)
        return dict(row=job,config=cfg,target={'filename':cfg['filename']},body=body,sha256=cfg['file_sha256'],data_as_of=cfg['file_data_as_of'])


def _fence(engine,claim):
    with exports.transaction(engine,readonly=True) as c:
        cfg=store.current(c,claim['row']['configuration_id'])
        row=c.execute(select(store.jobs).where(store.jobs.c.id==claim['row']['id'])).mappings().one()
        if (cfg['revision']!=row['revision'] or cfg['file_sequence']!=row['sequence'] or not cfg['par_encrypted']
                or row['operation_id']!=claim['row']['operation_id'] or row['state']!='UPLOADING'):return 'REPORT_CONFIG_CHANGED'
        if c.scalar(select(maintenance.control.c.active).where(maintenance.control.c.id==1)) is not False:return 'MAINTENANCE_ACTIVE'
    return None


def _settle(engine,claim,result):
    at=exports.now();row=claim['row']
    with exports.transaction(engine) as c:
        cfg=store.current(c,row['configuration_id'],locked=True)
        current=c.execute(select(store.jobs).where(store.jobs.c.id==row['id'])).mappings().one()
        if current['operation_id']!=row['operation_id'] or current['state']!='UPLOADING':return
        code=result.get('code');success=result.get('confirmed') is True
        values=dict(state='SUCCEEDED' if success else 'READY',operation_id=None,process_id=None,
            error_code=None if success else code,http_status=result.get('status') or None,request_id=result.get('request_id'),
            available_at=at+timedelta(seconds=60 if row['attempts']==1 else 300))
        if success:c.execute(store.configs.update().where(store.configs.c.id==cfg['id']).values(last_success_at=at))
        elif code=='MAINTENANCE_ACTIVE':values.update(attempts=max(0,row['attempts']-1),available_at=at+timedelta(seconds=5))
        elif row['reconcile_only'] or code in ('PAR_REMOTE_NEWER','REPORT_CONFIG_CHANGED',
                'PAR_SECRET_UNAVAILABLE','PAR_URL_INVALID','PAR_PREFIX_INVALID','PAR_OBJECT_INVALID'):values['state']='FAILED'
        update(c,row,**values)


def publish(engine,*,request=None,cipher=None):
    with exports.transaction(engine,readonly=True) as c:
        if not c.execute(select(store.jobs.c.id).where(store.jobs.c.state.in_(('READY','UPLOADING')),store.jobs.c.available_at<=exports.now()).limit(1)).first():return False
    with publisher.publication_lock(engine) as held:
        if held is None:return False
        # Only an absent operation proves that no admitted network owner remains.
        # Registered operations require restart-attested maintenance recovery.
        with exports.transaction(engine) as c:
            orphan=c.execute(select(store.jobs).outerjoin(maintenance.operations,maintenance.operations.c.id==store.jobs.c.operation_id)
                .where(store.jobs.c.state=='UPLOADING',maintenance.operations.c.id.is_(None)).order_by(store.jobs.c.id).limit(1)).mappings().first()
            if orphan:
                store.current(c,orphan['configuration_id'],locked=True)
                update(c,orphan,state='READY',operation_id=None,process_id=None,available_at=exports.now(),error_code='PAR_RECONCILE_REQUIRED')
        token=maintenance.admit(engine,publisher.UPLOAD_COMPONENT)
        if token is None:return False
        try:
            claim=_claim(engine,token)
            if claim is None:return False
            if cipher is None:
                from app.main import password
                cipher=par.Cipher(password)
            try:result=publisher._send(engine,claim,request or par.request,cipher,held,fence=_fence)
            except par.Invalid as error:
                code=str(error)
                result={'status':0,'code':code if re.fullmatch('PAR_[A-Z_]{1,65}',code) else 'PAR_TRANSPORT_FAILED'}
            except Exception:result={'status':0,'code':'PAR_TRANSPORT_FAILED'}
            _settle(engine,claim,result)
            return True
        finally:maintenance.finish(engine,token,publisher.UPLOAD_COMPONENT)
