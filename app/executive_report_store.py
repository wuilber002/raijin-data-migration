"""Bounded named multi-project CSV configurations. No inventory or network IO."""
from datetime import datetime,timedelta
import hashlib
import re
import unicodedata
import uuid
from urllib.parse import urlsplit

from sqlalchemy import (BigInteger,Boolean,CheckConstraint,Column,DateTime,Index,Integer,
    LargeBinary,MetaData,String,Table,Text,UniqueConstraint,func,inspect,select,text,bindparam)
from app import executive_exports as exports, executive_export_policy as policy, executive_par as par
from app.executive_cron import Schedule

MAX_CONFIGS=16
MAX_PROJECTS=500
MAX_BODY=8*1024**2
ACTIVE=('BUILDING','READY','UPLOADING')
metadata=MetaData()
configs=Table('executive_report_configurations',metadata,
    Column('id',String(32),primary_key=True),Column('name',String(120),nullable=False),
    Column('name_key',String(512),nullable=False,unique=True),Column('filename',String(184),nullable=False),
    Column('revision',BigInteger,nullable=False),Column('sequence',BigInteger,nullable=False),
    Column('enabled',Boolean,nullable=False),Column('cron',String(160),nullable=False),
    Column('timezone',String(80),nullable=False),Column('prefix',String(512),nullable=False),
    Column('par_encrypted',Text),Column('target_key',String(64),unique=True),
    Column('next_due_at',DateTime(timezone=True)),Column('last_scheduled_at',DateTime(timezone=True)),
    Column('current_job_id',String(32)),Column('created_at',DateTime(timezone=True),nullable=False),
    Column('updated_at',DateTime(timezone=True),nullable=False),Column('updated_by',BigInteger,nullable=False),
    Column('file_body',LargeBinary),Column('file_size',Integer,nullable=False),Column('file_rows',Integer,nullable=False),
    Column('file_sha256',String(64)),Column('file_revision',BigInteger),Column('file_sequence',BigInteger),
    Column('file_generated_at',DateTime(timezone=True)),Column('file_data_as_of',String(40)),Column('last_success_at',DateTime(timezone=True)),
    CheckConstraint('file_size>=0 AND file_size<=8388608',name='ck_executive_report_size'),
    CheckConstraint('revision>=1 AND sequence>=0',name='ck_executive_report_revision'),
    Index('ix_executive_report_due','enabled','next_due_at','id'))
projects=Table('executive_report_projects',metadata,
    Column('configuration_id',String(32),primary_key=True),Column('project_id',BigInteger,primary_key=True))
jobs=Table('executive_report_jobs',metadata,
    Column('id',String(32),primary_key=True),Column('configuration_id',String(32),nullable=False),
    Column('revision',BigInteger,nullable=False),Column('sequence',BigInteger,nullable=False),
    Column('request_key',String(32),nullable=False),Column('cause',String(16),nullable=False),Column('state',String(16),nullable=False),
    Column('project_cursor',BigInteger,nullable=False),Column('projects_done',Integer,nullable=False),Column('projects_total',Integer,nullable=False),
    Column('size_bytes',Integer,nullable=False),Column('rows',Integer,nullable=False),Column('data_as_of',String(40)),
    Column('attempts',Integer,nullable=False),Column('available_at',DateTime(timezone=True),nullable=False),
    Column('created_at',DateTime(timezone=True),nullable=False),Column('updated_at',DateTime(timezone=True),nullable=False),
    Column('deadline_at',DateTime(timezone=True),nullable=False),Column('operation_id',String(32)),Column('process_id',String(32)),
    Column('error_code',String(80)),Column('http_status',Integer),Column('request_id',String(200)),
    UniqueConstraint('configuration_id','request_key',name='uq_executive_report_intent'),
    CheckConstraint('attempts>=0 AND attempts<=3',name='ck_executive_report_attempts'),
    CheckConstraint('size_bytes>=0 AND size_bytes<=8388608',name='ck_executive_report_job_size'),
    Index('ix_executive_report_job_due','state','available_at','id'),Index('ix_executive_report_job_history','configuration_id','created_at','id'))
parts=Table('executive_report_parts',metadata,
    Column('job_id',String(32),primary_key=True),Column('project_id',BigInteger,primary_key=True),
    Column('body',LargeBinary,nullable=False),Column('size_bytes',Integer,nullable=False),
    CheckConstraint('size_bytes>=0 AND size_bytes<=8388608 AND length(body)=size_bytes',name='ck_executive_report_part_size'))
CONFIG_FIELDS=tuple(c for c in configs.c if c.name!='file_body')
PUBLIC_FIELDS=('id','name','filename','revision','enabled','cron','timezone','prefix','next_due_at','last_scheduled_at',
    'created_at','updated_at','file_size','file_rows','file_generated_at','file_data_as_of','file_sequence','last_success_at')


class Unavailable(ValueError):pass


def register_tables(target):
    for table in metadata.sorted_tables:table.to_metadata(target)


def preflight(c,*,mandatory=False):
    catalog=inspect(c);present=[catalog.has_table(t.name) for t in metadata.sorted_tables]
    if not any(present) and not mandatory:return False
    if not all(present):raise ValueError('Executive report schema is absent or partial')
    normalize=lambda value:re.sub(r'[\s()]','',value.lower())
    for table in metadata.sorted_tables:
        columns={r['name']:r for r in catalog.get_columns(table.name)}
        if set(columns)!=set(table.c.keys()):raise ValueError('Executive report fields differ')
        for expected in table.c:
            actual=columns[expected.name];kind=expected.type;reflected=actual['type']
            compatible=isinstance(reflected,type(kind))
            if isinstance(kind,BigInteger) and c.dialect.name=='sqlite':compatible=isinstance(reflected,Integer)
            if isinstance(kind,String):compatible=compatible and reflected.length==kind.length
            if isinstance(kind,DateTime) and c.dialect.name=='postgresql':compatible=compatible and reflected.timezone
            if not compatible or actual['nullable']!=expected.nullable:raise ValueError('Executive report types differ')
        if catalog.get_pk_constraint(table.name)['constrained_columns']!=[v.name for v in table.primary_key]:raise ValueError('Executive report identity differs')
        unique={tuple(v.name for v in item.columns) for item in table.constraints if isinstance(item,UniqueConstraint)}
        if {tuple(v['column_names']) for v in catalog.get_unique_constraints(table.name)}!=unique:raise ValueError('Executive report uniqueness differs')
        checks={v.name:normalize(str(v.sqltext)) for v in table.constraints if isinstance(v,CheckConstraint)}
        if {v['name']:normalize(v['sqltext']) for v in catalog.get_check_constraints(table.name)}!=checks:raise ValueError('Executive report checks differ')
        indices={v['name']:v for v in catalog.get_indexes(table.name)}
        for expected in table.indexes:
            actual=indices.get(expected.name)
            if (not actual or actual['column_names']!=[v.name for v in expected.columns] or actual['unique']
                or any(actual.get('dialect_options',{}).get(k) is not None for k in ('postgresql_where','sqlite_where'))):raise ValueError('Executive report index differs')
        if catalog.get_foreign_keys(table.name):raise ValueError('Executive report foreign keys differ')
    return True


def install(c):
    if not preflight(c):metadata.create_all(c)
    preflight(c,mandatory=True)


def current(c,identity,*,locked=False):
    query=select(*CONFIG_FIELDS).where(configs.c.id==identity)
    row=c.execute(query.with_for_update() if locked else query).mappings().first()
    if row is None:raise Unavailable('REPORT_NOT_FOUND')
    return dict(row)


def public(c,row):
    result={key:exports.utc(row[key]) if isinstance(row[key],datetime) else row[key] for key in PUBLIC_FIELDS}
    schedule=Schedule(row['cron'],row['timezone'])
    result['schedule_description']=schedule.description()
    result['schedule_fields']=schedule.display_fields()
    result.update(par_configured=bool(row['par_encrypted']),file_available=bool(row['file_revision']==row['revision'] and row['file_sha256']))
    result['project_ids']=list(c.scalars(select(projects.c.project_id).where(projects.c.configuration_id==row['id']).order_by(projects.c.project_id)))
    result['job']=dict(c.execute(select(jobs).where(jobs.c.id==row['current_job_id'])).mappings().one()) if row['current_job_id'] else None
    if result['job']:
        result['job']={key:exports.utc(value) if isinstance(value,datetime) else value for key,value in result['job'].items()}
    return result


def filename(value):
    if not isinstance(value,str) or len(value)>250 or any(ch in value for ch in '/\\') or any(ord(ch)<32 or ord(ch)==127 for ch in value):raise Unavailable('REPORT_FILENAME_INVALID')
    value=unicodedata.normalize('NFKD',value.strip()).encode('ascii','ignore').decode().lower()
    if value.endswith('.csv'):value=value[:-4]
    value=re.sub('[^a-z0-9_-]+','-',value).strip('-_')
    if not 1<=len(value)<=180:raise Unavailable('REPORT_FILENAME_INVALID')
    return value+'.csv'


def target_key(url,prefix,name):
    base=urlsplit(par.normalize_url(url))
    return hashlib.sha256((base.netloc+base.path[base.path.index('/n/'):]+prefix+'/report/'+name).encode()).hexdigest()


def idle(c,row):
    job=c.execute(select(jobs).where(jobs.c.id==row['current_job_id'])).mappings().first() if row['current_job_id'] else None
    if job and job['state']=='UPLOADING':raise Unavailable('REPORT_UPLOAD_IN_PROGRESS')
    return job


def invalidate(c,row):
    job=idle(c,row)
    if job and job['state'] in ACTIVE:
        c.execute(jobs.update().where(jobs.c.id==job['id']).values(state='SUPERSEDED',error_code='REPORT_CONFIG_CHANGED',updated_at=exports.now()))
        c.execute(parts.delete().where(parts.c.job_id==job['id']))


def save(c,*,identity=None,revision=None,name,export_filename,project_ids,cron,timezone,prefix,enabled,actor,par_url=None,confirm_replace=False,cipher=None):
    from app import executive_automation_store as legacy
    if identity is None:
        legacy.current(c,locked=True)
        if c.scalar(select(func.count()).select_from(configs))>=MAX_CONFIGS:raise Unavailable('REPORT_CONFIG_LIMIT')
        row=None;identity=uuid.uuid4().hex
    else:
        row=current(c,identity,locked=True)
        if row['revision']!=revision:raise Unavailable('REPORT_CONFIG_CHANGED')
        idle(c,row)
    if any(ord(ch)<32 or ord(ch)==127 for ch in name):raise Unavailable('REPORT_NAME_INVALID')
    name=' '.join(unicodedata.normalize('NFC',name).split())
    if not 1<=len(name)<=120:raise Unavailable('REPORT_NAME_INVALID')
    ids=sorted(set(project_ids))
    if not ids or len(ids)!=len(project_ids) or len(ids)>MAX_PROJECTS or any(type(n) is not int or not 1<=n<=2**63-1 for n in ids):raise Unavailable('REPORT_PROJECTS_INVALID')
    found=set(c.scalars(text('SELECT id FROM migration_projects WHERE id IN :ids').bindparams(bindparam('ids',expanding=True)),{'ids':ids}))
    if found!=set(ids):raise Unavailable('REPORT_PROJECT_NOT_FOUND')
    schedule=Schedule(cron,timezone);at=exports.now();due=schedule.next(at)
    name_file=filename(export_filename);prefix=par.normalize_prefix(prefix)
    encrypted=row['par_encrypted'] if row else None;url=None
    if par_url is not None:
        if encrypted and not confirm_replace:raise Unavailable('PAR_REPLACE_CONFIRMATION_REQUIRED')
        encrypted=cipher.encrypt(par_url);url=par.normalize_url(par_url)
    elif encrypted:url=cipher.decrypt(encrypted)
    if enabled and not encrypted:raise Unavailable('PAR_NOT_CONFIGURED')
    target=target_key(url,prefix,name_file) if url else None
    if url:
        par.object_url(url,prefix,name_file)
        old=legacy.current(c)
        if old['par_encrypted'] and c.execute(select(legacy.targets.c.project_id).where(legacy.targets.c.filename==name_file).limit(1)).first():
            if target_key(cipher.decrypt(old['par_encrypted']),old['prefix'],name_file)==target:raise Unavailable('REPORT_TARGET_CONFLICT')
    values=dict(name=name,name_key=name.casefold(),filename=name_file,enabled=enabled,cron=schedule.expression,timezone=timezone,
        prefix=prefix,par_encrypted=encrypted,target_key=target,revision=row['revision']+1 if row else 1,
        next_due_at=due if enabled else None,updated_at=at,updated_by=actor)
    if row:
        invalidate(c,row);c.execute(configs.update().where(configs.c.id==identity).values(**values))
    else:c.execute(configs.insert().values(id=identity,sequence=0,file_size=0,file_rows=0,created_at=at,**values))
    c.execute(projects.delete().where(projects.c.configuration_id==identity))
    c.execute(projects.insert(),[dict(configuration_id=identity,project_id=n) for n in ids])
    return public(c,current(c,identity))


def set_enabled(c,identity,revision,enabled,*,actor=0):
    row=current(c,identity,locked=True)
    if row['revision']!=revision:raise Unavailable('REPORT_CONFIG_CHANGED')
    if enabled and not row['par_encrypted']:raise Unavailable('PAR_NOT_CONFIGURED')
    invalidate(c,row)
    c.execute(configs.update().where(configs.c.id==identity).values(enabled=enabled,revision=revision+1,updated_by=actor,
        next_due_at=Schedule(row['cron'],row['timezone']).next(exports.now()) if enabled else None,updated_at=exports.now(),
        **({'file_revision':revision+1} if row['file_revision']==revision else {})))
    return public(c,current(c,identity))


def remove_par(c,identity,revision,*,actor=0):
    row=current(c,identity,locked=True)
    if row['revision']!=revision:raise Unavailable('REPORT_CONFIG_CHANGED')
    invalidate(c,row)
    c.execute(configs.update().where(configs.c.id==identity).values(par_encrypted=None,target_key=None,enabled=False,
        next_due_at=None,revision=revision+1,updated_at=exports.now(),updated_by=actor,
        **({'file_revision':revision+1} if row['file_revision']==revision else {})))
    return public(c,current(c,identity))


def delete(c,identity,revision):
    row=current(c,identity,locked=True)
    if row['revision']!=revision:raise Unavailable('REPORT_CONFIG_CHANGED')
    idle(c,row)
    ids=list(c.scalars(select(jobs.c.id).where(jobs.c.configuration_id==identity)))
    if ids:c.execute(parts.delete().where(parts.c.job_id.in_(ids)))
    c.execute(jobs.delete().where(jobs.c.configuration_id==identity));c.execute(projects.delete().where(projects.c.configuration_id==identity))
    c.execute(configs.delete().where(configs.c.id==identity))


def enqueue(c,identity,revision,request_key,*,cause='MANUAL'):
    if not re.fullmatch('[0-9a-f]{32}',request_key) or cause not in ('MANUAL','CRON'):raise Unavailable('REPORT_REQUEST_INVALID')
    row=current(c,identity,locked=True)
    if row['revision']!=revision:raise Unavailable('REPORT_CONFIG_CHANGED')
    old=c.execute(select(jobs).where(jobs.c.configuration_id==identity,jobs.c.request_key==request_key)).mappings().first()
    if old:
        if old['revision']!=revision:raise Unavailable('REPORT_REQUEST_STALE')
        return dict(old)
    job=idle(c,row)
    if job and job['state'] in ACTIVE:return dict(job)
    at=exports.now();seq=max(row['sequence']+1,int(at.timestamp()*1000000))
    cached=(row['file_revision']==revision and row['file_generated_at'] and row['file_sha256']
        and at-exports.utc(row['file_generated_at'])<timedelta(minutes=policy.get(c)['minimum_age_minutes']))
    count=c.scalar(select(func.count()).select_from(projects).where(projects.c.configuration_id==identity))
    if not count:raise Unavailable('REPORT_PROJECTS_INVALID')
    value=dict(id=uuid.uuid4().hex,configuration_id=identity,revision=revision,sequence=seq,request_key=request_key,cause=cause,
        state='READY' if cached else 'BUILDING',project_cursor=0,projects_done=count if cached else 0,projects_total=count,
        size_bytes=row['file_size'] if cached else 0,rows=row['file_rows'] if cached else 0,data_as_of=row['file_data_as_of'] if cached else None,
        attempts=0,created_at=at,updated_at=at,available_at=at,deadline_at=at+timedelta(hours=24))
    c.execute(jobs.insert().values(**value))
    c.execute(configs.update().where(configs.c.id==identity).values(sequence=seq,current_job_id=value['id'],**({'file_sequence':seq} if cached else {})))
    old=list(c.scalars(select(jobs.c.id).where(jobs.c.configuration_id==identity,jobs.c.id!=value['id'])
        .order_by(jobs.c.created_at.desc(),jobs.c.id.desc()).offset(31)))
    if old:
        c.execute(parts.delete().where(parts.c.job_id.in_(old)));c.execute(jobs.delete().where(jobs.c.id.in_(old)))
    return value
