"""Finite automation metadata; CSV bytes remain in the existing artifact store."""
from datetime import datetime, timedelta
import re
import unicodedata
import uuid

from sqlalchemy import (BigInteger, Boolean, CheckConstraint, Column, DateTime, Index,
    Integer, MetaData, String, Table, Text, UniqueConstraint, inspect, select, text)

from app import executive_exports as exports
from app.executive_cron import Schedule
from app import executive_par as par

MAX_PROJECTS = 5000
ACTIVE = ('WAITING','PENDING','UPLOADING')
metadata = MetaData()
config = Table('executive_automation_control',metadata,
    Column('id',Integer,primary_key=True),
    Column('revision',BigInteger,nullable=False),
    Column('sequence',BigInteger,nullable=False),
    Column('registered_projects',Integer,nullable=False),
    Column('enabled',Boolean,nullable=False),
    Column('cron',String(160),nullable=False),
    Column('timezone',String(80),nullable=False),
    Column('prefix',String(512),nullable=False),
    Column('include_archived',Boolean,nullable=False),
    Column('par_encrypted',Text),
    Column('next_due_at',DateTime(timezone=True)),
    Column('last_scheduled_at',DateTime(timezone=True)),
    Column('updated_at',DateTime(timezone=True),nullable=False),
    Column('updated_by',BigInteger,nullable=False),
    CheckConstraint('registered_projects>=0 AND registered_projects<=5000',name='ck_executive_automation_catalog'),
    CheckConstraint('revision>=1 AND sequence>=0',name='ck_executive_automation_revision'))
cycles = Table('executive_automation_cycles',metadata,
    Column('id',String(32),primary_key=True),
    Column('request_key',String(32),nullable=False),
    Column('canonical_id',String(32)),
    Column('owner_id',BigInteger,nullable=False),
    Column('config_revision',BigInteger,nullable=False),
    Column('cause',String(16),nullable=False),
    Column('state',String(16),nullable=False),
    Column('project_cursor',BigInteger,nullable=False),
    Column('enumerated',Integer,nullable=False),
    Column('created_at',DateTime(timezone=True),nullable=False),
    Column('updated_at',DateTime(timezone=True),nullable=False),
    UniqueConstraint('owner_id','request_key',name='uq_executive_cycle_intent'),
    Index('ix_executive_cycle_state','state','created_at'))
targets = Table('executive_automation_targets',metadata,
    Column('project_id',BigInteger,primary_key=True),
    Column('filename',String(200),nullable=False),
    Column('last_success_at',DateTime(timezone=True)),
    Column('last_sequence',BigInteger),
    Column('last_sha256',String(64)),
    Column('last_data_as_of',String(40)),
    Column('last_config_revision',BigInteger),
    UniqueConstraint('filename',name='uq_executive_project_filename'))
work = Table('executive_automation_work',metadata,
    Column('project_id',BigInteger,primary_key=True),
    Column('cycle_id',String(32)),
    Column('request_key',String(32)),
    Column('owner_id',BigInteger,nullable=False),
    Column('sequence',BigInteger,nullable=False),
    Column('config_revision',BigInteger,nullable=False),
    Column('state',String(16),nullable=False),
    Column('generation_state',String(16),nullable=False),
    Column('export_job_id',String(32)),
    Column('artifact_id',String(32)),
    Column('attempts',Integer,nullable=False),
    Column('available_at',DateTime(timezone=True),nullable=False),
    Column('created_at',DateTime(timezone=True),nullable=False),
    Column('deadline_at',DateTime(timezone=True),nullable=False),
    Column('updated_at',DateTime(timezone=True),nullable=False),
    Column('operation_id',String(32)),
    Column('process_id',String(32)),
    Column('error_code',String(80)),
    Column('http_status',Integer),
    Column('request_id',String(200)),
    CheckConstraint('attempts>=0 AND attempts<=3',name='ck_executive_upload_attempts'),
    Index('ix_executive_work_due','state','available_at','project_id'))


class Unavailable(ValueError):
    pass


def register_tables(target):
    for table in metadata.sorted_tables:
        table.to_metadata(target)


def preflight(connection, *, mandatory=False):
    catalog=inspect(connection)
    present={name for name in metadata.tables if catalog.has_table(name)}
    if not present and not mandatory:
        return False
    if present!=set(metadata.tables):
        raise ValueError('Executive automation schema is absent or partial')
    for table in metadata.tables.values():
        columns={c['name']:c for c in catalog.get_columns(table.name)}
        if set(columns)!=set(table.c.keys()):
            raise ValueError('Executive automation columns are incompatible')
        for expected in table.c:
            actual=columns[expected.name]
            compatible=isinstance(actual['type'],type(expected.type))
            if isinstance(expected.type,BigInteger) and connection.dialect.name=='sqlite':
                compatible=isinstance(actual['type'],Integer)
            if isinstance(expected.type,String):
                compatible=compatible and actual['type'].length==expected.type.length
            if isinstance(expected.type,DateTime) and connection.dialect.name=='postgresql':
                compatible=compatible and actual['type'].timezone
            if not compatible or actual['nullable']!=expected.nullable:
                raise ValueError('Executive automation types are incompatible')
        if catalog.get_pk_constraint(table.name)['constrained_columns']!=[c.name for c in table.primary_key]:
            raise ValueError('Executive automation identity is incompatible')
        expected_unique={tuple(c.name for c in item.columns) for item in table.constraints if isinstance(item,UniqueConstraint)}
        if {tuple(item['column_names']) for item in catalog.get_unique_constraints(table.name)}!=expected_unique:
            raise ValueError('Executive automation uniqueness is incompatible')
        indices={item['name']:item for item in catalog.get_indexes(table.name)}
        for item in table.indexes:
            found=indices.get(item.name)
            if not found or found['column_names']!=[c.name for c in item.columns] or found['unique']:
                raise ValueError('Executive automation index is incompatible')
            if any(found.get('dialect_options',{}).get(key) is not None for key in ('postgresql_where','sqlite_where')):
                raise ValueError('Executive automation index is partial')
        normalize=lambda value:re.sub(r'[\s()]','',value.lower())
        checks={item.name:normalize(str(item.sqltext)) for item in table.constraints if isinstance(item,CheckConstraint)}
        if {item['name']:normalize(item['sqltext']) for item in catalog.get_check_constraints(table.name)}!=checks or catalog.get_foreign_keys(table.name):
            raise ValueError('Executive automation constraints are incompatible')
    return True


def install(connection):
    if not preflight(connection):
        metadata.create_all(connection)
    preflight(connection,mandatory=True)
    if connection.execute(select(config.c.id).where(config.c.id==1)).first() is None:
        connection.execute(config.insert().values(id=1,revision=1,sequence=0,registered_projects=0,enabled=False,
            cron='0 * * * *',timezone='America/Sao_Paulo',prefix='raijin',include_archived=True,
            updated_at=exports.now(),updated_by=0))


def current(connection, *, locked=False):
    query=select(config).where(config.c.id==1)
    row=connection.execute(query.with_for_update() if locked else query).mappings().first()
    if row is None:
        raise Unavailable('AUTOMATION_NOT_INSTALLED')
    return dict(row)


def dated(row):
    return {key:exports.utc(value) if isinstance(value,datetime) else value for key,value in row.items()}


def public(row):
    result={key:row[key] for key in ('revision','enabled','cron','timezone','prefix','include_archived',
        'next_due_at','last_scheduled_at','updated_at')}
    result['par_configured']=bool(row['par_encrypted'])
    result['effective_enabled']=bool(row['enabled'] and row['par_encrypted'])
    result['blocked_reason']='PAR_NOT_CONFIGURED' if row['enabled'] and not row['par_encrypted'] else None
    result['next_occurrences']=Schedule(row['cron'],row['timezone']).upcoming(exports.now())
    return dated(result)


def _release_export(connection, row):
    if row.get('export_job_id'):
        # Only the internal receipt explicitly owned by this work row.
        exports.lock(connection)
        connection.execute(exports.jobs.delete().where(exports.jobs.c.id==row['export_job_id'],exports.jobs.c.owner_id==0))


def invalidate(connection, *, code):
    # Pending work is invalidated lazily by its revision fence, one bounded
    # worker turn at a time. No5000-row request loop and no lost IO evidence.
    connection.execute(cycles.update().where(cycles.c.state=='ENUMERATING').values(state='SUPERSEDED',updated_at=exports.now()))


def configure(connection, *, revision, enabled, cron, timezone, prefix, include_archived, actor):
    row=current(connection,locked=True)
    if revision!=row['revision']:
        raise Unavailable('AUTOMATION_CONFIG_CHANGED')
    schedule=Schedule(cron,timezone); schedule.next(exports.now())
    prefix=par.normalize_prefix(prefix)
    if enabled and not row['par_encrypted']:
        raise Unavailable('PAR_NOT_CONFIGURED')
    invalidate(connection,code='AUTOMATION_CONFIG_CHANGED')
    at=exports.now()
    connection.execute(config.update().where(config.c.id==1).values(revision=row['revision']+1,
        enabled=enabled,cron=schedule.expression,timezone=timezone,prefix=prefix,include_archived=include_archived,
        next_due_at=schedule.next(at) if enabled else row['next_due_at'],updated_at=at,updated_by=actor))
    return public(current(connection))


def save_par(connection, *, revision, encrypted, actor):
    row=current(connection,locked=True)
    if revision!=row['revision']:
        raise Unavailable('AUTOMATION_CONFIG_CHANGED')
    invalidate(connection,code='AUTOMATION_CONFIG_CHANGED')
    connection.execute(config.update().where(config.c.id==1).values(revision=row['revision']+1,
        par_encrypted=encrypted,updated_at=exports.now(),updated_by=actor))
    return public(current(connection))


def start_cycle(connection, *, owner, request_key, cause='MANUAL'):
    row=current(connection,locked=True)
    if not exports.identity(request_key):
        raise Unavailable('AUTOMATION_REQUEST_INVALID')
    found=connection.execute(select(cycles).where(cycles.c.owner_id==owner,cycles.c.request_key==request_key)).mappings().first()
    if found:
        return dated(found)
    if not row['par_encrypted']:
        raise Unavailable('PAR_NOT_CONFIGURED')
    active=connection.execute(select(cycles).where(cycles.c.state=='ENUMERATING').limit(1)).mappings().first()
    old=list(connection.execute(select(cycles.c.id).where(cycles.c.state!='ENUMERATING')
        .order_by(cycles.c.created_at.desc(),cycles.c.id.desc()).offset(30 if active else 31).limit(32)).scalars())
    if old:
        connection.execute(cycles.delete().where(cycles.c.id.in_(old)))
    at=exports.now()
    values=dict(id=uuid.uuid4().hex,request_key=request_key,owner_id=owner,config_revision=row['revision'],
        canonical_id=active['id'] if active else None,cause=cause,state='COALESCED' if active else 'ENUMERATING',
        project_cursor=0,enumerated=0,created_at=at,updated_at=at)
    connection.execute(cycles.insert().values(**values))
    return values


def filename(name):
    value=unicodedata.normalize('NFKD',name).encode('ascii','ignore').decode().lower()
    value=re.sub('[^a-z0-9]+','-',value).strip('-')[:150].rstrip('-')
    if not value:
        raise Unavailable('AUTOMATION_FILENAME_INVALID')
    return value+'-report.csv'


def queue_project(connection, project_id, name, cycle_id=None, *, request_key=None, owner=0):
    row=current(connection,locked=True)
    previous=connection.execute(select(work).where(work.c.project_id==project_id)).mappings().first()
    if previous and request_key and previous['request_key']==request_key and previous['owner_id']==owner:
        return dict(previous)
    if previous and previous['state'] in ACTIVE:
        if previous['config_revision']==row['revision'] or previous['state']=='UPLOADING':
            return dict(previous)
        _release_export(connection,previous)
    if previous is None and project_id and row['registered_projects']>=MAX_PROJECTS:
        raise Unavailable('AUTOMATION_PROJECT_LIMIT')
    target=connection.execute(select(targets).where(targets.c.project_id==project_id)).mappings().first()
    error=None
    if target is None:
        try:
            proposed='_raijin-access-test.csv' if project_id==0 else filename(name)
            collision=connection.execute(select(targets.c.project_id).where(targets.c.filename==proposed)).first()
            if collision:
                error='AUTOMATION_FILENAME_COLLISION'
            else:
                connection.execute(targets.insert().values(project_id=project_id,filename=proposed))
        except Unavailable as failure:
            error=str(failure)
    sequence=row['sequence']+1; at=exports.now()
    connection.execute(config.update().where(config.c.id==1).values(sequence=sequence,
        registered_projects=row['registered_projects']+int(previous is None and project_id!=0)))
    values=dict(project_id=project_id,cycle_id=cycle_id,request_key=request_key,owner_id=owner,
        sequence=sequence,config_revision=row['revision'],
        state='FAILED' if error else 'PENDING' if project_id==0 else 'WAITING',
        generation_state='FAILED' if error else 'READY' if project_id==0 else 'WAITING',export_job_id=None,artifact_id=None,
        attempts=0,available_at=at,created_at=at,deadline_at=at+timedelta(hours=24),updated_at=at,
        operation_id=None,process_id=None,error_code=error,http_status=None,request_id=None)
    if previous:
        connection.execute(work.update().where(work.c.project_id==project_id).values(**values))
    else:
        connection.execute(work.insert().values(**values))
    return values
