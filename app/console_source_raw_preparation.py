"""Explicit durable raw-capture preparation, paid by the existing Root only.

Source directories precede queue/child hooks; group registries precede child
hooks. A newly installed parent hook covers concurrent/late lower-ID parents.
No startup/GET submits this job. READY proves preparation, not same-point
comparison, complete dependency enrollment, or authority to enable a reader.
"""
import json
import time
from uuid import uuid4

from sqlalchemy import BigInteger,Column,Integer,MetaData,String,Table,func,inspect,select,update
from sqlalchemy.exc import DBAPIError

from app import console_generation_context as context
from app import console_source_raw_epochs as raw

VERSION=1
OWNERS=('sources','waves','transfer_queue_items')
CHILDREN=tuple(sorted(set(raw.TRACKED)-set(OWNERS)))
PHASES={'GUARD','FRONTIER','PAGES','CHILDREN','DONE'}
metadata=MetaData()
jobs=Table('console_source_raw_preparation',metadata,
    Column('id',Integer,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('raw_protocol',Integer,nullable=False),Column('tracking',String(32),nullable=False),
    Column('capture_owner',String(64),nullable=False),Column('execution_id',String(32),nullable=False),
    Column('state',String(16),nullable=False),Column('phase',String(16),nullable=False),
    Column('owner_index',Integer,nullable=False),Column('child_index',Integer,nullable=False),
    Column('coverage_json',String(2048),nullable=False),Column('failures',Integer,nullable=False),
    Column('retry_unix',BigInteger,nullable=False),Column('last_served',BigInteger,nullable=False),
    Column('error_code',String(64)))


def _row(connection):
    return connection.execute(select(*(func.substr(column,1,column.type.length+1).label(column.name)
        if isinstance(column.type,String) else column for column in jobs.c)).where(jobs.c.id==1)).mappings().first()


def _owner(current):return current.get('capture_tenant_id') or current['tenant_id']


def _owned(row,current):
    return bool(row and row['protocol']==VERSION and row['raw_protocol']==raw.VERSION and row['capture_owner']==_owner(current))


def _unique(pairs):
    result={}
    for key,value in pairs:
        if key in result:raise raw.Unavailable('RAW_PREPARATION_DUPLICATE_FIELD')
        result[key]=value
    return result


def _decode(row,current):
    if (not row or row['id']!=1 or row['protocol']!=VERSION or row['raw_protocol']!=raw.VERSION
            or row['capture_owner']!=_owner(current) or not raw._hex(row['execution_id']) or not raw._hex(row['tracking'])
            or row['state'] not in {'WORKING','BLOCKED','READY'} or row['phase'] not in PHASES
            or not raw.originals._integer(row['owner_index'],maximum=len(OWNERS))
            or not raw.originals._integer(row['child_index'],maximum=len(CHILDREN))
            or not raw.originals._integer(row['failures'],maximum=3)
            or any(not raw.originals._integer(row[key]) for key in ('retry_unix','last_served'))
            or not isinstance(row['coverage_json'],str) or len(row['coverage_json'])>2048
            or row['state']=='READY' and (row['phase']!='DONE' or row['failures']!=0
                or row['retry_unix']!=0 or row['error_code'] is not None)
            or row['state']!='READY' and row['phase']=='DONE'):
        raise raw.Unavailable('RAW_PREPARATION_CONTROL_INCOMPATIBLE')
    coverage=json.loads(row['coverage_json'],object_pairs_hook=_unique)
    if not isinstance(coverage,dict) or set(coverage)-set(OWNERS):raise raw.Unavailable('RAW_PREPARATION_COVERAGE_INCOMPATIBLE')
    for value in coverage.values():
        if (not isinstance(value,dict) or set(value)!={'ceiling','cursor','seen','eof'} or type(value['eof']) is not bool
                or any(not raw.originals._integer(value[key]) for key in ('ceiling','cursor','seen'))
                or value['cursor']>value['ceiling'] or value['seen']>value['cursor']):
            raise raw.Unavailable('RAW_PREPARATION_COVERAGE_INCOMPATIBLE')
    index=row['owner_index']
    if index<len(OWNERS):
        needed=set(OWNERS[:index])
        if row['phase']=='PAGES':needed.add(OWNERS[index])
        if row['phase'] not in {'GUARD','FRONTIER','PAGES'} or row['child_index']!=0:
            raise raw.Unavailable('RAW_PREPARATION_PHASE_INCOMPATIBLE')
    else:
        needed=set(OWNERS)
        if row['phase'] not in {'CHILDREN','DONE'}:raise raw.Unavailable('RAW_PREPARATION_PHASE_INCOMPATIBLE')
    if set(coverage)!=needed or any(not coverage[kind]['eof'] for kind in OWNERS[:index]):
        raise raw.Unavailable('RAW_PREPARATION_PHASE_INCOMPATIBLE')
    if row['phase']=='DONE' and row['child_index']!=len(CHILDREN):raise raw.Unavailable('RAW_PREPARATION_PHASE_INCOMPATIBLE')
    return dict(row,coverage=coverage)


def _available(connection):
    return (context.slot()==1 and connection.dialect.name=='postgresql'
        and inspect(connection).has_table(jobs.name) and raw._physical_ready(connection,target=metadata))


def _eligible(connection,current):
    from app import console_read_models as rm
    return (current['capture_enabled'] and current['state'] in {'BUILDING','SHADOW'}
        and rm.scopes.configuration(connection)['source_ids'] is None)


def status(connection,current):
    if not _available(connection):return dict(state='NOT_PREPARED',matches=False,readers_enabled=False)
    row=_row(connection)
    if row is None:return dict(state='NOT_PREPARED',matches=False,readers_enabled=False)
    try:job=_decode(row,current)
    except (raw.Unavailable,ValueError,TypeError,KeyError,RecursionError,OverflowError):
        return dict(state='INCOMPATIBLE',matches=False,readers_enabled=False)
    return dict({key:job[key] for key in ('state','phase','execution_id','owner_index','child_index','failures','error_code')},
        coverage=job['coverage'],capture_ready=ready(connection,current),matches=False,readers_enabled=False)


def _prepared_tracking(connection,current):
    """Metadata only. Callers must still validate the live kernel and tracking."""
    if not _available(connection):return None
    try:
        job=_decode(_row(connection),current)
        if (job['state']=='READY' and job['phase']=='DONE'
            and set(job['coverage'])==set(OWNERS) and all(value['eof'] for value in job['coverage'].values())
            and _eligible(connection,current)):
            return job['tracking']
    except (raw.Unavailable,ValueError,TypeError,KeyError,RecursionError,OverflowError):return None


def ready(connection,current):
    """Current preparation receipt + live guards, never full fence/MATCH."""
    tracking=_prepared_tracking(connection,current)
    try:
        return bool(tracking and raw.ready(connection)
                    and raw._read_control(connection,physical_checked=True)['tracking']==tracking)
    except (raw.Unavailable,ValueError,TypeError,KeyError,RecursionError,OverflowError):return False


def request(engine,*,fanout_limit=raw.DEFAULT_FANOUT):
    from app import console_read_models as rm,console_generation_admin as admin
    context.require_active()
    with admin.admitted(engine),rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):raise rm.ProjectionUnavailable('Aguarde o checkpoint Root.')
        rm.generation_rebuild.require_idle(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        raw._admitted(connection)
        current=rm.state(connection)
        if not _eligible(connection,current):raise rm.ProjectionUnavailable('Preparo raw exige captura global ativa.')
        metadata.create_all(connection)
        if not raw._physical_ready(connection,target=metadata):raise raw.Unavailable('RAW_PREPARATION_FUTURE_SCHEMA_PRESERVED')
        existing=_row(connection)
        if existing:
            job=_decode(existing,current)
            control=raw._read_control(connection)
            if control['tracking']!=job['tracking']:raise raw.Unavailable('RAW_PREPARATION_TRACKING_CHANGED')
            if control['fanout_limit']!=fanout_limit:raise raw.Unavailable('RAW_PREPARATION_FANOUT_CHANGED')
            if job['state']=='BLOCKED':
                connection.execute(update(jobs).where(jobs.c.id==1).values(state='WORKING',failures=0,retry_unix=0,error_code=None))
            return status(connection,current)
        control=raw.prepare(connection,fanout_limit=fanout_limit)
        if control['installed']:raise raw.Unavailable('RAW_PREPARATION_UNMANAGED_CAPTURE_PRESERVED')
        connection.execute(jobs.insert().values(id=1,protocol=VERSION,raw_protocol=raw.VERSION,
            capture_owner=_owner(current),execution_id=uuid4().hex,tracking=control['tracking'],state='WORKING',phase='GUARD',
            owner_index=0,child_index=0,coverage_json='{}',failures=0,retry_unix=0,last_served=0))
        return status(connection,current)


def pending(connection,current):
    if not _available(connection):return False
    row=_row(connection)
    if not _owned(row,current) or row['state']!='WORKING':return False
    # A damaged owned job still gets a paid quarantine turn. A future protocol
    # is never interpreted, reset or converted into a current checkpoint.
    return not raw.originals._integer(row['retry_unix']) or row['retry_unix']<=_now()


def _now():
    from app import console_read_models as rm
    return max(0,int(rm.now().timestamp()))


def _save(connection,**values):connection.execute(update(jobs).where(jobs.c.id==1,jobs.c.protocol==VERSION).values(**values))


def _installed(job):
    index=job['owner_index']
    result=set(OWNERS[:index])
    if index<len(OWNERS) and job['phase']!='GUARD':result.add(OWNERS[index])
    if index==len(OWNERS):result.update(CHILDREN[:job['child_index']])
    return result


def _unit(connection,current,job,limit):
    raw._admitted(connection)
    control=raw._read_control(connection)
    if control['tracking']!=job['tracking'] or set(control['installed'])!=_installed(job):
        raise raw.Unavailable('RAW_PREPARATION_CAPTURE_CONTRACT_CHANGED')
    if control['installed'] and not raw.ready(connection,require_all=False):raise raw.Unavailable('RAW_PREPARATION_GUARDS_CHANGED')
    if not _eligible(connection,current):raise raw.Unavailable('RAW_PREPARATION_COHORT_CHANGED')
    phase=job['phase'];index=job['owner_index']
    if phase=='GUARD':
        raw.install(connection,kinds=[OWNERS[index]])
        _save(connection,phase='FRONTIER');return 1
    if phase in {'FRONTIER','PAGES'}:
        from app import main
        kind=OWNERS[index];table=main.Base.metadata.tables[kind]
        coverage=dict(job['coverage'])
        if phase=='FRONTIER':
            ceiling=connection.scalar(select(table.c.id).order_by(table.c.id.desc()).limit(1)) or 0
            if not raw.originals._integer(ceiling):raise raw.Unavailable('RAW_PREPARATION_ID_INCOMPATIBLE')
            coverage[kind]=dict(ceiling=ceiling,cursor=0,seen=0,eof=False)
            _save(connection,phase='PAGES',coverage_json=raw._json(coverage));return 1
        receipt=dict(coverage[kind])
        identities=list(connection.scalars(select(table.c.id).where(table.c.id>receipt['cursor'],
            table.c.id<=receipt['ceiling']).order_by(table.c.id).limit(limit)))
        if any(not raw.originals._integer(identity,minimum=1) for identity in identities):raise raw.Unavailable('RAW_PREPARATION_ID_INCOMPATIBLE')
        if kind=='sources':raw.prime_sources(connection,identities)
        else:raw.prime_groups(connection,[(('wave-objects' if kind=='waves' else 'queue-segments'),identity) for identity in identities])
        receipt.update(cursor=identities[-1] if identities else receipt['cursor'],seen=receipt['seen']+len(identities),eof=len(identities)<limit)
        coverage[kind]=receipt
        values=dict(coverage_json=raw._json(coverage))
        if receipt['eof']:
            values.update(owner_index=index+1,phase='CHILDREN' if index+1==len(OWNERS) else 'GUARD')
        _save(connection,**values);return max(1,len(identities))
    if phase=='CHILDREN':
        child=job['child_index']
        if child<len(CHILDREN):
            raw.install(connection,kinds=[CHILDREN[child]])
            _save(connection,child_index=child+1);return 1
        if not raw.ready(connection):raise raw.Unavailable('RAW_PREPARATION_FULL_CAPTURE_UNAVAILABLE')
        _save(connection,phase='DONE',state='READY');return 1
    raise raw.Unavailable('RAW_PREPARATION_PHASE_INCOMPATIBLE')


def advance(connection,current,*,limit):
    if not raw.originals._integer(limit,minimum=1,maximum=raw.MAX_PAGE):raise ValueError('Invalid preparation budget')
    raw._admitted(connection)
    original=_row(connection)
    if not _owned(original,current) or original['state']!='WORKING':return 0
    try:
        job=_decode(original,current)
        with connection.begin_nested():
            used=_unit(connection,current,job,limit)
            _save(connection,last_served=current['version']+1,failures=0,retry_unix=0,error_code=None)
            return used
    except (raw.Unavailable,ValueError,KeyError,TypeError,RecursionError,OverflowError,DBAPIError) as error:
        if isinstance(error,DBAPIError) and error.connection_invalidated:raise
        failures=min(3,original['failures']+1) if raw.originals._integer(original['failures']) else 3
        _save(connection,state='BLOCKED' if failures>=3 else 'WORKING',failures=failures,
            retry_unix=0 if failures>=3 else _now()+30,last_served=current['version']+1,
            error_code='PREPARATION_INPUT_OR_BUDGET_UNAVAILABLE')
        return 1
