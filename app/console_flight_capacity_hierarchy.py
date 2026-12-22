"""One-source hierarchical profile from co-admitted Root companions.

Runtime absence is proved at admission, never inferred from a failed build.
Project capture and optional source fallback share the lane's clock/version.
This is private composition, not HTTP rollout or a multi-source board owner.
"""
import hashlib
import math

from sqlalchemy import BigInteger,Column,DateTime,Float,Index,Integer,MetaData,String,Table,Text,func,inspect,select,text,update

from app import console_flight_capacity_builds as capacity,console_flight_capacity_basis as source

VERSION=1
FAMILY='flight-capacity-hierarchy'
MAX_RETAINED=8
MAX_PROFILE=1024
metadata=MetaData()
jobs=Table('console_flight_capacity_hierarchies',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('source_id',BigInteger,nullable=False),Column('project_id',BigInteger),Column('source_version',BigInteger,nullable=False),
    Column('sampled_at',DateTime(timezone=True),nullable=False),Column('configured_mbps',Float,nullable=False),
    Column('state',String(16),nullable=False),Column('phase',String(16),nullable=False),Column('mode',String(16),nullable=False),
    Column('runtime_witness',BigInteger),Column('source_generation',String(32)),Column('source_error',String(80)),
    Column('profile_json',Text,nullable=False),Column('profile_sha256',String(64)),Column('error_code',String(80)),
    Index('ix_flight_hierarchy_due','tenant_id','root_generation','state','generation'),
    Index('ix_flight_hierarchy_source','tenant_id','source_generation','generation'))


def preflight(connection,*,mandatory=False):
    i=inspect(connection)
    if not i.has_table(jobs.name):
        if mandatory:raise ValueError('Hierarchy family is missing')
        return False
    actual={c['name']:c for c in i.get_columns(jobs.name)}
    if set(actual)!=set(jobs.c.keys()) or i.get_pk_constraint(jobs.name)['constrained_columns']!=['tenant_id','generation']:
        raise ValueError('Hierarchy shape is incompatible')
    for c in jobs.c:
        a=actual[c.name];ok=isinstance(a['type'],type(c.type))
        if isinstance(c.type,BigInteger) and connection.dialect.name=='sqlite':ok=isinstance(a['type'],Integer)
        if isinstance(c.type,String) and not isinstance(c.type,Text):ok=ok and a['type'].length==c.type.length
        if isinstance(c.type,DateTime) and connection.dialect.name=='postgresql':ok=ok and a['type'].timezone
        if not ok or a['nullable']!=c.nullable:raise ValueError('Hierarchy field is incompatible')
    indices={v['name']:v for v in i.get_indexes(jobs.name)}
    if any(indices.get(x.name,{}).get('column_names')!=[c.name for c in x.columns] or indices.get(x.name,{}).get('unique') for x in jobs.indexes):
        raise ValueError('Hierarchy index is incompatible')
    return True


def install(connection):
    revision=connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) \
        if inspect(connection).has_table('raijin_schema_revisions') else 0
    if not preflight(connection,mandatory=(revision or 0)>=150):metadata.create_all(connection)
    connection.engine._raijin_capacity_hierarchy_present=True


def _key(current,generation):return jobs.c.tenant_id==current['tenant_id'],jobs.c.generation==generation


def _installed(connection):
    if getattr(connection.engine,'_raijin_capacity_hierarchy_present',False):return True
    if connection.dialect.name=='sqlite':exists=connection.scalar(text("SELECT 1 FROM sqlite_master WHERE type='table' AND name=:n LIMIT 1"),dict(n=jobs.name))
    else:exists=inspect(connection).has_table(jobs.name)
    if exists:connection.engine._raijin_capacity_hierarchy_present=True;return True
    if inspect(connection).has_table('raijin_schema_revisions') and (connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) or 0)>=150:
        raise ValueError('Receipted hierarchy family is missing')
    return False


def protects(connection,current,generation,*,source_point=False):
    if not _installed(connection):return False
    return connection.execute(_reference_query(current,generation,source_point=source_point)).first() is not None


def _reference_query(current,generation,*,source_point=False):
    key=jobs.c.source_generation if source_point else jobs.c.generation
    return select(jobs.c.generation).where(jobs.c.tenant_id==current['tenant_id'],key==generation).limit(1)


def _profile(value,configured):
    if (type(value) is not dict or set(value)!={'samples','p25_mbps','effective_mbps','basis','scope'}
            or type(value['samples']) is not int or not 0<=value['samples']<=360
            or value['basis'] not in ('RUNTIME_LANE_MEASUREMENTS','PROJECT_LANE_MEASUREMENTS','DURABLE_LANE_HISTORY',
                'ACTIVE_SNAPSHOT','CONFIGURED_LIMIT','UNCAPPED_COLD_START_ESTIMATE')
            or value['scope'] not in ('RUNTIME','PROJECT','SOURCE','CONFIGURED')):raise ValueError('Unknown hierarchy profile')
    for key in ('p25_mbps','effective_mbps'):
        if type(value[key]) not in (int,float) or not math.isfinite(value[key]) or value[key]<0:raise ValueError('Invalid hierarchy rate')
    if value['effective_mbps']<=0 or configured>0 and value['effective_mbps']>configured:raise ValueError('Hierarchy ceiling changed')
    expected_scope=('RUNTIME' if value['basis']=='RUNTIME_LANE_MEASUREMENTS' else 'PROJECT' if value['basis']=='PROJECT_LANE_MEASUREMENTS'
        else 'SOURCE' if value['samples'] else 'CONFIGURED')
    if value['scope']!=expected_scope:raise ValueError('Hierarchy profile has a foreign scope')
    from app.throughput import capped_mbps,planning_mbps
    measured=value['basis'] in ('RUNTIME_LANE_MEASUREMENTS','PROJECT_LANE_MEASUREMENTS','DURABLE_LANE_HISTORY','ACTIVE_SNAPSHOT')
    if (measured and (value['p25_mbps']<=0 or value['effective_mbps']!=capped_mbps(value['p25_mbps'],configured))
            or not measured and (value['samples'] or value['p25_mbps'] or value['effective_mbps']!=planning_mbps(configured))
            or value['basis'] in ('RUNTIME_LANE_MEASUREMENTS','PROJECT_LANE_MEASUREMENTS') and not value['samples']
            or value['basis']=='DURABLE_LANE_HISTORY' and value['samples']!=1
            or value['basis']=='ACTIVE_SNAPSHOT' and value['samples']):raise ValueError('Hierarchy profile arithmetic changed')
    if not measured and value['basis']!=('CONFIGURED_LIMIT' if configured>0 else 'UNCAPPED_COLD_START_ESTIMATE'):
        raise ValueError('Hierarchy cold-start basis changed')
    return value


def _get(connection,current,generation):
    from app import console_read_models as rm
    capacity.lane._check(connection,current);capacity.sampling._hex(generation)
    r=connection.execute(select(*(func.substr(c,1,MAX_PROFILE+1).label(c.name) if c.name=='profile_json' else c for c in jobs.c))
        .where(*_key(current,generation))).mappings().first()
    if (not r or r['protocol']!=VERSION or r['root_generation']!=current['generation'] or r['state'] not in ('BUILDING','DONE','ABORTED')
            or r['mode'] not in ('RUNTIME','PROJECT','SOURCE') or r['phase'] not in ('RUNTIME','PROJECT','SOURCE','DONE')
            or (r['state']=='DONE')!=(r['phase']=='DONE') or type(r['source_version']) is not int or not 0<=r['source_version']<=current['version']):
        raise rm.ProjectionUnavailable('Hierarquia ausente ou incompatível; ponto preservado.')
    capacity.inputs._id(r['source_id']);capacity.inputs._id(r['project_id'],True);source.calibration._number(r['configured_mbps'])
    if (capacity.lane.timestamp(r['sampled_at']) is None or (r['mode']=='RUNTIME')!=(r['runtime_witness'] is not None)
            or r['mode']=='PROJECT' and r['project_id'] is None or r['mode']=='SOURCE' and r['project_id'] is not None
            or r['mode']=='SOURCE' and r['source_generation'] is None
            or r['mode']=='RUNTIME' and (r['source_generation'] is not None or r['source_error'] is not None)):
        raise ValueError('Hierarchy admission binding changed')
    if r['runtime_witness'] is not None:capacity.inputs._id(r['runtime_witness'])
    if r['source_generation'] is not None:capacity.sampling._hex(r['source_generation'])
    elif r['mode']!='RUNTIME' and not r['source_error']:raise ValueError('Unknown lower-tier admission')
    if (r['phase']!='DONE' and r['phase'] not in ({'RUNTIME':('RUNTIME',),'PROJECT':('PROJECT','SOURCE'),'SOURCE':('SOURCE',)}[r['mode']])
            or r['source_generation'] is not None and r['source_error'] is not None):raise ValueError('Hierarchy phase changed')
    raw=r['profile_json'];value=capacity.lane._load(raw,MAX_PROFILE)
    if r['state']=='DONE':
        _profile(value,r['configured_mbps'])
        if (r['mode']=='RUNTIME' and value['scope']!='RUNTIME'
                or r['mode']!='RUNTIME' and value['scope']=='RUNTIME'
                or r['mode']=='SOURCE' and value['scope']=='PROJECT'):raise ValueError('Hierarchy priority changed')
        if r['profile_sha256']!=_checksum(r,raw):raise ValueError('Hierarchy profile checksum changed')
    elif value is not None or r['profile_sha256'] is not None:raise ValueError('Unfinished hierarchy has a profile')
    return dict(r,profile=value)


def _checksum(job,raw):
    from app import console_read_models as rm
    identity={k:job[k] for k in ('tenant_id','generation','protocol','root_generation','source_id','project_id',
        'source_version','configured_mbps','mode','runtime_witness','source_generation','source_error')}
    identity.update(sampled_at=capacity.lane.timestamp(job['sampled_at']).isoformat(),profile_json=raw)
    return hashlib.sha256(rm.dumps(identity).encode()).hexdigest()


def _witness_query(current):
    t=capacity.inputs.observations
    return select(t.c.entity_id).where(t.c.tenant_id==current['tenant_id'],t.c.entity_type==capacity.inputs.RUNTIME,
        t.c.classification=='POSITIVE').order_by(t.c.observed_at.desc(),t.c.entity_id.desc()).limit(1)


def begin(connection,current,source_id,wave_ids):
    """No caller rate/project/clock: read only this applied Root transaction."""
    from app import console_read_models as rm
    from app import console_flight_capacity_prefix as prefix
    capacity.lane._check(connection,current);capacity.inputs._id(source_id)
    if rm.scopes.configuration(connection)['kind']!='ALL':raise rm.ProjectionUnavailable('Hierarquia exige cobertura global aplicada.')
    with connection.begin_nested():
        headers=list(connection.execute(select(jobs.c.protocol,jobs.c.state).where(jobs.c.tenant_id==current['tenant_id']).limit(MAX_RETAINED)))
        if len(headers)>=MAX_RETAINED or any(r.protocol!=VERSION or r.state not in ('DONE','ABORTED') for r in headers):
            raise rm.ProjectionUnavailable('Quota/owner da hierarquia impede nova admissão; pontos preservados.')
        settings=source.capture.contexts._read_live(connection,current,'runtime_settings',[1]).get(1)
        configured=source.capture.inputs.packet('runtime_settings',settings)['max_throughput_mbps']
        packet=source.capture.contexts._read_live(connection,current,'sources',[source_id]).get(source_id)
        if packet is None:raise rm.ProjectionUnavailable('Source aplicada ainda indisponível.')
        project=capacity.inputs.packet('sources',source_id,packet)['project_id']
        capacity.inputs.require_ready(connection,current,capacity.inputs.RUNTIME)
        prefix.require_known(connection,current,(capacity.inputs.RUNTIME,))
        witness=connection.scalar(_witness_query(current))
        mode='RUNTIME' if witness is not None else 'PROJECT' if project is not None else 'SOURCE'
        point=(capacity.begin(connection,current,wave_ids,scope=mode,project_id=project if mode=='PROJECT' else None,
            configured_mbps=configured) if mode!='SOURCE' else capacity.lane.begin(connection,current,wave_ids))
        parent=capacity.lane._get(connection,current,point)
        if any(w['source_id']!=source_id for w in parent['cohort']):raise ValueError('Hierarchy wave cohort contains another source')
        fallback=None;lower_error=None
        if mode!='RUNTIME':
            try:
                with connection.begin_nested():fallback=source.begin(connection,current,source_id,lane_generation=point)
            except (ValueError,KeyError,TypeError,rm.ProjectionUnavailable) as error:
                capacity.lane._check(connection,current);lower_error=type(error).__name__[:80]
                if mode=='SOURCE':raise
        connection.execute(jobs.insert().values(tenant_id=current['tenant_id'],generation=point,protocol=VERSION,
            root_generation=current['generation'],source_id=source_id,project_id=project,source_version=parent['source_version'],
            sampled_at=parent['sampled_at'],configured_mbps=configured,state='BUILDING',phase=mode,mode=mode,
            runtime_witness=witness,source_generation=fallback,source_error=lower_error,profile_json='null'))
        stamp=rm.now()
        rm._upsert(connection,rm.facts.panel_jobs,dict(tenant_id=current['tenant_id'],family=FAMILY,scope_id=0,
            queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version']),
            ('tenant_id','family','scope_id'),('queued_at','due_at','attempts','requested_version'))
        _get(connection,current,point);capacity.lane._check(connection,current)
        return point


def _bound(job,child):
    if (child['root_generation']!=job['root_generation'] or child['source_version']!=job['source_version']
            or capacity.lane.timestamp(child['sampled_at'])!=capacity.lane.timestamp(job['sampled_at'])):
        raise ValueError('Hierarchy companions belong to different points')


def _abort_source(connection,current,job):
    if job['source_generation'] is None:return
    child=source._get(connection,current,job['source_generation']);_bound(job,child)
    if child['source_id']!=job['source_id']:raise ValueError('Source fallback owner changed')
    if child['state']=='BUILDING':source._abort(connection,current,child,ValueError('unused-or-failed-hierarchy'))


def _step(connection,current,job):
    from app import console_read_models as rm
    parent=capacity.lane._get(connection,current,job['generation']);_bound(job,parent)
    if parent['state']=='ABORTED':raise ValueError('Observed companion aborted')
    profile=None
    if job['phase'] in ('RUNTIME','PROJECT'):
        child=capacity._get(connection,current,job['generation']);_bound(job,child)
        if child['scope']!=job['mode'] or child['configured_mbps']!=job['configured_mbps'] or child['project_id']!=(job['project_id'] if job['mode']=='PROJECT' else None):
            raise ValueError('Capacity companion owner changed')
        if child['state']=='ABORTED':raise ValueError('Capacity companion aborted')
        if child['state']!='DONE':return False
        profile=capacity.result(connection,current,job['generation'])['profile']
        if profile is None:
            if job['phase']=='RUNTIME':raise ValueError('Positive runtime witness lost')
            connection.execute(update(jobs).where(*_key(current,job['generation'])).values(phase='SOURCE'))
            return True
        _abort_source(connection,current,job)
    else:
        if job['mode']=='PROJECT':
            upper=capacity._get(connection,current,job['generation']);_bound(job,upper)
            if (upper['scope']!='PROJECT' or upper['project_id']!=job['project_id'] or upper['configured_mbps']!=job['configured_mbps']
                    or upper['state']!='DONE' or capacity.result(connection,current,job['generation'])['profile'] is not None):
                raise ValueError('Source fallback lacks proven project absence')
        if job['source_generation'] is None:raise rm.ProjectionUnavailable('Source fallback não pôde ser admitido: '+str(job['source_error']))
        child=source._get(connection,current,job['source_generation']);_bound(job,child)
        if child['source_id']!=job['source_id'] or child['configured_mbps']!=job['configured_mbps']:raise ValueError('Source fallback owner changed')
        if child['state']=='ABORTED':raise ValueError('Source fallback aborted')
        if child['state']!='DONE':return False
        profile=source.result(connection,current,job['source_generation'])['profile']
        profile=dict(profile,scope='SOURCE' if profile['samples'] else 'CONFIGURED')
    if parent['state']!='DONE':return False
    _profile(profile,job['configured_mbps']);raw=rm.dumps(profile)
    connection.execute(update(jobs).where(*_key(current,job['generation'])).values(
        state='DONE',phase='DONE',profile_json=raw,profile_sha256=_checksum(job,raw)))
    return True


def advance(connection,current,limit):
    from app import console_read_models as rm
    capacity.lane._check(connection,current)
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('Invalid hierarchy budget')
    active=list(connection.execute(select(jobs.c.generation,jobs.c.protocol).where(jobs.c.tenant_id==current['tenant_id'],
        jobs.c.root_generation==current['generation'],jobs.c.state=='BUILDING').order_by(jobs.c.generation).limit(2)))
    if not active:
        from app import console_flight_hierarchy_retention
        return 1,not console_flight_hierarchy_retention.supersede(connection,current),False
    if len(active)!=1 or active[0].protocol!=VERSION:raise rm.ProjectionUnavailable('Hierarquia futura/concorrente preservada.')
    try:
        with connection.begin_nested():
            job=_get(connection,current,active[0].generation);progress=_step(connection,current,job)
            capacity.lane._check(connection,current)
            return 1,False,not progress
    except (ValueError,KeyError,TypeError,OverflowError,rm.ProjectionUnavailable) as error:
        with connection.begin_nested():
            job=_get(connection,current,active[0].generation);capacity.lane._check(connection,current)
            parent=capacity.lane._get(connection,current,job['generation']);_bound(job,parent)
            if parent['state']=='BUILDING':capacity.lane.abort(connection,current,job['generation'],error)
            _abort_source(connection,current,job)
            if job['mode']!='SOURCE':
                child=capacity._get(connection,current,job['generation']);_bound(job,child)
                if child['state'] in ('CAPTURING','BUILDING'):
                    connection.execute(update(capacity.jobs).where(*capacity._key(capacity.jobs,current,job['generation'])).values(state='ABORTED',error_code=type(error).__name__[:80]))
            connection.execute(update(jobs).where(*_key(current,job['generation'])).values(state='ABORTED',error_code=type(error).__name__[:80]))
            capacity.lane._check(connection,current)
        return 1,False,False


def result(connection,current,generation,*,lease_id=None):
    from app import console_read_models as rm
    from app import console_flight_retention
    console_flight_retention.readable(connection,current,generation,lease_id)
    job=_get(connection,current,generation)
    if job['state']!='DONE':raise rm.ProjectionUnavailable('Hierarquia ainda em preparo.')
    return dict(profile=job['profile'],source_id=job['source_id'],project_id=job['project_id'],
        source_version=job['source_version'],sampled_at=job['sampled_at'],point=generation)


def diagnostics(connection,current):
    rows=list(connection.execute(select(*(c for c in jobs.c if c.name not in ('profile_json','profile_sha256')))
        .where(jobs.c.tenant_id==current['tenant_id']).order_by(jobs.c.generation).limit(MAX_RETAINED+1)).mappings())
    return dict(private_only=True,points=[dict(r) for r in rows[:MAX_RETAINED]],more=len(rows)>MAX_RETAINED)
