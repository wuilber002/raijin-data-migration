"""Root-owned source-history calibration with automatic same-point live basis.

An explicit private admission creates history and live capture together. It
never attaches current rates/settings to an older point. No public hierarchy,
HTTP/startup writer, extra worker or fallback around incomplete coverage.
"""
import math
from datetime import timedelta

from sqlalchemy import (BigInteger,Boolean,Column,DateTime,Float,Index,Integer,MetaData,
    String,Table,inspect,select,text,tuple_,update)

from app import console_flight_live_inputs as live,console_flight_lane_builds as lane
from app import console_source_series_inputs as capture,console_flight_source_capacity as calibration

VERSION=1
FAMILY='flight-source-basis'
MAX_PAGE=8
MAX_ROWS=100000
MAX_WORK=100000
MAX_RETAINED=8
metadata=MetaData()
jobs=Table('console_flight_capacity_bases',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('source_id',BigInteger,nullable=False),Column('source_version',BigInteger,nullable=False),
    Column('sampled_at',DateTime(timezone=True),nullable=False),Column('configured_mbps',Float,nullable=False),
    Column('state',String(16),nullable=False),Column('phase',String(16),nullable=False),
    Column('frontier',BigInteger,nullable=False),Column('after_at',DateTime(timezone=True)),
    Column('after_id',BigInteger,nullable=False),Column('copies_count',BigInteger,nullable=False),
    Column('read_work',BigInteger,nullable=False),Column('seen',BigInteger,nullable=False),
    Column('live_sum',Float,nullable=False),Column('error_code',String(80)),
    Index('ix_flight_basis_due','tenant_id','root_generation','state','generation'))
copies=Table('console_flight_basis_images',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('entity_id',BigInteger,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('present',Boolean,nullable=False),Column('source_id',BigInteger),
    Column('progress_at',DateTime(timezone=True)),Column('mbps',Float),
    Index('ix_flight_basis_time','tenant_id','generation','source_id','present','progress_at','entity_id'))


class BasisQuotaExceeded(ValueError):pass


def preflight(connection,*,mandatory=False):
    i=inspect(connection);found=[i.has_table(t.name) for t in metadata.sorted_tables]
    if not any(found) and not mandatory:return False
    if not all(found):raise ValueError('Frozen live basis is absent or partial')
    for t in metadata.sorted_tables:
        actual={c['name']:c for c in i.get_columns(t.name)}
        if set(actual)!=set(t.c.keys()) or i.get_pk_constraint(t.name)['constrained_columns']!=[c.name for c in t.primary_key]:
            raise ValueError('Frozen live basis shape is incompatible')
        for c in t.c:
            a=actual[c.name];ok=isinstance(a['type'],type(c.type))
            if isinstance(c.type,BigInteger) and connection.dialect.name=='sqlite':ok=isinstance(a['type'],Integer)
            if isinstance(c.type,String):ok=ok and a['type'].length==c.type.length
            if isinstance(c.type,DateTime) and connection.dialect.name=='postgresql':ok=ok and a['type'].timezone
            if not ok or a['nullable']!=c.nullable:raise ValueError('Frozen live basis field is incompatible')
        indices={v['name']:v for v in i.get_indexes(t.name)}
        if any(indices.get(x.name,{}).get('column_names')!=[c.name for c in x.columns]
                or indices.get(x.name,{}).get('unique') for x in t.indexes):raise ValueError('Frozen live basis index is incompatible')
    return True


def install(connection):
    revision=connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) \
        if inspect(connection).has_table('raijin_schema_revisions') else 0
    if not preflight(connection,mandatory=(revision or 0)>=149):metadata.create_all(connection)
    connection.engine._raijin_live_basis_present=True


def _key(t,current,generation):return t.c.tenant_id==current['tenant_id'],t.c.generation==generation


def _get(connection,current,generation):
    from app import console_read_models as rm
    lane._check(connection,current)
    if not rm.completion_texts._hex(generation):raise ValueError('Invalid frozen basis point')
    r=connection.execute(select(jobs).where(*_key(jobs,current,generation))).mappings().first()
    if (not r or r['protocol']!=VERSION or r['root_generation']!=current['generation']
            or r['state'] not in ('BUILDING','DONE','ABORTED') or r['phase'] not in ('LIVE','HISTORY','CALIBRATION','DONE')
            or (r['state']=='DONE')!=(r['phase']=='DONE')):raise rm.ProjectionUnavailable('Base congelada incompatível; preservada.')
    live._id(r['source_id'])
    for field in ('source_version','frontier','after_id','copies_count','read_work','seen'):
        if type(r[field]) is not int or not 0<=r[field]<2**63:raise ValueError('Invalid frozen basis counter')
    if (r['source_version']>current['version'] or r['copies_count']>MAX_ROWS or r['read_work']>MAX_WORK
            or r['seen']>min(r['copies_count'],r['read_work']) or bool(r['after_at'])!=bool(r['after_id'])
            or r['phase']=='LIVE' and r['seen'] and r['after_at'] is None
            or r['after_at'] is not None and not r['read_work'] or lane.timestamp(r['sampled_at']) is None
            or type(r['live_sum']) not in (int,float) or not math.isfinite(r['live_sum'])):raise ValueError('Invalid frozen basis checkpoint')
    calibration._number(r['configured_mbps'])
    if r['after_at'] is not None and lane.timestamp(r['after_at'])<lane.timestamp(r['sampled_at'])-timedelta(seconds=120):
        raise ValueError('Frozen live cursor predates its window')
    return dict(r)


def _parent(connection,current,job):
    p=capture._get(connection,current,job['generation'])
    if (p['source_id']!=job['source_id'] or p['source_version']!=job['source_version']
            or lane.timestamp(p['sampled_at'])!=lane.timestamp(job['sampled_at']) or p['state']=='ABORTED'):
        raise ValueError('History and live basis do not share a valid point')
    return p


def _headers(current):
    return select(jobs.c.generation,jobs.c.protocol).where(jobs.c.tenant_id==current['tenant_id']).order_by(jobs.c.generation).limit(MAX_RETAINED)


def _enroll(connection,current,point,settings):
    from app import console_read_models as rm
    lane._check(connection,current)
    if connection.info.get('console_live_basis_admission')!=(connection.get_transaction(),current['tenant_id'],point['generation']):
        raise ValueError('Live basis requires the history admission transaction')
    if (point['state']!='CAPTURING' or point['source_version']!=current['version']
            or point['root_generation']!=current['generation']):raise ValueError('Live basis cannot adopt an older point')
    retained=list(connection.execute(_headers(current)))
    if any(r.protocol!=VERSION for r in retained):raise rm.ProjectionUnavailable('Retenção futura de bases; preservada.')
    if len(retained)>=MAX_RETAINED:raise BasisQuotaExceeded('Frozen basis retained-point quota exceeded')
    if connection.execute(select(jobs.c.generation).where(jobs.c.tenant_id==current['tenant_id'],jobs.c.state=='BUILDING').limit(1)).first():
        raise rm.ProjectionUnavailable('Outra base de capacidade está em preparo.')
    live.require_ready(connection,current)
    for source in (point['source_id'],None):
        if connection.execute(live._invalid_query(current,source)).first():raise rm.ProjectionUnavailable('Progresso live incompatível para esta source.')
    configured=capture.inputs.packet('runtime_settings',settings)['max_throughput_mbps']
    frontier=connection.scalar(select(live.rows.c.entity_id).where(live.rows.c.tenant_id==current['tenant_id'])
        .order_by(live.rows.c.entity_id.desc()).limit(1)) or 0
    connection.execute(jobs.insert().values(tenant_id=current['tenant_id'],generation=point['generation'],protocol=VERSION,
        root_generation=current['generation'],source_id=point['source_id'],source_version=point['source_version'],sampled_at=point['sampled_at'],
        configured_mbps=configured,state='BUILDING',phase='LIVE',frontier=frontier,after_at=None,after_id=0,
        copies_count=0,read_work=0,seen=0,live_sum=0.))
    stamp=rm.now()
    rm._upsert(connection,rm.facts.panel_jobs,dict(tenant_id=current['tenant_id'],family=FAMILY,scope_id=0,
        queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version']),
        ('tenant_id','family','scope_id'),('queued_at','due_at','attempts','requested_version'))
    lane._check(connection,current)


def begin(connection,current,source,*,lane_generation=None):
    """Explicit private admission; automatic runtime limit, no caller live rate."""
    with connection.begin_nested():
        p=capture.begin(connection,current,source,with_live_basis=True,lane_generation=lane_generation)
        return _get(connection,current,p['generation'])['generation']


def _store(connection,current,job,ids):
    saved=list(connection.execute(select(copies).where(*_key(copies,current,job['generation']),copies.c.entity_id.in_(ids))).mappings()) if ids else []
    for r in saved:_image(r,job)
    missing=sorted(set(ids)-{r['entity_id'] for r in saved})
    if not missing:return
    if job['copies_count']+len(missing)>MAX_ROWS:raise BasisQuotaExceeded('Frozen live image quota exceeded')
    previous={r['entity_id']:r for r in connection.execute(select(live.rows).where(live.rows.c.tenant_id==current['tenant_id'],live.rows.c.entity_id.in_(missing))).mappings()}
    output=[];cutoff=lane.timestamp(job['sampled_at'])-timedelta(seconds=120)
    for identity in missing:
        old=previous.get(identity);member=False
        if old is not None:
            if old['protocol']!=live.VERSION:raise ValueError('Unknown live before-image protocol')
            if old['source_id']==job['source_id']:
                if old['classification']!='VALID':raise ValueError('Invalid live before-image')
                _live_value(old);member=lane.timestamp(old['progress_at'])>=cutoff
            elif old['classification'] not in ('VALID','INVALID'):raise ValueError('Unknown live before-image class')
        output.append(dict(tenant_id=current['tenant_id'],generation=job['generation'],entity_id=identity,protocol=VERSION,
            present=member,source_id=job['source_id'] if member else None,
            progress_at=old['progress_at'] if member else None,mbps=old['mbps'] if member else None))
    connection.execute(copies.insert(),output);job['copies_count']+=len(output)


def _live_value(row):
    live._id(row['entity_id']);live._id(row['source_id'])
    if (lane.timestamp(row['progress_at']) is None or type(row['mbps']) not in (int,float)
            or not math.isfinite(row['mbps']) or not row['mbps']):raise ValueError('Unknown live observation')


def _image(row,job):
    if row['protocol']!=VERSION or type(row['present']) is not bool:raise ValueError('Unknown live image protocol')
    if row['present']:
        _live_value(row)
        if row['source_id']!=job['source_id'] or lane.timestamp(row['progress_at'])<lane.timestamp(job['sampled_at'])-timedelta(seconds=120):
            raise ValueError('Foreign live image')
    elif any(row[k] is not None for k in ('source_id','progress_at','mbps')):raise ValueError('Invalid live tombstone')


def _save(connection,current,job,**fields):
    connection.execute(update(jobs).where(*_key(jobs,current,job['generation'])).values(
        **{k:job[k] for k in ('after_at','after_id','copies_count','read_work','seen','live_sum')},**fields))


def _abort(connection,current,job,error):
    from app import console_read_models as rm
    connection.execute(update(jobs).where(*_key(jobs,current,job['generation']),jobs.c.protocol==VERSION,
        jobs.c.root_generation==current['generation'],jobs.c.state=='BUILDING').values(state='ABORTED',error_code=type(error).__name__[:80]))
    try:
        p=_parent(connection,current,job)
        if p['state'] in ('CAPTURING','CERTIFYING'):capture.abort(connection,current,job['generation'],error)
    except (ValueError,KeyError,rm.ProjectionUnavailable):pass  # Do not repair a foreign capture head.
    r=connection.execute(select(calibration.jobs.c.protocol,calibration.jobs.c.state).where(*calibration._key(calibration.jobs,current,job['generation']))).first()
    if r and r.protocol==calibration.MANAGED_VERSION and r.state=='BUILDING':calibration.abort_managed(connection,current,job['generation'])


def observe(connection,current,changes):
    if not any(k=='objects' for k,_i in changes):return
    if not _installed(connection):return
    active=list(connection.execute(select(jobs.c.generation,jobs.c.protocol).where(jobs.c.tenant_id==current['tenant_id'],
        jobs.c.root_generation==current['generation'],jobs.c.state=='BUILDING',jobs.c.phase=='LIVE').limit(2)))
    if not active:return
    if len(active)!=1 or active[0].protocol!=VERSION:
        from app import console_read_models as rm
        raise rm.ProjectionUnavailable('Base futura/concorrente preservada.')
    job=_get(connection,current,active[0].generation)
    try:
        with connection.begin_nested():
            ids=[i for k,i in changes if k=='objects' and i<=job['frontier']]
            old={r.entity_id:r.source_id for r in connection.execute(select(live.rows.c.entity_id,live.rows.c.source_id).where(
                live.rows.c.tenant_id==current['tenant_id'],live.rows.c.entity_id.in_(ids)))} if ids else {}
            ids=[i for i in ids if old.get(i)==job['source_id'] or (changes['objects',i] or {}).get('s')==job['source_id']]
            _store(connection,current,job,ids);_save(connection,current,job);lane._check(connection,current)
    except Exception as error:
        # A normal applied update must not overtake an unrecorded first image.
        # The Root caller still owns rollback of its ordinary data transaction.
        _abort(connection,current,job,error)


def _query(current,job,*,copied,limit):
    t=copies if copied else live.rows
    predicates=[t.c.tenant_id==current['tenant_id'],t.c.source_id==job['source_id'],
        t.c.progress_at>=lane.timestamp(job['sampled_at'])-timedelta(seconds=120)]
    predicates.extend((t.c.generation==job['generation'],t.c.present.is_(True)) if copied else (t.c.classification=='VALID',))
    if job['after_at'] is not None:predicates.append(tuple_(t.c.progress_at,t.c.entity_id)>(lane.timestamp(job['after_at']),job['after_id']))
    return select(t).where(*predicates).order_by(t.c.progress_at,t.c.entity_id).limit(limit)


def _time_key(row):return lane.timestamp(row['progress_at']),row['entity_id']


def _live_page(connection,current,job,limit):
    pages=[list(connection.execute(_query(current,job,copied=copied,limit=limit)).mappings()) for copied in (False,True)]
    for row in pages[0]:
        if row['protocol']!=live.VERSION:raise ValueError('Unknown live input protocol')
        _live_value(row)
    for row in pages[1]:_image(row,job)
    shadow=set(connection.scalars(select(copies.c.entity_id).where(*_key(copies,current,job['generation']),
        copies.c.entity_id.in_([r['entity_id'] for r in pages[0]])))) if pages[0] else set()
    bounds=[_time_key(page[-1]) for page in pages if len(page)==limit]
    boundary=min(bounds) if bounds else None
    candidates=[r for r in pages[0] if r['entity_id']<=job['frontier'] and r['entity_id'] not in shadow]+pages[1]
    candidates=sorted((r for r in candidates if boundary is None or _time_key(r)<=boundary),key=_time_key)
    if any(r['entity_id']>job['frontier'] for r in pages[1]) or len({r['entity_id'] for r in candidates})!=len(candidates):raise ValueError('Invalid frozen live membership')
    selected=candidates[:limit];used=max(1,len(pages[0]),len(pages[1]),len(selected))
    if job['read_work']+used>MAX_WORK:raise BasisQuotaExceeded('Frozen live work quota exceeded')
    _store(connection,current,job,[r['entity_id'] for r in selected])
    total=job['live_sum']
    for row in selected:total+=row['mbps']
    if not math.isfinite(total):raise ValueError('Unrepresentable live aggregate')
    job.update(live_sum=total,seen=job['seen']+len(selected),read_work=job['read_work']+used)
    eof=not bounds and len(candidates)<=limit
    if not eof:
        key=_time_key(selected[-1]) if len(selected)==limit else boundary
        if key is None:raise ValueError('Live capture made no bounded progress')
        job.update(after_at=key[0],after_id=key[1])
    _save(connection,current,job,phase='HISTORY' if eof else 'LIVE')
    return used


def _basis(job):
    return dict(tenant=job['tenant_id'],root_generation=job['root_generation'],version=job['source_version'],
        point=job['generation'],source_id=job['source_id'],configured_mbps=job['configured_mbps'],live_mbps=max(0.,job['live_sum']))


def advance(connection,current,limit):
    from app import console_read_models as rm
    lane._check(connection,current)
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('Invalid frozen basis budget')
    active=list(connection.execute(select(jobs.c.generation,jobs.c.protocol).where(jobs.c.tenant_id==current['tenant_id'],
        jobs.c.root_generation==current['generation'],jobs.c.state=='BUILDING').order_by(jobs.c.generation).limit(2)))
    if not active:
        from app import console_flight_source_retention
        return 1,not console_flight_source_retention.supersede(connection,current)
    if len(active)!=1 or active[0].protocol!=VERSION:raise rm.ProjectionUnavailable('Base futura/concorrente preservada.')
    try:
        with connection.begin_nested():
            job=_get(connection,current,active[0].generation);parent=_parent(connection,current,job);limit=min(limit,MAX_PAGE)
            if job['phase']=='LIVE':used=_live_page(connection,current,job,limit)
            elif job['phase']=='HISTORY':
                if parent['state']!='SEALED':used=max(1,capture.advance(connection,current,job['generation'],limit=limit))
                else:
                    calibration.begin(connection,current,job['generation'],_basis(job),managed=True)
                    _save(connection,current,job,phase='CALIBRATION');used=1
            else:
                child=calibration._get(connection,current,job['generation'])
                if child['protocol']!=calibration.MANAGED_VERSION or child['source_id']!=job['source_id'] or child['source_version']!=job['source_version'] \
                        or lane.timestamp(child['sampled_at'])!=lane.timestamp(job['sampled_at']):raise ValueError('Calibration belongs to another point')
                if child['state']=='DONE':_save(connection,current,job,state='DONE',phase='DONE');used=1
                else:used=calibration.advance_generation(connection,current,job['generation'],limit,managed=True)[0]
            lane._check(connection,current);_get(connection,current,job['generation'])
            return used,False
    except (ValueError,KeyError,TypeError,OverflowError,rm.ProjectionUnavailable) as error:
        with connection.begin_nested():
            job=_get(connection,current,active[0].generation);lane._check(connection,current)
            _abort(connection,current,job,error);lane._check(connection,current)
        return 1,False


def result(connection,current,generation,*,lease_id=None):
    from app import console_read_models as rm
    from app import console_flight_retention
    console_flight_retention.readable(connection,current,generation,lease_id)
    job=_get(connection,current,generation)
    if job['state']!='DONE':raise rm.ProjectionUnavailable('Capacidade da source ainda indisponível.')
    _parent(connection,current,job)
    child=calibration._get(connection,current,generation)
    if (child['protocol']!=calibration.MANAGED_VERSION or child['source_id']!=job['source_id']
            or child['source_version']!=job['source_version'] or lane.timestamp(child['sampled_at'])!=lane.timestamp(job['sampled_at'])
            or child['data']['configured']!=job['configured_mbps'] or child['data']['live']!=max(0.,job['live_sum'])):
        raise rm.ProjectionUnavailable('Calibração e base não correspondem ao mesmo ponto.')
    return dict(basis=_basis(job),sampled_at=job['sampled_at'],profile=calibration.result(connection,current,generation,lease_id=lease_id)['profile'])


def _installed(connection):
    if not getattr(connection.engine,'_raijin_live_basis_present',False):
        if connection.dialect.name=='sqlite':exists=connection.scalar(text("SELECT 1 FROM sqlite_master WHERE type='table' AND name=:n LIMIT 1"),dict(n=jobs.name))
        else:exists=inspect(connection).has_table(jobs.name)
        if not exists:
            # Old unreceipted standalone fixtures/known <=148 only.
            if inspect(connection).has_table('raijin_schema_revisions') and (connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) or 0)>=149:
                raise ValueError('Receipted live basis family is missing')
            return False
        connection.engine._raijin_live_basis_present=True
    return True


def protects(connection,current,generation):
    """A co-owner prevents the older throughput collector deleting its input."""
    if not _installed(connection):return False
    return connection.execute(select(jobs.c.generation).where(*_key(jobs,current,generation))).first() is not None


def diagnostics(connection,current):
    rows=list(connection.execute(select(jobs).where(jobs.c.tenant_id==current['tenant_id'])
        .order_by(jobs.c.generation).limit(MAX_RETAINED+1)).mappings())
    return dict(protocol=VERSION,private_only=True,points=[dict(r) for r in rows[:MAX_RETAINED]],more=len(rows)>MAX_RETAINED)
