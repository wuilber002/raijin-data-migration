"""Protocol2 capacity capture: paid frozen temporal prefixes, never full history.

The temporal merge advances only through the part proved by BOTH bounded
streams. Old COW images shadow live rows by identity, including ABSENT holes,
source/time moves and deletes. No anti-join, OFFSET or filtered-history scan.
All mutations/checkpoints remain owned by the existing Root transaction.
"""
from sqlalchemy import select,tuple_,union_all

from app import console_flight_capacity_inputs as inputs
from app import console_flight_capacity_sampling as sampling

FIELDS={'prefix_after','prefix_count','prefix_member_after','prefix_source','prefix_work'}
MAX_WORK=100000


def _owner():
    from app import console_flight_capacity_builds
    return console_flight_capacity_builds


def empty(scope):
    return dict(prefix_after=None,prefix_count=0,prefix_member_after=0,
        prefix_source=0 if scope=='RUNTIME' else None,prefix_work=0)


def require_known(connection,current,kinds):
    """Indexed constant-size guards; no all-history validation in a request."""
    from app import console_read_models as rm
    if 'sources' in kinds and connection.execute(select(inputs.owners.c.source_id).where(
            inputs.owners.c.tenant_id==current['tenant_id'],inputs.owners.c.valid.is_(False))
            .order_by(inputs.owners.c.source_id).limit(1)).first():
        raise rm.ProjectionUnavailable('Pertencimento aplicado incompatível; ponto não iniciado.')
    for kind in kinds:
        if kind=='sources':continue
        if connection.execute(_unknown_query(current,kind)).first():
            raise rm.ProjectionUnavailable('Medições aplicadas incompatíveis; ponto não iniciado.')


def _unknown_query(current,kind):
    # Two index ranges, not NOT IN with a potentially unbounded filter.
    t=inputs.observations
    base=(t.c.tenant_id==current['tenant_id'],t.c.entity_type==kind)
    return union_all(select(t.c.entity_id).where(*base,t.c.classification<'POSITIVE'),
        select(t.c.entity_id).where(*base,t.c.classification>'POSITIVE')).limit(1)


def validate(job,cur):
    owner=_owner()
    for key in ('prefix_count','prefix_member_after','prefix_work'):sampling._count(cur[key])
    if (cur['prefix_count']>=sampling.MAX_SAMPLES or cur['prefix_work']>MAX_WORK
            or cur['prefix_count']>min(cur['rows'],cur['prefix_work'])
            or cur['prefix_count'] and cur['prefix_after'] is None
            or cur['prefix_after'] is not None and not cur['prefix_work']):
        raise ValueError('Frozen prefix exceeds admission')
    if cur['prefix_after'] is not None:sampling._cursor(cur['prefix_after'])
    if job['phase']=='OWNERS':
        if job['scope']!='PROJECT' or cur['kind']!=0 or cur['prefix_member_after'] or cur['prefix_work']:
            raise ValueError('Invalid prefix owner phase')
    elif job['phase'] in ('PREFIX_MEMBER','PREFIX'):
        if cur['kind']!=(0 if job['scope']=='RUNTIME' else 1) or cur['after']:
            raise ValueError('Invalid prefix stream phase')
        if job['phase']=='PREFIX_MEMBER' and job['scope']!='PROJECT':raise ValueError('Runtime has no owner streams')
    elif cur['kind']!=len(owner._kinds(job)):
        raise ValueError('Prefix journal has not been sealed')
    if (job['scope']=='RUNTIME' and cur['prefix_member_after']
            or job['scope']=='PROJECT' and cur['prefix_member_after']>cur['frontiers']['sources']):
        raise ValueError('Prefix membership exceeds opening frontier')
    if job['phase']=='PREFIX':
        if job['scope']=='RUNTIME':
            if type(cur['prefix_source']) is not int or cur['prefix_source']!=0 or cur['prefix_member_after']:
                raise ValueError('Runtime prefix is source-filtered')
        elif inputs._id(cur['prefix_source'])!=cur['prefix_member_after']:
            raise ValueError('Prefix source does not match frozen membership')
    elif cur['prefix_source'] is not None or cur['prefix_after'] is not None or cur['prefix_count']:
        raise ValueError('Temporal cursor outside its capture phase')


def _owners_query(current,job,*,copied,limit):
    owner=_owner();t=owner.copies if copied else inputs.owners
    identity=t.c.entity_id if copied else t.c.source_id
    predicates=[t.c.tenant_id==current['tenant_id'],t.c.project_id==job['project_id'],
        identity>job['control']['after'],identity<=job['control']['frontiers']['sources']]
    if copied:predicates.extend((t.c.generation==job['generation'],t.c.entity_type=='sources',t.c.present.is_(True)))
    return select(identity).where(*predicates).order_by(identity).limit(limit)


def _owners(connection,current,job,limit):
    owner=_owner();cur=job['control']
    copied=list(connection.scalars(_owners_query(current,job,copied=True,limit=limit)))
    live=list(connection.scalars(_owners_query(current,job,copied=False,limit=limit)))
    ids=sorted(set(copied+live))[:limit]
    owner._store(connection,current,job,'sources',ids)
    if ids:cur['after']=ids[-1]
    else:cur.update(kind=1,after=0)
    owner._save(connection,current,job,phase='OWNERS' if ids else 'PREFIX_MEMBER')
    return max(1,len(ids))


def _captured(connection,current,job):
    owner=_owner();cur=job['control']
    cur.update(kind=len(owner._kinds(job)),after=0,prefix_after=None,prefix_count=0,prefix_source=None,
        active_source=0 if job['scope']=='RUNTIME' else None)
    owner._save(connection,current,job,state='BUILDING',phase='SAMPLES' if job['scope']=='RUNTIME' else 'MEMBER')


def _member(connection,current,job):
    owner=_owner();cur=job['control'];t=owner.copies
    row=connection.execute(select(t.c.entity_id,t.c.protocol).where(*owner._key(t,current,job['generation']),
        t.c.entity_type=='sources',t.c.project_id==job['project_id'],t.c.present.is_(True),
        t.c.entity_id>cur['prefix_member_after']).order_by(t.c.entity_id).limit(1)).first()
    if row is None:_captured(connection,current,job)
    else:
        if row.protocol!=owner.VERSION:raise ValueError('Unknown frozen prefix owner')
        cur.update(prefix_member_after=inputs._id(row.entity_id),prefix_source=row.entity_id)
        owner._save(connection,current,job,phase='PREFIX')
    return 1


def _query(current,job,*,copied,limit):
    """Exact bounded SQL used by the producer and EXPLAIN regression tests."""
    owner=_owner();cur=job['control'];t=owner.copies if copied else inputs.observations
    stream=cur['prefix_source'];kind=inputs.RUNTIME if stream==0 else inputs.SOURCE
    predicates=[t.c.tenant_id==current['tenant_id'],t.c.entity_type==kind]
    if copied:predicates.extend((t.c.generation==job['generation'],t.c.present.is_(True)))
    else:predicates.append(t.c.classification=='POSITIVE')
    # Runtime is its own global stream: avoid a source_id residual filter.
    if stream!=0:predicates.append(t.c.source_id==stream)
    if cur['prefix_after'] is not None:
        predicates.append(tuple_(t.c.observed_at,t.c.entity_id)<(
            owner.lane.timestamp(cur['prefix_after'][0]),cur['prefix_after'][1]))
    return select(t).where(*predicates).order_by(t.c.observed_at.desc(),t.c.entity_id.desc()).limit(limit)


def _packet(row,job,*,copied):
    owner=_owner();stream=job['control']['prefix_source']
    kind=inputs.RUNTIME if stream==0 else inputs.SOURCE
    if row['protocol']!=(owner.VERSION if copied else inputs.VERSION):raise ValueError('Unknown prefix observation protocol')
    packet=inputs._packet(kind,dict(id=row['entity_id'],source_id=row['source_id'],
        observed_at=owner.lane.timestamp(row['observed_at']).isoformat(),mbps=row['mbps']))
    if packet['mbps']<=0 or stream!=0 and packet['source_id']!=stream:
        raise ValueError('Invalid prefix positive observation')
    return packet


def _prefix(connection,current,job,limit):
    owner=_owner();cur=job['control'];kind=inputs.RUNTIME if job['scope']=='RUNTIME' else inputs.SOURCE
    count=min(limit,sampling.MAX_SAMPLES-cur['prefix_count'])
    live=list(connection.execute(_query(current,job,copied=False,limit=count)).mappings())
    old=list(connection.execute(_query(current,job,copied=True,limit=count)).mappings())
    shadows=set(connection.scalars(select(owner.copies.c.entity_id).where(
        *owner._key(owner.copies,current,job['generation']),owner.copies.c.entity_type==kind,
        owner.copies.c.entity_id.in_([r['entity_id'] for r in live])))) if live else set()
    pages=([_packet(row,job,copied=False) for row in live],[_packet(row,job,copied=True) for row in old])
    if any(p['id']>cur['frontiers'][kind] for p in pages[1]):raise ValueError('Frozen image exceeds opening frontier')
    # Never advance past a stream's last fetched key until it proves EOF.
    # Shadowed live keys still bound progress: jumping to a much older COW
    # key could skip as-yet-unread live observations in between.
    bounds=[sampling._key(page[-1]) for page in pages if len(page)==count]
    boundary=max(bounds) if bounds else None
    candidates=[p for p in pages[0] if p['id']<=cur['frontiers'][kind] and p['id'] not in shadows]+pages[1]
    candidates=sorted((p for p in candidates if boundary is None or sampling._key(p)>=boundary),key=sampling._key,reverse=True)
    if len({p['id'] for p in candidates})!=len(candidates):raise ValueError('Duplicate frozen prefix image')
    chosen=candidates[:count]
    work=max(1,len(live),len(old),len(chosen))
    if cur['prefix_work']+work>MAX_WORK:raise owner.CapacityQuotaExceeded('Frozen prefix work quota exceeded')
    owner._store(connection,current,job,kind,[p['id'] for p in chosen])
    cur['prefix_work']+=work;cur['prefix_count']+=len(chosen)
    eof=not bounds and len(candidates)<=count
    if cur['prefix_count']==sampling.MAX_SAMPLES or eof:
        if job['scope']=='RUNTIME':_captured(connection,current,job)
        else:
            cur.update(prefix_after=None,prefix_count=0,prefix_source=None)
            owner._save(connection,current,job,phase='PREFIX_MEMBER')
    else:
        key=sampling._key(chosen[-1]) if len(chosen)==count else boundary
        if key is None:raise ValueError('Frozen prefix made no bounded progress')
        cur['prefix_after']=[key[0].isoformat(),key[1]]
        owner._save(connection,current,job)
    return work


def advance(connection,current,job,limit):
    if job['protocol']!=_owner().PREFIX_VERSION:raise ValueError('Unknown prefix owner')
    return (_owners(connection,current,job,limit) if job['phase']=='OWNERS' else
        _member(connection,current,job) if job['phase']=='PREFIX_MEMBER' else _prefix(connection,current,job,limit))
