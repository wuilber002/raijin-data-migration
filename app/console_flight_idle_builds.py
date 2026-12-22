"""Source idle companion of one coherent observed lane, driven by the same Root.

Reuses existing typed journals with its OWN observed generation; it never
forges a source-completion context/frame/seal. Only this header authorizes its
private reads. Objects/discovery are not inputs. Public cohort/rollout and
per-build retirement remain separate from this inactive producer.
"""
import hashlib
import json

from sqlalchemy import BigInteger,Column,DateTime,Index,Integer,MetaData,String,Table,Text,func,inspect,select,text,tuple_,update

from app import console_flight_lane_builds as lane,console_flight_idle as math
from app import console_completion_contexts as contexts,console_completion_frames as frames
from app import console_completion_queue_links as links,console_completion_membership as membership
from app import console_source_completion_builds as source

VERSION=1
ATTACHED_VERSION=2
MAX_ATTACHED_SOURCES=8
FAMILY='flight-lane-idle'
MAX_CONTROL=8192
QUEUE='transfer_queue_items'
BATCH='transfer_dispatch_batches'
SEGMENT=links.KIND
KINDS=(QUEUE,BATCH,SEGMENT)
PHASES=('CAPTURE_QUEUES','CAPTURE_BATCHES','CAPTURE_LINKS','PREFIX','WAIT_LANE','WINDOWS','DONE')
COUNTS=('queue_expected','batch_expected','queue_after','batch_after','queue_seen','batch_seen','available_expected',
    'link_queue','active_queue','link_after','link_seen','prefix_seen','window_after','window_expected')
FIELDS=frozenset((*COUNTS,'frontiers','prefix_after','prefix_max','first_available','idle','skip'))
ATTACHED_FIELDS=FIELDS|frozenset(('lane_generation','window_order','turn'))
metadata=MetaData()
jobs=Table('console_flight_idle_builds',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('source_id',BigInteger,nullable=False),Column('source_version',BigInteger,nullable=False),
    Column('sampled_at',DateTime(timezone=True),nullable=False),Column('state',String(16),nullable=False),
    Column('phase',String(16),nullable=False),Column('control_json',Text,nullable=False),Column('error_code',String(80)),
    Index('ix_flight_idle_due','tenant_id','root_generation','state','generation'))


def preflight(connection,*,mandatory=False):
    inspector=inspect(connection)
    if not inspector.has_table(jobs.name):
        if mandatory:raise ValueError('Flight idle control is absent')
        return False
    actual={c['name']:c for c in inspector.get_columns(jobs.name)}
    if set(actual)!=set(jobs.c.keys()) or inspector.get_pk_constraint(jobs.name)['constrained_columns']!=[c.name for c in jobs.primary_key]:
        raise ValueError('Flight idle control is incompatible')
    for c in jobs.c:
        a=actual[c.name];compatible=isinstance(a['type'],type(c.type))
        if isinstance(c.type,BigInteger) and connection.dialect.name=='sqlite':compatible=isinstance(a['type'],Integer)
        if isinstance(c.type,String) and not isinstance(c.type,Text):compatible=compatible and a['type'].length==c.type.length
        if isinstance(c.type,DateTime) and connection.dialect.name=='postgresql':compatible=compatible and a['type'].timezone
        if not compatible or a['nullable']!=c.nullable:raise ValueError('Flight idle field is incompatible')
    indices={i['name']:i['column_names'] for i in inspector.get_indexes(jobs.name)}
    if any(indices.get(i.name)!=[c.name for c in i.columns] for i in jobs.indexes):raise ValueError('Flight idle index is incompatible')
    return True


def install(connection):
    revision=connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) \
        if inspect(connection).has_table('raijin_schema_revisions') else 0
    if not preflight(connection,mandatory=(revision or 0)>=117):metadata.create_all(connection)


def _key(table,current,generation):
    return table.c.tenant_id==current['tenant_id'],table.c.generation==generation


def _binding(job):
    return dict(tenant=job['tenant_id'],root_generation=job['root_generation'],source_version=job['source_version'],
        point=job['generation'],source_id=job['source_id'],sampled_at=lane.timestamp(job['sampled_at']).isoformat())


def _get(connection,current,generation,*,retirement_lease=None):
    from app import console_read_models as rm
    lane._check(connection,current);math._hex(generation)
    from app import console_flight_retention
    console_flight_retention.readable(connection,current,generation,retirement_lease)
    row=connection.execute(select(*(func.substr(c,1,MAX_CONTROL+1).label(c.name) if c.name=='control_json' else c for c in jobs.c))
        .where(*_key(jobs,current,generation))).mappings().first()
    try:
        if (not row or row['protocol'] not in (VERSION,ATTACHED_VERSION)
                or row['root_generation']!=current['generation']
                or row['state'] not in ('CAPTURING','BUILDING','DONE','ABORTED') or row['phase'] not in PHASES
                or (row['state']=='DONE')!=(row['phase']=='DONE')):raise ValueError('Invalid idle build')
        math.context(_binding(row))
        if row['source_version']>current['version']:raise ValueError('Idle version exceeds Root point')
        cur=lane._load(row['control_json'],MAX_CONTROL)
        expected_fields=FIELDS if row['protocol']==VERSION else ATTACHED_FIELDS
        if type(cur) is not dict or set(cur)!=expected_fields or type(cur['skip']) is not bool \
                or type(cur['frontiers']) is not dict or set(cur['frontiers'])!=set(KINDS):raise ValueError('Invalid idle control')
        if row['protocol']==ATTACHED_VERSION:
            math._hex(cur['lane_generation'])
            math._count(cur['turn'])
            order=cur['window_order']
            if order is not None:
                if type(order) is not list or len(order)!=3:
                    raise ValueError('Invalid attached idle window cursor')
                math.lane._stamp(order[0],required=True)
                math.lane._stamp(order[1],required=True)
                math.lane._id(order[2])
            if cur['lane_generation']==row['generation']:
                raise ValueError('Attached idle cannot own its parent lane identity')
        for key in COUNTS:math._count(cur[key])
        for value in cur['frontiers'].values():math._count(value)
        if (cur['queue_seen']>cur['queue_expected'] or cur['batch_seen']>cur['batch_expected']
                or cur['available_expected']>cur['queue_seen'] or cur['prefix_seen']>cur['available_expected']
                or cur['link_seen']>cur['queue_seen']
                or cur['window_after']>cur['window_expected']
                or cur['queue_after']>cur['frontiers'][QUEUE] or cur['batch_after']>cur['frontiers'][BATCH]
                or cur['link_queue']>cur['frontiers'][QUEUE] or cur['active_queue']>cur['frontiers'][QUEUE]
                or cur['link_after']>cur['frontiers'][SEGMENT]):raise ValueError('Idle cursor exceeds frozen coverage')
        if cur['prefix_after'] is not None:
            if type(cur['prefix_after']) is not list or len(cur['prefix_after'])!=2:raise ValueError('Invalid idle prefix cursor')
            math.lane._stamp(cur['prefix_after'][0],required=True);math.lane._id(cur['prefix_after'][1])
        for field in ('prefix_max','first_available'):math.lane._stamp(cur[field])
        if cur['idle'] is not None:
            state=math.checkpoint(cur['idle'])
            if state['context']!=math.context(_binding(row)) or state['windows']!=cur['window_after']:
                raise ValueError('Idle output belongs to another point')
        if row['state']=='DONE' and (cur['idle'] is None or not cur['idle']['sealed'] or cur['window_after']!=cur['window_expected']):
            raise ValueError('Incomplete idle cannot claim completion')
        if row['state']=='CAPTURING' and (row['phase'] not in PHASES[:3] or cur['skip']):
            raise ValueError('Invalid idle capture phase')
        if row['state']=='BUILDING' and row['phase'] not in PHASES[3:-1]:raise ValueError('Invalid idle fold phase')
        phase=PHASES.index(row['phase'])
        if not cur['skip'] and (phase>=1 and cur['queue_seen']!=cur['queue_expected']
                or phase>=2 and cur['batch_seen']!=cur['batch_expected']
                or phase>=3 and (cur['link_seen']!=cur['queue_seen'] or cur['active_queue'])
                or phase>=4 and cur['prefix_seen']!=cur['available_expected']):
            raise ValueError('Incomplete idle input phase')
        if (cur['skip'] and any(cur[k] for k in COUNTS if k not in ('window_after','window_expected'))
                or bool(cur['prefix_seen'])!=(cur['prefix_after'] is not None)
                or (cur['idle'] is not None)!=(row['phase'] in ('WINDOWS','DONE'))):
            raise ValueError('Invalid idle phase binding')
        return dict(row,control=cur)
    except (ValueError,TypeError,KeyError,OverflowError,RecursionError) as error:
        raise rm.ProjectionUnavailable('Ponto de ociosidade incompatível; dados preservados.') from error


def _save(connection,current,job,**fields):
    raw=lane._json(job['control'],MAX_CONTROL)
    connection.execute(update(jobs).where(*_key(jobs,current,job['generation'])).values(control_json=raw,**fields))


def _active(connection,current,state):
    return list(connection.execute(select(jobs.c.generation,jobs.c.protocol).where(jobs.c.tenant_id==current['tenant_id'],
        jobs.c.root_generation==current['generation'],jobs.c.state==state)
        .order_by(jobs.c.generation).limit(MAX_ATTACHED_SOURCES+2)))


def _select_active(candidates):
    attached=[job for job in candidates if job['protocol']==ATTACHED_VERSION]
    if attached and len(attached)!=len(candidates):
        raise ValueError('Legacy and attached idle work cannot share one head')
    return (min(attached,key=lambda value:(value['control']['turn'],
                                           value['generation']))
            if attached else candidates[0])


def attached_generation(lane_generation,source_id):
    """Stable private identity for one source companion of a shared lane."""
    math._hex(lane_generation);math.lane._id(source_id)
    return hashlib.sha256(
        ('flight-idle\0'+lane_generation+'\0'+str(source_id)).encode('ascii')
    ).hexdigest()[:32]


def attached_admission_available(connection,current):
    """Whether a shared lane may atomically enroll its idle companions.

    The Root lock held by the caller makes this check and ``begin_attached``
    one serialized admission decision.  Existing protocol-1 work is allowed
    to finish; it is never displaced by the private multi-source experiment.
    """
    from app import console_read_models as rm
    lane._check(connection,current)
    active=_active(connection,current,'CAPTURING')+_active(
        connection,current,'BUILDING')
    if (len(active)>MAX_ATTACHED_SOURCES
            or any(row.protocol not in (VERSION,ATTACHED_VERSION)
                   for row in active)):
        raise rm.ProjectionUnavailable(
            'Ponto de ociosidade desconhecido foi preservado.')
    return not active


def _source_count(connection,current,kind,identity):
    from app import console_read_models as rm
    c=rm.cells
    query=select(c.c.dimension,func.substr(c.c.metrics_json,1,4097)).where(c.c.tenant_id==current['tenant_id'],
        c.c.scope_type=='source',c.c.scope_id==identity)
    query=query.where(c.c.dimension>='queue',c.c.dimension<'queuf') if kind==QUEUE else query.where(c.c.dimension=='report:'+BATCH)
    rows=list(connection.execute(query.order_by(c.c.dimension).limit(65)))
    if len(rows)>64:raise rm.ProjectionUnavailable('Estados da fila excedem o contrato.')
    total=0
    for dimension,raw in rows:
        value=lane._load(raw,4096)
        if type(value) is not dict or type(value.get('objects')) is not int or not 1<=value['objects']<2**63 \
                or value.get('invalid_objects',0) or kind==QUEUE and not dimension.startswith('queue:'):
            raise rm.ProjectionUnavailable('Contagem da ociosidade incompatível.')
        total+=value['objects']
    if total==0 and connection.execute(select(membership.rows.c.entity_id).where(
            membership.rows.c.tenant_id==current['tenant_id'],membership.rows.c.entity_type==kind,
            membership.rows.c.source_id==identity).order_by(membership.rows.c.entity_id).limit(1)).first():
        raise rm.ProjectionUnavailable('Contagem da ociosidade ainda em preparo.')
    return math._count(total)


def begin(connection,current,source_id,wave_ids):
    from app import console_read_models as rm
    lane._check(connection,current);math.lane._id(source_id)
    with connection.begin_nested():
        if _active(connection,current,'CAPTURING') or _active(connection,current,'BUILDING'):
            raise rm.ProjectionUnavailable('Outro ponto de ociosidade está em preparo.')
        if connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id==current['tenant_id'],
                rm.ledger.c.entity_type=='sources',rm.ledger.c.entity_id==source_id)) is None:
            raise rm.ProjectionUnavailable('Source sem metadados aplicados.')
        generation=lane.begin(connection,current,wave_ids);parent=lane._get(connection,current,generation)
        if any(w['source_id']!=source_id for w in parent['cohort']):raise ValueError('Idle requires exactly one selected source')
        skip=not any(w['expected'] for w in parent['cohort'])
        if not skip and not links.ready(connection,current):raise rm.ProjectionUnavailable('Ociosidade aguarda vínculos globais completos.')
        frontiers=dict(parent['frontiers'])
        frontiers[BATCH]=connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type==BATCH).order_by(rm.ledger.c.entity_id.desc()).limit(1)) or 0
        frontiers={kind:frontiers[kind] for kind in KINDS}
        cur=dict.fromkeys(COUNTS,0)
        cur.update(frontiers=frontiers,prefix_after=None,prefix_max=None,first_available=None,idle=None,skip=skip)
        if not skip:
            cur.update(queue_expected=_source_count(connection,current,QUEUE,source_id),
                batch_expected=_source_count(connection,current,BATCH,source_id))
        connection.execute(jobs.insert().values(tenant_id=current['tenant_id'],generation=generation,protocol=VERSION,
            root_generation=current['generation'],source_id=source_id,source_version=parent['source_version'],sampled_at=parent['sampled_at'],
            state='BUILDING' if skip else 'CAPTURING',phase='WAIT_LANE' if skip else 'CAPTURE_QUEUES',control_json=lane._json(cur,MAX_CONTROL)))
        stamp=rm.now()
        rm._upsert(connection,rm.facts.panel_jobs,dict(tenant_id=current['tenant_id'],family=FAMILY,scope_id=0,
            queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version']),
            ('tenant_id','family','scope_id'),('queued_at','due_at','requested_version'))
        _get(connection,current,generation)
        return generation


def begin_attached(connection,current,lane_generation):
    """Start one source companion at the exact point of a shared private lane.

    The caller must invoke this in the same transaction that creates the lane,
    before ordinary Root writes can pass its copy-on-write hooks.  No second
    lane is created and the existing protocol-1 producer remains resumable.
    """
    from app import console_read_models as rm
    lane._check(connection,current);math._hex(lane_generation)
    with connection.begin_nested():
        if not attached_admission_available(connection,current):
            raise rm.ProjectionUnavailable('Outro ponto de ociosidade está em preparo.')
        parent=lane._get(connection,current,lane_generation)
        if (parent['protocol']!=2 or parent['state']!='BUILDING'
                or parent['phase']!='CAPTURE'):
            raise rm.ProjectionUnavailable('Lane compartilhada não aceita novo companion de ociosidade.')
        sources=sorted({wave['source_id'] for wave in parent['cohort']})
        if not sources or len(sources)>MAX_ATTACHED_SOURCES:
            raise ValueError('Invalid attached idle source cohort')
        if any(connection.scalar(select(rm.ledger.c.entity_id).where(
                rm.ledger.c.tenant_id==current['tenant_id'],
                rm.ledger.c.entity_type=='sources',
                rm.ledger.c.entity_id==source_id)) is None for source_id in sources):
            raise rm.ProjectionUnavailable('Source sem metadados aplicados.')
        if (any(wave['expected'] for wave in parent['cohort'])
                and not links.ready(connection,current)):
            raise rm.ProjectionUnavailable('Ociosidade aguarda vínculos globais completos.')
        frontiers=dict(parent['frontiers'])
        frontiers[BATCH]=connection.scalar(select(rm.ledger.c.entity_id).where(
            rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type==BATCH)
            .order_by(rm.ledger.c.entity_id.desc()).limit(1)) or 0
        frontiers={kind:frontiers[kind] for kind in KINDS}
        output={}
        for source_id in sources:
            generation=attached_generation(lane_generation,source_id)
            selected=[wave for wave in parent['cohort']
                      if wave['source_id']==source_id]
            skip=not any(wave['expected'] for wave in selected)
            cur=dict.fromkeys(COUNTS,0)
            cur.update(frontiers=frontiers,prefix_after=None,prefix_max=None,
                first_available=None,idle=None,skip=skip,
                lane_generation=lane_generation,window_order=None,turn=0)
            if not skip:
                cur.update(queue_expected=_source_count(
                    connection,current,QUEUE,source_id),
                    batch_expected=_source_count(
                    connection,current,BATCH,source_id))
            connection.execute(jobs.insert().values(
                tenant_id=current['tenant_id'],generation=generation,
                protocol=ATTACHED_VERSION,
                root_generation=current['generation'],source_id=source_id,
                source_version=parent['source_version'],
                sampled_at=parent['sampled_at'],
                state='BUILDING' if skip else 'CAPTURING',
                phase='WAIT_LANE' if skip else 'CAPTURE_QUEUES',
                control_json=lane._json(cur,MAX_CONTROL)))
            output[source_id]=generation
        stamp=rm.now()
        rm._upsert(connection,rm.facts.panel_jobs,
            dict(tenant_id=current['tenant_id'],family=FAMILY,scope_id=0,
                 queued_at=stamp,due_at=stamp,attempts=0,
                 requested_version=current['version']),
            ('tenant_id','family','scope_id'),
            ('queued_at','due_at','requested_version'))
        for generation in output.values():
            _get(connection,current,generation)
        return output


def _abort(connection,current,generation,error):
    connection.execute(update(jobs).where(*_key(jobs,current,generation),
        jobs.c.protocol.in_((VERSION,ATTACHED_VERSION)),
        jobs.c.root_generation==current['generation'],jobs.c.state.in_(('CAPTURING','BUILDING')))
        .values(state='ABORTED',error_code=type(error).__name__[:80]))


def _observe_one(connection,current,generation,changes,previous):
    try:
        with connection.begin_nested():
            job=_get(connection,current,generation)
            for kind in (QUEUE,BATCH):
                ids=[i for k,i in changes if k==kind and i<=job['control']['frontiers'][kind]]
                saved=contexts._rows(connection,current,generation,kind,ids)
                values={i:lane._load(previous[kind,i],contexts._ledger_bound(kind)) if previous.get((kind,i)) is not None else None
                    for i in ids if i not in saved}
                contexts._store(connection,current,generation,kind,values)
            ids=[i for k,i in changes if k==SEGMENT and i<=job['control']['frontiers'][SEGMENT]]
            saved=links._stored(connection,current,generation,ids)
            old=links._stored(connection,current,links.LIVE,[i for i in ids if i not in saved])
            values=[dict(old[i],generation=generation) if i in old else dict(tenant_id=current['tenant_id'],generation=generation,
                segment_id=i,protocol=links.VERSION,present=False,valid=True,queue_id=None,started_at=None,
                root_generation=None,ceiling_id=None) for i in ids if i not in saved]
            if values:connection.execute(links.rows.insert(),values)
            lane._check(connection,current)
    except Exception as error:_abort(connection,current,generation,error)


def observe(connection,current,changes,previous):
    if not any(kind in KINDS for kind,_ in changes):return
    rows=_active(connection,current,'CAPTURING')
    if not rows:return
    known={VERSION,ATTACHED_VERSION}
    if len(rows)>MAX_ATTACHED_SOURCES or any(row.protocol not in known for row in rows):
        # Preserve future rows, but invalidate every known capture before the
        # operational replacement can make its first-image proof stale.
        for row in rows:
            if row.protocol in known:
                _abort(connection,current,row.generation,
                       ValueError('Ambiguous idle capture ownership'))
        return
    for row in rows:
        _observe_one(connection,current,row.generation,changes,previous)


def _capture(connection,current,job,kind,limit):
    cur=job['control'];field='queue_after' if kind==QUEUE else 'batch_after';after=cur[field];t=contexts.copies;m=membership.rows
    old=list(connection.scalars(select(t.c.entity_id).where(*_key(t,current,job['generation']),t.c.entity_type==kind,
        t.c.source_id==job['source_id'],t.c.entity_id>after).order_by(t.c.entity_id).limit(limit)))
    live=list(connection.scalars(select(m.c.entity_id).where(m.c.tenant_id==current['tenant_id'],m.c.entity_type==kind,
        m.c.source_id==job['source_id'],m.c.entity_id>after,m.c.entity_id<=cur['frontiers'][kind]).order_by(m.c.entity_id).limit(limit)))
    ids=sorted(set(old+live))[:limit];saved=contexts._rows(connection,current,job['generation'],kind,ids)
    missing=[i for i in ids if i not in saved]
    values=contexts._read_live(connection,current,kind,missing)
    contexts._store(connection,current,job['generation'],kind,{i:values.get(i) for i in missing})
    saved=contexts._rows(connection,current,job['generation'],kind,ids)
    for identity in ids:
        if saved[identity]['source_id'] not in (None,job['source_id']):continue
        packet=contexts._decode(saved[identity],kind)
        if packet is None:continue
        value=contexts.inputs.packet(kind,packet)
        if value['source_id']!=job['source_id']:continue
        if saved[identity]['member']:raise ValueError('Idle source input replayed')
        connection.execute(update(t).where(*_key(t,current,job['generation']),t.c.entity_type==kind,t.c.entity_id==identity).values(member=True))
        cur['queue_seen' if kind==QUEUE else 'batch_seen']+=1
        if kind==QUEUE:
            available=lane.timestamp(value['available_at']);cur['available_expected']+=int(available is not None)
            connection.execute(source.queues.insert().values(tenant_id=current['tenant_id'],generation=job['generation'],
                queue_id=identity,protocol=source.VERSION,available_at=available,attempts=0,links_done=False,
                max_segment_at=None,prefix_ready=False,prefix_max_segment_at=None))
        else:
            frames._store(connection,current,job,kind,{identity:dict(protocol=1,valid=True,source_id=value['source_id'],
                wave_id=value['wave_id'],queue_item_id=None,started_at=lane.timestamp(value['started_at']),completed_at=None,bytes_transferred=None)})
    if ids:cur[field]=ids[-1]
    done=len(ids)<limit
    if done and cur['queue_seen' if kind==QUEUE else 'batch_seen']!=cur['queue_expected' if kind==QUEUE else 'batch_expected']:
        raise ValueError('Idle source membership incomplete at EOF')
    _save(connection,current,job,phase=('CAPTURE_BATCHES' if kind==QUEUE else 'CAPTURE_LINKS') if done else job['phase'])
    return max(1,len(ids))


def _reverse(connection,current,job,limit):
    cur=job['control'];q=source.queues
    if not cur['active_queue']:
        row=connection.execute(select(q).where(*_key(q,current,job['generation']),q.c.queue_id>cur['link_queue'])
            .order_by(q.c.queue_id).limit(1)).mappings().first()
        if row is None:
            if cur['link_seen']!=cur['queue_expected'] or source._queue_bad(connection,current,job['generation']):
                raise ValueError('Idle source dependencies are incomplete')
            _save(connection,current,job,state='BUILDING',phase='PREFIX');return 1
        cur.update(active_queue=row['queue_id'],link_after=0)
    else:row=connection.execute(select(q).where(*_key(q,current,job['generation']),q.c.queue_id==cur['active_queue'])).mappings().one()
    if row['protocol']!=source.VERSION or row['links_done']:raise ValueError('Invalid idle queue dependency cursor')
    ids=[]
    if row['available_at'] is not None:
        for point in (links.LIVE,job['generation']):
            ids+=list(connection.scalars(select(links.rows.c.segment_id).where(*links._key(current,point),
                links.rows.c.queue_id==row['queue_id'],links.rows.c.segment_id>cur['link_after'],
                links.rows.c.segment_id<=cur['frontiers'][SEGMENT]).order_by(links.rows.c.segment_id).limit(limit)))
        ids=sorted(set(ids))[:limit]
    old=links._stored(connection,current,job['generation'],ids)
    live=links._stored(connection,current,links.LIVE,[i for i in ids if i not in old])
    maximum=lane.timestamp(row['max_segment_at'])
    for identity in ids:
        value=links._decode(old.get(identity) or live[identity])
        if value is not None and value['queue_id']==row['queue_id']:
            maximum=max(maximum,value['started_at']) if maximum is not None else value['started_at']
    if live:connection.execute(links.rows.insert(),[dict(r,generation=job['generation']) for r in live.values()])
    done=len(ids)<limit
    connection.execute(update(q).where(*_key(q,current,job['generation']),q.c.queue_id==row['queue_id'])
        .values(max_segment_at=maximum,links_done=done))
    if done:
        cur.update(link_queue=row['queue_id'],active_queue=0,link_after=0)
        cur['link_seen']+=1
    elif ids:cur['link_after']=ids[-1]
    _save(connection,current,job)
    return max(1,len(ids))


def _prefix(connection,current,job,limit):
    cur=job['control'];t=source.queues
    if source._queue_bad(connection,current,job['generation']):raise ValueError('Idle reverse inputs incomplete')
    query=select(t).where(*_key(t,current,job['generation']),t.c.available_at.is_not(None))
    if cur['prefix_after'] is not None:
        from sqlalchemy import tuple_
        query=query.where(tuple_(t.c.available_at,t.c.queue_id)>(lane.timestamp(cur['prefix_after'][0]),cur['prefix_after'][1]))
    rows=list(connection.execute(query.order_by(t.c.available_at,t.c.queue_id).limit(limit)).mappings())
    maximum=lane.timestamp(cur['prefix_max'])
    for row in rows:
        if row['protocol']!=source.VERSION or not row['links_done'] or row['prefix_ready']:raise ValueError('Invalid idle availability prefix')
        start=lane.timestamp(row['max_segment_at'])
        if start is not None:maximum=max(start,maximum) if maximum is not None else start
        available=lane.timestamp(row['available_at']).isoformat()
        if cur['first_available'] is None:cur['first_available']=available
        cur.update(prefix_after=[available,row['queue_id']],prefix_max=maximum.isoformat() if maximum else None)
        cur['prefix_seen']+=1
        connection.execute(update(t).where(*_key(t,current,job['generation']),t.c.queue_id==row['queue_id'])
            .values(prefix_ready=True,prefix_max_segment_at=maximum))
    done=len(rows)<limit
    if done and cur['prefix_seen']!=cur['available_expected']:raise ValueError('Idle prefix lost source queues')
    _save(connection,current,job,phase='WAIT_LANE' if done else 'PREFIX')
    return max(1,len(rows))


def _wait(connection,current,job):
    parent_generation=(job['generation'] if job['protocol']==VERSION
                       else job['control']['lane_generation'])
    parent=lane._get(connection,current,parent_generation)
    if parent['source_version']!=job['source_version'] or lane.timestamp(parent['sampled_at'])!=lane.timestamp(job['sampled_at']) \
            or (all(w['source_id']!=job['source_id'] for w in parent['cohort'])
                if job['protocol']==ATTACHED_VERSION
                else any(w['source_id']!=job['source_id'] for w in parent['cohort'])):
        raise ValueError('Idle parent point changed')
    if parent['state']=='ABORTED':
        _abort(connection,current,job['generation'],ValueError('Parent aborted'));return 1
    if parent['state']!='DONE':return 1
    cur=job['control'];cur['window_expected']=parent['cursor']['merged']
    if (job['protocol']==VERSION and cur['skip']
            and cur['window_expected']):
        raise ValueError('Nonempty observed lane without idle capture')
    cur['idle']=math.empty(_binding(job),cur['first_available'])
    _save(connection,current,job,phase='WINDOWS')
    return 1


def _windows(connection,current,job,limit):
    cur=job['control'];t=lane.intervals
    if not cur['skip'] and (source._queue_bad(connection,current,job['generation']) or connection.execute(
            select(source.queues.c.queue_id).where(*_key(source.queues,current,job['generation']),source.PREFIX_MISSING).limit(1)).first()):
        raise ValueError('Idle prefix incomplete')
    parent_generation=(job['generation'] if job['protocol']==VERSION
                       else cur['lane_generation'])
    query=select(t.c.entity_id,t.c.protocol,t.c.source_id,t.c.started_at,t.c.completed_at,
        func.substr(t.c.payload_json,1,lane.MAX_STATE+1)).where(
            *_key(t,current,parent_generation),t.c.kind=='MERGED')
    cursor=cur['window_after']
    if job['protocol']==ATTACHED_VERSION:
        query=query.where(t.c.source_id==job['source_id'])
        if cur['window_order'] is not None:
            start,end,identity=cur['window_order']
            query=query.where(tuple_(t.c.started_at,t.c.completed_at,t.c.entity_id)>
                              tuple_(lane.timestamp(start),lane.timestamp(end),identity))
        query=query.order_by(t.c.started_at,t.c.completed_at,t.c.entity_id)
    else:
        query=query.where(t.c.entity_id>cursor).order_by(t.c.entity_id)
    rows=list(connection.execute(query.limit(limit)))
    identities=[row[0] for row in rows]
    if job['protocol']==VERSION:
        if identities!=list(range(cur['window_after']+1,
                                  cur['window_after']+len(rows)+1)):
            raise ValueError('Observed idle windows are not contiguous')
    else:
        orders=[(lane.timestamp(row[3]),lane.timestamp(row[4]),row[0])
                for row in rows]
        saved=(tuple((lane.timestamp(cur['window_order'][0]),
                      lane.timestamp(cur['window_order'][1]),
                      cur['window_order'][2]))
               if cur['window_order'] is not None else None)
        if (len(identities)!=len(set(identities))
                or orders!=sorted(set(orders))
                or saved is not None and orders and orders[0]<=saved):
            raise ValueError('Attached idle window cursor is incompatible')
    windows=[];probes=[];last=lane.timestamp(cur['idle']['last_end_at'])
    for _id,protocol,owner,start,end,raw in rows:
        value=lane.windows._interval(lane._load(raw,lane.MAX_STATE))
        if protocol!=lane.VERSION or owner!=job['source_id'] or value['source_id']!=owner \
                or lane.timestamp(value['start_at'])!=lane.timestamp(start) or lane.timestamp(value['end_at'])!=lane.timestamp(end):
            raise ValueError('Observed idle window header disagrees')
        start,end=lane.timestamp(start),lane.timestamp(end)
        windows.append(dict(source_id=owner,start_at=start.isoformat(),end_at=end.isoformat()))
        if last is not None and int(max(0,(start-last).total_seconds())):
            maximum=connection.scalar(select(source.queues.c.prefix_max_segment_at).where(
                *_key(source.queues,current,job['generation']),source.queues.c.available_at<=last,source.queues.c.prefix_ready.is_(True))
                .order_by(source.queues.c.available_at.desc(),source.queues.c.queue_id.desc()).limit(1))
            pending=maximum is not None and lane.timestamp(maximum)>=start;identity=None;packet=None
            if pending:
                b=frames.copies
                found=connection.execute(select(b).where(*_key(b,current,job['generation']),b.c.entity_type==BATCH,
                    b.c.source_id==owner,b.c.present.is_(True),b.c.started_at>=start).order_by(b.c.started_at,b.c.entity_id).limit(1)).mappings().first()
                if found:
                    frames._validate(found,BATCH);identity=found['entity_id']
                    saved=contexts._rows(connection,current,job['generation'],BATCH,[identity])[identity]
                    packet=contexts._decode(saved,BATCH)
                    body=contexts.inputs.packet(BATCH,packet)
                    if body['source_id']!=owner or lane.timestamp(body['started_at'])!=lane.timestamp(found['started_at']):
                        raise ValueError('Frozen idle decision disagrees')
            probes.append(dict(point=job['generation'],left_at=last.isoformat(),right_at=start.isoformat(),
                pending=pending,batch_id=identity,batch=packet))
        last=end
    cur['idle']=math.advance(cur['idle'],windows,probes)['checkpoint']
    if rows:
        if job['protocol']==VERSION:cur['window_after']=rows[-1][0]
        else:
            identity,_protocol,_owner,start,end,_raw=rows[-1]
            cur['window_order']=[lane.timestamp(start).isoformat(),
                                 lane.timestamp(end).isoformat(),identity]
            cur['window_after']+=len(rows)
    done=len(rows)<limit
    if done:
        if job['protocol']==ATTACHED_VERSION:
            cur['window_expected']=cur['window_after']
        if cur['window_after']!=cur['window_expected']:raise ValueError('Idle lost observed windows at EOF')
        cur['idle']=math.seal(cur['idle'])
    _save(connection,current,job,state='DONE' if done else 'BUILDING',phase='DONE' if done else 'WINDOWS')
    return max(1,len(rows))


def advance(connection,current,limit):
    lane._check(connection,current)
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('Invalid idle Root budget')
    active=_active(connection,current,'CAPTURING') or _active(connection,current,'BUILDING')
    if not active:return 1,True
    if (len(active)>MAX_ATTACHED_SOURCES
            or any(row.protocol not in (VERSION,ATTACHED_VERSION)
                   for row in active)):
        raise ValueError('Unknown idle work is preserved')
    with connection.begin_nested():
        candidates=[_get(connection,current,row.generation) for row in active]
        job=_select_active(candidates)
        used=({'CAPTURE_QUEUES':lambda c,s,j,n:_capture(c,s,j,QUEUE,n),
            'CAPTURE_BATCHES':lambda c,s,j,n:_capture(c,s,j,BATCH,n),'CAPTURE_LINKS':_reverse,'PREFIX':_prefix,
            'WAIT_LANE':lambda c,s,j,n:_wait(c,s,j),'WINDOWS':_windows}[job['phase']])(connection,current,job,min(limit,lane.MAX_PAGE))
        lane._check(connection,current)
        saved=_get(connection,current,job['generation'])
        if saved['protocol']==ATTACHED_VERSION:
            saved['control']['turn']+=1
            _save(connection,current,saved)
            saved=_get(connection,current,job['generation'])
        done=not (_active(connection,current,'CAPTURING')
                  or _active(connection,current,'BUILDING'))
        return used,done


def result(connection,current,generation,*,lease_id=None):
    from app import console_read_models as rm
    job=_get(connection,current,generation,retirement_lease=lease_id)
    if job['state']!='DONE':raise rm.ProjectionUnavailable('Ociosidade ainda em preparo.')
    return dict(idle_breakdown=math.result(job['control']['idle']),sampled_at=lane.timestamp(job['sampled_at']),
        source_version=job['source_version'],source_id=job['source_id'])


def attached_results(connection,current,lane_generation):
    """Return the complete per-source companions of one immutable lane."""
    parent=lane._get(connection,current,lane_generation)
    if parent['protocol']!=2:
        raise ValueError('Attached idle requires a forecast lane')
    output=[]
    for source_id in sorted({wave['source_id'] for wave in parent['cohort']}):
        generation=attached_generation(lane_generation,source_id)
        job=_get(connection,current,generation)
        if (job['protocol']!=ATTACHED_VERSION
                or job['control']['lane_generation']!=lane_generation
                or job['source_id']!=source_id
                or job['source_version']!=parent['source_version']
                or lane.timestamp(job['sampled_at'])!=lane.timestamp(parent['sampled_at'])):
            raise ValueError('Attached idle point disagrees with its lane')
        output.append(result(connection,current,generation))
    return output
