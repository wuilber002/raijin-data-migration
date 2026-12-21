"""Frozen ready-queue membership in the existing coherent lane Root build.

Capacity is a REQUIRED same-Root input, never calculated by a GET or replaced
with a guessed rate. This module does not yet provide the capacity producer or
public board admission/rollout. V1 observed-only builds remain byte-compatible.
"""
from sqlalchemy import (BigInteger,Boolean,Column,DateTime,Index,Integer,MetaData,String,Table,Text,
    func,inspect,select,text,tuple_)

from app import console_flight_lane_builds as builds,console_flight_queue_inputs as inputs
from app import console_flight_queue_projection as projection
from app.console_read_facts import timestamp

VERSION=1
BUILD_VERSION=2
MAX_CURSOR=2*1024**2
EPOCH=timestamp('1970-01-01T00:00:00+00:00')
metadata=MetaData()
rows=Table('console_flight_queue_frames',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('entity_id',BigInteger,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('present',Boolean,nullable=False),Column('wave_id',BigInteger),Column('projectable',Boolean,nullable=False),
    Column('priority_order',BigInteger,nullable=False),Column('expires_unknown',Boolean,nullable=False),
    Column('expires_order_at',DateTime(timezone=True),nullable=False),Column('available_unknown',Boolean,nullable=False),
    Column('available_order_at',DateTime(timezone=True),nullable=False),Column('payload_json',Text,nullable=False),
    Index('ix_flight_queue_wave','tenant_id','generation','wave_id','entity_id'),
    Index('ix_flight_queue_priority','tenant_id','generation','projectable','priority_order','expires_unknown',
        'expires_order_at','available_unknown','available_order_at','entity_id'))


def preflight(connection,*,mandatory=False):
    # Same strict type/index checks as the observed family; do not create an
    # index over a populated live or historical queue to make this possible.
    inspector=inspect(connection)
    if not inspector.has_table(rows.name):
        if mandatory:raise ValueError('Frozen queue family is absent')
        return False
    actual={c['name']:c for c in inspector.get_columns(rows.name)}
    if set(actual)!=set(rows.c.keys()) or inspector.get_pk_constraint(rows.name)['constrained_columns']!=[c.name for c in rows.primary_key]:
        raise ValueError('Frozen queue shape is incompatible')
    for expected in rows.c:
        field=actual[expected.name];compatible=isinstance(field['type'],type(expected.type))
        if isinstance(expected.type,BigInteger) and connection.dialect.name=='sqlite':compatible=isinstance(field['type'],Integer)
        if isinstance(expected.type,String) and not isinstance(expected.type,Text):compatible=compatible and field['type'].length==expected.type.length
        if isinstance(expected.type,DateTime) and connection.dialect.name=='postgresql':compatible=compatible and field['type'].timezone
        if not compatible or field['nullable']!=expected.nullable:raise ValueError('Frozen queue field is incompatible')
    indices={i['name']:i['column_names'] for i in inspector.get_indexes(rows.name)}
    if any(indices.get(i.name)!=[c.name for c in i.columns] for i in rows.indexes):raise ValueError('Frozen queue index is incompatible')
    return True


def install(connection):
    inspector=inspect(connection)
    revision=connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) \
        if inspector.has_table('raijin_schema_revisions') else 0
    if not preflight(connection,mandatory=(revision or 0)>=114):metadata.create_all(connection)


def begin(connection,current,wave_ids,basis):
    """Private owner must provide exact frozen rates/names at this Root point."""
    if (type(basis) is not dict or set(basis)!={'tenant','generation','version','configured_mbps','rates','waves'}
            or basis['tenant']!=current['tenant_id'] or basis['generation']!=current['generation']
            or type(basis['version']) is not int or basis['version']!=current['version']):
        raise ValueError('Forecast capacity basis belongs to another Root point')
    with connection.begin_nested():
        generation=builds.begin(connection,current,wave_ids)
        job=builds._get(connection,current,generation)
        forecast=projection.empty(job['sampled_at'],basis['waves'],basis['rates'],basis['configured_mbps'])
        descriptions={w[0]:w for w in forecast['waves']}
        if set(descriptions)!={w['id'] for w in job['cohort']}:raise ValueError('Forecast wave cohort is incomplete')
        for wave in job['cohort']:
            if descriptions[wave['id']][1]!=wave['source_id']:raise ValueError('Forecast source ownership disagrees')
            wave.update(name=descriptions[wave['id']][2],queue_expected=inputs.count(connection,current,wave['id']))
        job['protocol']=BUILD_VERSION;job['cursor'].update(queue_order=None,queue_seen=0,queue_ready=0,forecast=forecast)
        builds._save(connection,current,job,protocol=BUILD_VERSION)
        builds._get(connection,current,generation)
        return generation


def _key(current,generation):return rows.c.tenant_id==current['tenant_id'],rows.c.generation==generation


def _read(connection,current,job,ids):
    found={}
    if not ids:return found
    for row in connection.execute(select(*(func.substr(c,1,inputs.MAX_PACKET+1).label(c.name)
            if c.name=='payload_json' else c for c in rows.c)).where(*_key(current,job['generation']),rows.c.entity_id.in_(ids))).mappings():
        if row['protocol']!=VERSION or type(row['present']) is not bool:raise ValueError('Invalid frozen queue protocol')
        value=builds._load(row['payload_json'],inputs.MAX_PACKET)
        if value is None:
            if row['present'] or row['wave_id'] is not None or row['projectable']:raise ValueError('Absent queue has content')
        else:
            value=projection.item(value)
            key=projection.order_key(value)
            if (not row['present'] or value['id']!=row['entity_id'] or value['wave_id']!=row['wave_id']
                    or row['projectable']!=projection.eligible(value,job['sampled_at'])
                    or tuple((row['priority_order'],row['expires_unknown'],timestamp(row['expires_order_at']),
                        row['available_unknown'],timestamp(row['available_order_at']),row['entity_id']))!=key):
                raise ValueError('Frozen queue priority or membership disagrees')
        found[row['entity_id']]=value
    return found


def _store(connection,current,job,values):
    selected={w['id'] for w in job['cohort']};output=[]
    for identity,raw in values.items():
        value=None
        if raw is not None and raw.get('w') in selected:
            packet=inputs.packet(raw,identity);value=projection.item({k:packet[k] for k in projection.ITEM})
        key=projection.order_key(value) if value is not None else (0,True,EPOCH,True,EPOCH,identity)
        output.append(dict(tenant_id=current['tenant_id'],generation=job['generation'],entity_id=identity,protocol=VERSION,
            present=value is not None,wave_id=value['wave_id'] if value else None,
            projectable=projection.eligible(value,job['sampled_at']) if value else False,
            priority_order=key[0],expires_unknown=key[1],expires_order_at=key[2],available_unknown=key[3],available_order_at=key[4],
            payload_json=builds._json(value,inputs.MAX_PACKET)))
    if output:connection.execute(rows.insert(),output)


def observe(connection,current,job,changes,previous):
    ids=[identity for kind,identity in changes if kind==inputs.KIND and identity<=job['frontiers'][inputs.KIND]]
    saved=_read(connection,current,job,ids)
    values={identity:builds._load(previous[inputs.KIND,identity],builds.lane.MAX_LEDGER)
        if previous.get((inputs.KIND,identity)) is not None else None for identity in ids if identity not in saved}
    _store(connection,current,job,values)


def capture(connection,current,job,limit):
    from app import console_read_models as rm
    cursor=job['cursor'];cohort=job['cohort']
    if cursor['wave']==len(cohort):
        cursor.update(wave=0,after=0,seen=0);builds._save(connection,current,job,phase='FIRST');return 1
    wave=cohort[cursor['wave']];live=builds.membership.rows
    old=list(connection.scalars(select(rows.c.entity_id).where(*_key(current,job['generation']),rows.c.wave_id==wave['id'],
        rows.c.entity_id>cursor['after']).order_by(rows.c.entity_id).limit(limit)))
    ids=list(connection.scalars(select(live.c.entity_id).where(live.c.tenant_id==current['tenant_id'],live.c.entity_type==inputs.KIND,
        live.c.wave_id==wave['id'],live.c.entity_id>cursor['after'],live.c.entity_id<=job['frontiers'][inputs.KIND])
        .order_by(live.c.entity_id).limit(limit)))
    ids=sorted(set(old+ids))[:limit];found=_read(connection,current,job,ids)
    missing=[i for i in ids if i not in found]
    if missing:
        values={identity:builds._load(raw,builds.lane.MAX_LEDGER) for identity,raw in connection.execute(select(rm.ledger.c.entity_id,
            func.substr(rm.ledger.c.payload_json,1,builds.lane.MAX_LEDGER+1)).where(rm.ledger.c.tenant_id==current['tenant_id'],
                rm.ledger.c.entity_type==inputs.KIND,rm.ledger.c.entity_id.in_(missing)))}
        _store(connection,current,job,{i:values.get(i) for i in missing});found.update(_read(connection,current,job,missing))
    cursor['seen']+=sum(v is not None and v['wave_id']==wave['id'] for v in found.values())
    cursor['queue_ready']+=sum(v is not None and v['wave_id']==wave['id'] and projection.eligible(v,job['sampled_at']) for v in found.values())
    if ids:cursor['after']=ids[-1]
    if len(ids)<limit:
        if cursor['seen']!=wave['queue_expected']:raise rm.ProjectionUnavailable('Pertencimento congelado da fila incompleto no EOF.')
        cursor.update(wave=cursor['wave']+1,after=0,seen=0)
    builds._save(connection,current,job)
    return max(1,len(ids))


def advance(connection,current,job,limit):
    from app import console_read_models as rm
    cursor=job['cursor'];query=select(rows.c.entity_id).where(*_key(current,job['generation']),rows.c.projectable.is_(True))
    if cursor['queue_order'] is not None:
        p,e,et,a,at,identity=cursor['queue_order']
        query=query.where(tuple_(rows.c.priority_order,rows.c.expires_unknown,rows.c.expires_order_at,
            rows.c.available_unknown,rows.c.available_order_at,rows.c.entity_id)>tuple_(p,e,timestamp(et),a,timestamp(at),identity))
    ids=list(connection.scalars(query.order_by(rows.c.priority_order,rows.c.expires_unknown,rows.c.expires_order_at,
        rows.c.available_unknown,rows.c.available_order_at,rows.c.entity_id).limit(limit)))
    values=_read(connection,current,job,ids)
    unit=projection.advance(cursor['forecast'],[values[i] for i in ids]);closed=unit['runs'];cursor['forecast']=unit['checkpoint']
    cursor['queue_seen']+=len(ids)
    if ids:cursor['queue_order']=projection._saved_order(projection.order_key(values[ids[-1]]))
    if len(ids)<limit:
        if cursor['queue_seen']!=cursor['queue_ready']:raise rm.ProjectionUnavailable('Prévia da fila perdeu itens elegíveis antes do EOF.')
        unit=projection.seal(cursor['forecast']);closed+=unit['runs'];cursor['forecast']=unit['checkpoint']
    # Projection kernel counts closed runs, including this page. Assign their
    # stable output ordinals and commit them with the input cursor/checkpoint.
    start=cursor['forecast']['runs']-len(closed)+1
    sources={w['id']:w['source_id'] for w in job['cohort']}
    for ordinal,value in enumerate(closed,start):
        value=projection.phase(value)
        rm._upsert(connection,builds.intervals,dict(tenant_id=current['tenant_id'],generation=job['generation'],kind='FORECAST',
            entity_id=ordinal,protocol=VERSION,source_id=sources[value['wave_id']],started_at=timestamp(value['start_at']),
            completed_at=timestamp(value['end_at']),payload_json=builds._json(value,builds.MAX_STATE)),
            ('tenant_id','generation','kind','entity_id'),('protocol','source_id','started_at','completed_at','payload_json'))
    if cursor['forecast']['sealed']:
        builds._save(connection,current,job,state='DONE',phase='DONE')
        connection.execute(builds.heads.update().where(builds.heads.c.tenant_id==current['tenant_id'],builds.heads.c.protocol==builds.VERSION,
            builds.heads.c.generation==job['generation']).values(generation=None))
    else:builds._save(connection,current,job)
    return max(1,len(ids))


def page(connection,current,generation,*,after=0,limit=builds.MAX_PAGE,lease_id=None):
    from app import console_read_models as rm
    if type(after) is not int or not 0<=after<2**63 or type(limit) is not int or not 1<=limit<=builds.MAX_PAGE:
        raise ValueError('Invalid forecast page')
    job=builds._get(connection,current,generation,retirement_lease=lease_id)
    if job['protocol']!=BUILD_VERSION or job['state']!='DONE':raise rm.ProjectionUnavailable('Previsão ainda não foi concluída.')
    total=job['cursor']['forecast']['runs'];t=builds.intervals
    if after>total:raise ValueError('Forecast cursor exceeds EOF')
    result=list(connection.execute(select(t.c.entity_id,t.c.protocol,t.c.source_id,t.c.started_at,t.c.completed_at,
        func.substr(t.c.payload_json,1,builds.MAX_STATE+1)).where(*builds._key(t,current,generation),t.c.kind=='FORECAST',
            t.c.entity_id>after).order_by(t.c.entity_id).limit(limit+1)))
    if [r[0] for r in result]!=list(range(after+1,after+len(result)+1)) or len(result)<limit+1 and after+len(result)!=total:
        raise rm.ProjectionUnavailable('Previsão com páginas incompletas.')
    sources={w['id']:w['source_id'] for w in job['cohort']};values=[]
    for _ordinal,protocol,source,start,end,raw in result:
        value=projection.phase(builds._load(raw,builds.MAX_STATE))
        if (protocol!=VERSION or sources.get(value['wave_id'])!=source or timestamp(value['start_at'])!=timestamp(start)
                or timestamp(value['end_at'])!=timestamp(end)):raise rm.ProjectionUnavailable('Cabeçalho da previsão incompatível.')
        values.append(value)
    return dict(items=values[:limit],next=result[limit-1][0] if len(result)>limit else None,
        wave_bounds=job['cursor']['forecast']['bounds'],sampled_at=timestamp(job['sampled_at']),source_version=job['source_version'])
