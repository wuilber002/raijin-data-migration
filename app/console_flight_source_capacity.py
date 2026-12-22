"""Exact source calibration over a certified frozen source-history point.

Shares Root's panel queue and budget. New private callers derive configured
and live source capacity from the certified same-point source capture; legacy
explicit-basis jobs remain resumable. This is NOT public flight-board
admission or a replacement for the remaining hierarchy producers.
Unlike source throughput, latest positive OPEN segments shadow older closed
segments. No queue/object join, wave filter, original-table read or HTTP writer.
"""
import hashlib
import json
import math

from sqlalchemy import (BigInteger,Boolean,Column,DateTime,Index,Integer,MetaData,
    String,Table,Text,func,inspect,select,text,tuple_,update)

from app import console_source_series_inputs as capture
from app import console_flight_lane_windows as values
from app.throughput import capped_mbps,planning_mbps

VERSION=1
MANAGED_VERSION=2
FAMILY='flight-source-capacity'
MAX_PAGE=8
MAX_CONTROL=4096
metadata=MetaData()
jobs=Table('console_flight_source_capacity',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('source_id',BigInteger,nullable=False),Column('source_version',BigInteger,nullable=False),
    Column('sampled_at',DateTime(timezone=True),nullable=False),Column('state',String(16),nullable=False),
    Column('phase',String(16),nullable=False),Column('control_json',Text,nullable=False),
    Index('ix_flight_capacity_due','tenant_id','root_generation','protocol','state','generation'))
winners=Table('console_flight_capacity_winners',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('queue_id',BigInteger,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('segment_id',BigInteger,nullable=False),Column('started_at',DateTime(timezone=True),nullable=False),
    Column('completed_at',DateTime(timezone=True)),Column('size_bytes',BigInteger,nullable=False),
    Column('valid',Boolean,nullable=False),
    Index('ix_flight_capacity_time','tenant_id','generation','valid','started_at','segment_id'))


def preflight(connection,*,mandatory=False):
    inspector=inspect(connection)
    found=[inspector.has_table(t.name) for t in (jobs,winners)]
    if not any(found) and not mandatory:return False
    if not all(found):raise ValueError('Source capacity family is absent or partial')
    for table in (jobs,winners):
        actual={c['name']:c for c in inspector.get_columns(table.name)}
        if set(actual)!=set(table.c.keys()) or inspector.get_pk_constraint(table.name)['constrained_columns']!=[c.name for c in table.primary_key]:
            raise ValueError('Source capacity schema is incompatible')
        for column in table.c:
            field=actual[column.name];compatible=isinstance(field['type'],type(column.type))
            if isinstance(column.type,BigInteger) and connection.dialect.name=='sqlite':compatible=isinstance(field['type'],Integer)
            if isinstance(column.type,String) and not isinstance(column.type,Text):compatible=compatible and field['type'].length==column.type.length
            if isinstance(column.type,DateTime) and connection.dialect.name=='postgresql':compatible=compatible and field['type'].timezone
            if not compatible or field['nullable']!=column.nullable:raise ValueError('Source capacity field is incompatible')
        indices={i['name']:i['column_names'] for i in inspector.get_indexes(table.name)}
        if any(indices.get(i.name)!=[c.name for c in i.columns] for i in table.indexes):raise ValueError('Source capacity index is incompatible')
    return True


def install(connection):
    revision=connection.scalar(text('SELECT version FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1')) \
        if inspect(connection).has_table('raijin_schema_revisions') else 0
    if not preflight(connection,mandatory=(revision or 0)>=115):metadata.create_all(connection)


def _key(table,current,generation):
    return table.c.tenant_id==current['tenant_id'],table.c.generation==generation


def _number(value):
    if type(value) not in (int,float) or not math.isfinite(value) or value<0:raise ValueError('Invalid frozen capacity scalar')
    return float(value)


def _check(connection,current,limit=1):
    from app import console_flight_lane_builds
    if type(limit) is not int or not 1<=limit<=100:raise ValueError('Invalid capacity entity budget')
    console_flight_lane_builds._check(connection,current)


def _decode(raw):
    if type(raw) is not str or len(raw)>MAX_CONTROL:raise ValueError('Capacity control size exceeds admission')
    item=json.loads(raw)
    legacy={'configured','live','kind','identity','rows','digest','input_rows','input_digest',
        'header_digest','valid_expected','valid_seen','order','window','active_seconds','active_bytes','sealed'}
    current=legacy|{'basis_mode','live_order'}
    if type(item) is not dict or set(item) not in (legacy,current):
        raise ValueError('Invalid capacity checkpoint')
    if set(item)==legacy:
        # Revision 115 jobs used an explicit caller-owned live scalar.  They
        # remain resumable and are upgraded only when their next bounded page
        # is saved; an old row is never reinterpreted as capture-derived.
        item.update(basis_mode='EXPLICIT',live_order=None)
    if (item['basis_mode'] not in ('EXPLICIT','CAPTURE')
            or item['kind'] not in ('',*capture.KINDS) or type(item['sealed']) is not bool):
        raise ValueError('Invalid capacity checkpoint')
    for name in ('identity','rows','input_rows','valid_expected','valid_seen','active_bytes'):values._count(item[name])
    if item['identity']>=2**63 or item['valid_seen']>item['valid_expected'] or item['rows']>item['input_rows']:
        raise ValueError('Capacity checkpoint exceeds frozen coverage')
    for name in ('configured','live','active_seconds'):item[name]=_number(item[name])
    for name in ('digest','input_digest','header_digest'):
        if type(item[name]) is not str or len(item[name])!=64 or any(c not in '0123456789abcdef' for c in item[name]):
            raise ValueError('Invalid capacity input certificate')
    if item['order'] is not None:
        if type(item['order']) is not list or len(item['order'])!=2:raise ValueError('Invalid capacity union cursor')
        item['order']=[values._stamp(item['order'][0],required=True),values._id(item['order'][1])]
    if item['window'] is not None:
        w=item['window']
        if type(w) is not list or len(w)!=2:raise ValueError('Invalid capacity union window')
        item['window']=[values._stamp(t,required=True) for t in w]
        if values.times._time(w[1])<=values.times._time(w[0]):raise ValueError('Empty capacity interval')
    if item['live_order'] is not None:
        if type(item['live_order']) is not list or len(item['live_order'])!=2:
            raise ValueError('Invalid capacity live cursor')
        item['live_order']=[values._stamp(item['live_order'][0],required=True),values._id(item['live_order'][1])]
    if (bool(item['valid_seen'])!=(item['order'] is not None) or item['sealed'] and (
            item['rows']!=item['input_rows'] or item['digest']!=item['input_digest']
            or item['valid_seen']!=item['valid_expected'] or item['window'] is not None)
            or bool(item['valid_seen'])!=bool(item['active_bytes'])
            or item['valid_seen'] and not item['sealed'] and item['window'] is None
            or item['active_seconds'] and not item['valid_seen']
            or item['basis_mode']=='EXPLICIT' and item['live_order'] is not None
            or item['basis_mode']=='CAPTURE' and bool(item['live'])!=bool(item['live_order'])):
        raise ValueError('Incomplete capacity checkpoint')
    return item


def _get(connection,current,generation):
    from app import console_read_models as rm
    _check(connection,current)
    if not rm.completion_texts._hex(generation):raise ValueError('Invalid source capacity point')
    row=connection.execute(select(*(func.substr(c,1,MAX_CONTROL+1).label(c.name) if c.name=='control_json' else c
        for c in jobs.c)).where(*_key(jobs,current,generation))).mappings().first()
    if (not row or row['protocol'] not in (VERSION,MANAGED_VERSION) or row['root_generation']!=current['generation']
            or row['state'] not in (('BUILDING','DONE') if row['protocol']==VERSION else ('BUILDING','DONE','ABORTED'))
            or row['phase'] not in ('CAPTURE','UNION','DONE')
            or (row['state']=='DONE')!=(row['phase']=='DONE')
            or type(row['source_version']) is not int or not 0<=row['source_version']<=current['version']):
        raise rm.ProjectionUnavailable('Calibração ausente ou incompatível; ponto preservado.')
    values._id(row['source_id']);values._stamp(row['sampled_at'],required=True)
    data=_decode(row['control_json'])
    if (row['phase']=='DONE')!=data['sealed'] or row['phase']!='CAPTURE' and (
            data['rows']!=data['input_rows'] or data['digest']!=data['input_digest']):
        raise rm.ProjectionUnavailable('Calibração sem cobertura completa.')
    return dict(row,data=data)


def _save(connection,current,job,**fields):
    from app import console_read_models as rm
    raw=rm.dumps(job['data']);_decode(raw)
    connection.execute(update(jobs).where(*_key(jobs,current,job['generation'])).values(control_json=raw,**fields))


def begin(connection,current,generation,basis,*,_basis_mode='EXPLICIT',_enqueue=True,managed=False):
    """Root owner supplies configured/live scalars FROZEN at capture admission.

    A later live activity cell or source-specific estimate is not an acceptable
    substitute. This private API requires an exact binding, not default zeros.
    """
    from app import console_read_models as rm
    _check(connection,current)
    context=capture._get(connection,current,generation)
    if context['state']!='SEALED':raise rm.ProjectionUnavailable('Calibração aguarda captura selada.')
    if (type(basis) is not dict or set(basis)!={'tenant','root_generation','version','point','source_id','configured_mbps','live_mbps'}
            or basis['tenant']!=current['tenant_id'] or basis['root_generation']!=current['generation']
            or type(basis['version']) is not int or basis['version']!=context['source_version']
            or basis['point']!=generation or basis['source_id']!=context['source_id'] or type(basis['source_id']) is not int):
        raise ValueError('Capacity basis belongs to another frozen point')
    configured,live=_number(basis['configured_mbps']),_number(basis['live_mbps'])
    if (_basis_mode not in ('EXPLICIT','CAPTURE') or _basis_mode=='CAPTURE' and live
            or type(_enqueue) is not bool or type(managed) is not bool or managed and _basis_mode!='EXPLICIT'):
        raise ValueError('Invalid capacity basis mode')
    protocol=MANAGED_VERSION if managed else VERSION
    with connection.begin_nested():
        if connection.execute(select(jobs.c.protocol).where(*_key(jobs,current,generation))).first():
            job=_get(connection,current,generation)
            if job['protocol']!=protocol:raise ValueError('Source calibration belongs to another owner')
            if (job['data']['configured']!=configured or job['data']['basis_mode']!=_basis_mode
                    or _basis_mode=='EXPLICIT' and job['data']['live']!=live):
                raise ValueError('Capacity basis changed')
            return generation
        if connection.execute(select(winners.c.queue_id).where(*_key(winners,current,generation)).limit(1)).first():
            raise rm.ProjectionUnavailable('Calibração sem controle possui filhos; dados preservados.')
        seal=capture.certificates.require(connection,current,context)
        data=dict(configured=configured,live=live,basis_mode=_basis_mode,live_order=None,
            kind='',identity=0,rows=0,digest=capture.certificates.INITIAL,
            input_rows=seal['row_count'],input_digest=seal['data_sha256'],header_digest=seal['header_sha256'],
            valid_expected=0,valid_seen=0,order=None,window=None,active_seconds=0.,active_bytes=0,sealed=False)
        raw=rm.dumps(data);_decode(raw)
        connection.execute(jobs.insert().values(tenant_id=current['tenant_id'],generation=generation,protocol=protocol,
            root_generation=current['generation'],source_id=context['source_id'],source_version=context['source_version'],
            sampled_at=context['sampled_at'],state='BUILDING',phase='CAPTURE',control_json=raw))
        if _enqueue and not managed:
            stamp=rm.now()
            rm._upsert(connection,rm.facts.panel_jobs,dict(tenant_id=current['tenant_id'],family=FAMILY,scope_id=0,
                queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version']),
                ('tenant_id','family','scope_id'),('due_at','requested_version'))
        _check(connection,current)
        return generation


def begin_from_capture(connection,current,generation,*,_enqueue=True):
    """Admit capacity using only the certified same-point capture header.

    The configured limit is frozen by ``console_source_series_inputs.begin``.
    A latest positive lane measurement, if present, is selected later while
    the already-certified input rows are consumed under the ordinary Root
    page budget.  No live settings, source, object or operational table is
    read here.
    """
    context=capture._get(connection,current,generation)
    basis=dict(tenant=current['tenant_id'],root_generation=current['generation'],
        version=context['source_version'],point=generation,source_id=context['source_id'],
        configured_mbps=context['limit_mbps'],live_mbps=0)
    return begin(connection,current,generation,basis,_basis_mode='CAPTURE',_enqueue=_enqueue)


def _winner(row):
    if row['protocol']!=VERSION or type(row['valid']) is not bool:raise ValueError('Invalid capacity winner protocol')
    values._id(row['segment_id']);values._id(row['queue_id']);values._count(row['size_bytes'],minimum=1)
    start=values.times._time(row['started_at']);end=values.times._time(row['completed_at'])
    if start is None or row['valid']!=(end is not None and end>start):raise ValueError('Invalid capacity winner width')
    return start,end


def _capture(connection,current,job,limit):
    from app import console_read_models as rm
    data=job['data'];context=capture._get(connection,current,job['generation'])
    seal=capture.certificates.require(connection,current,context)
    if (context['state']!='SEALED' or context['source_id']!=job['source_id'] or context['source_version']!=job['source_version']
            or seal['data_sha256']!=data['input_digest'] or seal['row_count']!=data['input_rows']
            or seal['header_sha256']!=data['header_digest']):raise rm.ProjectionUnavailable('Captura da calibração mudou.')
    t=capture.rows
    page=list(connection.execute(select(*(func.substr(c,1,capture.MAX_PACKET+1).label(c.name) if c.name=='payload_json' else c for c in t.c))
        .where(*_key(t,current,job['generation']),tuple_(t.c.entity_type,t.c.entity_id)>(data['kind'],data['identity']))
        .order_by(t.c.entity_type,t.c.entity_id).limit(limit)).mappings())
    for row in page:
        kind,identity=row['entity_type'],row['entity_id']
        if kind not in capture.KINDS or type(identity) is not int or not 0<identity<=context['frontiers'][kind]:
            raise ValueError('Capacity input exceeds frozen frontier')
        packet=capture._decode(row,kind)
        entry={k:row[k] for k in ('entity_type','entity_id','protocol','present','source_id','payload_json')}
        data['digest']=hashlib.sha256(bytes.fromhex(data['digest'])+rm.dumps(entry).encode('ascii')).hexdigest()
        data['rows']+=1
        if packet is not None and kind=='transfer_lane_measurements' and data['basis_mode']=='CAPTURE':
            value=capture.inputs.packet(kind,packet)
            observed=values.times._time(value['observed_at'])
            previous=(values.times._time(data['live_order'][0]),data['live_order'][1]) if data['live_order'] else None
            if (value['source_id']==job['source_id'] and value['aggregate_mbps']>0
                    and (previous is None or (observed,identity)>previous)):
                data['live']=value['aggregate_mbps']
                data['live_order']=[observed.isoformat(),identity]
        if packet is None or kind!='transfer_lane_segments':continue
        value=capture.inputs.packet(kind,packet)
        if value['source_id']!=job['source_id'] or not value['bytes_transferred']:continue
        old=connection.execute(select(winners).where(*_key(winners,current,job['generation']),winners.c.queue_id==value['queue_item_id'])).mappings().first()
        start=values.times._time(value['started_at']);end=values.times._time(value['completed_at'])
        if old:
            previous_start,_end=_winner(old)
            if (start,identity)<=(previous_start,old['segment_id']):continue
        valid=end is not None and end>start
        data['valid_expected']+=int(valid)-int(old['valid'] if old else False)
        rm._upsert(connection,winners,dict(tenant_id=current['tenant_id'],generation=job['generation'],protocol=VERSION,
            queue_id=value['queue_item_id'],segment_id=identity,started_at=start,completed_at=end,
            size_bytes=value['bytes_transferred'],valid=valid),('tenant_id','generation','queue_id'),
            ('protocol','segment_id','started_at','completed_at','size_bytes','valid'))
    if page:data.update(kind=page[-1]['entity_type'],identity=page[-1]['entity_id'])
    done=len(page)<limit
    if done and (data['rows']!=data['input_rows'] or data['digest']!=data['input_digest']):
        raise rm.ProjectionUnavailable('Calibração não aceita prefixo incompleto da captura.')
    _save(connection,current,job,phase='UNION' if done else 'CAPTURE')
    return max(1,len(page))


def _union(connection,current,job,limit):
    from app import console_read_models as rm
    data=job['data'];t=winners
    query=select(t).where(*_key(t,current,job['generation']),t.c.valid.is_(True))
    if data['order'] is not None:
        query=query.where(tuple_(t.c.started_at,t.c.segment_id)>(values.times._time(data['order'][0]),data['order'][1]))
    page=list(connection.execute(query.order_by(t.c.started_at,t.c.segment_id).limit(limit)).mappings())
    for row in page:
        start,end=_winner(row);window=data['window']
        if window is not None and start<=values.times._time(window[1]):
            window[1]=max(end,values.times._time(window[1])).isoformat()
        else:
            if window is not None:data['active_seconds']+=(values.times._time(window[1])-values.times._time(window[0])).total_seconds()
            data['window']=[start.isoformat(),end.isoformat()]
        data['active_bytes']+=row['size_bytes'];data['valid_seen']+=1
        data['order']=[start.isoformat(),row['segment_id']]
    done=len(page)<limit
    if done:
        if data['valid_seen']!=data['valid_expected']:raise rm.ProjectionUnavailable('Calibração perdeu intervalos antes do EOF.')
        if data['window'] is not None:
            data['active_seconds']+=(values.times._time(data['window'][1])-values.times._time(data['window'][0])).total_seconds()
        data.update(window=None,sealed=True)
    _save(connection,current,job,phase='DONE' if done else 'UNION',state='DONE' if done else 'BUILDING')
    return max(1,len(page))


def abort_managed(connection,current,generation):
    job=_get(connection,current,generation)
    if job['protocol']!=MANAGED_VERSION:raise ValueError('Legacy calibration is not ours to abort')
    if job['state']=='BUILDING':
        connection.execute(update(jobs).where(*_key(jobs,current,generation),jobs.c.protocol==MANAGED_VERSION,
            jobs.c.state=='BUILDING').values(state='ABORTED'))


def advance_generation(connection,current,generation,limit,*,managed=False):
    """Advance one exact owned job without selecting another producer's work."""
    _check(connection,current,limit)
    with connection.begin_nested():
        job=_get(connection,current,generation)
        if type(managed) is not bool or job['protocol']!=(MANAGED_VERSION if managed else VERSION):
            raise ValueError('Source calibration belongs to another owner')
        if job['state']=='DONE':return 1,True
        if job['state']!='BUILDING':raise ValueError('Source calibration is not building')
        used=(_capture if job['phase']=='CAPTURE' else _union)(connection,current,job,min(limit,MAX_PAGE))
        done=_get(connection,current,generation)['state']=='DONE'
        _check(connection,current)
        return used,done


def advance(connection,current,limit):
    _check(connection,current,limit)
    generation=connection.scalar(select(jobs.c.generation).where(jobs.c.tenant_id==current['tenant_id'],
        jobs.c.root_generation==current['generation'],jobs.c.protocol==VERSION,jobs.c.state=='BUILDING')
        .order_by(jobs.c.generation).limit(1))
    if generation is None:return 1,True
    used,_done=advance_generation(connection,current,generation,limit)
    return used,False  # One cheap EOF turn removes the coalesced family job.


def result(connection,current,generation,*,lease_id=None):
    from app import console_read_models as rm
    from app import console_flight_retention
    job=_get(connection,current,generation)
    if job['protocol']==MANAGED_VERSION or lease_id is not None:
        console_flight_retention.readable(connection,current,generation,lease_id)
    if job['state']!='DONE':raise rm.ProjectionUnavailable('Calibração ainda em processamento.')
    data=job['data'];observed=0.
    if data['active_seconds']>0 and data['active_bytes']>0:
        observed=data['active_bytes']*8/data['active_seconds']/1_000_000
    if observed:
        profile=dict(samples=1,p25_mbps=observed,effective_mbps=capped_mbps(observed,data['configured']),basis='DURABLE_LANE_HISTORY')
    elif data['live']>0:
        profile=dict(samples=0,p25_mbps=data['live'],effective_mbps=capped_mbps(data['live'],data['configured']),basis='ACTIVE_SNAPSHOT')
    else:
        profile=dict(samples=0,p25_mbps=0.,effective_mbps=planning_mbps(data['configured']),
            basis='CONFIGURED_LIMIT' if data['configured']>0 else 'UNCAPPED_COLD_START_ESTIMATE')
    return dict(profile=profile,source_id=job['source_id'],source_version=job['source_version'],sampled_at=job['sampled_at'])
