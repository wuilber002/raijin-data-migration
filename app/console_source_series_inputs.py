"""Frozen throughput-only inputs: two indexed memberships, never inventory.

This is deliberately not a completion context. Its seal authorizes only the
whole-source series kernel; it cannot certify objects, waves or final delivery.
Root captures first before-images before replacing the applied ownership index.
"""
import json
import math
import uuid

from sqlalchemy import BigInteger,Boolean,Column,DateTime,Float,Index,Integer,MetaData,String,Table,Text,func,inspect,select,text,update

from app import console_completion_contexts as contexts,console_completion_frames as frames
from app import console_completion_membership as membership,console_completion_inputs as inputs
from app import console_source_series_seals as certificates

VERSION=1
KINDS=('transfer_lane_segments','transfer_lane_measurements')
MAX_CONTROL=1024
MAX_PACKET=8192
PAGE_BYTES=2*1024*1024
metadata=MetaData()
heads=Table('console_source_series_input_heads',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('protocol',Integer,nullable=False),
    Column('capturing_generation',String(32)))
jobs=Table('console_source_series_input_jobs',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('source_id',BigInteger,nullable=False),Column('source_version',BigInteger,nullable=False),
    Column('sampled_at',DateTime(timezone=True),nullable=False),Column('state',String(16),nullable=False),
    Column('seal_version',Integer,nullable=False,server_default=text('0')),
    Column('kind_index',Integer,nullable=False),Column('frontiers_json',Text,nullable=False),
    Column('cursors_json',Text,nullable=False),Column('limit_mbps',Float,nullable=False),Column('error_code',String(80)))
rows=Table('console_source_series_input_rows',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('entity_type',String(64),primary_key=True),Column('entity_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('present',Boolean,nullable=False),
    Column('source_id',BigInteger),Column('payload_json',Text,nullable=False),
    Index('ix_source_series_input_owner','tenant_id','generation','entity_type','source_id','entity_id'))


def install(connection):
    metadata.create_all(connection);certificates.metadata.create_all(connection)
    if 'seal_version' not in {column['name'] for column in inspect(connection).get_columns(jobs.name)}:
        connection.execute(text('ALTER TABLE console_source_series_input_jobs ADD COLUMN seal_version INTEGER NOT NULL DEFAULT 0'))


def _key(table,current,generation):return table.c.tenant_id==current['tenant_id'],table.c.generation==generation


def _head(connection,current):
    return connection.execute(select(heads).where(heads.c.tenant_id==current['tenant_id'])).mappings().first()


def _cursors(raw):
    if not isinstance(raw,str) or len(raw)>MAX_CONTROL:raise ValueError('Throughput input control size')
    value=json.loads(raw)
    if (not isinstance(value,dict) or set(value)!=set(KINDS)
            or any(type(item) is not int or not 0<=item<2**63 for item in value.values())):
        raise ValueError('Throughput input control shape')
    return value


def _get(connection,current,generation):
    from app import console_read_models as rm
    if not rm.completion_texts._hex(generation):raise ValueError('Invalid throughput input generation')
    row=connection.execute(select(*(func.substr(column,1,MAX_CONTROL+1).label(column.name)
        if isinstance(column.type,Text) else column for column in jobs.c))
        .where(*_key(jobs,current,generation))).mappings().first()
    if (not row or row['protocol']!=VERSION or row['root_generation']!=current['generation']
            or row['state'] not in {'CAPTURING','CERTIFYING','SEALED','ABORTED'}
            or type(row['seal_version']) is not int or row['seal_version'] not in (0,certificates.VERSION)
            or type(row['source_id']) is not int or not 0<row['source_id']<2**63
            or type(row['source_version']) is not int or not 0<=row['source_version']<=current['version']
            or frames.windows._time(row['sampled_at']) is None
            or type(row['kind_index']) is not int or not 0<=row['kind_index']<=len(KINDS)
            or type(row['limit_mbps']) not in (int,float) or not math.isfinite(row['limit_mbps']) or row['limit_mbps']<0):
        raise rm.ProjectionUnavailable('Captura de throughput incompatível; insumos preservados.')
    frontiers,cursors=_cursors(row['frontiers_json']),_cursors(row['cursors_json'])
    if any(cursors[kind]>frontiers[kind] for kind in KINDS):raise ValueError('Throughput cursor exceeds frontier')
    if (row['state'] in {'CERTIFYING','SEALED'} and row['kind_index']!=len(KINDS)
            or row['state']=='CAPTURING' and row['kind_index']==len(KINDS)):
        raise ValueError('Incomplete throughput seal')
    if row['state']=='CAPTURING':
        head=_head(connection,current)
        if not head or head['protocol']!=VERSION or head['capturing_generation']!=generation:
            raise ValueError('Throughput capture head changed')
    result=dict(row,frontiers=frontiers,cursors=cursors)
    if row['state']=='CERTIFYING' and row['seal_version']!=certificates.VERSION:raise ValueError('Unknown throughput certification')
    if row['state']=='SEALED' and row['seal_version']==certificates.VERSION:certificates.require(connection,current,result)
    return result


def begin(connection,current,source,*,with_live_basis=False,lane_generation=None):
    from app import console_read_models as rm
    frames._check(connection,current)
    if type(with_live_basis) is not bool:raise ValueError('Invalid live basis admission')
    if type(source) is not int or not 0<source<2**63:raise ValueError('Exact source required')
    sampled_at=rm.now()
    if lane_generation is not None:
        from app import console_flight_lane_builds as lane
        if not with_live_basis or connection.info.get('console_lane_admitted')!=(connection.get_transaction(),current['tenant_id'],lane_generation):
            raise ValueError('Shared source clock requires this transaction\'s lane admission')
        parent=lane._get(connection,current,lane_generation)
        if parent['source_version']!=current['version'] or parent['state']!='BUILDING':raise ValueError('Cannot attach to an older lane')
        sampled_at=parent['sampled_at']
    if (current['state']!='SHADOW' or not current['capture_enabled'] or not current['baseline_complete']
            or not rm.scopes.source_allowed(connection,source)):
        raise rm.ProjectionUnavailable('Throughput aguarda baseline/cobertura ativos.')
    with connection.begin_nested():
        head=_head(connection,current)
        if head and (head['protocol']!=VERSION or head['capturing_generation']):
            raise rm.ProjectionUnavailable('Outra captura de throughput está ativa/incompatível.')
        for kind in KINDS:
            coverage=membership._control(connection,current,kind)
            if not membership._known(coverage,current) or not coverage['done'] or not membership._compatible(connection,current,kind):
                raise rm.ProjectionUnavailable('Throughput aguarda pertencimento aplicado completo.')
        source_packet=contexts._read_live(connection,current,'sources',[source]).get(source)
        settings=contexts._read_live(connection,current,'runtime_settings',[1]).get(1)
        if with_live_basis and isinstance(source_packet,dict) and 'capacity_input_version' in source_packet:
            # Native source capacity does not read completion estimates. An
            # independently known source owner remains usable if that unrelated
            # completion packet is quarantined. Never adopt future owner data.
            from app import console_flight_capacity_inputs
            console_flight_capacity_inputs.packet('sources',source,source_packet)
            limit=inputs.packet('runtime_settings',settings)['max_throughput_mbps']
        else:
            basis=inputs.packet('sources',source_packet)['completion_estimate_json'] or {}
            limit=None if with_live_basis else basis.get('link_mbps')
            if limit is None:limit=inputs.packet('runtime_settings',settings)['max_throughput_mbps']
        if type(limit) not in (int,float) or not math.isfinite(limit) or limit<0:raise ValueError('Invalid throughput link contract')
        frontiers={kind:connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type==kind).order_by(rm.ledger.c.entity_id.desc()).limit(1)) or 0 for kind in KINDS}
        generation=uuid.uuid4().hex
        connection.execute(jobs.insert().values(tenant_id=current['tenant_id'],generation=generation,protocol=VERSION,
            root_generation=current['generation'],source_id=source,source_version=current['version'],sampled_at=sampled_at,
            state='CAPTURING',seal_version=certificates.VERSION,kind_index=0,
            frontiers_json=rm.dumps(frontiers),cursors_json=rm.dumps(dict.fromkeys(KINDS,0)),limit_mbps=limit))
        rm._upsert(connection,heads,dict(tenant_id=current['tenant_id'],protocol=VERSION,capturing_generation=generation),
            ('tenant_id',),('protocol','capturing_generation'))
        frames._check(connection,current)
        point=_get(connection,current,generation)
        if with_live_basis:
            from app import console_flight_capacity_basis as basis
            key='console_live_basis_admission'
            connection.info[key]=(connection.get_transaction(),current['tenant_id'],generation)
            try:basis._enroll(connection,current,point,settings)
            finally:connection.info.pop(key,None)
        return point


def _saved(connection,current,generation,kind,ids):
    if not ids:return {}
    return {row['entity_id']:row for row in connection.execute(select(*(func.substr(column,1,MAX_PACKET+1).label(column.name)
        if column.name=='payload_json' else column for column in rows.c)).where(*_key(rows,current,generation),
            rows.c.entity_type==kind,rows.c.entity_id.in_(ids))).mappings()}


def _store(connection,current,generation,kind,packets):
    from app import console_read_models as rm
    output=[]
    for identity,packet in packets.items():
        value=inputs.packet(kind,packet) if packet is not None else None
        raw=rm.dumps(dict(completion_input_version=inputs.VERSION,completion_input=value) if value is not None else None)
        if len(raw)>MAX_PACKET:raise ValueError('Throughput packet exceeds byte admission')
        output.append(dict(tenant_id=current['tenant_id'],generation=generation,entity_type=kind,entity_id=identity,
            protocol=VERSION,present=value is not None,source_id=value['source_id'] if value is not None else None,payload_json=raw))
    if output:connection.execute(rows.insert(),output)


def _decode(row,kind):
    if (row['protocol']!=VERSION or type(row['present']) is not bool
            or not isinstance(row['payload_json'],str) or len(row['payload_json'])>MAX_PACKET):
        raise ValueError('Invalid throughput before-image')
    packet=json.loads(row['payload_json'])
    if not row['present']:
        if packet is not None or row['source_id'] is not None:raise ValueError('Invalid throughput absence')
    elif inputs.packet(kind,packet)['source_id']!=row['source_id']:raise ValueError('Throughput input owner changed')
    return packet


def abort(connection,current,generation,error):
    from app import console_read_models as rm
    job=_get(connection,current,generation)
    if job['state']=='ABORTED':return
    if job['state'] not in {'CAPTURING','CERTIFYING'}:raise rm.ProjectionUnavailable('Captura selada preservada; não pode ser abortada.')
    connection.execute(update(jobs).where(*_key(jobs,current,generation),jobs.c.protocol==VERSION)
        .values(state='ABORTED',error_code=type(error).__name__))
    connection.execute(update(heads).where(heads.c.tenant_id==current['tenant_id'],heads.c.protocol==VERSION,
        heads.c.capturing_generation==generation).values(capturing_generation=None))


def observe(connection,current,changes,previous):
    if not any(kind in KINDS for kind,_identity in changes):return 0
    from app import console_read_models as rm
    head=_head(connection,current)
    if not head or head['protocol']!=VERSION or not head['capturing_generation']:return 0
    try:job=_get(connection,current,head['capturing_generation'])
    except (ValueError,rm.ProjectionUnavailable):return 0  # Preserve future/unknown work.
    if job['state']!='CAPTURING':return 0
    try:
        with connection.begin_nested():
            frames._check(connection,current)
            candidates=[(kind,identity) for kind,identity in changes if kind in KINDS and identity<=job['frontiers'][kind]]
            if len(candidates)>PAGE_BYTES//MAX_PACKET:raise ValueError('Throughput before-image page exceeds admission')
            written=0
            for kind in KINDS:
                ids=[identity for entity,identity in candidates if entity==kind]
                saved=_saved(connection,current,job['generation'],kind,ids)
                originals={}
                for identity in ids:
                    if identity in saved:continue
                    raw=previous.get((kind,identity))
                    if raw is not None and (not isinstance(raw,str) or len(raw)>contexts._ledger_bound(kind)):
                        raise ValueError('Throughput previous packet exceeds admission')
                    originals[identity]=json.loads(raw) if raw is not None else None
                _store(connection,current,job['generation'],kind,originals);written+=len(originals)
            frames._check(connection,current)
            return written
    except (ValueError,TypeError,KeyError,OverflowError,RecursionError,rm.ProjectionUnavailable) as error:
        abort(connection,current,job['generation'],error)
        return 0


def advance(connection,current,generation,*,limit=100):
    frames._check(connection,current,limit)
    from app import console_read_models as rm
    with connection.begin_nested():
        job=_get(connection,current,generation)
        if job['state']=='CERTIFYING':return certificates.advance(connection,current,job,limit)
        if job['state']!='CAPTURING':return 0
        kind=KINDS[job['kind_index']];cursor=job['cursors'][kind];ceiling=job['frontiers'][kind]
        limit=min(limit,PAGE_BYTES//MAX_PACKET)
        live=membership.rows
        ids=list(connection.scalars(select(live.c.entity_id).where(live.c.tenant_id==current['tenant_id'],
            live.c.entity_type==kind,live.c.source_id==job['source_id'],live.c.entity_id>cursor,live.c.entity_id<=ceiling)
            .order_by(live.c.entity_id).limit(limit)))
        old=list(connection.scalars(select(rows.c.entity_id).where(*_key(rows,current,generation),rows.c.entity_type==kind,
            rows.c.source_id==job['source_id'],rows.c.entity_id>cursor,rows.c.entity_id<=ceiling).order_by(rows.c.entity_id).limit(limit)))
        selected=sorted(set(ids+old))[:limit]
        saved=_saved(connection,current,generation,kind,selected)
        missing=[identity for identity in selected if identity not in saved]
        packets=contexts._read_live(connection,current,kind,missing)
        _store(connection,current,generation,kind,{identity:packets.get(identity) for identity in missing})
        # Validate already frozen images too; unknown rows never disappear silently.
        for row in _saved(connection,current,generation,kind,selected).values():_decode(row,kind)
        cursors=dict(job['cursors'])
        if selected:cursors[kind]=selected[-1]
        index=job['kind_index']+int(len(selected)<limit)
        connection.execute(update(jobs).where(*_key(jobs,current,generation)).values(cursors_json=rm.dumps(cursors),
            kind_index=index,state='CERTIFYING' if index==len(KINDS) else 'CAPTURING',seal_version=certificates.VERSION))
        if index==len(KINDS):
            connection.execute(update(heads).where(heads.c.tenant_id==current['tenant_id'],heads.c.protocol==VERSION,
                heads.c.capturing_generation==generation).values(capturing_generation=None))
        frames._check(connection,current,limit)
        return max(1,len(selected))


def page(connection,current,generation,kind,*,after=0,limit=100):
    from app import console_read_models as rm
    frames._check(connection,current,limit)
    if kind not in KINDS or type(after) is not int or not 0<=after<2**63:raise ValueError('Invalid throughput input cursor')
    limit=min(limit,PAGE_BYTES//MAX_PACKET)
    job=_get(connection,current,generation)
    if job['state']!='SEALED':raise rm.ProjectionUnavailable('Throughput aguarda captura selada.')
    ids=list(connection.scalars(select(rows.c.entity_id).where(*_key(rows,current,generation),rows.c.entity_type==kind,
        rows.c.source_id==job['source_id'],rows.c.entity_id>after,rows.c.entity_id<=job['frontiers'][kind])
        .order_by(rows.c.entity_id).limit(limit+1)))
    saved=_saved(connection,current,generation,kind,ids[:limit])
    packets={identity:_decode(saved[identity],kind) for identity in ids[:limit]}
    if any(packet is None or inputs.packet(kind,packet)['source_id']!=job['source_id'] for packet in packets.values()):
        raise ValueError('Invalid throughput membership')
    return dict(items=packets,next_after=ids[limit-1] if len(ids)>limit else None)
