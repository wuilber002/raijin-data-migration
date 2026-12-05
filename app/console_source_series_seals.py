"""Dense certificates for throughput-only frozen inputs, never native fences.

Root pays one PK page at a time after the capture head has been released. The
certificate binds every stored before-image, including absences/foreign owners,
and the immutable scalar header. A later replay must recompute it from rows.
"""
import hashlib

from sqlalchemy import BigInteger,Column,Integer,MetaData,String,Table,func,select,tuple_,update

VERSION=1
INITIAL=hashlib.sha256(b'raijin.throughput-inputs.v1').hexdigest()
metadata=MetaData()
seals=Table('console_source_series_input_seals',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('source_id',BigInteger,nullable=False),Column('source_version',BigInteger,nullable=False),Column('state',String(16),nullable=False),
    Column('cursor_kind',String(64),nullable=False),Column('cursor_id',BigInteger,nullable=False),
    Column('row_count',BigInteger,nullable=False),Column('data_sha256',String(64),nullable=False),
    Column('header_sha256',String(64),nullable=False),Column('checksum',String(64),nullable=False))


def _key(current,generation):return seals.c.tenant_id==current['tenant_id'],seals.c.generation==generation


def header_digest(header):
    from app import console_read_models as rm,console_completion_windows as windows
    # Namespace/version are addresses rebased by a verified historical replay;
    # source, sample, frontiers, limit and every row retain their semantics.
    value={name:header[name] for name in ('source_id','frontiers','limit_mbps')}
    value['sampled_at']=windows._time(header['sampled_at']).isoformat()
    return hashlib.sha256(rm.dumps(value).encode('ascii')).hexdigest()


def _checksum(row):
    from app import console_read_models as rm
    return hashlib.sha256(rm.dumps({name:row[name] for name in (
        'protocol','root_generation','source_id','source_version','generation','state','cursor_kind','cursor_id',
        'row_count','data_sha256','header_sha256')}).encode('ascii')).hexdigest()


def _read(connection,current,header):
    from app import console_read_models as rm
    row=connection.execute(select(seals).where(*_key(current,header['generation']))).mappings().first()
    if row is None:return None
    if (row['protocol']!=VERSION or row['root_generation']!=current['generation']
            or row['source_id']!=header['source_id'] or row['source_version']!=header['source_version'] or row['state'] not in {'BUILDING','SEALED'}
            or row['cursor_kind'] not in ('','transfer_lane_measurements','transfer_lane_segments')
            or any(type(row[name]) is not int or not 0<=row[name]<2**63 for name in ('cursor_id','row_count'))
            or any(not rm.completion_texts._hex(row[name],64) for name in ('data_sha256','header_sha256','checksum'))
            or row['header_sha256']!=header_digest(header) or row['checksum']!=_checksum(row)):
        raise rm.ProjectionUnavailable('Selo de throughput incompatível; insumos preservados.')
    return row


def require(connection,current,header):
    from app import console_read_models as rm
    row=_read(connection,current,header)
    if row is None or row['state']!='SEALED':raise rm.ProjectionUnavailable('Throughput sem certificado denso concluído.')
    return row


def advance(connection,current,header,limit):
    from app import console_read_models as rm,console_source_series_inputs as capture
    capture.frames._check(connection,current,limit)
    if header['state']!='CERTIFYING' or header['seal_version']!=VERSION:raise ValueError('Throughput capture is not certifying')
    with connection.begin_nested():
        row=_read(connection,current,header)
        if row is None:
            value=dict(tenant_id=current['tenant_id'],generation=header['generation'],protocol=VERSION,
                root_generation=current['generation'],source_id=header['source_id'],source_version=header['source_version'],state='BUILDING',
                cursor_kind='',cursor_id=0,row_count=0,data_sha256=INITIAL,header_sha256=header_digest(header))
            value['checksum']=_checksum(value)
            connection.execute(seals.insert().values(**value))
            capture.frames._check(connection,current,limit)
            return 1
        if row['state']=='SEALED':
            connection.execute(update(capture.jobs).where(*capture._key(capture.jobs,current,header['generation'])).values(state='SEALED'))
            capture.frames._check(connection,current,limit)
            return 1
        table=capture.rows;limit=min(limit,capture.PAGE_BYTES//capture.MAX_PACKET)
        columns=[func.substr(column,1,capture.MAX_PACKET+1).label(column.name)
            if column.name=='payload_json' else column for column in table.c]
        page=list(connection.execute(select(*columns).where(*capture._key(table,current,header['generation']),
            tuple_(table.c.entity_type,table.c.entity_id)>(row['cursor_kind'],row['cursor_id']))
            .order_by(table.c.entity_type,table.c.entity_id).limit(limit)).mappings())
        digest=row['data_sha256']
        for item in page:
            if (item['entity_type'] not in capture.KINDS or type(item['entity_id']) is not int
                    or not 0<item['entity_id']<=header['frontiers'][item['entity_type']]):
                raise ValueError('Throughput seal row exceeds its frozen frontier')
            capture._decode(item,item['entity_type'])
            value={name:item[name] for name in ('entity_type','entity_id','protocol','present','source_id','payload_json')}
            digest=hashlib.sha256(bytes.fromhex(digest)+rm.dumps(value).encode('ascii')).hexdigest()
        value=dict(row,data_sha256=digest,row_count=row['row_count']+len(page),
            cursor_kind=page[-1]['entity_type'] if page else row['cursor_kind'],cursor_id=page[-1]['entity_id'] if page else row['cursor_id'])
        if len(page)<limit:value['state']='SEALED'
        value['checksum']=_checksum(value)
        connection.execute(update(seals).where(*_key(current,header['generation'])).values(**{
            name:value[name] for name in ('state','data_sha256','row_count','cursor_kind','cursor_id','checksum')}))
        if value['state']=='SEALED':
            connection.execute(update(capture.jobs).where(*capture._key(capture.jobs,current,header['generation'])).values(state='SEALED'))
        capture.frames._check(connection,current,limit)
        return max(1,len(page))
