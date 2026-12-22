"""Paid copies of certified throughput inputs into the fixed candidate.

Only frozen before-images are copied, never old bins, aggregates or parents.
A candidate certificate is rebuilt from its rows and compared to the original
semantic digest before any later matrix producer may use it as an input proof.
"""
import uuid

from sqlalchemy import BigInteger,Column,Index,Integer,MetaData,String,Table,func,literal_column,select,tuple_,update

from app import console_source_series_inputs as capture,console_generation_context as context

VERSION=1
metadata=MetaData()
jobs=Table('console_source_series_input_replays',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('source_tenant',String(64),nullable=False),Column('source_root',String(32),nullable=False),
    Column('source_generation',String(32),nullable=False),Column('source_id',BigInteger,nullable=False),
    Column('source_checksum',String(64),nullable=False),Column('data_sha256',String(64),nullable=False),
    Column('header_sha256',String(64),nullable=False),Column('row_count',BigInteger,nullable=False),
    Column('state',String(16),nullable=False),Column('cursor_kind',String(64),nullable=False),
    Column('cursor_id',BigInteger,nullable=False),Column('copied',BigInteger,nullable=False))
PINNED=(jobs.c.protocol!=literal_column(str(VERSION)))|jobs.c.state.not_in((literal_column("'RELEASED'"),literal_column("'CANCELLED'")))
Index('ix_source_series_replay_pin',jobs.c.source_tenant,jobs.c.source_generation,jobs.c.generation,
    postgresql_where=PINNED,sqlite_where=PINNED)


def _key(current,generation):return jobs.c.tenant_id==current['tenant_id'],jobs.c.generation==generation


def _get(connection,current,generation):
    from app import console_read_models as rm
    row=connection.execute(select(jobs).where(*_key(current,generation))).mappings().first()
    if (not row or row['protocol']!=VERSION or row['root_generation']!=current['generation']
            or row['source_tenant']==current['tenant_id'] or not row['source_tenant']
            or row['state'] not in {'COPYING','CERTIFYING','MATCH','MISMATCH','RELEASED','CANCELLED'}
            or any(not rm.completion_texts._hex(row[name]) for name in ('generation','source_generation','source_root'))
            or any(not rm.completion_texts._hex(row[name],64) for name in ('source_checksum','data_sha256','header_sha256'))
            or row['cursor_kind'] not in ('',*capture.KINDS)
            or any(type(row[name]) is not int or not 0<=row[name]<2**63 for name in ('cursor_id','copied','row_count'))
            or row['copied']>row['row_count'] or type(row['source_id']) is not int or not 0<row['source_id']<2**63):
        raise rm.ProjectionUnavailable('Replay de throughput incompatível; pin e insumos preservados.')
    return row


def _target(connection,current):
    from app import console_read_models as rm
    context.require_active();capture.frames._check(connection,current)
    with context.candidate():target=rm.state(connection)
    if target['tenant_id']==current['tenant_id'] or target['generation']==current['generation']:
        raise ValueError('Throughput replay requires an independent candidate')
    return target


def protects(connection,current,generation):
    return connection.execute(select(jobs.c.generation).where(jobs.c.source_tenant==current['tenant_id'],
        jobs.c.source_generation==generation,PINNED).limit(1)).first() is not None


def begin(connection,current,generation):
    from app import console_read_models as rm
    from app import console_flight_retention
    console_flight_retention.readable(connection,current,generation)
    target=_target(connection,current)
    with connection.begin_nested():
        original=capture._get(connection,current,generation)
        if original['state']!='SEALED' or original['seal_version']!=capture.certificates.VERSION:
            raise rm.ProjectionUnavailable('THROUGHPUT_DENSE_FENCE_REQUIRED')
        seal=capture.certificates.require(connection,current,original)
        point=uuid.uuid4().hex
        connection.execute(jobs.insert().values(tenant_id=target['tenant_id'],generation=point,protocol=VERSION,
            root_generation=target['generation'],source_tenant=current['tenant_id'],source_root=current['generation'],
            source_generation=generation,source_id=original['source_id'],source_checksum=seal['checksum'],
            data_sha256=seal['data_sha256'],header_sha256=seal['header_sha256'],row_count=seal['row_count'],
            state='COPYING',cursor_kind='',cursor_id=0,copied=0))
        # ABORTED is deliberately unreadable by the series kernel until the
        # copy finishes and a new dense certificate has been computed.
        columns={column.name:original[column.name] for column in capture.jobs.c}
        columns.update(tenant_id=target['tenant_id'],generation=point,root_generation=target['generation'],
            source_version=target['version'],state='ABORTED',error_code=None)
        connection.execute(capture.jobs.insert().values(**columns))
        capture.frames._check(connection,current)
        return point


def advance(connection,current,generation,*,limit=100):
    from app import console_read_models as rm
    target=_target(connection,current);capture.frames._check(connection,current,limit)
    with connection.begin_nested():
        row=_get(connection,target,generation)
        if (row['source_tenant'],row['source_root'])!=(current['tenant_id'],current['generation']):
            raise ValueError('Throughput replay original root changed')
        if row['state'] in {'MATCH','MISMATCH','RELEASED','CANCELLED'}:return 0
        original=capture._get(connection,current,row['source_generation'])
        old=capture.certificates.require(connection,current,original)
        if old['checksum']!=row['source_checksum'] or original['source_id']!=row['source_id']:
            raise rm.ProjectionUnavailable('Throughput original certificate changed')
        if row['state']=='COPYING':
            table=capture.rows;limit=min(limit,capture.PAGE_BYTES//capture.MAX_PACKET)
            columns=[func.substr(column,1,capture.MAX_PACKET+1).label(column.name)
                if column.name=='payload_json' else column for column in table.c]
            page=list(connection.execute(select(*columns).where(*capture._key(table,current,row['source_generation']),
                tuple_(table.c.entity_type,table.c.entity_id)>(row['cursor_kind'],row['cursor_id']))
                .order_by(table.c.entity_type,table.c.entity_id).limit(limit)).mappings())
            for item in page:
                if item['entity_type'] not in capture.KINDS:raise ValueError('Unknown throughput input kind')
                capture._decode(item,item['entity_type'])
            if row['copied']+len(page)>row['row_count']:raise ValueError('Throughput replay exceeds original row receipt')
            if page:connection.execute(table.insert(),[dict(item,tenant_id=target['tenant_id'],generation=generation) for item in page])
            values=dict(cursor_kind=page[-1]['entity_type'] if page else row['cursor_kind'],
                cursor_id=page[-1]['entity_id'] if page else row['cursor_id'],copied=row['copied']+len(page))
            if len(page)<limit:
                if values['copied']!=row['row_count']:
                    values['state']='MISMATCH'
                else:
                    values['state']='CERTIFYING'
                    connection.execute(update(capture.jobs).where(*capture._key(capture.jobs,target,generation)).values(state='CERTIFYING'))
            connection.execute(update(jobs).where(*_key(target,generation)).values(**values))
            used=max(1,len(page))
        else:
            with context.candidate():
                header=capture._get(connection,target,generation)
                used=capture.advance(connection,target,generation,limit=limit)
                header=capture._get(connection,target,generation)
                if header['state']=='SEALED':
                    actual=capture.certificates.require(connection,target,header)
                    matches=all(actual[name]==row[name] for name in ('data_sha256','header_sha256','row_count'))
                    connection.execute(update(jobs).where(*_key(target,generation)).values(state='MATCH' if matches else 'MISMATCH'))
                    if not matches:
                        connection.execute(update(capture.jobs).where(*capture._key(capture.jobs,target,generation))
                            .values(state='ABORTED',error_code='INPUT_DIGEST_MISMATCH'))
                    used=max(1,used)
        capture.frames._check(connection,current,limit)
        return used


def release(connection,current,generation,*,cancel=False):
    target=_target(connection,current)
    with connection.begin_nested():
        row=_get(connection,target,generation)
        if not cancel and row['state'] not in {'MATCH','MISMATCH','RELEASED'}:raise ValueError('Throughput replay is not finished')
        connection.execute(update(jobs).where(*_key(target,generation)).values(state='CANCELLED' if cancel else 'RELEASED'))
        capture.frames._check(connection,current)
