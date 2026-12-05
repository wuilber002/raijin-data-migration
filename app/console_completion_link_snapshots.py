"""Bounded manifests of sealed reverse-link inputs, not live queue queries.

Only Root folds the immutable point after capture closes. Data marker v2 means
consumed LIVE rows were copied atomically with each producer page. A manifest
does not upgrade legacy sparse v1 before-images into complete input evidence.
"""
import hashlib

from sqlalchemy import BigInteger,Column,Integer,MetaData,String,Table,func,select,update

from app import console_completion_queue_links as links,console_completion_windows as windows

VERSION=1
INITIAL=hashlib.sha256(b'raijin.source.reverse-inputs.v1').hexdigest()
metadata=MetaData()
manifests=Table('console_completion_link_manifests',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('source_id',BigInteger,nullable=False),Column('state',String(16),nullable=False),
    Column('ceiling_id',BigInteger,nullable=False),Column('cursor_id',BigInteger,nullable=False),
    Column('row_count',BigInteger,nullable=False),Column('data_sha256',String(64),nullable=False),
    Column('checksum',String(64),nullable=False))


def _key(current,generation):return manifests.c.tenant_id==current['tenant_id'],manifests.c.generation==generation


def _json(value):
    from app import console_read_models as rm
    return rm.dumps(value)


def _hash(value):return hashlib.sha256(_json(value).encode('ascii')).hexdigest()


def _checksum(value):
    return _hash({name:value[name] for name in ('tenant_id','generation','protocol','root_generation','source_id',
        'state','ceiling_id','cursor_id','row_count','data_sha256')})


def _row(connection,current,generation):
    return connection.execute(select(*(func.substr(column,1,column.type.length+1).label(column.name)
        if isinstance(column.type,String) else column for column in manifests.c)).where(*_key(current,generation))).mappings().first()


def validate(row,current,generation,source):
    from app import console_completion_texts as texts
    integer=lambda value:type(value) is int and 0<=value<=windows.MAX_COUNT
    if (not row or row['tenant_id']!=current['tenant_id'] or row['generation']!=generation
            or row['root_generation']!=current['generation'] or type(row['protocol']) is not int or row['protocol']!=VERSION
            or not texts._hex(generation) or not texts._hex(row['root_generation'])
            or type(source) is not int or not 0<source<=windows.MAX_COUNT or row['source_id']!=source
            or row['state'] not in {'BUILDING','SEALED'}
            or any(not integer(row[name]) for name in ('ceiling_id','cursor_id','row_count'))
            or not row['row_count']<=row['cursor_id']<=row['ceiling_id']
            or row['state']=='SEALED' and row['cursor_id']!=row['ceiling_id']
            or not texts._hex(row['data_sha256'],64) or not texts._hex(row['checksum'],64)
            or row['row_count']==0 and row['data_sha256']!=INITIAL or _checksum(row)!=row['checksum']):
        raise ValueError('Invalid immutable reverse input manifest')
    return row


def advance(connection,current,generation,*,limit=100):
    from app import console_completion_frames as frames,console_completion_contexts as contexts
    from app import console_read_models as rm
    frames._check(connection,current,limit)
    point=contexts._get(connection,current,generation)
    marker=links._marker(connection,current,generation)
    if marker['protocol']==links.VERSION:return dict(used=1,done=True,legacy=True)
    if point['state']!='SEALED' or marker['ceiling_id']!=point['frontiers'][links.KIND]:
        raise rm.ProjectionUnavailable('Manifesto reverso exige insumos já selados.')
    with connection.begin_nested():
        row=_row(connection,current,generation)
        if row is None:
            if connection.execute(select(links.rows.c.segment_id).where(*links._key(current,generation),
                    links.rows.c.segment_id<0).limit(1)).first():raise ValueError('Invalid reverse input identity')
            values=dict(tenant_id=current['tenant_id'],generation=generation,protocol=VERSION,
                root_generation=current['generation'],source_id=point['source_id'],state='BUILDING',
                ceiling_id=marker['ceiling_id'],cursor_id=0,row_count=0,data_sha256=INITIAL)
            connection.execute(manifests.insert().values(**values,checksum=_checksum(values)))
            frames._check(connection,current,limit)
            return dict(used=1,done=False)
        validate(row,current,generation,point['source_id'])
        if row['ceiling_id']!=marker['ceiling_id']:raise ValueError('Reverse manifest frontier changed')
        if row['state']=='SEALED':return dict(used=1,done=True)
        page=list(connection.execute(select(links.rows).where(*links._key(current,generation),
            links.rows.c.segment_id>row['cursor_id']).order_by(links.rows.c.segment_id).limit(limit)).mappings())
        digest=row['data_sha256'];count=row['row_count']
        for item in page:
            frames._check(connection,current,limit)
            if not row['cursor_id']<item['segment_id']<=row['ceiling_id']:raise ValueError('Reverse manifest identity exceeds its point')
            value=links._decode(item)
            body=dict(id=item['segment_id'],value=None if value is None else dict(queue_id=value['queue_id'],
                started_at=value['started_at'].isoformat()))
            digest=_hash(dict(previous=digest,item=body));count+=1
        done=len(page)<limit
        values=dict(row,state='SEALED' if done else 'BUILDING',row_count=count,data_sha256=digest,
            cursor_id=row['ceiling_id'] if done else page[-1]['segment_id'])
        values['checksum']=_checksum(values);validate(values,current,generation,point['source_id'])
        connection.execute(update(manifests).where(*_key(current,generation)).values(
            **{name:values[name] for name in ('state','row_count','data_sha256','cursor_id','checksum')}))
        frames._check(connection,current,limit)
        return dict(used=max(1,len(page)),done=done)


def fingerprint(connection,current,generation):
    from app import console_completion_contexts as contexts,console_read_models as rm
    point=contexts._get(connection,current,generation)
    marker=links._marker(connection,current,generation)
    if marker['protocol']==links.VERSION:return None
    row=validate(_row(connection,current,generation),current,generation,point['source_id'])
    if point['state']!='SEALED' or row['state']!='SEALED' or row['ceiling_id']!=marker['ceiling_id']:
        raise rm.ProjectionUnavailable('Manifesto reverso incompleto; ponto preservado.')
    return dict(protocol=VERSION,ceiling_id=row['ceiling_id'],row_count=row['row_count'],data_sha256=row['data_sha256'])


def authorize(connection,current,generation,parents):
    from app import console_source_completion_builds as builds,console_read_models as rm
    try: certificate=fingerprint(connection,current,generation)
    except (ValueError,TypeError,KeyError) as error:
        raise rm.ProjectionUnavailable('Manifesto reverso incompatível; nenhuma cobertura inferida.') from error
    if certificate is None:
        raise rm.ProjectionUnavailable('Ponto legado tem somente before-images, não vínculos materializados completos.')
    header=connection.execute(select(builds.jobs.c.protocol,builds.jobs.c.root_generation,builds.jobs.c.source_id,
        builds.jobs.c.state,builds.jobs.c.phase).where(*builds._key(builds.jobs,current,generation))).first()
    point=builds.contexts._get(connection,current,generation)
    rebuilding=False
    if header==(builds.JOB_VERSION,current['generation'],point['source_id'],'BUILDING','QUEUE_LINKS'):
        from app import console_source_completion_replay as replay
        rebuilding=replay.owned(connection,current,generation)
    if not rebuilding and header!=(builds.JOB_VERSION,current['generation'],point['source_id'],'DONE','COMPLETION_DOCUMENT'):
        raise rm.ProjectionUnavailable('Leitura selada exige ponto de source concluído.')
    found=list(connection.execute(select(builds.queues.c.queue_id,builds.queues.c.protocol,builds.queues.c.links_done)
        .where(*builds._key(builds.queues,current,generation),builds.queues.c.queue_id.in_(parents))))
    if len(found)!=len(parents) or any(item[1]!=builds.VERSION or not rebuilding and item[2] is not True for item in found):
        raise rm.ProjectionUnavailable('Fila fora da cobertura congelada concluída; nenhum zero inferido.')
    # A derived completion flag alone cannot expand the immutable input scope.
    # These are bounded exact-PK reads, never sealed lookup() with LIVE fallback.
    saved=builds.contexts._rows(connection,current,generation,'transfer_queue_items',parents)
    try:
        for identity in parents:
            value=builds.inputs.packet('transfer_queue_items',builds.contexts._decode(saved[identity],'transfer_queue_items'))
            if value['source_id']!=point['source_id']:raise ValueError('Foreign frozen queue')
    except (ValueError,TypeError,KeyError) as error:
        raise rm.ProjectionUnavailable('Fila não pertence aos insumos próprios congelados; cobertura preservada.') from error
