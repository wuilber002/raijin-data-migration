"""Root-only historical input replay into the fixed candidate namespace.

Copy inputs, never old counters/folds. Each page and cursor commit together;
an original point is pinned until explicit release. No scheduler/HTTP entry,
reader flag or source subscription is created here. Generation validation owns
the later decision whether this particular immutable point is still relevant.
"""
import json
import uuid

from sqlalchemy import BigInteger,Column,Index,Integer,MetaData,String,Table,Text,func,literal_column,select,tuple_,update

from app import console_generation_context as scope,console_completion_frames as frames
from app import console_completion_contexts as contexts,console_completion_queue_links as links
from app import console_completion_link_snapshots as certificates

VERSION=1
MAX_CURSOR=256
PAGE_BYTES=2*1024*1024
TABLES=(frames.copies,contexts.copies,links.rows)
metadata=MetaData()
jobs=Table('console_source_completion_replays',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('source_tenant',String(64),nullable=False),Column('source_root',String(32),nullable=False),
    Column('source_generation',String(32),nullable=False),Column('source_id',BigInteger,nullable=False),
    Column('source_checksum',String(64),nullable=False),Column('recoveries',BigInteger,nullable=False),
    Column('state',String(16),nullable=False),Column('table_index',Integer,nullable=False),
    Column('cursor_json',Text,nullable=False),Column('copied',BigInteger,nullable=False))
PINNED=(jobs.c.protocol!=literal_column(str(VERSION)))|jobs.c.state.not_in((literal_column("'RELEASED'"),literal_column("'CANCELLED'")))
Index('ix_source_completion_replay_pin',jobs.c.source_tenant,jobs.c.source_generation,jobs.c.generation,
    postgresql_where=PINNED,sqlite_where=PINNED)


def _key(current,generation):return jobs.c.tenant_id==current['tenant_id'],jobs.c.generation==generation


def _row(connection,current,generation):
    return connection.execute(select(*(func.substr(column,1,(MAX_CURSOR if column.name=='cursor_json' else column.type.length)+1)
        .label(column.name) if isinstance(column.type,(String,Text)) else column for column in jobs.c))
        .where(*_key(current,generation))).mappings().first()


def _get(connection,current,generation,*,_value=None):
    from app import console_read_models as rm
    row=_row(connection,current,generation) if _value is None else _value
    if (not row or type(row['protocol']) is not int or row['protocol']!=VERSION
            or row['root_generation']!=current['generation'] or row['tenant_id']==row['source_tenant']
            or not row['source_tenant'] or len(row['source_tenant'])>64
            or any(not rm.completion_texts._hex(row[name]) for name in ('generation','root_generation','source_root','source_generation'))
            or not rm.completion_texts._hex(row['source_checksum'],64)
            or row['state'] not in {'COPYING','REPLAYING','MATCH','MISMATCH','RELEASED','CANCELLED'}
            or any(type(row[name]) is not int or not 0<=row[name]<2**63 for name in ('recoveries','copied','table_index'))
            or row['table_index']>len(TABLES) or type(row['source_id']) is not int or not 0<row['source_id']<2**63
            or not isinstance(row['cursor_json'],str) or len(row['cursor_json'])>MAX_CURSOR):
        raise rm.ProjectionUnavailable('Replay histórico incompatível; insumos e pin preservados.')
    return row


def owned(connection,current,generation):
    value=_row(connection,current,generation)
    if value is None:return False
    row=_get(connection,current,generation,_value=value)
    return row['state'] in {'REPLAYING','MATCH','MISMATCH'} and row['table_index']==len(TABLES) and row['cursor_json']=='[]'


def protects(connection,current,generation):
    # Unknown metadata also protects: older code must not free its input.
    return connection.execute(select(jobs.c.generation).where(jobs.c.source_tenant==current['tenant_id'],
        jobs.c.source_generation==generation,PINNED)
        .limit(1)).first() is not None


def _candidate(connection,current):
    from app import console_read_models as rm
    scope.require_active();frames._check(connection,current)
    with scope.candidate():
        target=rm.state(connection)
        frames._check(connection,target)
    if target['tenant_id']==current['tenant_id'] or target['generation']==current['generation']:
        raise rm.ProjectionUnavailable('Replay exige namespace candidato independente.')
    return target


def begin(connection,current,source_generation):
    """Constant metadata admission; original headers are read, never copied totals."""
    from app import console_read_models as rm,console_source_completion_document as document
    from app import console_source_completion_builds as builds
    target=_candidate(connection,current)
    original=document.result(connection,current,source_generation)
    if certificates.fingerprint(connection,current,source_generation) is None:
        raise rm.ProjectionUnavailable('Ponto legado sem vínculos densos não pode ser reconstruído.')
    source=builds._get(connection,current,source_generation)
    generation=uuid.uuid4().hex
    with connection.begin_nested():
        connection.execute(jobs.insert().values(tenant_id=target['tenant_id'],generation=generation,protocol=VERSION,
            root_generation=target['generation'],source_tenant=current['tenant_id'],source_root=current['generation'],
            source_generation=source_generation,source_id=original['source_id'],source_checksum=original['checksum'],
            recoveries=source['summary']['lease_recovery_events'],state='COPYING',table_index=0,cursor_json='[]',copied=0))
        frame=dict(source['context']['frame'],tenant_id=target['tenant_id'],generation=generation,
            root_generation=target['generation'],source_version=target['version'])
        connection.execute(frames.frames.insert().values(**frame))
        header={name:source['context'][name] for name in contexts.jobs.c.keys()}
        header.update(tenant_id=target['tenant_id'],generation=generation,root_generation=target['generation'])
        connection.execute(contexts.jobs.insert().values(**header))
        frames._check(connection,current)
    return generation


def _page(connection,current,target,row,limit):
    from app import console_read_models as rm
    table=TABLES[row['table_index']]
    keys=list(table.primary_key)[2:]
    cursor=json.loads(row['cursor_json'])
    if (not isinstance(cursor,list) or cursor and len(cursor)!=len(keys)
            or any((type(value) is not int or not 0<=value<2**63) if isinstance(column.type,Integer)
                else (not isinstance(value,str) or len(value)>column.type.length) for column,value in zip(keys,cursor))):
        raise ValueError('Invalid historical replay cursor')
    kind=None
    if table is contexts.copies:
        probe=select(func.substr(table.c.entity_type,1,65)).where(table.c.tenant_id==row['source_tenant'],
            table.c.generation==row['source_generation'])
        if cursor:probe=probe.where(tuple_(*keys)>tuple(cursor))
        kind=connection.scalar(probe.order_by(*keys).limit(1))
        if kind is None:
            connection.execute(update(jobs).where(*_key(target,row['generation'])).values(
                table_index=row['table_index']+1,cursor_json='[]'))
            return 1
        if kind not in (*contexts.KINDS,'sources','runtime_settings'):raise ValueError('Unknown historical input kind')
    width=contexts._packet_bound(kind)+2048 if kind else 1024
    count=min(limit,max(1,PAGE_BYTES//width))
    query=select(*(func.substr(column,1,contexts._packet_bound(kind)+1).label(column.name)
        if column.name=='payload_json' else func.substr(column,1,column.type.length+1).label(column.name)
        if isinstance(column.type,String) and column.type.length else column for column in table.c)).where(
            table.c.tenant_id==row['source_tenant'],table.c.generation==row['source_generation'])
    if cursor:query=query.where(tuple_(*keys)>tuple(cursor))
    if kind:query=query.where(table.c.entity_type==kind)
    page=list(connection.execute(query.order_by(*keys).limit(count)).mappings())
    output=[]
    for item in page:
        frames._check(connection,current,limit)
        if type(item['protocol']) is not int or item['protocol']!=1:
            if not (table is links.rows and item['segment_id']==0 and item['protocol']==links.MATERIALIZED_MARKER):
                raise ValueError('Unknown historical input protocol')
        if table is contexts.copies:
            if (item['entity_type'] not in (*contexts.KINDS,'sources','runtime_settings') or type(item['entity_id']) is not int or item['entity_id']<=0
                    or type(item['member']) is not bool or type(item['valid']) is not bool
                    or type(item['present']) is not bool
                    or not isinstance(item['payload_json'],str) or len(item['payload_json'])>contexts._packet_bound(item['entity_type'])):
                raise ValueError('Unknown frozen context input')
            if item['valid']:contexts._decode(item,item['entity_type'])
            elif item['member']:raise ValueError('Invalid frozen member')
        elif table is frames.copies:
            if item['entity_type'] not in frames.KINDS or item['entity_id']<=0:raise ValueError('Invalid frozen frame kind')
            frames._validate(item,item['entity_type'])
        elif item['segment_id']==0:links._marker(connection,current,row['source_generation'])
        elif item['segment_id']>0:links._decode(item)
        else:raise ValueError('Invalid frozen reverse identity')
        value=dict(item,tenant_id=target['tenant_id'],generation=row['generation'])
        if table is links.rows and item['segment_id']==0:value['root_generation']=target['generation']
        output.append(value)
    if output:connection.execute(table.insert(),output)
    done=len(page)<count and table is not contexts.copies
    connection.execute(update(jobs).where(*_key(target,row['generation'])).values(
        table_index=row['table_index']+int(done),copied=row['copied']+len(page),
        cursor_json='[]' if done else rm.dumps([page[-1][column.name] for column in keys])))
    return max(1,len(page))


def advance(connection,current,generation,*,limit=100):
    """One admitted unit, including copy EOF, manifest, fold or comparison."""
    from app import console_read_models as rm,console_source_completion_document as document
    from app import console_source_completion_builds as builds
    frames._check(connection,current,limit)
    target=_candidate(connection,current)
    row=_get(connection,target,generation)
    if row['source_tenant']!=current['tenant_id'] or row['source_root']!=current['generation']:
        raise rm.ProjectionUnavailable('A origem do replay mudou; checkpoint preservado.')
    receipt=connection.execute(select(document.documents.c.protocol,document.documents.c.root_generation,
        document.documents.c.source_id,document.documents.c.checksum).where(*document._key(current,row['source_generation']))).first()
    if receipt!=(document.VERSION,current['generation'],row['source_id'],row['source_checksum']):
        raise rm.ProjectionUnavailable('Recibo original mudou durante replay; nenhum total copiado.')
    if row['state'] in {'MATCH','MISMATCH','RELEASED','CANCELLED'}:return 0
    with connection.begin_nested():
        if row['state']=='COPYING' and row['table_index']<len(TABLES):
            used=_page(connection,current,target,row,limit)
        elif row['state']=='COPYING':
            expected=certificates.fingerprint(connection,current,row['source_generation'])
            with scope.candidate():
                result=certificates.advance(connection,target,generation,limit=limit)
                used=result['used']
                if result['done']:
                    if certificates.fingerprint(connection,target,generation)!=expected:raise ValueError('Reverse inputs changed in replay')
                    _start_fold(connection,target,row)
        else:
            with scope.candidate():
                state=builds._get(connection,target,generation)
                if state['state']!='DONE':used=max(1,builds.advance(connection,target,generation,limit=limit))
                else:
                    right=document.result(connection,target,generation)['statistics']
                    right_series=builds.series.result(connection,target,generation)
                    used=1
            if state['state']=='DONE':
                left=document.result(connection,current,row['source_generation'])['statistics']
                left_series=builds.series.result(connection,current,row['source_generation'])
                left_fold=builds._get(connection,current,row['source_generation'])['summary']
                equal=(rm.dumps(left)==rm.dumps(right) and rm.dumps(left_series)==rm.dumps(right_series)
                    and rm.dumps(left_fold)==rm.dumps(state['summary']))
                connection.execute(update(jobs).where(*_key(target,generation)).values(state='MATCH' if equal else 'MISMATCH'))
        frames._check(connection,current,limit)
        return used


def _start_fold(connection,current,row):
    from app import console_read_models as rm,console_source_completion_builds as builds
    summary=dict.fromkeys(builds.COUNTERS,0)
    # The historical event count is an explicit scalar input, not a copied fold
    # of objects/queues. It is tied to the signed original document at admission.
    summary.update(lease_recovery_events=row['recoveries'],restore_expected=builds.windows.empty(),
        restore_actual=builds.windows.empty(),transfer_actual=builds.windows.empty(),
        idle=dict.fromkeys(builds.IDLE,0),batch_stats=builds.batch_stats.empty())
    connection.execute(builds.jobs.insert().values(tenant_id=current['tenant_id'],generation=row['generation'],
        protocol=builds.JOB_VERSION,root_generation=current['generation'],source_id=row['source_id'],
        state='BUILDING',phase='OBJECTS',object_cursor=0,wave_cursor=0,link_parent_complete=False,summary_json=rm.dumps(summary)))
    connection.execute(update(jobs).where(*_key(current,row['generation'])).values(state='REPLAYING'))


def release(connection,current,generation,*,cancel=False):
    """Explicit owner decision after comparison/cancellation, no input deletion."""
    from app import console_read_models as rm
    target=_candidate(connection,current);row=_get(connection,target,generation)
    if not cancel and row['state'] not in {'MATCH','MISMATCH'}:raise rm.ProjectionUnavailable('Replay ainda não terminou.')
    connection.execute(update(jobs).where(*_key(target,generation)).values(state='CANCELLED' if cancel else 'RELEASED'))
