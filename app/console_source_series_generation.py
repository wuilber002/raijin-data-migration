"""Paid reconstruction of a source's historical throughput matrix.

This is the private generation-pair producer, not a public promotion receipt.
Each parent can name a different frozen input point. Inputs are replayed once
per point; bins and parents are recomputed, never copied as evidence. Validation
tracking and the final public promotion fence are separate admission gates.
"""
import hashlib
import json

from sqlalchemy import BigInteger,Boolean,Column,DateTime,Index,Integer,MetaData,String,Table,Text,delete,func,select,tuple_,update

from app import console_generation_context as context,console_source_series_driver as driver
from app import console_source_series_replay as replay,console_source_series as series

VERSION=1
MAX_CONTROL=4096
POLICY_FIELDS=('protocol','root_generation','enabled','state','desired_revision','captured_revision',
    'generation','last_generation','resolution','cleanup_cursor_json','failures','error_code','retry_at')
PHASES=('WAITING','REFERENCES','INPUTS','MATRIX','POLICY','VERIFY','RELEASE','DONE','CLEANUP')
metadata=MetaData()
pairs=Table('console_source_series_generation_pairs',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('source_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('execution_id',String(32),nullable=False),Column('state',String(16),nullable=False),
    Column('policy_json',Text,nullable=False),Column('basis',BigInteger,nullable=False),
    Column('cursor',Integer,nullable=False),Column('parent_count',Integer,nullable=False),
    Column('digest',String(64),nullable=False),Column('last_served',BigInteger,nullable=False),
    Index('ix_source_series_generation_due','tenant_id','execution_id','state','last_served','source_id'))
references=Table('console_source_series_generation_references',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('source_id',BigInteger,primary_key=True),
    Column('resolution',Integer,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('root_generation',String(32),nullable=False),Column('generation',String(32),nullable=False),
    Column('checksum',String(64),nullable=False),Column('sampled_at',DateTime(timezone=True),nullable=False),
    Column('input_stale',Boolean,nullable=False),Column('state',String(16),nullable=False),
    Column('cleanup_cursor',Text,nullable=False))
points=Table('console_source_series_generation_points',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('source_id',BigInteger,primary_key=True),
    Column('generation',String(32),primary_key=True),Column('protocol',Integer,nullable=False),
    Column('root_generation',String(32),nullable=False),Column('point',String(32),nullable=False),
    Column('base_pruned',Boolean,nullable=False),Column('base_cleanup_cursor',Text,nullable=False),
    Column('state',String(16),nullable=False),
    Index('ix_source_series_generation_point_due','tenant_id','source_id','state','generation'))
INITIAL=hashlib.sha256(b'raijin.source-series-matrix.v1').hexdigest()


def hold_expression(current,source):
    """Hold only the next point of this source, never its finite active point."""
    from app import console_read_models as rm
    job=rm.generation_rebuild.jobs
    return select(pairs.c.source_id).select_from(pairs.join(job,
        (pairs.c.tenant_id==job.c.candidate_tenant)&(pairs.c.execution_id==job.c.execution_id))).where(
            job.c.id==1,job.c.active_tenant==current['tenant_id'],job.c.active_generation==current['generation'],
            job.c.state.in_(('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY')),
            pairs.c.source_id==source).correlate(driver.jobs).exists()


def _key(table,target,source):return table.c.tenant_id==target['tenant_id'],table.c.source_id==source


def _target(connection,current):
    return replay._target(connection,current)


def _read(connection,target,source):
    from app import console_read_models as rm
    row=connection.execute(select(*(func.substr(column,1,MAX_CONTROL+1).label(column.name)
        if isinstance(column.type,Text) else column for column in pairs.c)).where(*_key(pairs,target,source))).mappings().first()
    if row and (row['protocol']!=VERSION or row['root_generation']!=target['generation'] or row['state'] not in PHASES
            or not rm.completion_texts._hex(row['execution_id']) or not rm.completion_texts._hex(row['digest'],64)
            or any(type(row[name]) is not int or not 0<=row[name]<2**63 for name in ('basis','last_served'))
            or type(row['cursor']) is not int or not 0<=row['cursor']<=driver.MAX_RESOLUTION
            or type(row['parent_count']) is not int or not 0<=row['parent_count']<=337
            or len(row['policy_json'])>MAX_CONTROL):raise ValueError('Unknown throughput generation pair')
    if row:
        value=json.loads(row['policy_json'])
        if value is not None and (not isinstance(value,dict) or set(value)!=set(POLICY_FIELDS)):
            raise ValueError('Unknown frozen throughput policy')
    return row


def _policy(connection,current,source):
    from app import console_read_models as rm
    row=driver._row(connection,current,source)
    if row is None:return None
    if not driver._valid(row,current):raise ValueError('Unknown throughput subscription')
    if row['state'] in {'CAPTURING','BUILDING','PRUNING'}:
        raise rm.ProjectionUnavailable('SOURCE_SERIES_POINT_IN_FLIGHT')
    value={name:row[name] for name in POLICY_FIELDS}
    if value['retry_at'] is not None:value['retry_at']=series.windows._time(value['retry_at']).isoformat()
    return value


def _semantic(policy):
    if policy is None:return None
    value=dict(policy)
    desired,captured=value.pop('desired_revision'),value['captured_revision']
    value.pop('cleanup_cursor_json')  # No frozen policy is executing PRUNING.
    value.update(has_capture=captured is not None,revision_gap=captured!=desired)
    return value


def _policy_semantic(row):
    if row is None:return None
    value={name:row[name] for name in POLICY_FIELDS}
    if value['retry_at'] is not None:value['retry_at']=series.windows._time(value['retry_at']).isoformat()
    return _semantic(value)


def _parent(connection,current,source,resolution):
    from app import console_read_models as rm
    row=connection.execute(select(*(func.substr(column,1,driver.MAX_BODY+1).label(column.name)
        if column.name=='payload_json' else column for column in driver.parents.c)).where(
            driver._key(driver.parents,current),driver.parents.c.source_id==source,driver.parents.c.resolution==resolution)).mappings().first()
    if row is None:return None
    if (row['protocol']!=driver.VERSION or row['root_generation']!=current['generation']
            or not rm.completion_texts._hex(row['generation']) or not rm.completion_texts._hex(row['checksum'],64)
            or type(row['input_revision']) is not int or not 0<=row['input_revision']<=current['version']
            or series.windows._time(row['sampled_at']) is None or series.windows._time(row['computed_at']) is None
            or not isinstance(row['payload_json'],str) or len(row['payload_json'])>driver.MAX_BODY
            or hashlib.sha256(row['payload_json'].encode('ascii')).hexdigest()!=row['checksum']):
        raise ValueError('Unknown throughput parent')
    from app import console_source_series_publication as publication
    if publication.signed(row):publication.verify(connection,current,row)
    return row


def request(connection,current,source,execution_id):
    """Record exact-source intent only. The caller owns validation admission."""
    from app import console_read_models as rm
    target=_target(connection,current)
    if type(source) is not int or not 0<source<2**63 or not rm.completion_texts._hex(execution_id):
        raise ValueError('Exact source and execution required')
    with connection.begin_nested():
        row=_read(connection,target,source)
        if row:
            if row['execution_id']!=execution_id:raise ValueError('Throughput pair belongs to another execution')
            return row
        connection.execute(pairs.insert().values(tenant_id=target['tenant_id'],source_id=source,protocol=VERSION,
            root_generation=target['generation'],execution_id=execution_id,state='WAITING',policy_json='null',
            basis=0,cursor=0,parent_count=0,digest=INITIAL,last_served=0))
        driver.capture.frames._check(connection,current)
        return _read(connection,target,source)


def _point(connection,current,target,source,generation):
    from app import console_read_models as rm
    row=connection.execute(select(*_point_columns()).where(*_key(points,target,source),points.c.generation==generation)).mappings().first()
    if row:
        if (row['protocol']!=VERSION or row['root_generation']!=target['generation']
                or not rm.completion_texts._hex(row['point']) or row['state'] not in {'COPYING','READY','RELEASED'}
                or type(row['base_pruned']) is not bool or len(row['base_cleanup_cursor'])>driver.retention.MAX_CURSOR):
            raise ValueError('Unknown throughput matrix point')
        receipt=replay._get(connection,target,row['point'])
        if (receipt['source_generation']!=generation or receipt['source_id']!=source
                or receipt['source_tenant']!=current['tenant_id'] or receipt['source_root']!=current['generation']):
            raise ValueError('Throughput replay point ownership changed')
        return row
    point=replay.begin(connection,current,generation)
    with context.candidate():receipt=replay._get(connection,target,point)
    if receipt['source_id']!=source:raise ValueError('Throughput matrix input belongs to another source')
    connection.execute(points.insert().values(tenant_id=target['tenant_id'],source_id=source,generation=generation,
        protocol=VERSION,root_generation=target['generation'],point=point,state='COPYING',base_pruned=False,base_cleanup_cursor='[]'))
    return connection.execute(select(*_point_columns()).where(*_key(points,target,source),points.c.generation==generation)).mappings().one()


def _point_columns():
    return [func.substr(column,1,driver.retention.MAX_CURSOR+1).label(column.name)
        if column.name=='base_cleanup_cursor' else column for column in points.c]


def _reference(connection,target,row):
    from app import console_read_models as rm
    if (row['protocol']!=VERSION or row['root_generation']!=target['generation']
            or not driver.MIN_RESOLUTION<=row['resolution']<=driver.MAX_RESOLUTION
            or not rm.completion_texts._hex(row['generation']) or not rm.completion_texts._hex(row['checksum'],64)
            or row['state'] not in {'FROZEN','PRUNING','DONE'} or type(row['input_stale']) is not bool
            or len(row['cleanup_cursor'])>driver.retention.MAX_CURSOR):raise ValueError('Unknown throughput matrix reference')
    return row


def _reference_columns():
    return [func.substr(column,1,driver.retention.MAX_CURSOR+1).label(column.name)
        if column.name=='cleanup_cursor' else column for column in references.c]


def _same_parent(parent,reference,policy):
    return bool(parent and parent['generation']==reference['generation'] and parent['checksum']==reference['checksum']
        and series.windows._time(parent['sampled_at'])==series.windows._time(reference['sampled_at'])
        and (parent['input_revision']!=policy['desired_revision'])==reference['input_stale'])


def _kernel(connection,target,point,resolution,limit):
    row=connection.execute(select(series.jobs.c.protocol).where(*series._key(series.jobs,target,point,resolution))).first()
    if row is None:
        series.begin(connection,target,point,resolution=resolution,input_kind='throughput',
            base_resolution=driver.MIN_RESOLUTION if resolution>driver.MIN_RESOLUTION else None)
        return 1,False
    if series._get(connection,target,point,resolution)['phase']=='DONE':return 0,True
    return series.advance(connection,target,point,resolution=resolution,limit=limit),False


def _prune_base(connection,target,point,limit):
    # A point whose published references start above 24 still needs canonical
    # inputs from that base, but not its temporary sweep events. Delete a paid
    # PK page with a durable cursor, not a repeatedly rescanned deleted prefix.
    from app import console_read_models as rm
    if point['base_pruned']:return 0
    keys,cursor=driver.retention._cursor(point['base_cleanup_cursor'],series.events)
    query=select(*keys,series.events.c.protocol).where(
        *series._key(series.events,target,point['point'],driver.MIN_RESOLUTION))
    if cursor:query=query.where(tuple_(*keys)>tuple_(*cursor))
    page=list(connection.execute(query.order_by(*keys).limit(limit)))
    if any(item[-1]!=series.VERSION for item in page):raise ValueError('Future base throughput events preserved')
    if page:connection.execute(delete(series.events).where(*series._key(series.events,target,point['point'],driver.MIN_RESOLUTION),
        tuple_(*keys).in_([tuple(item[:-1]) for item in page])))
    values=dict(base_cleanup_cursor=rm.dumps(list(page[-1][:-1]))) if page else dict(base_pruned=True)
    connection.execute(update(points).where(*_key(points,target,point['source_id']),points.c.generation==point['generation']).values(**values))
    return max(1,len(page))


def _matrix(connection,current,target,pair,limit):
    from app import console_read_models as rm
    source=pair['source_id'];policy=json.loads(pair['policy_json'])
    row=connection.execute(select(*_reference_columns()).where(*_key(references,target,source),
            references.c.resolution>pair['cursor']).order_by(references.c.resolution).limit(1)).mappings().first()
    if row is None:
        connection.execute(update(pairs).where(*_key(pairs,target,source)).values(state='POLICY',cursor=0))
        return 1
    _reference(connection,target,row)
    point=_point(connection,current,target,source,row['generation'])
    if point['state']!='READY':raise ValueError('Throughput input is not verified')
    generation=point['point'];resolution=row['resolution']
    if row['state']=='PRUNING':
        keys,cursor=driver.retention._cursor(row['cleanup_cursor'],series.events)
        query=select(*keys,series.events.c.protocol).where(*series._key(series.events,target,generation,resolution))
        if cursor:query=query.where(tuple_(*keys)>tuple_(*cursor))
        page=list(connection.execute(query.order_by(*keys).limit(limit)))
        if any(item[-1]!=series.VERSION for item in page):raise ValueError('Future throughput events preserved')
        if page:
            connection.execute(delete(series.events).where(*series._key(series.events,target,generation,resolution),
                tuple_(*keys).in_([tuple(item[:-1]) for item in page])))
            connection.execute(update(references).where(*_key(references,target,source),references.c.resolution==resolution)
                .values(cleanup_cursor=rm.dumps(list(page[-1][:-1]))))
        else:
            connection.execute(update(references).where(*_key(references,target,source),references.c.resolution==resolution).values(state='DONE'))
            connection.execute(update(pairs).where(*_key(pairs,target,source)).values(cursor=resolution))
        return max(1,len(page))
    with context.candidate():
        used,done=_kernel(connection,target,generation,driver.MIN_RESOLUTION,limit)
        if used or not done:return used
        if resolution>driver.MIN_RESOLUTION:
            used=_prune_base(connection,target,point,limit)
            if used:return used
            used,done=_kernel(connection,target,generation,resolution,limit)
            if used or not done:return used
        raw=rm.dumps(series.result(connection,target,generation,resolution=resolution))
    if len(raw)>driver.MAX_BODY or hashlib.sha256(raw.encode('ascii')).hexdigest()!=row['checksum']:
        raise ValueError('SOURCE_SERIES_MATRIX_MISMATCH')
    if not _same_parent(_parent(connection,current,source,resolution),row,policy):raise ValueError('Throughput original parent changed')
    values=dict(tenant_id=target['tenant_id'],source_id=source,resolution=resolution,protocol=driver.VERSION,
        root_generation=target['generation'],generation=generation,input_revision=pair['basis']-int(row['input_stale']),
        sampled_at=row['sampled_at'],computed_at=rm.now(),payload_json=raw,checksum=row['checksum'])
    previous=_parent(connection,target,source,resolution)
    if previous is not None:raise ValueError('Candidate throughput parent already exists')
    from app import console_source_series_publication as publication
    with context.candidate():
        values=publication.bind(connection,target,values)
        connection.execute(driver.parents.insert().values(**values))
        connection.execute(update(rm.control).where(rm.control.c.id==2).values(version=target['version']+1,updated_at=rm.now()))
    connection.execute(update(references).where(*_key(references,target,source),references.c.resolution==resolution)
        .values(state='PRUNING',cleanup_cursor='[]'))
    return 1


def _mapped_policy(connection,current,target,pair):
    value=json.loads(pair['policy_json'])
    if value is None:return None
    result=dict(value,tenant_id=target['tenant_id'],source_id=pair['source_id'],root_generation=target['generation'],
        desired_revision=pair['basis'],captured_revision=None if value['captured_revision'] is None else
            pair['basis']-int(value['captured_revision']!=value['desired_revision']),last_served=0)
    for name in ('generation','last_generation'):
        if value[name] is not None:
            point=_point(connection,current,target,pair['source_id'],value[name])
            if point['state'] not in {'READY','RELEASED'}:raise ValueError('Unverified throughput policy point')
            result[name]=point['point']
    if result['retry_at'] is not None:result['retry_at']=series.windows._time(result['retry_at'])
    return result


def advance(connection,current,source,*,limit=100):
    """One atomic, paid page. Never called by a GET or an implicit startup."""
    from app import console_read_models as rm
    if type(source) is not int or not 0<source<2**63:raise ValueError('Exact source required')
    target=_target(connection,current);driver.capture.frames._check(connection,current,limit)
    with connection.begin_nested():
        pair=_read(connection,target,source)
        if pair is None:raise ValueError('Throughput pair was not requested')
        if pair['state']=='DONE':return 0
        used=_advance(connection,current,target,pair,limit)
        connection.execute(update(pairs).where(*_key(pairs,target,source)).values(last_served=current['version']+1))
        driver.capture.frames._check(connection,current,limit)
        return max(1,used)


def _advance(connection,current,target,pair,limit):
    from app import console_read_models as rm
    source=pair['source_id'];state=pair['state'];policy=json.loads(pair['policy_json'])
    if state=='CLEANUP':return _cleanup(connection,current,target,pair,limit)
    if state=='WAITING':
        policy=_policy(connection,current,source)
        for clause in (driver.parents.c.resolution<driver.MIN_RESOLUTION,driver.parents.c.resolution>driver.MAX_RESOLUTION):
            if connection.execute(select(driver.parents.c.resolution).where(driver._key(driver.parents,current),
                    driver.parents.c.source_id==source,clause).limit(1)).first():raise ValueError('Unknown throughput resolution')
        if driver._row(connection,target,source) is not None or connection.execute(select(driver.parents.c.resolution).where(
                driver._key(driver.parents,target),driver.parents.c.source_id==source).limit(1)).first():
            raise ValueError('Candidate source already has throughput state')
        basis=target['version']+1
        connection.execute(update(rm.control).where(rm.control.c.id==2).values(version=basis,updated_at=rm.now()))
        target=dict(target,version=basis)
        for name in ('generation','last_generation'):
            if policy and policy[name] is not None:_point(connection,current,target,source,policy[name])
        connection.execute(update(pairs).where(*_key(pairs,target,source)).values(
            policy_json=rm.dumps(policy),basis=basis,state='REFERENCES',cursor=driver.MIN_RESOLUTION-1))
        return 1
    if _semantic(_policy(connection,current,source))!=_semantic(policy):raise ValueError('Throughput original policy changed')
    if state=='REFERENCES':
        identity=connection.scalar(select(driver.parents.c.resolution).where(driver._key(driver.parents,current),
            driver.parents.c.source_id==source,driver.parents.c.resolution>pair['cursor']).order_by(driver.parents.c.resolution).limit(1))
        if identity is None:
            if policy and policy['state']=='CURRENT' and (pair['parent_count']!=337 or policy['last_generation'] is None):
                raise ValueError('Current throughput matrix is incomplete')
            connection.execute(update(pairs).where(*_key(pairs,target,source)).values(state='INPUTS',cursor=0))
            return 1
        parent=_parent(connection,current,source,identity)
        if (policy is None or not driver.MIN_RESOLUTION<=identity<=driver.MAX_RESOLUTION
                or policy['captured_revision'] is None or parent['input_revision']>policy['captured_revision']
                or policy['state']=='CURRENT' and parent['generation']!=policy['last_generation']):
            raise ValueError('Throughput matrix does not match its policy')
        point=_point(connection,current,target,source,parent['generation'])
        original=driver.capture._get(connection,current,parent['generation'])
        if series.windows._time(original['sampled_at'])!=series.windows._time(parent['sampled_at']):
            raise ValueError('Throughput parent sample differs from its frozen input')
        connection.execute(references.insert().values(tenant_id=target['tenant_id'],source_id=source,resolution=identity,
            protocol=VERSION,root_generation=target['generation'],generation=parent['generation'],checksum=parent['checksum'],
            sampled_at=parent['sampled_at'],input_stale=parent['input_revision']!=policy['desired_revision'],state='FROZEN',cleanup_cursor='[]'))
        connection.execute(update(pairs).where(*_key(pairs,target,source)).values(cursor=identity,parent_count=pair['parent_count']+1))
        return 1
    if state=='INPUTS':
        row=connection.execute(select(*_point_columns()).where(*_key(points,target,source),points.c.state=='COPYING')
            .order_by(points.c.generation).limit(1)).mappings().first()
        if row is None:
            connection.execute(update(pairs).where(*_key(pairs,target,source)).values(state='MATRIX',cursor=driver.MIN_RESOLUTION-1));return 1
        point=_point(connection,current,target,source,row['generation'])
        used=replay.advance(connection,current,point['point'],limit=limit)
        with context.candidate():result=replay._get(connection,target,point['point'])
        if result['state']=='MISMATCH':raise ValueError('SOURCE_SERIES_INPUT_MISMATCH')
        if result['state']=='MATCH':connection.execute(update(points).where(*_key(points,target,source),points.c.generation==row['generation']).values(state='READY'))
        return used
    if state=='MATRIX':return _matrix(connection,current,target,pair,limit)
    if state=='POLICY':
        values=_mapped_policy(connection,current,target,pair)
        previous=driver._row(connection,target,source)
        if previous is not None:raise ValueError('Candidate throughput policy already exists')
        if values is not None:connection.execute(driver.jobs.insert().values(**values))
        connection.execute(update(pairs).where(*_key(pairs,target,source)).values(state='VERIFY',cursor=driver.MIN_RESOLUTION-1))
        return 1
    if state=='VERIFY':
        row=connection.execute(select(*_reference_columns()).where(*_key(references,target,source),references.c.resolution>pair['cursor'])
            .order_by(references.c.resolution).limit(1)).mappings().first()
        if row is not None:
            _reference(connection,target,row)
            original=_parent(connection,current,source,row['resolution']);actual=_parent(connection,target,source,row['resolution'])
            point=_point(connection,current,target,source,row['generation'])
            if (row['state']!='DONE' or not _same_parent(original,row,policy) or actual is None
                    or actual['generation']!=point['point'] or actual['checksum']!=row['checksum']
                    or series.windows._time(actual['sampled_at'])!=series.windows._time(row['sampled_at'])
                    or actual['input_revision']!=pair['basis']-int(row['input_stale'])):
                raise ValueError('Throughput matrix verification failed')
            value={name:row[name] for name in ('resolution','generation','checksum','input_stale')}
            value['sampled_at']=series.windows._time(row['sampled_at']).isoformat()
            digest=hashlib.sha256(bytes.fromhex(pair['digest'])+rm.dumps(value).encode('ascii')).hexdigest()
            connection.execute(update(pairs).where(*_key(pairs,target,source)).values(cursor=row['resolution'],digest=digest));return 1
        expected=_mapped_policy(connection,current,target,pair);actual=driver._row(connection,target,source)
        if (expected is None)!=(actual is None):raise ValueError('Throughput policy verification failed')
        if expected is not None:
            if not driver._valid(actual,target) or _policy_semantic(expected)!=_policy_semantic(actual):
                raise ValueError('Throughput policy verification failed')
        connection.execute(update(pairs).where(*_key(pairs,target,source)).values(state='RELEASE'));return 1
    if state=='RELEASE':
        row=connection.execute(select(*_point_columns()).where(*_key(points,target,source),points.c.state=='READY').order_by(points.c.generation).limit(1)).mappings().first()
        if row:
            _point(connection,current,target,source,row['generation'])
            replay.release(connection,current,row['point'])
            connection.execute(update(points).where(*_key(points,target,source),points.c.generation==row['generation']).values(state='RELEASED'));return 1
        connection.execute(update(pairs).where(*_key(pairs,target,source)).values(state='DONE'));return 1
    raise ValueError('Unknown throughput matrix phase')


def cancel(connection,current,source):
    target=_target(connection,current)
    with connection.begin_nested():
        if _read(connection,target,source) is None:return
        connection.execute(update(pairs).where(*_key(pairs,target,source)).values(state='CLEANUP',cursor=0))
        driver.capture.frames._check(connection,current)


def _cleanup(connection,current,target,pair,limit):
    source=pair['source_id']
    if pair['cursor']==0:
        owner=driver._row(connection,target,source)
        if owner is not None:
            expected=_mapped_policy(connection,current,target,pair)
            if expected is None or not driver._valid(owner,target):raise ValueError('Future throughput policy preserved')
            if _policy_semantic(owner)!=_policy_semantic(expected):raise ValueError('Changed candidate throughput policy preserved')
            connection.execute(delete(driver.jobs).where(driver._key(driver.jobs,target),driver.jobs.c.source_id==source))
        connection.execute(update(pairs).where(*_key(pairs,target,source)).values(cursor=1))
        return 1
    row=connection.execute(select(*_point_columns()).where(*_key(points,target,source)).order_by(points.c.generation).limit(1)).mappings().first()
    if row:
        _point(connection,current,target,source,row['generation'])
        # No reference or subscription may keep this private point live.
        owned=connection.execute(select(driver.parents.c.resolution,driver.parents.c.protocol).where(
            driver._key(driver.parents,target),driver.parents.c.source_id==source,driver.parents.c.generation==row['point'])
            .order_by(driver.parents.c.resolution).limit(limit)).all()
        if any(item.protocol!=driver.VERSION for item in owned):raise ValueError('Future throughput parent preserved')
        if owned:
            connection.execute(delete(driver.parents).where(driver._key(driver.parents,target),driver.parents.c.source_id==source,
                driver.parents.c.generation==row['point'],driver.parents.c.resolution.in_([item.resolution for item in owned])))
            return len(owned)
        replay.release(connection,current,row['point'],cancel=True)
        driver._retire(connection,target,row['point'],source)
        connection.execute(delete(points).where(*_key(points,target,source),points.c.generation==row['generation']))
        return 1
    page=list(connection.execute(select(*_reference_columns()).where(*_key(references,target,source)).order_by(references.c.resolution).limit(limit)).mappings())
    if page:
        for item in page:_reference(connection,target,item)
        connection.execute(delete(references).where(*_key(references,target,source),references.c.resolution.in_([item['resolution'] for item in page])))
        return len(page)
    owner=driver._row(connection,target,source)
    if owner:raise ValueError('New throughput policy appeared during cleanup')
    connection.execute(delete(pairs).where(*_key(pairs,target,source)))
    return 1
