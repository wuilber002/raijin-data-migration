"""Scoped validation admission for paid historical throughput reconstruction.

The inbox is the existing validation check, protected by its row lock. Candidate
parent/policy writes also dirty that inbox; only the admitted writer restores
its own attempt in the same transaction. No persistent trigger bypass exists.
"""
import hashlib
import uuid
from datetime import timedelta

from sqlalchemy import BigInteger,Column,Index,Integer,MetaData,String,Table,literal_column,select,text,tuple_,update,delete

from app import console_source_series_generation as producer,console_generation_context as context
from app import console_source_completion_publication as publication
from app import console_generation_validation as validation

VERSION=1
TRIGGER_VERSION=2
SCOPE='ui/source-throughput'
LIVE="('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY')"
metadata=MetaData()
heads=Table('console_source_series_validation_heads',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('protocol',Integer,nullable=False),
    Column('root_generation',String(32),nullable=False),Column('execution_id',String(32),nullable=False),
    Column('witness',String(64)),Column('reset_hash',String(64)),
    Column('reset_cursor',BigInteger,nullable=False),Column('reset_ceiling',BigInteger,nullable=False),
    Column('seed_index',Integer,nullable=False),Column('seed_source',BigInteger,nullable=False),
    Column('seed_resolution',Integer,nullable=False),Column('service_cursor',BigInteger,nullable=False),
    Column('service_turn',BigInteger,nullable=False))
attempts=Table('console_source_series_validation_attempts',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('source_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('execution_id',String(32),nullable=False),Column('attempt',BigInteger,nullable=False),
    Column('witness',String(64),nullable=False))
tracking_metadata=MetaData()
tracking=Table('console_source_series_validation_tracking',tracking_metadata,
    Column('id',Integer,primary_key=True),Column('protocol',Integer,nullable=False),Column('generation',String(32),nullable=False))
_unmatched=validation.checks.c.status!=literal_column("'MATCH'")
unmatched_index=Index('ix_console_validation_unmatched',validation.checks.c.execution_id,validation.checks.c.scope_type,
    validation.checks.c.scope_id,postgresql_where=_unmatched,sqlite_where=_unmatched)


def _sources():return (('policy',producer.driver.jobs),('parents',producer.driver.parents))


def _states(connection):
    result=[]
    for family,table in _sources():
        name='console_series_validation_'+family+'_v'+str(TRIGGER_VERSION)
        if connection.dialect.name=='postgresql':
            state=connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) '
                'AND tgname=:name AND NOT tgisinternal'),dict(table=table.name,name=name))
            result.append((family,table,name,None,state))
        else:
            for operation in ('insert','update','delete'):
                found=connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' AND "
                    'tbl_name=:table AND name=:name)'),dict(table=table.name,name=name+'_'+operation))
                result.append((family,table,name,operation,'O' if found else None))
    return result


def ready(connection):
    from app import console_report_validation_tracking as base,console_read_models as rm
    row=connection.execute(select(tracking).where(tracking.c.id==1)).mappings().first()
    parent=connection.execute(select(base.control).where(base.control.c.id==1)).mappings().first()
    valid=bool(row and row['protocol']==VERSION and publication.signing._hex(row['generation'])
        and parent and parent['protocol']==base.VERSION and publication.signing._hex(parent['generation'])
        and base.base_ready(connection) and all(state=='O' for *_,state in _states(connection)))
    if not valid:return False
    try:publication._key(connection)
    except rm.ProjectionUnavailable:return False
    return True


def fingerprint(connection):
    from app import console_read_models as rm,console_report_validation_tracking as base
    if not ready(connection):raise rm.ProjectionUnavailable('SOURCE_SERIES_TRACKING_PENDING')
    token=connection.scalar(select(tracking.c.generation).where(tracking.c.id==1))
    parent=connection.execute(select(base.control).where(base.control.c.id==1)).mappings().first()
    if not parent or parent['protocol']!=base.VERSION or not publication.signing._hex(parent['generation']):
        raise rm.ProjectionUnavailable('SOURCE_SERIES_BASE_TRACKING_PENDING')
    return hashlib.sha256(rm.dumps(dict(protocol=VERSION,tracking=token,base=parent['generation'],
        signing=dict(publication._key(connection)))).encode('ascii')).hexdigest()


def install(connection):
    """Derived triggers and indexes only; no seeding, rollout or native hook."""
    from app import console_read_models as rm
    metadata.create_all(connection);tracking_metadata.create_all(connection)
    unmatched_index.create(connection,checkfirst=True)
    old=connection.execute(select(tracking).where(tracking.c.id==1)).mappings().first()
    if old and (old['protocol']!=VERSION or not publication.signing._hex(old['generation'])):return False
    if old is None:
        connection.execute(tracking.insert().values(id=1,protocol=VERSION,generation=uuid.uuid4().hex))
    elif not ready(connection):
        connection.execute(update(tracking).where(tracking.c.id==1).values(generation=uuid.uuid4().hex))
    invalidate=f"""UPDATE console_generation_validation_control SET state=CASE WHEN state='READY' THEN 'VALIDATING' ELSE state END,
      ready_at=NULL,mutation_version=mutation_version+1 WHERE execution_id IN
      (SELECT execution_id FROM console_generation_rebuild WHERE id=1 AND state IN {LIVE});
      UPDATE console_generation_rebuild SET state='VALIDATING' WHERE id=1 AND state='READY';"""
    for family,table,name,operation,state in _states(connection):
        if state=='O':continue
        if state is not None:
            connection.execute(text(f'ALTER TABLE {table.name} ENABLE TRIGGER {name}'))
            continue
        fields=(('tenant_id','source_id','protocol','root_generation','enabled','state','generation','last_generation',
            'resolution','captured_revision','failures','error_code','retry_at') if family=='policy' else
            ('tenant_id','source_id','resolution','protocol','root_generation','generation','input_revision','sampled_at','computed_at',
                'checksum','payload_json','signature_protocol','signing_generation','published_version','signature'))
        same=' AND '.join('OLD.'+field+(' IS NOT DISTINCT FROM ' if operation is None else ' IS ')+'NEW.'+field for field in fields)
        if family=='policy':
            equal=' IS NOT DISTINCT FROM ' if operation is None else ' IS '
            same+=f' AND ((OLD.desired_revision{equal}OLD.captured_revision){equal}(NEW.desired_revision{equal}NEW.captured_revision))'
        if operation is None:
            old_sql=validation._dirty_sql('OLD.tenant_id',"'"+SCOPE+"'",'OLD.source_id')
            new_sql=validation._dirty_sql('NEW.tenant_id',"'"+SCOPE+"'",'NEW.source_id')
            connection.execute(text(f"""CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              DECLARE touched boolean:=false; affected integer;
              BEGIN IF TG_OP='UPDATE' AND {same} THEN RETURN NULL; END IF;
              IF TG_OP<>'INSERT' THEN {old_sql} GET DIAGNOSTICS affected=ROW_COUNT; touched:=affected>0; END IF;
              IF TG_OP<>'DELETE' THEN {new_sql} GET DIAGNOSTICS affected=ROW_COUNT; touched:=touched OR affected>0; END IF;
              IF touched THEN {invalidate} END IF; RETURN NULL; END $fn$"""))
            connection.execute(text(f'CREATE TRIGGER {name} AFTER INSERT OR UPDATE OR DELETE ON {table.name} '
                f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
        else:
            aliases=('OLD','NEW') if operation=='update' else ('OLD',) if operation=='delete' else ('NEW',)
            owner=' OR '.join(alias+'.tenant_id IN (j.active_tenant,j.candidate_tenant)' for alias in aliases)
            guard=f'EXISTS(SELECT 1 FROM console_generation_rebuild j WHERE j.id=1 AND j.state IN {LIVE} AND ({owner}))'
            if operation=='update':guard+=' AND NOT ('+same+')'
            dirty=''.join(validation._dirty_sql(alias+'.tenant_id',"'"+SCOPE+"'",alias+'.source_id') for alias in aliases)
            connection.execute(text(f'CREATE TRIGGER {name}_{operation} AFTER {operation} ON {table.name} WHEN {guard} '
                f'BEGIN {dirty}{invalidate} END'))
    for family,table in _sources():
        name='console_series_validation_'+family+'_v1'
        if connection.dialect.name=='postgresql':
            connection.execute(text(f'DROP TRIGGER IF EXISTS {name} ON {table.name}'))
            connection.execute(text(f'DROP FUNCTION IF EXISTS {name}()'))
        else:
            for operation in ('insert','update','delete'):connection.execute(text(f'DROP TRIGGER IF EXISTS {name}_{operation}'))
    return ready(connection)


def _target(connection,job,*,write=True):
    from app import console_read_models as rm
    context.require_active();current=rm.state(connection)
    if (current['tenant_id'],current['generation'])!=(job['active_tenant'],job['active_generation']):
        raise ValueError('Throughput active generation changed')
    if write:producer.driver.capture.frames._check(connection,current)
    with context.candidate():target=rm.state(connection)
    if target['tenant_id']!=job['candidate_tenant']:raise ValueError('Throughput candidate changed')
    return current,target


def configured(connection,job):
    owners=(job['active_tenant'],job['candidate_tenant'])
    return any(connection.execute(query.limit(1)).first() for query in (
        select(validation.checks.c.scope_id).where(validation.checks.c.execution_id==job['execution_id'],validation.checks.c.scope_type==SCOPE),
        *(select(table.c.tenant_id).where(table.c.tenant_id.in_(owners)) for table in
            (producer.driver.jobs,producer.driver.parents,producer.driver.broadcasts))))


def _head(connection,target,job):
    row=connection.execute(select(heads).where(heads.c.tenant_id==target['tenant_id'])).mappings().first()
    if row and (row['protocol']!=VERSION or row['root_generation']!=target['generation'] or row['execution_id']!=job['execution_id']
            or type(row['seed_index']) is not int or not 0<=row['seed_index']<=4
            or any(type(row[name]) is not int or not 0<=row[name]<2**63 for name in
                ('seed_source','seed_resolution','reset_cursor','reset_ceiling','service_cursor','service_turn'))
            or any(row[name] is not None and not publication.signing._hex(row[name],64) for name in ('witness','reset_hash'))):
        raise ValueError('Unknown throughput validation head')
    return row


def _dirty_control(connection,job):
    connection.execute(update(validation.control).where(validation.control.c.execution_id==job['execution_id']).values(
        state='VALIDATING',ready_at=None,mutation_version=validation.control.c.mutation_version+1))
    from app import console_read_models as rm
    connection.execute(update(rm.generation_rebuild.jobs).where(rm.generation_rebuild.jobs.c.id==1,
        rm.generation_rebuild.jobs.c.state=='READY').values(state='VALIDATING'))


def prepare(connection,job,limit):
    """One bounded witness/reset/metadata-seed page; no object inventory."""
    from app import console_read_models as rm
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('Invalid throughput validation budget')
    if not configured(connection,job):return 0
    current,target=_target(connection,job);witness=fingerprint(connection)
    row=_head(connection,target,job);where=heads.c.tenant_id==target['tenant_id']
    if row is None:
        connection.execute(heads.insert().values(tenant_id=target['tenant_id'],protocol=VERSION,root_generation=target['generation'],
            execution_id=job['execution_id'],reset_cursor=0,reset_ceiling=0,seed_index=0,seed_source=0,seed_resolution=0,
            service_cursor=0,service_turn=0));return 1
    if row['witness']!=witness and row['reset_hash'] is None:
        ceiling=connection.scalar(select(validation.checks.c.scope_id).where(*_check_key(job),
            validation.checks.c.scope_id>0).order_by(validation.checks.c.scope_id.desc()).limit(1)) or 0
        connection.execute(update(heads).where(where).values(reset_hash=witness,reset_cursor=0,reset_ceiling=ceiling))
        _dirty_control(connection,job);return 1
    if row['reset_hash'] is not None:
        ids=list(connection.scalars(select(validation.checks.c.scope_id).where(*_check_key(job),
            validation.checks.c.scope_id>row['reset_cursor'],validation.checks.c.scope_id<=row['reset_ceiling'])
            .order_by(validation.checks.c.scope_id).limit(limit)))
        if ids:connection.execute(update(validation.checks).where(*_check_key(job),validation.checks.c.scope_id.in_(ids))
            .values(status='PENDING',attempts=0,retry_at=rm.now(),compared_at=None,active_hash=None,candidate_hash=None,error_code=None))
        values=dict(reset_cursor=ids[-1] if ids else row['reset_cursor'])
        if len(ids)<limit:values.update(witness=row['reset_hash'],reset_hash=None,seed_index=0,seed_source=0,seed_resolution=0)
        connection.execute(update(heads).where(where).values(**values));_dirty_control(connection,job);return max(1,len(ids))
    if row['seed_index']==4:return 0
    table=producer.driver.jobs if row['seed_index']%2==0 else producer.driver.parents
    tenant=job['active_tenant'] if row['seed_index']<2 else job['candidate_tenant']
    columns=[table.c.source_id]+([table.c.resolution] if table is producer.driver.parents else [])
    cursor=[row['seed_source']]+([row['seed_resolution']] if len(columns)==2 else [])
    keys=list(connection.execute(select(*columns).where(table.c.tenant_id==tenant,tuple_(*columns)>tuple_(*cursor))
        .order_by(*columns).limit(limit)))
    validation._enroll(connection,job['execution_id'],[(SCOPE,key[0]) for key in keys])
    values=dict(seed_source=keys[-1][0] if keys else row['seed_source'],
        seed_resolution=keys[-1][1] if keys and len(columns)==2 else row['seed_resolution'])
    if len(keys)<limit:values.update(seed_index=row['seed_index']+1,seed_source=0,seed_resolution=0)
    connection.execute(update(heads).where(where).values(**values));_dirty_control(connection,job);return max(1,len(keys))


def _check_key(job,source=None):
    values=(validation.checks.c.execution_id==job['execution_id'],validation.checks.c.scope_type==SCOPE)
    return values if source is None else (*values,validation.checks.c.scope_id==source)


def fence(connection,job,*,comparison=True):
    from app import console_read_models as rm
    if job['state'] not in ('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY') or not configured(connection,job):return None
    if not ready(connection):return 'SOURCE_SERIES_TRACKING_PENDING'
    try:
        current,target=_target(connection,job,write=False);row=_head(connection,target,job)
        if (not row or row['witness']!=fingerprint(connection) or row['reset_hash'] or row['seed_index']!=4):
            return 'SOURCE_SERIES_POLICY_PENDING'
    except (ValueError,rm.ProjectionUnavailable):
        return 'SOURCE_SERIES_POLICY_PENDING'
    for tenant in (current['tenant_id'],target['tenant_id']):
        for table in (producer.driver.jobs,producer.driver.parents):
            if connection.execute(select(table.c.source_id).where(table.c.tenant_id==tenant,table.c.source_id<=0).limit(1)).first():
                return 'SOURCE_SERIES_IDENTITY_PENDING'
        broad=connection.execute(select(producer.driver.broadcasts).where(producer.driver.broadcasts.c.tenant_id==tenant)).mappings().first()
        expected=current if tenant==current['tenant_id'] else target
        if broad and (broad['protocol']!=producer.driver.VERSION or broad['root_generation']!=expected['generation'] or broad['state']!='IDLE'):
            return 'SOURCE_SERIES_INVALIDATION_PENDING'
    if comparison and connection.execute(select(validation.checks.c.scope_id).where(*_check_key(job),_unmatched).limit(1)).first():
        return 'SOURCE_SERIES_COMPARISON_PENDING'
    return None


def _next(connection,target,job,head):
    # Seek first, then inspect backoff in Python. Never filter a future retry
    # after LIMIT in SQL or scan arbitrarily many backoff rows to find work.
    for cursor in (head['service_cursor'],0):
        row=connection.execute(select(validation.checks).where(*_check_key(job),_unmatched,
            validation.checks.c.scope_id>cursor).order_by(validation.checks.c.scope_id).limit(1)).mappings().first()
        if row:return row
        if cursor==0:break
    return None


def _attempt(connection,target,job,source):
    row=connection.execute(select(attempts).where(*producer._key(attempts,target,source))).mappings().first()
    if row and (row['protocol']!=VERSION or row['root_generation']!=target['generation'] or row['execution_id']!=job['execution_id']
            or type(row['attempt']) is not int or not 0<row['attempt']<2**63 or not publication.signing._hex(row['witness'],64)):
        raise ValueError('Unknown throughput validation attempt')
    return row


def _result(connection,job,source,status,attempt,*,digest=None,code=None,delay=0):
    from app import console_read_models as rm
    connection.execute(update(validation.checks).where(*_check_key(job,source)).values(status=status,attempts=attempt,
        compared_at=rm.now(),retry_at=rm.now()+timedelta(seconds=delay),active_hash=digest,
        candidate_hash=digest if status=='MATCH' else None,error_code=code))
    connection.execute(update(validation.control).where(validation.control.c.execution_id==job['execution_id']).values(
        state='VALIDATING',ready_at=None,comparisons=validation.control.c.comparisons+1,last_compared_at=rm.now()))


def advance_source(connection,job,source,limit):
    """Lock the scoped inbox before any candidate write; restore only own DML."""
    from app import console_read_models as rm
    try:current,target=_target(connection,job);witness=fingerprint(connection)
    except (rm.ProjectionUnavailable,ValueError):return 0
    check=connection.execute(select(validation.checks).where(*_check_key(job,source)).with_for_update()).mappings().first()
    if check is None:return 0
    attempt=check['attempts'];reserved=None
    try:
        with connection.begin_nested():
            reserved=_attempt(connection,target,job,source);pair=producer._read(connection,target,source)
            if reserved and (reserved['attempt']!=attempt or reserved['witness']!=witness):
                if pair and pair['state']!='WAITING':
                    if pair['state']!='CLEANUP':producer.cancel(connection,current,source)
                    used=producer.advance(connection,current,source,limit=limit)
                    if producer._read(connection,target,source) is None:
                        connection.execute(delete(attempts).where(*producer._key(attempts,target,source)))
                    _result(connection,job,source,'PENDING',0)
                    producer.driver.capture.frames._check(connection,current,limit);return used
                connection.execute(delete(attempts).where(*producer._key(attempts,target,source)));reserved=None
            if reserved is None:
                attempt=max(0,attempt)+1
                if pair is None:producer.request(connection,current,source,job['execution_id'])
                elif pair['state']!='WAITING':raise ValueError('Unowned throughput generation pair')
                connection.execute(attempts.insert().values(tenant_id=target['tenant_id'],source_id=source,protocol=VERSION,
                    root_generation=target['generation'],execution_id=job['execution_id'],attempt=attempt,witness=witness))
                _result(connection,job,source,'PENDING',attempt)
                producer.driver.capture.frames._check(connection,current,limit);return 1
            if pair is None:raise ValueError('Throughput attempt lost its producer')
            used=producer.advance(connection,current,source,limit=limit)
            pair=producer._read(connection,target,source)
            after=connection.scalar(select(validation.checks.c.attempts).where(*_check_key(job,source)))
            if after not in (0,attempt):raise ValueError('Throughput attempt changed concurrently')
            if pair and pair['state']=='DONE':
                digest=hashlib.sha256(rm.dumps(dict(matrix=pair['digest'],policy=producer._semantic(
                    producer._policy(connection,current,source)),witness=witness)).encode('ascii')).hexdigest()
                _result(connection,job,source,'MATCH',attempt,digest=digest)
            else:_result(connection,job,source,'PENDING',attempt)
            producer.driver.capture.frames._check(connection,current,limit);return max(1,used)
    except (rm.ProjectionUnavailable,ValueError,KeyError,TypeError,OverflowError,RecursionError) as error:
        import time
        budget=connection.info.get('console_projection_budget')
        if (isinstance(error,rm.ProjectionUnavailable) and budget and budget[0] is connection.get_transaction()
                and time.monotonic()>=budget[1]):return 0
        waiting=isinstance(error,rm.ProjectionUnavailable) and str(error)=='SOURCE_SERIES_POINT_IN_FLIGHT'
        code='SOURCE_SERIES_POINT_IN_FLIGHT' if waiting else 'SOURCE_SERIES_COMPARISON_'+type(error).__name__.upper()
        _result(connection,job,source,'ERROR',attempt,code=code,delay=1 if waiting else 30)
        return 1


def advance(connection,job,limit):
    """Reserved validation service; ordinary comparisons keep their turns."""
    from app import console_read_models as rm
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('Invalid throughput validation budget')
    if not configured(connection,job) or not ready(connection):return 0
    try:
        current,target=_target(connection,job)
        head=_head(connection,target,job)
        if head is None:return prepare(connection,job,limit)
    except (ValueError,rm.ProjectionUnavailable):return 0
    turn=head['service_turn']
    connection.execute(update(heads).where(heads.c.tenant_id==target['tenant_id']).values(service_turn=turn+1))
    if turn%3:return 0
    try:used=prepare(connection,job,limit)
    except (ValueError,rm.ProjectionUnavailable):return 0
    if used:return used
    head=_head(connection,target,job);row=_next(connection,target,job,head)
    if row is None:return 0
    connection.execute(update(heads).where(heads.c.tenant_id==target['tenant_id']).values(service_cursor=row['scope_id']))
    if row['status'] not in {'PENDING','ERROR','MISMATCH'}:return 1  # Preserve an opaque future state, rotate past it.
    if row['status']!='PENDING' and producer.series.windows._time(row['retry_at'])>rm.now():return 1
    used=0
    import time
    while used<limit:
        budget=connection.info.get('console_projection_budget')
        if budget and budget[0] is connection.get_transaction() and time.monotonic()>=budget[1]:break
        step=advance_source(connection,job,row['scope_id'],limit-used)
        if not step:break
        used+=step
        status=connection.scalar(select(validation.checks.c.status).where(*_check_key(job,row['scope_id'])))
        if status!='PENDING':break
    return used
