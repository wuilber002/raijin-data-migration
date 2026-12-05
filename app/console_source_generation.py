"""Paid source-parent comparisons for replacement generations, never HTTP work.

The existing scoped validation inbox invalidates a reserved attempt by resetting
its attempt number. Snapshot triggers already do this; the derived subscription
trigger below extends the same protocol to publication policy changes.
"""
import hashlib
import json
import uuid
from datetime import timedelta

from sqlalchemy import BigInteger,Column,Index,Integer,MetaData,String,Table,Text,delete,func,select,text,tuple_,update

from app import console_generation_context as context,console_completion_frames as frames
from app import console_source_completion_publication as publication,console_source_completion_watch as watch
from app import console_source_completion_replay as replay,console_source_completion_retention as retention

VERSION=1
SCOPE=publication.SCOPE
MAX_CONTROL=4096
LIVE=('REPLAY','DEPENDENCIES','PUBLISH','CLEANUP')
POLICY_FIELDS=('protocol','root_generation','enabled','state','desired_revision','captured_revision',
    'last_generation','last_revision','max_text_bytes','failures','error_code','retry_at')
metadata=MetaData()
pairs=Table('console_source_generation_pairs',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('source_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('execution_id',String(32),nullable=False),Column('state',String(16),nullable=False),
    Column('attempt',BigInteger,nullable=False),Column('point',String(32)),
    Column('parent_json',Text,nullable=False),Column('policy_json',Text,nullable=False),
    Column('cursor_kind',String(64),nullable=False),Column('cursor_id',BigInteger,nullable=False),
    Column('cleanup_index',Integer,nullable=False),Column('cleanup_cursor',Text,nullable=False),
    Column('last_served',BigInteger,nullable=False),
    Index('ix_source_generation_pair_due','tenant_id','execution_id','protocol','state','last_served','source_id'))
heads=Table('console_source_generation_policy',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('protocol',Integer,nullable=False),
    Column('execution_id',String(32),nullable=False),Column('witness',String(64)),
    Column('reset_hash',String(64)),Column('cursor_id',BigInteger,nullable=False),Column('ceiling_id',BigInteger,nullable=False),
    Column('service_turn',BigInteger,nullable=False,server_default=text('0')))
tracking_metadata=MetaData()
tracking=Table('console_source_generation_tracking',tracking_metadata,
    Column('id',Integer,primary_key=True),Column('protocol',Integer,nullable=False),Column('generation',String(32),nullable=False))


def _states(connection):
    name='console_source_policy_validation_v1'
    if connection.dialect.name=='postgresql':
        return [(name,connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) '
            'AND tgname=:name AND NOT tgisinternal'),dict(table=watch.policies.name,name=name)))]
    return [(name+'_'+op,'O' if connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' "
        'AND tbl_name=:table AND name=:name)'),dict(table=watch.policies.name,name=name+'_'+op)) else None)
        for op in ('insert','update','delete')]


def ready(connection):
    from app import console_report_validation_tracking as base
    row=connection.execute(select(tracking).where(tracking.c.id==1)).mappings().first()
    return bool(row and row['protocol']==VERSION and publication.signing._hex(row['generation'])
        and base.base_ready(connection) and all(value=='O' for _name,value in _states(connection)))


def fingerprint(connection):
    from app import console_read_models as rm
    if not ready(connection):raise rm.ProjectionUnavailable('Rastreamento de source indisponível.')
    token=connection.scalar(select(tracking.c.generation).where(tracking.c.id==1))
    return hashlib.sha256(rm.dumps(dict(protocol=VERSION,tracking=token,key=dict(publication._key(connection)))).encode('ascii')).hexdigest()


def install(connection):
    """Derived metadata only. A repaired tracking gap invalidates old proofs."""
    from app import console_read_models as rm,console_generation_validation as validation
    metadata.create_all(connection);tracking_metadata.create_all(connection)
    row=connection.execute(select(tracking).where(tracking.c.id==1)).mappings().first()
    if row and (row['protocol']!=VERSION or not publication.signing._hex(row['generation'])):return False
    if row is None or not ready(connection):
        rm._upsert(connection,tracking,dict(id=1,protocol=VERSION,generation=uuid.uuid4().hex),('id',),('protocol','generation'))
    pending="('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY')"
    invalidate=f"""UPDATE console_generation_validation_control SET state=CASE WHEN state='READY' THEN 'VALIDATING' ELSE state END,
      ready_at=NULL,mutation_version=mutation_version+1 WHERE execution_id IN
      (SELECT execution_id FROM console_generation_rebuild WHERE id=1 AND state IN {pending});
      UPDATE console_generation_rebuild SET state='VALIDATING' WHERE id=1 AND state='READY';"""
    for name,value in _states(connection):
        if value is not None:continue
        if connection.dialect.name=='postgresql':
            same=' AND '.join('OLD.'+field+' IS NOT DISTINCT FROM NEW.'+field for field in ('tenant_id','source_id',*POLICY_FIELDS))
            old=validation._dirty_sql('OLD.tenant_id',"'"+SCOPE+"'",'OLD.source_id')
            new=validation._dirty_sql('NEW.tenant_id',"'"+SCOPE+"'",'NEW.source_id')
            connection.execute(text(f"""CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$
              BEGIN IF TG_OP='UPDATE' AND {same} THEN RETURN NULL; END IF;
              IF TG_OP<>'INSERT' THEN {old} END IF; IF TG_OP<>'DELETE' THEN {new} END IF;
              IF EXISTS(SELECT 1 FROM console_generation_rebuild WHERE id=1 AND state IN {pending}
                AND (CASE WHEN TG_OP='DELETE' THEN OLD.tenant_id ELSE NEW.tenant_id END) IN (active_tenant,candidate_tenant))
              THEN {invalidate} END IF; RETURN NULL; END $fn$"""))
            connection.execute(text(f'CREATE TRIGGER {name} AFTER INSERT OR UPDATE OR DELETE ON {watch.policies.name} '
                f'FOR EACH ROW EXECUTE FUNCTION {name}()'))
        else:
            operation=name.rsplit('_',1)[1]
            aliases=('OLD','NEW') if operation=='update' else ('OLD',) if operation=='delete' else ('NEW',)
            owner=' OR '.join(alias+'.tenant_id IN (j.active_tenant,j.candidate_tenant)' for alias in aliases)
            guard=f'EXISTS(SELECT 1 FROM console_generation_rebuild j WHERE j.id=1 AND j.state IN {pending} AND ({owner}))'
            if operation=='update':guard+=' AND NOT ('+' AND '.join('OLD.'+field+' IS NEW.'+field for field in ('tenant_id','source_id',*POLICY_FIELDS))+')'
            dirty=''.join(validation._dirty_sql(alias+'.tenant_id',"'"+SCOPE+"'",alias+'.source_id') for alias in aliases)
            connection.execute(text(f'CREATE TRIGGER {name} AFTER {operation} ON {watch.policies.name} WHEN {guard} BEGIN {dirty}{invalidate} END'))
    return ready(connection)


def _target(connection,job,*,read_only=False):
    from app import console_read_models as rm
    context.require_active();current=rm.state(connection)
    if not read_only:frames._check(connection,current)
    if (current['tenant_id'],current['generation'])!=(job['active_tenant'],job['active_generation']):
        raise ValueError('Source active generation changed')
    with context.candidate():target=rm.state(connection)
    if target['tenant_id']!=job['candidate_tenant']:raise ValueError('Source candidate changed')
    return target


def configured(connection,job):
    from app import console_generation_validation as validation,console_read_models as rm
    return any(connection.execute(query.limit(1)).first() for query in (
        select(validation.checks.c.scope_id).where(validation.checks.c.execution_id==job['execution_id'],validation.checks.c.scope_type==SCOPE),
        select(rm.snapshots.c.scope_id).where(rm.snapshots.c.tenant_id.in_((job['active_tenant'],job['candidate_tenant'])),rm.snapshots.c.scope_type==SCOPE),
        select(watch.policies.c.source_id).where(watch.policies.c.tenant_id.in_((job['active_tenant'],job['candidate_tenant'])))))


def fence(connection,job):
    if job['state'] not in ('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY'):return None
    if not configured(connection,job):return None
    if not ready(connection):return 'SOURCE_TRACKING_PENDING'
    target=_target(connection,job,read_only=True)
    head=connection.execute(select(heads).where(heads.c.tenant_id==target['tenant_id'])).mappings().first()
    if (not head or head['protocol']!=VERSION or head['execution_id']!=job['execution_id']
            or head['reset_hash'] or head['witness']!=fingerprint(connection)):return 'SOURCE_POLICY_PENDING'
    return None


def advance_policy(connection,job,limit):
    from app import console_read_models as rm,console_generation_validation as validation
    if not configured(connection,job) or not ready(connection):return 0
    target=_target(connection,job);where=heads.c.tenant_id==target['tenant_id']
    row=connection.execute(select(heads).where(where)).mappings().first();witness=fingerprint(connection)
    if row is None:
        connection.execute(heads.insert().values(tenant_id=target['tenant_id'],protocol=VERSION,execution_id=job['execution_id'],cursor_id=0,ceiling_id=0))
        return 1
    if row['protocol']!=VERSION or row['execution_id']!=job['execution_id']:raise ValueError('Unknown source proof policy')
    key=(validation.checks.c.execution_id==job['execution_id'],validation.checks.c.scope_type==SCOPE)
    if not row['reset_hash']:
        if row['witness']==witness:return 0
        ceiling=connection.scalar(select(validation.checks.c.scope_id).where(*key).order_by(validation.checks.c.scope_id.desc()).limit(1)) or 0
        connection.execute(update(heads).where(where).values(reset_hash=witness,cursor_id=0,ceiling_id=ceiling))
        return 1
    ids=list(connection.scalars(select(validation.checks.c.scope_id).where(*key,validation.checks.c.scope_id>row['cursor_id'],
        validation.checks.c.scope_id<=row['ceiling_id']).order_by(validation.checks.c.scope_id).limit(limit)))
    if ids:connection.execute(update(validation.checks).where(*key,validation.checks.c.scope_id.in_(ids)).values(
        status='PENDING',retry_at=rm.now(),attempts=0,compared_at=None,active_hash=None,candidate_hash=None,error_code=None))
    values=dict(cursor_id=ids[-1] if ids else row['cursor_id'])
    if len(ids)<limit:values.update(witness=row['reset_hash'],reset_hash=None)
    connection.execute(update(heads).where(where).values(**values));_dirty_control(connection,job)
    return max(1,len(ids))


def _dirty_control(connection,job):
    from app import console_read_models as rm,console_generation_validation as validation
    connection.execute(update(validation.control).where(validation.control.c.execution_id==job['execution_id']).values(
        state='VALIDATING',ready_at=None,mutation_version=validation.control.c.mutation_version+1))
    connection.execute(update(rm.generation_rebuild.jobs).where(rm.generation_rebuild.jobs.c.id==1,
        rm.generation_rebuild.jobs.c.state=='READY').values(state='VALIDATING'))


def _key(target,source):return pairs.c.tenant_id==target['tenant_id'],pairs.c.source_id==source


def _pair(connection,target,source):
    row=connection.execute(select(*(func.substr(column,1,MAX_CONTROL+1).label(column.name)
        if isinstance(column.type,Text) else column for column in pairs.c)).where(*_key(target,source))).mappings().first()
    if row and (row['protocol']!=VERSION or row['root_generation']!=target['generation']
            or row['state'] not in (*LIVE,'DONE') or any(type(row[name]) is not int or row[name]<0
                for name in ('attempt','cursor_id','cleanup_index','last_served'))
            or row['cleanup_index']>len(retention.TABLE_NAMES)
            or row['state']!='CLEANUP' and row['cleanup_index']!=0
            or row['point'] is not None and not publication.signing._hex(row['point'])
            or any(len(row[name])>MAX_CONTROL for name in ('parent_json','policy_json','cleanup_cursor'))):raise ValueError('Unknown source comparison pair')
    if row:
        parent=json.loads(row['parent_json']);policy=json.loads(row['policy_json'])
        if policy is not None and (not isinstance(policy,dict) or set(policy)!=set(POLICY_FIELDS)):
            raise ValueError('Unknown frozen source policy')
        if row['point'] is not None:
            original=replay._get(connection,target,row['point'])
            if (not isinstance(parent,dict) or parent.get('source_id')!=source
                    or original['source_id']!=source or original['source_generation']!=parent.get('generation')
                    or original['source_tenant']!=parent.get('tenant') or original['source_root']!=parent.get('root_generation')
                    or original['source_checksum']!=parent.get('document_checksum')):
                raise ValueError('Source pair/input ownership changed')
        elif parent is not None:raise ValueError('Source parent lost its replay point')
    return row


def active(connection,job):
    from app import console_generation_validation as validation,console_read_models as rm
    target=_target(connection,job)
    candidates=[]
    for state in LIVE:
        due=select(validation.checks.c.scope_id).where(validation.checks.c.execution_id==job['execution_id'],
            validation.checks.c.scope_type==SCOPE,validation.checks.c.scope_id==pairs.c.source_id,
            (validation.checks.c.status=='PENDING')|(validation.checks.c.retry_at<=rm.now())).exists()
        row=connection.execute(select(pairs.c.source_id,pairs.c.last_served).where(pairs.c.tenant_id==target['tenant_id'],
            pairs.c.execution_id==job['execution_id'],pairs.c.protocol==VERSION,pairs.c.state==state,due)
            .order_by(pairs.c.last_served,pairs.c.source_id).limit(1)).first()
        if row:candidates.append(row)
    return min(candidates,key=lambda item:(item[1],item[0]))[0] if candidates else None


def turn(connection,job):
    target=_target(connection,job)
    key=heads.c.tenant_id==target['tenant_id']
    value=connection.scalar(select(heads.c.service_turn).where(key))
    if type(value) is not int or not 0<=value<2**63-1:raise ValueError('Invalid source service checkpoint')
    connection.execute(update(heads).where(key).values(service_turn=value+1))
    return value


def _parent(connection,current,source):
    from app import console_read_models as rm
    row=publication._metadata(connection,current,source)
    if row is None:return None
    if not publication._valid_metadata(row,current):raise ValueError('Unknown source publication metadata')
    raw=connection.scalar(select(func.substr(rm.snapshots.c.payload_json,1,publication.MAX_BODY+1)).where(
        rm.snapshots.c.tenant_id==current['tenant_id'],rm.snapshots.c.scope_type==SCOPE,rm.snapshots.c.scope_id==source))
    if not isinstance(raw,str) or len(raw)>publication.MAX_BODY:raise ValueError('Source parent byte budget')
    value=json.loads(raw,object_pairs_hook=publication.signing._pairs,parse_float=rm._finite_json_float,parse_constant=rm._reject_json_constant)
    publication._verify(connection,current,source,row,value)
    return value


def _policy(connection,current,source):
    row=watch._policy(connection,current,source)
    if row and not watch._valid(row,current):raise ValueError('Unknown source publication policy')
    if row and row['state'] in {'BUILDING','DIRTY'}:raise ValueError('SOURCE_POINT_IN_FLIGHT')
    broadcast=connection.execute(select(watch.broadcasts).where(watch.broadcasts.c.tenant_id==current['tenant_id'])).mappings().first()
    if broadcast and (not watch._valid_broadcast(broadcast,current) or broadcast['state']!='IDLE'):raise ValueError('SOURCE_INVALIDATION_PENDING')
    return {field:row[field] for field in POLICY_FIELDS} if row else None


def _result(connection,job,source,status,attempt,*,digest=None,code=None):
    from app import console_generation_validation as validation,console_read_models as rm
    connection.execute(update(validation.checks).where(validation.checks.c.execution_id==job['execution_id'],
        validation.checks.c.scope_type==SCOPE,validation.checks.c.scope_id==source).values(status=status,attempts=attempt,
            compared_at=rm.now(),retry_at=rm.now()+timedelta(seconds=30) if status!='MATCH' else rm.now(),
            error_code=code,active_hash=digest,candidate_hash=digest if status=='MATCH' else None))
    connection.execute(update(validation.control).where(validation.control.c.execution_id==job['execution_id']).values(
        state='VALIDATING',ready_at=None,comparisons=validation.control.c.comparisons+1,last_compared_at=rm.now()))


def advance(connection,job,source,limit):
    """Reserve, replay, copy one dependency page, publish or retire one page."""
    from app import console_read_models as rm,console_generation_validation as validation
    if type(source) is not int or not 0<source<2**63:raise ValueError('Exact positive source required')
    target=_target(connection,job);current=rm.state(connection)
    check=connection.execute(select(validation.checks).where(validation.checks.c.execution_id==job['execution_id'],
        validation.checks.c.scope_type==SCOPE,validation.checks.c.scope_id==source)).mappings().one()
    row=None
    try:
        with connection.begin_nested():
            row=_pair(connection,target,source)
            if row and (row['execution_id']!=job['execution_id']):raise ValueError('Source execution mismatch')
            if row and (row['state']=='CLEANUP' or check['attempts']!=row['attempt'] or row['state']=='DONE'):
                used=_cleanup(connection,current,target,job,row,limit)
                frames._check(connection,current,limit)
                return used
            if row is None:
                policy=_policy(connection,current,source);parent=_parent(connection,current,source)
                if parent is None and rm.route_enabled(connection,publication.FAMILY,source):raise ValueError('Promoted source parent missing')
                if parent is None and policy is not None and (policy['last_generation'] is not None or policy['state']=='CURRENT'):
                    raise ValueError('Last completed source parent missing')
                if parent is not None and policy is None:raise ValueError('Source parent without subscription')
                if parent is not None and policy['last_generation'] not in (None,parent[publication.FIELD]['generation']):
                    raise ValueError('Source publication/last complete mismatch')
                point=replay.begin(connection,current,parent[publication.FIELD]['generation']) if parent else None
                if point:
                    original=replay._get(connection,target,point)
                    if original['source_checksum']!=parent[publication.FIELD]['document_checksum']:raise ValueError('Source parent/point mismatch')
                attempt=check['attempts']+1
                connection.execute(pairs.insert().values(tenant_id=target['tenant_id'],source_id=source,protocol=VERSION,
                    root_generation=target['generation'],execution_id=job['execution_id'],state='REPLAY' if point else 'PUBLISH',
                    attempt=attempt,point=point,parent_json=rm.dumps(parent[publication.FIELD] if parent else None),
                    policy_json=rm.dumps(policy),cursor_kind='',cursor_id=0,cleanup_index=0,cleanup_cursor='[]',last_served=current['version']))
                connection.execute(update(validation.checks).where(validation.checks.c.execution_id==job['execution_id'],
                    validation.checks.c.scope_type==SCOPE,validation.checks.c.scope_id==source).values(attempts=attempt))
                frames._check(connection,current,limit)
                return 1
            if row['state']=='REPLAY':
                used=replay.advance(connection,current,row['point'],limit=limit)
                result=replay._get(connection,target,row['point'])
                if result['state']=='MISMATCH':raise ValueError('SOURCE_REPLAY_MISMATCH')
                if result['state']=='MATCH':connection.execute(update(pairs).where(*_key(target,source)).values(state='DEPENDENCIES'))
            elif row['state']=='DEPENDENCIES':used=_dependencies(connection,current,target,row,limit)
            else:
                _publish(connection,current,target,row)
                after=connection.execute(select(validation.checks.c.attempts).where(validation.checks.c.execution_id==job['execution_id'],
                    validation.checks.c.scope_type==SCOPE,validation.checks.c.scope_id==source)).scalar_one()
                # Own private publication resets the scoped inbox; serialized
                # Root owns this transaction. Later changes reset it again.
                if after not in (0,row['attempt']):raise ValueError('Source comparison invalidated')
                digest=hashlib.sha256(rm.dumps(dict(parent=json.loads(row['parent_json']),policy=json.loads(row['policy_json']))).encode('ascii')).hexdigest()
                _result(connection,job,source,'MATCH',row['attempt'],digest=digest)
                if row['point']:replay.release(connection,current,row['point'])
                connection.execute(update(pairs).where(*_key(target,source)).values(state='DONE'))
                frames._check(connection,current,limit)
                return 1
            connection.execute(update(pairs).where(*_key(target,source)).values(last_served=current['version']+1))
            frames._check(connection,current,limit)
            return max(1,used)
    except (rm.ProjectionUnavailable,ValueError,KeyError,TypeError,OverflowError,RecursionError) as error:
        known={'SOURCE_POINT_IN_FLIGHT','SOURCE_INVALIDATION_PENDING','SOURCE_REPLAY_MISMATCH'}
        code=str(error) if isinstance(error,ValueError) and str(error) in known else 'SOURCE_COMPARISON_'+type(error).__name__.upper()
        _result(connection,job,source,'ERROR',check['attempts']+1,code=code)
        if row:connection.execute(update(pairs).where(*_key(target,source)).values(attempt=check['attempts']+1))
        return 1


def _dependencies(connection,current,target,row,limit):
    from app import console_read_models as rm
    original=json.loads(row['parent_json'])['generation'];table=watch.dependencies
    basis=frames._get(connection,target,row['point'])['source_version']
    page=list(connection.execute(select(table).where(table.c.tenant_id==current['tenant_id'],table.c.generation==original,
        tuple_(table.c.entity_type,table.c.entity_id)>(row['cursor_kind'],row['cursor_id']))
        .order_by(table.c.entity_type,table.c.entity_id).limit(limit)).mappings())
    output=[]
    for item in page:
        if item['protocol']!=watch.VERSION or item['root_generation']!=current['generation'] or item['source_id']!=row['source_id']:
            raise ValueError('Unknown source dependency')
        output.append(dict(item,tenant_id=target['tenant_id'],generation=row['point'],root_generation=target['generation'],input_revision=basis))
    if output:connection.execute(table.insert(),output)
    connection.execute(update(pairs).where(*_key(target,row['source_id'])).values(
        cursor_kind=page[-1]['entity_type'] if page else row['cursor_kind'],cursor_id=page[-1]['entity_id'] if page else row['cursor_id'],
        state='PUBLISH' if len(page)<limit else 'DEPENDENCIES'))
    return max(1,len(page))


def _publish(connection,current,target,row):
    from app import console_read_models as rm
    policy=json.loads(row['policy_json']);stamp=json.loads(row['parent_json']);source=row['source_id']
    # Re-read a bounded signed parent once at the final boundary, not per row.
    latest=_parent(connection,current,source)
    if rm.dumps(latest[publication.FIELD] if latest else None)!=row['parent_json'] or rm.dumps(_policy(connection,current,source))!=row['policy_json']:
        raise ValueError('Source publication changed')
    with context.candidate():
        point=publication.document.result(connection,target,row['point']) if row['point'] else None
        if policy is None:
            connection.execute(delete(watch.policies).where(watch.policies.c.tenant_id==target['tenant_id'],watch.policies.c.source_id==source))
        else:
            basis=point['source_version'] if point else target['version']
            gap=stamp is not None and policy['desired_revision']!=stamp['input_revision']
            desired=basis+int(gap)
            captured=(None if policy['captured_revision'] is None else
                desired-int(policy['captured_revision']!=policy['desired_revision']))
            if captured is not None and captured<0:raise ValueError('Candidate cannot represent captured revision lag')
            values=dict(policy,tenant_id=target['tenant_id'],source_id=source,root_generation=target['generation'],
                desired_revision=desired,captured_revision=captured,
                last_generation=row['point'] if policy['last_generation'] is not None else None,
                last_revision=basis if policy['last_revision'] is not None else None,
                request_version=None,last_served=0)
            if values['retry_at'] is not None:values['retry_at']=publication.windows._time(values['retry_at'])
            rm._upsert(connection,watch.policies,values,('tenant_id','source_id'),tuple(name for name in values if name not in ('tenant_id','source_id')))
            if row['point']:
                if not publication.publish(connection,target,point,_historical=True):raise ValueError('Historical source publication refused')
                connection.execute(update(rm.control).where(rm.control.c.id==2).values(version=target['version']+1,updated_at=rm.now()))
        if row['point'] is None:
            connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==target['tenant_id'],rm.snapshots.c.scope_type==SCOPE,rm.snapshots.c.scope_id==source))
        published=_parent(connection,dict(target,version=target['version']+int(point is not None)),source)
        carried=watch._policy(connection,target,source)
        expected={field:values[field] for field in POLICY_FIELDS} if policy is not None else None
        actual={field:carried[field] for field in POLICY_FIELDS} if carried is not None else None
        for item in (expected,actual):
            if item is not None and item['retry_at'] is not None:item['retry_at']=publication.windows._time(item['retry_at'])
        if actual!=expected:raise ValueError('Candidate source policy differs from frozen policy')
        if stamp is None:
            if published is not None:raise ValueError('Candidate invented a source parent')
        elif (published is None or any(published[publication.FIELD][field]!=stamp[field]
                for field in ('payload_sha256','sampled_at'))
                or published[publication.FIELD]['generation']!=row['point']):
            raise ValueError('Candidate source publication differs from frozen parent')


def _cleanup(connection,current,target,job,row,limit):
    from app import console_read_models as rm,console_generation_validation as validation
    if row['state']!='CLEANUP':
        with context.candidate():
            connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==target['tenant_id'],rm.snapshots.c.scope_type==SCOPE,rm.snapshots.c.scope_id==row['source_id']))
            connection.execute(delete(watch.policies).where(watch.policies.c.tenant_id==target['tenant_id'],watch.policies.c.source_id==row['source_id']))
        connection.execute(update(pairs).where(*_key(target,row['source_id'])).values(state='CLEANUP',cleanup_index=0,cleanup_cursor='[]'))
        return 1
    if row['point'] and row['cleanup_index']<len(retention.TABLE_NAMES):
        with context.candidate():
            count,cursor=retention._page(connection,target,dict(generation=row['point'],source_id=row['source_id'],cursor_json=row['cleanup_cursor']),
                retention._table(row['cleanup_index']),limit)
        connection.execute(update(pairs).where(*_key(target,row['source_id'])).values(
            cleanup_index=row['cleanup_index']+int(not count),cleanup_cursor=rm.dumps(cursor),last_served=current['version']+1))
        return max(1,count)
    if row['point']:
        replay.release(connection,current,row['point'],cancel=True)
        connection.execute(delete(replay.jobs).where(*replay._key(target,row['point'])))
    connection.execute(delete(pairs).where(*_key(target,row['source_id'])))
    connection.execute(update(validation.checks).where(validation.checks.c.execution_id==job['execution_id'],
        validation.checks.c.scope_type==SCOPE,validation.checks.c.scope_id==row['source_id']).values(status='PENDING',attempts=0,retry_at=rm.now()))
    return 1
