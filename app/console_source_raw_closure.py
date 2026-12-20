"""Explicit, paid original dependency closure, not report equality/promotion.

The first original walk enrolls and owes unconditional native replays. After
Root drains them, a second original walk only verifies membership under a
stable raw stamp. No Root ledger/codec is the oracle for dependency discovery.
Only empty metadata is installed automatically: no startup request, public GET,
or cloud operation. The existing Root is the only driver/consumer.
"""
import json
import time
from uuid import uuid4

from sqlalchemy import BigInteger,Column,Index,Integer,MetaData,String,Table,bindparam,delete,exists,func,inspect,select,text,tuple_,update
from sqlalchemy.exc import DBAPIError

from app import console_generation_context as context
from app import console_source_raw_epochs as raw
from app import console_source_raw_preparation as preparation

VERSION=2
DEFAULT_MEMBERS=1_000_000
MAX_MEMBERS=100_000_000
KINDS=('waves','objects','transfer_queue_items','transfer_lane_segments',
    'transfer_dispatch_batches','transfer_lane_measurements','events',
    'restore_attempts','tasks')
LINKS=dict(waves=('source_id',),objects=('source_id','wave_id'),
    transfer_queue_items=('source_id','object_id'),
    transfer_lane_segments=('source_id','wave_id','queue_item_id'),
    transfer_dispatch_batches=('source_id',),transfer_lane_measurements=('source_id',),events=('source_id','kind'),
    restore_attempts=('wave_id',),tasks=('wave_id',))
FOREIGN=dict(FOREIGN_QUEUES=('transfer_lane_segments','queue_id','transfer_queue_items','FOREIGN_OBJECTS'),
    FOREIGN_OBJECTS=('transfer_queue_items','object_id','objects','FOREIGN_WAVES'),
    FOREIGN_WAVES=('transfer_lane_segments','wave_id','waves','DRAIN'))
PHASES={'CLEAR','SEED','FRONTIERS','PAGES',*FOREIGN,'DRAIN','DONE'}
STATES={'WORKING','BACKOFF','BLOCKED','STALE','CANCELLED','COVERED'}
metadata=MetaData()
jobs=Table('console_source_raw_closure_v2_jobs',metadata,
    Column('source_id',BigInteger,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('raw_protocol',Integer,nullable=False),Column('tracking',String(32),nullable=False),
    Column('capture_owner',String(64),nullable=False),Column('root_generation',String(32),nullable=False),
    Column('execution_id',String(32),nullable=False),Column('previous_execution_id',String(32)),
    Column('state',String(16),nullable=False),Column('phase',String(24),nullable=False),
    Column('pass_id',Integer,nullable=False),Column('kind_index',Integer,nullable=False),
    Column('cursor_id',BigInteger,nullable=False),Column('ceilings_json',String(2048),nullable=False),
    Column('coverage_json',String(4096),nullable=False),Column('stamp_json',String(512)),
    Column('used_first',BigInteger,nullable=False),Column('used_second',BigInteger,nullable=False),
    Column('max_members',BigInteger,nullable=False),Column('last_served',BigInteger,nullable=False),
    Column('retry_unix',BigInteger,nullable=False),Column('failures',Integer,nullable=False),Column('error_code',String(64)),
    Index('ix_raw_closure_v2_due','protocol','raw_protocol','tracking','capture_owner','root_generation','state','last_served','source_id'),
    Index('ix_raw_closure_v2_retry','protocol','raw_protocol','tracking','capture_owner','root_generation','state','retry_unix','source_id'),
    Index('ix_raw_closure_v2_retired_jobs','root_generation','source_id'))
members=Table('console_source_raw_closure_v2_members',metadata,
    Column('source_id',BigInteger,primary_key=True),Column('execution_id',String(32),primary_key=True),
    Column('pass_id',Integer,primary_key=True),Column('kind',String(64),primary_key=True),Column('identity_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('tracking',String(32),nullable=False),
    Column('root_generation',String(32),nullable=False),Column('owner_id',BigInteger),Column('wave_id',BigInteger),
    Column('queue_id',BigInteger),Column('object_id',BigInteger),
    Index('ix_raw_closure_v2_retired_members','root_generation','source_id','execution_id','pass_id','kind','identity_id'))


def preflight(connection,*,mandatory=False):
    """Validate only the native v2 namespace; v1 proof rows stay untouched."""
    catalog=inspect(connection);present=[catalog.has_table(table.name) for table in metadata.sorted_tables]
    if not any(present) and not mandatory:return False
    if not all(present):raise ValueError('Raw closure v2 storage is partial')
    for table in metadata.sorted_tables:
        actual={column['name']:column for column in catalog.get_columns(table.name)}
        if set(actual)!=set(table.c.keys()) or catalog.get_pk_constraint(table.name)['constrained_columns']!=[c.name for c in table.primary_key]:
            raise ValueError('Raw closure v2 storage is incompatible')
        for column in table.c:
            saved=actual[column.name]
            compatible=isinstance(saved['type'],type(column.type))
            if connection.dialect.name=='sqlite' and isinstance(column.type,BigInteger):
                compatible=isinstance(saved['type'],Integer)
            if isinstance(column.type,String):
                compatible=compatible and saved['type'].length==column.type.length
            if not compatible or saved['nullable']!=column.nullable:
                raise ValueError('Raw closure v2 storage is incompatible')
        indices={value['name']:value for value in catalog.get_indexes(table.name)}
        for index in table.indexes:
            saved=indices.get(index.name,{})
            if saved.get('column_names')!=[column.name for column in index.columns] or saved.get('unique'):
                raise ValueError('Raw closure v2 index is incompatible')
    return True


def install(connection):
    if not preflight(connection):metadata.create_all(connection)
    preflight(connection,mandatory=True)


def empty(connection):
    return all(connection.execute(select(1).select_from(table).limit(1)).first() is None
               for table in metadata.sorted_tables)


class Changed(ValueError):pass


def _bounded(table):
    return tuple(func.substr(column,1,column.type.length+1).label(column.name)
        if isinstance(column.type,String) else column for column in table.c)


def _row(connection,source):return connection.execute(select(*_bounded(jobs)).where(jobs.c.source_id==source)).mappings().first()


def _parse(value,bound):
    if not isinstance(value,str) or len(value)>bound:raise ValueError('Invalid closure envelope')
    return json.loads(value,object_pairs_hook=preparation._unique)


def _decode(row,current):
    integer=raw.originals._integer
    if (not row or row['protocol']!=VERSION or row['raw_protocol']!=raw.VERSION
            or row['capture_owner']!=preparation._owner(current) or row['root_generation']!=current['generation']
            or not integer(row['source_id'],minimum=1) or not raw._hex(row['tracking']) or not raw._hex(row['execution_id'])
            or row['previous_execution_id'] is not None and not raw._hex(row['previous_execution_id'])
            or row['state'] not in STATES or row['phase'] not in PHASES or row['pass_id'] not in (1,2)
            or type(row['pass_id']) is not int or not integer(row['kind_index'],maximum=len(KINDS))
            or not integer(row['max_members'],minimum=2,maximum=MAX_MEMBERS)
            or any(not integer(row[key]) for key in ('cursor_id','used_first','used_second','last_served','retry_unix'))
            or row['used_first']>row['max_members'] or row['used_second']>row['max_members']
            or not integer(row['failures'],maximum=3)
            or (row['phase']=='CLEAR')!=(row['previous_execution_id'] is not None)
            or row['phase']=='PAGES' and row['kind_index']>=len(KINDS)
            or row['state']=='COVERED' and (row['phase']!='DONE' or row['pass_id']!=2 or row['failures']
                or row['retry_unix'] or row['error_code'] is not None)):
        raise ValueError('Invalid original closure control')
    ceilings=_parse(row['ceilings_json'],2048);coverage=_parse(row['coverage_json'],4096)
    if (not isinstance(ceilings,dict) or set(ceilings)!=set(KINDS) or any(not integer(value) for value in ceilings.values())
            or not isinstance(coverage,dict) or set(coverage)!={'1','2'}):raise ValueError('Invalid closure coverage')
    for phase in ('1','2'):
        values=coverage[phase]
        if not isinstance(values,dict) or set(values)-set(KINDS):raise ValueError('Invalid closure coverage')
        for value in values.values():
            if (not isinstance(value,dict) or set(value)!={'seen','eof'} or not integer(value['seen'])
                    or type(value['eof']) is not bool):raise ValueError('Invalid closure coverage')
    if row['used_second']>max(0,row['used_first']-2):raise ValueError('Invalid closure member counters')
    if row['pass_id']==1 and coverage['2']:raise ValueError('Unexpected second closure pass')
    if row['phase'] in {'CLEAR','SEED'} and (row['pass_id']!=1 or row['kind_index'] or row['cursor_id']
            or row['used_first'] or row['used_second'] or any(ceilings.values()) or any(coverage.values())):
        raise ValueError('Invalid initial closure checkpoint')
    if row['phase'] in {'DRAIN','DONE'} and row['cursor_id']:raise ValueError('Invalid closure final cursor')
    values=coverage[str(row['pass_id'])]
    if row['phase']=='FRONTIERS' and (set(values)!=set(KINDS[:row['kind_index']])
            or any(item['seen'] or item['eof'] for item in values.values()) or row['used_second']
            or row['pass_id']==1 and row['used_first']!=2):
        raise ValueError('Invalid closure frontiers')
    if row['phase']=='PAGES':
        if (set(values)!=set(KINDS) or any(not values[kind]['eof'] for kind in KINDS[:row['kind_index']])
                or any(values[kind]['seen'] or values[kind]['eof'] for kind in KINDS[row['kind_index']+1:])
                or values[KINDS[row['kind_index']]]['eof']
                or not values[KINDS[row['kind_index']]]['seen']<=row['cursor_id']<=ceilings[KINDS[row['kind_index']]]):
            raise ValueError('Invalid closure original cursor')
    if row['phase'] in {*FOREIGN,'DRAIN','DONE'}:
        if set(coverage[str(row['pass_id'])])!=set(KINDS) or not all(item['eof'] for item in coverage[str(row['pass_id'])].values()):
            raise ValueError('Incomplete closure phase')
    if row['pass_id']==2 and (set(coverage['1'])!=set(KINDS) or not all(item['eof'] for item in coverage['1'].values())):
        raise ValueError('First closure pass incomplete')
    stamp=_parse(row['stamp_json'],512) if row['stamp_json'] is not None else None
    if (row['pass_id']==1 and stamp is not None or row['pass_id']==2 and (not isinstance(stamp,dict)
            or set(stamp)!={'protocol','tracking','source_id','source_cookie','settings_cookie'}
            or type(stamp['protocol']) is not int or stamp['protocol']!=raw.VERSION
            or stamp['source_id']!=row['source_id'] or stamp['tracking']!=row['tracking']
            or any(not raw._hex(stamp[name]) for name in ('tracking','source_cookie','settings_cookie')))):
        raise ValueError('Invalid closure stamp')
    return dict(row,ceilings=ceilings,coverage=coverage,stamp=stamp)


def _available(connection):
    # The complete physical envelope already rejects either missing table.
    return (context.slot()==1 and connection.dialect.name=='postgresql'
        and raw._physical_ready(connection,target=metadata))


def _eligible(connection,current):
    return bool(current['capture_enabled'] and current['baseline_complete'] and current['state']=='SHADOW'
        and preparation._eligible(connection,current))


def _live(connection,current,job):
    if job['pass_id']==2:
        # snapshot validates kernel, tracking, both directories, epochs,
        # writer marker and pending signals. Do this once per live check,
        # never reuse a snapshot across either side of a page operation.
        if (not current['capture_enabled'] or not current['baseline_complete']
                or current['state']!='SHADOW'
                or preparation._prepared_tracking(connection,current)!=job['tracking']):
            raise raw.Unavailable('RAW_CLOSURE_CAPTURE_CHANGED')
        _require_original_pk(connection,tuple(raw.TRACKED))
        raw.validate_stamp(job['stamp'])
        try:
            observed=raw.snapshot(connection,job['source_id'])
        except raw.Unavailable as error:
            if str(error)=='RAW_EPOCH_PENDING':
                raise Changed('RAW_CLOSURE_INPUTS_CHANGED') from error
            raise
        if observed['tracking']!=job['tracking']:
            raise raw.Unavailable('RAW_CLOSURE_CAPTURE_CHANGED')
        if observed!=job['stamp']:raise Changed('RAW_CLOSURE_INPUTS_CHANGED')
        return
    if not _eligible(connection,current) or not preparation.ready(connection,current):raise raw.Unavailable('RAW_CLOSURE_CAPTURE_CHANGED')
    _require_original_pk(connection,tuple(raw.TRACKED))
    control=raw._read_control(connection,physical_checked=True)
    if control['tracking']!=job['tracking']:raise raw.Unavailable('RAW_CLOSURE_CAPTURE_CHANGED')
    owners=list(connection.execute(select(raw.directories).where(raw.directories.c.source_id.in_([0,job['source_id']]),
        raw.directories.c.tracking==job['tracking'])).mappings())
    if len(owners)!=2 or any(not raw._known_directory(row,control) for row in owners):
        raise raw.Unavailable('RAW_CLOSURE_DIRECTORY_UNAVAILABLE')


def _save(connection,job,**values):
    connection.execute(update(jobs).where(jobs.c.source_id==job['source_id'],jobs.c.protocol==VERSION,
        jobs.c.execution_id==job['execution_id'],jobs.c.root_generation==job['root_generation']).values(**values))


def status(connection,current,source):
    if not _available(connection):
        existing=(context.slot()==1 and connection.dialect.name=='postgresql'
            and (inspect(connection).has_table(jobs.name) or inspect(connection).has_table(members.name)))
        return dict(source_id=source,state='INCOMPATIBLE' if existing else 'NOT_REQUESTED',closure_complete=False,matches=False)
    row=_row(connection,source)
    if row is None:return dict(source_id=source,state='NOT_REQUESTED',closure_complete=False,matches=False)
    try:job=_decode(row,current)
    except (ValueError,KeyError,TypeError,RecursionError,OverflowError):return dict(source_id=source,state='INCOMPATIBLE',closure_complete=False,matches=False)
    return dict({key:job[key] for key in ('source_id','execution_id','state','phase','pass_id','kind_index','cursor_id',
        'used_first','used_second','max_members','failures','error_code')},coverage=job['coverage'],
        closure_complete=ready(connection,current,source),matches=False,readers_enabled=False,original_fence_complete=False)


def ready(connection,current,source):
    if not _available(connection):return False
    try:
        job=_decode(_row(connection,source),current)
        if job['state']!='COVERED':return False
        _live(connection,current,job)
        return True
    except (ValueError,KeyError,TypeError,RecursionError,OverflowError):return False


def validate_receipt(value,current,source):
    fields={'protocol','raw_protocol','source_id','root_generation','execution_id','tracking','capture_owner','stamp'}
    if (not isinstance(value,dict) or set(value)!=fields or type(value['protocol']) is not int or value['protocol']!=VERSION
            or type(value['raw_protocol']) is not int or value['raw_protocol']!=raw.VERSION
            or not raw.originals._integer(source,minimum=1) or type(value['source_id']) is not int or value['source_id']!=source
            or value['root_generation']!=current['generation'] or value['capture_owner']!=preparation._owner(current)
            or any(not raw._hex(value[key]) for key in ('execution_id','tracking','root_generation'))):
        raise ValueError('Invalid original closure receipt')
    stamp=value['stamp']
    if (not isinstance(stamp,dict) or set(stamp)!={'protocol','tracking','source_id','source_cookie','settings_cookie'}
            or type(stamp['protocol']) is not int or stamp['protocol']!=raw.VERSION
            or type(stamp['source_id']) is not int or stamp['source_id']!=source or stamp['tracking']!=value['tracking']
            or any(not raw._hex(stamp[key]) for key in ('tracking','source_cookie','settings_cookie'))):
        raise ValueError('Invalid original closure receipt stamp')
    return value


def receipt(connection,current,source):
    """Fixed metadata identity for a CURRENT covered graph, not report MATCH."""
    if not _available(connection):raise raw.Unavailable('RAW_CLOSURE_RECEIPT_UNAVAILABLE')
    job=_decode(_row(connection,source),current)
    if job['state']!='COVERED':raise raw.Unavailable('RAW_CLOSURE_RECEIPT_UNAVAILABLE')
    _live(connection,current,job)
    return validate_receipt(dict(protocol=VERSION,raw_protocol=raw.VERSION,source_id=source,
        root_generation=current['generation'],execution_id=job['execution_id'],tracking=job['tracking'],
        capture_owner=job['capture_owner'],stamp=job['stamp']),current,source)


def unchanged(connection,current,value):
    validate_receipt(value,current,value.get('source_id') if isinstance(value,dict) else None)
    try:return receipt(connection,current,value['source_id'])==value
    except (ValueError,KeyError,TypeError,RecursionError,OverflowError):return False


def retire_page(connection,current,generation,part,cursor,limit):
    """Paid obsolete proof metadata only; canonical capture is never collected.

    The namespace collector supplies its already validated retired generation.
    Members precede controls so every relation still has a typed owning job.
    A missing/future/corrupt owner or schema is preserved, never guessed.
    """
    if (context.slot()!=1 or not raw._hex(generation) or generation==current['generation']
            or part not in {'members','jobs'} or not isinstance(cursor,list)
            or not raw.originals._integer(limit,minimum=1,maximum=1000)):
        raise ValueError('Invalid original closure retirement scope')
    present=[inspect(connection).has_table(table.name) for table in (jobs,members)]
    if not any(present):
        if cursor:raise ValueError('Original closure retirement schema disappeared')
        return [],[]
    if not all(present):raise ValueError('Incomplete original closure retirement schema preserved')
    if connection.dialect.name=='postgresql' and not raw._physical_ready(connection,target=metadata):
        raise ValueError('Future original closure retirement schema preserved')
    table=members if part=='members' else jobs
    names=('source_id','execution_id','pass_id','kind','identity_id') if part=='members' else ('source_id',)
    if cursor:
        if (len(cursor)!=len(names) or not raw.originals._integer(cursor[0],minimum=1)
                or part=='members' and (not raw._hex(cursor[1]) or type(cursor[2]) is not int or cursor[2] not in (1,2)
                    or not isinstance(cursor[3],str) or cursor[3] not in raw.TRACKED
                    or not raw.originals._integer(cursor[4],minimum=1))):
            raise ValueError('Invalid original closure retirement cursor')
    columns=[table.c[name] for name in names]
    query=select(*_bounded(table)).where(table.c.root_generation==generation)
    if cursor:query=query.where(tuple_(*columns)>tuple(cursor))
    page=list(connection.execute(query.order_by(*columns).limit(limit)).mappings())
    retired=dict(current,generation=generation)
    owners={}
    for record in page:
        raw._admitted(connection)
        if part=='members':
            source=record['source_id']
            if source not in owners:owners[source]=_decode(_row(connection,source),retired)
            owner=owners[source]
            if (record['execution_id'] not in (owner['execution_id'],owner['previous_execution_id'])
                    or not _valid_member(record,owner,record['pass_id'],record['execution_id'])):
                raise ValueError('Unknown original closure retirement member preserved')
        else:
            _decode(record,retired)
            if connection.execute(select(1).select_from(members).where(
                    members.c.root_generation==generation,members.c.source_id==record['source_id']).limit(1)).first():
                raise ValueError('Original closure members must retire before their control')
    keys=[tuple(record[name] for name in names) for record in page]
    if keys:
        raw._admitted(connection)
        connection.execute(delete(table).where(table.c.root_generation==generation,tuple_(*columns).in_(keys)))
    return keys,list(keys[-1]) if keys else cursor


def request(engine,source,*,cancel=False,max_members=DEFAULT_MEMBERS):
    context.require_active()
    if (not raw.originals._integer(source,minimum=1) or type(cancel) is not bool
            or not raw.originals._integer(max_members,minimum=2,maximum=MAX_MEMBERS)):raise ValueError('Exact source and closure admission required')
    from app import console_read_models as rm,console_generation_admin as admin
    with admin.admitted(engine),rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):raise rm.ProjectionUnavailable('Aguarde o checkpoint Root.')
        rm.generation_rebuild.require_idle(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        raw._admitted(connection)
        current=rm.state(connection)
        if cancel:
            if not inspect(connection).has_table(jobs.name):return dict(source_id=source,state='NOT_REQUESTED',closure_complete=False,matches=False)
            if not raw._physical_ready(connection,target=metadata):raise raw.Unavailable('RAW_CLOSURE_FUTURE_SCHEMA_PRESERVED')
            old=_row(connection,source)
            if old:_save(connection,_decode(old,current),state='CANCELLED',retry_unix=0)
            return status(connection,current,source)
        if not _eligible(connection,rm.state(connection)) or not preparation.ready(connection,rm.state(connection)):
            raise rm.ProjectionUnavailable('Prepare primeiro a captura raw global e o baseline.')
        metadata.create_all(connection)
        if not raw._physical_ready(connection,target=metadata):raise raw.Unavailable('RAW_CLOSURE_FUTURE_SCHEMA_PRESERVED')
        current=rm.state(connection);old=_row(connection,source)
        previous=_decode(old,current) if old else None
        if previous and previous['tracking']!=raw._read_control(connection)['tracking']:raise raw.Unavailable('RAW_CLOSURE_TRACKING_CHANGED')
        if previous and previous['state'] in {'WORKING','BACKOFF'}:return status(connection,current,source)
        if previous and previous['phase']=='CLEAR':
            _save(connection,previous,state='WORKING',failures=0,retry_unix=0,error_code=None,max_members=max_members)
            return status(connection,current,source)
        _enroll(connection,current,source,previous,max_members)
        return status(connection,current,source)


def _enroll(connection,current,source,previous,max_members):
    from app import main,console_read_models as rm
    _require_original_pk(connection,'sources')
    if connection.scalar(select(main.Source.id).where(main.Source.id==source)) is None:
        raise rm.ProjectionUnavailable('Source inexistente; nenhum inventário foi percorrido.')
    values=dict(source_id=source,protocol=VERSION,raw_protocol=raw.VERSION,tracking=raw._read_control(connection)['tracking'],
        capture_owner=preparation._owner(current),root_generation=current['generation'],execution_id=uuid4().hex,
        previous_execution_id=previous['execution_id'] if previous else None,state='WORKING',phase='CLEAR' if previous else 'SEED',
        pass_id=1,kind_index=0,cursor_id=0,ceilings_json=raw._json(dict.fromkeys(KINDS,0)),
        coverage_json='{"1":{},"2":{}}',stamp_json=None,used_first=0,used_second=0,max_members=max_members,
        last_served=0,retry_unix=0,failures=0,error_code=None)
    _decode(values,current)
    if previous:_save(connection,previous,**{key:value for key,value in values.items() if key!='source_id'})
    else:connection.execute(jobs.insert().values(**values))


def renew_covered(connection,current,sources):
    """Within the admitted Root turn, renew only proven stale prior enrollments."""
    if not _available(connection) or not _eligible(connection,current):
        return False
    raw._admitted(connection)
    stale=[]
    for source in sources:
        previous=_row(connection,source)
        if not previous or previous['state']!='COVERED':
            return False
        job=_decode(previous,current)
        try:
            _live(connection,current,job)
        except Changed:
            # A pending receipt is not evidence of a changed epoch.
            if raw.pending(connection,source):
                return False
            stale.append(job)
    for job in stale:
        raw._admitted(connection)
        _enroll(connection,current,job['source_id'],job,job['max_members'])
    return bool(stale)


def _scope(table,job,pass_id=None,execution=None):
    result=[table.c.source_id==job['source_id'],table.c.execution_id==(execution or job['execution_id'])]
    if pass_id is not None:result.append(table.c.pass_id==pass_id)
    return result


def _valid_member(row,job,pass_id,execution=None):
    known=bool(row and row['source_id']==job['source_id'] and row['execution_id']==(execution or job['execution_id'])
        and row['pass_id']==pass_id and row['protocol']==VERSION and row['tracking']==job['tracking']
        and row['root_generation']==job['root_generation']
        and (row['kind'] in raw.TRACKED or row['kind'] in {'restore_attempts','tasks'})
        and raw.originals._integer(row['identity_id'],minimum=1)
        and (row['owner_id'] is None or raw.originals._integer(row['owner_id'],minimum=0 if row['kind']=='runtime_settings' else 1))
        and all(row[name] is None or raw.originals._integer(row[name],minimum=1) for name in ('wave_id','queue_id','object_id')))
    if not known:return False
    allowed={'objects':{'wave_id'},'transfer_queue_items':{'object_id'},
        'transfer_lane_segments':{'wave_id','queue_id'},
        'restore_attempts':{'wave_id'},'tasks':{'wave_id'}}.get(row['kind'],set())
    return (not any(row[name] is not None for name in {'wave_id','queue_id','object_id'}-allowed)
        and (row['kind']!='sources' or row['identity_id']==job['source_id'] and row['owner_id']==job['source_id'])
        and (row['kind'] not in {'restore_attempts','tasks'}
             or row['owner_id']==job['source_id'] and row['wave_id'] is not None)
        and (row['kind']!='runtime_settings' or row['identity_id']==1 and row['owner_id']==0))


def _members(connection,job,pass_id,kind,identities):
    if not identities:return {}
    raw._admitted(connection)
    found={}
    for row in connection.execute(select(*_bounded(members)).where(*_scope(members,job,pass_id),
            members.c.kind==kind,members.c.identity_id.in_(identities))).mappings():
        if not _valid_member(row,job,pass_id):raise ValueError('Unknown closure member preserved')
        found[row['identity_id']]=row
    return found


def _needed(job,kind,records):
    dependencies={(kind,row['id']) for row in records if kind in raw.EXACT}
    if kind in {'waves','transfer_queue_items'}:
        group='wave-objects' if kind=='waves' else 'queue-segments'
        dependencies.update((group,row['id']) for row in records if row.get('source_id')==job['source_id'])
    return dependencies


def _retain(connection,job,kind,records):
    if not records:return 0
    ids=[row['id'] for row in records];current=_members(connection,job,job['pass_id'],kind,ids)
    if job['pass_id']==2:
        initial=_members(connection,job,1,kind,ids)
        if set(initial)!=set(ids):raise Changed('RAW_CLOSURE_REQUIRES_ENROLLMENT')
        fanout=raw._read_control(connection)['fanout_limit']
        needed=sorted(_needed(job,kind,records))
        for offset in range(0,len(needed),raw.MAX_PAGE):
            raw._admitted(connection)
            keys=needed[offset:offset+raw.MAX_PAGE]
            rows=connection.execute(select(raw.keys).where(
                tuple_(raw.keys.c.kind,raw.keys.c.identity_id).in_(keys))).mappings().all()
            if (len(rows)!=len(keys) or {(row['kind'],row['identity_id']) for row in rows}!=set(keys)
                    or any(row['protocol']!=raw.VERSION or row['tracking']!=job['tracking']
                        or job['source_id'] not in raw._subscribers(row['subscribers_json'],fanout)
                        for row in rows)):
                raise Changed('RAW_CLOSURE_REQUIRES_ENROLLMENT')
    missing=[row for row in records if row['id'] not in current]
    used=job['used_first'] if job['pass_id']==1 else job['used_second']
    if used+len(missing)>job['max_members']:raise raw.AdmissionRequired('RAW_CLOSURE_MEMBER_ADMISSION')
    if job['pass_id']==1:
        for offset in range(0,len(missing),raw.MAX_PAGE//2):
            page=missing[offset:offset+raw.MAX_PAGE//2]
            raw.enroll_and_replay(connection,job['source_id'],sorted(_needed(job,kind,page)),[(kind,row['id']) for row in page],
                experimental_attempts=kind=='restore_attempts',experimental_tasks=kind=='tasks')
    inserts=[]
    for record in missing:
        values=dict(source_id=job['source_id'],execution_id=job['execution_id'],pass_id=job['pass_id'],kind=kind,
            identity_id=record['id'],protocol=VERSION,tracking=job['tracking'],root_generation=job['root_generation'],
            owner_id=record.get('source_id'),wave_id=record.get('wave_id'),queue_id=record.get('queue_item_id'),object_id=record.get('object_id'))
        if not _valid_member(values,job,job['pass_id']):raise ValueError('Invalid original closure relation')
        inserts.append(values)
    if inserts:
        raw._admitted(connection)
        connection.execute(members.insert(),inserts)
    job['used_first' if job['pass_id']==1 else 'used_second']=used+len(missing)
    return len(missing)


def _links(connection,job,kind,*,after=0,ceiling=None,identities=None,limit=1):
    from app import main
    _require_original_pk(connection,kind)
    table=main.Base.metadata.tables[kind]
    columns=[table.c.id,*[func.substr(table.c[name],1,65).label(name) if name=='kind' else table.c[name] for name in LINKS[kind]]]
    with raw.originals.Originals(connection,job['source_id'],budget_seconds=30) as reader:
        reader._reserve((len(identities) if identities is not None else limit)*raw.originals.ROW_BYTES)
        query=select(*columns)
        query=query.where(table.c.id.in_(identities)) if identities is not None else query.where(table.c.id>after,table.c.id<=ceiling)
        rows=reader._rows(connection.execute(query.order_by(table.c.id).limit(limit)).mappings())
    for row in rows:
        if not raw.originals._integer(row['id'],minimum=1):raise ValueError('Invalid original closure identity')
        if any(value is not None and not raw.originals._integer(value,minimum=1) for key,value in row.items() if key not in {'id','kind'}):
            raise ValueError('Invalid original closure relation')
    return rows


def _require_original_pk(connection,kind):
    """Do not let a nominal LIMIT become a full original-history sort."""
    kinds=(kind,) if isinstance(kind,str) else kind
    query=text('SELECT t.relname,i.indisvalid,i.indisready,i.indislive,i.indisunique,i.indnkeyatts,'
        'i.indpred IS NULL,i.indexprs IS NULL,a.attname,a.attisdropped,am.amname,t.relkind,'
        'i.indoption[0],o.opcdefault,a.atttypid,a.attnotnull FROM pg_index i JOIN pg_class t ON t.oid=i.indrelid '
        'JOIN pg_namespace n ON n.oid=t.relnamespace JOIN pg_class x ON x.oid=i.indexrelid '
        'JOIN pg_am am ON am.oid=x.relam JOIN pg_opclass o ON o.oid=i.indclass[0] '
        'LEFT JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=i.indkey[0] '
        'WHERE n.nspname=current_schema() AND t.relname IN :kinds AND i.indisprimary LIMIT :bound')
    rows=connection.execute(query.bindparams(bindparam('kinds',expanding=True)),dict(kinds=kinds,bound=len(kinds)+1)).all()
    if (len(rows)!=len(kinds) or {row[0] for row in rows}!=set(kinds)
            or any(tuple(row[1:14])!=(True,True,True,True,1,True,True,'id',False,'btree','r',0,True)
                or row[14] not in (20,23) or row[15] is not True for row in rows)):
        raise raw.Unavailable('RAW_CLOSURE_ORIGINAL_PK_UNAVAILABLE')


def _relevant(connection,job,kind,records):
    parents={}
    indirect={'objects':('wave_id','waves'),'transfer_lane_segments':('queue_item_id','transfer_queue_items'),
        'restore_attempts':('wave_id','waves'),'tasks':('wave_id','waves')}
    if kind in indirect:
        field,parent=indirect[kind]
        parents=_members(connection,job,job['pass_id'],parent,list({row[field] for row in records if row[field] is not None}))
        parents={identity for identity,row in parents.items() if row['owner_id']==job['source_id']}
    output=[]
    for row in records:
        if not (row.get('source_id')==job['source_id'] or kind in indirect and row[field] in parents):continue
        if kind=='events' and row['kind']!='CONTINUOUS_TRANSFER_LEASES_RECOVERED':continue
        output.append(dict(row,source_id=job['source_id']) if kind in {'restore_attempts','tasks'} else row)
    return output


def _peer_first_pass_pending(connection,job):
    """One indexed metadata probe; never coordinates through domain rows."""
    pending=exists(select(1).select_from(raw.changes).where(
        raw.changes.c.source_id==jobs.c.source_id))
    return connection.execute(select(1).select_from(jobs).where(
        jobs.c.source_id!=job['source_id'],jobs.c.protocol==VERSION,
        jobs.c.raw_protocol==raw.VERSION,jobs.c.tracking==job['tracking'],
        jobs.c.capture_owner==job['capture_owner'],
        jobs.c.root_generation==job['root_generation'],jobs.c.pass_id==1,
        jobs.c.state.in_(['WORKING','BACKOFF','BLOCKED']),
        (jobs.c.phase!='DRAIN')|pending).limit(1)).first() is not None


def _advance(connection,current,job,limit):
    if job['phase']=='CLEAR':
        page=list(connection.execute(select(*_bounded(members)).where(*_scope(members,job,execution=job['previous_execution_id']))
            .order_by(members.c.pass_id,members.c.kind,members.c.identity_id).limit(limit)).mappings())
        if any(not _valid_member(row,job,row['pass_id'],job['previous_execution_id']) or row['pass_id'] not in (1,2) for row in page):
            raise ValueError('Future retired closure member preserved')
        if page:connection.execute(delete(members).where(*_scope(members,job,execution=job['previous_execution_id']),
            tuple_(members.c.pass_id,members.c.kind,members.c.identity_id).in_([(row['pass_id'],row['kind'],row['identity_id']) for row in page])))
        retired=0
        if len(page)<limit:
            from app import console_flight_board_epoch as board_epoch
            retired=board_epoch.retire_if_prepared(connection,current,job['source_id'],limit=limit-len(page))
            if retired<limit-len(page):_save(connection,job,previous_execution_id=None,phase='SEED')
        return max(1,len(page)+retired),True
    if job['phase']=='SEED':
        # A prepared optional guard is anchored atomically with the first
        # enrollment; an absent guard leaves the normal closure unchanged.
        from app import console_flight_board_epoch as board_epoch
        board_epoch.enroll_if_prepared(connection,current,job['source_id'])
        _retain(connection,job,'sources',[dict(id=job['source_id'],source_id=job['source_id'])])
        _retain(connection,job,'runtime_settings',[dict(id=1,source_id=0)])
        _save(connection,job,phase='FRONTIERS',used_first=job['used_first']);return 1,True
    if job['phase']=='FRONTIERS':
        # Pay one unit per indexed probe. Keep this bounded group atomic;
        # never use leftover quota to start walking the original rows.
        start=job['kind_index']
        kinds=KINDS[start:start+limit]
        _require_original_pk(connection,kinds)
        with raw.originals.Originals(connection,job['source_id'],budget_seconds=30) as reader:
            for kind in kinds:
                job['ceilings'][kind]=reader.frontier(kind)
                job['coverage'][str(job['pass_id'])][kind]=dict(seen=0,eof=False)
        following=start+len(kinds)
        _save(connection,job,ceilings_json=raw._json(job['ceilings']),coverage_json=raw._json(job['coverage']),
            phase='PAGES' if following==len(KINDS) else 'FRONTIERS',kind_index=0 if following==len(KINDS) else following)
        return len(kinds),True
    if job['phase']=='PAGES':
        # Share the quota across at most three short histories. An empty
        # table still costs one unit; a full page never proves EOF.
        used=0
        following=job['kind_index']
        cursor=job['cursor_id']
        for kind in KINDS[following:following+3]:
            raw._admitted(connection)
            available=limit-used
            records=_links(connection,job,kind,after=cursor,ceiling=job['ceilings'][kind],limit=available)
            _retain(connection,job,kind,_relevant(connection,job,kind,records))
            used+=max(1,len(records))
            done=len(records)<available
            receipt=job['coverage'][str(job['pass_id'])][kind]
            receipt.update(seen=receipt['seen']+len(records),eof=done)
            following+=int(done)
            cursor=0 if done else records[-1]['id']
            if used==limit:break
        _save(connection,job,phase='FOREIGN_QUEUES' if following==len(KINDS) else 'PAGES',kind_index=following,
            cursor_id=cursor,coverage_json=raw._json(job['coverage']),
            used_first=job['used_first'],used_second=job['used_second'])
        return used,True
    if job['phase'] in FOREIGN:
        owner,field,kind,following=FOREIGN[job['phase']]
        records=list(connection.execute(select(*_bounded(members)).where(*_scope(members,job,job['pass_id']),
            members.c.kind==owner,members.c.identity_id>job['cursor_id']).order_by(members.c.identity_id).limit(limit)).mappings())
        if any(not _valid_member(row,job,job['pass_id']) for row in records):raise ValueError('Invalid closure foreign edge')
        ids=sorted({row[field] for row in records if row[field] is not None})
        known=_members(connection,job,job['pass_id'],kind,ids);missing=[identity for identity in ids if identity not in known]
        if missing:
            found={row['id']:row for row in _links(connection,job,kind,identities=missing,limit=len(missing))}
            _retain(connection,job,kind,[found.get(identity,dict(id=identity,source_id=None)) for identity in missing])
        done=len(records)<limit
        _save(connection,job,phase=following if done else job['phase'],cursor_id=0 if done else records[-1]['identity_id'],
            used_first=job['used_first'],used_second=job['used_second'])
        return max(1,len(records)),True
    if job['phase']=='DRAIN':
        if job['pass_id']==1:
            if raw.pending(connection,job['source_id']):
                # A known READY debt deserves another active Root turn;
                # HELD/unknown debt must not create an idle .25s spin loop.
                wake=any(connection.execute(select(1).select_from(raw.changes).where(raw.changes.c.source_id==scope,
                    raw.changes.c.protocol==raw.VERSION,raw.changes.c.tracking==job['tracking'],
                    raw.changes.c.schedule_state=='READY').limit(1)).first() is not None for scope in (0,job['source_id']))
                return 1,wake
            if _peer_first_pass_pending(connection,job):
                return 1,False
            stamp=raw.snapshot(connection,job['source_id'])
            _save(connection,job,pass_id=2,phase='FRONTIERS',kind_index=0,cursor_id=0,stamp_json=raw._json(stamp),
                ceilings_json=raw._json(dict.fromkeys(KINDS,0)))
            return 1,True
        _save(connection,job,state='COVERED',phase='DONE');return 1,True
    raise ValueError('Invalid closure phase')


def _due(connection,current):
    if not _available(connection) or not _eligible(connection,current):return None
    try:
        with connection.begin_nested():tracking=raw._read_control(connection)['tracking']
    except (ValueError,KeyError,TypeError,RecursionError,OverflowError):return None
    except DBAPIError as error:
        if error.connection_invalidated:raise
        return None
    base=select(*_bounded(jobs)).where(jobs.c.protocol==VERSION,jobs.c.raw_protocol==raw.VERSION,jobs.c.tracking==tracking,
        jobs.c.capture_owner==preparation._owner(current),jobs.c.root_generation==current['generation'])
    working=connection.execute(base.where(jobs.c.state=='WORKING').order_by(jobs.c.last_served,jobs.c.source_id).limit(1)).mappings().first()
    retry=connection.execute(base.where(jobs.c.state=='BACKOFF',jobs.c.retry_unix<=preparation._now())
        .order_by(jobs.c.retry_unix,jobs.c.source_id).limit(1)).mappings().first()
    return retry if retry and (not working or current['version']%2==0) else working


def pending(connection,current):return _due(connection,current) is not None


def advance(connection,current,*,limit):
    raw._admitted(connection)
    if not raw.originals._integer(limit,minimum=1,maximum=raw.MAX_PAGE):raise ValueError('Invalid closure budget')
    original=_due(connection,current)
    if original is None:return dict(used=0,active=False)
    try:
        job=_decode(original,current)
        with connection.begin_nested():
            _live(connection,current,job)
            if job['state']=='BACKOFF':
                _save(connection,job,state='WORKING',retry_unix=0,last_served=current['version']+1)
                return dict(used=1,active=True)
            used,active=_advance(connection,current,job,limit)
            raw._admitted(connection)
            _live(connection,current,job)
            raw._admitted(connection)
            _save(connection,job,last_served=current['version']+1,failures=0,retry_unix=0,error_code=None)
            return dict(used=used,active=active)
    except (ValueError,KeyError,TypeError,RecursionError,OverflowError,DBAPIError) as error:
        if isinstance(error,DBAPIError) and error.connection_invalidated:raise
        failures=min(3,original['failures']+1) if raw.originals._integer(original['failures']) else 3
        state='STALE' if isinstance(error,Changed) else 'BLOCKED' if failures>=3 or isinstance(error,raw.AdmissionRequired) else 'BACKOFF'
        _save(connection,original,state=state,failures=failures,retry_unix=preparation._now()+30 if state=='BACKOFF' else 0,
            last_served=current['version']+1,error_code=str(error) if isinstance(error,Changed) else 'RAW_CLOSURE_INPUT_OR_ADMISSION')
        return dict(used=1,active=True)
