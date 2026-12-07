"""Sparse evidence membership, maintained only by the existing admitted Root.

No messages/keys/provider Texts are copied. Bootstrap seeks compact applied
packets; source visibility changes replay only this sparse index. Both jobs
share the Root entity budget and have independent durable retry checkpoints.
"""
from datetime import timedelta
import base64
import json

from sqlalchemy import (BigInteger,Boolean,Column,DateTime,Index,Integer,MetaData,
    String,Table,delete,func,inspect,select,text,tuple_,union_all,update)

from app import console_read_facts as facts

VERSION=1
MAX_PACKET=16384
TASKS=('failed_tasks','retrying_tasks','repeated_failures')
OBJECTS=('multipart_checkpoints','stalled_transfers')
SCOPED=TASKS+OBJECTS
REPLAY=('objects','task_heads','events')
SESSION_KIND='console_sessions'
SESSION_GUARD='session_guard'
metadata=MetaData()
rows=Table('console_observability_navigation',metadata,
    Column('tenant_id',String(64),primary_key=True),
    Column('category',String(32),primary_key=True),
    Column('origin_id',BigInteger,primary_key=True),
    Column('entity_id',BigInteger,nullable=False),
    Column('source_id',BigInteger),Column('wave_id',BigInteger),
    Column('visible',Boolean,nullable=False),Column('observed_at',DateTime(timezone=True)),
    Column('record_kind',String(80)),Column('state',String(80)),
    Column('attempts',Integer),Column('failure_count',Integer),
    Column('size_bytes',BigInteger),Column('progress_bytes',BigInteger),
    Index('ix_obs_navigation_page','tenant_id','category','visible','observed_at','origin_id'),
    Index('ix_obs_navigation_source','tenant_id','source_id','category','origin_id'))
jobs=Table('console_observability_navigation_jobs',metadata,
    Column('tenant_id',String(64),primary_key=True),
    Column('kind',String(16),primary_key=True),Column('identity_id',BigInteger,primary_key=True),
    Column('cursor_id',BigInteger,nullable=False),Column('phase',Integer,nullable=False),
    Column('visible',Boolean),Column('done',Boolean,nullable=False),
    Column('queued_at',DateTime(timezone=True),nullable=False),Column('due_at',DateTime(timezone=True),nullable=False),
    Column('attempts',Integer,nullable=False),Column('error_code',String(80)),
    Index('ix_obs_navigation_due','tenant_id','done','due_at','queued_at','kind','identity_id'))
PENDING_INDEX=Index('ix_obs_navigation_pending_kind',jobs.c.tenant_id,jobs.c.done,jobs.c.kind,jobs.c.identity_id)


def preflight(connection,*,mandatory=False,pending_index_required=True):
    """Startup/migration only: never repair a partial or incompatible family."""
    inspector=inspect(connection)
    present=[inspector.has_table(table.name) for table in metadata.sorted_tables]
    if not any(present) and not mandatory:return False
    if not all(present):raise ValueError('Evidence navigation schema is absent or partial')
    for table in metadata.sorted_tables:
        columns={column['name']:column for column in inspector.get_columns(table.name)}
        if set(columns)!=set(table.c.keys()) or set(inspector.get_pk_constraint(table.name)['constrained_columns'])!={c.name for c in table.primary_key}:
            raise ValueError('Evidence navigation schema is incompatible')
        for expected in table.c:
            column=columns[expected.name];actual=column['type'];kind=expected.type
            if column['nullable']!=expected.nullable:raise ValueError('Evidence navigation nullability is incompatible')
            compatible=isinstance(actual,type(kind))
            if isinstance(kind,BigInteger) and connection.dialect.name=='sqlite':compatible=isinstance(actual,Integer)
            if isinstance(kind,String):compatible=compatible and actual.length==kind.length
            if isinstance(kind,DateTime) and connection.dialect.name=='postgresql':compatible=compatible and actual.timezone
            if not compatible:raise ValueError('Evidence navigation field type is incompatible')
        indices={index['name']:index['column_names'] for index in inspector.get_indexes(table.name)}
        if any(indices.get(index.name)!=[column.name for column in index.columns] for index in table.indexes
                if pending_index_required or index is not PENDING_INDEX or index.name in indices):
            raise ValueError('Evidence navigation page indexes are incompatible')
    return True


def install(connection):
    if not preflight(connection,pending_index_required=False):metadata.create_all(connection)
    ensure_pending_index(connection)
    preflight(connection,mandatory=True)


def ensure_pending_index(connection):
    PENDING_INDEX.create(connection,checkfirst=True)


def _key(table,current,kind,identity):
    return table.c.tenant_id==current['tenant_id'],table.c.kind==kind,table.c.identity_id==identity


def _owner(connection,current):
    from app import console_read_models as rm
    actual=rm.state(connection)
    if (actual['tenant_id'],actual['generation'])!=(current['tenant_id'],current['generation']):
        raise rm.ProjectionUnavailable('Índice de evidências pertence a outra geração.')


def _decode(raw):
    if type(raw) is not str or len(raw)>MAX_PACKET:raise ValueError('Invalid navigation packet')
    value=json.loads(raw)
    if type(value) is not dict:raise ValueError('Invalid navigation packet')
    return value


def _job(current,kind,identity,stamp,*,visible=None):
    return dict(tenant_id=current['tenant_id'],kind=kind,identity_id=identity,cursor_id=0,phase=0,
        visible=visible,done=False,queued_at=stamp,due_at=stamp,attempts=0,error_code=None)


def _enqueue(connection,current,kind,identity,stamp,*,visible=None,reset=False):
    from app import console_read_models as rm
    value=_job(current,kind,identity,stamp,visible=visible)
    if reset:rm._upsert(connection,jobs,value,('tenant_id','kind','identity_id'),tuple(value)[3:])
    else:
        if connection.dialect.name=='postgresql':
            from sqlalchemy.dialects.postgresql import insert
        else:
            from sqlalchemy.dialects.sqlite import insert
        connection.execute(insert(jobs).values(**value).on_conflict_do_nothing(
            index_elements=['tenant_id','kind','identity_id']))


def _source_visibility(connection,identities):
    if not identities:return {}
    if len(identities)>1000:raise ValueError('Evidence source page exceeds Root budget')
    from sqlalchemy import bindparam
    transaction=connection.get_transaction()
    cached=connection.info.get('console_obs_source_columns')
    if cached is None or cached[0] is not transaction:
        present={column['name'] for column in inspect(connection).get_columns('sources')}
        cached=(transaction,'archived_at' in present)
        connection.info['console_obs_source_columns']=cached
    column='archived_at' if cached[1] else 'NULL'
    statement=text('SELECT id,'+column+' AS archived_at FROM sources WHERE id IN :ids').bindparams(
        bindparam('ids',expanding=True))
    return {identity:archived is None for identity,archived in connection.execute(statement,dict(ids=sorted(identities)))}


def _categories(kind,payload):
    if not payload:return ()
    if kind=='task_heads':
        state=payload.get('t');error=payload.get('has_error');failure=payload.get('failure_count',0)
        return tuple(category for category,selected in (
            ('failed_tasks',payload.get('wave_active') and state=='FAILED'),
            ('retrying_tasks',state=='READY' and failure>0 and payload.get('kind')!='POLL_RESTORE' and error),
            ('repeated_failures',payload.get('wave_active') and state in ('READY','FAILED') and failure>=3
                and payload.get('kind')!='POLL_RESTORE' and error)) if selected)
    if kind=='objects':
        return tuple(category for category,selected in (
            ('multipart_checkpoints',payload.get('activity_values',{}).get('multipart_objects',0)>0),
            ('stalled_transfers',payload.get('t')=='TRANSFERRING' and payload.get('last_progress_at') is not None)) if selected)
    if kind=='events' and payload.get('event_recent_failure'):return ('failures_24h',)
    return ()


def _sync(connection,current,changes):
    from app import console_read_models as rm
    from app import console_session_navigation
    console_session_navigation.sync(connection,current,changes)
    selected={key:value for key,value in changes.items() if key[0] in REPLAY}
    if not selected:return
    if len(selected)>1000:raise ValueError('Evidence input page exceeds Root budget')
    visibility=_source_visibility(connection,{value['s'] for value in selected.values() if value and value.get('s') is not None})
    missing={value['task_id'] for (kind,_),value in selected.items() if kind=='task_heads' and value
        and 'attempts' not in value and value.get('task_id') is not None}
    task_packets={identity:_decode(raw) for identity,raw in connection.execute(select(rm.ledger.c.entity_id,
        func.substr(rm.ledger.c.payload_json,1,MAX_PACKET+1)).where(rm.ledger.c.tenant_id==current['tenant_id'],
        rm.ledger.c.entity_type=='tasks',rm.ledger.c.entity_id.in_(missing)))} if missing else {}
    removed=[];values=[]
    for (kind,identity),payload in selected.items():
        categories=TASKS if kind=='task_heads' else OBJECTS if kind=='objects' else ('failures_24h',)
        removed.extend((category,identity) for category in categories)
        for category in _categories(kind,payload):
            source=payload.get('s');wave=payload.get('w');task=kind=='task_heads';obj=kind=='objects'
            target=payload.get('task_id') if task else identity
            if type(target) is not int or not 0<target<2**63:raise ValueError('Invalid evidence identity')
            at=(payload.get('created_at') if task else payload.get('last_progress_at') if obj
                else payload.get('event_created_at'))
            attempts=(payload.get('attempts') if 'attempts' in payload else task_packets[target].get('attempts')) if task else None
            failure=payload.get('failure_count') if task else None
            if task and any(type(value) is not int or not 0<=value<2**31 for value in (attempts,failure)):
                raise ValueError('Invalid evidence task counts')
            values.append(dict(tenant_id=current['tenant_id'],category=category,origin_id=identity,entity_id=target,
                source_id=source,wave_id=wave,visible=True if kind=='events' else visibility.get(source,False),
                observed_at=facts.timestamp(at),record_kind='OBJECT' if obj else payload.get('kind'),
                state='FAILED' if kind=='events' else payload.get('t'),attempts=attempts,failure_count=failure,
                size_bytes=payload.get('b') if obj else None,progress_bytes=payload.get('p') if obj else None))
    if removed:connection.execute(delete(rows).where(rows.c.tenant_id==current['tenant_id'],
        tuple_(rows.c.category,rows.c.origin_id).in_(removed)))
    if values:connection.execute(rows.insert(),values)


def _repair(connection,current,error,changes):
    from app import console_read_models as rm
    stamp=rm.now()
    # Preserve each failed identity, including deletion tombstones. Restarting
    # only an existing-ledger scan would miss deleted or already-passed IDs.
    for kind,identity in changes:
        if kind in (*REPLAY,SESSION_KIND):_enqueue(connection,current,kind,identity,stamp,reset=True)
        elif kind=='sources':_enqueue(connection,current,'source',identity,stamp,reset=True)
    guards=set()
    if any(kind in REPLAY or kind=='sources' for kind,_ in changes):guards.add('guard')
    if any(kind==SESSION_KIND for kind,_ in changes):guards.add(SESSION_GUARD)
    for guard in guards:
        _enqueue(connection,current,guard,0,stamp,reset=True)
        connection.execute(update(jobs).where(*_key(jobs,current,guard,0)).values(error_code=type(error).__name__[:80]))


def observe(connection,current,changes):
    """Private failure cannot roll back unrelated counters/operational writes."""
    from app import console_read_models as rm
    if not any(kind in (*REPLAY,SESSION_KIND,'sources') for kind,_ in changes):return
    _owner(connection,current)
    try:
        with connection.begin_nested():
            _sync(connection,current,changes)
            sources={identity for kind,identity in changes if kind=='sources'}
            visibility=_source_visibility(connection,sources)
            for identity in sources:
                active=visibility.get(identity,False)
                old=connection.execute(select(jobs.c.visible).where(*_key(jobs,current,'source',identity))).first()
                if old is None or old[0]!=active:
                    _enqueue(connection,current,'source',identity,rm.now(),visible=active,reset=True)
    except Exception as error:
        _repair(connection,current,error,changes)


def _replays(connection,current):
    return dict(connection.execute(select(jobs.c.identity_id,jobs.c.done).where(jobs.c.tenant_id==current['tenant_id'],
        jobs.c.kind=='replay',jobs.c.identity_id.in_(range(len(REPLAY))))).all())


def _covered(connection,current):
    states=_replays(connection,current)
    if set(states)!=set(range(len(REPLAY))) or not all(states.values()):return False
    # NOT IN could scan every session repair before proving that no evidence
    # work exists. Four disjoint kind ranges retain fail-closed handling of
    # unknown kinds, with at most one indexed row from each stream.
    excluded=(SESSION_KIND,'guard',SESSION_GUARD)
    streams=[]
    for lower,upper in zip((None,*excluded),(*excluded,None)):
        query=select(jobs.c.identity_id).where(jobs.c.tenant_id==current['tenant_id'],jobs.c.done.is_(False))
        if lower is not None:query=query.where(jobs.c.kind>lower)
        if upper is not None:query=query.where(jobs.c.kind<upper)
        streams.append(query.order_by(jobs.c.kind,jobs.c.identity_id).limit(1).subquery())
    return connection.execute(union_all(*(select(stream.c.identity_id) for stream in streams)).limit(1)).first() is None


def ready(connection,current):
    if not _covered(connection,current):return False
    guard=connection.scalar(select(jobs.c.done).where(*_key(jobs,current,'guard',0)))
    return guard is not False


def _due(connection,current,stamp):
    return select(jobs).where(jobs.c.tenant_id==current['tenant_id'],jobs.c.kind.in_(('replay','source',*REPLAY,SESSION_KIND)),
        jobs.c.done.is_(False),jobs.c.due_at<=stamp).order_by(jobs.c.due_at,jobs.c.queued_at,jobs.c.kind,jobs.c.identity_id).limit(1)


def work_pending(connection,current):
    from app import console_read_models as rm
    from app import console_session_navigation
    if not current['baseline_complete']:return False
    if len(_replays(connection,current))!=len(REPLAY):return True
    if connection.execute(_due(connection,current,rm.now())).first():return True
    if console_session_navigation.guard_pending(connection,current) and not console_session_navigation.pending(connection,current):return True
    guard=connection.scalar(select(jobs.c.done).where(*_key(jobs,current,'guard',0)))
    return guard is False and _covered(connection,current)


def diagnostics(connection,current):
    """Bounded administrative sample; never COUNT or enumerate all jobs."""
    sample=list(connection.execute(select(jobs).where(jobs.c.tenant_id==current['tenant_id'],jobs.c.done.is_(False))
        .order_by(jobs.c.due_at,jobs.c.queued_at,jobs.c.kind,jobs.c.identity_id).limit(21)).mappings())
    return dict(ready=ready(connection,current),pending_count_lower_bound=len(sample),more=len(sample)>20,
        items=[dict(row) for row in sample[:20]])


def _source_page(connection,current,job,limit):
    visible=_source_visibility(connection,{job['identity_id']}).get(job['identity_id'],False)
    phase=job['phase'];cursor=job['cursor_id']
    if visible!=job['visible']:phase=0;cursor=0
    if not 0<=phase<=len(SCOPED):raise ValueError('Invalid evidence visibility phase')
    if phase==len(SCOPED):return 1,dict(done=True,visible=visible)
    page=list(connection.scalars(select(rows.c.origin_id).where(rows.c.tenant_id==current['tenant_id'],
        rows.c.source_id==job['identity_id'],rows.c.category==SCOPED[phase],rows.c.origin_id>cursor)
        .order_by(rows.c.origin_id).limit(limit)))
    if page:connection.execute(update(rows).where(rows.c.tenant_id==current['tenant_id'],
        rows.c.category==SCOPED[phase],rows.c.origin_id.in_(page)).values(visible=visible))
    finished=len(page)<limit
    phase+=int(finished)
    return max(1,len(page)),dict(cursor_id=0 if finished else page[-1],phase=phase,
        visible=visible,done=phase==len(SCOPED))


def advance(connection,current,limit):
    from app import console_read_models as rm
    if type(limit) is not int or not 1<=limit<=1000:raise ValueError('Invalid evidence Root budget')
    _owner(connection,current)
    stamp=rm.now()
    present=_replays(connection,current)
    if len(present)!=len(REPLAY):
        for identity in range(len(REPLAY)):_enqueue(connection,current,'replay',identity,stamp)
        return 1
    return _advance_job(connection,current,limit,stamp)


def _cursor(current,category,row):
    at=facts.timestamp(row['observed_at'])
    packet=[VERSION,current['tenant_id'],current['generation'],category,at.isoformat() if at else None,row['origin_id']]
    return base64.urlsafe_b64encode(json.dumps(packet,separators=(',',':')).encode()).decode().rstrip('=')


def _position(current,category,value):
    try:
        if type(value) is not str or not 1<=len(value)<=2048:raise ValueError()
        packet=json.loads(base64.b64decode(value+'='*(-len(value)%4),altchars=b'-_',validate=True))
        if (type(packet) is not list or len(packet)!=6 or type(packet[0]) is not int
                or packet[:4]!=[VERSION,current['tenant_id'],current['generation'],category]
                or type(packet[5]) is not int or not 0<packet[5]<2**63
                or packet[4] is not None and (type(packet[4]) is not str or len(packet[4])>40)):
            raise ValueError()
        stamp=facts.timestamp(packet[4])
        if packet[4] is not None and stamp is None:raise ValueError()
        return stamp,packet[5]
    except (ValueError,TypeError,KeyError,UnicodeError,RecursionError):
        raise ValueError('Invalid evidence page cursor') from None


def require_ready(connection,current):
    """Fixed header/checkpoint seeks, shared by page and text readers."""
    from app import console_read_models as rm
    rm.generation_context.require_active()
    _owner(connection,current)
    activation=rm.scopes.activation
    cohort=connection.scalar(select(activation.c.kind).where(activation.c.tenant_id==current['tenant_id']))
    if (not current['baseline_complete'] or not facts.ready(connection,current['tenant_id'])
            or not rm.membership.ready(connection,current['tenant_id']) or not ready(connection,current)
            or cohort not in (None,'ALL')):
        raise rm.ProjectionUnavailable('Navegação de evidências ainda sem cobertura global completa.')


def select_page(connection,current,category,*,limit=100,cursor=None,at=None):
    """Indexed visibility BEFORE LIMIT, two NULL streams; never enroll work.

    The public reader additionally requires its independent comparison gate.
    """
    from app import console_read_models as rm
    if category not in (*SCOPED,'failures_24h') or type(limit) is not int or not 1<=limit<=500:
        raise ValueError('Invalid evidence page')
    require_ready(connection,current)
    position=_position(current,category,cursor) if cursor is not None else None
    stamp=facts.timestamp(at) if at is not None else rm.now()
    conditions=[rows.c.tenant_id==current['tenant_id'],rows.c.category==category,rows.c.visible.is_(True)]
    if category=='stalled_transfers':conditions.append(rows.c.observed_at<stamp-timedelta(minutes=10))
    elif category=='failures_24h':conditions.append(rows.c.observed_at>=stamp-timedelta(hours=24))
    page=[]
    if position is None or position[0] is not None:
        after=tuple_(rows.c.observed_at,rows.c.origin_id)<tuple_(*position) if position else True
        page=list(connection.execute(select(rows).where(*conditions,rows.c.observed_at.is_not(None),after)
            .order_by(rows.c.observed_at.desc(),rows.c.origin_id.desc()).limit(limit+1)).mappings())
    if len(page)<limit+1 and category in (*TASKS,'multipart_checkpoints'):
        after=rows.c.origin_id<position[1] if position and position[0] is None else True
        page.extend(connection.execute(select(rows).where(*conditions,rows.c.observed_at.is_(None),after)
            .order_by(rows.c.origin_id.desc()).limit(limit+1-len(page))).mappings())
    more=len(page)>limit
    page=page[:limit]
    return dict(items=page,next_cursor=_cursor(current,category,page[-1]) if more else None,truncated=more)


def _advance_job(connection,current,limit,stamp):
    from app import console_read_models as rm
    from app import console_session_navigation
    job=connection.execute(_due(connection,current,stamp)).mappings().first()
    if job is None:
        finished=console_session_navigation.finish_guard(connection,current)
        if _covered(connection,current):
            connection.execute(update(jobs).where(*_key(jobs,current,'guard',0)).values(done=True,error_code=None))
            return 1
        return int(finished)
    condition=_key(jobs,current,job['kind'],job['identity_id'])
    try:
        with connection.begin_nested():
            if job['kind']=='source':used,values=_source_page(connection,current,job,limit)
            elif job['kind'] in (*REPLAY,SESSION_KIND):
                kind=job['kind'];identity=job['identity_id']
                raw=connection.scalar(select(func.substr(rm.ledger.c.payload_json,1,MAX_PACKET+1)).where(
                    rm.ledger.c.tenant_id==current['tenant_id'],rm.ledger.c.entity_type==kind,
                    rm.ledger.c.entity_id==identity))
                _sync(connection,current,{(kind,identity):_decode(raw) if raw is not None else None})
                used=1;values=dict(done=True)
            else:
                if not 0<=job['identity_id']<len(REPLAY):raise ValueError('Invalid evidence replay kind')
                kind=REPLAY[job['identity_id']]
                page=list(connection.execute(select(rm.ledger.c.entity_id,func.substr(rm.ledger.c.payload_json,1,MAX_PACKET+1))
                    .where(rm.ledger.c.tenant_id==current['tenant_id'],rm.ledger.c.entity_type==kind,
                        rm.ledger.c.entity_id>job['cursor_id']).order_by(rm.ledger.c.entity_id).limit(limit)))
                _sync(connection,current,{(kind,identity):_decode(raw) for identity,raw in page})
                used=max(1,len(page));values=dict(cursor_id=page[-1][0] if page else job['cursor_id'],done=len(page)<limit)
            connection.execute(update(jobs).where(*condition).values(**values,queued_at=stamp,due_at=stamp,
                attempts=0,error_code=None))
            if _covered(connection,current):
                connection.execute(update(jobs).where(*_key(jobs,current,'guard',0)).values(done=True,error_code=None))
            console_session_navigation.finish_guard(connection,current)
            return used
    except Exception as error:
        attempts=job['attempts']+1
        connection.execute(update(jobs).where(*condition).values(attempts=attempts,error_code=type(error).__name__[:80],
            due_at=stamp+timedelta(seconds=min(300,5*2**min(attempts-1,6)))))
        return 1
