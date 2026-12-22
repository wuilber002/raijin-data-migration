"""Paid subscriptions for all supported throughput resolutions.

Source changes coalesce while the current frozen point finishes; signed parents
remain available until replaced. Exact-source reader rollout requires its own
independent comparison; generation cutover remains a separate gate.
"""
import hashlib
import json
import time
from datetime import timedelta

from sqlalchemy import BigInteger,Boolean,Column,DateTime,Float,Index,Integer,MetaData,String,Table,Text,delete,func,inspect,select,text,update

from app import console_source_series as series,console_source_series_inputs as capture
from app import console_source_completion_retention as retention,console_generation_context as context

VERSION=1
MIN_RESOLUTION,MAX_RESOLUTION=24,360
MAX_BODY=MAX_RESOLUTION*series.MAX_POINT+8192
GRACE_SECONDS=3600
LIVE=('DIRTY','CAPTURING','BUILDING','PRUNING')
TABLES_V1=(series.events,series.bins,series.measurements,series.intervals,series.jobs,capture.rows,capture.jobs)
CONTRACT_V1=hashlib.sha256(json.dumps([table.name for table in TABLES_V1]).encode()).hexdigest()
TABLES=TABLES_V1[:-1]+(capture.certificates.seals,capture.jobs)
CONTRACT=hashlib.sha256(json.dumps([table.name for table in TABLES]).encode()).hexdigest()
metadata=MetaData()
jobs=Table('console_source_series_subscriptions',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('source_id',BigInteger,primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('enabled',Boolean,nullable=False),Column('state',String(16),nullable=False),
    Column('desired_revision',BigInteger,nullable=False),Column('captured_revision',BigInteger),
    Column('generation',String(32)),Column('last_generation',String(32)),Column('resolution',Integer,nullable=False),
    Column('cleanup_cursor_json',Text,nullable=False,server_default=text("'[]'")),
    Column('last_served',BigInteger,nullable=False),Column('failures',Integer,nullable=False),
    Column('error_code',String(80)),Column('retry_at',DateTime(timezone=True)),
    Index('ix_source_series_subscription_due','tenant_id','root_generation','protocol','enabled','state','last_served','source_id'),
    Index('ix_source_series_subscription_point','tenant_id','generation','source_id'),
    Index('ix_source_series_subscription_last','tenant_id','last_generation','source_id'))
retry_index=Index('ix_source_series_subscription_retry','tenant_id','root_generation','protocol','enabled','state',
    'retry_at','last_served','source_id',_table=jobs)
parents=Table('console_source_series_parents',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('source_id',BigInteger,primary_key=True),
    Column('resolution',Integer,primary_key=True),Column('protocol',Integer,nullable=False),
    Column('root_generation',String(32),nullable=False),Column('generation',String(32),nullable=False),
    Column('input_revision',BigInteger,nullable=False),Column('sampled_at',DateTime(timezone=True),nullable=False),
    Column('computed_at',DateTime(timezone=True),nullable=False),Column('payload_json',Text,nullable=False),
    Column('checksum',String(64),nullable=False),
    Column('signature_protocol',Integer),Column('signing_generation',String(32)),
    Column('published_version',BigInteger),Column('signature',String(64)),
    Index('ix_source_series_parent_point','tenant_id','generation','source_id','resolution'))
broadcasts=Table('console_source_series_broadcasts',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('protocol',Integer,nullable=False),
    Column('root_generation',String(32),nullable=False),Column('state',String(16),nullable=False),
    Column('target_revision',BigInteger,nullable=False),Column('pending_revision',BigInteger,nullable=False),
    Column('cursor_id',BigInteger,nullable=False),Column('ceiling_id',BigInteger,nullable=False))
service=Table('console_source_series_service',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('protocol',Integer,nullable=False),
    Column('root_generation',String(32),nullable=False),Column('turn',BigInteger,nullable=False),
    Column('aux_turn',BigInteger,nullable=False,server_default=text('0')),
    Column('reserve_turn',BigInteger,nullable=False,server_default=text('0')))
retired=Table('console_source_series_retired',metadata,
    Column('tenant_id',String(64),primary_key=True),Column('generation',String(32),primary_key=True),
    Column('protocol',Integer,nullable=False),Column('root_generation',String(32),nullable=False),
    Column('source_id',BigInteger,nullable=False),Column('table_contract',String(64),nullable=False),
    Column('table_index',Integer,nullable=False),Column('cursor_json',Text,nullable=False),
    Column('state',String(16),nullable=False),Column('not_before',DateTime(timezone=True),nullable=False),
    Column('error_code',String(80)),
    Index('ix_source_series_retired_due','tenant_id','state','not_before','generation'))


def _key(table,current):return table.c.tenant_id==current['tenant_id']


def install(connection):
    metadata.create_all(connection);retry_index.create(connection,checkfirst=True)
    columns={column['name'] for column in inspect(connection).get_columns(parents.name)}
    for name,kind in (('signature_protocol','INTEGER'),('signing_generation','VARCHAR(32)'),
            ('published_version','BIGINT'),('signature','VARCHAR(64)')):
        if name not in columns:connection.execute(text(f'ALTER TABLE {parents.name} ADD COLUMN {name} {kind}'))


def _row(connection,current,source):
    return connection.execute(select(*_job_columns()).where(_key(jobs,current),jobs.c.source_id==source)).mappings().first()


def _job_columns():
    return [func.substr(column,1,retention.MAX_CURSOR+1).label(column.name)
        if column.name=='cleanup_cursor_json' else column for column in jobs.c]


def _valid(row,current):
    from app import console_read_models as rm
    return bool(row and row['protocol']==VERSION and row['root_generation']==current['generation']
        and type(row['enabled']) is bool and row['state'] in (*LIVE,'CURRENT','BLOCKED','DISABLED')
        and all(type(row[name]) is int and 0<=row[name]<2**63 for name in ('desired_revision','last_served','failures'))
        and type(row['source_id']) is int and 0<row['source_id']<2**63
        and type(row['resolution']) is int and MIN_RESOLUTION<=row['resolution']<=MAX_RESOLUTION
        and isinstance(row['cleanup_cursor_json'],str) and len(row['cleanup_cursor_json'])<=retention.MAX_CURSOR
        and (row['captured_revision'] is None or type(row['captured_revision']) is int
            and 0<=row['captured_revision']<=row['desired_revision'])
        and all(row[name] is None or rm.completion_texts._hex(row[name]) for name in ('generation','last_generation')))


def _save(connection,current,row,**values):
    values.setdefault('failures',0);values.setdefault('error_code',None)
    values.setdefault('retry_at',None)
    connection.execute(update(jobs).where(_key(jobs,current),jobs.c.source_id==row['source_id'],jobs.c.protocol==VERSION)
        .values(last_served=current['version']+1,**values))


def configure(engine,source,*,enable=True):
    from app import console_read_models as rm,console_generation_admin as admin
    if type(source) is not int or not 0<source<2**63 or type(enable) is not bool:raise ValueError('Exact source and boolean required')
    with admin.admitted(engine),rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):raise rm.ProjectionUnavailable('Aguarde o checkpoint Root.')
        rm.generation_rebuild.require_idle(connection)
        current=rm.state(connection)
        if current['state']!='SHADOW' or not current['baseline_complete'] or not current['capture_enabled']:
            raise rm.ProjectionUnavailable('Série aguarda baseline ativo.')
        if not rm.scopes.source_allowed(connection,source):raise ValueError('Source outside capture cohort')
        if connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id==current['tenant_id'],
                rm.ledger.c.entity_type=='sources',rm.ledger.c.entity_id==source)) is None:raise ValueError('Applied source missing')
        row=_row(connection,current,source)
        if row and not _valid(row,current):raise rm.ProjectionUnavailable('Inscrição futura/incompatível preservada.')
        values=dict(enabled=enable,desired_revision=current['version']+1,retry_at=None,error_code=None,failures=0)
        if not enable:
            if row and row['generation']:
                point=capture._get(connection,current,row['generation'])
                if point['source_id']!=source:raise rm.ProjectionUnavailable('Captura de outra source preservada.')
                if point['state'] in {'CAPTURING','CERTIFYING'}:capture.abort(connection,current,row['generation'],ValueError())
                _retire(connection,current,row['generation'],source)
            values.update(state='DISABLED',generation=None)
        elif not row or row['state'] in {'CURRENT','DISABLED','BLOCKED'}:
            if row and row['generation']:
                point=capture._get(connection,current,row['generation'])
                if point['source_id']!=source:raise rm.ProjectionUnavailable('Captura de outra source preservada.')
                if point['state'] in {'CAPTURING','CERTIFYING'}:capture.abort(connection,current,row['generation'],ValueError())
                _retire(connection,current,row['generation'],source)
            values.update(state='DIRTY',generation=None)
        if row:_save(connection,current,row,**values)
        else:connection.execute(jobs.insert().values(tenant_id=current['tenant_id'],source_id=source,protocol=VERSION,
            root_generation=current['generation'],resolution=MIN_RESOLUTION,last_served=0,**values))
        return status(connection,current,source)


def status(connection,current,source):
    from app import console_read_models as rm
    readers=rm.route_enabled(connection,'source-throughput',source,fallback_global=False)
    row=_row(connection,current,source)
    if row is None:return dict(source_id=source,state='NOT_CONFIGURED',readers_enabled=readers)
    if not _valid(row,current):return dict(source_id=source,state='INCOMPATIBLE',readers_enabled=readers)
    broad=connection.execute(select(broadcasts).where(_key(broadcasts,current))).mappings().first()
    pending=bool(broad and (broad['protocol']!=VERSION or broad['root_generation']!=current['generation'] or broad['state']!='IDLE'))
    return dict(row,readers_enabled=readers,global_invalidation_pending=pending,
        resolutions=dict(first=MIN_RESOLUTION,last=MAX_RESOLUTION))


def diagnostics(connection,current):
    """Bounded administrative metadata, never historical bodies or totals."""
    from app import console_read_models as rm
    page=list(connection.execute(select(*_job_columns()).where(_key(jobs,current)).order_by(jobs.c.source_id).limit(21)).mappings())
    fields=('source_id','enabled','state','resolution','generation','last_generation','desired_revision',
        'captured_revision','last_served','failures','retry_at','error_code')
    flags=dict(connection.execute(select(rm.routes.c.scope_id,rm.routes.c.enabled).where(
        rm.routes.c.tenant_id==rm.route_owner(current),rm.routes.c.route=='source-throughput',
        rm.routes.c.scope_id.in_([row['source_id'] for row in page[:20]]))).all()) if page else {}
    items=[{**{name:row[name] for name in fields},'state':row['state'] if _valid(row,current) else 'INCOMPATIBLE',
        'readers_enabled':bool(flags.get(row['source_id']))} for row in page[:20]]
    old=list(connection.execute(select(retired.c.generation,retired.c.source_id,retired.c.state,retired.c.table_index,
        retired.c.not_before,retired.c.error_code).where(_key(retired,current)).order_by(retired.c.generation).limit(21)).mappings())
    return dict(protocol=VERSION,readers_enabled=any(flags.values()),readers_scope='DISPLAYED_SOURCES_ONLY',
        resolutions=dict(first=MIN_RESOLUTION,last=MAX_RESOLUTION),
        subscriptions=dict(items=items,more=len(page)>20),retired=dict(items=[dict(row) for row in old[:20]],more=len(old)>20))


def notify(connection,current,changes,previous):
    from app import console_read_models as rm,console_completion_inputs as inputs
    # No subscriptions means no ledger/body reads or bootstrap side effects.
    if connection.execute(select(jobs.c.source_id).where(_key(jobs,current),jobs.c.enabled.is_(True)).limit(1)).first() is None:return
    owners=set();broad=False
    for (kind,identity),after in changes.items():
        if kind not in (*capture.KINDS,'sources','runtime_settings'):continue
        try:
            raw=previous.get((kind,identity))
            if raw is not None and (not isinstance(raw,str) or len(raw)>capture.contexts._ledger_bound(kind)):
                raise ValueError('Previous series input exceeds bound')
            before=json.loads(raw) if raw is not None else None
            values=[inputs.packet(kind,packet) if packet is not None else None for packet in (before,after)]
            if kind=='sources':
                if all(value is not None for value in values) and values[0]['completion_estimate_json']==values[1]['completion_estimate_json']:continue
                owners.add(identity)
            elif kind=='runtime_settings':
                if all(value is not None for value in values) and values[0]['max_throughput_mbps']==values[1]['max_throughput_mbps']:continue
                broad=True
            elif values[0]!=values[1]:owners.update(value['source_id'] for value in values if value is not None)
        except (ValueError,TypeError,KeyError,OverflowError,RecursionError):broad=True
    revision=current['version']+1
    if broad or len(owners)>1000:_broadcast(connection,current,revision)
    elif owners:_dirty(connection,current,owners,revision)


def _dirty(connection,current,owners,revision):
    key=(_key(jobs,current),jobs.c.protocol==VERSION,jobs.c.root_generation==current['generation'],
        jobs.c.enabled.is_(True),jobs.c.source_id.in_(owners))
    connection.execute(update(jobs).where(*key,jobs.c.desired_revision<revision).values(desired_revision=revision))
    connection.execute(update(jobs).where(*key,jobs.c.state=='CURRENT').values(state='DIRTY',retry_at=None))


def _broadcast(connection,current,revision):
    row=connection.execute(select(broadcasts).where(_key(broadcasts,current))).mappings().first()
    if row and (row['protocol']!=VERSION or row['root_generation']!=current['generation']):return
    if row is None or row['state']=='IDLE':
        ceiling=connection.scalar(select(jobs.c.source_id).where(_key(jobs,current)).order_by(jobs.c.source_id.desc()).limit(1)) or 0
        from app import console_read_models as rm
        rm._upsert(connection,broadcasts,dict(tenant_id=current['tenant_id'],protocol=VERSION,root_generation=current['generation'],
            state='WORKING',target_revision=revision,pending_revision=revision,cursor_id=0,ceiling_id=ceiling),('tenant_id',),
            ('state','target_revision','pending_revision','cursor_id','ceiling_id'))
    else:connection.execute(update(broadcasts).where(_key(broadcasts,current)).values(pending_revision=revision))


def _broadcast_page(connection,current,row,limit):
    if (any(type(row[name]) is not int or not 0<=row[name]<2**63
            for name in ('target_revision','pending_revision','cursor_id','ceiling_id'))
            or row['cursor_id']>row['ceiling_id'] or row['target_revision']>row['pending_revision']):
        raise ValueError('Invalid source series broadcast cursor')
    ids=list(connection.scalars(select(jobs.c.source_id).where(_key(jobs,current),jobs.c.source_id>row['cursor_id'],
        jobs.c.source_id<=row['ceiling_id']).order_by(jobs.c.source_id).limit(limit)))
    if ids:_dirty(connection,current,ids,row['target_revision'])
    values=dict(cursor_id=ids[-1] if ids else row['cursor_id'])
    if len(ids)<limit:
        if row['pending_revision']>row['target_revision']:
            values.update(target_revision=row['pending_revision'],cursor_id=0,
                ceiling_id=connection.scalar(select(jobs.c.source_id).where(_key(jobs,current)).order_by(jobs.c.source_id.desc()).limit(1)) or 0)
        else:values['state']='IDLE'
    connection.execute(update(broadcasts).where(_key(broadcasts,current)).values(**values))
    return max(1,len(ids))


def _next(connection,current):
    from app import console_read_models as rm
    if context.slot()!=1 or current['state']!='SHADOW' or not current['baseline_complete'] or not current['capture_enabled']:return None
    if connection.execute(select(jobs.c.source_id).where(_key(jobs,current),jobs.c.root_generation==current['generation'],
            jobs.c.protocol==VERSION,jobs.c.enabled.is_(True)).limit(1)).first() is None:return None
    candidates=[]
    # Each state/retry class is one index prefix. IN(states) + ORDER BY on
    # last_served (or filtering held sources after LIMIT) can scan/sort a whole
    # catalog. Successful progress clears backoff, so due retries join ordinary
    # least-recently-served fairness after one paid unit.
    for state in LIVE:
        for retry in (False,True):
            query=select(*_job_columns()).where(_key(jobs,current),jobs.c.root_generation==current['generation'],
                jobs.c.protocol==VERSION,jobs.c.enabled.is_(True),jobs.c.state==state,
                jobs.c.retry_at<=rm.now() if retry else jobs.c.retry_at.is_(None))
            row=connection.execute(query.order_by(jobs.c.retry_at,jobs.c.last_served,jobs.c.source_id).limit(1)).mappings().first()
            if row:candidates.append(row)
    return min(candidates,key=lambda row:(row['last_served'],row['source_id'])) if candidates else None


def _aux(connection,current):
    from app import console_read_models as rm
    if context.slot()!=1 or current['state']!='SHADOW' or not current['baseline_complete'] or not current['capture_enabled']:return None,None
    broad=connection.execute(select(broadcasts).where(_key(broadcasts,current),broadcasts.c.protocol==VERSION,
        broadcasts.c.root_generation==current['generation'],broadcasts.c.state=='WORKING')).mappings().first()
    old=connection.execute(select(*(func.substr(column,1,retention.MAX_CURSOR+1).label(column.name)
        if column.name=='cursor_json' else column for column in retired.c)).where(_key(retired,current),retired.c.protocol==VERSION,
        retired.c.root_generation==current['generation'],retired.c.state=='WORKING',retired.c.not_before<=rm.now())
        .order_by(retired.c.not_before,retired.c.generation).limit(1)).mappings().first()
    return broad,old


def work_pending(connection,current):
    if context.slot()!=1:return False
    from app import console_source_series_reference as reference
    return _next(connection,current) is not None or any(_aux(connection,current)) or reference.next_due(connection,current) is not None


def generation_fence(connection,job):
    """Conservative legacy diagnostic, not the admitted cutover entry point.

    Actual replacement admission uses console_source_series_validation.fence
    and its tracked scoped checks. A bare producer DONE never waives that proof.
    """
    if job['state'] not in {'COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY'}:return None
    for table in (jobs,parents,broadcasts):
        if connection.execute(select(table.c.tenant_id).where(table.c.tenant_id.in_((job['active_tenant'],job['candidate_tenant'])))
                .limit(1)).first():return 'SOURCE_SERIES_GENERATION_PENDING'
    return None


def _retire(connection,current,generation,source):
    from app import console_read_models as rm
    if connection.execute(select(retired.c.generation).where(_key(retired,current),retired.c.generation==generation)).first():return
    connection.execute(retired.insert().values(tenant_id=current['tenant_id'],generation=generation,protocol=VERSION,
        root_generation=current['generation'],source_id=source,table_contract=CONTRACT,table_index=0,cursor_json='[]',
        state='WORKING',not_before=rm.now()+timedelta(seconds=GRACE_SECONDS)))


def _retired_page(connection,current,row,limit):
    from app import console_read_models as rm
    from app import console_source_series_replay as replay
    if (row['table_contract']!=CONTRACT or type(row['table_index']) is not int or not 0<=row['table_index']<len(TABLES)
            or not isinstance(row['cursor_json'],str) or len(row['cursor_json'])>retention.MAX_CURSOR):
        raise ValueError('Unknown series retention contract')
    held=connection.execute(select(parents.c.source_id).where(_key(parents,current),parents.c.generation==row['generation']).limit(1)).first()
    job=any(connection.execute(select(jobs.c.source_id).where(_key(jobs,current),column==row['generation']).limit(1)).first()
        for column in (jobs.c.generation,jobs.c.last_generation))
    head=capture._head(connection,current)
    pinned=replay.protects(connection,current,row['generation'])
    from app import console_flight_capacity_basis
    coowned=console_flight_capacity_basis.protects(connection,current,row['generation'])
    if held or job or pinned or coowned or head and head['capturing_generation']==row['generation']:
        connection.execute(update(retired).where(_key(retired,current),retired.c.generation==row['generation'])
            .values(not_before=rm.now()+timedelta(seconds=30),error_code='REPLAY_INPUT_PINNED' if pinned else 'POINT_REFERENCED'))
        return 1
    if row['table_index']<TABLES.index(capture.certificates.seals):
        header=capture._get(connection,current,row['generation'])
        if header['source_id']!=row['source_id']:raise ValueError('Retired throughput point belongs to another source')
    else:
        header=connection.execute(select(capture.jobs.c.protocol,capture.jobs.c.root_generation,capture.jobs.c.source_id,
            capture.jobs.c.seal_version,capture.jobs.c.state).where(*capture._key(capture.jobs,current,row['generation']))).first()
        if (not header or tuple(header[:3])!=(capture.VERSION,current['generation'],row['source_id'])
                or header[3] not in (0,capture.certificates.VERSION) or header[4] not in {'SEALED','ABORTED','CERTIFYING','CAPTURING'}):
            raise ValueError('Retired throughput identity changed')
    count,cursor=retention._page(connection,current,row,TABLES[row['table_index']],limit)
    # A generation header has no trailing PK cursor. Its one row and final
    # intent disappear atomically; a following turn must not demand it again.
    trailing=[column for column in TABLES[row['table_index']].primary_key.columns if column.name not in {'tenant_id','generation'}]
    index=row['table_index']+int(not count or not trailing)
    key=(_key(retired,current),retired.c.generation==row['generation'])
    if index==len(TABLES):connection.execute(delete(retired).where(*key))
    else:connection.execute(update(retired).where(*key).values(table_index=index,cursor_json=rm.dumps(cursor),error_code=None))
    return max(1,count)


def _advance(connection,current,row,limit):
    from app import console_read_models as rm
    if row['state']=='DIRTY':
        from app import console_source_series_generation as comparison
        if connection.scalar(select(comparison.hold_expression(current,row['source_id']))):
            # Rotate one exact source in a paid unit; never scan past an
            # arbitrary number of held jobs to find a healthy source.
            _save(connection,current,row,failures=row['failures'],error_code=row['error_code'])
            connection.info['console_source_series_yield']=connection.get_transaction()
            return 1
        if row['generation'] is not None:raise ValueError('Dirty source retains an unfinished point')
        head=capture._head(connection,current)
        if head and head['protocol']==capture.VERSION and head['capturing_generation']:
            _save(connection,current,row,retry_at=rm.now()+timedelta(seconds=1))
            return 1  # Another source owns the bounded capture, not a failure.
        point=capture.begin(connection,current,row['source_id'])
        _save(connection,current,row,state='CAPTURING',generation=point['generation'],resolution=MIN_RESOLUTION,
            captured_revision=row['desired_revision'],retry_at=None)
        return 1
    point=capture._get(connection,current,row['generation'])
    if point['source_id']!=row['source_id']:raise ValueError('Series capture belongs to another source')
    if point['state']=='ABORTED':raise ValueError('Throughput capture aborted')
    if row['state']=='CAPTURING':
        if point['state']=='SEALED':_save(connection,current,row,state='BUILDING');return 1
        used=capture.advance(connection,current,row['generation'],limit=limit)
        _save(connection,current,row);return used
    if row['state']=='PRUNING':
        # Only temporary worker-sweep events, never published bins or shared
        # canonical intervals. Bound disk use while materializing 337 variants.
        keys,cursor=retention._cursor(row['cleanup_cursor_json'],series.events)
        query=select(*keys,series.events.c.protocol).where(*series._key(series.events,current,row['generation'],row['resolution']))
        from sqlalchemy import tuple_
        if cursor:query=query.where(tuple_(*keys)>tuple_(*cursor))
        page=list(connection.execute(query.order_by(*keys).limit(limit)))
        if any(item[-1]!=series.VERSION for item in page):raise ValueError('Future series sweep events preserved')
        if page:
            connection.execute(delete(series.events).where(*series._key(series.events,current,row['generation'],row['resolution']),
                tuple_(*keys).in_([tuple(item[:-1]) for item in page])))
            _save(connection,current,row,cleanup_cursor_json=rm.dumps(list(page[-1][:-1])))
        else:_finished_resolution(connection,current,row)
        return max(1,len(page))
    existing=connection.execute(select(series.jobs.c.protocol).where(*series._key(series.jobs,current,row['generation'],row['resolution']))).first()
    if not existing:
        series.begin(connection,current,row['generation'],resolution=row['resolution'],input_kind='throughput',
            base_resolution=MIN_RESOLUTION if row['resolution']>MIN_RESOLUTION else None)
        _save(connection,current,row);return 1
    result=series._get(connection,current,row['generation'],row['resolution'])
    if result['phase']!='DONE':
        used=series.advance(connection,current,row['generation'],resolution=row['resolution'],limit=limit)
        _save(connection,current,row);return used
    raw=rm.dumps(series.result(connection,current,row['generation'],resolution=row['resolution']))
    if len(raw)>MAX_BODY:raise ValueError('Series publication exceeds byte admission')
    values=dict(tenant_id=current['tenant_id'],source_id=row['source_id'],resolution=row['resolution'],protocol=VERSION,
        root_generation=current['generation'],generation=row['generation'],input_revision=row['captured_revision'],
        sampled_at=point['sampled_at'],computed_at=rm.now(),payload_json=raw,checksum=hashlib.sha256(raw.encode('ascii')).hexdigest())
    from app import console_source_series_publication as publication
    values=publication.bind(connection,current,values)
    previous=connection.execute(select(parents.c.protocol,parents.c.root_generation,parents.c.signature_protocol).where(_key(parents,current),
        parents.c.source_id==row['source_id'],parents.c.resolution==row['resolution'])).first()
    if previous and (tuple(previous[:2])!=(VERSION,current['generation']) or previous[2] not in (None,publication.VERSION)):
        raise ValueError('Future series parent preserved')
    rm._upsert(connection,parents,values,('tenant_id','source_id','resolution'),tuple(name for name in values if name not in ('tenant_id','source_id','resolution')))
    _save(connection,current,row,state='PRUNING',cleanup_cursor_json='[]',retry_at=None)
    return 1


def _finished_resolution(connection,current,row):
    if row['resolution']==MAX_RESOLUTION:
        from app import console_read_models as rm
        connection.info['console_source_series_yield']=connection.get_transaction()
        if row['last_generation'] and row['last_generation']!=row['generation']:_retire(connection,current,row['last_generation'],row['source_id'])
        _save(connection,current,row,last_generation=row['generation'],generation=None,failures=0,error_code=None,
            state='CURRENT' if row['desired_revision']==row['captured_revision'] else 'DIRTY',retry_at=None)
        rm._notify_publication(connection,'ui/source-throughput',row['source_id'],current['version']+1)
    else:_save(connection,current,row,state='BUILDING',resolution=row['resolution']+1,cleanup_cursor_json='[]',retry_at=None)


def _advance_one(connection,current,*,limit=100):
    from app import console_read_models as rm
    from app import console_source_series_reference as reference
    capture.frames._check(connection,current,limit)
    if context.slot()!=1:return 0
    broad,old=_aux(connection,current);row=_next(connection,current)
    original=reference.next_due(connection,current)
    if not any((broad,old,row,original)):return 0
    selected='job'
    try:
        with connection.begin_nested():
            turn=_turn(connection,current,'aux_turn')
            if original and (turn%4==3 or not any((broad,old,row))):selected='reference'
            elif broad and (turn%3==0 or not row and not old):selected='broadcast'
            elif old and (turn%3==1 or not row):selected='retired'
            elif row:selected='job'
            else:selected='broadcast'
            # This outer savepoint owns ONE page. A nested burst that reaches
            # the deadline would have all its otherwise successful pages
            # erased by our final guard and could starve forever at INIT.
            if selected=='reference':used=reference._advance_one(connection,current,limit=limit)
            elif selected=='broadcast':used=_broadcast_page(connection,current,broad,limit)
            elif selected=='retired':used=_retired_page(connection,current,old,limit)
            elif row:
                if not _valid(row,current):raise ValueError('Unknown series subscription')
                used=_advance(connection,current,row,limit)
            else:return 0
            capture.frames._check(connection,current,limit)
            return used
    except (ValueError,TypeError,KeyError,OverflowError,RecursionError,rm.ProjectionUnavailable) as error:
        budget=connection.info.get('console_projection_budget')
        if (isinstance(error,rm.ProjectionUnavailable) and budget and budget[0] is connection.get_transaction()
                and time.monotonic()>=budget[1]):return 0  # This page rolled back; earlier paid pages remain valid.
        if selected=='broadcast':
            connection.execute(update(broadcasts).where(_key(broadcasts,current)).values(state='BLOCKED'))
        elif selected=='retired':
            connection.execute(update(retired).where(_key(retired,current),retired.c.generation==old['generation'])
                .values(state='BLOCKED',error_code=type(error).__name__))
        elif row and _valid(row,current):
            failures=row['failures']+1
            if failures>=3 and row['generation']:
                try:
                    point=capture._get(connection,current,row['generation'])
                    if point['state'] in {'CAPTURING','CERTIFYING'} and point['source_id']==row['source_id']:
                        capture.abort(connection,current,row['generation'],error)
                except (ValueError,TypeError,KeyError,rm.ProjectionUnavailable):pass  # Preserve unknown capture protocols.
            _save(connection,current,row,failures=failures,state='BLOCKED' if failures>=3 else row['state'],
                retry_at=rm.now()+timedelta(seconds=30),error_code=type(error).__name__)
        return 1


def advance(connection,current,*,limit=100):
    """Spend the allocated entity budget, not one cheap phase per Root tick."""
    from app import console_read_models as rm
    try:capture.frames._check(connection,current,limit)
    except rm.ProjectionUnavailable:
        budget=connection.info.get('console_projection_budget')
        if budget and budget[0] is connection.get_transaction() and time.monotonic()>=budget[1]:return 0
        raise
    connection.info.pop('console_source_series_yield',None)
    used=0
    while used<limit:
        budget=connection.info.get('console_projection_budget')
        if budget and budget[0] is connection.get_transaction() and time.monotonic()>=budget[1]:break
        try:count=_advance_one(connection,current,limit=limit-used)
        except rm.ProjectionUnavailable:
            budget=connection.info.get('console_projection_budget')
            if budget and budget[0] is connection.get_transaction() and time.monotonic()>=budget[1]:break
            raise
        if not count:break
        used+=count
        if connection.info.get('console_source_series_yield') is connection.get_transaction():break
    return used


def _turn(connection,current,field):
    from app import console_read_models as rm
    if field not in {'turn','aux_turn','reserve_turn'}:raise ValueError('Unknown source service field')
    row=connection.execute(select(service).where(_key(service,current))).mappings().first()
    if row and (row['protocol']!=VERSION or row['root_generation']!=current['generation']):
        raise rm.ProjectionUnavailable('Source series service protocol preserved.')
    turn=row[field] if row else 0
    if type(turn) is not int or not 0<=turn<2**63-1:raise ValueError('Invalid source series service cursor')
    values=dict(tenant_id=current['tenant_id'],protocol=VERSION,root_generation=current['generation'],turn=0,aux_turn=0,reserve_turn=0)
    values[field]=turn+1
    rm._upsert(connection,service,values,('tenant_id',),(field,))
    return turn


def reserve_source_turn(connection,current):
    """One in three shared /8 slots, coprime to older power-of-two families.

    Alternating /8 slots would always steal the archive's /16 slot. A modulo-3
    cursor leaves every older family two of each three opportunities instead.
    This counter is paid only for an explicitly enrolled, due throughput job.
    """
    row=connection.execute(select(service.c.protocol,service.c.root_generation).where(_key(service,current))).first()
    if row and tuple(row)!=(VERSION,current['generation']):return False
    return _turn(connection,current,'reserve_turn')%3==0


def migrate_retirement_v1(connection):
    """Insert the seal before the unique header, never reinterpret a cursor."""
    from sqlalchemy import case
    context.require_active()
    connection.execute(update(retired).where(retired.c.protocol==VERSION,retired.c.table_contract==CONTRACT_V1,
        retired.c.state.in_(('WORKING','BLOCKED')),retired.c.table_index>=0,retired.c.table_index<len(TABLES_V1),
        (retired.c.table_index<len(TABLES_V1)-1)|(retired.c.cursor_json=='[]'))
        .values(table_contract=CONTRACT,table_index=case((retired.c.table_index==len(TABLES_V1)-1,
            retired.c.table_index+1),else_=retired.c.table_index)))


def shared_source_turn(connection,current,limit):
    """Separate durable counter: a reserved Root slot always has even parity."""
    from app import console_read_models as rm
    connection.info['console_source_work_family']=(connection.get_transaction(),'completion')
    other=rm.source_completion_driver.work_pending(connection,current)
    own=work_pending(connection,current)
    if not own:return rm.source_completion_driver.advance(connection,current,limit=limit)
    if not other:
        connection.info['console_source_work_family']=(connection.get_transaction(),'throughput')
        return advance(connection,current,limit=limit)
    row=connection.execute(select(service).where(_key(service,current))).mappings().first()
    if row and (row['protocol']!=VERSION or row['root_generation']!=current['generation']):
        return rm.source_completion_driver.advance(connection,current,limit=limit)
    turn=_turn(connection,current,'turn')
    if turn%2==0:
        connection.info['console_source_work_family']=(connection.get_transaction(),'throughput')
        return advance(connection,current,limit=limit)
    return rm.source_completion_driver.advance(connection,current,limit=limit)
