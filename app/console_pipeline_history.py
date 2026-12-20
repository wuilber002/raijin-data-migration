"""Run-owned history points, paid by the existing single Root writer.

The small wave edge index supplies exact min/max seeks and compensable counts
over published wave inputs. Dirty guards cover old and desired owners. During
continuous multi-wave traffic, already complete parents may advance from those
inputs while remaining explicitly STALE, never mixing applied counts with
older extrema or claiming freshness before pending wave inputs commit.
"""
import json
import base64
import hashlib

from sqlalchemy import BigInteger, Boolean, Column, DateTime, Index, MetaData, String, Table, delete, func, select, update
from fastapi import HTTPException

from app import console_read_facts as facts, console_pipeline_statistics as statistics

metadata = MetaData()
edges = Table('console_pipeline_wave_edges', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('applied_run_id', BigInteger), Column('desired_run_id', BigInteger),
    Column('pending', Boolean, nullable=False),
    Column('completed', Boolean, nullable=False),
    Column('started_at', DateTime(timezone=True)), Column('last_transfer_at', DateTime(timezone=True)),
)
for field in ('started_at', 'last_transfer_at'):
    Index('ix_pipeline_edges_'+field, edges.c.tenant_id, edges.c.applied_run_id, edges.c[field],
        postgresql_where=edges.c[field].is_not(None), sqlite_where=edges.c[field].is_not(None))

FAMILY = 'pipeline-history'
RUN_FAMILY = 'pipeline-run'
SCOPE = 'ui/'+RUN_FAMILY
VERSION = 1
MAX_POINT = 2048
RUN_METADATA = ('source_id','status','planner_version','restore_validation_wave_id','created_at','completed_at',
    'target_max_bytes','target_transfer_seconds','max_objects','restore_safety_seconds',
    'restore_days','restore_tier','transfer_strategy','scheduled_restores','historical_samples')


def _revision(values):
    from fastapi.encoders import jsonable_encoder
    from app import console_read_models as rm
    return hashlib.sha256(rm.dumps(jsonable_encoder(values)).encode()).hexdigest()


def _matches_run(point, run):
    return point['metadata_revision'] == _revision({name:getattr(run,name) for name in RUN_METADATA})


class InputsPending(Exception):
    pass


def _key(table, tenant, identity):
    return table.c.tenant_id == tenant, table.c.wave_id == identity


def _dirty_runs(row):
    return {row[name] for name in ('applied_run_id','desired_run_id') if row[name] is not None} if row and row['pending'] else set()


def _replace_dirty(connection, current, before, after):
    from app import console_read_models as rm
    for identity in before ^ after:
        dimension = f'pipeline-dirty:{identity}'
        key = dict(tenant_id=current['tenant_id'], scope_type='global', scope_id=0, dimension=dimension)
        predicate = tuple(rm.cells.c[name] == value for name,value in key.items())
        raw = connection.scalar(select(func.substr(rm.cells.c.metrics_json,1,MAX_POINT+1)).where(*predicate))
        try:
            value = json.loads(raw) if raw is not None else {}
            if (type(value) is not dict or not set(value) <= {'objects'}
                    or raw is not None and (len(raw)>MAX_POINT or type(value.get('objects')) is not int or value['objects']<1)):
                raise ValueError()
            count = value.get('objects',0)+(1 if identity in after else -1)
            if not 0 <= count < 2**63:
                raise ValueError()
        except (TypeError,ValueError,RecursionError):
            raise rm.ProjectionUnavailable('Guarda de histórico de pipelines incompatível.') from None
        if count:
            rm._upsert(connection,rm.cells,{**key,'metrics_json':rm.dumps(dict(objects=count))},tuple(key),('metrics_json',))
        else:
            connection.execute(delete(rm.cells).where(*predicate))


def _published_counts(connection,current,identity):
    from app import console_read_models as rm
    raw=connection.scalar(select(func.substr(rm.cells.c.metrics_json,1,MAX_POINT+1)).where(
        rm.cells.c.tenant_id==current['tenant_id'],rm.cells.c.scope_type=='global',rm.cells.c.scope_id==0,
        rm.cells.c.dimension==f'pipeline-published:{identity}'))
    try:
        value=json.loads(raw) if raw is not None else {}
        if (type(value) is not dict or not set(value)<={'objects','completed_waves'}
                or any(type(item) is not int or not 0<=item<2**63 for item in value.values())
                or raw is not None and (len(raw)>MAX_POINT or not value.get('objects'))
                or value.get('completed_waves',0)>value.get('objects',0)):raise ValueError()
    except (ValueError,TypeError,RecursionError):
        raise rm.ProjectionUnavailable('Contagens publicadas de pipeline incompatíveis.') from None
    return dict(waves=value.get('objects',0),completed_waves=value.get('completed_waves',0))


def _replace_published_counts(connection,current,old,new):
    from app import console_read_models as rm
    identities={row['applied_run_id'] for row in (old,new) if row and row['applied_run_id'] is not None}
    for identity in identities:
        value=_published_counts(connection,current,identity)
        for sign,row in ((-1,old),(1,new)):
            if row and row['applied_run_id']==identity:
                value['waves']+=sign;value['completed_waves']+=sign*int(row['completed'])
        if not 0<=value['completed_waves']<=value['waves']<2**63:
            raise rm.ProjectionUnavailable('Invariante de pertencimento publicado de pipeline violada.')
        key=dict(tenant_id=current['tenant_id'],scope_type='global',scope_id=0,dimension=f'pipeline-published:{identity}')
        if value['waves']:
            rm._upsert(connection,rm.cells,dict(**key,metrics_json=rm.dumps(dict(objects=value['waves'],completed_waves=value['completed_waves']))),
                tuple(key),('metrics_json',))
        else:connection.execute(delete(rm.cells).where(*(rm.cells.c[name]==item for name,item in key.items())))


def queue_runs(connection,current,identities,version):
    from app import console_read_models as rm
    identities = sorted(set(identities))
    if not identities:return
    stamp=rm.now()
    rm._upsert(connection,facts.panel_jobs,[dict(tenant_id=current['tenant_id'],family=RUN_FAMILY,
        scope_id=identity,queued_at=stamp,due_at=stamp,attempts=0,requested_version=version)
        for identity in identities],('tenant_id','family','scope_id'),('requested_version',),newer_version_only=True)
    # New input is NOT readiness. Waking the oldest parent on every object
    # batch would let it repeatedly overtake the wave jobs it is waiting for.


def dirty_waves(connection,current,identities,version):
    """One bounded metadata page; never enumerate any run's waves/objects."""
    from app import console_read_models as rm
    identities=sorted(set(identities))
    if not identities:return
    if len(identities)>1000:raise ValueError('Pipeline dirty page exceeds the Root budget')
    previous={row['wave_id']:dict(row) for row in connection.execute(select(edges).where(
        edges.c.tenant_id==current['tenant_id'],edges.c.wave_id.in_(identities))).mappings()}
    packets=dict(connection.execute(select(rm.ledger.c.entity_id,func.substr(rm.ledger.c.payload_json,1,16385)).where(
        rm.ledger.c.tenant_id==current['tenant_id'],rm.ledger.c.entity_type=='waves',rm.ledger.c.entity_id.in_(identities))).all())
    runs=set()
    for identity in identities:
        packet=json.loads(packets[identity]) if identity in packets else None
        desired=packet.get('pipeline_run_id') if packet else None
        if desired is not None and (type(desired) is not int or not 0<desired<2**63):
            desired=None  # Invalid captured metadata is fenced by statistics' source guard.
        old=previous.get(identity)
        if not old and desired is None:continue
        row=dict(old or dict(tenant_id=current['tenant_id'],wave_id=identity,applied_run_id=None,
            started_at=None,last_transfer_at=None,completed=False),desired_run_id=desired,pending=True)
        _replace_dirty(connection,current,_dirty_runs(old),_dirty_runs(row))
        rm._upsert(connection,edges,row,('tenant_id','wave_id'),('desired_run_id','pending'))
        runs.update(_dirty_runs(old)|_dirty_runs(row))
    queue_runs(connection,current,runs,version)


def build_run(view, identity, *, allow_stale=False):
    from app import main, console_read_models as rm, console_source_report_pages as pages
    pages._check(view)
    # Fixed-width domain metadata also changes the visible DTO. Bind it to
    # the point so a parameter/status-only edit publishes a directed hint;
    # unchanged numeric counters must not suppress that publication.
    table=main.DynamicPipelineRun.__table__
    run=view.connection.execute(select(*(table.c[name] for name in RUN_METADATA)).where(table.c.id==identity)).mappings().first()
    if run is None:return None
    if not rm.scopes.source_allowed(view.connection,run['source_id']):return None
    if not current_ready(view.connection,view.tenant,caught_up=False):raise InputsPending()
    raw=view.connection.scalar(select(func.substr(rm.cells.c.metrics_json,1,MAX_POINT+1)).where(
        rm.cells.c.tenant_id==view.tenant,rm.cells.c.scope_type=='global',rm.cells.c.scope_id==0,
        rm.cells.c.dimension==f'pipeline-dirty:{identity}'))
    if raw is not None:
        try:
            dirty=json.loads(raw)
            if len(raw)>MAX_POINT or type(dirty) is not dict or set(dirty)!={'objects'} or type(dirty['objects']) is not int or dirty['objects']<1:
                raise ValueError()
        except (ValueError,TypeError,RecursionError):
            raise rm.ProjectionUnavailable('Guarda de histórico de pipelines incompatível.') from None
        if not allow_stale:raise InputsPending()
    expected=statistics.counts(view,identity,require_caught_up=False)
    total=_published_counts(view.connection,rm.state(view.connection),identity)
    if not expected['waves'] and view.connection.scalar(select(main.Wave.id).where(main.Wave.pipeline_run_id==identity).limit(1)):
        raise InputsPending()
    if expected!=total:
        existing=view.connection.scalar(select(rm.snapshots.c.scope_id).where(rm.snapshots.c.tenant_id==view.tenant,
            rm.snapshots.c.scope_type==SCOPE,rm.snapshots.c.scope_id==identity,
            rm.snapshots.c.generation==rm.state(view.connection)['generation']))
        if not allow_stale or existing is None:raise InputsPending()
    values=[]
    for field,last in (('started_at',False),('last_transfer_at',True)):
        column=edges.c[field]
        value=view.connection.scalar(select(column).where(edges.c.tenant_id==view.tenant,
            edges.c.applied_run_id==identity,column.is_not(None)).order_by(column.desc() if last else column.asc()).limit(1))
        values.append(facts.timestamp(value))
    if not total['waves'] and any(values):
        raise rm.ProjectionUnavailable('Extremos de pipeline sem pertencimento correspondente.')
    revision=_revision(dict(run))
    result=dict(protocol=VERSION,pipeline_run_id=identity,source_id=run['source_id'],metadata_revision=revision,**total,
        started_at=values[0],last_transfer_at=values[1])
    pages._json(result,MAX_POINT);pages._check(view)
    return result


def current_ready(connection,tenant,*,caught_up=True):
    from app import console_read_models as rm
    names=('waves','dynamic_pipeline_runs')
    checkpoints=dict(connection.execute(select(facts.checkpoint.c.entity_type,facts.checkpoint.c.done).where(
        facts.checkpoint.c.tenant_id==tenant,facts.checkpoint.c.entity_type.in_(names))).all())
    return set(checkpoints)==set(names) and all(checkpoints.values()) and (not caught_up or not any(
        rm.capture_namespace.pending(connection,tenant,entity_type=name) for name in names))


def run_contributions(payload):
    if not payload or payload.get('pipeline_history_metadata_version')!=VERSION or type(payload.get('s')) is not int:
        return {}
    return {('global',0,f"pipeline-runs:{payload['s']}"):{'objects':1}}


def source_header(view,identity):
    from app import main,console_read_models as rm,console_source_report_pages as pages
    pages._check(view)
    if view.connection.scalar(select(main.Source.id).where(main.Source.id==identity)) is None:return None
    if not current_ready(view.connection,view.tenant,caught_up=False):raise InputsPending()
    raw=view.connection.scalar(select(func.substr(rm.cells.c.metrics_json,1,MAX_POINT+1)).where(
        rm.cells.c.tenant_id==view.tenant,rm.cells.c.scope_type=='global',rm.cells.c.scope_id==0,
        rm.cells.c.dimension==f'pipeline-runs:{identity}'))
    try:
        value=json.loads(raw) if raw is not None else {}
        if type(value) is not dict or raw is not None and (len(raw)>MAX_POINT or set(value)!={'objects'}
                or type(value['objects']) is not int or not 0<value['objects']<2**63):raise ValueError()
    except (TypeError,ValueError,RecursionError):
        raise rm.ProjectionUnavailable('Cabeçalho de histórico de pipelines incompatível.') from None
    return dict(protocol=VERSION,source_id=identity,total_runs=value.get('objects',0))


def complete_wave(view,current,identity,payload,version,stamp):
    """Commit point, index, dirty compensation and last-dirty parent together."""
    from app import console_read_models as rm
    from fastapi.encoders import jsonable_encoder
    old=view.connection.execute(select(edges).where(*_key(edges,view.tenant,identity))).mappings().first()
    if old is None:
        if payload is not None:raise rm.ProjectionUnavailable('Wave de pipeline sem guarda de publicação.')
        return
    desired=payload['pipeline_run_id'] if payload else None
    if not old['pending'] or old['desired_run_id']!=desired:
        raise rm.ProjectionUnavailable('Pertencimento da wave mudou durante a publicação de pipeline.')
    affected=_dirty_runs(old)|({old['applied_run_id']} if old['applied_run_id'] is not None else set())
    _replace_dirty(view.connection,current,_dirty_runs(old),set())
    if desired is None:
        _replace_published_counts(view.connection,current,old,None)
        view.connection.execute(delete(edges).where(*_key(edges,view.tenant,identity)))
    else:
        row=dict(tenant_id=view.tenant,wave_id=identity,applied_run_id=desired,desired_run_id=desired,pending=False,
            started_at=facts.timestamp(payload['started_at']),last_transfer_at=facts.timestamp(payload['last_transfer_at']),completed=payload['completed'])
        _replace_published_counts(view.connection,current,old,row)
        rm._upsert(view.connection,edges,row,('tenant_id','wave_id'),tuple(name for name in row if name not in ('tenant_id','wave_id')))
        affected.add(desired)
    queue_runs(view.connection,current,affected,version)
    for run in sorted(affected):
        job=view.connection.execute(select(facts.panel_jobs.c.attempts,facts.panel_jobs.c.due_at).where(
            facts.panel_jobs.c.tenant_id==view.tenant,facts.panel_jobs.c.family==RUN_FAMILY,
            facts.panel_jobs.c.scope_id==run)).first()
        if job and job[0]>0 and facts.timestamp(job[1])>facts.timestamp(stamp):continue
        try:
            with view.connection.begin_nested():
                result=build_run(view,run,allow_stale=True)
                if result is None:
                    view.connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==view.tenant,
                        rm.snapshots.c.scope_type==SCOPE,rm.snapshots.c.scope_id==run))
                else:rm._store(view.connection,current,SCOPE,run,version,jsonable_encoder(result),computed_at=stamp)
                dirty=view.connection.scalar(select(rm.cells.c.dimension).where(rm.cells.c.tenant_id==view.tenant,
                    rm.cells.c.scope_type=='global',rm.cells.c.scope_id==0,rm.cells.c.dimension==f'pipeline-dirty:{run}'))
                if dirty is None:
                    view.connection.execute(delete(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==view.tenant,
                        facts.panel_jobs.c.family==RUN_FAMILY,facts.panel_jobs.c.scope_id==run))
        except InputsPending:
            pass  # Existing coalesced parent job owns the next admitted attempt.
        except rm.ProjectionUnavailable:
            pass  # Do not discard an otherwise valid wave; parent job records its own error/backoff.


def prepare_upgrade(connection):
    from app import console_read_models as rm
    owners=select(rm.control.c.tenant_id).where(rm.control.c.id.in_((1,2)),rm.control.c.capture_enabled.is_(True))
    connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.tenant_id.in_(owners),
        facts.checkpoint.c.entity_type=='dynamic_pipeline_runs').values(cursor_id=0,done=False))
    connection.execute(update(facts.panel_bootstrap).where(facts.panel_bootstrap.c.tenant_id.in_(owners))
        # Empty histories have no run replay to dirty their source header.
        # Re-enumerate bounded source metadata as well as wave inputs.
        .values(source_cursor=0,sources_done=False,wave_cursor=0,waves_done=False))
    from app import console_generation_validation as validation
    jobs=rm.generation_rebuild.jobs
    executions=select(jobs.c.execution_id).where(jobs.c.id==1,jobs.c.state.in_(('BUILDING','VALIDATING','READY')))
    connection.execute(update(validation.control).where(validation.control.c.execution_id.in_(executions),
        validation.control.c.policy_version==1).values(policy_version=validation.POLICY_VERSION,state='SEEDING',
            seed_phase='SNAPSHOTS',cursor_scope='',cursor_id=0,ready_at=None,
            mutation_version=validation.control.c.mutation_version+1))
    connection.execute(update(jobs).where(jobs.c.id==1,jobs.c.state=='READY',jobs.c.execution_id.in_(
        select(validation.control.c.execution_id).where(validation.control.c.policy_version==validation.POLICY_VERSION,
            validation.control.c.state=='SEEDING'))).values(state='VALIDATING'))


def metadata_query(source,after='',limit=None):
    from app import main
    if limit is not None and (type(limit) is not int or not 1<=limit<=20) or type(after) is not str or len(after)>512:
        raise HTTPException(422,detail='Página de histórico inválida.')
    from sqlalchemy import tuple_
    model=main.DynamicPipelineRun
    # Equal range bounds retain source as the leading ordering key. An
    # equality removes it from PostgreSQL pathkeys, making the old date-only
    # index + incremental sort look cheap even when it filters other sources.
    # This is still exactly one source, including for generic prepared plans.
    query=select(model).where(model.source_id>=source,model.source_id<=source)
    if after:
        try:
            if limit is None:raise ValueError()
            value=json.loads(base64.urlsafe_b64decode(after+'='*(-len(after)%4)))
            if (type(value) is not list or len(value)!=3 or type(value[0]) is not int or value[0]!=source
                    or type(value[1]) is not str or len(value[1])>64 or type(value[2]) is not int or not 0<value[2]<2**63):raise ValueError()
            stamp=facts.timestamp(value[1])
            if stamp is None:raise ValueError()
            query=query.where(tuple_(model.source_id,model.created_at,model.id)<tuple_(source,stamp,value[2]))
        except (ValueError,TypeError,OverflowError,RecursionError,UnicodeError):
            raise HTTPException(422,detail='Cursor de histórico incompatível com esta source.') from None
    query=query.order_by(model.source_id.desc(),model.created_at.desc(),model.id.desc())
    if limit is not None:
        # Select the bounded keys before fetching wide metadata. Reading the
        # full DTO here makes PostgreSQL prefer its single-date index plus a
        # source filter/incremental sort, which can walk unrelated history.
        keys=query.with_only_columns(main.DynamicPipelineRun.id,main.DynamicPipelineRun.created_at).limit(limit+1).cte('pipeline_history_page')
        query=select(main.DynamicPipelineRun).join(keys,keys.c.id==main.DynamicPipelineRun.id).order_by(
            keys.c.created_at.desc(),keys.c.id.desc())
    return query


def metadata_page(session,source,after='',limit=None):
    rows=list(session.scalars(metadata_query(source,after,limit)));more=limit is not None and len(rows)>limit
    rows=rows[:limit] if limit is not None else rows
    cursor=base64.urlsafe_b64encode(json.dumps([source,facts.timestamp(rows[-1].created_at).isoformat(),rows[-1].id],
        separators=(',',':')).encode()).decode().rstrip('=') if more else None
    return rows,cursor


def envelope(items,source,cursor,limit,*,total=None,info=None):
    if limit is None:return items  # Compatibility for existing non-console API clients.
    value=dict(source_id=source,items=items,next_cursor=cursor,has_more=cursor is not None,page_size=limit)
    if total is not None:value['total_runs']=total
    if info is not None:value['read_model']=info
    return value


def _point(value,identity,source):
    from app import console_read_models as rm
    if (type(value) is not dict or set(value)!={'protocol','pipeline_run_id','source_id','metadata_revision','waves','completed_waves','started_at','last_transfer_at'}
            or type(value['protocol']) is not int or value['protocol']!=VERSION
            or type(value['pipeline_run_id']) is not int or value['pipeline_run_id']!=identity
            or type(value['source_id']) is not int or value['source_id']!=source
            or type(value['metadata_revision']) is not str or len(value['metadata_revision'])!=64
            or any(char not in '0123456789abcdef' for char in value['metadata_revision'])
            or any(type(value[key]) is not int or not 0<=value[key]<2**63 for key in ('waves','completed_waves'))
            or value['completed_waves']>value['waves']):
        raise rm.ProjectionUnavailable('Histórico consolidado incompatível.')
    for field in ('started_at','last_transfer_at'):
        stamp=value[field]
        if stamp is not None and (type(stamp) is not str or len(stamp)>64 or facts.timestamp(stamp) is None):
            raise rm.ProjectionUnavailable('Tempo de histórico consolidado incompatível.')
    return value


def _validate_header(header, source):
    from app import console_read_models as rm
    if (type(header) is not dict or set(header)!={'protocol','source_id','total_runs','read_model'}
            or type(header['protocol']) is not int or header['protocol']!=VERSION
            or type(header['source_id']) is not int or header['source_id']!=source
            or type(header['total_runs']) is not int or not 0<=header['total_runs']<2**63):
        raise rm.ProjectionUnavailable('Cabeçalho de histórico incompatível.')


def read(session,source,*,after='',limit=None,load_page=None):
    """Paged metadata and bounded published points only: no cells or edge reads."""
    from app import main,console_read_models as rm,console_read_panels as panels
    if panels.current(session) is not None or session.info.get('console_projection_validation'):return None
    connection=session.connection()
    if not rm.route_enabled(connection,FAMILY,source,fallback_global=True):return None
    try:
        header=panels.read(session,FAMILY,source)
        if header is None:
            raise rm.PublicationChanged('A leitura do histórico mudou durante a consulta.')
        _validate_header(header,source)
        current=rm.state(connection)
        if header['read_model']['generation'] != current['generation']:
            raise rm.PublicationChanged('Geração de histórico mudou durante a leitura.')
        runs,cursor=load_page() if load_page is not None else metadata_page(session,source,after,limit)
        points={}
        for start in range(0,len(runs),20):
            identities=[run.id for run in runs[start:start+20]]
            for row in connection.execute(select(rm.snapshots.c.scope_id,rm.snapshots.c.generation,
                rm.snapshots.c.contract_version,rm.snapshots.c.version,rm.snapshots.c.computed_at,
                func.substr(rm.snapshots.c.payload_json,1,MAX_POINT+1).label('body')).where(
                    rm.snapshots.c.tenant_id==current['tenant_id'],rm.snapshots.c.scope_type==SCOPE,
                    rm.snapshots.c.scope_id.in_(identities))).mappings():
                if (row['generation']!=current['generation'] or row['contract_version']!=rm.CONTRACT_VERSION
                        or row['version']<0 or len(row['body'])>MAX_POINT):
                    raise rm.ProjectionUnavailable('Publicação de histórico incompatível com a geração.')
                points[row['scope_id']]=(_point(json.loads(row['body']),row['scope_id'],source),row)
                if row['version'] > current['version']:
                    latest = rm.state(connection)
                    if (row['version'] <= latest['version'] and
                            (latest['tenant_id'], latest['generation']) == (current['tenant_id'], current['generation'])):
                        raise rm.PublicationChanged('O histórico avançou durante a consulta.')
                    raise rm.ProjectionUnavailable('Versão de histórico incompatível.')
        # Check the whole requested page, including missing points. A failed
        # job must not disappear behind another run waiting for inputs.
        jobs = facts.panel_jobs.c
        attempts = connection.scalar(select(func.max(jobs.attempts)).where(
            jobs.tenant_id == current['tenant_id'], jobs.family == RUN_FAMILY,
            jobs.scope_id.in_([run.id for run in runs])
        )) if runs else None
        if len(points)!=len(runs) or header['total_runs']<len(runs):
            if attempts:
                raise rm.ProjectionUnavailable('Falha ao consolidar o histórico; nova tentativa agendada.')
            raise rm.ProjectionPreparing('Histórico consolidado em preparação; nenhum cálculo foi iniciado pela leitura.', ['PIPELINE_INPUT_PENDING'])
        counts={identity:(value['waves'],value['completed_waves'],facts.timestamp(value['started_at']),facts.timestamp(value['last_transfer_at']))
            for identity,(value,_row) in points.items()}
        items=main.pipeline_history_rows(session,runs,counts)
        info=dict(header['read_model']);reasons=list(info['reason_codes'])
        # Metadata and persisted counters are read separately at READ COMMITTED.
        # A drained queue alone does not prove that they describe the same run.
        if any(not _matches_run(points[run.id][0], run) for run in runs):
            reasons.append('PIPELINE_METADATA_CHANGED')
        if rm.capture_namespace.pending(connection,current['tenant_id'],source_id=source):reasons.append('PIPELINE_CHANGES_PENDING')
        if attempts is not None:
            reasons.append('PANEL_BUILD_ERROR' if attempts else 'PIPELINE_INPUT_PENDING')
        info['reason_codes']=list(dict.fromkeys(reasons));info['availability']='STALE' if reasons else 'AVAILABLE'
        if points:
            info['version']=min(row['version'] for _value,row in points.values())
            info['computed_at']=min(facts.timestamp(row['computed_at']) for _value,row in points.values())
        # Check generation and effective rollout in one final statement. An
        # explicit source rollback must override a still-enabled global flag.
        control, routes = rm.control.c, rm.routes.c
        enabled = select(routes.enabled).where(
            routes.tenant_id == func.coalesce(func.nullif(control.capture_tenant_id, ''), control.tenant_id),
            routes.route == FAMILY, routes.scope_id.in_([source, 0])
        ).order_by(routes.scope_id.desc()).limit(1).correlate(rm.control).scalar_subquery()
        latest = connection.execute(select(control.tenant_id, control.generation, enabled.label('enabled'))
            .where(control.id == rm.generation_context.slot())).mappings().one_or_none()
        if (not latest or not latest['enabled'] or
                (latest['tenant_id'],latest['generation'])!=(current['tenant_id'],current['generation'])):
            raise rm.PublicationChanged('A publicação de histórico mudou durante a leitura.')
        panels.note_http_read(info)
        return envelope(items,source,cursor,limit,total=header['total_runs'],info=info)
    except rm.PublicationChanged as error:
        raise HTTPException(503,detail=str(error),headers={
            'X-Raijin-Error-Code':'PIPELINE_PUBLICATION_CHANGED','Cache-Control':'no-store'}) from None
    except rm.ProjectionPreparing as error:
        raise HTTPException(503,detail=str(error),headers={'Retry-After':'5','X-Raijin-Projection-State':'PREPARING'}) from None
    except (rm.ProjectionUnavailable,ValueError,TypeError,KeyError,RecursionError,OverflowError) as error:
        message=str(error) if isinstance(error,rm.ProjectionUnavailable) else 'Histórico consolidado incompatível; necessária revisão administrativa.'
        raise HTTPException(503,detail=message,headers={
            'X-Raijin-Error-Code':'PROJECTION_PREPARATION_UNAVAILABLE','Cache-Control':'no-store'}) from None


def configure_reader(engine,source,*,promote=False,demote=False):
    """Independent original-inventory reference under explicit admin admission."""
    import time
    from app import main,console_read_models as rm,console_read_panels as panels
    from app.console_generation_admin import admitted
    from sqlalchemy.orm import Session
    from fastapi.encoders import jsonable_encoder
    with admitted(engine),panels._comparison_transaction(engine) as connection:
        panels._admit_source_comparison(connection,FAMILY,source,promote=promote,demote=demote)
        current=rm.state(connection)
        if connection.dialect.name=='postgresql':
            from sqlalchemy import text
            connection.execute(text("SET LOCAL statement_timeout='3s'"))
            connection.execute(text("SET LOCAL lock_timeout='500ms'"))
        if demote:
            rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route=FAMILY,scope_id=source,
                enabled=False,verified_version=0,verified_at=rm.now()),('tenant_id','route','scope_id'),('enabled',))
            return dict(family=FAMILY,scope_id=source,enabled=False)
        if not current_ready(connection,current['tenant_id']) or not current['baseline_complete'] or current['state']!='SHADOW':
            raise rm.ProjectionUnavailable('Baseline de pipelines em preparação.')
        if not rm.scopes.covers_reader(connection,FAMILY,source):
            raise rm.ProjectionUnavailable('Source fora da cobertura capturada.')
        if rm.capture_namespace.pending(connection,current['tenant_id']):raise rm.ProjectionUnavailable('Mudanças pendentes de consolidação.')
        # Reject a malformed or foreign header before scanning original data.
        header=rm.published_payload(connection,'ui/'+FAMILY,source,max_bytes=MAX_POINT)
        _validate_header(header,source)
        session=Session(bind=connection,autoflush=False,join_transaction_mode='rollback_only')
        session.info['console_projection_validation']=True
        deadline=time.monotonic()+30;cursor='';checked=0;matches=True
        try:
            while True:
                if time.monotonic()>deadline:raise rm.ProjectionUnavailable('Prazo de comparação de pipelines excedido.')
                expected=main.source_pipeline_history(source,session,after=cursor,limit=20)
                rows,next_cursor=metadata_page(session,source,cursor,20)
                if (type(expected.get('source_id')) is not int or expected['source_id']!=source
                        or expected.get('page_size')!=20 or expected.get('has_more') is not (next_cursor is not None)
                        or 'next_cursor' not in expected or expected['next_cursor']!=next_cursor
                        or type(expected.get('items')) is not list or len(expected['items'])!=len(rows)
                        or expected.get('partial') or 'read_model' in expected):
                    raise rm.ProjectionUnavailable('Página de referência do histórico incompatível.')
                for run,reference in zip(rows,expected['items'],strict=True):
                    if type(reference.get('id')) is not int or reference['id']!=run.id:
                        raise rm.ProjectionUnavailable('Execução de referência do histórico incompatível.')
                    point=rm.published_payload(connection,SCOPE,run.id,max_bytes=MAX_POINT);_point(point_without_info(point),run.id,source)
                    matches=matches and _matches_run(point,run)
                    for key in ('waves','completed_waves','started_at','last_transfer_at'):
                        left=point[key];right=jsonable_encoder(reference[key])
                        matches=matches and panels._canonical(left)==panels._canonical(right)
                    checked+=1
                if not next_cursor:break
                cursor=next_cursor
            with panels.building(connection,current['tenant_id']) as view:
                expected_header=source_header(view,source)
            matches=matches and header['total_runs']==expected_header['total_runs']==checked
            if promote:
                if not matches:raise rm.ProjectionUnavailable('Divergência no histórico; leitura não promovida.')
                rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route=FAMILY,scope_id=source,
                    enabled=True,verified_version=current['version'],verified_at=rm.now()),
                    ('tenant_id','route','scope_id'),('enabled','verified_version','verified_at'))
            return dict(family=FAMILY,scope_id=source,matches=matches,runs_checked=checked,promoted=promote,version=current['version'])
        finally:session.close()


def point_without_info(value):
    return {key:item for key,item in value.items() if key!='read_model'}
