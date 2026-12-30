"""Independent, budgeted original-table comparison; never called by a GET.

The potentially expensive reference holds no Root lock. A short final writer
fences its exact generation/version before saving approval and rollout flags.
"""
from datetime import timedelta
from contextlib import contextmanager
import time

from fastapi.encoders import jsonable_encoder
from sqlalchemy import and_,event,func,literal,or_,select,text,tuple_

from app import console_observability_details as details,console_observability_navigation as nav,console_read_facts as facts

SECONDS=30
MAX_BYTES=16*1024*1024
FIELDS=('origin_id','entity_id','source_id','wave_id','observed_at','record_kind','state',
    'attempts','failure_count','size_bytes','progress_bytes')


def reference_page(connection,current,category,*,at,cursor=None,limit=100):
    """Independent original predicates and ordering; Text never selected."""
    from app import main
    task=category in nav.TASKS;obj=category in nav.OBJECTS
    table=(main.Task if task else main.ObjectRecord if obj else main.Event).__table__
    wave,source=main.Wave.__table__,main.Source.__table__
    origin=table.c.wave_id if task else table.c.id
    observed=table.c.transfer_progress_at if obj else table.c.created_at
    owner=wave.c.source_id if task else table.c.source_id if obj else func.coalesce(table.c.source_id,wave.c.source_id)
    query=select(origin.label('origin_id'),table.c.id.label('entity_id'),owner.label('source_id'),
        table.c.wave_id,observed.label('observed_at'),(literal('OBJECT') if obj else table.c.kind).label('record_kind'),
        (literal('FAILED') if not task and not obj else table.c.state).label('state'),
        (table.c.attempts if task else literal(None)).label('attempts'),
        (table.c.failure_count if task else literal(None)).label('failure_count'),
        (table.c.size_bytes if obj else literal(None)).label('size_bytes'),
        (table.c.transfer_progress_bytes if obj else literal(None)).label('progress_bytes'))
    query=query.select_from(table.outerjoin(wave,table.c.wave_id==wave.c.id))
    if task or obj:
        query=query.join(source,source.c.id==owner).where(source.c.archived_at.is_(None))
    if task:
        latest=table.alias('reference_latest')
        query=query.where(table.c.id==select(func.max(latest.c.id)).where(latest.c.wave_id==wave.c.id)
            .correlate(wave).scalar_subquery())
        if category=='failed_tasks':query=query.where(table.c.state=='FAILED',wave.c.status.not_in(('COMPLETED','SUPERSEDED')))
        else:
            query=query.where(table.c.kind!='POLL_RESTORE',table.c.error.is_not(None),table.c.error!='')
            if category=='retrying_tasks':query=query.where(table.c.state=='READY',table.c.failure_count>0)
            else:query=query.where(table.c.state.in_(('READY','FAILED')),table.c.failure_count>=3,
                wave.c.status.not_in(('COMPLETED','SUPERSEDED')))
    elif obj:
        if category=='multipart_checkpoints':query=query.where(table.c.multipart_upload_id.is_not(None))
        else:query=query.where(table.c.state=='TRANSFERRING',observed.is_not(None),observed<at-timedelta(minutes=10))
    else:query=query.where(table.c.kind.like('%FAILED%'),observed>=at-timedelta(hours=24))
    if cursor:
        stamp,identity=nav._position(current,category,cursor)
        query=query.where(or_(observed.is_(None),tuple_(observed,origin)<tuple_(stamp,identity)) if stamp is not None
            else and_(observed.is_(None),origin<identity))
    return list(connection.execute(query.order_by(observed.desc().nullslast(),origin.desc()).limit(limit)).mappings())


def _ready(connection,current):
    from app import console_read_models as rm
    nav.require_ready(connection,current)
    if (current['state']!='SHADOW' or not current['capture_enabled'] or current['consecutive_failures']
            or rm.capture_namespace.pending(connection,current['tenant_id'])
            or rm.event_recovery.pending(connection,current['tenant_id'])):
        raise rm.ProjectionUnavailable('Aguarde a consolidação antes de comparar as evidências.')


def _flag(connection,current,route,enabled):
    from app import console_read_models as rm
    rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route=route,scope_id=0,
        enabled=enabled,verified_version=current['version'],verified_at=rm.now()),
        ('tenant_id','route','scope_id'),('enabled','verified_version','verified_at'))


def _writer_policy(connection):
    if connection.dialect.name=='postgresql':
        connection.execute(text("SET LOCAL statement_timeout='2s'"))
        connection.execute(text("SET LOCAL lock_timeout='500ms'"))


@contextmanager
def _writer(engine):
    from app import console_read_models as rm
    with engine.begin() as connection:
        _writer_policy(connection);deadline=time.monotonic()+2
        def check(*_args):
            if time.monotonic()>deadline:raise rm.ProjectionUnavailable('Prazo da gravação de aprovação encerrado.')
        event.listen(connection,'before_cursor_execute',check)
        try:
            yield connection
            check()
        finally:event.remove(connection,'before_cursor_execute',check)


def risk_reference(connection,stamp,budget):
    """Original risk predicates/formula, streamed numeric rows, NO Event Text.

    Calling the entire legacy observability DTO here would load every recent
    Event.message and Task.error before any logical byte limit could apply.
    Only the original forecast/deadline inputs are necessary for this proof.
    """
    from app import main,console_read_models as rm
    obj,wave,source,task=main.ObjectRecord.__table__,main.Wave.__table__,main.Source.__table__,main.Task.__table__
    settings=main.RuntimeSettings.__table__
    cap=connection.scalar(select(settings.c.max_throughput_mbps).where(settings.c.id==1))
    if cap is None:raise rm.ProjectionUnavailable('Configuração operacional ausente.')
    live=connection.scalar(select(func.coalesce(func.sum(obj.c.transfer_rate_mbps),0)).select_from(
        obj.join(source,source.c.id==obj.c.source_id)).where(source.c.archived_at.is_(None),obj.c.state=='TRANSFERRING',
            obj.c.transfer_progress_at.is_not(None),obj.c.transfer_progress_at>=stamp-timedelta(minutes=2))) or 0
    from app import restore_risk_display
    rate=restore_risk_display.estimate(connection,stamp,main.planning_mbps(cap,float(live)),cap)['rate_mbps']
    pending=select(task.c.wave_id).where(task.c.kind=='SUBMIT_BATCH_RESTORE',task.c.state.in_(('READY','RUNNING')))
    missed=connection.execute(select(wave.c.id,wave.c.name,source.c.name.label('source'),wave.c.restore_submission_deadline_at)
        .join(source,wave.c.source_id==source.c.id).where(source.c.archived_at.is_(None),wave.c.status=='RESTORE_SCHEDULED',
            wave.c.restore_submission_deadline_at.is_not(None),wave.c.restore_submission_deadline_at<stamp,
            ~wave.c.id.in_(pending)).order_by(wave.c.restore_submission_deadline_at,wave.c.id).limit(20)).all()
    deadlines=[]
    for row in missed:
        value=dict(wave_id=row.id,wave_name=row.name,source_name=row.source,deadline_at=facts.timestamp(row.restore_submission_deadline_at),
            delay_seconds=max(0,int((stamp-facts.timestamp(row.restore_submission_deadline_at)).total_seconds())))
        budget(value);deadlines.append(value)
    expiry=obj.c.restore_expires_at
    statement=select(wave.c.id,wave.c.name,source.c.name.label('source'),expiry.label('expiry'),
        func.coalesce(func.sum(obj.c.size_bytes),0).label('bytes'),func.coalesce(func.sum(obj.c.transfer_progress_bytes),0).label('progress'))
    statement=statement.select_from(wave.join(source,wave.c.source_id==source.c.id).join(obj,obj.c.wave_id==wave.c.id))
    statement=statement.where(source.c.archived_at.is_(None),obj.c.restore_expires_at.is_not(None),
        obj.c.state.not_in(('TRANSFERRED','VERIFIED'))).group_by(wave.c.id,wave.c.name,source.c.name,expiry).order_by(expiry,wave.c.id)
    cumulative=0;risks=[]
    stream=connection.execute(statement.execution_options(stream_results=True,yield_per=100))
    try:
        for row in stream:
            budget(dict(row._mapping))
            remaining=max(0,int(row.bytes)-int(row.progress))
            if not remaining:continue
            cumulative+=remaining
            seconds=max(0,int(cumulative*8/max(1.0,(rate or 1)*1_000_000)))
            expires=facts.timestamp(row.expiry)
            if ((not rate or expires<=stamp+timedelta(seconds=seconds,hours=1)) and len(risks)<20
                    and not any(entry['wave_id']==row.id for entry in risks)):
                risks.append(dict(wave_id=row.id,wave_name=row.name,source_name=row.source,expires_at=expires,
                    predicted_remaining_seconds=seconds,severity='EXPIRED' if expires<=stamp else 'AT_RISK'))
    finally:stream.close()
    return dict(planning=dict(waves=deadlines),restore_expiry=dict(waves=risks))


def configure_reader(engine,*,promote=False,demote=False):
    from app import console_read_models as rm,console_read_panels as panels
    from app.console_generation_admin import admitted
    rm.generation_context.require_active()
    if promote and demote:raise ValueError('Choose promotion or rollback')
    with admitted(engine):
        if demote:
            with _writer(engine) as connection:
                if not rm._lock(connection):raise rm.ProjectionUnavailable('Consolidador ocupado.')
                _flag(connection,rm.state(connection),details.FAMILY,False)
            return dict(family=details.FAMILY,scope_id=0,enabled=False)
        deadline=time.monotonic()+SECONDS;checked=0;used=0;matches=True
        def budget(value=None):
            nonlocal used
            if value is not None:used+=len(rm.dumps(jsonable_encoder(value)).encode('utf-8'))
            if time.monotonic()>deadline or used>MAX_BYTES:
                raise rm.ProjectionUnavailable('Orçamento da comparação de evidências excedido; nenhuma leitura promovida.')
        with panels._comparison_transaction(engine) as connection:
            if connection.dialect.name=='postgresql':
                connection.execute(text('SET TRANSACTION READ ONLY'))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text('SET LOCAL max_parallel_workers_per_gather=0'))
            current=rm.state(connection);_ready(connection,current)
            stamp=rm.now()
            def guard(_c,_cur,sql,*_args):
                budget()
                if sql.lstrip().lower().startswith(('insert ','update ','delete ','alter ','create ','drop ')):
                    raise RuntimeError('Evidence reference attempted a write')
            event.listen(connection,'before_cursor_execute',guard)
            try:
                for category in (*nav.SCOPED,'failures_24h'):
                    cursor=None
                    while True:
                        candidate=nav.select_page(connection,current,category,limit=100,cursor=cursor,at=stamp)
                        expected=reference_page(connection,current,category,at=stamp,cursor=cursor,limit=101)
                        actual=[{name:row[name] for name in FIELDS} for row in candidate['items']]
                        reference=[dict(row) for row in expected[:100]]
                        budget([actual,reference]);checked+=len(reference)
                        # Also compare lookahead: a matching prefix is not proof
                        # of missing rows after the last candidate page.
                        if (panels._canonical(jsonable_encoder(actual))!=panels._canonical(jsonable_encoder(reference))
                                or candidate['truncated']!=(len(expected)>100)):
                            matches=False;break
                        if not candidate['next_cursor']:break
                        cursor=candidate['next_cursor']
                    if not matches:break
                parent=details.parent_payload(connection,current)
                if parent['read_model']['availability']!='AVAILABLE':
                    raise rm.ProjectionUnavailable('Riscos publicados ainda desatualizados; nenhuma leitura promovida.')
                original=risk_reference(connection,facts.timestamp(parent['read_model']['computed_at']),budget)
                for category in ('restore_deadlines','restore_expiry'):
                    actual=details.parent_rows(parent,category);reference=details.parent_rows(original,category)
                    budget([actual,reference]);matches=matches and panels._canonical(jsonable_encoder(actual))==panels._canonical(jsonable_encoder(reference))
                budget()
            finally:event.remove(connection,'before_cursor_execute',guard)
        if promote:
            if not matches:raise rm.ProjectionUnavailable('Divergência de evidências; leitura não promovida.')
            # No raw scans under this short Root lock. A changed generation,
            # version or new capture invalidates the proof instead of retrying
            # the expensive comparison from an HTTP request.
            with _writer(engine) as connection:
                if not rm._lock(connection):raise rm.ProjectionUnavailable('Consolidador ocupado.')
                latest=rm.state(connection);_ready(connection,latest)
                if (latest['tenant_id'],latest['generation'],latest['version'])!=(current['tenant_id'],current['generation'],current['version']):
                    raise rm.ProjectionUnavailable('A geração/revisão mudou durante a comparação; repita a operação administrativa.')
                _flag(connection,latest,details.proof_route(latest),True)
                _flag(connection,latest,details.FAMILY,True)
        return dict(family=details.FAMILY,scope_id=0,matches=matches,rows_checked=checked,
            promoted=promote,version=current['version'],generation=current['generation'],reference_bytes=used)
