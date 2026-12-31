"""Opt-in evidence pages: sparse applied membership + bounded current PK text.

No writer, history query, COUNT, request-time enrollment or silent fallback.
Names/text are current operational metadata, not immutable export content.
The separate administrative comparison owns activation of this reader.
"""
import base64
import shutil
import uuid

from fastapi import HTTPException
from sqlalchemy import func, select
from sqlalchemy.engine import Engine

from app import console_observability_navigation as nav, console_read_facts as facts

FAMILY='observability-details'
VERSION=1
MAX_PARENT=131072
PREVIEW=2048
CATEGORIES=(*nav.SCOPED,'failures_24h','restore_deadlines','restore_expiry','disk_space')


def proof_route(current):
    # Lossless generation binding fits the existing VARCHAR(32) route journal.
    return 'od1:'+base64.urlsafe_b64encode(uuid.UUID(current['generation']).bytes).decode().rstrip('=')


def _enabled(session):
    from app import console_read_models as rm, console_read_panels as panels
    if panels.current(session) is not None or session.info.get('console_projection_validation'):return False
    # The ordinary HTTP dependency provides a fresh Session. Pin all page,
    # head and current-text PK reads to ONE MVCC snapshot, without another
    # connection or writer. Inherited caller transactions are never reset;
    # the final version fence protects their weaker isolation if necessary.
    bind=session.get_bind()
    owned=not session.in_transaction() and isinstance(bind,Engine) and bind.dialect.name=='postgresql'
    if owned:
        session.connection(execution_options=dict(isolation_level='REPEATABLE READ',postgresql_readonly=True))
    enabled=rm.route_enabled(session.connection(),FAMILY,0)
    if owned and not enabled:
        # Only the flag probe ran in this fresh, internally opened read-only
        # transaction. OFF must preserve legacy transaction behavior, never
        # roll back an inherited caller transaction or its pending writes.
        session.rollback()
    return enabled


def require_approved(connection):
    from app import console_read_models as rm
    current=rm.state(connection)
    proof=connection.execute(select(rm.routes.c.enabled,rm.routes.c.verified_version).where(
        rm.routes.c.tenant_id==rm.route_owner(current),rm.routes.c.route==proof_route(current),rm.routes.c.scope_id==0)).first()
    if not proof or not proof[0] or not 0<=proof[1]<=current['version']:
        raise rm.ProjectionUnavailable('Evidências aguardam comparação administrativa desta geração.')
    nav.require_ready(connection,current)
    return current


def _info(connection,current):
    from app import console_read_models as rm
    health=rm.projection_health(connection, current)
    if rm.event_recovery.pending(connection,current['tenant_id']):
        health['availability']='STALE';health['reason_codes'].append('EVENT_RECOVERY_PENDING')
    return dict(health,contract_version=rm.CONTRACT_VERSION,generation=current['generation'],
        version=current['version'],computed_at=current['updated_at'],
        reference='APPLIED_MEMBERSHIP_WITH_CURRENT_METADATA',text_reference='CURRENT_OPERATIONAL_TEXT')


def _fence(connection,current,info):
    from app import console_read_models as rm,console_read_panels as panels
    latest=rm.state(connection)
    if (latest['tenant_id'],latest['generation'],latest['version'])!=(current['tenant_id'],current['generation'],current['version']):
        raise rm.ProjectionUnavailable('A geração/revisão de evidências mudou durante a leitura; atualize novamente.')
    panels.note_http_read(info)


def _unavailable(error):
    from app import console_read_models as rm
    message=str(error) if isinstance(error,rm.ProjectionUnavailable) else 'Evidências consolidadas incompatíveis; necessária revisão administrativa.'
    return HTTPException(503,detail=message,headers={'Retry-After':'5'})


def _packets(connection,current,kind,identities):
    from app import console_read_models as rm
    if not identities:return {}
    return {identity:nav._decode(raw) for identity,raw in connection.execute(select(rm.ledger.c.entity_id,
        func.substr(rm.ledger.c.payload_json,1,nav.MAX_PACKET+1)).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id.in_(identities)))}


def _text_link(kind,identity):
    return f'/api/observability/text/{kind}/{identity}'


def hydrate(connection,current,category,items):
    """One bounded PK page. Never silently shorten a page when an item moves."""
    from app import main,console_read_models as rm
    if not items:return []
    if len(items)>500:raise ValueError('Evidence hydration page exceeds limit')
    ids=[item['entity_id'] for item in items]
    task=category in nav.TASKS;obj=category in nav.OBJECTS
    table=(main.Task if task else main.ObjectRecord if obj else main.Event).__table__
    wave,source=main.Wave.__table__,main.Source.__table__
    field='error' if task else 'object_key' if obj else 'message'
    owner=wave.c.source_id if task else table.c.source_id
    columns=[table.c.id,table.c.wave_id,owner.label('owner'),source.c.name.label('source'),wave.c.name.label('wave'),
        func.substr(table.c[field],1,PREVIEW+1).label('preview')]
    if obj:columns.append(table.c.transfer_started_at)
    query=select(*columns).select_from(table.outerjoin(wave,table.c.wave_id==wave.c.id)
        .outerjoin(source,source.c.id==owner)).where(table.c.id.in_(ids))
    raw={row['id']:row for row in connection.execute(query).mappings()}
    waves={item['wave_id'] for item in items if item['wave_id'] is not None}
    heads=_packets(connection,current,'task_heads',waves) if category=='failures_24h' else {}
    wave_packets=_packets(connection,current,'waves',waves) if category=='failures_24h' else {}
    result=[]
    for item in items:
        row=raw.get(item['entity_id'])
        if (row is None or row['wave_id']!=item['wave_id']
                or (task or obj) and row['owner']!=item['source_id']
                or task and (row['source'] is None or row['wave'] is None)):
            raise rm.ProjectionUnavailable('Uma evidência mudou de pertencimento; aguarde a consolidação.')
        value=row['preview'];more=value is not None and len(value)>PREVIEW
        value=value[:PREVIEW] if value is not None else None
        dto=dict(occurred_at=facts.timestamp(item['observed_at']),source=row['source'],wave=row['wave'],
            type=item['record_kind'],state=item['state'],message=value or ('Sem mensagem adicional.' if task else value))
        if task:
            dto.update(task_id=item['entity_id'],attempts=item['attempts'],failure_count=item['failure_count'])
        elif obj:
            dto.update(object_id=item['entity_id'],progress_bytes=item['progress_bytes'],size_bytes=item['size_bytes'])
            dto['occurred_at']=dto['occurred_at'] or facts.timestamp(row['transfer_started_at'])
        else:
            head=heads.get(item['wave_id']);created=facts.timestamp(head.get('created_at')) if head else None
            recovered=bool(row['wave'] and wave_packets.get(item['wave_id'],{}).get('t')=='COMPLETED') or bool(
                head and created and dto['occurred_at'] and created>dto['occurred_at'] and head.get('t')!='FAILED')
            dto.update(event_id=item['entity_id'],status='RECOVERED' if recovered else 'ACTION_REQUIRED',
                recovered_at=created if recovered else None)
        if not obj:
            dto.update(message_truncated=more,text_url=_text_link('tasks' if task else 'events',item['entity_id']) if more else None)
        result.append(dto)
    return result


def parent_rows(payload,category):
    from app import main
    if category=='restore_deadlines':
        return [dict(occurred_at=row['deadline_at'],source=row['source_name'],wave=row['wave_name'],
            type='RESTORE_SUBMISSION_DEADLINE_MISSED',state='ACTION_REQUIRED',
            message=f"A submissão do restore está atrasada em {main.format_duration(row['delay_seconds'])}.",
            wave_id=row['wave_id'],delay_seconds=row['delay_seconds']) for row in payload['planning']['waves']]
    risk = payload['restore_expiry']
    return [dict(occurred_at=row['expires_at'],source=row['source_name'],wave=row['wave_name'],type='RESTORE_EXPIRY',
        rate_mbps=risk.get('rate_mbps'),capacity_mbps=risk.get('capacity_mbps'),basis=risk.get('basis'),
        workload=risk.get('workload'),margin_seconds=row.get('margin_seconds'),
        state=row['severity'],message='A previsão da lane alcança ou ultrapassa a expiração do restore.',
        predicted_remaining_seconds=row['predicted_remaining_seconds']) for row in payload['restore_expiry']['waves']]


def parent_payload(connection,current):
    from app import console_read_models as rm
    # require_ready has already established the ALL cohort using one header
    # seek. Do not expand retained source membership merely to read this PK.
    snapshot=rm.read_snapshot(connection,'ui/observability',0)
    if snapshot['payload'] is None:raise rm.ProjectionUnavailable('Riscos persistidos ausentes ou incompatíveis.')
    info={name:snapshot[name] for name in ('availability','contract_version','generation','version','computed_at','reason_codes')}
    if connection.execute(select(facts.panel_jobs.c.scope_id).where(facts.panel_jobs.c.tenant_id==current['tenant_id'],
            facts.panel_jobs.c.family=='observability',facts.panel_jobs.c.scope_id==0)).first():
        info['availability']='STALE';info['reason_codes']=[*info['reason_codes'],'OBSERVABILITY_PUBLICATION_PENDING']
    return dict(snapshot['payload'],read_model=info)


def read(session,category,*,limit=100,after=''):
    from app import console_read_models as rm
    if not _enabled(session):return None
    if category not in CATEGORIES or type(limit) is not int or not 1<=limit<=500:
        raise HTTPException(422,detail='Página de evidências inválida.')
    connection=session.connection()
    try:
        current=require_approved(connection);info=_info(connection,current);stamp=rm.now()
        if after:
            try:nav._position(current,category,after)
            except ValueError:raise HTTPException(422,detail='Cursor de evidências incompatível.') from None
        if category in (*nav.SCOPED,'failures_24h'):
            page=nav.select_page(connection,current,category,limit=limit,cursor=after or None,at=stamp)
            result=hydrate(connection,current,category,page['items']);cursor=page['next_cursor']
        elif category=='disk_space':
            if after:raise HTTPException(422,detail='Capacidade de disco não possui próxima página.')
            volume=shutil.disk_usage('/')
            result=[dict(occurred_at=stamp,type='DISK_SPACE',state='CURRENT',message='Capacidade atual do volume persistente.',
                free_bytes=volume.free,used_bytes=volume.used,total_bytes=volume.total)];cursor=None
        else:
            # The published parent already preserves the legacy20-risk cap.
            # Do NOT call observability(): its OFF flag could trigger a scan.
            payload=parent_payload(connection,current)
            result=parent_rows(payload,category)
            if len(result)>20:raise rm.ProjectionUnavailable('Lista de riscos persistida excede o contrato.')
            position=nav._position(current,category,after) if after else (None,0)
            if position[0] is not None or position[1]>20:raise HTTPException(422,detail='Cursor de riscos inválido.')
            start=position[1];more=len(result)>start+limit;result=result[start:start+limit]
            cursor=nav._cursor(current,category,dict(observed_at=None,origin_id=start+len(result))) if more else None
            info=payload['read_model']
        _fence(connection,current,info)
        return dict(indicator=category,generated_at=stamp,rows=result,truncated=cursor is not None,
            next_cursor=cursor,has_more=cursor is not None,page_size=limit,read_model=info)
    except (rm.ProjectionUnavailable,ValueError,TypeError,KeyError,RecursionError,OverflowError) as error:
        raise _unavailable(error) from None


def task_details(session,identity):
    """Old task links remain usable; only error Text needs a chunk reader."""
    from app import main,console_read_models as rm
    if not _enabled(session):return None
    connection=session.connection()
    try:
        current=require_approved(connection)
        task,wave,source=main.Task.__table__,main.Wave.__table__,main.Source.__table__
        names=('id','kind','state','attempts','failure_count','worker_id','available_at','lease_expires_at','created_at')
        row=connection.execute(select(*(task.c[name] for name in names),wave.c.id.label('wave_id'),
            wave.c.name.label('wave_name'),source.c.id.label('source_id'),source.c.name.label('source_name'),
            func.substr(task.c.error,1,PREVIEW+1).label('error')).select_from(task.join(wave,task.c.wave_id==wave.c.id)
                .join(source,wave.c.source_id==source.c.id)).where(task.c.id==identity)).mappings().first()
        if row is None:raise HTTPException(404,detail='Task not found')
        result=dict(row);raw=result['error'];more=raw is not None and len(raw)>PREVIEW
        result.update(error=raw[:PREVIEW] if raw is not None else None,error_truncated=more,
            text_url=_text_link('tasks',identity) if more else None,read_model=_info(connection,current))
        _fence(connection,current,result['read_model']);return result
    except (rm.ProjectionUnavailable,ValueError,TypeError,KeyError,RecursionError) as error:
        raise _unavailable(error) from None


def read_text(session,kind,identity,*,offset=0,limit=8192):
    from app import console_read_models as rm,console_report_text as chunks
    if (kind not in ('tasks','events') or type(identity) is not int or not 0<identity<2**63
            or type(offset) is not int or not 0<=offset<=chunks.MAX_OFFSET
            or type(limit) is not int or not 1<=limit<=chunks.MAX_CHUNK):
        raise HTTPException(422,detail='Trecho de evidência inválido.')
    if not _enabled(session):raise HTTPException(503,detail='Leitura de textos de evidências não habilitada.')
    connection=session.connection()
    try:
        current=require_approved(connection)
        try:result=chunks.evidence_chunk(connection,kind,identity,offset=offset,limit=limit)
        except LookupError:raise HTTPException(404,detail='Evidence not found') from None
        info=_info(connection,current);_fence(connection,current,info)
        return dict(result,read_model=info)
    except (rm.ProjectionUnavailable,ValueError,TypeError,KeyError,RecursionError) as error:
        raise _unavailable(error) from None


def configure_reader(engine,*,promote=False,demote=False):
    from app import console_observability_details_gate
    return console_observability_details_gate.configure_reader(engine,promote=promote,demote=demote)
