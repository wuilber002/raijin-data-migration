"""Bounded administrative session pages; never a source of authorization.

Root publishes anonymous membership/order/counters. Only the selected page is
hydrated from authoritative sessions/users. Tokens and CSRF hashes are neither
selected nor copied into the observational model. Rollout is independently
compared and generation-bound, and never happens from a GET.
"""
import base64
import json
import math
import uuid

from fastapi import HTTPException
from sqlalchemy import func, select, tuple_
from sqlalchemy.engine import Engine

from app import console_session_navigation as nav

FAMILY='console-sessions'
VIEWS={'all':nav.ALL,'active':nav.ACTIVE,'seen':nav.SEEN,'history':nav.HISTORY}
COUNTERS={'all':'session_total','active':'active_sessions','seen':'active_sessions','history':'historical_sessions'}
MAX_PAGE=100


def proof_route(current):
    return 'cs1:'+base64.urlsafe_b64encode(uuid.UUID(current['generation']).bytes).decode().rstrip('=')


def _enabled(session):
    from app import console_read_models as rm,console_read_panels as panels
    if panels.current(session) is not None or session.info.get('console_projection_validation'):return False
    bind=session.get_bind()
    owned=not session.in_transaction() and isinstance(bind,Engine) and bind.dialect.name=='postgresql'
    if owned:
        session.connection(execution_options=dict(isolation_level='REPEATABLE READ',postgresql_readonly=True))
    enabled=rm.route_enabled(session.connection(),FAMILY,0)
    if owned and not enabled:session.rollback()  # Never reset an inherited transaction.
    return enabled


def require_approved(connection):
    from app import console_read_models as rm
    current=rm.state(connection)
    proof=connection.execute(select(rm.routes.c.enabled,rm.routes.c.verified_version).where(
        rm.routes.c.tenant_id==rm.route_owner(current),rm.routes.c.route==proof_route(current),rm.routes.c.scope_id==0)).first()
    if not proof or not proof[0] or not 0<=proof[1]<=current['version'] or not nav.ready(connection,current):
        raise rm.ProjectionUnavailable('Sessões aguardam consolidação/comparação administrativa desta geração.')
    return current


def counts(connection,current):
    from app import console_read_models as rm
    raw=connection.scalar(select(func.substr(rm.cells.c.metrics_json,1,8193)).where(
        rm.cells.c.tenant_id==current['tenant_id'],rm.cells.c.scope_type=='global',rm.cells.c.scope_id==0,
        rm.cells.c.dimension=='auth-window'))
    if raw is None:raw='{}'
    if len(raw)>8192:raise rm.ProjectionUnavailable('Contadores de sessões incompatíveis.')
    values=json.loads(raw)
    if type(values) is not dict:raise rm.ProjectionUnavailable('Contadores de sessões incompatíveis.')
    result={key:values.get(key,0) for key in set(COUNTERS.values())}
    if any(type(value) is not int or value<0 for value in result.values()):
        raise rm.ProjectionUnavailable('Contadores de sessões incompatíveis.')
    if result['active_sessions']+result['historical_sessions']>result['session_total']:
        raise rm.ProjectionUnavailable('Contadores de sessões contraditórios.')
    return result


def hydrate(connection,items,view,*,user_id,session_id):
    from app import main,console_read_models as rm
    if not items:return []
    if len(items)>MAX_PAGE:raise ValueError('Session page exceeds its limit')
    table,user=main.ConsoleSession.__table__,main.ConsoleUser.__table__
    names=('id','user_id','issued_at','last_seen_at','idle_expires_at','expires_at','revoked_at','revoke_reason')
    rows={row['id']:row for row in connection.execute(select(*(table.c[name] for name in names),
        user.c.username,user.c.role).select_from(table.join(user,table.c.user_id==user.c.id))
        .where(table.c.id.in_([item['origin_id'] for item in items]))).mappings()}
    result=[]
    for item in items:
        row=rows.get(item['origin_id'])
        if row is None:
            raise rm.ProjectionUnavailable('Uma sessão foi removida; aguarde a consolidação.')
        if view=='seen':
            expiry=(row['idle_expires_at'],row['expires_at'])
            if any(value is None for value in expiry):
                raise rm.ProjectionUnavailable('A sessão mudou; aguarde a consolidação.')
            value=dict(id=row['id'],user_id=row['user_id'],is_current=row['id']==session_id,
                is_current_user=row['user_id']==user_id,username=row['username'],role=row['role'],
                last_seen_at=row['last_seen_at'],expires_at=min(expiry))
        else:
            value={name:row[name] for name in ('id','username','issued_at','last_seen_at','expires_at','revoked_at','revoke_reason')}
            if view!='history':
                value.update(user_id=row['user_id'],is_current=row['id']==session_id,is_current_user=row['user_id']==user_id)
        result.append(value)
    return result


def read(session,request,view,*,limit=None,after='',page=1,page_size=5):
    """None is OFF. Legacy list calls keep their shape, but cannot grow unbounded.

    New clients request an envelope with explicit limit. A legacy no-limit
    caller can receive its COMPLETE list up to100 rows; beyond that it gets an
    explicit409 requiring pagination, never a silently incomplete array or raw
    scan. History preserves its existing ten-page/five-item contract.
    """
    from app import console_read_models as rm,console_read_panels as panels
    if not _enabled(session):return None
    if (view not in VIEWS or limit is not None and (type(limit) is not int or not 1<=limit<=MAX_PAGE)
            or type(page) is not int or not 1<=page<=10 or type(page_size) is not int or not 1<=page_size<=5):
        raise HTTPException(422,detail='Página de sessões inválida.')
    connection=session.connection()
    try:
        current=require_approved(connection);total=counts(connection,current)[COUNTERS[view]]
        legacy=limit is None and view!='history'
        if legacy and (total>MAX_PAGE or after):
            raise HTTPException(409,detail='Esta lista exige paginação: informe limit (1–100) e use next_cursor.')
        size=page_size if view=='history' else limit or MAX_PAGE
        if view=='history':
            if after:raise HTTPException(422,detail='Use page para o histórico de sessões.')
            total_pages=min(10,max(1,math.ceil(total/page_size)));page=min(page,total_pages)
        else:total_pages=None
        position=after or None
        try:
            # At most45 skipped memberships, not an OFFSET into raw history.
            for _ in range(page-1 if view=='history' else 0):
                previous=nav.select_page(connection,current,VIEWS[view],limit=size,cursor=position)
                position=previous['next_cursor']
                if position is None:raise rm.ProjectionUnavailable('Página e contadores de sessões divergentes.')
            selected=nav.select_page(connection,current,VIEWS[view],limit=size,cursor=position)
        except ValueError:raise HTTPException(422,detail='Cursor de sessões incompatível.') from None
        principal=main_principal(request)
        items=hydrate(connection,selected['items'],view,user_id=principal['id'],
            session_id=getattr(request.state,'console_session_id',None))
        if legacy and selected['truncated']:
            raise rm.ProjectionUnavailable('Lista completa excede os contadores publicados.')
        info=rm.projection_health(connection,current,rm.capture_namespace.oldest(connection,current))
        info.update(contract_version=rm.CONTRACT_VERSION,generation=current['generation'],version=current['version'],
            computed_at=current['updated_at'],reference='APPLIED_SESSION_MEMBERSHIP_WITH_CURRENT_METADATA')
        latest=rm.state(connection)
        if (latest['tenant_id'],latest['generation'],latest['version'])!=(current['tenant_id'],current['generation'],current['version']):
            raise rm.ProjectionUnavailable('A geração/revisão de sessões mudou; atualize novamente.')
        panels.note_http_read(info)
        if legacy:return items
        result=dict(items=items,total=total,page_size=size,next_cursor=selected['next_cursor'],
            has_more=selected['truncated'],truncated=selected['truncated'],read_model=info)
        if view=='history':result.update(page=page,total_pages=total_pages,truncated=total>page_size*10)
        return result
    except (rm.ProjectionUnavailable,ValueError,TypeError,KeyError,OverflowError,RecursionError) as error:
        message=str(error) if isinstance(error,rm.ProjectionUnavailable) else 'Leitura de sessões incompatível; necessária revisão administrativa.'
        raise HTTPException(503,detail=message,headers={'Retry-After':'5'}) from None


def main_principal(request):
    from app import main
    return main.console_principal(request)


def legacy_page(session,request,view,*,limit,after=''):
    """Explicit OFF compatibility for the new paged UI, never used by ON.

    The raw COUNT remains the legacy reference while this family is OFF.
    Secret-bearing ORM sessions are not materialized even in this adapter.
    Cursors have a distinct origin and are rejected across rollout/rollback.
    """
    from app import main,console_observability_navigation as index
    owner=dict(tenant_id='legacy-sessions',generation='legacy-sessions-v1')
    table=main.ConsoleSession.__table__;at=main.utcnow()
    selected=select(table.c.id.label('origin_id'),table.c.last_seen_at.label('observed_at')
        if view=='seen' else table.c.issued_at.label('observed_at'))
    conditions=[]
    if view in ('active','seen'):
        conditions=[table.c.revoked_at.is_(None),table.c.idle_expires_at>at,table.c.expires_at>at]
    total=session.scalar(select(func.count()).select_from(table).where(*conditions)) or 0
    observed=table.c.last_seen_at if view=='seen' else table.c.issued_at
    if after:
        try:
            stamp,identity=index._position(owner,VIEWS[view],after)
            if stamp is None:raise ValueError()
        except ValueError:raise HTTPException(422,detail='Cursor legado incompatível; volte à primeira página.') from None
        selected=selected.where(tuple_(observed,table.c.id)<tuple_(stamp,identity))
    rows=list(session.execute(selected.where(*conditions).order_by(observed.desc(),table.c.id.desc()).limit(limit+1)).mappings())
    more=len(rows)>limit;rows=rows[:limit];principal=main_principal(request)
    items=hydrate(session.connection(),rows,view,user_id=principal['id'],session_id=request.state.console_session_id)
    return dict(items=items,total=total,page_size=limit,has_more=more,truncated=more,
        next_cursor=index._cursor(owner,VIEWS[view],rows[-1]) if more else None)


def configure_reader(engine,*,promote=False,demote=False):
    from app import console_sessions_gate
    return console_sessions_gate.configure_reader(engine,promote=promote,demote=demote)
