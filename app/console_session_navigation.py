"""Anonymous session membership on the existing Root-owned sparse index.

All sessions, two active orderings and history reuse the same page index;
neither tokens nor usernames/auth decisions enter this observational model.
"""
from sqlalchemy import delete,select,tuple_,update

from app import console_read_facts as facts,console_observability_navigation as nav

VERSION=1
KIND='console_sessions'
GUARD='session_guard'
ALL='sessions_all_issued'
ACTIVE='sessions_active_issued'
SEEN='sessions_active_seen'
HISTORY='sessions_history'
CATEGORIES=(ALL,ACTIVE,SEEN,HISTORY)


def sync(connection,current,changes):
    entries={identity:payload for (kind,identity),payload in changes.items() if kind==KIND}
    if not entries:return
    if len(entries)>1000:raise ValueError('Session input page exceeds Root budget')
    connection.execute(delete(nav.rows).where(nav.rows.c.tenant_id==current['tenant_id'],
        nav.rows.c.category.in_(CATEGORIES),nav.rows.c.origin_id.in_(entries)))
    values=[]
    for identity,payload in entries.items():
        if type(identity) is not int or not 0<identity<2**63:raise ValueError('Invalid session identity')
        if payload is None:continue
        if (type(payload.get('session_nav_version')) is not int or payload['session_nav_version']!=VERSION
                or type(payload.get('session_history')) is not bool
                or type(payload.get('session_active')) is not bool
                or payload['session_history'] and payload['session_active']):
            raise ValueError('Session navigation metadata requires bounded replay')
        issued=facts.timestamp(payload.get('session_issued_at'));seen=facts.timestamp(payload.get('session_seen_at'))
        if issued is None or seen is None:raise ValueError('Missing session ordering metadata')
        history=payload['session_history'];active=payload['session_active']
        selected=[(ALL,issued)]
        if history:selected.append((HISTORY,issued))
        if active:selected.extend(((ACTIVE,issued),(SEEN,seen)))
        for category,stamp in selected:
            values.append(dict(tenant_id=current['tenant_id'],category=category,origin_id=identity,entity_id=identity,
                visible=True,observed_at=stamp,record_kind='SESSION',
                state='HISTORY' if history else 'ACTIVE' if active else 'UNKNOWN',
                source_id=None,wave_id=None,attempts=None,failure_count=None,size_bytes=None,progress_bytes=None))
    if values:connection.execute(nav.rows.insert(),values)


def pending(connection,current):
    return connection.execute(select(nav.jobs.c.identity_id).where(nav.jobs.c.tenant_id==current['tenant_id'],
        nav.jobs.c.kind==KIND,nav.jobs.c.done.is_(False)).order_by(nav.jobs.c.identity_id).limit(1)).first() is not None


def finish_guard(connection,current):
    guard=connection.scalar(select(nav.jobs.c.done).where(*nav._key(nav.jobs,current,GUARD,0)))
    if guard is False and not pending(connection,current):
        connection.execute(update(nav.jobs).where(*nav._key(nav.jobs,current,GUARD,0)).values(done=True,error_code=None))
        return True
    return False


def guard_pending(connection,current):
    return connection.scalar(select(nav.jobs.c.done).where(*nav._key(nav.jobs,current,GUARD,0))) is False


def ready(connection,current):
    # facts replay owns metadata upgrade; no second scan of the object ledger.
    checkpoint=connection.scalar(select(facts.checkpoint.c.done).where(facts.checkpoint.c.tenant_id==current['tenant_id'],
        facts.checkpoint.c.entity_type==KIND))
    return bool(current['baseline_complete'] and checkpoint is True and not pending(connection,current)
        and not guard_pending(connection,current))


def prepare_upgrade(connection):
    from app import console_read_models as rm
    owners=select(rm.control.c.tenant_id).where(rm.control.c.id.in_((1,2)),rm.control.c.capture_enabled.is_(True))
    connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.tenant_id.in_(owners),
        facts.checkpoint.c.entity_type==KIND).values(cursor_id=0,done=False))


def select_page(connection,current,category,*,limit=20,cursor=None):
    """Private keyset selection. Public DTOs/gates must additionally fence Root.

    Expiration and revocation are already applied by the Root, not recomputed
    by scanning raw sessions here. Identical timestamps use the unique ID.
    """
    from app import console_read_models as rm
    if category not in CATEGORIES or type(limit) is not int or not 1<=limit<=100:
        raise ValueError('Invalid session page')
    rm.generation_context.require_active()
    nav._owner(connection,current)
    if not ready(connection,current):
        raise rm.ProjectionUnavailable('Navegação de sessões ainda em preparação.')
    position=nav._position(current,category,cursor) if cursor is not None else None
    if position is not None and position[0] is None:raise ValueError('Invalid session page cursor')
    after=tuple_(nav.rows.c.observed_at,nav.rows.c.origin_id)<tuple_(*position) if position else True
    page=list(connection.execute(select(nav.rows.c.origin_id,nav.rows.c.observed_at).where(
        nav.rows.c.tenant_id==current['tenant_id'],nav.rows.c.category==category,
        nav.rows.c.visible.is_(True),after).order_by(nav.rows.c.observed_at.desc(),
        nav.rows.c.origin_id.desc()).limit(limit+1)).mappings())
    more=len(page)>limit
    page=page[:limit]
    return dict(items=page,next_cursor=nav._cursor(current,category,page[-1]) if more else None,truncated=more)
