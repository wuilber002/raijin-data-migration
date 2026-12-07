"""Finite original-table session comparison, outside HTTP and Root's lock.

PK ranges prove all four memberships, including stale/deleted IDs in gaps;
comparing only IN(raw_ids) would incorrectly approve orphan derived rows.
Only anonymous ordering/expiry evidence is read, never session secrets.
"""
import time

from fastapi.encoders import jsonable_encoder
from sqlalchemy import event,select,text

from app import console_sessions_read_model as reader,console_session_navigation as nav
from app import console_observability_navigation as index,console_read_facts as facts
from app.console_observability_details_gate import _writer,_flag

SECONDS=30
MAX_BYTES=16*1024*1024
PAGE=100


def _ready(connection,current):
    from app import console_read_models as rm
    if (not nav.ready(connection,current) or current['state']!='SHADOW' or not current['capture_enabled']
            or current['consecutive_failures'] or rm.capture_namespace.pending(connection,current['tenant_id'])
            or rm.event_recovery.pending(connection,current['tenant_id'])):
        raise rm.ProjectionUnavailable('Aguarde a consolidação antes de comparar as sessões.')


def _membership(row,at):
    stamp=facts.timestamp
    active=bool(row['revoked_at'] is None and row['idle_expires_at'] is not None
        and row['expires_at'] is not None and min(stamp(row['idle_expires_at']),stamp(row['expires_at']))>at)
    historical=bool(row['revoked_at'] is not None or row['idle_expires_at'] is not None and stamp(row['idle_expires_at'])<=at
        or row['expires_at'] is not None and stamp(row['expires_at'])<=at)
    state='ACTIVE' if active else 'HISTORY' if historical else 'UNKNOWN'
    selected=[(nav.ALL,row['issued_at'])]
    if historical:selected.append((nav.HISTORY,row['issued_at']))
    if active:selected.extend(((nav.ACTIVE,row['issued_at']),(nav.SEEN,row['last_seen_at'])))
    return {category:(row['id'],stamp(observed),state) for category,observed in selected},active,historical


def configure_reader(engine,*,promote=False,demote=False):
    from app import main,console_read_models as rm,console_read_panels as panels
    from app.console_generation_admin import admitted
    rm.generation_context.require_active()
    if promote and demote:raise ValueError('Choose promotion or rollback')
    with admitted(engine):
        if demote:
            with _writer(engine) as connection:
                if not rm._lock(connection):raise rm.ProjectionUnavailable('Consolidador ocupado.')
                _flag(connection,rm.state(connection),reader.FAMILY,False)
            return dict(family=reader.FAMILY,scope_id=0,enabled=False)
        deadline=time.monotonic()+SECONDS;used=0;checked=0;matches=True
        def budget(value=None):
            nonlocal used
            if value is not None:used+=len(rm.dumps(jsonable_encoder(value)).encode('utf-8'))
            if time.monotonic()>deadline or used>MAX_BYTES:
                raise rm.ProjectionUnavailable('Orçamento da comparação de sessões excedido; nenhuma leitura promovida.')
        table=main.ConsoleSession.__table__
        names=('id','issued_at','last_seen_at','revoked_at','idle_expires_at','expires_at')
        totals=dict(session_total=0,active_sessions=0,historical_sessions=0)
        with panels._comparison_transaction(engine) as connection:
            if connection.dialect.name=='postgresql':
                connection.execute(text('SET TRANSACTION READ ONLY'))
                connection.execute(text("SET LOCAL statement_timeout='3s'"))
                connection.execute(text("SET LOCAL lock_timeout='500ms'"))
                connection.execute(text('SET LOCAL max_parallel_workers_per_gather=0'))
            current=rm.state(connection);_ready(connection,current);at=rm.now();lower=0
            def guard(_c,_cur,sql,*_args):
                budget()
                if sql.lstrip().lower().startswith(('insert ','update ','delete ','alter ','create ','drop ')):
                    raise RuntimeError('Session reference attempted a write')
            event.listen(connection,'before_cursor_execute',guard)
            try:
                while True:
                    original=list(connection.execute(select(*(table.c[name] for name in names)).where(table.c.id>lower)
                        .order_by(table.c.id).limit(PAGE)).mappings())
                    budget(original);checked+=len(original)
                    upper=original[-1]['id'] if original else None
                    expected={category:[] for category in nav.CATEGORIES}
                    for row in original:
                        membership,active,historical=_membership(row,at)
                        for category,value in membership.items():expected[category].append(value)
                        totals['session_total']+=1;totals['active_sessions']+=int(active);totals['historical_sessions']+=int(historical)
                    for category in nav.CATEGORIES:
                        query=select(index.rows.c.origin_id,index.rows.c.entity_id,index.rows.c.observed_at,
                            index.rows.c.state,index.rows.c.visible,index.rows.c.record_kind).where(
                            index.rows.c.tenant_id==current['tenant_id'],index.rows.c.category==category,index.rows.c.origin_id>lower)
                        if upper is not None:query=query.where(index.rows.c.origin_id<=upper)
                        actual=list(connection.execute(query.order_by(index.rows.c.origin_id).limit(PAGE+1)))
                        budget(actual and [list(row) for row in actual])
                        rows=[(row.origin_id,facts.timestamp(row.observed_at),row.state) for row in actual]
                        if rows!=expected[category] or any(row.entity_id!=row.origin_id or not row.visible
                                or row.record_kind!='SESSION' for row in actual):matches=False
                    if not matches or upper is None:break
                    lower=upper
                matches=matches and totals==reader.counts(connection,current)
                budget()
            finally:event.remove(connection,'before_cursor_execute',guard)
        if promote:
            if not matches:raise rm.ProjectionUnavailable('Divergência de sessões; leitura não promovida.')
            with _writer(engine) as connection:
                if not rm._lock(connection):raise rm.ProjectionUnavailable('Consolidador ocupado.')
                latest=rm.state(connection);_ready(connection,latest)
                if (latest['tenant_id'],latest['generation'],latest['version'])!=(current['tenant_id'],current['generation'],current['version']):
                    raise rm.ProjectionUnavailable('A geração/revisão mudou durante a comparação; repita a operação administrativa.')
                _flag(connection,latest,reader.proof_route(latest),True)
                _flag(connection,latest,reader.FAMILY,True)
        return dict(family=reader.FAMILY,scope_id=0,matches=matches,rows_checked=checked,promoted=promote,
            version=current['version'],generation=current['generation'],reference_bytes=used)
