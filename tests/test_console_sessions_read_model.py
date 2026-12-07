"""Session readers/gate have bounded observational access, not auth authority."""
from datetime import timedelta
from types import SimpleNamespace
import runpy

import pytest
from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from sqlalchemy import delete,event,select,text,update

from app import main,console_read_models as rm,console_read_panels as panels
from app import console_sessions_read_model as reader,console_sessions_gate as gate
from app import console_session_navigation as nav,console_observability_navigation as index
from test_console_session_navigation import seed,totals
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


def request_for(factory,identity):
    with factory() as session:user=session.get(main.ConsoleSession,identity).user_id
    return SimpleNamespace(state=SimpleNamespace(console_principal={'id':user,'role':'ADMIN'},console_session_id=identity))


def approve(engine):
    value=reader.configure_reader(engine,promote=True)
    assert value['matches'] and value['promoted']
    return value


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_pages_match_legacy_contract_totals_and_no_raw_scans_or_secrets(backend,request):
    engine,factory,*_=request.getfixturevalue(backend);at=rm.now()
    identities=seed(factory,at,count=12);req=request_for(factory,identities[0])
    with factory() as session:
        for identity in identities[:7]:
            row=session.get(main.ConsoleSession,identity);row.revoked_at=at;row.revoke_reason='admin_revoked'
        session.commit()
    settle(engine)
    with factory() as session:
        original=jsonable_encoder(main.console_list_sessions(req,session=session,active_only=True))
        history=jsonable_encoder(main.console_session_history(req,session=session,page=1,page_size=5))
        seen=jsonable_encoder(main.console_active_sessions(req,session=session))
    assert approve(engine)['rows_checked']==12
    statements=[]
    def observe(_c,_cur,sql,*_args):statements.append(' '.join(sql.lower().split()))
    with factory() as session:
        event.listen(engine,'before_cursor_execute',observe)
        try:
            actual=reader.read(session,req,'active',limit=3)
            second=reader.read(session,req,'active',limit=3,after=actual['next_cursor'])
            hist=reader.read(session,req,'history',page=1,page_size=5)
            seen_result=reader.read(session,req,'seen',limit=20)
            legacy=reader.read(session,req,'active')
        finally:event.remove(engine,'before_cursor_execute',observe)
        if backend=='pipeline_postgres':
            assert session.connection().get_isolation_level()=='REPEATABLE READ'
            assert session.scalar(text('SHOW transaction_read_only'))=='on'
    # Creation timestamps deliberately tie: ID is the stable tiebreaker.
    assert sorted(actual['items']+second['items'],key=lambda row:row['id'])==sorted(legacy,key=lambda row:row['id'])
    assert actual['total']==second['total']==5 and actual['has_more'] and not second['has_more']
    assert sorted(map(rm.dumps,jsonable_encoder(legacy)))==sorted(map(rm.dumps,original))
    assert jsonable_encoder(seen_result['items'])==seen
    assert {key:hist[key] for key in ('page','page_size','total','total_pages','truncated')}=={
        key:history[key] for key in ('page','page_size','total','total_pages','truncated')}
    assert sorted(row['id'] for row in hist['items'])==sorted(row['id'] for row in history['items'])
    assert all(value not in ' '.join(statements) for value in ('token_hash','csrf_hash','count(','sum(','group by'))
    # SQLite's compiler renders a bound OFFSET0 for every LIMIT, not a skip
    # into history. PostgreSQL must use keyset predicates with no OFFSET.
    if backend=='pipeline_postgres':assert not any(' offset ' in sql for sql in statements)
    assert not any(sql.startswith(('insert ','delete ','update ')) for sql in statements)
    raw=[sql for sql in statements if 'from console_sessions ' in sql]
    assert len(raw)==5 and all('console_sessions.id in (' in sql for sql in raw)
    assert not any('from objects ' in sql or 'from console_auth_audit_events ' in sql for sql in statements)


def test_history_retains_ten_pages_limit_and_legacy_large_lists_are_not_silently_truncated(fixture):
    engine,factory,*_=fixture;at=rm.now();ids=seed(factory,at,count=53);req=request_for(factory,ids[0])
    with factory() as session:
        session.execute(update(main.ConsoleSession).values(revoked_at=at));session.commit()
    settle(engine);approve(engine)
    with factory() as session:
        value=reader.read(session,req,'history',page=10,page_size=5)
        assert value['total']==53 and value['total_pages']==10 and value['page']==10 and value['truncated']
        assert len(value['items'])==5 and value['has_more']
    # Counter gate refusal must not fetch101 raw sessions to manufacture a list.
    from app.console_read_models import cells
    with engine.begin() as connection:
        current=rm.state(connection);values=totals(connection);values['session_total']=101
        connection.execute(update(cells).where(cells.c.tenant_id==current['tenant_id'],cells.c.dimension=='auth-window')
            .values(metrics_json=rm.dumps(values)))
    with factory() as session,pytest.raises(HTTPException) as error:
        reader.read(session,req,'all')
    assert error.value.status_code==409 and 'limit' in error.value.detail


@pytest.mark.parametrize('damage',['missing-proof','new-generation','repair','missing-raw','negative-counter','oversize-counter','cursor'])
def test_unavailable_is_explicit_no_fallback_or_request_enrollment(fixture,damage):
    engine,factory,*_=fixture;ids=seed(factory,rm.now(),count=3);req=request_for(factory,ids[0]);settle(engine);approve(engine)
    with factory() as session:first=reader.read(session,req,'active',limit=1)
    with engine.begin() as connection:
        current=rm.state(connection)
        if damage=='missing-proof':connection.execute(delete(rm.routes).where(rm.routes.c.route==reader.proof_route(current)))
        elif damage=='new-generation':connection.execute(update(rm.control).where(rm.control.c.id==1).values(generation=str(__import__('uuid').uuid4())))
        elif damage=='repair':
            connection.execute(index.jobs.insert().values(tenant_id=current['tenant_id'],kind=nav.KIND,identity_id=ids[0],
                cursor_id=0,phase=0,done=False,queued_at=rm.now(),due_at=rm.now(),attempts=0))
        elif damage=='missing-raw':connection.execute(delete(main.ConsoleSession).where(main.ConsoleSession.id==ids[-1]))
        elif damage in ('negative-counter','oversize-counter'):
            values=totals(connection);values['active_sessions']=-1
            connection.execute(update(rm.cells).where(rm.cells.c.tenant_id==current['tenant_id'],rm.cells.c.dimension=='auth-window')
                .values(metrics_json=' '*8193 if damage=='oversize-counter' else rm.dumps(values)))
        before=list(connection.execute(select(index.jobs)));inbox=list(connection.execute(select(rm.changes)))
    with factory() as session,pytest.raises(HTTPException) as error:
        reader.read(session,req,'active',limit=2,after='bad' if damage=='cursor' else '')
    assert error.value.status_code==(422 if damage=='cursor' else 503)
    with engine.connect() as connection:
        assert list(connection.execute(select(index.jobs)))==before
        assert list(connection.execute(select(rm.changes)))==inbox


@pytest.mark.parametrize('damage',['orphan-gap','orphan-tail','timestamp','counter','entity','invisible','kind'])
def test_independent_gate_rejects_membership_or_counter_damage_including_deleted_id_gaps(fixture,damage):
    engine,factory,*_=fixture;ids=seed(factory,rm.now(),count=3);settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        if damage=='orphan-gap':
            # Keep a ghost in the derived index while removing the raw middle
            # row; validating IN(raw_ids) would miss it completely.
            connection.execute(delete(main.ConsoleSession).where(main.ConsoleSession.id==ids[1]))
            connection.execute(delete(rm.changes))
        elif damage=='orphan-tail':
            connection.execute(delete(main.ConsoleSession).where(main.ConsoleSession.id==ids[-1]))
            connection.execute(delete(rm.changes))
        elif damage=='counter':
            values=totals(connection);values['session_total']+=1
            connection.execute(update(rm.cells).where(rm.cells.c.tenant_id==current['tenant_id'],rm.cells.c.dimension=='auth-window')
                .values(metrics_json=rm.dumps(values)))
        else:
            changes={'timestamp':dict(observed_at=rm.now()),'entity':dict(entity_id=999),
                'invisible':dict(visible=False),'kind':dict(record_kind='TASK')}[damage]
            connection.execute(update(index.rows).where(index.rows.c.tenant_id==current['tenant_id'],
                index.rows.c.category==nav.ALL,index.rows.c.origin_id==ids[0]).values(**changes))
    value=reader.configure_reader(engine)
    assert not value['matches']
    with pytest.raises(rm.ProjectionUnavailable,match='Divergência'):reader.configure_reader(engine,promote=True)
    with engine.connect() as connection:assert not rm.route_enabled(connection,reader.FAMILY,0)


def test_gate_is_budgeted_and_rollback_is_independent(fixture,monkeypatch):
    engine,factory,*_=fixture;seed(factory,rm.now(),count=2);settle(engine)
    approve(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        gate._flag(connection,current,'observability-details',True)
    assert reader.configure_reader(engine,demote=True)['enabled'] is False
    with engine.connect() as connection:assert rm.route_enabled(connection,'observability-details',0)
    monkeypatch.setattr(gate,'MAX_BYTES',1)
    with pytest.raises(rm.ProjectionUnavailable,match='Orçamento'):reader.configure_reader(engine,promote=True)
    with engine.connect() as connection:assert not rm.route_enabled(connection,reader.FAMILY,0)


@pytest.mark.parametrize('action',['validate-panel','promote-panel','demote-panel'])
def test_cli_dispatches_global_sessions_reader(monkeypatch,action):
    cli=runpy.run_path('scripts/console-read-models.py')['main'];observed=[]
    monkeypatch.setitem(cli.__globals__,'engine',object())
    monkeypatch.setattr(panels,'configure_reader',lambda _engine,family,identity,**kwargs:
        observed.append((family,identity,kwargs)) or dict(ok=True))
    monkeypatch.setattr('sys.argv',['console-read-models.py',action,'--panel',reader.FAMILY,'--scope-id','0','--confirm'])
    assert cli()==0
    assert observed==[(reader.FAMILY,0,dict(promote=action=='promote-panel',demote=action=='demote-panel'))]
