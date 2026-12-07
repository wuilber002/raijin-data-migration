"""Rollout/session HTTP permissions, transactions and independent comparison."""
from contextlib import contextmanager
from datetime import timedelta
import json
import runpy

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import delete,event,select,text,update
from sqlalchemy.orm import sessionmaker

from app import main,maintenance,console_read_models as rm,console_read_panels as panels
from app import console_sessions_read_model as reader,console_sessions_gate as gate
from app import console_session_navigation as nav
from test_console_sessions_read_model import approve,request_for
from test_console_session_navigation import seed,totals
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres
from test_maintenance_http import http_runtime,client_for


def test_corrupt_counter_shapes_never_become_empty_success_or_unhandled_500(fixture):
    engine,factory,*_=fixture;ids=seed(factory,rm.now(),count=2);req=request_for(factory,ids[0]);settle(engine);approve(engine)
    with engine.connect() as connection:original=totals(connection)
    invalid=['[]','null','true','"private-text"','',json.dumps(dict(original,active_sessions=True)),
        json.dumps(dict(original,active_sessions=1.5)),json.dumps(dict(original,active_sessions=999)),'['*80]
    for value in invalid:
        with engine.begin() as connection:
            current=rm.state(connection)
            connection.execute(update(rm.cells).where(rm.cells.c.tenant_id==current['tenant_id'],
                rm.cells.c.dimension=='auth-window').values(metrics_json=value))
        with factory() as session,pytest.raises(HTTPException) as error:reader.read(session,req,'active',limit=5)
        assert error.value.status_code==503 and 'private-text' not in error.value.detail
    with engine.begin() as connection:
        connection.execute(update(rm.cells).where(rm.cells.c.dimension=='auth-window').values(metrics_json=rm.dumps(original)))
    with factory() as session:assert reader.read(session,req,'active',limit=5)['total']==2


def test_pg_fresh_reader_snapshot_remains_coherent_during_root_publication(pipeline_postgres):
    engine,factory,*_=pipeline_postgres;ids=seed(factory,rm.now(),count=3);req=request_for(factory,ids[0]);settle(engine);approve(engine)
    with factory() as session:
        first=reader.read(session,req,'seen',limit=2)
        assert session.connection().get_isolation_level()=='REPEATABLE READ'
        assert session.scalar(text('SHOW transaction_read_only'))=='on'
        with engine.begin() as writer:
            writer.execute(update(rm.control).where(rm.control.c.id==1).values(version=rm.control.c.version+1))
            writer.execute(update(main.ConsoleUser).values(username='renamed-after-snapshot'))
        second=reader.read(session,req,'seen',limit=2)
        assert second['items']==first['items']
        assert second['read_model']['version']==first['read_model']['version']
    with factory() as session:
        latest=reader.read(session,req,'seen',limit=2)
        assert latest['items'][0]['username']=='renamed-after-snapshot'
        assert latest['read_model']['version']==first['read_model']['version']+1


def test_pg_off_probe_resets_only_its_fresh_readonly_transaction_and_not_inherited_writes(pipeline_postgres):
    engine,factory,*_=pipeline_postgres
    with factory() as session:
        assert reader._enabled(session) is False
        assert not session.in_transaction()
        assert session.connection().get_isolation_level()=='READ COMMITTED'
        assert session.scalar(text('SHOW transaction_read_only'))=='off'
        user=main.ConsoleUser(username='uncommitted',password_hash='unused',role='VIEWER')
        session.add(user);session.flush()
        transaction=session.get_transaction()
        assert reader._enabled(session) is False and session.get_transaction() is transaction
        assert session.get(main.ConsoleUser,user.id).username=='uncommitted'
        session.rollback()


def test_inherited_weaker_read_fails_explicitly_if_root_version_changes_during_hydration(fixture,monkeypatch):
    engine,factory,*_=fixture;ids=seed(factory,rm.now());req=request_for(factory,ids[0]);settle(engine);approve(engine)
    original=reader.hydrate
    def moved(connection,*args,**kwargs):
        result=original(connection,*args,**kwargs)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=rm.control.c.version+1))
        return result
    monkeypatch.setattr(reader,'hydrate',moved)
    with factory() as session,pytest.raises(HTTPException) as error:
        session.execute(select(rm.control.c.id).where(rm.control.c.id==1))
        reader.read(session,req,'active',limit=5)
    assert error.value.status_code==503 and 'revisão' in error.value.detail


def test_comparison_refuses_changed_revision_deadline_maintenance_and_candidate(fixture,monkeypatch):
    engine,factory,*_=fixture;seed(factory,rm.now());settle(engine)
    original=panels._comparison_transaction
    @contextmanager
    def changed_after_snapshot(db):
        with original(db) as connection:yield connection
        with db.begin() as connection:
            connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=rm.control.c.version+1))
    monkeypatch.setattr(panels,'_comparison_transaction',changed_after_snapshot)
    with pytest.raises(rm.ProjectionUnavailable,match='revisão mudou'):approve(engine)
    monkeypatch.setattr(panels,'_comparison_transaction',original)
    monkeypatch.setattr(gate,'SECONDS',-1)
    with pytest.raises(rm.ProjectionUnavailable,match='Orçamento'):approve(engine)
    monkeypatch.setattr(gate,'SECONDS',30)
    with rm.generation_context.candidate(),pytest.raises(ValueError):approve(engine)
    maintenance.enter(engine,actor='test',reason='no administrative rollout')
    with pytest.raises(rm.ProjectionUnavailable,match='manutenção'):approve(engine)
    with engine.connect() as connection:assert not rm.route_enabled(connection,reader.FAMILY,0)


def test_pg_reference_is_readonly_without_root_lock_and_seeks_all_id_ranges(pipeline_postgres,monkeypatch):
    engine,factory,*_=pipeline_postgres;at=rm.now()
    ids=seed(factory,at,count=103);settle(engine)
    original=gate._membership;advanced=False;queries=[]
    def reference(row,stamp):
        nonlocal advanced
        if not advanced:
            advanced=True
            # The original scan must NOT monopolize Root's writer lock. The
            # final writer fence must subsequently refuse this changed version.
            with engine.begin() as writer:
                writer.execute(text("SET LOCAL statement_timeout='2s'"))
                assert rm._lock(writer)
                writer.execute(update(rm.control).where(rm.control.c.id==1).values(version=rm.control.c.version+1))
        return original(row,stamp)
    def capture(connection,_cursor,sql,*_args):
        compact=' '.join(sql.lower().split())
        if 'from console_sessions ' in compact:
            assert connection.exec_driver_sql('SHOW transaction_read_only').scalar_one()=='on'
            queries.append(compact)
    monkeypatch.setattr(gate,'_membership',reference)
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with pytest.raises(rm.ProjectionUnavailable,match='revisão mudou'):approve(engine)
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert advanced and len(queries)==3  #100 +3 +explicit empty-tail proof.
    assert all('console_sessions.id >' in sql and 'limit' in sql for sql in queries)
    assert not any(marker in sql for sql in queries for marker in ('count(','group by',' offset ','token_hash','csrf_hash'))
    with engine.connect() as connection:assert not rm.route_enabled(connection,reader.FAMILY,0)


@pytest.mark.parametrize('options',[['--scope-id','1','--confirm'],['--scope-id','0']])
def test_cli_rejects_invalid_scope_or_missing_confirmation_before_admission(monkeypatch,options):
    cli=runpy.run_path('scripts/console-read-models.py')['main']
    monkeypatch.setattr(panels,'configure_reader',lambda *_a,**_kw:pytest.fail('Unapproved admission'))
    monkeypatch.setattr('sys.argv',['console-read-models.py','promote-panel','--panel',reader.FAMILY,*options])
    with pytest.raises(SystemExit) as error:cli()
    assert error.value.code==2


def test_registered_http_pages_preserve_rbac_csrf_and_raw_authorization(http_runtime):
    engine,_root=http_runtime;factory=sessionmaker(bind=engine,expire_on_commit=False)
    with engine.begin() as connection:rm.install(connection)
    rm.start_bootstrap(engine);settle(engine);approve(engine)
    routes=['/api/admin/sessions?active_only=true&limit=2','/api/admin/active-sessions?limit=2',
        '/api/admin/sessions/history?page=1&page_size=5']
    for path in routes:
        assert TestClient(main.app).get(path).status_code==401
        for role in ('VIEWER','OPERATOR'):assert client_for(role).get(path).status_code==403
    admin=client_for('ADMIN');queries=[]
    def capture(_c,_cur,sql,*_args):queries.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        for path in routes:
            response=admin.get(path)
            assert response.status_code==200,response.text
            value=response.json();assert isinstance(value['items'],list) and len(value['items'])<=5
            assert response.headers['cache-control']=='no-store'
            assert 'x-raijin-read-version' in response.headers
            assert not any(name in response.text for name in ('token_hash','csrf_hash','password_hash'))
        assert admin.get(routes[0]+'&after=bad').status_code==422
        assert admin.get('/api/admin/sessions?limit=101').status_code==422
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert not any(sql.startswith(('insert into console_read','update console_read','delete from console_read')) for sql in queries)
    assert not any('from console_sessions' in sql and any(word in sql for word in ('count(','group by',' offset ')) for sql in queries)
    with factory() as session:
        rows={user.role:(user.id,identity) for identity,user in session.execute(select(main.ConsoleSession.id,main.ConsoleUser)
            .join(main.ConsoleUser,main.ConsoleSession.user_id==main.ConsoleUser.id))}
    own=rows['ADMIN'][1];target=rows['OPERATOR'][1]
    assert admin.post(f'/api/admin/sessions/{own}/revoke').status_code==422
    assert client_for('VIEWER').post(f'/api/admin/sessions/{target}/revoke').status_code==403
    assert admin.post(f'/api/admin/sessions/{target}/revoke',headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    assert admin.post(f'/api/admin/sessions/{target}/revoke').status_code==200
    # Root has not consolidated the revocation. Auth must nevertheless deny
    # the old token immediately, independent of any observational page/flag.
    assert client_for('OPERATOR').get('/api/auth/me').status_code==401


def test_off_paged_adapter_has_complete_navigation_and_cursors_cannot_cross_rollout(fixture):
    engine,factory,*_=fixture;ids=seed(factory,rm.now(),count=6);req=request_for(factory,ids[0]);settle(engine)
    with factory() as session:
        first=main.console_active_sessions(req,session=session,limit=2,after='')
        second=main.console_active_sessions(req,session=session,limit=2,after=first['next_cursor'])
        assert first['total']==second['total']==6
        assert [item['id'] for item in first['items']+second['items']]==list(reversed(ids))[:4]
    approve(engine)
    with factory() as session,pytest.raises(HTTPException) as error:
        main.console_active_sessions(req,session=session,limit=2,after=first['next_cursor'])
    assert error.value.status_code==422
    with factory() as session:derived=main.console_active_sessions(req,session=session,limit=2,after='')
    reader.configure_reader(engine,demote=True)
    with factory() as session,pytest.raises(HTTPException) as error:
        main.console_active_sessions(req,session=session,limit=2,after=derived['next_cursor'])
    assert error.value.status_code==422
