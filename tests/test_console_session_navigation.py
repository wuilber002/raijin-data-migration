"""Session observation is anonymous, bounded and never authorizes a request."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import delete, event, select, text, update

from app import main, console_auth_statistics as stats, console_read_models as rm
from app import console_read_facts as facts, console_observability_navigation as nav
from app import console_session_navigation as sessions
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from queue_migration_checks import database
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


def seed(factory, at, count=1, **changes):
    with factory() as session:
        user=main.ConsoleUser(username='private-user',password_hash='private-password',role='ADMIN')
        session.add(user);session.flush()
        rows=[main.ConsoleSession(user_id=user.id,token_hash=f'private-token-{i}',csrf_hash='private-csrf',
            **dict({'issued_at':at-timedelta(hours=1),'last_seen_at':at,'idle_expires_at':at+timedelta(minutes=1),
                'expires_at':at+timedelta(hours=1)},**changes)) for i in range(count)]
        session.add_all(rows);session.flush();result=[row.id for row in rows];session.commit()
        return result


def indexed(connection,current=None):
    current=current or rm.state(connection)
    return list(connection.execute(select(nav.rows).where(nav.rows.c.tenant_id==current['tenant_id'],
        nav.rows.c.category.in_(sessions.CATEGORIES))).mappings())


def totals(connection):
    current=rm.state(connection)
    return json.loads(connection.scalar(select(rm.cells.c.metrics_json).where(
        rm.cells.c.tenant_id==current['tenant_id'],rm.cells.c.scope_type=='global',rm.cells.c.scope_id==0,
        rm.cells.c.dimension=='auth-window')) or '{}')


@pytest.mark.parametrize('changes,active,history',[
    ({},True,False),({'idle_expires_at':None},False,False),
    ({'revoked_at':True},False,True),({'idle_expires_at':True},False,True),
    ({'expires_at':True},False,True)])
def test_codec_preserves_unknown_vs_history_and_no_identity_material(changes,active,history):
    at=rm.now();changes={key:at if value is True else value for key,value in changes.items()}
    row=dict(issued_at=at,last_seen_at=at,idle_expires_at=at+timedelta(hours=1),
        expires_at=at+timedelta(hours=2),user_id=999,username='private-user',token_hash='private-token',
        csrf_hash='private-csrf',revoke_reason='private-reason')
    row.update(changes)
    result=stats.encode(sessions.KIND,row,at,'owner')
    assert result['session_nav_version']==sessions.VERSION
    assert result['session_active'] is active and result['session_history'] is history
    assert result['auth_values']['session_total']==1
    assert result['auth_values']['historical_sessions']==int(history)
    assert bool(result['auth_values'].get('active_sessions')) is active
    # Timestamps can legitimately contain "999" in the microseconds.
    assert 'private' not in str(result) and 'user_id' not in str(result)
    assert stats.encode(sessions.KIND, dict(row, user_id=1234567), at, 'owner') == result


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_root_expiry_heartbeat_revocation_and_delete_compensate_exactly(backend,request,monkeypatch):
    engine,factory,*_=request.getfixturevalue(backend)
    at=rm.now();monkeypatch.setattr(rm,'now',lambda:at)
    identity=seed(factory,at)[0];settle(engine)
    with engine.connect() as connection:
        assert {row['category'] for row in indexed(connection)}=={sessions.ALL,sessions.ACTIVE,sessions.SEEN}
        assert totals(connection)['active_sessions']==1 and totals(connection)['session_total']==1
        raw=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type==sessions.KIND))
        assert 'private' not in raw
    # Activity moves only the seen ordering, not creation order or total.
    with factory() as session:
        target=session.get(main.ConsoleSession,identity)
        target.last_seen_at=at+timedelta(seconds=30)
        target.idle_expires_at=at+timedelta(minutes=2);session.commit()
    settle(engine)
    with engine.connect() as connection:
        seen=next(row for row in indexed(connection) if row['category']==sessions.SEEN)
        assert facts.timestamp(seen['observed_at'])==at+timedelta(seconds=30)
    # No GET or raw write is needed at equality: the existing Root clock fires.
    at+=timedelta(minutes=2);settle(engine)
    with engine.connect() as connection:
        assert {row['category'] for row in indexed(connection)}=={sessions.ALL,sessions.HISTORY}
        values=totals(connection)
        assert values['session_total']==values['historical_sessions']==1 and values.get('active_sessions',0)==0
    with factory() as session:
        target=session.get(main.ConsoleSession,identity)
        target.revoked_at=at;target.revoke_reason='private-reason';session.commit()
    settle(engine)
    with engine.connect() as connection:assert totals(connection)['historical_sessions']==1
    with factory() as session:
        session.execute(delete(main.ConsoleSession).where(main.ConsoleSession.id==identity));session.commit()
    settle(engine)
    with engine.connect() as connection:
        assert indexed(connection)==[]
        assert all(totals(connection).get(key,0)==0 for key in ('session_total','historical_sessions','active_sessions'))


def test_session_private_failure_retries_tombstone_without_blocking_observability(fixture,monkeypatch):
    engine,factory,project,_=fixture
    identity=seed(factory,rm.now())[0];settle(engine)
    original=sessions.sync
    def failure(*_args):raise ValueError('private failure')
    monkeypatch.setattr(sessions,'sync',failure)
    with factory() as session:
        session.execute(delete(main.ConsoleSession).where(main.ConsoleSession.id==identity));session.commit()
    rm.consume(engine,batch_size=100,budget_seconds=4)
    with engine.connect() as connection:
        current=rm.state(connection)
        assert nav.ready(connection,current) and not sessions.ready(connection,current)
        assert rm.published_payload(connection,'executive',project)['total_files']==3
        jobs=list(connection.execute(select(nav.jobs).where(nav.jobs.c.kind.in_((sessions.KIND,sessions.GUARD)))).mappings())
        assert {row['kind'] for row in jobs if not row['done']}=={sessions.KIND,sessions.GUARD}
        assert all('private' not in str(row) for row in jobs)
    monkeypatch.setattr(sessions,'sync',original)
    with engine.begin() as connection:connection.execute(update(nav.jobs).values(due_at=rm.now()))
    settle(engine)
    with engine.connect() as connection:
        assert sessions.ready(connection,rm.state(connection)) and indexed(connection)==[]


def test_replay_rebuilds_only_session_metadata_and_acknowledges_previous_page(fixture):
    engine,factory,*_=fixture
    identities=seed(factory,rm.now(),count=3);settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        for identity,raw in connection.execute(select(rm.ledger.c.entity_id,rm.ledger.c.payload_json).where(
                rm.ledger.c.entity_type==sessions.KIND)):
            packet=json.loads(raw)
            for key in ('session_nav_version','session_active','session_history','session_issued_at','session_seen_at'):
                packet.pop(key)
            # Simulate a fully modern packet except for the new navigation marker.
            packet['panel_version']=1
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id==current['tenant_id'],
                rm.ledger.c.entity_type==sessions.KIND,rm.ledger.c.entity_id==identity).values(payload_json=rm.dumps(packet)))
        connection.execute(delete(nav.rows).where(nav.rows.c.category.in_(sessions.CATEGORIES)))
        sessions.prepare_upgrade(connection)
        assert not sessions.ready(connection,current)
        statements=[]
        def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',capture)
        try:
            assert facts.replay(connection,current['tenant_id'],1)==1
            assert facts.replay(connection,current['tenant_id'],1)==0
        finally:event.remove(connection,'before_cursor_execute',capture)
        assert not any('from '+table in sql for sql in statements for table in ('objects','console_sessions','console_users'))
        assert connection.scalar(select(facts.checkpoint.c.cursor_id).where(
            facts.checkpoint.c.tenant_id==current['tenant_id'],facts.checkpoint.c.entity_type==sessions.KIND))==identities[0]
    settle(engine)
    with engine.connect() as connection:
        assert sessions.ready(connection,rm.state(connection))
        assert len(indexed(connection))==9
        assert totals(connection)['session_total']==3


def test_upgrade_rewinds_only_capturing_owners_without_raw_reads_or_flag_changes(fixture):
    engine,*_=fixture
    with engine.begin() as connection:
        current=dict(rm.state(connection))
        candidate={**current,'id':2,'tenant_id':'candidate-session','capture_enabled':True}
        connection.execute(rm.control.insert().values(**candidate))
        for owner in (current['tenant_id'],candidate['tenant_id'],'retired-session'):
            for kind in (sessions.KIND,'objects'):
                connection.execute(delete(facts.checkpoint).where(facts.checkpoint.c.tenant_id==owner,
                    facts.checkpoint.c.entity_type==kind))
                connection.execute(facts.checkpoint.insert().values(tenant_id=owner,entity_type=kind,cursor_id=777,done=True))
        controls=list(connection.execute(select(rm.control)));flags=list(connection.execute(select(rm.routes)))
        statements=[]
        def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',capture)
        try:sessions.prepare_upgrade(connection)
        finally:event.remove(connection,'before_cursor_execute',capture)
        for row in connection.execute(select(facts.checkpoint)).mappings():
            if row['tenant_id'] not in (current['tenant_id'],candidate['tenant_id'],'retired-session'):continue
            if row['entity_type'] not in (sessions.KIND,'objects'):continue
            expected=(0,False) if row['entity_type']==sessions.KIND and row['tenant_id']!='retired-session' else (777,True)
            assert (row['cursor_id'],row['done'])==expected
        assert list(connection.execute(select(rm.control)))==controls
        assert list(connection.execute(select(rm.routes)))==flags
        assert len(statements)==1 and statements[0].startswith('update console_read_facts_bootstrap')


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_private_pages_are_readonly_keyset_before_limit_and_reuse_existing_index(backend,request,record_testsuite_property):
    engine,*_=request.getfixturevalue(backend)
    at=rm.now()
    with engine.begin() as connection:
        current=rm.state(connection)
        common=dict(tenant_id=current['tenant_id'],category=sessions.ALL,visible=True,record_kind='SESSION',state='HISTORY')
        connection.execute(nav.rows.insert(),[dict(common,origin_id=i,entity_id=i,observed_at=at)
            for i in range(1,20001)])
        if engine.dialect.name=='postgresql':connection.execute(text('ANALYZE console_observability_navigation'))
    with engine.connect() as connection:
        transaction=connection.begin()
        if engine.dialect.name=='postgresql':connection.execute(text('SET TRANSACTION READ ONLY'))
        current=rm.state(connection);statements=[]
        def capture(_c,_cursor,sql,parameters,*_args):statements.append((sql,parameters))
        event.listen(connection,'before_cursor_execute',capture)
        try:
            first=sessions.select_page(connection,current,sessions.ALL,limit=5)
            second=sessions.select_page(connection,current,sessions.ALL,limit=5,cursor=first['next_cursor'])
        finally:event.remove(connection,'before_cursor_execute',capture)
        assert [row['origin_id'] for row in first['items']]==list(range(20000,19995,-1))
        assert [row['origin_id'] for row in second['items']]==list(range(19995,19990,-1))
        assert not any(word in sql.lower() for sql,_ in statements
            for word in ('count(', 'sum(', 'group by','from console_sessions','from console_users'))
        assert not any(sql.lower().startswith(('insert','update','delete')) for sql,_ in statements)
        if engine.dialect.name=='postgresql':
            queries=[(sql,params) for sql,params in statements
                if 'from console_observability_navigation ' in ' '.join(sql.lower().split())]
            def nodes(plan):
                yield plan
                for child in plan.get('Plans',[]):yield from nodes(child)
            assert len(queries)==2
            for index,(sql,params) in enumerate(queries):
                assert 'offset' not in sql.lower()
                plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql,params).scalar_one()[0]['Plan']
                assert plan['Actual Rows']==6
                assert not any(node['Node Type']=='Seq Scan' for node in nodes(plan))
                assert any(node.get('Index Name')=='ix_obs_navigation_page' for node in nodes(plan))
                assert sum(node.get('Rows Removed by Filter',0) for node in nodes(plan))==0
                record_testsuite_property('session_page_'+str(index)+'_plan',json.dumps(plan,sort_keys=True))
        transaction.rollback()


@pytest.mark.parametrize('damage',['category','generation','tenant','null-date','oversize','candidate','pending'])
def test_page_fences_are_explicit_and_do_not_enqueue_work(fixture,damage):
    engine,factory,*_=fixture
    seed(factory,rm.now(),count=2);settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection);before=list(connection.execute(select(nav.jobs)))
        row=next(row for row in indexed(connection) if row['category']==sessions.ALL)
        category=sessions.ALL;owner=dict(current);token=nav._cursor(current,category,row)
        if damage=='category':category=sessions.ACTIVE
        elif damage in ('generation','tenant'):owner['tenant_id' if damage=='tenant' else damage]='other'
        elif damage=='null-date':token=nav._cursor(current,category,dict(row,observed_at=None))
        elif damage=='oversize':token='A'*2049
        elif damage=='pending':
            connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.entity_type==sessions.KIND).values(done=False))
        error=rm.ProjectionUnavailable if damage in ('pending','generation','tenant') else ValueError
        if damage=='candidate':
            with rm.generation_context.candidate(),pytest.raises(error):
                sessions.select_page(connection,current,category,cursor=token)
        else:
            with pytest.raises(error):sessions.select_page(connection,owner,category,cursor=token)
        assert list(connection.execute(select(nav.jobs)))==before


def test_schema107_is_metadata_only_idempotent_and_keeps_existing_receipts(database):
    from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
    engine=database
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(update(rm.control).values(capture_enabled=True,baseline_complete=True,state='SHADOW'))
        rm._upsert(connection,facts.checkpoint,dict(tenant_id=rm.state(connection)['tenant_id'],
            entity_type=sessions.KIND,cursor_id=42,done=True),('tenant_id','entity_type'),('cursor_id','done'))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=107'))
        before=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        controls=list(connection.execute(select(rm.control)));flags=list(connection.execute(select(rm.routes)))
    statements=[]
    def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<107 ORDER BY version')))==before
        assert list(connection.execute(select(rm.control)))==controls
        assert list(connection.execute(select(rm.routes)))==flags
        current=rm.state(connection)
        assert connection.scalar(select(facts.checkpoint.c.done).where(facts.checkpoint.c.tenant_id==current['tenant_id'],
            facts.checkpoint.c.entity_type==sessions.KIND)) is False
    assert not any('from '+table in sql or 'join '+table in sql for sql in statements
        for table in ('objects','tasks','events','sources','console_sessions','console_users','console_read_contributions'))


def test_pg_pending_checks_do_not_scan_completed_sessions_or_other_pending_families(pipeline_postgres,record_testsuite_property):
    engine,*_=pipeline_postgres
    at=rm.now()
    with engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(delete(nav.jobs).where(nav.jobs.c.kind.in_((sessions.KIND,'source'))))
        connection.execute(nav.jobs.insert(),[dict(nav._job(current,kind,identity,at),done=done)
            for kind,done in ((sessions.KIND,True),('source',False)) for identity in range(1,20001)])
        connection.execute(text('ANALYZE console_observability_navigation_jobs'))
    queries=[]
    def capture(_c,_cur,sql,parameters,*_args):queries.append((sql,parameters))
    with engine.connect() as connection:
        event.listen(connection,'before_cursor_execute',capture)
        try:
            assert sessions.pending(connection,current) is False
            assert nav.ready(connection,current) is False  #20k OTHER pending jobs.
        finally:event.remove(connection,'before_cursor_execute',capture)
        def nodes(plan):
            yield plan
            for child in plan.get('Plans',[]):yield from nodes(child)
        checked=0
        for sql,parameters in queries:
            if 'console_observability_navigation_jobs' not in sql or 'done' not in sql:continue
            if 'identity_id IN' in sql:continue  #Three fixed replay PKs.
            plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql,parameters).scalar_one()[0]['Plan']
            record_testsuite_property('session_pending_plan_'+str(checked),json.dumps(plan,sort_keys=True))
            assert not any(node['Node Type']=='Seq Scan' for node in nodes(plan)),json.dumps(plan,sort_keys=True)
            assert sum(node.get('Rows Removed by Filter',0) for node in nodes(plan))==0
            assert any(node.get('Index Name')=='ix_obs_navigation_pending_kind' for node in nodes(plan))
            checked+=1
        assert checked==2
    with engine.begin() as connection:
        connection.execute(delete(nav.jobs).where(nav.jobs.c.kind=='source'))
        assert nav.ready(connection,current) is True
        # Even an unsupported future pending kind remains fail-closed; do
        # not solve the seek by silently whitelisting only current job kinds.
        nav._enqueue(connection,current,'future_kind',1,at)
        assert nav.ready(connection,current) is False


def test_schema106_adds_pending_seek_but_a_receipted107_missing_index_is_not_repaired(database):
    from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION,ProductionMigrationError
    engine=database
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=107'))
        nav.PENDING_INDEX.drop(connection)
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:nav.PENDING_INDEX.drop(connection)
    with pytest.raises(ProductionMigrationError,match='navigation schema'):
        migrate(engine,main.Base.metadata)
    with engine.connect() as connection:
        from sqlalchemy import inspect
        assert nav.PENDING_INDEX.name not in {row['name'] for row in inspect(connection).get_indexes(nav.jobs.name)}
