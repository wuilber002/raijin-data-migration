"""Explicit paged monitor rollout without enabling the rich queue reader."""
import json

import pytest
from fastapi import HTTPException
from sqlalchemy import delete, event, select, update
from sqlalchemy.orm import Session, sessionmaker

from app import main, maintenance, console_read_models as rm, console_read_panels as panels
from app import console_restore_monitor as monitor
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_restore_monitor import seed, promote as promote_queue
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('tenant', [None, 'shadow'])
def test_monitor_reuses_ready_flags_across_sort_expiry_and_counts(tenant):
    from sqlalchemy.dialects import postgresql
    sql = str(monitor.navigation(None, tenant).select().compile(dialect=postgresql.dialect()))
    assert 'monitor_flags AS MATERIALIZED' in sql
    assert sql.count(' AS ready,') == 1
    assert sql.count('monitor_flags.ready') >= 3
    assert 'FROM objects' not in sql


@pytest.mark.parametrize('scope', ['project', 'global'])
def test_gate_compares_all_waves_and_enables_only_monitor(fixture, scope):
    engine, factory, project, source = fixture
    waves = seed(factory, source)
    settle(engine)
    identity = project if scope == 'project' else 0
    before = panels.configure_reader(engine, monitor.READER, identity)
    assert before['matches'] and before['monitor_waves_checked'] == len(waves)
    with engine.connect() as c:
        assert not rm.route_enabled(c, monitor.READER, identity)
        assert not monitor.approved(c, rm.state(c), identity, independent=True)
    result = panels.configure_reader(engine, monitor.READER, identity, promote=True)
    assert result['promoted'] and result['matches']
    statements = []
    def capture(_c, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        with factory() as session:
            response = main.restore_monitor(session=session, project_id=project)
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert response['read_model']['availability'] == 'AVAILABLE'
    assert response['total_items'] == 4
    page_sql, = [sql for sql in statements if 'monitor_page as' in sql]
    assert 'left outer join' in page_sql and 'payload_json' in page_sql and 'as pending' in page_sql
    assert sum('payload_json' in sql for sql in statements) == 1
    assert not any(token in sql for sql in statements for token in (
        'from objects', 'join objects', 'from tasks', 'from events', 'from transfer_queue_items',
        'from console_read_cells', 'from console_read_contributions'))
    assert not any(sql.startswith(('insert ', 'update ', 'delete ', 'create ', 'alter ')) for sql in statements)
    with engine.connect() as c:
        assert not rm.route_enabled(c, 'transfer-queue', identity)
        assert not monitor.approved(c, rm.state(c), identity)  # No queue proof fabricated.


def test_independent_off_overrides_queue_on_without_altering_queue(fixture):
    engine, factory, project, source = fixture
    seed(factory, source); settle(engine); promote_queue(engine, 0)
    panels.configure_reader(engine, monitor.READER, 0, promote=True)
    panels.configure_reader(engine, monitor.READER, project, demote=True)
    with factory() as session:
        assert 'read_model' not in main.restore_monitor(session=session, project_id=project)
    with engine.connect() as c:
        assert rm.route_enabled(c, 'transfer-queue', project, fallback_global=True)
        assert rm.route_enabled(c, monitor.READER, 0)
        assert not rm.route_enabled(c, monitor.READER, project, fallback_global=True)


def test_project_promotion_survives_global_monitor_demotion(fixture):
    engine, factory, project, source = fixture
    seed(factory, source); settle(engine)
    panels.configure_reader(engine, monitor.READER, project, promote=True)
    panels.configure_reader(engine, monitor.READER, 0, demote=True)
    with factory() as session:
        assert main.restore_monitor(session=session, project_id=project)['read_model']['availability'] == 'AVAILABLE'
    with engine.connect() as connection:
        current = rm.state(connection)
        assert monitor.reader_policy(connection, current, project) == (True, True)
        assert monitor.reader_policy(connection, current, 0) == (False, True)
        assert monitor.approved(connection, current, project, independent=True)
        assert not rm.route_enabled(connection, 'transfer-queue', project, fallback_global=True)


def test_old_queue_proof_cannot_certify_independent_flag(fixture):
    engine, factory, project, source = fixture
    seed(factory, source); settle(engine); promote_queue(engine, project)
    with engine.begin() as c:
        current = rm.state(c)
        c.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current), route=monitor.READER,
            scope_id=project, enabled=True, verified_version=current['version'], verified_at=rm.now()))
    with factory() as session, pytest.raises(HTTPException) as failed:
        main.restore_monitor(session=session, project_id=project)
    assert failed.value.status_code == 503


@pytest.mark.parametrize('damage', ['missing', 'wrong-generation', 'divergent', 'navigation', 'pending'])
def test_incomplete_or_divergent_monitor_never_promotes_a_prefix(fixture, damage):
    engine, _factory, project, source = fixture
    waves = seed(_factory, source); settle(engine)
    with engine.begin() as c:
        current = rm.state(c)
        key = (rm.snapshots.c.scope_type == monitor.SCOPE, rm.snapshots.c.scope_id == waves[-1])
        if damage == 'missing': c.execute(delete(rm.snapshots).where(*key))
        elif damage == 'wrong-generation': c.execute(update(rm.snapshots).where(*key).values(generation='f'*32))
        elif damage == 'divergent':
            value = json.loads(c.scalar(select(rm.snapshots.c.payload_json).where(*key)))
            value['total_bytes'] += 1
            c.execute(update(rm.snapshots).where(*key).values(payload_json=json.dumps(value)))
        elif damage == 'navigation':
            c.execute(delete(rm.facts.facts).where(rm.facts.facts.c.tenant_id == current['tenant_id'],
                rm.facts.facts.c.entity_type == monitor.NAV_TASKS, rm.facts.facts.c.wave_id == waves[2]))
        else:
            rm.enqueue(c, current, 'waves', waves[-1])
    with pytest.raises(rm.ProjectionUnavailable):
        panels.configure_reader(engine, monitor.READER, project, promote=True)
    with engine.connect() as c:
        assert not rm.route_enabled(c, monitor.READER, project)
        assert not monitor.approved(c, rm.state(c), project, independent=True)
        assert c.execute(select(maintenance.operations)).first() is None


def test_gate_checks_beyond_first_reference_page_and_fails_closed(fixture):
    engine, factory, project, source = fixture
    with factory() as session:
        waves = []
        for number in range(27):
            wave = main.Wave(source_id=source, name=f'monitor-page-{number}', status='COMPLETED',
                max_bytes=1024, restore_days=3, restore_tier='BULK', planned_restore_at=rm.now())
            session.add(wave)
            session.flush()
            waves.append(wave.id)
        session.commit()
    settle(engine, max_turns=500)
    before = panels.configure_reader(engine, monitor.READER, project)
    assert before['matches'] and before['waves_checked'] == len(waves)
    with engine.begin() as connection:
        key = (rm.snapshots.c.scope_type == monitor.SCOPE, rm.snapshots.c.scope_id == waves[-1])
        value = json.loads(connection.scalar(select(rm.snapshots.c.payload_json).where(*key)))
        value['total_bytes'] += 1
        connection.execute(update(rm.snapshots).where(*key).values(payload_json=json.dumps(value)))
    with pytest.raises(rm.ProjectionUnavailable):
        panels.configure_reader(engine, monitor.READER, project, promote=True)
    with engine.connect() as connection:
        assert not rm.route_enabled(connection, monitor.READER, project)
        assert not monitor.approved(connection, rm.state(connection), project, independent=True)


@pytest.mark.parametrize('budget', ['time', 'bytes'])
def test_gate_budget_exhaustion_does_not_publish_a_proof(fixture, monkeypatch, budget):
    engine, factory, project, source = fixture
    seed(factory, source); settle(engine)
    original = monitor.compare
    def limited(connection, current, identity):
        return original(connection, current, identity, **(
            {'budget_seconds': 1e-9} if budget == 'time' else {'max_bytes': 1024}))
    monkeypatch.setattr(monitor, 'compare', limited)
    with pytest.raises(rm.ProjectionUnavailable):
        panels.configure_reader(engine, monitor.READER, project, promote=True)
    with engine.connect() as connection:
        assert not rm.route_enabled(connection, monitor.READER, project)
        assert not monitor.approved(connection, rm.state(connection), project, independent=True)
        assert connection.execute(select(maintenance.operations)).first() is None


def test_reader_keeps_old_point_marked_stale_and_missing_is_not_zero(fixture):
    engine, factory, project, source = fixture
    waves = seed(factory, source); settle(engine)
    panels.configure_reader(engine, monitor.READER, project, promote=True)
    with engine.begin() as c:
        current = rm.state(c)
        c.execute(update(rm.control).where(rm.control.c.id == 1).values(consecutive_failures=1))
    with factory() as session:
        value = main.restore_monitor(session=session, project_id=project)
    assert value['read_model']['availability'] == 'STALE'
    assert 'CONSOLIDATION_ERROR' in value['read_model']['reason_codes']
    with engine.begin() as c:
        c.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == monitor.SCOPE,
            rm.snapshots.c.scope_id == waves[-1]))
    with factory() as session, pytest.raises(HTTPException) as failed:
        main.restore_monitor(session=session, project_id=project)
    assert failed.value.status_code == 503


@pytest.mark.parametrize('failure', ['maintenance', 'interrupted', 'partial-scope'])
def test_gate_is_admitted_atomic_and_requires_full_coverage(fixture, monkeypatch, failure):
    engine, factory, project, source = fixture
    seed(factory, source); settle(engine)
    expected = rm.ProjectionUnavailable
    if failure == 'maintenance': maintenance.enter(engine, actor='test', reason='test')
    elif failure == 'partial-scope':
        monkeypatch.setattr(rm.scopes, 'covers_reader', lambda *_a: False)
    else:
        expected = RuntimeError
        def interrupted(*_a, **_kw):
            raise RuntimeError('interrupted reference')
        monkeypatch.setattr(monitor, 'compare', interrupted)
    with pytest.raises(expected):
        panels.configure_reader(engine, monitor.READER, project, promote=True)
    with engine.connect() as c:
        assert not rm.route_enabled(c, monitor.READER, project)
        assert not monitor.approved(c, rm.state(c), project, independent=True)
        assert c.execute(select(maintenance.operations)).first() is None


def test_independent_gate_on_postgres_with_readonly_http(pricing_postgres, monkeypatch):
    engine=pricing_postgres
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    main.Base.metadata.create_all(engine)
    with engine.begin() as c:
        maintenance.locked_control(c); rm.install(c)
    with factory() as session:
        session.add(main.RuntimeSettings(id=1))
        project=main.MigrationProject(name='monitor independent pg');session.add(project);session.flush()
        source=main.Source(name='monitor independent source',s3_bucket='dummy',aws_region='us-east-1',
            destination_bucket='dummy',migration_project_id=project.id)
        session.add(source);session.commit();identity=project.id;source_id=source.id
    waves=seed(factory,source_id)
    with factory() as session:
        expected=main.restore_monitor(session=session,project_id=identity)['items']
    rm.start_bootstrap(engine);settle(engine)
    result=panels.configure_reader(engine,monitor.READER,identity,promote=True)
    assert result['matches'] and result['waves_checked']==len(waves)
    with engine.connect() as c:
        transaction=c.begin();c.exec_driver_sql('SET TRANSACTION READ ONLY')
        with Session(bind=c,join_transaction_mode='rollback_only') as session:
            actual=main.restore_monitor(session=session,project_id=identity)
            assert actual['items']==expected and actual['read_model']['availability']=='AVAILABLE'
            assert not session.new and not session.dirty
        assert not rm.route_enabled(c,'transfer-queue',identity)
        transaction.rollback()
    # A project-only rollout must not wake the global Queue. A global
    # independent rollout must work even without promoting transfer-queue.
    with engine.connect().execution_options(isolation_level='AUTOCOMMIT') as listener:
        listener.exec_driver_sql('LISTEN raijin_console_change')
        def publish(rollback=False):
            with engine.connect() as c:
                tx = c.begin()
                rm._notify_publication(c, monitor.SCOPE, waves[0], result['version'])
                tx.rollback() if rollback else tx.commit()
            return [json.loads(n.payload) for n in listener.connection.driver_connection.notifies(timeout=.15)]
        assert publish() == []
        assert panels.configure_reader(engine, monitor.READER, 0, promote=True)['matches']
        assert publish(rollback=True) == []
        messages = publish()
        assert len(messages) == 1
        message, = messages
        assert message['family'] == 'restore-monitor' and message['topics'] == ['queue']
        assert message['migration_project_id'] is message['source_id'] is message['wave_id'] is None
        # Exercise the actual authenticated HTTP handler against the same
        # persisted reader; no principal or data dependency is bypassed.
        from datetime import timedelta
        from fastapi.testclient import TestClient
        from app.web_auth import load_web_auth_settings
        monkeypatch.setattr(main, 'SessionLocal', factory)
        monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
            'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
            'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
        with factory.begin() as session:
            user = main.ConsoleUser(username='monitor-viewer', role='VIEWER',
                password_hash='unused', must_change_password=False)
            session.add(user); session.flush()
            session.add(main.ConsoleSession(user_id=user.id,
                token_hash=main.hash_opaque_token('monitor-test-token'),
                csrf_hash=main.hash_opaque_token('csrf'),
                idle_expires_at=main.utcnow()+timedelta(hours=1),
                expires_at=main.utcnow()+timedelta(hours=1)))
        client = TestClient(main.app)
        path = '/api/restore-monitor?managed_read=true&page=1&limit=5'
        assert client.get(path).status_code == 401
        client.cookies.set(main.CONSOLE_SESSION_COOKIE, 'monitor-test-token')
        response = client.get(path)
        assert response.status_code == 200, response.text
        assert response.json()['project_id'] is None
        assert response.json()['read_model']['availability'] in ('AVAILABLE', 'STALE')
        assert [row['wave_id'] for row in response.json()['items']] == [row['wave_id'] for row in expected]
        with factory.begin() as session:
            session.get(main.ConsoleUser, user.id).enabled = False
        assert client.get(path).status_code == 401
        client.close()
        panels.configure_reader(engine, monitor.READER, 0, demote=True)
        assert publish() == []
        listener.exec_driver_sql('UNLISTEN raijin_console_change')
