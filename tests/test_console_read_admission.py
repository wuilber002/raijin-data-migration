"""Global slots fence heavy managed reads without starting a background job."""
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, sessionmaker

from test_maintenance_http import http_runtime, client_for  # Initializes isolated API imports.
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import engine
from app import console_read_admission as admission, console_read_panels, main


@pytest.mark.parametrize('path', [
    '/api/admin/auth-security-summary?scope=global',
    '/api/admin/sessions?active_only=true&limit=5',
    '/api/admin/sessions/history?page=1&page_size=5',
    '/api/admin/active-sessions?limit=20',
    '/api/admin/auth-audit?limit=10',
])
def test_admin_session_fallback_waits_for_shared_postgres_slots(pricing_postgres, monkeypatch, path):
    from app import console_sessions_read_model
    from app.web_auth import load_web_auth_settings
    from fastapi.testclient import TestClient
    main.Base.metadata.create_all(pricing_postgres)
    factory = sessionmaker(bind=pricing_postgres, expire_on_commit=False)
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    monkeypatch.setattr(console_sessions_read_model, 'read', lambda *args, **kwargs: None)
    monkeypatch.setattr(console_read_panels, 'read', lambda *args, **kwargs: None)
    monkeypatch.setattr(console_read_panels, 'current', lambda *args, **kwargs: None)
    with factory.begin() as session:
        user = main.ConsoleUser(username='admin', role='ADMIN', password_hash='unused', must_change_password=False)
        session.add(user); session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('ADMIN'),
            csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
    managed = path + '&managed_read=true'
    assert TestClient(main.app).get(managed).status_code == 401
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second:
        assert admission.try_admit(first, 'operations', 1)
        assert admission.try_admit(second, 'operations', 2)
        response = client_for('ADMIN').get(managed)
        assert response.status_code == 202
        assert response.json()['raijin_async_read']['state'] == 'WAITING'
        first.rollback()
        assert client_for('ADMIN').get(managed).status_code == 200
        assert client_for('ADMIN').get(path).status_code == 200


def test_invalid_context_is_never_admitted():
    with pytest.raises(ValueError):
        admission.try_admit(None, 'unrecognized')
    with pytest.raises(ValueError):
        admission.try_admit(None, 'operations', -1)
    with pytest.raises(ValueError):
        admission.try_admit(None, 'operations', True)
    with pytest.raises(ValueError):
        admission.try_admit(None, 'operations', 2**63)


def test_discovery_changes_waits_for_real_shared_slots(pricing_postgres,monkeypatch):
    main.Base.metadata.create_all(pricing_postgres)
    monkeypatch.setattr(main,'source_or_404',lambda *_:object())
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second, Session(pricing_postgres) as request:
        assert admission.try_admit(first,'operations',1)
        assert admission.try_admit(second,'operations',2)
        response=main.source_discovery_changes(7,limit=100,session=request,managed_read=True)
        assert response.status_code==202
        assert b'WAITING' in response.body
        request.rollback()
        first.rollback()
        assert main.source_discovery_changes(7,limit=100,session=request,managed_read=True)==[]
        request.rollback()
        assert main.source_discovery_changes(7,limit=100,session=request,managed_read=False)==[]


@pytest.mark.parametrize('method,managed,state,expected',[
    ('GET','true','57014','DATABASE_READ_CANCELED'),
    ('GET','false','57014',None), ('POST','true','57014',None), ('GET','true','40001',None)])
def test_database_cancellation_is_not_inferred_from_sql_or_mutations(method,managed,state,expected):
    import asyncio
    from app import diagnostic_http
    from sqlalchemy.exc import OperationalError
    original=Exception('statement timeout in query data')
    original.sqlstate=state
    original.diag=SimpleNamespace(message_primary='canceling statement due to user request')
    error=OperationalError('SELECT statement timeout',{},original)
    route=SimpleNamespace(dependant=SimpleNamespace(query_params=[SimpleNamespace(alias='managed_read')]))
    request=SimpleNamespace(method=method,scope={'route':route},query_params={'managed_read':managed},
                            state=SimpleNamespace())
    if expected is None:
        with pytest.raises(OperationalError) as caught:
            asyncio.run(diagnostic_http.database_exception(request,error))
        assert caught.value is error
    else:
        response=asyncio.run(diagnostic_http.database_exception(request,error))
        assert response.headers['X-Raijin-Error-Code']==expected


def test_managed_read_database_deadline_is_not_client_timeout_or_pending(pricing_postgres, monkeypatch):
    from app import diagnostic_http
    from app.web_auth import load_web_auth_settings
    from fastapi.testclient import TestClient
    main.Base.metadata.create_all(pricing_postgres)
    factory = sessionmaker(bind=pricing_postgres, expire_on_commit=False)
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE':'local', 'RAIJIN_WEB_BIND_HOST':'127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    with factory.begin() as session:
        user = main.ConsoleUser(username='test-viewer', role='VIEWER', password_hash='unused', must_change_password=False)
        session.add(user)
        session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('VIEWER'),
            csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
    def expired(session, *_args, **_kwargs):
        assert admission.try_admit(session, 'operations', 0)
        session.execute(text("SET LOCAL statement_timeout='20ms'"))
        session.execute(text('SELECT pg_sleep(0.5) /* private-marker */'))
    monkeypatch.setattr(admission, 'read_projection', expired)
    path='/api/operations?managed_read=true'
    assert TestClient(main.app).get(path).status_code == 401
    client=client_for('VIEWER')
    try:
        response=client.get(path)
        assert response.status_code==503
        assert response.headers['X-Raijin-Error-Code']=='DATABASE_READ_TIMEOUT'
        assert 'raijin_async_read' not in response.json()
        sample=next(item for item in diagnostic_http.snapshot()['samples']
                    if item['request_id']==response.headers['X-Raijin-Request-ID'])
        assert sample['sqlstate']=='57014' and sample['error_code']=='DATABASE_READ_TIMEOUT'
        for marker in ('private-marker','pg_sleep'):
            assert marker not in response.text and marker not in str(sample)
    finally:
        client.close()
    with factory() as session:
        assert admission.try_admit(session,'operations',0)


def test_discovery_changes_http_waits_then_resumes_for_viewer(pricing_postgres, monkeypatch):
    from app.web_auth import load_web_auth_settings
    from fastapi.testclient import TestClient
    main.Base.metadata.create_all(pricing_postgres)
    factory = sessionmaker(bind=pricing_postgres, expire_on_commit=False)
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    with factory.begin() as session:
        user = main.ConsoleUser(username='discovery-viewer', role='VIEWER',
                                password_hash='unused', must_change_password=False)
        session.add(user); session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('VIEWER'),
            csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
        session.add(main.Source(id=7, name='discovery-source', s3_bucket='source',
                                aws_region='us-east-1', destination_bucket='destination'))
    path = '/api/sources/7/discovery-changes?limit=100'
    assert TestClient(main.app).get(path+'&managed_read=true').status_code == 401
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second:
        assert admission.try_admit(first, 'operations', 1)
        assert admission.try_admit(second, 'operations', 2)
        response = client_for('VIEWER').get(path+'&managed_read=true')
        assert response.status_code == 202
        assert response.json()['raijin_async_read']['state'] == 'WAITING'
        assert response.headers['Retry-After'] == '5'
        first.rollback()
        response = client_for('VIEWER').get(path+'&managed_read=true')
        assert response.status_code == 200 and response.json() == []
        assert client_for('VIEWER').get(path).status_code == 200


def test_import_preview_waits_for_real_postgres_slots_before_calculation(pricing_postgres, monkeypatch):
    from app import managed_import_preview
    monkeypatch.setattr(managed_import_preview,'calculate',lambda *_args,**_kwargs:calls.append('compute') or {'result':'ready'})
    payload=main.PrioritizedWaveImport(content='s3://bucket/key',max_bytes=1024,restore_days=3,restore_tier='BULK')
    calls=[]; source=object()
    monkeypatch.setattr(main,'active_source_or_409',lambda *_:source)
    monkeypatch.setattr(main,'require_non_overlapping_source_scope',lambda *_:None)
    monkeypatch.setattr(main.import_discovery,'validate',lambda *_args,**_kwargs:None)
    monkeypatch.setattr(main,'prioritized_wave_import_preview',lambda *_args,**_kwargs:calls.append('compute') or {})
    monkeypatch.setattr(main,'prioritized_wave_import_response',lambda _value:{'result':'ready'})
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second, Session(pricing_postgres) as request:
        assert admission.try_admit(first,'operations',1)
        assert admission.try_admit(second,'operations',2)
        response=main.preview_prioritized_wave_import(7,payload,session=request,managed_read=True)
        assert response.status_code==202 and calls==[]
        with pytest.raises(HTTPException) as invalid:
            main.preview_prioritized_wave_import(-1,payload,session=request,managed_read=True)
        assert invalid.value.status_code==404
        request.rollback()  # the next HTTP admission owns a fresh snapshot
        first.rollback()
        assert main.preview_prioritized_wave_import(7,payload,session=request,managed_read=True)=={'result':'ready'}
        assert calls==['compute']
        request.rollback()
        assert main.preview_prioritized_wave_import(7,payload,session=request,managed_read=False)=={'result':'ready'}


def test_import_preview_http_operator_resumes_after_postgres_admission(pricing_postgres, monkeypatch):
    from app.web_auth import load_web_auth_settings
    main.Base.metadata.create_all(pricing_postgres)
    factory=sessionmaker(bind=pricing_postgres,expire_on_commit=False)
    monkeypatch.setattr(main,'SessionLocal',factory)
    monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE':'local',
        'RAIJIN_WEB_BIND_HOST':'127.0.0.1','RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    with factory.begin() as session:
        user=main.ConsoleUser(username='preview-operator',role='OPERATOR',password_hash='unused',must_change_password=False)
        session.add(user);session.flush()
        session.add(main.ConsoleSession(user_id=user.id,token_hash=main.hash_opaque_token('OPERATOR'),
            csrf_hash=main.hash_opaque_token('csrf'),idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
        session.add(main.Source(id=7,name='http-preview',s3_bucket='bucket',aws_region='us-east-1',
                                destination_bucket='destination'))
        session.flush()
        session.execute(main.ObjectRecord.__table__.insert(),[
            dict(id=i,source_id=7,object_key=f'key-{i}',size_bytes=2,state=main.ObjectState.DISCOVERED)
            for i in range(1288)])
    calls=[]
    original=main.prioritized_wave_import_selection
    def observe(*args,**kwargs):
        calls.append(kwargs.get('preview_only'))
        return original(*args,**kwargs)
    monkeypatch.setattr(main,'prioritized_wave_import_selection',observe)
    path='/api/sources/7/waves/prioritized-import/preview'
    payload={'content':'\n'.join(f's3://bucket/key-{i}' for i in range(1288)),
             'max_bytes':1024,'restore_days':3,'restore_tier':'BULK'}
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second:
        assert admission.try_admit(first,'operations',1) and admission.try_admit(second,'operations',2)
        response=client_for('OPERATOR').post(path+'?managed_read=true',json=payload)
        assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING' and calls==[]
        first.rollback()
        response=client_for('OPERATOR').post(path+'?managed_read=true',json=payload)
        assert response.status_code==200 and calls==[True]*len(range(0,1288,main.PRIORITIZED_WAVE_IMPORT_QUERY_CHUNK))
        preview=response.json()
        assert (preview['objects'],preview['bytes'],preview['estimated_waves'])==(1288,2576,3)
        assert preview['missing']==preview['unavailable']==0
        assert first.scalar(select(main.Wave.id).limit(1)) is None
        first.rollback()
        with first.begin():
            first.execute(text('LOCK TABLE objects IN ACCESS EXCLUSIVE MODE'))
            first.execute(text("SET LOCAL idle_in_transaction_session_timeout='5s'"))
            response=client_for('OPERATOR').post(path+'?managed_read=true',json=payload)
            assert response.status_code==503
            assert response.headers['X-Raijin-Error-Code']=='DATABASE_READ_LOCK_TIMEOUT'
            assert 'retry-after' not in response.headers
            assert 'key-0' not in response.text
        assert admission.try_admit(first,'import-preview',7)


def test_preview_limits_are_local_and_never_extend_shorter_deadlines(pricing_postgres):
    with Session(pricing_postgres) as session:
        for lock,statement,expected in [('0','0',('250ms','12s')),('30ms','2s',('30ms','2s'))]:
            session.execute(text("SELECT set_config('lock_timeout',:lock,true), "
                                 "set_config('statement_timeout',:statement,true)"),
                            dict(lock=lock,statement=statement))
            main._bound_import_preview(session)
            assert session.execute(text("SELECT current_setting('lock_timeout'), "
                                        "current_setting('statement_timeout')")).one()==expected
            session.rollback()


def test_managed_read_namespaces_do_not_overlap_other_known_advisory_protocols():
    # Two-int keys are PostgreSQL-global, even when the callers belong to
    # different features; a collision can make unrelated work block readers.
    namespaces = list(admission._FAMILY_NAMESPACE.values())
    assert len(namespaces) == len(set(namespaces))
    assert admission._SLOT_NAMESPACE not in namespaces
    assert not set(namespaces).intersection({824119, 824191, 824192})


def test_security_summary_uses_published_projection_without_consuming_slot(monkeypatch):
    payload = {'generated_at': '2026-12-17T00:00:00Z', 'security': {'ready_admins': 1}}
    monkeypatch.setattr(console_read_panels, 'read', lambda *_args: payload)
    def unexpected(*_args):
        raise AssertionError('a published projection must not take a legacy aggregate slot')
    monkeypatch.setattr(admission, 'try_admit', unexpected)
    result = main.console_auth_security_summary(None, managed_read=True)
    assert result['ready_admins'] == 1


@pytest.mark.parametrize('path', [
    '/api/admin/sessions?active_only=true&limit=5',
    '/api/admin/sessions/history?page=1&page_size=5',
    '/api/admin/active-sessions?limit=20',
])
def test_admin_session_projection_bypasses_fallback_slot(http_runtime, monkeypatch, path):
    from app import console_sessions_read_model
    monkeypatch.setattr(console_sessions_read_model, 'read', lambda *args, **kwargs: {'verified': 'projection'})
    def unexpected(*_args):
        raise AssertionError('a published projection must not consume a fallback slot')
    monkeypatch.setattr(admission, 'try_admit', unexpected)
    response = client_for('ADMIN').get(path + '&managed_read=true')
    assert response.status_code == 200
    assert response.json() == {'verified': 'projection'}


def test_light_source_summary_waits_only_for_unreached_bootstrap_scope(engine, monkeypatch):
    from sqlalchemy import insert, update
    from app import console_read_facts as facts, console_read_models as models
    monkeypatch.setattr(console_read_panels, 'automatic_repair_eligible', lambda *_args: False)
    with engine.begin() as connection:
        connection.execute(update(models.control).where(models.control.c.id == 1).values(
            capture_enabled=True, baseline_complete=True, state='SHADOW', consecutive_failures=0,
            updated_at=models.now()))
        tenant = models.state(connection)['tenant_id']
        connection.execute(insert(facts.panel_bootstrap).values(tenant_id=tenant, source_cursor=10,
            project_cursor=0, sources_done=False, projects_done=True))
        with Session(bind=connection) as session:
            assert admission._durable_preparation_pending(session, 'source-summary-light', 11)
            assert not admission._durable_preparation_pending(session, 'source-summary-light', 10)
            assert not admission._durable_preparation_pending(session, 'operations', 11)
            connection.execute(update(facts.panel_bootstrap).where(facts.panel_bootstrap.c.tenant_id == tenant)
                .values(sources_done=True))
            assert not admission._durable_preparation_pending(session, 'source-summary-light', 11)


def test_authenticated_light_summary_waits_then_reads_real_publication(http_runtime, monkeypatch):
    from sqlalchemy import delete, update
    from app import console_read_facts as facts, console_read_models as models
    from test_console_read_models import settle
    db, _root = http_runtime
    with db.begin() as connection:
        models.install(connection)
    with Session(db) as session:
        project = main.MigrationProject(name='light-http-project')
        session.add(project); session.flush()
        source = main.Source(name='light-http-source', s3_bucket='light-http-source',
            destination_bucket='light-http-dest', aws_region='us-east-1', migration_project_id=project.id,
            status='DISCOVERED')
        session.add(source); session.commit(); source_id=source.id
    models.start_bootstrap(db)
    settle(db)
    with db.begin() as connection:
        tenant=models.state(connection)['tenant_id']
        connection.execute(delete(models.snapshots).where(models.snapshots.c.tenant_id==tenant,
            models.snapshots.c.scope_type=='ui/source-summary-light',models.snapshots.c.scope_id==source_id))
        connection.execute(delete(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==tenant,
            facts.panel_jobs.c.family=='source-summary-light',facts.panel_jobs.c.scope_id==source_id))
        connection.execute(update(facts.panel_bootstrap).where(facts.panel_bootstrap.c.tenant_id==tenant)
            .values(source_cursor=source_id-1,sources_done=False))
    monkeypatch.setattr(admission,'try_admit',lambda *_args: pytest.fail('Unexpected fallback aggregation'))
    client=client_for('VIEWER')
    path=f'/api/sources/{source_id}/summary?operational=true&managed_read=true'
    waiting=client.get(path)
    assert waiting.status_code==202 and waiting.json()['raijin_async_read']['state']=='WAITING'
    assert waiting.headers['cache-control']=='no-store'
    settle(db)
    result=client.get(path)
    assert result.status_code==200 and result.json()['source_id']==source_id
    assert result.json()['read_model']['availability'] in {'AVAILABLE','STALE'}


def test_phase_one_wave_events_do_not_capture_or_replay_private_project_counters(monkeypatch):
    from app import console_project_wave_counts as counts, console_read_models as models
    monkeypatch.setattr(counts,'encode',lambda *_:pytest.fail('Phase 2 capture ran'))
    monkeypatch.setattr(counts,'contributions',lambda *_:pytest.fail('Phase 2 contribution ran'))
    packet=models._encode_payload('waves',{'source_id':1,'status':'DRAFT'})
    assert 'project_wave_count_version' not in packet
    old_packet={'s':1,'t':'DRAFT','project_wave_count_version':1,
        'project_wave_count_invalid':False,'project_wave_count_source':1,'project_wave_count_state':'DRAFT'}
    assert not any(str(key[2]).startswith('project-wave-state')
        for key in models._contributions('waves',old_packet))


def test_phase_one_never_enables_private_source_scan_from_environment(monkeypatch):
    from app import console_project_summary_pages as pages
    monkeypatch.setenv('RAIJIN_EXPERIMENTAL_PROJECT_SOURCE_SCAN','1')
    assert pages.private_source_scan_enabled() is False


def test_phase_one_parks_existing_private_work_without_running_it(monkeypatch):
    from test_private_source_queue_fairness import test_disabled_scan_is_parked_without_execution
    test_disabled_scan_is_parked_without_execution(monkeypatch)


def test_phase_one_normal_replay_does_not_enqueue_waves_for_private_counter(engine):
    from sqlalchemy import insert,select,update
    from app import console_read_facts as facts, console_read_models as models
    with engine.begin() as connection:
        tenant=models.state(connection)['tenant_id']
        facts.prepare(connection,tenant,fresh=True)
        packet=models._encode_payload('waves',{'source_id':1,'status':'DRAFT','pipeline_run_id':None})
        connection.execute(insert(models.ledger).values(tenant_id=tenant,entity_type='waves',entity_id=7,
            payload_json=models.dumps(packet)))
        connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.tenant_id==tenant,
            facts.checkpoint.c.entity_type=='waves').values(done=False,cursor_id=0))
        assert facts.replay(connection,tenant,10)==1
        assert connection.execute(select(models.changes.c.entity_id).where(models.changes.c.tenant_id==tenant,
            models.changes.c.entity_type=='waves')).first() is None


def test_restore_monitor_managed_fallback_waits_for_slot(http_runtime, monkeypatch):
    from app import console_restore_monitor
    monkeypatch.setattr(console_restore_monitor, 'read', lambda *_args, **_kwargs: None)
    seen=[]
    monkeypatch.setattr(admission, 'try_admit', lambda _session, family, scope: seen.append((family,scope)) or False)
    result=client_for('ADMIN').get('/api/restore-monitor?managed_read=true')
    assert result.status_code == 202 and result.json()['raijin_async_read']['state'] == 'WAITING'
    assert seen == [('restore-monitor',0)]


def test_restore_monitor_persisted_page_does_not_use_slot(http_runtime, monkeypatch):
    from app import console_restore_monitor
    monkeypatch.setattr(console_restore_monitor, 'read', lambda *_args, **_kwargs: {'items':[]})
    monkeypatch.setattr(admission, 'try_admit', lambda *_args: pytest.fail('Persisted monitor acquired a legacy slot'))
    result=client_for('ADMIN').get('/api/restore-monitor?managed_read=true')
    assert result.status_code == 200 and result.json() == {'items':[], 'restore_max_slots':4}


def test_copy_retry_managed_preview_waits_and_rejects_invalid_wave(http_runtime, monkeypatch):
    from app import copy_retry
    calls=[]
    monkeypatch.setattr(admission,'try_admit',lambda _s,family,scope: calls.append((family,scope)) or False)
    monkeypatch.setattr(copy_retry,'preview',lambda *_args: pytest.fail('Preview ran without admission'))
    client=client_for('ADMIN')
    result=client.get('/api/waves/7/copy-retry-preview?managed_read=true')
    assert result.status_code==202 and result.json()['raijin_async_read']['state']=='WAITING'
    assert calls==[('copy-retry-preview',7)]
    assert client.get('/api/waves/0/copy-retry-preview?managed_read=true').status_code==422
    assert calls==[('copy-retry-preview',7)]


def test_large_context_ids_are_stable_without_changing_existing_lock_keys():
    for identity in (0, 1, 2**31-1):
        assert admission._scope_key(identity)==identity
    for identity in (2**31, 2**32+7, 2**63-1):
        assert 0<=admission._scope_key(identity)<2**31
        assert admission._scope_key(identity)==admission._scope_key(identity)


def test_file_history_viewer_waits_for_admission_even_without_managed_flag(http_runtime, monkeypatch):
    calls = []
    monkeypatch.setattr(admission, 'try_admit', lambda _session, name: calls.append(name) or False)
    client = client_for('VIEWER')
    for suffix in ('', '?managed_read=true'):
        response = client.get('/api/transfer-file-history' + suffix)
        assert response.status_code == 202 and response.json()['raijin_async_read']['state'] == 'WAITING'
    assert calls == ['transfer-file-history'] * 2


@pytest.mark.parametrize('path,family',[
    ('/api/oci/buckets','oci-bucket-catalog'),
    ('/api/aws-secrets','aws-secret-catalog'),
    ('/api/aws-connections','aws-connection-catalog'),
    ('/api/admin/users','admin-users'),
    ('/api/transfer-throughput-history','transfer-throughput-history'),
])
def test_managed_catalogues_wait_before_read_and_preserve_legacy_contract(http_runtime,monkeypatch,path,family):
    calls=[]
    monkeypatch.setattr(admission,'try_admit',lambda _session,name: calls.append(name) or False)
    client=client_for('ADMIN')
    response=client.get(path+'?managed_read=true')
    assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
    assert calls==[family]
    legacy=client.get(path)
    assert legacy.status_code==200
    assert isinstance(legacy.json(),dict if family in {'oci-bucket-catalog','aws-secret-catalog','transfer-throughput-history'} else list)
    assert calls==[family]


@pytest.mark.parametrize('path,family',[
    ('/api/aws-connections/7/regions','aws-regional-profiles'),
    ('/api/aws-connections/7/roles','aws-connection-roles'),
])
def test_managed_regional_configuration_waits_for_admission(http_runtime,monkeypatch,path,family):
    calls=[]
    monkeypatch.setattr(main,'connection_or_404',lambda *_:SimpleNamespace(id=7))
    monkeypatch.setattr(admission,'try_admit',lambda _session,name,scope: calls.append((name,scope)) or False)
    response=client_for('ADMIN').get(path+'?managed_read=true')
    assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
    assert calls==[(family,7)]


def test_managed_public_region_reference_waits_before_storage_read(http_runtime,monkeypatch):
    from app import aws_region_catalog_store
    monkeypatch.setattr(admission,'try_admit',lambda _session,family: family!='aws-region-reference')
    monkeypatch.setattr(aws_region_catalog_store,'get',lambda *_:pytest.fail('Storage was read without admission'))
    response=client_for('ADMIN').get('/api/aws-connections/region-catalog?managed_read=true')
    assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'


def test_managed_web_bind_waits_before_impact_and_preserves_legacy(http_runtime,monkeypatch):
    calls=[]
    monkeypatch.setattr(admission,'try_admit',lambda _session,family: calls.append(family) or False)
    monkeypatch.setattr(main,'console_web_bind_state',lambda _session: {'host':'127.0.0.1'})
    client=client_for('ADMIN')
    response=client.get('/api/admin/web-bind?managed_read=true')
    assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
    assert calls==['admin-web-bind']
    assert client.get('/api/admin/web-bind').json()=={'host':'127.0.0.1'}
    assert calls==['admin-web-bind']


def test_managed_cost_fallback_waits_before_heavy_calculation(http_runtime,monkeypatch):
    from app import console_cost_parent_reads
    monkeypatch.setattr(main,'cost_settings_for_read',lambda *_:SimpleNamespace(cost_estimation_enabled=True))
    monkeypatch.setattr(main,'cost_estimation_enabled_for_read',lambda *_:True)
    monkeypatch.setattr(console_read_panels,'read',lambda *_args,**_kwargs:None)
    monkeypatch.setattr(console_cost_parent_reads,'read',lambda *_args,**_kwargs:None)
    monkeypatch.setattr(main,'wave_cost_estimate',lambda *_:pytest.fail('Cost calculation ran without admission'))
    monkeypatch.setattr(main,'source_or_404',lambda *_:pytest.fail('Source fallback ran without admission'))
    calls=[]
    monkeypatch.setattr(admission,'try_admit',lambda _session,family,scope:calls.append((family,scope)) or False)
    client=client_for('ADMIN')
    for path,family in (('/api/waves/7/cost-estimate','wave-cost'),('/api/sources/8/cost-estimate','source-cost')):
        result=client.get(path+'?managed_read=true')
        assert result.status_code==202 and result.json()['raijin_async_read']['state']=='WAITING'
        assert calls[-1][0]==family
    assert calls==[('wave-cost',7),('source-cost',8)]


def test_aws_permission_report_admission_with_viewer_and_postgres(pricing_postgres, monkeypatch):
    from app.web_auth import load_web_auth_settings
    from fastapi.testclient import TestClient
    main.Base.metadata.create_all(pricing_postgres)
    factory = sessionmaker(bind=pricing_postgres, expire_on_commit=False)
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    with factory.begin() as session:
        session.add(main.RuntimeSettings(id=1))
        user = main.ConsoleUser(username='report-viewer', role='VIEWER', password_hash='unused', must_change_password=False)
        session.add(user); session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('VIEWER'),
            csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
        project = main.MigrationProject(name='empty-permission-project')
        session.add(project); session.flush(); project_id = project.id
        session.add(main.Source(name='permission-source', s3_bucket='permission-source',
            aws_region='us-east-1', destination_bucket='destination', migration_project_id=project_id))
    base = f'/api/migration-projects/{project_id}'
    paths = (base+'/aws-permissions-report?managed_read=true', base+'/aws-permissions-preview?managed_read=true')
    assert TestClient(main.app).get(paths[0]).status_code == 401
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second:
        assert admission.try_admit(first, 'operations', 1)
        assert admission.try_admit(second, 'operations', 2)
        for path in paths:
            response = client_for('VIEWER').get(path)
            assert response.status_code == 202 and response.json()['raijin_async_read']['state'] == 'WAITING'
        first.rollback()
        assert client_for('VIEWER').get(paths[0]).status_code == 404
        preview = client_for('VIEWER').get(paths[1])
        assert preview.status_code == 200 and preview.json()['preview'] is True
        assert preview.json()['sources'][0]['checks'][0]['status'] == 'UNKNOWN'
        # A stored report with no fingerprint must not become current evidence.
        with factory.begin() as session:
            session.add(main.ProjectAwsPermissionReport(project_id=project_id,
                report_json='{"project_id":%d,"ready":true,"sources":[],"connections":[]}' % project_id))
        stale = client_for('VIEWER').get(paths[0])
        assert stale.status_code == 200
        assert stale.json()['scope_changed_since_validation'] is None and stale.json()['ready'] is False


def test_cost_tooltip_routes_resume_with_postgres_slots_and_viewer(pricing_postgres, monkeypatch):
    from app import console_cost_parent_reads
    from app.web_auth import load_web_auth_settings
    from fastapi.testclient import TestClient
    main.Base.metadata.create_all(pricing_postgres)
    factory = sessionmaker(bind=pricing_postgres, expire_on_commit=False)
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    monkeypatch.setattr(console_read_panels, 'read', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(console_read_panels, 'current', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(console_cost_parent_reads, 'read', lambda *_args, **_kwargs: None)
    with factory.begin() as session:
        session.add(main.RuntimeSettings(id=1, cost_estimation_enabled=True))
        user = main.ConsoleUser(username='cost-viewer', role='VIEWER', password_hash='unused', must_change_password=False)
        session.add(user); session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('VIEWER'),
            csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
        source = main.Source(name='cost-source', s3_bucket='cost-source', aws_region='us-east-1', destination_bucket='target')
        session.add(source); session.flush()
        wave = main.Wave(source_id=source.id, name='cost-wave', max_bytes=10, restore_days=1, restore_tier='BULK')
        session.add(wave); session.flush()
        source_id, wave_id = source.id, wave.id
    paths = (f'/api/waves/{wave_id}/cost-estimate?managed_read=true',
             f'/api/sources/{source_id}/cost-estimate?summary_only=true&managed_read=true')
    assert TestClient(main.app).get(paths[0]).status_code == 401
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second:
        assert admission.try_admit(first, 'operations', 1)
        assert admission.try_admit(second, 'operations', 2)
        for path in paths:
            response = client_for('VIEWER').get(path)
            assert response.status_code == 202 and response.json()['raijin_async_read']['state'] == 'WAITING'
        first.rollback()
        for path in paths:
            response = client_for('VIEWER').get(path)
            assert response.status_code == 200 and 'totals' in response.json()


def test_managed_wave_sample_checks_archive_before_admission(http_runtime,monkeypatch):
    from app import console_archive_objects
    calls=[]
    monkeypatch.setattr(admission,'try_admit',lambda _s,family,scope:calls.append((family,scope)) or False)
    monkeypatch.setattr(console_archive_objects,'read',lambda *_args,**_kwargs:None)
    client=client_for('VIEWER')
    path='/api/waves/7/objects?limit=20&managed_read=true'
    response=client.get(path)
    assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
    monkeypatch.setattr(console_archive_objects,'read',lambda *_args,**_kwargs:dict(items=[],total=0))
    assert client.get(path).json()==dict(items=[],total=0)
    assert calls==[('wave-objects',7)]


def test_restore_detail_admits_only_legacy_calculation(http_runtime,monkeypatch):
    client=client_for('VIEWER')
    path='/api/waves/7/report?managed_read=true'
    calls=[]
    monkeypatch.setattr(admission,'try_admit',lambda _s,family,scope:calls.append((family,scope)) or False)
    monkeypatch.setattr(main,'_calculate_wave_report',lambda *_:pytest.fail('unexpected fallback'))
    monkeypatch.setattr(console_read_panels,'read',lambda *_:None)
    response=client.get(path)
    assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
    monkeypatch.setattr(console_read_panels,'read',lambda *_:dict(wave_id=7,restore_attempts=[]))
    assert client.get(path).json()==dict(wave_id=7,restore_attempts=[])
    assert calls==[('wave-report',7)]


def test_managed_report_pages_wait_before_reading_database(http_runtime,monkeypatch):
    calls=[]
    monkeypatch.setattr(admission,'try_admit',lambda _session,family,scope:(calls.append((family,scope)) or False))
    client=client_for('ADMIN')
    for path in ('/api/waves/7/report/failures/page?cursor=x',
                 '/api/waves/7/report/archive/page?cursor=x',
                 '/api/waves/7/restore-attempts/3/reasons?cursor=x',
                 '/api/sources/7/wave-configurations/3/waves?after_id=0',
                 '/api/task-details/7?test=1',
                 '/api/aws-connections/7/auth-blocks?test=1'):
        response=client.get(path+'&managed_read=true')
        assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
    assert calls==[('wave-report-failures',7),('wave-report-archive',7),('wave-report-reasons',7),('configuration-waves',7),('task-detail',7),('aws-auth-blocks',7)]


def test_configuration_wave_endpoint_resumes_after_postgres_slots_release(pricing_postgres,monkeypatch):
    main.Base.metadata.create_all(pricing_postgres)
    seen=[]
    monkeypatch.setattr(main,'source_or_404',lambda *_:seen.append('source'))
    monkeypatch.setattr(main.wave_configurations,'get_owned',lambda *_:SimpleNamespace(id=3,pipeline_run_id=None))
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second, Session(pricing_postgres) as reader:
        assert admission.try_admit(first,'operations',1)
        assert admission.try_admit(second,'operations',2)
        result=main.configuration_waves(7,3,after_id=0,limit=50,session=reader,managed_read=True)
        assert result.status_code==202 and seen==[]
        reader.rollback()
        first.rollback()
        result=main.configuration_waves(7,3,after_id=0,limit=50,session=reader,managed_read=True)
        assert result=={'items':[],'next_after_id':None} and seen==['source']


def test_configuration_wave_http_resumes_with_real_postgres_and_auth(pricing_postgres,monkeypatch,record_property):
    from app.web_auth import load_web_auth_settings
    from app import console_observability_details
    main.Base.metadata.create_all(pricing_postgres)
    factory=sessionmaker(bind=pricing_postgres,expire_on_commit=False)
    monkeypatch.setattr(main,'SessionLocal',factory)
    monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE':'local',
        'RAIJIN_WEB_BIND_HOST':'127.0.0.1','RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    with factory.begin() as session:
        session.add(main.RuntimeSettings(id=1))
        user=main.ConsoleUser(username='viewer',role='VIEWER',password_hash='unused',must_change_password=False)
        session.add(user);session.flush()
        session.add(main.ConsoleSession(user_id=user.id,token_hash=main.hash_opaque_token('VIEWER'),
            csrf_hash=main.hash_opaque_token('csrf'),idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
        source=main.Source(name='test-source',s3_bucket='source',aws_region='us-east-1',destination_bucket='target')
        session.add(source);session.flush()
        config=main.WaveCreationConfiguration(source_id=source.id,mode='manual')
        session.add(config);session.flush()
        wave=main.Wave(source_id=source.id,name='test-wave',max_bytes=10,restore_days=1,restore_tier='BULK')
        session.add(wave);session.flush()
        task=main.Task(wave_id=wave.id,kind='POLL_RESTORE')
        session.add(task);session.flush()
        task_id=task.id
        source_id,config_id=source.id,config.id
    monkeypatch.setattr(console_observability_details,'task_details',lambda *_:None)
    path=f'/api/sources/{source_id}/wave-configurations/{config_id}/waves?managed_read=true'
    detail_path=f'/api/task-details/{task_id}?managed_read=true'
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second:
        assert admission.try_admit(first,'operations',1)
        assert admission.try_admit(second,'operations',2)
        waiting=client_for('VIEWER').get(path)
        assert waiting.status_code==202 and waiting.json()['raijin_async_read']['state']=='WAITING'
        assert client_for('VIEWER').get(detail_path).status_code==202
        started=time.monotonic()
        with ThreadPoolExecutor(max_workers=4) as executor:
            statuses=list(executor.map(lambda index:client_for('VIEWER').get(path if index%2 else detail_path).status_code,range(8)))
        record_property('managed_burst_waiting_requests',len(statuses))
        record_property('managed_burst_seconds',time.monotonic()-started)
        assert statuses==[202]*8
        first.rollback()
        completed=client_for('VIEWER').get(path)
        assert completed.status_code==200 and completed.json()=={'items':[],'next_after_id':None}
        detail=client_for('VIEWER').get(detail_path)
        assert detail.status_code==200 and detail.json()['id']==task_id


def test_wave_automatic_totals_recheck_catalogue_before_admission(http_runtime,monkeypatch):
    source=main.Source(discovery_generation=2,discovery_objects_inserted=1,status='DISCOVERED')
    monkeypatch.setattr(main,'source_or_404',lambda *_:source)
    monkeypatch.setattr(console_read_panels,'current',lambda *_:None)
    monkeypatch.setattr(console_read_panels,'read',lambda *a,**kw:None)
    seen=[]
    monkeypatch.setattr(admission,'try_admit',lambda _s,family,scope:seen.append((family,scope)) or False)
    client=client_for('ADMIN')
    path='/api/sources/24/waves?automatic_totals=true'
    for size,status in [(None,'DISCOVERED'),(-1,'DISCOVERED'),(1000000,'DISCOVERED'),
                        (1,'DISCOVERING'),(1,'DISCOVERY_QUEUED')]:
        source.discovery_inventory_objects=size
        source.status=status
        response=client.get(path)
        assert response.status_code==409
        assert response.headers['X-Raijin-Error-Code']=='WAVE_AUTOMATIC_TOTALS_UNAVAILABLE'
    assert seen==[]
    source.status='DISCOVERED'
    source.discovery_inventory_objects=999999
    assert client.get(path).status_code==202
    assert seen==[('waves',24)]


def test_busy_managed_reads_return_pending_without_starting_legacy_work(http_runtime, monkeypatch):
    from app import console_observability_details
    monkeypatch.setattr(console_read_panels, 'read', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(console_observability_details, 'read', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(console_read_panels, 'current', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(main, 'source_or_404', lambda *_args, **_kwargs: SimpleNamespace(name='source',destination_observation_at=None))
    monkeypatch.setattr(main, 'migration_project_or_404', lambda *_args, **_kwargs: SimpleNamespace(id=7,name='project'))
    seen=[]
    monkeypatch.setattr(admission, 'try_admit', lambda _s, family, scope_id=0: seen.append((family,scope_id)) or False)
    client=client_for('ADMIN')
    for path in ('/api/operations?managed_read=true','/api/observability?managed_read=true',
                 '/api/sources/7/waves?managed_read=true',
                 '/api/sources/7/summary?operational=true&managed_read=true',
                 '/api/tasks?managed_read=true', '/api/events?managed_read=true',
                 '/api/sources?compact=true&managed_read=true',
                 '/api/migration-projects/7/summary?operational=true&managed_read=true',
                 '/api/migration-projects/7/waves?operational=true&managed_read=true',
                 '/api/migration-projects?selector=true&managed_read=true',
                 '/api/active-operations?managed_read=true', '/api/transfer-queue?managed_read=true',
                 '/api/deep-audits?managed_read=true', '/api/discovery-queue?managed_read=true',
                 '/api/flight-board?source_id=7&managed_read=true', '/api/flight-board?project_id=7&managed_read=true',
                 '/api/flight-board?run_id=7&managed_read=true', '/api/flight-board?managed_read=true',
                 '/api/observability/details/failed_tasks?managed_read=true',
                 '/api/sources/7/inventory?include_total=false&managed_read=true',
                 '/api/operational-alerts?managed_read=true'):
        result=client.get(path)
        assert result.status_code==202
        assert result.headers['x-raijin-async-state']=='WAITING'
        assert result.headers['cache-control']=='no-store'
        assert result.json()=={'raijin_async_read': {'state':'WAITING','retry_after_seconds':5}}
    assert seen==[('operations',0),('observability',0),('waves',7),('source-summary',7),('tasks',0),('events',0),('sources',0),('project-summary',7),('project-waves',7),('project-catalog',0),('active-operations',0),('transfer-queue',0),('deep-audits',0),('discovery-queue',0),('flight-source',7),('flight-project',7),('flight-run',7),('flight-global',0),('observability-details',2),('inventory',7),('operational-alerts',0)]


def test_verified_persisted_reads_do_not_wait_for_legacy_slots(http_runtime, monkeypatch):
    from app import console_observability, console_operations_metrics
    monkeypatch.setattr(console_read_panels, 'read', lambda *_args, **_kwargs: {'verified':'projection'})
    monkeypatch.setattr(admission, 'try_admit', lambda *_args, **_kwargs: pytest.fail('Persisted read acquired a legacy slot'))
    monkeypatch.setattr(console_observability, 'live_envelope', lambda data: data)
    def live_envelope(_session, data, *, global_scope):
        assert global_scope
        return data
    monkeypatch.setattr(console_operations_metrics, 'live_envelope', live_envelope)
    monkeypatch.setattr(main, 'migration_project_or_404', lambda *_args, **_kwargs: object())
    client=client_for('ADMIN')
    for path in ('/api/operations?managed_read=true','/api/observability?managed_read=true',
                 '/api/sources/7/summary?operational=true&managed_read=true',
                 '/api/migration-projects/7/summary?operational=true&managed_read=true',
                 '/api/operational-alerts?managed_read=true'):
        result=client.get(path)
        assert result.status_code == 200, path
        data = result.json()
        if path.startswith('/api/operations?'):
            assert 'raijin_uptime' in data
            data.pop('raijin_uptime')
            activity = data.pop('activity')
            assert activity['transfer_live_mbps'] is None
            assert activity['transfer_planning_rate']['status'] == 'INSUFFICIENT'
        assert data == {'verified': 'projection'}, path


def test_dashboard_rollbacks_wait_only_for_managed_reads(http_runtime, monkeypatch):
    def changed(*_args, **_kwargs):
        raise HTTPException(409, detail='PANEL_PUBLICATION_CHANGED',
                            headers={'X-Raijin-Error-Code': 'PANEL_PUBLICATION_CHANGED'})
    monkeypatch.setattr(console_read_panels, 'read', changed)
    client = client_for('VIEWER')
    for family in console_read_panels.GLOBAL_OPERATIONAL_PANELS:
        path = '/api/' + family
        response = client.get(path + '?managed_read=true')
        assert response.status_code == 202, family
        assert response.headers['cache-control'] == 'no-store'
        assert response.json()['raijin_async_read']['state'] == 'WAITING'
        assert client.get(path).status_code == 409


def test_tasks_and_events_preserve_their_normal_http_contract_when_admitted(http_runtime, monkeypatch):
    seen=[]
    monkeypatch.setattr(admission, 'try_admit', lambda _s, family, scope_id=0: seen.append((family,scope_id)) or True)
    client=client_for('ADMIN')
    for path in ('/api/tasks?managed_read=true', '/api/events?managed_read=true'):
        result=client.get(path)
        assert result.status_code==200 and result.json()==[]
    assert seen==[('tasks',0),('events',0)]


def test_wave_reprocess_preview_bounded_queries_and_admission(pricing_postgres):
    from sqlalchemy import event
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    with Session(engine) as session:
        source=main.Source(name='A',s3_bucket='a',aws_region='us-east-1',destination_bucket='b')
        session.add(source);session.flush()
        run=main.DynamicPipelineRun(source_id=source.id,planner_version=main.IMPORT_PIPELINE_PLANNER_VERSION)
        session.add(run);session.flush()
        waves=[main.Wave(name=str(i),source_id=source.id,pipeline_run_id=run.id,
            max_bytes=10,restore_days=3,restore_tier='BULK',status='PLANNED') for i in range(205)]
        waves[0].status='FAILED'
        waves[-1].status='COMPLETED'
        waves[1].batch_job_id='already-started'
        session.add_all(waves);session.flush()
        ids=[wave.id for wave in waves]
        session.add_all(main.RestoreAttempt(wave_id=ids[i],aws_region='us-east-1',job_id=str(i)) for i in (150,-1))
        session.add(main.Task(wave_id=ids[-1],kind='SUBMIT_BATCH_RESTORE',state='RUNNING'))
        session.commit()
    with Session(engine) as first, Session(engine) as second, Session(engine) as reader:
        assert admission.try_admit(first,'operations',1)
        assert admission.try_admit(second,'operations',2)
        statements=[]
        def capture(_conn,_cur,sql,*_args): statements.append(sql.lower())
        event.listen(engine,'before_cursor_execute',capture)
        try:
            assert main.reprocess_preview(ids[0],reader,managed_read=True).status_code==202
            assert not any('from objects' in sql or 'from tasks' in sql for sql in statements)
            reader.rollback();first.rollback();statements.clear()
            preview=main.reprocess_preview(ids[0],reader,managed_read=True)
        finally:
            event.remove(engine,'before_cursor_execute',capture)
        assert sum('from tasks' in sql for sql in statements)==1
        assert sum('from restore_attempts' in sql for sql in statements)==2
        assert preview['single_wave_validation_required'] and not preview['single_wave_validation_available']
        assert preview['single_wave_validation_blockers']==[
            f'Wave #{ids[1]} already has AWS Batch acceptance evidence',
            f'Wave #{ids[150]} already has AWS Batch acceptance evidence',
            f'Wave #{ids[-1]} already has a pending AWS submission']


def test_project_archive_preview_limits_source_names_and_skips_inventory(http_runtime, monkeypatch):
    with main.SessionLocal.begin() as session:
        session.add_all([main.MigrationProject(id=7,name='A'),main.MigrationProject(id=8,name='B')])
        session.flush()
        session.add_all(main.Source(name=f'source-{i}', s3_bucket=f'bucket-{i}', aws_region='us-east-1',
            destination_bucket='dest', migration_project_id=7 if i else 8) for i in range(102))
    path='/api/migration-projects/7/archive-preview?managed_read=true'
    client=client_for('ADMIN')
    monkeypatch.setattr(main,'migration_project_metrics',lambda *a,**k:pytest.fail('inventory'))
    monkeypatch.setattr(main,'migration_project_summary',lambda *a,**k:pytest.fail('summary'))
    seen=[]
    monkeypatch.setattr(admission,'try_admit',lambda _s,family,scope:seen.append((family,scope)) or False)
    assert client.get(path).status_code==202
    assert seen==[('project-archive-preview',7)]
    monkeypatch.setattr(admission,'try_admit',lambda *_:True)
    assert client.get(path).json()==dict(id=7,name='A',names=[f'source-{i}' for i in range(1,101)],has_more=True)


def test_project_closure_preview_waits_without_running_readiness(http_runtime, monkeypatch):
    monkeypatch.setattr(main, 'migration_project_or_404', lambda *_args: SimpleNamespace(id=7))
    seen=[]
    monkeypatch.setattr(admission, 'try_admit', lambda _s, family, scope: seen.append((family,scope)) or False)
    monkeypatch.setattr(main, 'project_closure_readiness', lambda *_args: pytest.fail('Readiness ran without admission'))
    response=client_for('ADMIN').get('/api/migration-projects/7/closure-preview?managed_read=true')
    assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
    assert seen==[('project-closure-preview',7)]


def test_closure_pdf_cannot_duplicate_preview_or_bypass_global_slots(pricing_postgres,monkeypatch):
    calls=[]
    monkeypatch.setattr(main,'migration_project_or_404',lambda *_:SimpleNamespace(id=7,name='test'))
    def readiness(*_):
        calls.append('scan')
        return {'next_revision':1}
    monkeypatch.setattr(main,'project_closure_readiness',readiness)
    monkeypatch.setattr(main,'project_closure_snapshot',lambda *a,**k:{})
    monkeypatch.setattr(main,'build_artifacts',lambda *a,**k:{'pdf':b'%PDF','pdf_sha256':'test'})
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second, Session(pricing_postgres) as request:
        assert admission.try_admit(first,'project-closure-preview',7)
        busy=main.migration_project_closure_preview_pdf(7,request)
        assert busy.status_code==503 and busy.headers['Retry-After']=='5' and not calls
        request.rollback()
        first.rollback()
        assert admission.try_admit(first,'operations',1)
        assert admission.try_admit(second,'operations',2)
        assert main.migration_project_closure_preview_pdf(7,request).status_code==503 and not calls
        request.rollback()
        second.rollback()
        pdf=main.migration_project_closure_preview_pdf(7,request)
        assert pdf.status_code==200 and pdf.body==b'%PDF' and calls==['scan']


def test_project_closure_preview_keeps_legacy_contract(http_runtime, monkeypatch):
    monkeypatch.setattr(main, 'migration_project_or_404', lambda *_args: SimpleNamespace(id=7))
    monkeypatch.setattr(admission, 'try_admit', lambda *_args: pytest.fail('Legacy request changed'))
    monkeypatch.setattr(main, 'project_closure_readiness', lambda *_args: {'ready':False,'source_aggregates':['private']})
    response=client_for('ADMIN').get('/api/migration-projects/7/closure-preview')
    assert response.status_code==200 and response.json()=={'ready':False}


def test_source_project_eligibility_waits_without_running_check(http_runtime, monkeypatch):
    monkeypatch.setattr(main, 'source_or_404', lambda *_args: SimpleNamespace(id=7))
    seen=[]
    monkeypatch.setattr(admission, 'try_admit', lambda _s, family, scope: seen.append((family,scope)) or False)
    monkeypatch.setattr(main, 'source_project_move_eligibility', lambda *_args: pytest.fail('Eligibility ran without admission'))
    response=client_for('ADMIN').get('/api/sources/7/project-move-eligibility?managed_read=true')
    assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
    assert seen==[('source-project-eligibility',7)]


def test_source_project_eligibility_keeps_legacy_contract(http_runtime, monkeypatch):
    monkeypatch.setattr(main, 'source_or_404', lambda *_args: SimpleNamespace(id=7,migration_project_id=3))
    monkeypatch.setattr(admission, 'try_admit', lambda *_args: pytest.fail('Legacy request changed'))
    monkeypatch.setattr(main, 'source_project_move_eligibility', lambda *_args: (True,'permitido'))
    response=client_for('ADMIN').get('/api/sources/7/project-move-eligibility')
    assert response.status_code==200 and response.json()=={'source_id':7,'migration_project_id':3,'eligible':True,'reason':'permitido'}


def test_pipeline_history_waits_before_bounded_fallback_and_not_for_projection(http_runtime, monkeypatch):
    from app import console_pipeline_history as history
    monkeypatch.setattr(main,'source_or_404',lambda *_args:SimpleNamespace(id=7))
    monkeypatch.setattr(history,'read',lambda *_args,**_kwargs:None)
    monkeypatch.setattr(history,'metadata_page',lambda *_args,**_kwargs:pytest.fail('Fallback ran without admission'))
    seen=[]
    monkeypatch.setattr(admission,'try_admit',lambda _s,family,scope:seen.append((family,scope)) or False)
    client=client_for('ADMIN')
    response=client.get('/api/sources/7/pipeline-history?operational=true&managed_read=true')
    assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
    assert seen==[('pipeline-history',7)]
    monkeypatch.setattr(history,'read',lambda *_args,**_kwargs:{'items':[],'source_id':7})
    response=client.get('/api/sources/7/pipeline-history?operational=true&managed_read=true')
    assert response.status_code==200 and response.json()=={'items':[],'source_id':7}
    assert seen==[('pipeline-history',7)]


def test_published_source_catalog_does_not_use_a_legacy_slot(http_runtime, monkeypatch):
    monkeypatch.setattr(console_read_panels, 'read', lambda *_args, **_kwargs: {'items': []})
    monkeypatch.setattr(admission, 'try_admit', lambda *_args, **_kwargs: pytest.fail('Published catalog waited for legacy slot'))
    response = client_for('ADMIN').get('/api/sources?compact=true&managed_read=true')
    assert response.status_code == 200 and response.json() == []


def test_published_queue_panels_do_not_wait_for_legacy_slots(http_runtime, monkeypatch):
    monkeypatch.setattr(console_read_panels, 'read', lambda _s,family,*_args,**_kwargs:
        {'items': []} if family=='discovery-queue' else
        {'verified':'projection', 'items':[{'wave_id': None}]} if family=='active-operations' else
        {'verified':'projection'})
    monkeypatch.setattr(admission, 'try_admit', lambda *_args, **_kwargs: pytest.fail('Published panel waited for legacy slot'))
    client=client_for('ADMIN')
    for path in ('/api/active-operations?managed_read=true','/api/transfer-queue?managed_read=true',
                 '/api/deep-audits?managed_read=true'):
        response=client.get(path)
        expected = {'verified':'projection'}
        if path.startswith('/api/active-operations'):
            expected['items'] = [{'wave_id': None}]
        assert response.status_code==200 and response.json()==expected
    assert client.get('/api/discovery-queue?managed_read=true').json()==[]


def test_published_observability_details_do_not_wait_for_legacy_slots(http_runtime, monkeypatch):
    from app import console_observability_details
    monkeypatch.setattr(console_observability_details,'read',lambda *_args,**_kwargs:{'verified':'projection'})
    monkeypatch.setattr(admission,'try_admit',lambda *_args,**_kwargs:pytest.fail('Published evidence waited for legacy slot'))
    response=client_for('ADMIN').get('/api/observability/details/failed_tasks?managed_read=true')
    assert response.status_code==200 and response.json()=={'verified':'projection'}


def test_local_disk_evidence_does_not_wait_for_a_database_aggregation_slot(http_runtime, monkeypatch):
    from app import console_observability_details
    monkeypatch.setattr(console_observability_details,'read',lambda *_args,**_kwargs:None)
    monkeypatch.setattr(admission,'try_admit',lambda *_args,**_kwargs:pytest.fail('Local disk check waited for a database slot'))
    response=client_for('ADMIN').get('/api/observability/details/disk_space?managed_read=true')
    assert response.status_code==200 and response.json()['indicator']=='disk_space'


@pytest.mark.parametrize('path', ['/api/operations', '/api/observability',
    '/api/sources/7/waves', '/api/sources/7/summary?operational=true', '/api/sources?compact=true',
    '/api/migration-projects/7/summary?operational=true', '/api/active-operations',
    '/api/transfer-queue', '/api/deep-audits', '/api/discovery-queue', '/api/operational-alerts',
    '/api/admin/auth-security-summary', '/api/waves/7/cost-estimate'])
def test_managed_reads_wait_for_existing_projection_without_legacy_or_new_job(http_runtime,monkeypatch,path):
    monkeypatch.setattr(main,'cost_settings_for_read',lambda *_:SimpleNamespace(cost_estimation_enabled=True))
    def preparing(*_args,**_kwargs):
        raise HTTPException(503,detail='preparando',headers={'X-Raijin-Projection-State':'PREPARING'})
    monkeypatch.setattr(console_read_panels,'read',preparing)
    monkeypatch.setattr(main, 'migration_project_or_404', lambda *_args, **_kwargs: object())
    monkeypatch.setattr(admission,'_durable_preparation_pending',lambda *_args:True)
    monkeypatch.setattr(admission,'try_admit',lambda *_args,**_kwargs:pytest.fail('Started legacy calculation'))
    client=client_for('ADMIN')
    managed=path+('&' if '?' in path else '?')+'managed_read=true'
    result=client.get(managed)
    assert result.status_code==202 and result.json()['raijin_async_read']['state']=='WAITING'
    assert client.get(path).status_code==503  # Legacy clients retain their existing contract.


def test_missing_snapshot_without_durable_work_is_not_reported_as_waiting(http_runtime,monkeypatch):
    def preparing(*_args,**_kwargs):
        raise HTTPException(503,detail='preparando',headers={'X-Raijin-Projection-State':'PREPARING'})
    monkeypatch.setattr(console_read_panels,'read',preparing)
    monkeypatch.setattr(admission,'_durable_preparation_pending',lambda *_args:False)
    result=client_for('ADMIN').get('/api/operations?managed_read=true')
    assert result.status_code==503 and 'indisponível' in result.json()['detail']
    assert result.headers['x-raijin-error-code']=='PROJECTION_PREPARATION_UNAVAILABLE'
    assert 'x-raijin-projection-state' not in result.headers
    assert 'retry-after' not in result.headers
    assert result.headers['cache-control']=='no-store'


@pytest.mark.parametrize('headers,status', [({},503),({'X-Raijin-Projection-State':'ERROR','retry-after':'5'},503),
    ({'X-Raijin-Projection-State':'ERROR'},403),
    ({'X-Raijin-Projection-State':'PREPARING'},403)])
def test_real_projection_errors_are_not_disguised_as_preparation(http_runtime,monkeypatch,headers,status):
    def failed(*_args,**_kwargs):raise HTTPException(status,detail='real failure',headers=headers)
    monkeypatch.setattr(console_read_panels,'read',failed)
    result=client_for('ADMIN').get('/api/operations?managed_read=true')
    if status==503 and headers.get('X-Raijin-Projection-State')=='ERROR':
        assert result.headers['x-raijin-error-code']=='PROJECTION_PREPARATION_UNAVAILABLE'
        assert 'retry-after' not in result.headers
        assert result.headers['cache-control']=='no-store'
    else:
        assert 'x-raijin-error-code' not in result.headers
    assert result.status_code==status and result.json()['detail']=='real failure'


def test_postgres_backup_admission_works_in_read_only_transactions():
    from app import executive_exports
    raw=os.getenv('RAIJIN_TEST_POSTGRES_URL')
    if not raw:pytest.skip('Set RAIJIN_TEST_POSTGRES_URL for isolated PostgreSQL tests')
    url=make_url(raw)
    assert url.host in {'127.0.0.1','localhost'} and url.database=='maintenance_test'
    engine=create_engine(url);holders=[Session(engine),Session(engine)]
    try:
        assert admission.try_admit(holders[0],'operations',1)
        assert admission.try_admit(holders[1],'operations',2)
        for family in ('backup-configuration','backup-bucket-catalog'):
            with executive_exports.transaction(engine,readonly=True) as connection:
                assert not admission.try_admit(connection,family)
        holders[0].rollback()
        with executive_exports.transaction(engine,readonly=True) as connection:
            assert admission.try_admit(connection,'backup-configuration')
    finally:
        for holder in holders:holder.close()
        engine.dispose()


def test_postgres_catalogue_burst_respects_global_and_context_slots():
    from concurrent.futures import ThreadPoolExecutor
    from queue import Queue
    from threading import Barrier, Event
    raw=os.getenv('RAIJIN_TEST_POSTGRES_URL')
    if not raw:pytest.skip('Set RAIJIN_TEST_POSTGRES_URL for isolated PostgreSQL tests')
    url=make_url(raw)
    assert url.host in {'127.0.0.1','localhost'} and url.database=='maintenance_test'
    engine=create_engine(url,pool_size=20,max_overflow=0)
    ready=Barrier(20,timeout=10);release=Event();results=Queue()
    def request(index):
        family='oci-bucket-catalog' if index%2==0 else 'aws-connection-catalog'
        with Session(engine) as session:
            ready.wait()
            admitted=admission.try_admit(session,family)
            results.put((family,admitted))
            if admitted:assert release.wait(timeout=15)
            session.rollback()
    try:
        with ThreadPoolExecutor(max_workers=20) as pool:
            jobs=[pool.submit(request,index) for index in range(20)]
            try:
                outcomes=[results.get(timeout=15) for _ in jobs]
                winners=[family for family,admitted in outcomes if admitted]
                assert sorted(winners)==['aws-connection-catalog','oci-bucket-catalog']
            finally:release.set()
            for job in jobs:job.result(timeout=15)
        with Session(engine) as session:
            assert admission.try_admit(session,'oci-bucket-catalog')
    finally:engine.dispose()


@pytest.mark.parametrize('path,family,identity',[
    ('/api/waves/12/deep-audit-preview','wave-audit-preview',12),
    ('/api/sources/24/deep-audit-preview','source-audit-preview',24),
    ('/api/pipeline-runs/8/recovery-preview','pipeline-recovery-preview',8),
])
def test_preview_http_wait_and_resume(http_runtime, monkeypatch, path, family, identity):
    engine,_=http_runtime
    with Session(engine) as session:
        session.add(main.Source(id=24,name='test',s3_bucket='test',destination_bucket='dest',aws_region='us-east-1'))
        session.flush()
        session.add(main.Wave(id=12,source_id=24,name='w',status='COMPLETED',max_bytes=1,restore_days=1,restore_tier='BULK'))
        session.add(main.DynamicPipelineRun(id=8,source_id=24,status='IN_PROGRESS'))
        session.commit()
    seen=[]
    def admit(session,kind,key):
        seen.append((kind,key))
        return len(seen)>1
    monkeypatch.setattr(admission,'try_admit',admit)
    client=client_for('OPERATOR')
    try:
        pending=client.get(path+'?managed_read=true')
        assert pending.status_code==202 and pending.json()['raijin_async_read']['state']=='WAITING'
        assert pending.headers['Cache-Control']=='no-store'
        ready=client.get(path+'?managed_read=true')
        assert ready.status_code==200 and ready.json()==client.get(path).json()
        assert seen==[(family,identity)]*2
    finally:
        client.close()


def test_recovery_membership_checks_both_directions_without_loading_objects(pricing_postgres):
    from sqlalchemy import event, insert, update
    main.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:
        session.add(main.Source(id=24,name='test',s3_bucket='test',destination_bucket='dest',aws_region='us-east-1'))
        session.flush()
        run=main.DynamicPipelineRun(id=8,source_id=24,status='NEEDS_ATTENTION',
                                    planner_version=main.IMPORT_PIPELINE_PLANNER_VERSION)
        session.add(run)
        session.flush()
        session.add(main.Wave(id=12,source_id=24,pipeline_run_id=8,name='w',status='PAUSED',
                              max_bytes=1,restore_days=1,restore_tier='BULK'))
        session.flush()
        obj=main.ObjectRecord
        item=main.ImportPipelineItem
        session.execute(insert(obj),[dict(id=i,source_id=24,object_key=f'obj-{i}',size_bytes=4,
            wave_id=12,state=main.ObjectState.WAVE_ASSIGNED) for i in range(1,2002)])
        session.execute(insert(item),[dict(id=i,pipeline_run_id=8,object_id=i,sequence=i,wave_id=12)
                                      for i in range(1,2001)])
        session.commit()
        def no_entities(_session, instance):
            assert not isinstance(instance,(obj,item))
        event.listen(session,'loaded_as_persistent',no_entities)
        def preview():
            return main.import_pipeline_recovery_preview(8,session,managed_read=True)
        mismatch='Wave membership differs from the persisted import list'
        assert mismatch in preview()['blockers']
        session.execute(update(obj).where(obj.id>=2000).values(wave_id=None))
        assert mismatch in preview()['blockers']
        session.execute(update(item).where(item.id==2000).values(wave_id=None))
        assert any('Unassigned import item' in reason for reason in preview()['blockers'])
        session.execute(update(obj).where(obj.id==2000).values(state=main.ObjectState.DISCOVERED))
        ready=preview()
        assert ready['recoverable'] and ready['bytes']==8000 and ready['objects']==2000
        session.execute(update(obj).where(obj.id==1).values(restored_at=main.utcnow()))
        assert any('past the unsubmitted state' in reason for reason in preview()['blockers'])


def test_wave_estimates_share_source_slot_and_scan_once(pricing_postgres,monkeypatch):
    from sqlalchemy import event
    main.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:
        session.add(main.Source(id=34,name='test',s3_bucket='test',destination_bucket='dest',aws_region='us-east-1',
                                discovery_inventory_objects=3))
        session.add(main.RuntimeSettings(id=1,activity_refresh_seconds=10))
        session.flush()
        for i,size in enumerate((1,10,11)):
            session.add(main.ObjectRecord(id=i+1,source_id=34,object_key=f'key-{i}',size_bytes=size,
                                          state=main.ObjectState.DISCOVERED))
        session.commit()
    with Session(pricing_postgres) as reader, Session(pricing_postgres) as other:
        reader.execute(text('SET TRANSACTION READ ONLY'))
        sql=[]
        def capture(_conn,_cur,statement,*_args):
            sql.append(' '.join(statement.lower().split()))
        event.listen(reader.connection(),'before_cursor_execute',capture)
        result=main.preview_automatic_waves(34,10,'','',reader,managed_read=True)
        assert (result['objects'],result['bytes'],result['oversized_objects'])==(3,22,1)
        assert len([q for q in sql if 'from objects' in q])==1
        def dynamic():
            return main.preview_dynamic_waves(34,'',3,'BULK',10,'',other,managed_read=True)
        assert dynamic().status_code==202
        other.rollback()
        reader.rollback()
        other.execute(text('SET TRANSACTION READ ONLY'))
        assert dynamic()['objects']==3
        assert other.get(main.RuntimeSettings,1).activity_refresh_seconds==10
        monkeypatch.setattr(main,'DYNAMIC_PREVIEW_MAX_OBJECTS',2)
        for count in (None, 3, 2):
            monkeypatch.setattr(main,'source_cached_inventory_count',lambda source:count)
            sql.clear()
            event.listen(other.connection(),'before_cursor_execute',capture)
            with pytest.raises(HTTPException) as skipped:
                dynamic()
            assert skipped.value.status_code==409
            assert skipped.value.headers['X-Raijin-Error-Code']=='DYNAMIC_PREVIEW_UNAVAILABLE'
            inventory=[q for q in sql if 'from objects' in q]
            if count==2:
                assert any('limit' in q for q in inventory)
            else:
                assert not inventory and not any('pg_try_advisory' in q for q in sql)
            other.rollback()


def test_previews_respect_global_slots_before_expensive_queries(pricing_postgres, monkeypatch):
    from sqlalchemy import event
    main.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:
        session.add(main.Source(id=24,name='test',s3_bucket='test',destination_bucket='dest',aws_region='us-east-1'))
        session.flush()
        session.add(main.Wave(id=12,source_id=24,name='w',status='COMPLETED',max_bytes=1,restore_days=1,restore_tier='BULK'))
        session.add(main.DynamicPipelineRun(id=8,source_id=24,status='IN_PROGRESS'))
        session.add(main.RuntimeSettings(id=1,max_throughput_mbps=500))
        session.commit()
    with Session(pricing_postgres) as one, Session(pricing_postgres) as two, Session(pricing_postgres) as reader:
        assert admission.try_admit(one,'operations',1) and admission.try_admit(two,'operations',2)
        sql=[]
        def capture(_conn,_cur,statement,*_args):
            sql.append(' '.join(statement.lower().split()))
        monkeypatch.setattr(main,'import_pipeline_recovery_assessment',lambda *_:pytest.fail('unexpected assessment'))
        for fn,identity in [(main.deep_audit_preview,12),(main.source_deep_audit_preview,24),
                            (main.import_pipeline_recovery_preview,8)]:
            reader.execute(text('SET TRANSACTION READ ONLY'))
            event.listen(reader.connection(),'before_cursor_execute',capture)
            assert fn(identity,reader,managed_read=True).status_code==202
            reader.rollback()
        assert not any('from objects' in q or 'from tasks' in q for q in sql)
        one.rollback()
        for fn,identity in [(main.deep_audit_preview,12),(main.source_deep_audit_preview,24)]:
            reader.execute(text('SET TRANSACTION READ ONLY'))
            assert fn(identity,reader,managed_read=True)['throughput_mbps']==500
            reader.rollback()


def test_final_source_reads_share_slots_and_count_current_revisions_once(pricing_postgres, monkeypatch):
    from sqlalchemy import event
    from app import console_source_series_reader
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    monkeypatch.setattr(console_read_panels, 'read', lambda *_: None)
    monkeypatch.setattr(console_source_series_reader, 'read', lambda *_: None)
    monkeypatch.setattr(main, 'source_completion_statistics', lambda _s, _source, completed: {'available':completed})
    with Session(engine) as session:
        session.add(main.RuntimeSettings(id=1))
        session.add(main.Source(id=7, name='result', s3_bucket='source', destination_bucket='dest',
                                aws_region='us-east-1', status='DISCOVERED'))
        session.flush()
        session.add_all([main.ObjectRecord(source_id=7, object_key='test', size_bytes=5, state='TRANSFERRED',
                                           delivery_integrity_status='OCI_ACCEPTED'),
                         main.ObjectRecord(source_id=7, object_key='old', size_bytes=9, state='FAILED',
                                           is_current_revision=False)])
        session.commit()
    statements = []
    def capture(_conn, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
    with Session(engine) as reader:
        connection = reader.connection()
        connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection, 'before_cursor_execute', capture)
        with Session(engine) as first, Session(engine) as second:
            assert admission.try_admit(first,'operations')
            assert admission.try_admit(second,'transfer-queue')
            assert main.source_completion_report(7, reader, managed_read=True).status_code == 202
            assert main.source_throughput_samples(7, 180, reader, managed_read=True).status_code == 202
            assert not any('from objects' in sql or 'from transfer_lane_' in sql for sql in statements)
        assert main.source_completion_report(7, reader, managed_read=True)['available']
        assert sum('from objects' in sql for sql in statements) == 1
        assert main.source_throughput_samples(7, 180, reader, managed_read=True)['points'] == []


def test_history_admission_one_round_trip_and_short_circuit():
    from sqlalchemy import event
    raw=os.getenv('RAIJIN_TEST_POSTGRES_URL')
    if not raw:
        pytest.skip('Set RAIJIN_TEST_POSTGRES_URL for isolated PostgreSQL tests')
    url=make_url(raw)
    assert url.host in {'127.0.0.1','localhost'} and url.database=='maintenance_test'
    engine=create_engine(url)
    observed=[]
    def attempt(connection,source):
        statements=[]
        def capture(_conn,_cursor,sql,*args):
            statements.append(sql)
        event.listen(connection,'before_cursor_execute',capture)
        try:
            result=admission.try_admit(connection,'pipeline-history',source)
        finally:
            event.remove(connection,'before_cursor_execute',capture)
        observed.append(len(statements))
        return result
    def slots(connection):
        return connection.scalars(text("""
            SELECT objid FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='advisory'
            AND classid=:namespace AND objsubid=2 AND granted ORDER BY objid
        """),{'namespace':admission._SLOT_NAMESPACE}).all()
    try:
        with engine.connect() as first, engine.connect() as second, engine.connect() as third:
            first.exec_driver_sql('SET TRANSACTION READ ONLY')
            assert attempt(first,24) and slots(first)==[0]
            assert not attempt(second,24) and not slots(second)
            assert attempt(second,25) and slots(second)==[1]
            assert not attempt(third,26) and not slots(third)
            first.commit()
            assert attempt(third,26) and slots(third)==[0]
            second.rollback()
            assert attempt(first,25) and slots(first)==[1]
            assert observed==[1]*6
    finally:
        engine.dispose()


def test_postgres_slots_serialize_contexts_and_release_on_transaction_end(monkeypatch):
    raw=os.getenv('RAIJIN_TEST_POSTGRES_URL')
    if not raw:
        pytest.skip('Set RAIJIN_TEST_POSTGRES_URL for isolated PostgreSQL tests')
    url=make_url(raw)
    assert url.host in {'127.0.0.1','localhost'} and url.database=='maintenance_test'
    engine=create_engine(url)
    sessions=[Session(engine) for _ in range(4)]
    try:
        first,duplicate,other,overflow=sessions
        # Global file history retains the key deployed before timeline integration.
        assert admission._FAMILY_NAMESPACE['transfer-file-history'] == 824209
        assert admission.try_admit(first,'transfer-file-history')
        assert not admission.try_admit(duplicate,'transfer-file-history')
        duplicate.rollback()
        assert admission.try_admit(other,'wave-report')
        assert not admission.try_admit(overflow,'transfer-throughput-history')
        overflow.rollback()
        first.rollback()
        assert admission.try_admit(overflow,'transfer-throughput-history')
        overflow.rollback()
        other.rollback()
        assert admission.try_admit(first,'operations',101) is True
        assert admission.try_admit(duplicate,'operations',101) is False
        duplicate.rollback()
        assert admission.try_admit(other,'operations',102) is True
        assert admission.try_admit(overflow,'observability') is False
        overflow.rollback()
        assert admission.try_admit(overflow,'waves',7) is False
        overflow.rollback()
        assert admission.try_admit(overflow,'source-summary',7) is False
        overflow.rollback()
        assert admission.try_admit(overflow,'tasks',7) is False
        overflow.rollback()
        assert admission.try_admit(overflow,'events',7) is False
        overflow.rollback()
        assert admission.try_admit(overflow,'sources') is False
        overflow.rollback()
        assert admission.try_admit(overflow,'project-summary',7) is False
        overflow.rollback()
        assert admission.try_admit(overflow,'project-waves',7) is False
        overflow.rollback()
        assert admission.try_admit(overflow,'project-catalog') is False
        overflow.rollback()
        for family in ('active-operations','transfer-queue','deep-audits','discovery-queue',
                       'flight-source','flight-project','flight-run','flight-global','observability-details','inventory',
                       'project-archive-preview','project-closure-preview','source-project-eligibility','pipeline-history','wave-configurations','restore-monitor','copy-retry-preview',
                       'executive-report-catalog','executive-report-configurations',
                       'oci-bucket-catalog','aws-connection-catalog','aws-secret-catalog','aws-regional-profiles','aws-connection-roles','aws-region-reference',
                       'backup-configuration','backup-bucket-catalog','admin-users','admin-web-bind','transfer-throughput-history',
                       'export-capabilities','export-list','export-status','wave-cost','source-cost',
                       'wave-objects','wave-report','wave-report-failures','wave-report-archive','wave-report-reasons','configuration-waves','task-detail','aws-auth-blocks'):
            assert admission.try_admit(overflow,family,7) is False
            overflow.rollback()
        # When the two real PostgreSQL slots are occupied, the endpoint must
        # stop before touching the legacy aggregate (no application tables are
        # present in this isolated database).
        monkeypatch.setattr(console_read_panels, 'read', lambda *_args, **_kwargs: None)
        monkeypatch.setattr(console_read_panels, 'current', lambda *_args, **_kwargs: None)
        for endpoint in (main.list_oci_bucket_cache,main.list_aws_connections,main.list_aws_secret_cache,main.console_list_users,main.console_get_web_bind,main.transfer_throughput_history):
            response=endpoint(session=overflow,managed_read=True)
            assert response.status_code==202
            overflow.rollback()
        from app import console_cost_parent_reads
        monkeypatch.setattr(main,'cost_settings_for_read',lambda *_:SimpleNamespace(cost_estimation_enabled=True))
        monkeypatch.setattr(main,'cost_estimation_enabled_for_read',lambda *_:True)
        monkeypatch.setattr(console_cost_parent_reads,'read',lambda *_args,**_kwargs:None)
        for endpoint in (main.get_wave_cost_estimate,main.get_source_cost_estimate):
            response=endpoint(7,session=overflow,managed_read=True)
            assert response.status_code==202
            overflow.rollback()
        response=main.observability(session=overflow,managed_read=True)
        assert response.status_code==202
        overflow.rollback()
        monkeypatch.setattr(main, 'migration_project_or_404', lambda *_args: SimpleNamespace(id=7))
        monkeypatch.setattr(main, 'project_closure_readiness', lambda *_args: pytest.fail('Readiness ran without admission'))
        response=main.migration_project_closure_preview(7,session=overflow,managed_read=True)
        assert response.status_code==202
        overflow.rollback()
        monkeypatch.setattr(main, 'source_or_404', lambda *_args: SimpleNamespace(id=7))
        # A transaction-local table supplies only the normal no-snapshot check;
        # rollback removes it without touching any existing application schema.
        overflow.execute(text('CREATE TEMP TABLE console_read_control (id integer, state text) ON COMMIT DROP'))
        response=main.source_summary(7,session=overflow,operational=True,managed_read=True)
        assert response.status_code==202
        overflow.rollback()
        monkeypatch.setattr(main, 'source_project_move_eligibility', lambda *_args: pytest.fail('Eligibility ran without admission'))
        response=main.get_source_project_move_eligibility(7,session=overflow,managed_read=True)
        assert response.status_code==202
        overflow.rollback()
        from app import console_pipeline_history as history
        monkeypatch.setattr(history,'read',lambda *_args,**_kwargs:None)
        monkeypatch.setattr(history,'metadata_page',lambda *_args,**_kwargs:pytest.fail('Fallback ran without admission'))
        response=main.source_pipeline_history(7,session=overflow,operational=True,managed_read=True)
        assert response.status_code==202
        overflow.rollback()
        from app import console_restore_monitor
        monkeypatch.setattr(console_restore_monitor,'read',lambda *_args,**_kwargs:None)
        response=main.restore_monitor(session=overflow,project_id=None,page=1,limit=5,managed_read=True)
        assert response.status_code==202
        overflow.rollback()
        response=main.copy_retry_preview(7,after_id=0,session=overflow,managed_read=True)
        assert response.status_code==202
        overflow.rollback()
        from app import executive_automation_http,executive_report_http
        monkeypatch.setattr(executive_automation_http,'engine',lambda:engine)
        assert executive_report_http.catalog(managed_read=True).status_code==202
        assert executive_report_http.configurations(managed_read=True).status_code==202
        first.rollback()
        assert admission.try_admit(overflow,'observability') is True
        assert admission.try_admit(duplicate,'operations',102) is False
        duplicate.rollback()
        other.rollback()
        assert admission.try_admit(duplicate,'operations',102) is True
        duplicate.rollback();overflow.rollback()
        large=2**40+123
        assert admission.try_admit(first,'waves',large) is True
        assert admission.try_admit(duplicate,'waves',large) is False
        duplicate.rollback()
        # Collisions must only reduce concurrency, never bypass the lock.
        assert admission.try_admit(duplicate,'waves',admission._scope_key(large)) is False
        duplicate.rollback();first.rollback()
        assert admission.try_admit(duplicate,'waves',large) is True
    finally:
        for session in sessions: session.close()
        engine.dispose()
