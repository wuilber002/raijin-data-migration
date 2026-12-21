"""Real authentication, maintenance admission and mock-only explicit probes."""
from datetime import timedelta
from types import SimpleNamespace
from uuid import uuid4
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event,select,text
from sqlalchemy.orm import sessionmaker

from app import main,maintenance,console_validation_evidence as evidence
from app.web_auth import load_web_auth_settings
from test_maintenance_http import http_runtime,client_for
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture(params=['sqlite','postgresql'])
def validation_runtime(request,monkeypatch):
    if request.param=='sqlite':
        engine,_=request.getfixturevalue('http_runtime')
    else:
        engine=request.getfixturevalue('pricing_postgres')
        main.Base.metadata.create_all(engine)
        factory=sessionmaker(bind=engine,expire_on_commit=False)
        monkeypatch.setattr(main,'SessionLocal',factory)
        monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({
            'RAIJIN_WEB_AUTH_MODE':'local','RAIJIN_WEB_BIND_HOST':'127.0.0.1',
            'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
        with factory.begin() as session:
            session.add(main.RuntimeSettings(id=1))
            for role in ('ADMIN','OPERATOR','VIEWER'):
                user=main.ConsoleUser(username=role.lower(),role=role,password_hash='unused',must_change_password=False)
                session.add(user);session.flush()
                session.add(main.ConsoleSession(user_id=user.id,token_hash=main.hash_opaque_token(role),
                    csrf_hash=main.hash_opaque_token('csrf'),idle_expires_at=main.utcnow()+timedelta(hours=1),
                    expires_at=main.utcnow()+timedelta(hours=1)))
    with engine.begin() as c:evidence.install(c)
    with main.SessionLocal.begin() as session:
        session.add(main.MigrationProject(id=7,name='one'))
    monkeypatch.setattr(main,'read_oci_runtime_config',lambda:pytest.fail('Unexpected cloud/config read'))
    yield engine


@pytest.mark.parametrize('path,reader',[
    ('/api/readiness','VIEWER'),('/api/oci/iam-preflight','ADMIN')])
def test_get_only_reads_last_evidence_even_in_maintenance(validation_runtime,monkeypatch,path,reader):
    engine=validation_runtime
    def forbidden(*_a,**_kw):pytest.fail('GET attempted a credential probe')
    monkeypatch.setattr(main,'collect_oci_readiness',forbidden)
    monkeypatch.setattr(main,'collect_oci_iam_preflight',forbidden)
    maintenance.enter(engine,actor='test',reason='read-only evidence')
    for _ in range(2):
        response=client_for(reader).get(path)
        assert response.status_code==200,response.text
        assert response.json()['evidence']['state']=='NOT_COLLECTED'
        assert response.json()['evidence']['current_validation'] is False
        assert response.headers['cache-control']=='no-store'
    assert maintenance.status(engine)['operations']==[]
    with engine.connect() as c:
        assert c.execute(select(evidence.results)).first() is None


@pytest.mark.parametrize('path,helper',[
    ('/api/readiness/validate?project_id=7','collect_oci_readiness'),
    ('/api/oci/iam-preflight/validate','collect_oci_iam_preflight')])
def test_explicit_admin_intent_is_admitted_and_same_request_never_replays(validation_runtime,monkeypatch,path,helper):
    engine=validation_runtime;calls=[]
    def probe(**kwargs):
        operations=maintenance.status(engine)['operations']
        assert len(operations)==1 and operations[0]['component'].startswith('HTTP POST ')
        calls.append(kwargs.get('project_id'))
        return dict(ready=True,checks=[dict(name='mock',status='OK',detail='tested')])
    monkeypatch.setattr(main,helper,probe)
    admin=client_for('ADMIN');intent=dict(request_key=uuid4().hex)
    for role in ('VIEWER','OPERATOR'):
        assert client_for(role).post(path,json=intent).status_code==403
    assert TestClient(main.app).post(path,json=intent).status_code==401
    assert admin.post(path,json=intent,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    assert admin.post(path,json={}).status_code==422
    response=admin.post(path,json=intent)
    assert response.status_code==200,response.text
    assert response.json()['evidence']['current_validation'] is True
    repeated=admin.post(path,json=intent)
    assert repeated.status_code==200 and not repeated.json()['evidence']['current_validation']
    assert len(calls)==1 and calls[0]==(7 if 'readiness' in path else None)
    assert maintenance.status(engine)['operations']==[]
    maintenance.enter(engine,actor='test',reason='no new probes')
    assert admin.post(path,json={'request_key':uuid4().hex}).status_code==423
    assert len(calls)==1


def test_failed_probe_keeps_last_result_without_raw_errors(validation_runtime,monkeypatch):
    admin=client_for('ADMIN')
    monkeypatch.setattr(main,'collect_oci_iam_preflight',lambda:dict(ready=True,checks=[]))
    assert admin.post('/api/oci/iam-preflight/validate',json={'request_key':uuid4().hex}).status_code==200
    def fail():raise RuntimeError('RAW SECRET OCI TOKEN SQL PASSWORD')
    monkeypatch.setattr(main,'collect_oci_iam_preflight',fail)
    intent={'request_key':uuid4().hex}
    failure=admin.post('/api/oci/iam-preflight/validate',json=intent)
    assert failure.status_code==503 and 'SECRET' not in failure.text
    result=admin.get('/api/oci/iam-preflight')
    assert result.status_code==200 and result.json()['ready']
    assert result.json()['evidence']['state']=='FAILED' and 'SECRET' not in result.text
    assert admin.post('/api/oci/iam-preflight/validate',json=intent).status_code==200
    with validation_runtime.connect() as c:
        assert 'SECRET' not in str(c.execute(select(evidence.results)).all())


def test_missing_project_and_unknown_running_intent_do_not_probe(validation_runtime,monkeypatch):
    monkeypatch.setattr(main,'collect_oci_readiness',lambda **_kw:pytest.fail('Unexpected probe'))
    admin=client_for('ADMIN');intent={'request_key':uuid4().hex}
    assert admin.get('/api/readiness?project_id=999').status_code==404
    assert admin.post('/api/readiness/validate?project_id=999',json=intent).status_code==404
    with validation_runtime.begin() as c:
        owner=c.scalar(text("SELECT id FROM console_users WHERE role='ADMIN'"))
        evidence.claim(c,'readiness',7,intent['request_key'],owner)
    response=admin.post('/api/readiness/validate?project_id=7',json=intent)
    assert response.status_code==200 and response.json()['evidence']['state']=='RUNNING'
    assert not response.json()['evidence']['current_validation']


def test_missing_store_fails_closed_without_creating_it(validation_runtime):
    with validation_runtime.begin() as c:evidence.results.drop(c)
    response=client_for('ADMIN').get('/api/oci/iam-preflight')
    assert response.status_code==503 and 'SELECT' not in response.text


def test_busy_probe_does_not_duplicate_sdk_calls_or_block_last_result_read(validation_runtime,monkeypatch):
    entered,release=Event(),Event()
    def probe():
        entered.set()
        assert release.wait(10)
        return dict(ready=True,checks=[])
    monkeypatch.setattr(main,'collect_oci_iam_preflight',probe)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future=pool.submit(client_for('ADMIN').post,'/api/oci/iam-preflight/validate',json={'request_key':uuid4().hex})
        try:
            assert entered.wait(5)
            response=client_for('ADMIN').post('/api/readiness/validate',json={'request_key':uuid4().hex})
            assert response.status_code==409 and response.json()['code']=='VALIDATION_PROBE_BUSY'
            history=client_for('ADMIN').get('/api/oci/iam-preflight')
            assert history.status_code==200 and history.json()['evidence']['state']=='RUNNING'
        finally:release.set()
        assert future.result(timeout=10).status_code==200


def test_lost_probe_session_cannot_publish_fresh_validation(validation_runtime,monkeypatch):
    @contextmanager
    def lost(_engine):yield lambda:False
    monkeypatch.setattr(evidence,'probe_lock',lost)
    monkeypatch.setattr(main,'collect_oci_iam_preflight',lambda:dict(ready=True,checks=[]))
    admin=client_for('ADMIN')
    result=admin.post('/api/oci/iam-preflight/validate',json={'request_key':uuid4().hex})
    assert result.status_code==503
    history=admin.get('/api/oci/iam-preflight').json()
    assert not history['ready'] and history['evidence']['state']=='FAILED'
    assert history['evidence']['checked_at'] is None


def test_scoped_collector_detaches_metadata_before_any_mock_sdk_io(validation_runtime,monkeypatch):
    engine=validation_runtime
    with main.SessionLocal.begin() as s:
        s.add(main.MigrationProject(id=8,name='other'))
        s.add_all([main.Source(id=10,name='active',migration_project_id=7,s3_bucket='src',
            aws_connection_id=1,aws_region='us-east-1',destination_bucket='only-active'),
            main.Source(id=11,name='archived',migration_project_id=7,s3_bucket='src',
            aws_connection_id=1,aws_region='us-east-1',destination_bucket='skip-archived',archived_at=main.utcnow()),
            main.Source(id=12,name='other',migration_project_id=8,s3_bucket='src',
            aws_connection_id=1,aws_region='us-east-1',destination_bucket='skip-other')])
        # SQLite fixture has no AWS connection; PG's minimal fixture already has it.
        if s.get(main.AwsConnection,1) is None:
            s.add(main.AwsConnection(id=1,label='mock',secret_ocid='mock',aws_account_id='123456789012',
                default_region='us-east-1',control_bucket='mock'))
    with main.SessionLocal() as session:
        calls=[]
        def config():
            assert not session.in_transaction()
            return dict(secret_ocids={})
        def aws(connection):
            assert not session.in_transaction()
            list(connection.regions)
            calls.append(connection.id)
            return dict(aws_account_id='123456789012',regions=[])
        storage=SimpleNamespace(list_objects=lambda ns,bucket,**kw:calls.append(bucket))
        fake=SimpleNamespace(auth=SimpleNamespace(signers=SimpleNamespace(
            InstancePrincipalsSecurityTokenSigner=lambda:object())),secrets=SimpleNamespace(SecretsClient=lambda *_a,**_kw:object()))
        monkeypatch.setitem(sys.modules,'oci',fake)
        monkeypatch.setattr(main,'read_oci_runtime_config',config)
        monkeypatch.setattr(main,'oci_object_storage_client',lambda *_a:storage)
        monkeypatch.setattr(main,'resolve_object_storage_namespace',lambda *_a,**_kw:('mock','CONFIGURED'))
        monkeypatch.setattr(main,'validate_aws_connection',aws)
        result=main.collect_oci_readiness(project_id=7,session=session)
        assert calls==[1,'only-active']
        assert any(r['name']=='Bucket OCI only-active' for r in result['checks'])
