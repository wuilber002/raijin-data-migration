"""Actual routes, local auth/CSRF, native worker and private files; no cloud."""
import asyncio
from datetime import timedelta
import hashlib
import json
import time
from types import SimpleNamespace
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import event, func, select, text, update
from sqlalchemy.orm import sessionmaker
from sqlalchemy.exc import OperationalError

from app import (main, console_export_http as api, console_export_jobs as jobs,
    console_export_inputs as inputs, console_export_resources as resources,
    console_export_runtime as runtime, console_export_lifecycle as lifecycle,
    console_export_store as files, console_read_models as rm, console_read_scope as scope)
from app.web_auth import load_web_auth_settings
from test_maintenance_http import client_for, http_runtime
from test_console_export_native_source_report import AT, KEY, KEY_GENERATION, payload, legacy_csv
from test_console_export_resources_runtime import tick
from test_cost_pricing_reads_postgres import pricing_postgres

BASE='/api/console-exports'


@pytest.fixture(params=['sqlite','postgresql'])
def service(request, tmp_path, monkeypatch):
    if request.param=='sqlite':
        engine,directory=request.getfixturevalue('http_runtime')
    else:
        engine=request.getfixturevalue('pricing_postgres');directory=tmp_path
        main.Base.metadata.create_all(engine)
        factory=sessionmaker(bind=engine,expire_on_commit=False)
        monkeypatch.setattr(main,'SessionLocal',factory)
        monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE':'local',
            'RAIJIN_WEB_BIND_HOST':'127.0.0.1','RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
        with factory.begin() as session:
            session.add(main.RuntimeSettings(id=1))
            for role in ['ADMIN','OPERATOR','VIEWER']:
                user=main.ConsoleUser(username=role.lower(),role=role,password_hash='unused',must_change_password=False)
                session.add(user);session.flush()
                session.add(main.ConsoleSession(user_id=user.id,token_hash=main.hash_opaque_token(role),
                    csrf_hash=main.hash_opaque_token('csrf'),idle_expires_at=main.utcnow()+timedelta(hours=1),expires_at=main.utcnow()+timedelta(hours=1)))
    monkeypatch.setattr(main, 'engine', engine)
    monkeypatch.setattr(jobs, 'now', lambda: AT)
    rm.metadata.create_all(engine); scope.metadata.create_all(engine)
    resources.metadata.create_all(engine); lifecycle.metadata.create_all(engine)
    store=files.Store(directory/'exports'); store.initialize(); store.bind_identity('e'*32)
    config=runtime.Config(store, KEY, KEY_GENERATION, 'e'*32)
    monkeypatch.setattr(runtime, 'configured', lambda: config)
    with main.SessionLocal.begin() as session:
        session.add(main.Source(id=11,name='dummy-source',s3_bucket='dummy-bucket',aws_region='us-east-1',destination_bucket='dummy-destination'))
    with engine.begin() as connection:
        inputs.install(connection)
        connection.execute(rm.control.insert().values(id=1,tenant_id='root-namespace',capture_enabled=True,
            baseline_complete=True,generation='d'*32,version=17,state='SHADOW',updated_at=AT,consecutive_failures=0))
        rm._store(connection,rm.state(connection),'ui/source-report',11,17,payload(),computed_at=AT)
        resources.configure(connection,tenant='installation',binding=config.binding,enabled=True,
            policy=resources.Policy(min_free_bytes=1))
    return SimpleNamespace(engine=engine,store=store,config=config,viewer=client_for('VIEWER'))


def request(service, **values):
    body=dict(kind='source-report',scope_id=11,request_key=uuid4().hex);body.update(values)
    return service.viewer.post(BASE,json=body)


def ready(service, identity):
    for _ in range(200):
        result=service.viewer.get(f'{BASE}/{identity}');assert result.status_code==200,result.text
        if result.json()['state']=='READY':return result.json()
        assert tick(service)
    pytest.fail('Native API job did not converge')


def test_managed_export_reads_wait_before_catalog_work(service,monkeypatch):
    from app import console_read_admission as admission
    calls=[]
    monkeypatch.setattr(admission,'try_admit',lambda _connection,family,owner:calls.append((family,owner)) or False)
    for path,family in ((BASE+'/capabilities','export-capabilities'),(BASE+'?limit=20','export-list'),
                        (BASE+'/'+'a'*32,'export-status')):
        response=service.viewer.get(path+('&' if '?' in path else '?')+'managed_read=true')
        assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
        assert calls[-1][0]==family and calls[-1][1]>0
    assert service.viewer.get(BASE+'?limit=20').status_code==200
    assert len(calls)==3


def test_managed_export_http_waits_for_real_postgres_slots(service):
    from sqlalchemy.orm import Session
    from app import console_read_admission as admission
    if service.engine.dialect.name!='postgresql':pytest.skip('Requires PostgreSQL advisory locks')
    with Session(service.engine) as first,Session(service.engine) as second:
        assert admission.try_admit(first,'operations',1)
        assert admission.try_admit(second,'operations',2)
        for path in (BASE+'/capabilities',BASE+'?limit=20',BASE+'/'+'a'*32):
            response=service.viewer.get(path+('&' if '?' in path else '?')+'managed_read=true')
            assert response.status_code==202 and response.json()['raijin_async_read']['state']=='WAITING'
        first.rollback()
        assert service.viewer.get(BASE+'?limit=20&managed_read=true').status_code==200


def test_actual_auth_csrf_owner_binding_and_strict_request_shape(service):
    assert TestClient(main.app).get(BASE+'/capabilities').status_code==401
    assert service.viewer.post(BASE,json={},headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    for extra in ({'owner_id':1},{'tenant_id':'foreign'},{'input_limit':1}):
        assert request(service,**extra).status_code==422
    for extra in ({'scope_id':True},{'scope_id':'11'},{'request_key':'../bad'}):
        assert request(service,**extra).status_code==422
    created=request(service);assert created.status_code==202,created.text
    identity=created.json()['job_id']
    for role in ['ADMIN','OPERATOR']:
        client=client_for(role)
        assert client.get(f'{BASE}/{identity}').status_code==404
        assert client.get(f'{BASE}/{identity}/download').status_code==404
        assert client.post(f'{BASE}/{identity}/cancel').status_code==404
        assert client.delete(f'{BASE}/{identity}').status_code==404
        assert client.get(BASE).json()['items']==[]
    with service.engine.connect() as connection:
        owner=connection.scalar(select(main.ConsoleUser.id).where(main.ConsoleUser.username=='viewer'))
        assert jobs._get(connection,identity)['owner_id']==owner
        assert connection.scalar(select(func.count()).select_from(lifecycle.pins))==0


def test_default_off_capability_never_reads_journals_or_creates_files(service,monkeypatch):
    monkeypatch.setattr(runtime,'configured',lambda:None)
    monkeypatch.setattr(resources,'state',lambda *_a,**_k:pytest.fail('Default-OFF queried resources'))
    assert service.viewer.get(BASE+'/capabilities').json()==dict(protocol=1,configured=False,accepting=False,kinds=[],ownership_mode='USER')
    assert {path.name for path in service.store.root.iterdir()}=={files.ROOT_MARKER,files.IDENTITY_MARKER}


@pytest.mark.parametrize('mode',['configured','disabled','promoted-without-storage','broken-storage'])
def test_direct_csv_get_cannot_bypass_async_mode_or_admit_work(service,monkeypatch,mode):
    def forbidden(*_a,**_k):pytest.fail('A migrated CSV GET generated, serialized or admitted work')
    monkeypatch.setattr(main,'source_report',forbidden)
    monkeypatch.setattr(resources,'request',forbidden)
    for method in ('create_job','write_part','initialize'):
        monkeypatch.setattr(files.Store,method,forbidden)
    if mode=='disabled':
        with service.engine.begin() as connection:connection.execute(resources.control.update().values(enabled=False))
    elif mode=='promoted-without-storage':
        monkeypatch.setattr(runtime,'configured',lambda:None)
        with service.engine.begin() as connection:
            current=rm.state(connection)
            rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route='source-report',scope_id=11,
                enabled=True,verified_version=17,verified_at=AT),('tenant_id','route','scope_id'),('enabled',))
    elif mode=='broken-storage':
        def broken():raise jobs.Unavailable('EXPORT_RUNTIME_CONFIGURATION_INVALID')
        monkeypatch.setattr(runtime,'configured',broken)
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(service.engine,'before_cursor_execute',observe)
    try:
        result=service.viewer.get('/api/sources/11/report.csv',follow_redirects=False)
        assert result.status_code==303,result.text
        assert result.headers['location']=='/?export=source-report&scope_id=11'
        assert result.headers['cache-control']=='no-store'
        # No public argument can request the internal reference bypass.
        assert service.viewer.get('/api/sources/11/report.csv?console_projection_validation=true',follow_redirects=False).status_code==303
    finally:event.remove(service.engine,'before_cursor_execute',observe)
    assert not any(token in sql for sql in statements for token in ('from objects','from waves','from transfer_queue_items','from transfer_lane_segments','from console_read_snapshots','from console_export_parts'))
    with service.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(jobs.jobs))==0
    # Delete the SAME promoted scope. A different, unpromoted source would
    # intentionally retain default-OFF behavior in a per-source rollout.
    with service.engine.begin() as connection:connection.execute(text('DELETE FROM sources WHERE id=11'))
    assert service.viewer.get('/api/sources/11/report.csv',follow_redirects=False).status_code==404


def test_direct_csv_default_off_and_internal_reference_keep_legacy_bytes(service,monkeypatch):
    monkeypatch.setattr(runtime,'configured',lambda:None)
    monkeypatch.setattr(main,'source_report',lambda *_a,**_k:payload())
    result=service.viewer.get('/api/sources/11/report.csv',follow_redirects=False)
    assert result.status_code==200 and result.content==legacy_csv(payload())
    assert result.headers['content-type'].startswith('text/csv')


@pytest.mark.parametrize('identity',[0,-1,2**63,10**80])
def test_direct_csv_rejects_invalid_scope_before_any_sql_binding(service,monkeypatch,identity):
    def forbidden(*_a,**_k):pytest.fail('Invalid scope reached SQL/configuration or serialization')
    monkeypatch.setattr(main,'source_report',forbidden)
    monkeypatch.setattr(runtime,'configured',forbidden)
    result=service.viewer.get(f'/api/sources/{identity}/report.csv',follow_redirects=False)
    assert result.status_code==422 and result.json()['code']=='EXPORT_SCOPE_INVALID'


def test_admission_scope_root_readiness_and_quotas_do_not_fallback_or_build(service,monkeypatch):
    def forbidden(*_a,**_k):pytest.fail('HTTP admission generated/read files')
    for method in ['create_job','write_part','available_bytes','initialize']:
        monkeypatch.setattr(files.Store,method,forbidden)
    assert request(service,kind='source-inventory').json()['code']=='EXPORT_ADAPTER_NOT_READY'
    assert request(service,scope_id=0).status_code==422
    assert request(service,scope_id=999).status_code==404
    with service.engine.begin() as connection:
        connection.execute(scope.activation.insert().values(tenant_id='root-namespace',kind='SOURCE',identity=999))
    assert request(service).json()['code']=='EXPORT_SCOPE_UNAVAILABLE'
    with service.engine.begin() as connection:
        connection.execute(scope.members.insert().values(tenant_id='root-namespace',source_id=11))
    for _ in range(4):assert request(service).status_code==202
    assert request(service).json()['code']=='EXPORT_AGGREGATE_QUOTA_EXCEEDED'
    with service.engine.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(state='SUSPENDED'))
    assert service.viewer.get(BASE+'/capabilities').json()['accepting'] is False
    assert request(service).json()['code']=='EXPORT_ROOT_NOT_READY'


def test_repeated_intent_survives_policy_disable_and_expiry_without_new_reservation(service,monkeypatch):
    key=uuid4().hex;first=request(service,request_key=key).json()
    with service.engine.begin() as connection:
        resources.configure(connection,tenant='installation',binding=service.config.binding,enabled=False,
            policy=resources.Policy(owner_jobs=2,min_free_bytes=1))
    assert request(service,request_key=key).json()==first
    assert request(service,request_key=key,kind='events',scope_id=0).json()['code']=='EXPORT_REQUEST_CONFLICT'
    monkeypatch.setattr(jobs,'now',lambda:AT+timedelta(days=2))
    expired=request(service,request_key=key).json()
    assert expired['job_id']==first['job_id'] and expired['state']=='EXPIRED'
    with service.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==1
        assert connection.scalar(select(func.count()).select_from(jobs.jobs))==1


def test_owner_pages_are_bounded_metadata_only_with_cursor_and_precision(service,monkeypatch):
    for _ in range(3):assert request(service).status_code==202
    def forbidden(*_a,**_k):pytest.fail('Metadata GET touched files/input')
    monkeypatch.setattr(files.Store,'reader',forbidden);monkeypatch.setattr(inputs,'point',forbidden)
    statements=[]
    def observed(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(service.engine,'before_cursor_execute',observed)
    try:
        first=service.viewer.get(BASE+'?limit=2').json()
        second=service.viewer.get(BASE,params=dict(limit=2,after=first['next'])).json()
    finally:event.remove(service.engine,'before_cursor_execute',observed)
    assert len(first['items'])==2 and len(second['items'])==1 and second['next'] is None
    assert len({item['job_id'] for item in first['items']+second['items']})==3
    body=json.dumps(first)
    for secret in ['lease_token','checkpoint','signature','signing_key','root_namespace','input_id',KEY]:assert secret not in body
    assert all(type(item['size_bytes']) is str and type(item['scope_id']) is str for item in first['items'])
    assert not any(marker in sql for sql in statements for marker in ['from objects','from waves','from sources','count(', 'sum(', 'console_export_input_parts'])
    assert service.viewer.get(BASE,params=dict(after='x'*257)).status_code==422
    assert service.viewer.get(BASE,params=dict(after='not-a-cursor')).status_code==422
    assert service.viewer.get(BASE+'?limit=21').status_code==422


def test_native_download_exact_bytes_head_range_and_no_pins_on_read_metadata(service):
    created=request(service).json();identity=created['job_id']
    assert service.viewer.get(f'{BASE}/{identity}/download').status_code==409
    result=ready(service,identity)
    assert result['data_version']=='17' and result['data_as_of']==AT.isoformat()
    head=service.viewer.head(f'{BASE}/{identity}/download')
    assert head.status_code==200 and not head.content
    assert service.viewer.get(f'{BASE}/{identity}/download',headers={'Range':'bytes=0-1'}).status_code==416
    with service.engine.connect() as connection:assert connection.scalar(select(func.count()).select_from(lifecycle.pins))==0
    response=service.viewer.get(f'{BASE}/{identity}/download')
    assert response.status_code==200,response.text
    assert response.content==legacy_csv(payload())
    assert int(response.headers['content-length'])==len(response.content)
    assert response.headers['content-disposition']=='attachment; filename="source-11-report.csv"'
    assert 'no-store' in response.headers['cache-control']
    with service.engine.connect() as connection:assert connection.scalar(select(func.count()).select_from(lifecycle.pins))==0


def test_corrupt_artifact_is_rejected_before_csv_headers_and_pin_is_closed(service):
    identity=request(service).json()['job_id'];ready(service,identity)
    path=next((service.store.root/identity).glob('*.part'));path.chmod(0o600);path.write_bytes(b'broken');path.chmod(0o400)
    result=service.viewer.get(f'{BASE}/{identity}/download')
    assert result.status_code==409 and 'content-disposition' not in result.headers
    assert result.headers['content-type'].startswith('application/json')
    with service.engine.connect() as connection:assert connection.scalar(select(func.count()).select_from(lifecycle.pins))==0


def test_cancel_and_remove_only_fence_derived_jobs_not_domain_or_quota(service):
    identity=request(service).json()['job_id']
    result=service.viewer.post(f'{BASE}/{identity}/cancel');assert result.status_code==200,result.text
    assert result.json()['cancelled'] and result.json()['job']['state']=='CANCELLED'
    assert service.viewer.post(f'{BASE}/{identity}/cancel').json()['cancelled'] is False
    assert service.viewer.delete(f'{BASE}/{identity}').status_code==202
    with service.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==1
        assert resources.reservation(connection,identity)['state']=='RETIRING'
        assert connection.scalar(select(func.count()).select_from(main.Source))==1
        assert connection.scalar(select(func.count()).select_from(main.Task))==0
        assert connection.scalar(select(func.count()).select_from(main.Wave))==0


def test_managed_response_closes_even_if_headers_cannot_be_sent():
    class Download:
        row=dict(job_id='a'*32,scope_id=11,kind='source-report',size_bytes=3)
        closed=False
        def chunks(self):yield b'csv'
        def close(self):self.closed=True
    service=Download();response=api.DownloadResponse(service)
    async def failed_send(_message):raise OSError('disconnected before first byte')
    async def receive():await asyncio.Event().wait()
    with pytest.raises(Exception):
        asyncio.run(response(dict(type='http',asgi=dict(spec_version='2.4')),receive,failed_send))
    assert service.closed


def test_noauth_console_has_explicit_shared_local_owner_zero(service,monkeypatch):
    monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({}))
    client=TestClient(main.app)
    result=client.post(BASE,json=dict(kind='source-report',scope_id=11,request_key=uuid4().hex))
    assert result.status_code==202,result.text
    with service.engine.connect() as connection:assert jobs._get(connection,result.json()['job_id'])['owner_id']==0


def test_provider_sql_and_path_details_are_never_returned_on_database_failure(service,monkeypatch):
    def broken(*_a,**_k):
        raise OperationalError('SELECT private_sql FROM secrets',{'key':'DO_NOT_EXPOSE'},Exception('/private/path token'))
    monkeypatch.setattr(resources,'request',broken)
    response=request(service)
    assert response.status_code==503
    for forbidden in ['private_sql','DO_NOT_EXPOSE','/private/path','token']:
        assert forbidden not in response.text
    with service.engine.connect() as connection:assert resources.state(connection)['reserved_jobs']==0


def test_maintenance_blocks_new_generation_but_allows_metadata_and_frozen_file_read(service):
    identity=request(service).json()['job_id'];ready(service,identity)
    from app import maintenance
    maintenance.enter(service.engine,actor='test',reason='Local maintenance boundary')
    assert request(service).status_code==423
    assert service.viewer.post(f'{BASE}/{identity}/cancel').status_code==423
    assert service.viewer.delete(f'{BASE}/{identity}').status_code==423
    assert service.viewer.get(BASE).status_code==200
    assert service.viewer.get(f'{BASE}/{identity}/download').content==legacy_csv(payload())


def test_metadata_body_limits_and_json_are_enforced_before_request_admission(service):
    for headers,body,status in [
            ({'content-type':'application/json'},b' '*2049,413),
            ({'content-type':'text/plain'},b'{}',415),
            ({'content-type':'application/json','content-length':'invalid'},b'{}',400)]:
        result=service.viewer.post(BASE,content=body,headers=headers)
        assert result.status_code==status,result.text
    with service.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==0
        assert connection.scalar(select(func.count()).select_from(jobs.jobs))==0


@pytest.mark.parametrize('service',['postgresql'],indirect=True)
def test_download_pin_lock_wait_is_bounded_and_does_not_leak_slot(service):
    identity=request(service).json()['job_id'];ready(service,identity)
    with service.engine.begin() as blocker:
        resources.state(blocker,locked=True)
        start=time.monotonic()
        response=service.viewer.get(f'{BASE}/{identity}/download')
        assert response.status_code==503,response.text
        assert time.monotonic()-start<3
    with service.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(lifecycle.pins))==0


def test_http_retry_never_adopts_unreserved_internal_jobs(service):
    key=uuid4().hex
    with service.engine.begin() as connection:
        owner=connection.scalar(select(main.ConsoleUser.id).where(main.ConsoleUser.username=='viewer'))
        value=jobs.request(connection,tenant='installation',owner=owner,kind='source-report',scope=11,
            request_key=key,byte_limit=1024,retention_seconds=3600)
    response=request(service,request_key=key)
    assert response.status_code==409 and response.json()['code']=='EXPORT_RESERVATION_UNAVAILABLE'
    with service.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==0
        assert resources.reservation(connection,value['job_id']) is None
        assert jobs._get(connection,value['job_id'])['state']=='PREPARING'
