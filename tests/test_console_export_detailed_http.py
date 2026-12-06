"""Five public CSVs: real auth, migration, PG snapshot, files and retention."""
from datetime import timedelta
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
import os
import subprocess
import sys
import threading
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, func, select, text, update
from sqlalchemy.orm import sessionmaker

from app import main, maintenance, console_read_models as rm
from app import console_export_jobs as jobs, console_export_resources as resources
from app import console_export_runtime as runtime, console_export_pg_attempts as attempts
from app import console_export_pg_supervisor as supervisor
from app import console_export_setup as setup
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION
from app.web_auth import load_web_auth_settings
from test_console_export_pg_supervisor import native, service, worker_database, csv_database, data, legacy
from test_maintenance_http import client_for

BASE='/api/console-exports'
REVISION='b'*40
CASES=[('source-inventory',1,'/api/sources/1/inventory.csv','source-1-inventory.csv'),
    ('project-inventory',1,'/api/migration-projects/1/inventory.csv','migration-project-1-inventory.csv'),
    ('wave-manifest',1,'/api/waves/1/manifest.csv','wave-1-manifest.csv'),
    ('tasks',0,'/api/tasks.csv','tasks.csv'),('events',0,'/api/events.csv','events.csv')]


@pytest.fixture(scope='module')
def deployed(worker_database):
    engine,_=worker_database
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    return engine


@pytest.fixture
def web(deployed,native,tmp_path,monkeypatch):
    factory=sessionmaker(bind=native.engine,expire_on_commit=False)
    monkeypatch.setattr(main,'SessionLocal',factory)
    monkeypatch.setattr(main,'engine',native.engine)
    monkeypatch.setattr(main,'RAIJIN_BUILD_REVISION',REVISION)
    monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE':'local',
        'RAIJIN_WEB_BIND_HOST':'127.0.0.1','RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    monkeypatch.setenv('RAIJIN_BUILD_REVISION',REVISION)
    monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED','1')
    monkeypatch.setenv('RAIJIN_COMPONENT_HEARTBEAT_DIR',str(tmp_path))
    monkeypatch.setenv('RAIJIN_COMPONENT_HEARTBEAT_FILE',str(tmp_path/'console-detailed-export.json'))
    monkeypatch.setattr(runtime,'configured',lambda:native.config)
    with native.engine.begin() as connection:
        current=resources.state(connection)
        resources.configure(connection,tenant=current['tenant_id'],binding=native.config.binding,enabled=True,
            policy=replace(current['policy'],owner_output_bytes=32*1024**3,global_output_bytes=64*1024**3))
    with factory.begin() as session:
        for role in ('VIEWER','ADMIN','OPERATOR'):
            user=session.scalar(select(main.ConsoleUser).where(main.ConsoleUser.username==role.lower()))
            if user is None:
                user=main.ConsoleUser(username=role.lower(),role=role,password_hash='unused',must_change_password=False)
                session.add(user);session.flush()
            login=session.scalar(select(main.ConsoleSession).where(main.ConsoleSession.token_hash==main.hash_opaque_token(role)))
            if login is None:
                login=main.ConsoleSession(user_id=user.id,token_hash=main.hash_opaque_token(role),csrf_hash=main.hash_opaque_token('csrf'))
                session.add(login)
            login.idle_expires_at=main.utcnow()+timedelta(hours=1);login.expires_at=login.idle_expires_at;login.revoked_at=None
    supervisor.Heartbeat(threading.Event()).write('READY')
    return SimpleNamespace(**vars(native),viewer=client_for('VIEWER'),root=tmp_path)


def create(web,kind='source-inventory',scope=1,key=None):
    return web.viewer.post(BASE,json={'kind':kind,'scope_id':scope,'request_key':key or uuid4().hex})


def counts(web):
    with web.engine.connect() as connection:
        return (connection.scalar(select(func.count()).select_from(jobs.jobs)),resources.state(connection)['reserved_jobs'])


@pytest.mark.parametrize('kind,scope,path,filename',CASES)
def test_all_five_public_workflows_preserve_bytes_and_never_build_in_http(web,monkeypatch,kind,scope,path,filename):
    expected=legacy(web.data,kind,scope)
    before=[]
    def observe(_c,_cur,sql,*_args):before.append(' '.join(sql.lower().split()))
    def forbid(*_args,**_kwargs):pytest.fail('HTTP generated/read export files or started a snapshot')
    with monkeypatch.context() as guard:
        for name in ('create_job','write_part','initialize','available_bytes'):guard.setattr(type(web.store),name,forbid)
        guard.setattr(supervisor.worker,'execute',forbid)
        event.listen(web.engine,'before_cursor_execute',observe)
        try:
            capabilities=web.viewer.get(BASE+'/capabilities')
            assert capabilities.status_code==200,capabilities.text
            assert set(capabilities.json()['kinds'])==attempts.point.KINDS  # Root stays OFF.
            direct=web.viewer.get(path,follow_redirects=False)
            assert direct.status_code==303 and direct.headers['location']==f'/?export={kind}&scope_id={scope}'
            assert counts(web)==(0,0)
            response=create(web,kind,scope)
            assert response.status_code==202,response.text
        finally:event.remove(web.engine,'before_cursor_execute',observe)
    assert not any(' from '+table in sql or ' join '+table in sql for sql in before
        for table in ('objects','tasks','events','transfer_queue_items','console_read_snapshots','wave_recovery_snapshots'))
    identity=response.json()['job_id']
    assert response.json()['state']=='PREPARING' and response.json()['download_url'] is None
    with web.engine.connect() as connection:
        assert attempts._get(connection,identity)['state']=='QUEUED'
        allocation=resources.reservation(connection,identity)
        assert allocation['input_bytes']==attempts.META_BYTES
        assert allocation['output_bytes']>1024**3  # No former hard 1-GiB ceiling.
    assert supervisor.run_once(web.engine,web.config).state=='READY'
    status=web.viewer.get(f'{BASE}/{identity}').json()
    assert status['data_origin']=='POSTGRESQL_SNAPSHOT' and status['data_version'] is None
    assert status['download_url']==f'{BASE}/{identity}/download'
    head=web.viewer.head(status['download_url'])
    assert head.status_code==200 and head.content==b''
    downloaded=web.viewer.get(status['download_url'])
    assert downloaded.status_code==200 and downloaded.content==expected
    assert downloaded.headers['content-disposition']==f'attachment; filename="{filename}"'
    assert int(downloaded.headers['content-length'])==len(expected)
    for verb in ('get','delete'):
        assert getattr(client_for('ADMIN'),verb)(f'{BASE}/{identity}').status_code==404
    assert client_for('OPERATOR').get(status['download_url']).status_code==404
    assert web.viewer.delete(f'{BASE}/{identity}').status_code==202
    for _ in range(30):
        with web.engine.begin() as connection:
            connection.execute(update(resources.reservations).where(resources.reservations.c.job_id==identity)
                .values(next_at=jobs.now()-timedelta(seconds=1)))
        if supervisor.run_once(web.engine,web.config).state=='RELEASED':break
    else:pytest.fail('Public removal did not retire the native output')
    assert counts(web)==(1,0)
    assert web.store.job_absent(identity,web.config.storage_identity)


def test_native_admission_and_enrollment_roll_back_atomically_and_keep_auth_csrf(web,monkeypatch):
    assert TestClient(main.app).post(BASE,json={}).status_code==401
    assert web.viewer.post(BASE,json={},headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    for bad in ({'kind':'tasks','scope_id':1},{'kind':'source-inventory','scope_id':0},
            {'kind':'wave-manifest','scope_id':999}):
        assert web.viewer.post(BASE,json={**bad,'request_key':uuid4().hex}).status_code in (404,422)
    assert counts(web)==(0,0)
    def failed(*_args):raise jobs.Unavailable('EXPORT_TEST_ENROLLMENT_FAILURE')
    monkeypatch.setattr(attempts,'enroll',failed)
    assert create(web).status_code==409
    assert counts(web)==(0,0)


@pytest.mark.parametrize('failure',['heartbeat','revision','schema','opt-out'])
def test_missing_producer_never_admits_or_falls_back_to_inventory(web,monkeypatch,failure):
    heartbeat=web.root/'console-detailed-export.json'
    if failure=='heartbeat':heartbeat.unlink()
    elif failure=='revision':monkeypatch.setattr(main,'RAIJIN_BUILD_REVISION','c'*40)
    elif failure=='schema':monkeypatch.setattr(attempts,'deployment_ready',lambda _c:False)
    else:monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED','0')
    result=create(web)
    assert result.status_code in (409,503) and counts(web)==(0,0)
    cap=web.viewer.get(BASE+'/capabilities').json()
    assert not cap['accepting'] and not cap['kinds']
    for kind,scope,path,_filename in CASES:
        assert web.viewer.get(path,follow_redirects=False).status_code==303


def test_committed_retry_and_ready_download_survive_admission_disable_without_reenrollment(web,monkeypatch):
    key=uuid4().hex
    first=create(web,key=key).json()
    assert supervisor.run_once(web.engine,web.config).state=='READY'
    with web.engine.begin() as connection:connection.execute(update(resources.control).values(enabled=False))
    (web.root/'console-detailed-export.json').unlink()
    monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED','0')
    assert create(web,key=key).json()['job_id']==first['job_id']
    assert counts(web)==(1,1)
    assert create(web,kind='tasks',scope=0,key=key).status_code==409
    status=web.viewer.get(BASE+'/'+first['job_id']).json()
    assert web.viewer.get(status['download_url']).content==legacy(web.data,'source-inventory',1)


@pytest.mark.parametrize('kind,scope,path,filename',CASES)
def test_default_off_keeps_original_download_and_internal_reference_bytes(web,monkeypatch,kind,scope,path,filename):
    monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED','0')
    monkeypatch.setattr(runtime,'configured',lambda:None)
    expected=legacy(web.data,kind,scope)
    response=web.viewer.get(path,follow_redirects=False)
    assert response.status_code==200 and response.content==expected
    assert response.headers['content-disposition']==f'attachment; filename="{filename}"'
    assert counts(web)==(0,0)


def test_opted_in_without_storage_keeps_all_old_urls_as_navigation_not_generation(web,monkeypatch):
    monkeypatch.setattr(runtime,'configured',lambda:None)
    cap=web.viewer.get(BASE+'/capabilities').json()
    assert not cap['configured'] and cap['async_required'] is True
    for kind,scope,path,_filename in CASES:
        response=web.viewer.get(path+'?console_projection_validation=true',follow_redirects=False)
        assert response.status_code==303 and response.headers['location']==f'/?export={kind}&scope_id={scope}'
    summary=web.viewer.get('/api/sources/1/report.csv',follow_redirects=False)
    assert summary.status_code==303 and summary.headers['location']=='/?export=source-report&scope_id=1'
    assert counts(web)==(0,0)


@pytest.mark.parametrize('damage',['missing','future'])
def test_actual_native_schema_damage_refuses_admission_but_does_not_revive_csv_gets(web,damage):
    with web.engine.begin() as connection:
        original=dict(connection.execute(select(rm.control)).mappings().one())
        connection.execute(update(rm.control).values(state='SHADOW',capture_enabled=True,baseline_complete=True))
        if damage=='missing':attempts.metadata.drop_all(connection)
        else:connection.execute(update(attempts.control).values(protocol=999))
    try:
        assert create(web).status_code in (409,503)
        # A summary must not be admitted into a Root whose native partition
        # is unknown, even though the Root declares SHADOW/complete.
        assert create(web,kind='source-report',scope=1).status_code in (409,503)
        cap=web.viewer.get(BASE+'/capabilities').json()
        assert not cap['accepting'] and cap['native_error']=='EXPORT_NATIVE_SCHEMA_UNAVAILABLE'
        for _kind,_scope,path,_filename in CASES:
            assert web.viewer.get(path,follow_redirects=False).status_code==303
        assert counts(web)==(0,0)
    finally:
        # Fixture-owned, previously empty journals only. Application code must
        # NOT make this repair; migration tests assert its refusal separately.
        with web.engine.begin() as connection:
            if damage=='missing':attempts.install(connection)
            else:connection.execute(update(attempts.control).values(protocol=1))
            connection.execute(update(rm.control).values(**{key:original[key] for key in ('state','capture_enabled','baseline_complete')}))


def test_parent_reader_promotion_also_fences_sync_inventory_if_service_configuration_is_lost(web,monkeypatch):
    monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED','0')
    monkeypatch.setattr(runtime,'configured',lambda:None)
    with web.engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),route='source-summary',
            scope_id=1,enabled=True,verified_version=1,verified_at=main.utcnow()))
    try:
        response=web.viewer.get('/api/sources/1/inventory.csv',follow_redirects=False)
        assert response.status_code==303 and counts(web)==(0,0)
    finally:
        with web.engine.begin() as connection:
            connection.execute(rm.routes.delete().where(rm.routes.c.tenant_id==rm.route_owner(current),
                rm.routes.c.route=='source-summary',rm.routes.c.scope_id==1))


def test_two_concurrent_retries_reserve_and_enroll_exactly_one_job(web):
    key=uuid4().hex
    with ThreadPoolExecutor(max_workers=2) as pool:
        responses=list(pool.map(lambda _index:create(web,key=key),range(2)))
    assert [response.status_code for response in responses]==[202,202]
    assert responses[0].json()['job_id']==responses[1].json()['job_id']
    assert counts(web)==(1,1)
    with web.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(attempts.attempts))==1


def test_cancel_before_execution_never_opens_snapshot_and_retires_reservation(web,monkeypatch):
    identity=create(web).json()['job_id']
    def forbidden(*_args,**_kwargs):pytest.fail('Cancelled job opened a snapshot')
    monkeypatch.setattr(supervisor.worker,'execute',forbidden)
    assert web.viewer.post(BASE+'/'+identity+'/cancel',json={}).json()['cancelled']
    for _ in range(30):
        with web.engine.begin() as connection:
            connection.execute(update(resources.reservations).values(next_at=jobs.now()-timedelta(seconds=1)))
        if supervisor.run_once(web.engine,web.config).state=='RELEASED':break
    else:pytest.fail('Cancelled job did not return its reservation')
    assert counts(web)==(1,0)


def test_maintenance_holds_new_requests_but_not_metadata_or_the_ready_file(web):
    identity=create(web).json()['job_id']
    assert supervisor.run_once(web.engine,web.config).state=='READY'
    maintenance.enter(web.engine,actor='test',reason='Native CSV public maintenance boundary')
    assert create(web).status_code==423
    assert web.viewer.get(BASE).status_code==200
    status=web.viewer.get(BASE+'/'+identity).json()
    assert web.viewer.get(status['download_url']).content==legacy(web.data,'source-inventory',1)


@pytest.mark.parametrize('kind,scope,path,filename',CASES)
def test_http_to_actual_independent_cli_to_download_with_provisioned_key_and_store(web,monkeypatch,kind,scope,path,filename):
    root,key=web.root/'real-cli-output',web.root/'real-cli-key.json'
    setup.initialize(root,key)
    config=runtime.read_config(root,key)
    monkeypatch.setattr(runtime,'configured',lambda:config)
    with web.engine.begin() as connection:
        current=resources.state(connection)
        resources.configure(connection,tenant=current['tenant_id'],binding=config.binding,enabled=True,policy=current['policy'])
        schema=connection.scalar(text('SELECT current_schema()'))
    identity=create(web,kind,scope).json()['job_id']
    password=web.root/'test-db-password';password.write_text(web.engine.url.password);password.chmod(0o600)
    url=web.engine.url.update_query_dict({'options':'-c search_path='+schema})
    environment=dict(os.environ,DATABASE_URL=url.render_as_string(hide_password=True),POSTGRES_PASSWORD_FILE=str(password),
        RAIJIN_CONSOLE_EXPORT_NATIVE_ENABLED='1',RAIJIN_CONSOLE_EXPORT_STORE=str(root),RAIJIN_CONSOLE_EXPORT_KEY_FILE=str(key),
        AWS_EC2_METADATA_DISABLED='true')
    # Actual CLI/import/engine/file configuration in another OS process. Both
    # SDK entry points are forbidden BEFORE loading the application, not mocks
    # of the exporter, PostgreSQL, configuration or snapshot implementation.
    script='''import sys,runpy
import botocore.client,oci.base_client
def forbidden(*args,**kwargs):raise AssertionError('Cloud API attempted by native CSV CLI')
botocore.client.BaseClient._make_api_call=forbidden
oci.base_client.BaseClient.call_api=forbidden
sys.argv=['native-csv','--once']
runpy.run_module('app.console_export_pg_supervisor',run_name='__main__')
'''
    result=subprocess.run([sys.executable,'-c',script],env=environment,text=True,capture_output=True,timeout=45)
    assert result.returncode==0,result.stderr
    assert '"state": "READY"' in result.stdout and identity in result.stdout
    status=web.viewer.get(BASE+'/'+identity).json()
    response=web.viewer.get(status['download_url'])
    assert response.status_code==200 and response.content==legacy(web.data,kind,scope)
    assert response.headers['content-disposition']==f'attachment; filename="{filename}"'
    assert config.signing_key not in result.stdout+result.stderr


def test_unauthenticated_landing_preserves_only_valid_csv_intents_without_admission(web):
    client=TestClient(main.app)
    for kind in (*attempts.point.KINDS,'source-report'):
        scope='0' if kind in ('tasks','events') else '9223372036854775807'
        query=f'?export={kind}&scope_id={scope}'
        response=client.get('/'+query,follow_redirects=False)
        assert response.status_code==303 and response.headers['location']=='/login'+query
        assert response.headers['cache-control']=='no-store'
    for query in ('?next=//evil.test','?export=tasks&scope_id=1',
            '?export=events&scope_id=0&scope_id=0','?export=events&scope_id=0&next=//evil.test'):
        response=client.get('/'+query,follow_redirects=False)
        assert response.status_code==303 and response.headers['location']=='/login'
    assert counts(web)==(0,0)
