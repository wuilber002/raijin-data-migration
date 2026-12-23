"""Real auth/RBAC/CSRF, persistent manual lifecycle and download, no cloud."""
from datetime import timedelta
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import event, func, select
from sqlalchemy.orm import sessionmaker

from app import main, maintenance, executive_exports as exports, console_read_models as producer
from app import executive_export_policy as policy
from app.web_auth import load_web_auth_settings
from test_maintenance_http import client_for, http_runtime
from test_executive_summary_csv import point
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture(params=['sqlite','postgresql'])
def service(request, monkeypatch):
    if request.param=='sqlite':
        engine,_=request.getfixturevalue('http_runtime')
    else:
        engine=request.getfixturevalue('pricing_postgres')
        main.Base.metadata.create_all(engine)
        factory=sessionmaker(bind=engine,expire_on_commit=False)
        monkeypatch.setattr(main,'SessionLocal',factory)
        monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE':'local',
            'RAIJIN_WEB_BIND_HOST':'127.0.0.1','RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
        with factory.begin() as session:
            session.add(main.RuntimeSettings(id=1))
            for role in ('ADMIN','OPERATOR','VIEWER'):
                user=main.ConsoleUser(username=role.lower(),role=role,password_hash='unused',must_change_password=False)
                session.add(user);session.flush()
                session.add(main.ConsoleSession(user_id=user.id,token_hash=main.hash_opaque_token(role),
                    csrf_hash=main.hash_opaque_token('csrf'),idle_expires_at=main.utcnow()+timedelta(hours=1),expires_at=main.utcnow()+timedelta(hours=1)))
    with engine.begin() as c:
        exports.install(c)
        policy.install(c)
        maintenance.locked_control(c)
    with main.SessionLocal.begin() as session:session.add(main.MigrationProject(id=7,name='Executive HTTP'))
    monkeypatch.setattr(producer,'route_enabled',lambda *_a,**_kw:True)
    monkeypatch.setattr(producer,'published_payload',lambda *_a,**_kw:point())
    return engine,client_for('VIEWER')


def test_viewer_manual_export_needs_auth_and_csrf_but_no_automation_or_par(service):
    engine,client=service;path='/api/migration-projects/7/executive-exports';body={'request_key':uuid4().hex}
    assert TestClient(main.app).post(path,json=body).status_code==401
    assert client.post(path,json=body,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    assert client.post(path,json={**body,'par':'never accepted'}).status_code==422
    result=client.post(path,json=body);assert result.status_code==202,result.text
    assert 'no-store' in result.headers['cache-control']
    row=result.json();job=row['id']
    assert row['state']=='QUEUED' and row['download_url'] is None
    assert client.post(path,json=body).json()['id']==job
    assert client.get(f'/api/executive-exports/{job}/download').status_code==409
    assert exports.advance(engine)
    status=client.get(f'/api/executive-exports/{job}');assert status.status_code==200,status.text
    assert 'no-store' in status.headers['cache-control']
    row=status.json();assert row['state']=='READY' and row['data_version']=='42'
    assert client_for('ADMIN').get(f'/api/executive-exports/{job}').status_code==404,'No cross-owner artifact access'
    download=client.get(row['download_url']);assert download.status_code==200,download.text
    assert download.content==exports.csv.render(point()).body
    assert 'attachment;' in download.headers['content-disposition']
    assert 'no-store' in download.headers['cache-control']
    head=client.head(row['download_url']);assert head.status_code==200 and not head.content
    assert int(head.headers['content-length'])==len(download.content)
    assert len(client.get(path).json()['items'])==1
    assert client.post('/api/migration-projects/999/executive-exports',json={'request_key':uuid4().hex}).status_code==404


def test_readonly_status_and_download_do_not_hydrate_inventory_or_hold_admission(service):
    engine,client=service
    row=client.post('/api/migration-projects/7/executive-exports',json={'request_key':uuid4().hex}).json()
    exports.advance(engine);statements=[]
    def guard(_c,_cursor,sql,*_args):
        sql=' '.join(sql.lower().split());statements.append(sql)
        assert 'from objects' not in sql and 'from sources' not in sql
        assert not sql.startswith(('insert into maintenance_operations','insert into executive_','update executive_'))
    event.listen(engine,'before_cursor_execute',guard)
    try:
        path=f"/api/executive-exports/{row['id']}"
        assert client.get(path).status_code==200
        assert client.get(path+'/download').status_code==200
    finally:event.remove(engine,'before_cursor_execute',guard)
    assert statements


def test_maintenance_blocks_admission_and_worker_but_keeps_ready_download(service,monkeypatch):
    engine,client=service;path='/api/migration-projects/7/executive-exports'
    ready=client.post(path,json={'request_key':uuid4().hex}).json();exports.advance(engine)
    at=exports.now()+timedelta(hours=3)
    monkeypatch.setattr(exports,'now',lambda:at)
    pending=client.post(path,json={'request_key':uuid4().hex}).json()
    maintenance.enter(engine,actor='test',reason='update')
    assert client.post(path,json={'request_key':uuid4().hex}).status_code==423
    assert not exports.advance(engine)
    assert client.get(f"/api/executive-exports/{pending['id']}").json()['state']=='QUEUED'
    assert client.get(f"/api/executive-exports/{ready['id']}/download").status_code==200


def test_legacy_csv_get_only_redirects_without_calculation_or_job(service,monkeypatch):
    engine,client=service
    monkeypatch.setattr(main,'migration_project_executive_summary',lambda *_a,**_kw:pytest.fail('Legacy GET aggregated'))
    response=client.get('/api/migration-projects/7/executive-summary.csv',follow_redirects=False)
    assert response.status_code==303 and response.headers['location']=='/?executive_csv_project=7'
    with engine.connect() as c:assert c.scalar(select(func.count()).select_from(exports.jobs))==0


@pytest.mark.parametrize('role', ['OPERATOR', 'ADMIN'])
def test_lifetime_configuration_requires_operator_or_admin_and_csrf(service, role):
    engine, viewer = service
    path = '/api/executive-export-settings'
    initial = viewer.get(path)
    assert initial.status_code == 200 and initial.json()['minimum_age_minutes'] == 10
    assert 'no-store' in initial.headers['cache-control']
    change = {'minimum_age_minutes': 30, 'automatic_summaries': True}
    assert viewer.post(path, json=change).status_code == 403
    editor = client_for(role)
    assert editor.post(path, json=change, headers={'x-raijin-csrf-token': 'wrong'}).status_code == 403
    assert editor.post(path, json={**change, 'minimum_age_minutes': 0}).status_code == 422
    assert editor.post(path, json={**change, 'minimum_age_minutes': True}).status_code == 422
    assert editor.post(path, json={**change, 'force': True}).status_code == 422
    assert editor.post(path, json=change).json()['minimum_age_minutes'] == 30
    assert viewer.get(path).json()['minimum_age_minutes'] == 30
    maintenance.enter(engine, actor='test', reason='update')
    assert editor.post(path, json=change).status_code == 423
    assert viewer.get(path).status_code == 200
