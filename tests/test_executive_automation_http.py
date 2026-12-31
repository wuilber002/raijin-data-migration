"""Real ADMIN/CSRF, secret redaction and bounded metadata APIs, no cloud."""
from uuid import uuid4
import pytest
from sqlalchemy import select, func, event
from app import main, maintenance, executive_automation_store as store, executive_par as par
from test_executive_export_http import service
from test_maintenance_http import http_runtime, client_for
from test_cost_pricing_reads_postgres import pricing_postgres

BASE='/api/admin/executive-automation'
URL='https://objectstorage.sa-saopaulo-1.oraclecloud.com/p/SECRET_TEST_ONLY/n/test/b/reports/o/'


@pytest.fixture
def automated_http(service,monkeypatch):
    engine,viewer=service
    with engine.begin() as c:store.install(c)
    monkeypatch.setattr(par,'request',lambda *_a,**_k:pytest.fail('HTTP command contacted OCI'))
    return engine,client_for('ADMIN'),viewer


def test_admin_csrf_no_secret_roundtrip_no_get_side_effect_and_explicit_test_write(automated_http):
    engine,admin,viewer=automated_http
    assert viewer.get(BASE).status_code==403
    assert viewer.post(BASE+'/run',json={'revision':1,'request_key':uuid4().hex}).status_code==403
    assert admin.get(BASE).json()['config']['enabled'] is False
    assert admin.post(BASE+'/par',json={'revision':1,'par_url':URL},
        headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    saved=admin.post(BASE+'/par',json={'revision':1,'par_url':URL})
    assert saved.status_code==200 and saved.json()['par_configured']
    assert 'SECRET_TEST_ONLY' not in saved.text
    with engine.connect() as c:
        encrypted=c.scalar(select(store.config.c.par_encrypted))
        assert encrypted and URL not in encrypted
    assert admin.post(BASE+'/par',json={'revision':2,'par_url':URL}).status_code==409
    for value in (False,1,'true'):
        failed=admin.post(BASE+'/test',json={'revision':2,'request_key':uuid4().hex,'confirm_write':value})
        assert failed.status_code==422
    key=uuid4().hex
    first=admin.post(BASE+'/test',json={'revision':2,'request_key':key,'confirm_write':True})
    again=admin.post(BASE+'/test',json={'revision':2,'request_key':key,'confirm_write':True})
    assert first.status_code==again.status_code==202 and first.json()==again.json()
    for _ in range(2):
        state=admin.get(BASE)
        assert state.status_code==200 and state.json()['items'][0]['state']=='PENDING'
        assert 'SECRET_TEST_ONLY' not in state.text and encrypted not in state.text
    with engine.connect() as c:
        assert c.scalar(select(func.count()).select_from(store.work))==1
        events=list(c.execute(select(main.ConsoleAuthAuditEvent.detail_json).where(
            main.ConsoleAuthAuditEvent.event_type.like('EXECUTIVE_AUTOMATION_%'))).scalars())
        assert events and URL not in str(events) and encrypted not in str(events)


def test_deleted_project_and_access_test_are_identified_without_matching_names(automated_http):
    engine,admin,_=automated_http
    with engine.begin() as c:
        projects=main.MigrationProject.__table__
        c.execute(projects.update().where(projects.c.id==7).values(name='Projeto removido'))
        for project in (0,7,8):
            store.queue_project(c,project,f'Project {project}')
    rows=admin.get(BASE).json()['items']
    assert [row['project_removed'] for row in rows]==[False,False,True]
    assert rows[1]['project_name']==rows[2]['project_name']=='Projeto removido'


def test_settings_revision_and_local_removal_keep_cron_but_block_schedule(automated_http):
    engine,admin,_=automated_http
    body={'revision':1,'enabled':True,'cron':'*/15 * * * *','timezone':'America/Sao_Paulo',
        'prefix':'client/reports','include_archived':True}
    assert admin.post(BASE+'/settings',json=body).json()['code']=='PAR_NOT_CONFIGURED'
    admin.post(BASE+'/par',json={'revision':1,'par_url':URL})
    assert admin.post(BASE+'/settings',json={**body,'revision':2}).status_code==200
    assert admin.post(BASE+'/settings',json={**body,'revision':2}).status_code==409
    missing=admin.post(BASE+'/par/remove',json={'revision':3,'confirm':False})
    assert missing.status_code==422
    removed=admin.post(BASE+'/par/remove',json={'revision':3,'confirm':True})
    assert removed.status_code==200
    value=removed.json()
    assert value['enabled'] and not value['effective_enabled'] and value['blocked_reason']=='PAR_NOT_CONFIGURED'
    assert value['cron']==body['cron'] and value['prefix']==body['prefix']
    assert admin.post(BASE+'/run',json={'revision':4,'request_key':uuid4().hex}).status_code==409
    maintenance.enter(engine,actor='test',reason='update')
    assert admin.post(BASE+'/par',json={'revision':4,'par_url':URL}).status_code==423
    assert admin.get(BASE).status_code==200


def test_validation_does_not_echo_secrets_and_status_never_loads_csv_or_inventory(automated_http):
    engine,admin,_=automated_http
    for body in ({'revision':'wrong','par_url':URL},{'revision':1,'par_url':URL,'unexpected':URL}):
        response=admin.post(BASE+'/par',json=body)
        assert response.status_code==422 and 'SECRET_TEST_ONLY' not in response.text
    assert admin.post(BASE+'/par',json={'revision':1,'par_url':'x'*9000}).status_code==413
    statements=[]
    def guard(_c,_cursor,sql,*_a):
        value=sql.lower();statements.append(value)
        assert not any('from '+table+' ' in value or 'join '+table+' ' in value for table in
            ('objects','sources','waves','executive_export_artifacts'))
    event.listen(engine,'before_cursor_execute',guard)
    try:assert admin.get(BASE).status_code==200
    finally:event.remove(engine,'before_cursor_execute',guard)
    assert not any('par_url' in sql for sql in statements)


def test_run_request_is_idempotent_and_does_not_enable_cron(automated_http):
    engine,admin,_=automated_http
    admin.post(BASE+'/par',json={'revision':1,'par_url':URL})
    body={'revision':2,'request_key':uuid4().hex}
    first=admin.post(BASE+'/run',json=body)
    assert first.status_code==202 and admin.post(BASE+'/run',json=body).json()==first.json()
    assert not admin.get(BASE).json()['config']['enabled']
    with engine.connect() as c:assert c.scalar(select(func.count()).select_from(store.cycles))==1


def test_schedule_preview_validates_before_save_without_writes_or_cloud(automated_http):
    engine,admin,viewer=automated_http
    with engine.connect() as c:before=store.current(c)
    assert viewer.get(BASE+'/preview',params={'cron':'0 * * * *','timezone':'America/Sao_Paulo'}).status_code==403
    response=admin.get(BASE+'/preview',params={'cron':'*/15 * * * *','timezone':'America/Sao_Paulo'})
    assert response.status_code==200 and len(response.json()['next_occurrences'])==5
    data = dict(discovery=True, timezone='America/Sao_Paulo', cron='0 */6 * * *')
    assert len(admin.get(BASE+'/preview', params=data).json()['next_occurrences']) == 3
    data['cron'] = '0 */4 * * *'
    assert admin.get(BASE+'/preview', params=data).status_code == 422
    response=admin.get(BASE+'/preview',params={'cron':'*/5 * * * *','timezone':'America/Sao_Paulo'})
    assert response.status_code==422 and response.json()['code']=='CRON_MINIMUM_15_MINUTES'
    assert admin.get(BASE+'/preview',params={'cron':'0 * * * *','timezone':'invalid'}).status_code==422
    with engine.connect() as c:
        assert store.current(c)==before
        assert c.execute(select(store.work)).first() is None
        assert c.execute(select(store.cycles)).first() is None
