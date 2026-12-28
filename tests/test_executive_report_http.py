import pytest
from app import main,executive_automation_store as legacy,executive_export_policy as policy
from app import executive_report_worker as worker,console_read_models as producer
from test_maintenance_http import http_runtime,client_for
from test_executive_summary_csv import point

ROOT='/api/admin/executive-report-configurations'


@pytest.fixture
def runtime(http_runtime):
    engine,_=http_runtime
    with engine.begin() as c:
        legacy.install(c);policy.install(c);c.execute(main.MigrationProject.__table__.insert().values(id=7,name='Clínico'))
    return engine


def draft(**kw):return dict(name='Config',export_filename='clinico.csv',project_ids=[7],enabled=False,cron='0 * * * *',timezone='America/Sao_Paulo',prefix='raijin')|kw


def test_managed_report_reads_wait_without_affecting_legacy_or_rbac(runtime,monkeypatch):
    from app import console_read_admission as admission
    seen=[]
    monkeypatch.setattr(admission,'try_admit',lambda _c,family,scope=0:seen.append(family) or False)
    admin=client_for('ADMIN')
    for path in (ROOT,ROOT+'/projects'):
        result=admin.get(path+'?managed_read=true')
        assert result.status_code==202 and result.json()['raijin_async_read']['state']=='WAITING'
    assert seen==['executive-report-configurations','executive-report-catalog']
    assert client_for('VIEWER').get(ROOT+'?managed_read=true').status_code==403
    assert admin.get(ROOT+'/projects').status_code==200


def test_managed_report_reads_accept_sqlite_connection(runtime):
    admin=client_for('ADMIN')
    result=admin.get(ROOT+'?managed_read=true')
    assert result.status_code==200 and result.json()['items']==[]
    result=admin.get(ROOT+'/projects?managed_read=true')
    assert result.status_code==200 and result.json()['items'][0]['name']=='Clínico'


def test_rbac_csrf_crud_and_download(runtime,monkeypatch):
    assert client_for('VIEWER').get(ROOT).status_code==403
    admin=client_for('ADMIN');assert admin.post(ROOT,json=draft(),headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    result=admin.post(ROOT,json=draft());assert result.status_code==201,result.text
    row=result.json();identity=row['id'];assert admin.get(ROOT).json()['items'][0]['id']==identity
    assert row['schedule_description']=='Executar a cada 1 hora'
    assert row['schedule_fields']==dict(hours=list(range(24)),minutes=[0],interval=60,
                                        days=[],weekdays=[],months=[])
    assert admin.get(ROOT).json()['items'][0]['schedule_fields']==row['schedule_fields']
    assert row['created_at'].endswith('+00:00')
    assert admin.get(ROOT+'/projects').json()['items'][0]['name']=='Clínico' and admin.post(ROOT,json=draft()).status_code==409
    assert admin.post(ROOT+'/'+identity+'/enabled',json={'revision':1,'enabled':True}).status_code==409
    assert admin.post(ROOT+'/'+identity,json=draft(revision=2)).status_code==409
    monkeypatch.setattr(producer,'published_payload',lambda *_a,**_kw:point())
    result=admin.post(ROOT+'/'+identity+'/export',json={'revision':1,'request_key':'a'*32});assert result.status_code==202,result.text
    for _ in range(3):worker.advance(runtime)
    file=admin.get(ROOT+'/'+identity+'/download?sequence='+str(result.json()['sequence']))
    assert file.status_code==200 and file.content.startswith(worker.HEADER) and 'attachment' in file.headers['content-disposition']
    assert admin.request('DELETE',ROOT+'/'+identity,json={'revision':1,'confirm':False}).status_code==422
    result=admin.request('DELETE',ROOT+'/'+identity,json={'revision':1,'confirm':True});assert result.status_code==200,result.text
    assert admin.get(ROOT).json()['items']==[]
    daily=admin.post(ROOT,json=draft(cron='0 1 * * *')).json()
    assert daily['cron']=='0 1 * * *' and daily['schedule_description']=='Executar todos os dias à 01:00'


def test_par_validation_never_echoes_secret_and_revoke_disables(runtime):
    admin=client_for('ADMIN');secret='TEST_SECRET_MUST_NOT_LEAK'
    for bad in [draft(par_url=secret),draft(par_url=secret,unexpected=secret),draft(par_url={'value':secret})]:
        result=admin.post(ROOT,json=bad);assert result.status_code in (409,422) and secret not in result.text
    url='https://objectstorage.sa-saopaulo-1.oraclecloud.com/p/'+secret+'/n/test/b/reports/o/'
    result=admin.post(ROOT,json=draft(par_url=url,enabled=True));assert result.status_code==201,result.text
    row=result.json();assert secret not in result.text and secret not in admin.get(ROOT).text
    result=admin.post(ROOT+'/'+row['id']+'/par/remove',json={'revision':1,'confirm':True})
    assert result.status_code==200 and not result.json()['enabled'] and not result.json()['par_configured']
