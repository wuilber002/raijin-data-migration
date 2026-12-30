"""Combined exports: SQLite/PostgreSQL, bounded storage, no inventory scans."""
import csv
import io
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select,text,event,func
from sqlalchemy.exc import IntegrityError
from app import main,maintenance,executive_report_store as store,executive_report_worker as worker
from app import executive_exports as exports,console_read_models as producer,executive_export_policy as policy
from app import executive_automation as publisher
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION,ProductionMigrationError
from test_executive_automation import automated,CIPHER,URL,Remote
from test_executive_exports import service
from test_executive_summary_csv import point
from test_restored_transfer_priority import session


@pytest.fixture
def reports(automated,monkeypatch):
    monkeypatch.setattr(publisher,'UPLOAD_LOCK',uuid4().int % (2**63))
    def published(_c,_scope,identity,**_kw):
        value=point();value.update(project_id=identity,project_name='Projeto '+str(identity));return value
    monkeypatch.setattr(producer,'published_payload',published)
    with automated.begin() as c:store.install(c)
    return automated


def create(engine,**values):
    defaults=dict(name='Equipe clínica',export_filename='Relatório Geral.csv',project_ids=[8,7],cron='0 * * * *',
        timezone='America/Sao_Paulo',prefix='raijin',enabled=False,actor=1,cipher=CIPHER)
    with exports.transaction(engine) as c:return store.save(c,**(defaults|values))


def cfg(engine,row):
    with engine.connect() as c:return store.current(c,row['id'])


def queue(engine,row,key=None):
    with exports.transaction(engine) as c:return store.enqueue(c,row['id'],row['revision'],key or uuid4().hex)


def job(engine,identity):
    with engine.connect() as c:return dict(c.execute(select(store.jobs).where(store.jobs.c.id==identity)).mappings().one())


def finish(engine):
    for _ in range(4):worker.advance(engine)


def due(engine,identity):
    with engine.begin() as c:c.execute(store.jobs.update().where(store.jobs.c.id==identity).values(available_at=exports.now()))


def test_two_projects_one_header_file_and_cached_reuse_without_inventory(reports):
    row=create(reports);assert row['filename']=='relatorio-geral.csv' and row['project_ids']==[7,8]
    assert row['schedule_description']=='Executar a cada 1 hora'
    queued=queue(reports,row);assert queue(reports,row,queued['request_key'])['id']==queued['id']
    def guard(_c,_cursor,sql,*_a):
        sql=' '.join(sql.lower().split())
        assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql for name in ('objects','sources','waves','transfer_queue_items','console_read_contributions'))
    event.listen(reports,'before_cursor_execute',guard)
    try:finish(reports)
    finally:event.remove(reports,'before_cursor_execute',guard)
    assert job(reports,queued['id'])['state']=='SUCCEEDED'
    with reports.connect() as c:
        body=c.scalar(select(store.configs.c.file_body).where(store.configs.c.id==row['id']))
        assert c.scalar(select(func.count()).select_from(store.parts))==0
    records=list(csv.reader(io.StringIO(body.decode('utf-8-sig'))))
    assert len(records)==3 and tuple(records[0])==worker.HEADERS and len(records[0])==16
    assert records[1][:2]==['7','Projeto 7'] and records[2][:2]==['8','Projeto 8']
    assert body.count(b'\xef\xbb\xbf')==1 and cfg(reports,row)['file_rows']==2
    old=cfg(reports,row);cached=queue(reports,row)
    assert cached['state']=='READY' and cached['sequence']>queued['sequence']
    worker.publish(reports)
    assert job(reports,cached['id'])['state']=='SUCCEEDED' and cfg(reports,row)['file_generated_at']==old['file_generated_at']


def test_independent_configs_edit_invalidation_par_removal_and_revision_fence(reports):
    a=create(reports,par_url=URL,enabled=True);b=create(reports,name='Outro',export_filename='outro.csv',project_ids=[7])
    assert a['enabled'] and a['par_configured'] and b['project_ids']==[7]
    assert 'par_encrypted' not in a and 'TEST_ONLY' not in str(a)
    pending=queue(reports,a)
    with exports.transaction(reports) as c:store.set_enabled(c,a['id'],a['revision'],False)
    assert job(reports,pending['id'])['state']=='SUPERSEDED' and cfg(reports,b)['revision']==1
    with exports.transaction(reports) as c,pytest.raises(store.Unavailable,match='REPORT_REQUEST_STALE'):
        store.enqueue(c,a['id'],2,pending['request_key'])
    with exports.transaction(reports) as c,pytest.raises(store.Unavailable,match='REPORT_CONFIG_CHANGED'):store.delete(c,a['id'],1)
    with exports.transaction(reports) as c:store.remove_par(c,a['id'],2)
    assert cfg(reports,a)['par_encrypted'] is None and not cfg(reports,a)['enabled']


@pytest.mark.parametrize('change,code',[
    ({'enabled':True},'PAR_NOT_CONFIGURED'),({'project_ids':[]},'REPORT_PROJECTS_INVALID'),
    ({'project_ids':[7,7]},'REPORT_PROJECTS_INVALID'),({'project_ids':[9]},'REPORT_PROJECT_NOT_FOUND'),
    ({'export_filename':'../bad.csv'},'REPORT_FILENAME_INVALID'),({'name':'bad\nname'},'REPORT_NAME_INVALID')])
def test_invalid_configuration_is_atomic(reports,change,code):
    with pytest.raises(store.Unavailable,match=code):create(reports,**change)
    with reports.connect() as c:assert c.scalar(select(func.count()).select_from(store.configs))==0


def test_conditional_overwrite_same_file_and_no_open_write_transaction_during_http(reports):
    row=create(reports,par_url=URL);queued=queue(reports,row);finish(reports);remote=Remote()
    def send(method,*args,**kw):
        with exports.transaction(reports) as c,pytest.raises(store.Unavailable,match='REPORT_UPLOAD_IN_PROGRESS'):store.delete(c,row['id'],row['revision'])
        return remote(method,*args,**kw)
    assert worker.publish(reports,request=send,cipher=CIPHER) and job(reports,queued['id'])['state']=='SUCCEEDED'
    cached=queue(reports,row);assert worker.publish(reports,request=remote,cipher=CIPHER)
    assert job(reports,cached['id'])['state']=='SUCCEEDED' and len(remote.objects)==1
    assert [call[0] for call in remote.calls]==['HEAD','PUT','HEAD','PUT'] and remote.calls[-1][2].get('If-Match')


def test_three_attempts_then_head_only_and_exponential_backoff(reports):
    row=create(reports,par_url=URL);queued=queue(reports,row);finish(reports);calls=[]
    def fail(method,*_a,**_kw):calls.append(method);return {'status':404 if method=='HEAD' else 503}
    for attempt in range(3):
        due(reports,queued['id']);assert worker.publish(reports,request=fail,cipher=CIPHER)
        current=job(reports,queued['id']);assert current['attempts']==attempt+1 and current['state']=='READY'
        assert exports.utc(current['available_at'])>exports.now()
    due(reports,queued['id']);assert worker.publish(reports,request=fail,cipher=CIPHER)
    assert job(reports,queued['id'])['state']=='FAILED' and calls.count('PUT')==3 and calls.count('HEAD')==4


def test_pending_project_does_not_starve_other_configurations(reports,monkeypatch):
    a=create(reports);pending=queue(reports,a);b=create(reports,name='Segundo',export_filename='segundo.csv',project_ids=[8]);other=queue(reports,b)
    original=producer.published_payload
    def unavailable(c,s,i,**kw):
        if i==7:raise producer.ProjectionUnavailable('unavailable')
        return original(c,s,i,**kw)
    monkeypatch.setattr(producer,'published_payload',unavailable)
    for _ in range(5):worker.advance(reports)
    assert job(reports,pending['id'])['state']=='BUILDING' and job(reports,pending['id'])['error_code']=='REPORT_SUMMARY_PENDING'
    assert job(reports,other['id'])['state']=='SUCCEEDED' and cfg(reports,a)['file_sha256'] is None


def test_scheduler_disabled_idle_and_missed_slots_coalesce(reports):
    create(reports);assert not worker.advance(reports)
    row=create(reports,name='Agenda',export_filename='agenda.csv',par_url=URL,enabled=True)
    with reports.begin() as c:c.execute(store.configs.update().where(store.configs.c.id==row['id']).values(next_due_at=exports.now()-timedelta(days=2)))
    assert worker.advance(reports) and cfg(reports,row)['current_job_id']
    with reports.connect() as c:assert c.scalar(select(func.count()).select_from(store.jobs))==1
    assert exports.utc(cfg(reports,row)['next_due_at'])>exports.now()


def test_ten_minute_cache_expiry_and_failed_build_preserves_previous_file(reports,monkeypatch):
    with exports.transaction(reports) as c:policy.configure(c,minimum_age_minutes=10,automatic_summaries=True,actor=1)
    row=create(reports);queue(reports,row);finish(reports);original=cfg(reports,row)
    at=exports.now()+timedelta(minutes=11);monkeypatch.setattr(exports,'now',lambda:at)
    queued=queue(reports,row);assert queued['state']=='BUILDING';monkeypatch.setattr(worker,'MAX_ROWS',0)
    assert worker.advance(reports) and job(reports,queued['id'])['state']=='FAILED'
    assert cfg(reports,row)['file_sha256']==original['file_sha256'] and cfg(reports,row)['file_sequence']==original['file_sequence']


def test_maintenance_between_head_and_put_prevents_write_without_spending_attempt(reports):
    row=create(reports,par_url=URL);queued=queue(reports,row);finish(reports);calls=[]
    def send(method,*_a,**_kw):calls.append(method);maintenance.enter(reports,actor='test',reason='during HEAD');return {'status':404}
    assert worker.publish(reports,request=send,cipher=CIPHER)
    assert calls==['HEAD'] and job(reports,queued['id'])['state']=='READY' and job(reports,queued['id'])['attempts']==0


def test_orphan_requires_operation_absence_before_head_reconciliation(reports):
    row=create(reports,par_url=URL);queued=queue(reports,row);finish(reports);token=maintenance.admit(reports,publisher.UPLOAD_COMPONENT)
    with publisher.publication_lock(reports):worker._claim(reports,token)
    remote=Remote();assert not worker.publish(reports,request=remote,cipher=CIPHER)
    assert job(reports,queued['id'])['state']=='UPLOADING' and remote.calls==[]
    maintenance.finish(reports,token,publisher.UPLOAD_COMPONENT)
    assert worker.publish(reports,request=remote,cipher=CIPHER)
    assert [call[0] for call in remote.calls]==['HEAD','PUT'] and job(reports,queued['id'])['state']=='SUCCEEDED'


def test_same_destination_cannot_be_reserved_using_different_par_tokens(reports):
    create(reports,par_url=URL)
    with pytest.raises(IntegrityError):create(reports,name='Segundo',par_url=URL.replace('TEST_ONLY','NEW_TOKEN'))


def test_disabling_and_removing_par_keep_last_complete_local_csv(reports):
    row=create(reports,par_url=URL);queue(reports,row);finish(reports)
    remote=Remote();assert worker.publish(reports,request=remote,cipher=CIPHER)
    original=cfg(reports,row)
    with exports.transaction(reports) as c:paused=store.set_enabled(c,row['id'],1,False)
    assert paused['file_available']
    with exports.transaction(reports) as c:removed=store.remove_par(c,row['id'],2)
    assert removed['file_available'] and not removed['par_configured'] and cfg(reports,row)['file_sha256']==original['file_sha256']


def test_bad_par_cipher_fails_clearly_without_network_and_keeps_local_file(reports):
    from app import executive_par as par
    row=create(reports,par_url=URL);queued=queue(reports,row);finish(reports);remote=Remote()
    assert worker.publish(reports,request=remote,cipher=par.Cipher('wrong-key'))
    assert job(reports,queued['id'])['state']=='FAILED' and job(reports,queued['id'])['error_code']=='PAR_SECRET_UNAVAILABLE'
    assert remote.calls==[] and cfg(reports,row)['file_sha256']


def test_revision123_empty_additive_idempotent_and_strict(service):
    migrate(service,main.Base.metadata)
    with service.begin() as c:store.metadata.drop_all(c);c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=123'))
    assert migrate(service,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION and migrate(service,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with service.begin() as c:
        assert c.scalar(select(func.count()).select_from(store.configs))==0
        store.parts.drop(c)
    with pytest.raises(ProductionMigrationError):migrate(service,main.Base.metadata)
