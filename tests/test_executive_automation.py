"""Durable scheduler/publication proofs against SQLite and local PostgreSQL."""
from datetime import timedelta
from uuid import uuid4
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import select, func, event
from sqlalchemy.orm import Session
from app import main, maintenance, executive_exports as exports
from app import executive_automation as automation, executive_automation_store as store
from app import executive_par as par, console_read_models as producer
from test_executive_exports import service
from test_restored_transfer_priority import session


@pytest.fixture
def automated(service,monkeypatch):
    with service.begin() as c:
        store.install(c)
    with Session(service) as session:
        session.add_all([main.MigrationProject(id=7,name='Projeto Á'),
            main.MigrationProject(id=8,name='Outro',archived_at=exports.now())])
        session.commit()
    monkeypatch.setattr(producer,'state',lambda _c:{'baseline_complete':True,'state':'SHADOW'})
    return service


def cfg(engine):
    with engine.connect() as c:return store.current(c)


CIPHER=par.Cipher('automation-test-only')
URL='https://objectstorage.sa-saopaulo-1.oraclecloud.com/p/TEST_ONLY/n/test/b/reports/o/'


def attach(engine):
    with exports.transaction(engine) as c:
        return store.save_par(c,revision=store.current(c)['revision'],encrypted=CIPHER.encrypt(URL),actor=1)


def item(engine,project=7):
    with engine.connect() as c:return dict(c.execute(select(store.work).where(store.work.c.project_id==project)).mappings().one())


def queue(engine,project=7):
    with exports.transaction(engine) as c:
        return store.queue_project(c,project,'Projeto Á' if project else 'Teste')


def due(engine,project=7):
    with engine.begin() as c:c.execute(store.work.update().where(store.work.c.project_id==project).values(available_at=exports.now()))


def ready(engine):
    queue(engine)
    assert automation.advance(engine)
    with engine.connect() as c:
        cached=c.scalar(select(exports.jobs.c.state).where(exports.jobs.c.id==item(engine)['export_job_id']))=='READY'
    if not cached:
        assert exports.advance(engine)
    due(engine)
    assert automation.advance(engine)
    assert item(engine)['state']=='PENDING'


class Remote:
    def __init__(self):self.objects={};self.calls=[];self.fail=None
    def __call__(self,method,url,*,body=b'',headers=None,timeout=None):
        self.calls.append((method,url,headers,body))
        if self.fail:return {'status':self.fail,'request_id':'request-test'}
        old=self.objects.get(url)
        if method=='HEAD':return dict(old['headers'],status=200) if old else {'status':404}
        assert method=='PUT'
        if old and headers.get('If-Match')!=old['headers']['etag']:return {'status':412}
        if not old and headers.get('If-None-Match')!='*':return {'status':412}
        # OCI's opaque resource ETag is distinct from the Content-MD5 checksum.
        stored={'etag':uuid4().hex,'sequence':headers['opc-meta-raijin-sequence'],
            'sha256':headers['opc-meta-raijin-sha256']}
        self.objects[url]={'body':body,'headers':stored}
        return {'status':200,'etag':stored['etag'],'request_id':'request-test'}


def test_disabled_defaults_no_network_and_without_par_cannot_enable_or_run(automated,monkeypatch):
    engine=automated
    initial=cfg(engine)
    assert not initial['enabled'] and initial['cron']=='0 * * * *' and initial['timezone']=='America/Sao_Paulo'
    assert not automation.advance(engine)
    monkeypatch.setattr(par,'request',lambda *_a,**_k:pytest.fail('Unexpected network'))
    assert not automation.publish(engine)
    with exports.transaction(engine) as c,pytest.raises(store.Unavailable,match='PAR_NOT_CONFIGURED'):
        store.configure(c,revision=1,enabled=True,cron=initial['cron'],timezone=initial['timezone'],
            prefix='raijin',include_archived=True,actor=1)
    with exports.transaction(engine) as c,pytest.raises(store.Unavailable,match='PAR_NOT_CONFIGURED'):
        store.start_cycle(c,owner=1,request_key=uuid4().hex)


def test_generation_uses_existing_csv_and_internal_receipt_is_released(automated):
    engine=automated;attach(engine);ready(engine)
    with engine.connect() as c:
        assert c.scalar(select(func.count()).select_from(exports.artifacts))==1
        assert c.scalar(select(func.count()).select_from(exports.jobs))==0
        assert 'body' not in store.work.c
    remote=Remote()
    assert automation.publish(engine,request=remote,cipher=CIPHER)
    assert item(engine)['state']=='SUCCEEDED'
    assert len(remote.objects)==1
    name=next(iter(remote.objects))
    assert name.endswith('/raijin/report/projeto-a-report.csv')
    assert remote.calls[-1][2]['opc-meta-raijin-data-as-of']
    queue(engine)
    assert automation.advance(engine)
    due(engine);assert automation.advance(engine)  # fresh cache returns a READY receipt
    assert automation.publish(engine,request=remote,cipher=CIPHER)
    assert item(engine)['state']=='SUCCEEDED' and len(remote.objects)==1
    assert remote.calls[-1][2].get('If-Match')


def test_three_attempts_backoff_and_failure_isolated_per_project(automated):
    engine=automated;attach(engine);ready(engine);remote=Remote();remote.fail=403
    for attempt,delay in ((1,60),(2,300),(3,0)):
        at=exports.now();due(engine)
        assert automation.publish(engine,request=remote,cipher=CIPHER)
        row=item(engine)
        assert row['attempts']==attempt and row['http_status']==403 and row['request_id']=='request-test'
        if delay:assert exports.utc(row['available_at'])>=at+timedelta(seconds=delay)
    assert row['state']=='FAILED' and not automation.publish(engine,request=remote,cipher=CIPHER)
    assert all(call[0]=='HEAD' for call in remote.calls)
    with engine.connect() as c:assert c.execute(select(maintenance.operations)).first() is None
    queue(engine);assert item(engine)['attempts']==0  # explicit new cycle can retry after IAM repair


def test_maintenance_between_head_and_put_preserves_checkpoint_and_does_not_send(automated):
    engine=automated;attach(engine);ready(engine);remote=Remote()
    def request(method,*args,**kwargs):
        response=remote(method,*args,**kwargs)
        if method=='HEAD':maintenance.enter(engine,actor='test',reason='update')
        return response
    assert automation.publish(engine,request=request,cipher=CIPHER)
    row=item(engine)
    assert row['state']=='PENDING' and row['attempts']==0
    assert [call[0] for call in remote.calls]==['HEAD']
    assert not automation.publish(engine,request=remote,cipher=CIPHER)


def test_par_removal_during_io_fences_put_and_keeps_cron_unchanged(automated):
    engine=automated;attach(engine);ready(engine);remote=Remote();before=cfg(engine)
    def request(method,*args,**kwargs):
        response=remote(method,*args,**kwargs)
        with exports.transaction(engine) as c:store.save_par(c,revision=before['revision'],encrypted=None,actor=1)
        return response
    assert automation.publish(engine,request=request,cipher=CIPHER)
    assert item(engine)['state']=='SUPERSEDED' and [call[0] for call in remote.calls]==['HEAD']
    after=cfg(engine)
    assert after['cron']==before['cron'] and after['enabled']==before['enabled']


def test_probe_proves_overwrite_not_just_creation(automated):
    engine=automated;attach(engine);queue(engine,0);remote=Remote()
    assert automation.publish(engine,request=remote,cipher=CIPHER)
    assert item(engine,0)['generation_state']=='VERIFY_OVERWRITE' and item(engine,0)['state']=='PENDING'
    due(engine,0)
    assert automation.publish(engine,request=remote,cipher=CIPHER)
    assert item(engine,0)['state']=='SUCCEEDED'
    puts=[call for call in remote.calls if call[0]=='PUT']
    assert len(puts)==2 and puts[0][3]!=puts[1][3] and puts[1][2].get('If-Match')
    assert len(remote.objects)==1 and next(iter(remote.objects)).endswith('/_raijin-access-test.csv')


def test_stable_names_collisions_and_permanent_registry(automated):
    engine=automated;attach(engine)
    with exports.transaction(engine) as c:
        first=store.queue_project(c,7,'Projeto Á')
        collision=store.queue_project(c,8,'Projeto A')
        assert collision['error_code']=='AUTOMATION_FILENAME_COLLISION'
        c.execute(store.work.update().where(store.work.c.project_id==7).values(state='SUCCEEDED'))
        second=store.queue_project(c,7,'Nome alterado')
        assert second['sequence']>first['sequence']
        assert c.scalar(select(store.targets.c.filename).where(store.targets.c.project_id==7))=='projeto-a-report.csv'


def test_missed_slots_coalesce_and_no_burst_on_restart(automated,monkeypatch):
    engine=automated;attach(engine)
    with exports.transaction(engine) as c:
        row=store.current(c)
        store.configure(c,revision=row['revision'],enabled=True,cron='*/15 * * * *',
            timezone='America/Sao_Paulo',prefix='raijin',include_archived=False,actor=1)
        c.execute(store.config.update().values(next_due_at=exports.now()-timedelta(days=5)))
    assert automation.advance(engine)
    with engine.connect() as c:
        cycles=list(c.execute(select(store.cycles)).mappings())
        assert len(cycles)==1 and cycles[0]['enumerated']==1 and cycles[0]['state']=='DISPATCHED'
    assert exports.utc(cfg(engine)['next_due_at'])>exports.now()
    automation.advance(engine)
    with engine.connect() as c:assert c.scalar(select(func.count()).select_from(store.cycles))==1


def test_metadata_reads_do_not_query_inventory_or_expose_encrypted_par(automated):
    engine=automated;attach(engine);statements=[]
    def capture(_c,_cursor,sql,*_args):statements.append(sql.lower())
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with engine.connect() as c:
            public=store.public(store.current(c))
            assert public['par_configured'] and 'par_encrypted' not in public
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert not any('from objects' in sql or 'from sources' in sql for sql in statements)


def test_orphan_recovery_requires_operation_absence_not_age(automated):
    engine=automated;attach(engine);ready(engine)
    token=maintenance.admit(engine,automation.UPLOAD_COMPONENT)
    with automation.publication_lock(engine) as held:
        assert held
        claim=automation._claim(engine,token)
        assert claim
    assert item(engine)['state']=='UPLOADING'
    assert not automation.advance(engine)  # live registered operation must block recovery
    maintenance.finish(engine,token,automation.UPLOAD_COMPONENT)
    assert automation.advance(engine)  # failed local settle, known IO has ended
    assert item(engine)['state']=='PENDING' and item(engine)['error_code']=='PAR_RECONCILE_REQUIRED'


def test_ambiguous_third_put_is_reconciled_by_head_without_fourth_put(automated):
    engine=automated;attach(engine);ready(engine);remote=Remote()
    with engine.begin() as c:c.execute(store.work.update().where(store.work.c.project_id==7).values(attempts=2))
    token=maintenance.admit(engine,automation.UPLOAD_COMPONENT)
    with automation.publication_lock(engine) as held:
        claim=automation._claim(engine,token)
        assert automation._send(engine,claim,remote,CIPHER,held)['confirmed']
    maintenance.finish(engine,token,automation.UPLOAD_COMPONENT)
    assert automation.advance(engine)
    assert automation.publish(engine,request=remote,cipher=CIPHER)
    assert item(engine)['state']=='SUCCEEDED' and item(engine)['attempts']==3
    assert len([call for call in remote.calls if call[0]=='PUT'])==1


def test_concurrent_cycle_intents_are_owner_idempotent_and_coalesce(automated):
    engine=automated;attach(engine);keys=[uuid4().hex for _ in range(2)]
    def start(key):
        with exports.transaction(engine) as c:return store.start_cycle(c,owner=7,request_key=key)
    if engine.dialect.name=='postgresql':
        with ThreadPoolExecutor(max_workers=2) as pool:rows=list(pool.map(start,keys))
    else:rows=list(map(start,keys))
    assert {row['state'] for row in rows}=={'ENUMERATING','COALESCED'}
    assert start(keys[0])['id']==rows[0]['id']


def test_scheduler_does_not_reintroduce_global_baseline_gate(automated,monkeypatch):
    engine=automated;attach(engine)
    monkeypatch.setattr(producer,'state',lambda _c:{'baseline_complete':False,'state':'BUILDING'})
    ready(engine)
    assert item(engine)['state']=='PENDING'


def test_first_preparation_can_wait_more_than_fifteen_minutes(automated):
    engine=automated;attach(engine);queue(engine)
    assert automation.advance(engine)
    row=item(engine)
    with engine.begin() as c:
        c.execute(exports.jobs.update().where(exports.jobs.c.id==row['export_job_id']).values(
            requested_at=exports.now()-timedelta(minutes=20)))
    due(engine);assert automation.advance(engine)
    assert item(engine)['state']=='WAITING' and item(engine)['export_job_id']==row['export_job_id']


def test_remote_newer_sequence_never_gets_overwritten(automated):
    engine=automated;attach(engine);ready(engine);remote=Remote()
    def newer(method,url,**kwargs):
        assert method=='HEAD', 'A newer remote point must never receive PUT'
        return {'status':200,'etag':uuid4().hex,'sequence':str(item(engine)['sequence']+1),'sha256':'a'*64}
    assert automation.publish(engine,request=newer,cipher=CIPHER)
    assert item(engine)['state']=='FAILED' and item(engine)['error_code']=='PAR_REMOTE_NEWER'


def test_delayed_old_put_is_fenced_even_when_new_csv_has_identical_bytes(automated):
    engine=automated;attach(engine);ready(engine);remote=Remote();pending=[]
    assert automation.publish(engine,request=remote,cipher=CIPHER)
    ready(engine)
    # An old request reaches the server late, after its local client timed out.
    def deferred(method,url,**kwargs):
        if method=='PUT':
            pending.append((url,kwargs));return {'status':0,'code':'PAR_TIMEOUT'}
        return remote(method,url,**kwargs)
    assert automation.publish(engine,request=deferred,cipher=CIPHER)
    assert pending and item(engine)['state']=='PENDING'
    with engine.begin() as c:
        c.execute(store.work.update().where(store.work.c.project_id==7).values(state='FAILED',attempts=3))
    first_sequence=item(engine)['sequence']
    ready(engine)  # Retry uses the same fresh cached CSV, but a new sequence.
    assert item(engine)['sequence']>first_sequence
    assert automation.publish(engine,request=remote,cipher=CIPHER)
    url,kwargs=pending[0]
    assert kwargs['headers'].get('If-Match')
    assert kwargs['body']==remote.objects[url]['body']
    assert remote('PUT',url,**kwargs)['status']==412
    assert int(remote.objects[url]['headers']['sequence'])==item(engine)['sequence']


def test_clock_is_present_in_runtime_image():
    from pathlib import Path
    assert 'openssl tzdata' in Path('Dockerfile').read_text()


def test_cycle_receipts_are_bounded_even_with_many_coalesced_requests(automated):
    engine=automated;attach(engine)
    with exports.transaction(engine) as c:
        for _ in range(70):
            store.start_cycle(c,owner=7,request_key=uuid4().hex)
            assert c.scalar(select(func.count()).select_from(store.cycles))<=32
