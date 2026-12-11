"""No AWS/OCI calls: durable profile-scoped STS incident admission."""
from datetime import datetime, timedelta, timezone
from concurrent.futures import Future
import json
from types import SimpleNamespace

import oci
import pytest
from botocore.exceptions import ClientError
from sqlalchemy import MetaData, event, func, select, text, update
from sqlalchemy.orm import sessionmaker

from app import main, real_worker as worker, aws_auth_blocker as auth
from test_restored_transfer_priority import queued, session


def invalid(operation='AssumeRole', code='InvalidClientTokenId'):
    return ClientError({'Error':{'Code':code, 'Message':'token=SECRET private-key patient'},
        'ResponseMetadata':{'HTTPStatusCode':403, 'RequestId':'request-123'}}, operation)


def connected(session, name='broken', *, connection=None, region='us-east-1', sts=None):
    source, wave, obj, item = queued(session, name)
    if connection is None:
        connection=main.AwsConnection(label=name, secret_ocid='ocid.test.'+name,
            aws_account_id='123456789012', default_region=region, control_bucket='control',
            migration_role_arn='arn:aws:iam::123456789012:role/migration')
        session.add(connection); session.flush()
    source.aws_connection=connection; source.aws_region=region
    profile=main.connection_endpoint_configuration(connection); profile['sts_endpoint_url']=sts
    source.aws_endpoint_snapshot_json=json.dumps(profile)
    session.commit()
    return source,wave,obj,item


def test_persistent_shared_context_and_healthy_region_endpoint_connection_isolation(session):
    broken, wave, obj, item=connected(session)
    sibling,*_=connected(session, 'sibling', connection=broken.aws_connection)
    region,*_=connected(session, 'region', connection=broken.aws_connection, region='sa-east-1')
    endpoint,*_=connected(session, 'endpoint', connection=broken.aws_connection, sts='https://sts.example.test')
    healthy,healthy_wave,*_=connected(session, 'healthy')
    assert auth.record_failure(session, broken, invalid()); session.commit()
    first=session.execute(select(auth.blocks)).mappings().one()
    assert auth.record_failure(session, broken, invalid()); session.commit(); session.expire_all()
    latest=session.execute(select(auth.blocks)).mappings().one()
    assert latest['failure_count']==2 and latest['incident_id']!=first['incident_id']
    assert session.scalar(select(func.count(main.Event.id)).where(main.Event.kind=='AWS_AUTH_CONTEXT_BLOCKED'))==1
    assert auth.blocked_source_ids(session)=={broken.id,sibling.id}
    for source in [broken,sibling]:
        assert auth.is_blocked(session,source)
    for source in [region,endpoint,healthy]: assert not auth.is_blocked(session,source)
    assert not worker.ensure_transfer_task(session,wave)
    assert worker.ensure_transfer_task(session,healthy_wave)
    # Neither object failure, operator pauses, restore history nor inventory
    # is rewritten by the credential-context breaker.
    assert item.state=='READY' and obj.state=='RESTORED' and wave.status=='TRANSFER_DRAINING'
    assert not broken.continuous_transfer_drain_requested
    serialized=json.dumps(dict(latest),default=str)
    assert all(secret not in serialized for secret in ['SECRET','patient','private-key','ocid.test'])


@pytest.mark.parametrize('error', [invalid(code='AccessDenied'), invalid(code='ExpiredToken'),
    invalid(operation='GetObject'), RuntimeError('InvalidClientTokenId'),
    oci.exceptions.ServiceError(401,'NotAuthenticated',{},'secret')])
def test_other_errors_do_not_trip_the_sts_breaker(session,error):
    source,*_=connected(session)
    assert not auth.record_failure(session,source,error)
    assert session.execute(select(auth.blocks)).first() is None


def test_wrapped_sts_error_is_structured_and_provider_messages_are_not_recorded(session):
    source,*_=connected(session)
    try:
        try: raise invalid()
        except ClientError as error: raise RuntimeError('secret wrapper') from error
    except RuntimeError as error:
        assert auth.record_failure(session,source,error)
    session.commit()
    assert auth.is_blocked(session,source)


def test_blocked_ready_prefix_does_not_starve_claims_or_force_healthy_source_yield(session):
    broken,wave,*_=connected(session)
    healthy,healthy_wave,_,healthy_item=connected(session,'healthy')
    now=datetime.now(timezone.utc)
    session.add_all([main.Task(wave_id=wave.id,kind='TRANSFER_CONTINUOUS',available_at=now-timedelta(minutes=2)) for _ in range(70)])
    valid=main.Task(wave_id=healthy_wave.id,kind='TRANSFER_CONTINUOUS',available_at=now-timedelta(minutes=1))
    session.add(valid);auth.record_failure(session,broken,invalid());session.commit()
    assert not worker.global_lane_has_competing_ready_item(session,healthy.id)
    assert main.select_global_transfer_lane_candidate(session,{broken.id,healthy.id},record_decision=False).id==healthy_item.id
    assert worker.claim_task(session,300).id==valid.id
    assert worker.claim_task(session,300, frozenset({'SUBMIT_BATCH_RESTORE','POLL_RESTORE'})) is None


def test_discovery_and_restore_pending_work_remains_ready_but_unclaimable(session):
    source,wave,*_=connected(session)
    task=main.Task(wave_id=wave.id,kind='SUBMIT_BATCH_RESTORE')
    job=main.DiscoveryJob(source_id=source.id,state='READY')
    session.add_all([task,job]); auth.record_failure(session,source,invalid());session.commit()
    assert worker.claim_task(session,300) is None
    assert worker.claim_discovery_job(session,300) is None
    session.refresh(task);session.refresh(job)
    assert task.state==job.state=='READY' and task.attempts==job.attempts==0


def test_guard_prevents_even_vault_read_and_reservations_for_a_blocked_context(session,monkeypatch):
    source,wave,_,item=connected(session)
    auth.record_failure(session,source,invalid());session.commit()
    monkeypatch.setattr(worker,'aws_operation_config',lambda *_a:pytest.fail('Vault read before auth admission'))
    with pytest.raises(auth.AwsAuthBlocked):worker.aws_clients(main.runtime_settings(session),source.aws_region,source)
    task=main.Task(wave_id=wave.id,kind='TRANSFER_CONTINUOUS',state='RUNNING',attempts=1)
    session.add(task);session.commit()
    assert worker.claim_continuous_transfer_batch(session,source,main.runtime_settings(session),task)==[]
    assert item.state=='READY' and item.lease_owner is None
    worker.transfer_continuous(session,task,main.runtime_settings(session))
    assert task.state=='READY' and task.worker_id is None


def test_real_setup_failure_blocks_and_releases_only_its_unstarted_leases(session,monkeypatch):
    source,wave,obj,item=connected(session)
    task=main.Task(wave_id=wave.id,kind='TRANSFER_CONTINUOUS',state='RUNNING',worker_id=worker.WORKER_ID,attempts=1)
    session.add(task);session.commit()
    allocation=dict(target=3,effective_worker_cap=3,observed_lane_mbps=0,observed_per_raiju_mbps=0,
        host_capacity_factor=1,host_capacity_reason='test',marginal_gain_mbps=0,reason='test')
    monkeypatch.setattr(worker,'_continuous_raiju_worker_count',lambda *_a,**_k:dict(allocation))
    def fail(*_a,**_k):raise invalid()
    monkeypatch.setattr(worker,'aws_clients',fail)
    monkeypatch.setattr(worker,'ThreadPoolExecutor',lambda **_k:pytest.fail('Executor before preflight'))
    with pytest.raises(ClientError):worker.transfer_continuous(session,task,main.runtime_settings(session))
    worker.hold_task_for_aws_auth(session,task)
    assert auth.is_blocked(session,source)
    assert task.state=='READY' and item.state=='READY' and obj.state=='RESTORED'
    assert item.lease_owner is None and item.lease_expires_at is None
    assert not worker.ensure_transfer_task(session,wave)
    assert worker.claim_task(session,300) is None


def test_sts_refresh_failure_during_object_preserves_multipart_and_stops_replenishment(session,monkeypatch):
    source,wave,obj,item=connected(session)
    _,_,waiting,waiting_item=queued(session,'waiting',source=source)
    obj.multipart_upload_id='preserved-upload';obj.multipart_part_size=64*1024*1024
    obj.multipart_parts_json='{"1":"preserved-etag"}'
    settings=main.runtime_settings(session);settings.continuous_transfer_batch_max_objects=1
    task=main.Task(wave_id=wave.id,kind='TRANSFER_CONTINUOUS',state='RUNNING',worker_id=worker.WORKER_ID,attempts=1)
    session.add(task);session.commit();pending={};started=[]
    class Executor:
        def __init__(self,**_kwargs):pass
        def __enter__(self):return self
        def __exit__(self,*_args):assert not pending
        def submit(self,_fn,_s3,_ns,_bucket,_dest,object_id,*_args):
            future=Future();pending[future]=object_id;started.append(object_id);return future
    def complete(futures,**_kwargs):
        future=next(iter(futures));pending.pop(future);future.set_exception(invalid())
        return {future},set(futures)-{future}
    allocation=dict(target=1,effective_worker_cap=1,observed_lane_mbps=0,observed_per_raiju_mbps=0,
        host_capacity_factor=1,host_capacity_reason='test',marginal_gain_mbps=0,reason='test')
    monkeypatch.setattr(worker,'ThreadPoolExecutor',Executor);monkeypatch.setattr(worker,'wait',complete)
    monkeypatch.setattr(worker,'worker_pause_requested',lambda:False)
    monkeypatch.setattr(worker,'aws_clients',lambda *_a:(None,None,None))
    monkeypatch.setattr(worker,'read_oci_runtime_config',lambda:{})
    monkeypatch.setattr(worker.oci.auth.signers,'InstancePrincipalsSecurityTokenSigner',lambda:None)
    monkeypatch.setattr(worker,'resolve_object_storage_namespace',lambda *_a:('test',None))
    monkeypatch.setattr(worker,'_continuous_raiju_worker_count',lambda *_a,**_k:dict(allocation))
    monkeypatch.setattr(worker,'_continuous_aggregate_rate_sample',lambda *_a,**_k:(0,False))
    monkeypatch.setattr(worker,'_continuous_operational_ceiling_mbps',lambda *_a,**_k:(100,0))
    monkeypatch.setattr(worker,'_raiju_host_capacity',lambda *_a:SimpleNamespace(effective_cap=1,factor=1,reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController,'desired_workers',lambda *_a,**_k:(1,None))
    worker.transfer_continuous(session,task,settings);session.expire_all()
    assert started==[obj.id] and auth.is_blocked(session,source)
    assert item.state=='MULTIPART_RESUME' and item.lease_expires_at is None
    assert obj.state=='RESTORED' and obj.multipart_upload_id=='preserved-upload'
    assert obj.multipart_parts_json=='{"1":"preserved-etag"}'
    assert waiting_item.state=='READY' and waiting.state=='RESTORED'
    assert session.scalar(select(func.count(main.Task.id)))==1


def test_worker_outer_loop_holds_same_task_and_does_not_recreate_failed_tasks(session,monkeypatch):
    source,wave,*_=connected(session)
    task=main.Task(wave_id=wave.id,kind='SUBMIT_BATCH_RESTORE',available_at=datetime.now(timezone.utc)-timedelta(minutes=1))
    session.add(task);session.commit();task_id=task.id
    factory=sessionmaker(bind=session.get_bind(),expire_on_commit=False)
    monkeypatch.setattr(worker,'SessionLocal',factory)
    calls=[]
    def fail(_session,current,_settings):
        calls.append(current.id);raise invalid()
    monkeypatch.setattr(worker,'submit_restore',fail)
    worker.run_once('raikou-sei');worker.run_once('raikou-sei')
    session.expire_all();held=session.get(main.Task,task_id)
    assert held.state=='READY' and held.worker_id is None and held.lease_expires_at is None
    assert held.failure_count==0 and held.attempts==0 and calls==[task_id]
    assert session.scalar(select(func.count(main.Task.id)))==1
    assert session.scalar(select(func.count(main.RestoreAttempt.id)))==0
    assert auth.is_blocked(session,source)


@pytest.mark.parametrize('already_blocked',[False,True])
def test_discovery_auth_failure_or_interrupted_enrichment_preserves_queue_checkpoint(session,monkeypatch,already_blocked):
    # Exercise credential blocking, independently of the CI host's live load.
    monkeypatch.setattr(worker,'discovery_resource_reason',lambda _job:None)
    source,*_=connected(session)
    source.status='DISCOVERED' if already_blocked else 'DISCOVERY_QUEUED'
    source.discovery_continuation_token='preserved-page'
    job=main.DiscoveryJob(source_id=source.id,state='RUNNING' if already_blocked else 'READY',
        mode='INTELLIGENT_TIERING_ARCHIVE_PROBE' if already_blocked else 'REMOTE_LIST',
        checkpoint_prefix='preserved-prefix',checkpoint_pages_completed=3,
        worker_id='old-process' if already_blocked else None,
        lease_expires_at=datetime.now(timezone.utc)-timedelta(minutes=1) if already_blocked else None)
    session.add(job)
    if already_blocked:auth.record_failure(session,source,invalid())
    session.commit();job_id=job.id
    monkeypatch.setattr(worker,'SessionLocal',sessionmaker(bind=session.get_bind(),expire_on_commit=False))
    def fail(*_a,**_k):
        if already_blocked:pytest.fail('AWS I/O while releasing an interrupted blocked discovery')
        raise invalid()
    monkeypatch.setattr(worker,'discover',fail)
    monkeypatch.setattr(worker,'enrich_intelligent_tiering_archive_status',fail)
    worker.run_once('raikou-ko');worker.run_once('raikou-ko')
    session.expire_all();held=session.get(main.DiscoveryJob,job_id)
    assert held.state=='READY' and held.worker_id is None and held.lease_expires_at is None
    assert held.checkpoint_prefix=='preserved-prefix' and held.checkpoint_pages_completed==3
    assert source.discovery_continuation_token=='preserved-page'
    assert auth.is_blocked(session,source)
    assert source.status==('DISCOVERED' if already_blocked else 'DISCOVERY_QUEUED')


def test_blocked_own_or_expired_running_task_is_reclaimed_only_to_release_its_checkpoint(session,monkeypatch):
    source,wave,*_=connected(session)
    task=main.Task(wave_id=wave.id,kind='TRANSFER_CONTINUOUS',state='RUNNING',
        worker_id='old-process',lease_expires_at=datetime.now(timezone.utc)-timedelta(minutes=1))
    session.add(task);auth.record_failure(session,source,invalid());session.commit()
    claimed=worker.claim_task(session,300)
    assert claimed.id==task.id
    monkeypatch.setattr(worker,'aws_clients',lambda *_a,**_k:pytest.fail('Cloud I/O in blocked checkpoint recovery'))
    worker.transfer_continuous(session,claimed,main.runtime_settings(session))
    assert task.state=='READY' and task.lease_expires_at is None
    assert worker.claim_task(session,300) is None


def test_schema20_upgrade_is_empty_idempotent_preserves_history_and_does_not_scan_domain(session):
    from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION
    engine=session.get_bind()
    source,*_=connected(session)
    session.commit()
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        auth.metadata.drop_all(connection)
        # Rewind the simulated journal to19, not a hole beneath a newer head.
        # Later feature migrations must not hide the canonical20 installation.
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=20'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    statements=[]
    def capture(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,MetaData())==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,MetaData())==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<20 ORDER BY version')))==history
        assert connection.execute(select(auth.blocks)).first() is None
    assert not any(any(' from '+name+' ' in sql for name in ['objects','sources','waves','tasks','transfer_queue_items'])
        or sql.startswith(('insert into aws_auth_blocks','update sources','update tasks')) for sql in statements)


def test_parallel_failures_open_one_incident_event_and_invalidate_prior_validation(session):
    if session.get_bind().dialect.name!='postgresql':pytest.skip('Real PostgreSQL concurrency')
    from concurrent.futures import ThreadPoolExecutor
    source,*_=connected(session)
    source_id=source.id;factory=sessionmaker(bind=session.get_bind())
    def fail(_):
        with factory() as independent:
            auth.record_failure(independent,independent.get(main.Source,source_id),invalid())
            independent.commit()
    with ThreadPoolExecutor(max_workers=2) as executor:list(executor.map(fail,range(2)))
    session.expire_all()
    assert session.scalar(select(auth.blocks.c.failure_count))==2
    assert session.scalar(select(func.count(main.Event.id)).where(main.Event.kind=='AWS_AUTH_CONTEXT_BLOCKED'))==1


def test_final_unlock_cas_locks_configuration_only_after_provider_validation(session,monkeypatch):
    source,*_=connected(session)
    auth.record_failure(session,source,invalid());session.commit()
    block=dict(session.execute(select(auth.blocks)).mappings().one())
    statements=[]
    def capture(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(session.get_bind(),'before_cursor_execute',capture)
    probe_at=[]
    def probe(*_a,**_k):
        assert not any('for update' in sql for sql in statements)
        probe_at.append(len(statements));return None,None,'123456789012'
    monkeypatch.setattr(worker,'aws_clients',probe)
    monkeypatch.setattr(main,'console_principal',lambda _request:{'id':123})
    try:
        result=main.validate_unlock_aws_auth(block['connection_id'],block['context_key'],
            main.AwsAuthUnlock(source_id=source.id,incident_id=block['incident_id'],confirmed=True),
            SimpleNamespace(),session=session)
    finally:event.remove(session.get_bind(),'before_cursor_execute',capture)
    assert result['state']=='CLEARED' and probe_at
    if session.get_bind().dialect.name=='postgresql':
        locked=[sql for sql in statements[probe_at[0]:] if 'for update' in sql]
        assert any('from aws_connections' in sql for sql in locked)
        assert any('from sources' in sql for sql in locked)
    assert session.scalar(select(auth.blocks.c.state))=='CLEARED'
