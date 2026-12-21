"""Exact-key discovery uses an isolated database and a HeadObject-only fake."""
from datetime import timedelta
import json
from types import SimpleNamespace
from uuid import uuid4

from botocore.exceptions import ClientError
from fastapi import HTTPException
import pytest
from sqlalchemy import func, select, update

from app import main as m,real_worker as worker,import_discovery as discovery,maintenance
from test_restored_transfer_priority import session


@pytest.fixture
def setup(session,monkeypatch):
    # These cases exercise provider/import semantics, not the CI host's live
    # resource state. Dedicated pressure tests cover the real hold/recovery.
    from app import host_resources
    monkeypatch.setattr(worker.DISCOVERY_RESOURCE_PROBE, 'sample',
        lambda: host_resources.Snapshot(30 * host_resources.GIB, 12 * host_resources.GIB))
    connection=m.AwsConnection(label='targeted-test',secret_ocid='test-secret',
        aws_account_id='123456789012',default_region='us-east-1',control_bucket='control')
    profile=m.AwsConnectionRegion(aws_connection=connection,aws_region='us-east-1',
        control_bucket='control',active=True,s3_addressing_style='auto')
    session.add_all([connection,profile]);session.flush()
    source=m.Source(name='targeted-source',s3_bucket='test-bucket',s3_prefix='allowed/',aws_region='us-east-1',
        aws_bucket_region='us-east-1',aws_connection_id=connection.id,aws_connection_region_id=profile.id,
        aws_connection=connection,aws_connection_region=profile,
        destination_bucket='dest',destination_prefix='frozen',status='RESTORING',discovery_generation=3,
        discovery_inventory_objects=1,discovery_size_bytes=100,
        discovery_storage_classes_json=json.dumps([dict(storage_class='STANDARD',objects=1,bytes=100)]),
        discovery_completed_at=m.utcnow()-timedelta(days=2))
    m.freeze_source_endpoint_configuration(source,connection)
    session.add(source);session.flush()
    original=m.ObjectRecord(source_id=source.id,object_key='allowed/existing',destination_object_key='original-route',
        size_bytes=100,storage_class='STANDARD',state='TRANSFERRED')
    session.add(original);session.commit()
    calls=[]
    class S3:
        def head_object(self,**kwargs):
            calls.append(kwargs)
            if kwargs['Key'].endswith('forbidden'):
                raise ClientError({'Error':{'Code':'403','Message':'private-message'},'ResponseMetadata':{'HTTPStatusCode':403}},'HeadObject')
            if kwargs['Key'].endswith('missing'):
                raise ClientError({'Error':{'Code':'404'},'ResponseMetadata':{'HTTPStatusCode':404}},'HeadObject')
            return dict(ContentLength=722,ETag='"etag"',LastModified=m.utcnow(),StorageClass='DEEP_ARCHIVE',VersionId='v1')
    fake=S3()
    def clients(*_args,**kwargs):
        config=kwargs['_request_config']
        assert config.read_timeout==20 and config.connect_timeout==5 and config.retries['total_max_attempts']==2
        return fake,None,None
    monkeypatch.setattr(worker,'aws_clients',clients)
    return session,source,original,calls,fake


def payload(*keys,draft=None):
    return m.PrioritizedWaveImport(content='\n'.join('s3://test-bucket/'+key for key in keys),
        max_bytes=1024**4,restore_days=3,restore_tier='BULK',discovery_draft_id=draft)


def run(session,source,draft):
    job=session.get(m.DiscoveryJob,discovery.get(session,source.id,draft)['job_id'])
    job.state='RUNNING';job.worker_id=worker.WORKER_ID
    job.lease_expires_at=m.utcnow()+timedelta(minutes=5);session.commit()
    discovery.execute(session,source,m.runtime_settings(session),job)
    session.expire_all()
    return job


def test_exact_missing_keys_only_and_atomic_reservations_preserve_inventory(setup):
    session,source,original,calls,_=setup
    before=(source.status,source.discovery_generation,discovery.stamp(source.discovery_completed_at),original.state,original.destination_object_key)
    identity=str(uuid4());data=payload('allowed/existing','allowed/new-a','allowed/new-b','allowed/new-a')
    first=discovery.start(session,source.id,data,7,identity)
    again=discovery.start(session,source.id,data,7,identity)
    assert first['draft_id']==again['draft_id'] and first['total']==2 and calls==[]
    assert session.scalar(select(func.count()).select_from(m.DiscoveryJob))==1
    job=run(session,source,identity)
    assert job.state=='SUCCEEDED'
    assert [call['Key'] for call in calls]==['allowed/new-a','allowed/new-b']
    assert all(set(call)=={'Bucket','Key'} and call['Bucket']=='test-bucket' for call in calls)
    assert (source.status,source.discovery_generation,discovery.stamp(source.discovery_completed_at),original.state,original.destination_object_key)==before
    rows=list(session.scalars(select(m.ObjectRecord).where(m.ObjectRecord.id!=original.id)))
    assert len(rows)==2 and all(row.state=='DISCOVERED' and row.wave_id is None for row in rows)
    assert all(row.destination_object_key=='frozen/'+row.object_key and row.version_id=='v1' and row.size_bytes==722 for row in rows)
    assert source.discovery_inventory_objects==3 and source.discovery_size_bytes==1544
    assert session.scalar(select(func.count()).select_from(discovery.holds))==2
    assert session.scalar(select(func.count()).select_from(m.Wave))==0
    assert session.scalar(select(func.count()).select_from(m.Task))==0
    assert list(session.scalars(select(m.ObjectRecord.id).where(*m.discovered_object_filters(source.id))))==[]
    selected,missing,unavailable,_=m.prioritized_wave_import_selection(session,source.id,['allowed/new-a'])
    assert not selected and not missing and len(unavailable)==1
    own=m.prioritized_wave_import_preview(session,source,payload('allowed/existing','allowed/new-a','allowed/new-b','allowed/new-a',draft=identity))
    assert len(own['objects'])==2 and len(own['unavailable'])==1
    managed=m.prioritized_wave_import_preview(session,source,
        payload('allowed/existing','allowed/new-a','allowed/new-b','allowed/new-a',draft=identity),
        preview_only=True)
    assert m.prioritized_wave_import_response(managed)==m.prioritized_wave_import_response(own)


def test_403_is_not_absence_and_404_results_are_independent(setup):
    session,source,_,calls,_=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/forbidden','allowed/missing','allowed/found'),0,identity)
    run(session,source,identity)
    result=discovery.describe(session,source.id,identity,0)
    assert result['state']=='COMPLETED' and result['completed']==3 and result['found']==1
    assert [row['state'] for row in result['items']]==['ACCESS_DENIED','NOT_FOUND','FOUND']
    assert 'private-message' not in str(result)
    assert len(calls)==3


@pytest.mark.parametrize('mode',['before','during'])
def test_cancel_stops_late_head_and_releases_only_holds_without_erasing_metadata(setup,mode,monkeypatch):
    session,source,_,calls,fake=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/new'),9,identity)
    if mode=='before':discovery.cancel(session,source.id,identity,9)
    else:
        original=fake.head_object
        def cancel(**kwargs):
            result=original(**kwargs)
            # Simulate cancellation at the durable checkpoint before a late
            # cloud result is applied. PostgreSQL concurrency has a separate test.
            discovery.cancel(session,source.id,identity,9)
            return result
        monkeypatch.setattr(fake,'head_object',cancel)
    if mode=='during':run(session,source,identity)
    assert discovery.describe(session,source.id,identity,9)['state']=='CANCELLED'
    assert len(calls)==(mode=='during')
    assert session.scalar(select(func.count()).select_from(discovery.holds))==0
    assert not session.scalar(select(m.ObjectRecord.id).where(m.ObjectRecord.object_key=='allowed/new'))


def test_cancel_after_success_keeps_metadata_and_clears_reservations(setup):
    session,source,_,_,_=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/new'),0,identity);run(session,source,identity)
    discovery.cancel(session,source.id,identity,0)
    assert session.scalar(select(m.ObjectRecord.id).where(m.ObjectRecord.object_key=='allowed/new'))
    assert session.scalar(select(func.count()).select_from(discovery.holds))==0
    assert len(list(session.scalars(select(m.ObjectRecord.id).where(*m.discovered_object_filters(source.id)))))==1


@pytest.mark.parametrize('change',['wrong-bucket','outside-prefix','empty','wrong-owner','maintenance'])
def test_admission_and_scope_fail_without_cloud_or_inventory_mutation(setup,change):
    session,source,_,calls,_=setup;identity=str(uuid4());data=payload('allowed/new')
    if change=='wrong-bucket':data.content='s3://other-bucket/allowed/new'
    elif change=='outside-prefix':data.content='s3://test-bucket/disallowed/new'
    elif change=='empty':data.content='# no keys'
    elif change=='maintenance':
        control=maintenance.locked_control(session.connection())
        session.execute(update(maintenance.control).where(maintenance.control.c.id==control['id']).values(active=True))
        session.commit()
    elif change=='wrong-owner':discovery.start(session,source.id,data,1,identity)
    with pytest.raises(HTTPException):discovery.start(session,source.id,data,2,identity)
    assert calls==[]
    assert session.scalar(select(func.count()).select_from(m.ObjectRecord))==1


@pytest.mark.parametrize('change',['expired','changed-source','changed-file','owner'])
def test_draft_save_and_preview_cannot_bypass_binding(setup,change):
    session,source,_,_,_=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/new'),7,identity);run(session,source,identity)
    data=payload('allowed/new',draft=identity)
    if change=='expired':session.execute(update(discovery.drafts).where(discovery.drafts.c.id==identity).values(expires_at=m.utcnow()-timedelta(seconds=1)))
    elif change=='changed-source':source.destination_prefix='different'
    elif change=='changed-file':data.content+='\ns3://test-bucket/allowed/other'
    with pytest.raises(HTTPException):discovery.validate(session,source,data,actor=8 if change=='owner' else 7)


def test_expiry_releases_selection_without_a_cleanup_job(setup):
    session,source,_,_,_=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/new'),0,identity);run(session,source,identity)
    session.execute(update(discovery.holds).values(expires_at=m.utcnow()-timedelta(seconds=1)));session.commit()
    assert len(list(session.scalars(select(m.ObjectRecord.id).where(*m.discovered_object_filters(source.id)))))==1


def test_successful_import_consumes_holds_in_same_transaction(setup,monkeypatch):
    session,source,_,_,_=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/new'),0,identity);run(session,source,identity)
    monkeypatch.setattr(m,'release_dynamic_restore_horizon',lambda *_:0)
    result=m.create_import_continuous_pipeline(source.id,payload('allowed/new',draft=identity),session)
    assert result['pipeline_run_id']
    assert discovery.get(session,source.id,identity)['state']=='CONSUMED'
    assert session.scalar(select(func.count()).select_from(discovery.holds))==0
    assert session.scalar(select(func.count()).select_from(m.ImportPipelineItem))==1


def test_restart_does_not_repeat_committed_keys_and_batch_work_is_bounded(setup,monkeypatch):
    session,source,_,calls,_=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload(*[f'allowed/new-{i}' for i in range(7)]),0,identity)
    monkeypatch.setattr(discovery,'BATCH',2)
    for _ in range(4):run(session,source,identity)
    assert len(calls)==7 and len({row['Key'] for row in calls})==7
    assert discovery.describe(session,source.id,identity,0)['state']=='COMPLETED'


def test_status_is_bounded_and_owner_scoped(setup):
    session,source,_,calls,_=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload(*[f'allowed/new-{i}' for i in range(102)]),3,identity)
    first=discovery.describe(session,source.id,identity,3)
    second=discovery.describe(session,source.id,identity,3,after=first['next_after'])
    assert len(first['items'])==100 and len(second['items'])==2
    assert first['next_after']==100 and second['next_after'] is None
    with pytest.raises(HTTPException) as denied:discovery.describe(session,source.id,identity,4)
    assert denied.value.status_code==404 and calls==[]


def test_unaligned_source_cannot_start_exact_key_discovery(setup):
    session,source,_,calls,_=setup
    source.aws_bucket_region=None;session.commit()
    with pytest.raises(HTTPException) as error:
        discovery.start(session,source.id,payload('allowed/new'),0,str(uuid4()))
    assert error.value.status_code == 409
    assert session.scalar(select(func.count()).select_from(m.DiscoveryJob)) == 0
    assert session.scalar(select(func.count()).select_from(discovery.drafts)) == 0
    assert calls == []


def test_unaligned_source_cannot_retry_or_release_existing_import_evidence(setup):
    session,source,_,calls,_=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/found','allowed/missing'),0,identity)
    run(session,source,identity)
    held=list(session.scalars(select(discovery.holds.c.object_id)))
    before=discovery.describe(session,source.id,identity,0)
    source.aws_bucket_region=None;session.commit()
    with pytest.raises(HTTPException) as error:
        discovery.retry(session,source.id,identity,0)
    assert error.value.status_code == 409
    after=discovery.describe(session,source.id,identity,0)
    assert after['state'] == before['state'] and after['completed'] == before['completed']
    assert list(session.scalars(select(discovery.holds.c.object_id))) == held
    assert len(calls) == 2


def test_retry_only_failed_keys_preserves_successful_objects_and_holds(setup,monkeypatch):
    session,source,_,calls,fake=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/found','allowed/missing'),0,identity)
    run(session,source,identity)
    held=list(session.scalars(select(discovery.holds.c.object_id)))
    assert len(held)==1
    original=fake.head_object
    def repaired(**kwargs):
        # Keep the exact request key while simulating a newly available key.
        if kwargs['Key'].endswith('missing'):
            calls.append(kwargs)
            return dict(ContentLength=32,ETag='"repaired"',LastModified=m.utcnow())
        return original(**kwargs)
    monkeypatch.setattr(fake,'head_object',repaired)
    discovery.retry(session,source.id,identity,0)
    assert list(session.scalars(select(discovery.holds.c.object_id)))==held
    run(session,source,identity)
    assert [call['Key'] for call in calls]==['allowed/found','allowed/missing','allowed/missing']
    result=discovery.describe(session,source.id,identity,0)
    assert result['completed']==result['found']==result['total']==2
    assert session.scalar(select(func.count()).select_from(discovery.holds))==2


def test_cancellation_from_independent_transaction_is_not_blocked_by_head_object(setup,monkeypatch):
    from sqlalchemy import text
    from sqlalchemy.orm import sessionmaker
    session,source,_,calls,fake=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/new'),8,identity)
    original=fake.head_object
    def cancellation(**kwargs):
        result=original(**kwargs)
        with sessionmaker(bind=session.get_bind())() as other:
            if other.bind.dialect.name=='postgresql':other.execute(text("SET LOCAL lock_timeout='500ms'"))
            discovery.cancel(other,source.id,identity,8)
        return result
    monkeypatch.setattr(fake,'head_object',cancellation)
    run(session,source,identity)
    assert len(calls)==1
    assert discovery.get(session,source.id,identity)['state']=='CANCELLED'
    assert not session.scalar(select(m.ObjectRecord.id).where(m.ObjectRecord.object_key=='allowed/new'))


def test_exact_discovery_stops_new_requests_after_profile_is_disabled(setup, monkeypatch):
    from sqlalchemy.orm import sessionmaker
    session,source,_,calls,fake=setup;identity=str(uuid4());source_id=source.id
    profile_id=source.aws_connection_region_id
    discovery.start(session,source_id,payload('allowed/new-a','allowed/new-b'),8,identity)
    original=fake.head_object
    def disable_after_first(**kwargs):
        result=original(**kwargs)
        with sessionmaker(bind=session.get_bind())() as other:
            other.get(m.AwsConnectionRegion,profile_id).active=False
            other.commit()
        return result
    monkeypatch.setattr(fake,'head_object',disable_after_first)
    job=run(session,source,identity)
    assert [call['Key'] for call in calls]==['allowed/new-a']
    assert job.state=='READY' and job.worker_id is None and job.lease_expires_at is None
    assert session.scalar(select(m.ObjectRecord.id).where(m.ObjectRecord.object_key=='allowed/new-a')) is not None
    assert session.scalar(select(m.ObjectRecord.id).where(m.ObjectRecord.object_key=='allowed/new-b')) is None
    assert discovery.get(session,source_id,identity)['state']=='RUNNING'
    assert session.scalar(select(func.count()).select_from(discovery.holds))==1
    with sessionmaker(bind=session.get_bind())() as other:
        other.get(m.AwsConnectionRegion,profile_id).active=True
        other.commit()
    monkeypatch.setattr(fake,'head_object',original)
    resumed=run(session,source,identity)
    assert resumed.state=='SUCCEEDED' and resumed.error is None
    assert [call['Key'] for call in calls]==['allowed/new-a','allowed/new-b']
    assert session.scalar(select(func.count()).select_from(discovery.holds))==2


@pytest.mark.parametrize('entry',['dedicated','compatibility'])
def test_existing_discovery_executors_claim_exact_key_jobs_without_mutating_source(setup,monkeypatch,entry):
    from sqlalchemy.orm import sessionmaker
    from app import discovery_execution, aws_permission_jobs
    session,source,_,calls,_=setup;identity=str(uuid4());source_id=source.id
    aws_permission_jobs.install(session.connection())
    session.commit()
    discovery.start(session,source_id,payload('allowed/new'),0,identity)
    factory=sessionmaker(bind=session.get_bind(),expire_on_commit=False)
    if entry=='dedicated':
        monkeypatch.setattr(discovery_execution,'SessionLocal',factory)
        discovery_execution.run_once.__wrapped__('raikou-ko')
    else:
        monkeypatch.setattr(worker,'SessionLocal',factory)
        worker.run_once.__wrapped__('raikou-ko')
    session.expire_all()
    assert len(calls)==1 and session.get(m.Source,source_id).status=='RESTORING'
    assert discovery.get(session,source_id,identity)['state']=='COMPLETED'


def test_fatal_auth_error_stops_batch_without_repeated_head_calls(setup,monkeypatch):
    session,source,_,calls,fake=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/a','allowed/b'),0,identity)
    def fatal(**kwargs):
        calls.append(kwargs)
        raise ClientError({'Error':{'Code':'InvalidClientTokenId'},'ResponseMetadata':{'HTTPStatusCode':403}},'AssumeRole')
    monkeypatch.setattr(fake,'head_object',fatal)
    monkeypatch.setattr(worker.aws_auth_blocker,'record_failure',lambda *_:True)
    job=run(session,source,identity)
    assert job.state=='FAILED' and len(calls)==1
    assert discovery.get(session,source.id,identity)['state']=='FAILED'


def test_maintenance_during_head_defers_key_without_rewriting_source_or_losing_cursor(setup,monkeypatch):
    session,source,_,calls,fake=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/new'),0,identity)
    original=fake.head_object
    def hold(**kwargs):
        result=original(**kwargs)
        session.execute(update(maintenance.control).where(maintenance.control.c.id==1).values(active=True));session.commit()
        return result
    monkeypatch.setattr(fake,'head_object',hold)
    with pytest.raises(worker.DiscoveryMaintenancePause):run(session,source,identity)
    assert source.status=='RESTORING'
    assert discovery.get(session,source.id,identity)['completed']==0
    assert not session.scalar(select(m.ObjectRecord.id).where(m.ObjectRecord.object_key=='allowed/new'))


def test_late_response_cannot_commit_after_lease_was_reclaimed(setup,monkeypatch):
    session,source,_,calls,fake=setup;identity=str(uuid4())
    discovery.start(session,source.id,payload('allowed/new'),0,identity)
    original=fake.head_object
    def takeover(**kwargs):
        result=original(**kwargs)
        session.execute(update(m.DiscoveryJob).where(m.DiscoveryJob.mode==discovery.MODE).values(worker_id='another-worker'))
        session.commit();return result
    monkeypatch.setattr(fake,'head_object',takeover)
    run(session,source,identity)
    assert len(calls)==1 and discovery.get(session,source.id,identity)['completed']==0
    assert not session.scalar(select(m.ObjectRecord.id).where(m.ObjectRecord.object_key=='allowed/new'))
