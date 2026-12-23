import json
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy import select, func

from app import express_priority, incremental_pipeline as pipeline, main as m
from app import real_worker as worker
from test_restored_transfer_priority import session
from test_wave_configurations import inventory


def request_body(**fields):
    values = dict(incremental=True, prefix_uri='s3://config-bucket/approved/',
                  storage_class='STANDARD', pipeline_priority=0, max_bytes=5*1024**4,
                  size_unit='TB', destination_bucket='target', destination_prefix='')
    return pipeline.Configuration(**(values | fields))


@pytest.fixture
def scope(inventory, monkeypatch):
    db, source, objects = inventory
    source.migration_project = m.MigrationProject(name='incremental')
    db.commit()
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    return db, source, objects


def test_disabled_by_default(inventory):
    db, source, _ = inventory
    with pytest.raises(HTTPException) as caught:
        m.create_incremental_pipeline(source.id, request_body(), db)
    assert caught.value.status_code == 409
    assert not db.scalar(select(m.WaveCreationConfiguration.id))


@pytest.fixture
def listing(scope, monkeypatch):
    db, source, objects = scope
    config = m.create_incremental_pipeline(source.id, request_body(), db)
    def submit(key='listing-1'):
        payload = pipeline.DiscoveryRequest(request_id=key, revision=config['revision'])
        return m.request_incremental_discovery(source.id, config['configuration_id'], payload, db)
    def step(callback):
        monkeypatch.setattr(worker, 'aws_clients', lambda *_: (SimpleNamespace(list_objects_v2=callback), None, None))
        job = worker.claim_discovery_job(db, 300)
        assert job and job.mode == pipeline.JOB_MODE
        pipeline.run(db, source, None, job)
        db.expire_all()
        return job
    return db, source, submit, step


def page(*keys, token=None, storage='STANDARD'):
    result = dict(IsTruncated=bool(token), KeyCount=len(keys), Contents=[
        dict(Key=key, Size=50*1024**3, ETag='"opaque"', LastModified=m.utcnow(), StorageClass=storage)
        for key in keys])
    if token:
        result['NextContinuationToken'] = token
    return result


def test_listing_checkpoints_and_replay(listing):
    db, source, submit, step = listing
    before = (source.status, source.discovery_generation, source.discovery_continuation_token)
    count = db.scalar(select(func.count()).select_from(m.ObjectRecord))
    result = submit()
    assert submit() == result
    with pytest.raises(HTTPException):
        submit('listing-2')
    db.rollback()
    requests = []
    def first(**kw):
        assert not db.in_transaction()
        requests.append(kw)
        return page('approved/b', token='resume')
    job = step(first)
    assert job.state == 'READY', job.error
    assert requests == [dict(Bucket='config-bucket', Prefix='approved/', MaxKeys=1000)]
    job.available_at = m.utcnow()
    db.commit()
    def second(**kw):
        assert kw['ContinuationToken'] == 'resume'
        return page('approved/c', storage='DEEP_ARCHIVE')
    job = step(second)
    assert job.state == 'SUCCEEDED', job.error
    assert (job.checkpoint_pages_completed, job.checkpoint_objects_observed) == (2, 2)
    assert job.checkpoint_bytes_observed == 100*1024**3
    assert submit()['state'] == 'LISTED'
    assert db.scalar(select(pipeline.batches.c.excluded_count)) == 1
    assert set(db.scalars(select(pipeline.items.c.state))) == {'PENDING', 'EXCLUDED_CLASS'}
    assert submit('listing-2')['job_id'] != result['job_id']
    assert step(lambda **kw: page()).state == 'SUCCEEDED'
    assert submit('listing-2')['state'] == 'EMPTY'
    assert before == (source.status, source.discovery_generation, source.discovery_continuation_token)
    assert db.scalar(select(func.count()).select_from(m.ObjectRecord)) == count
    assert not db.scalar(select(m.Wave.id))
    assert not db.scalar(select(m.Task.id))


def test_superseded_claim_cannot_commit_a_page(listing):
    db, source, submit, step = listing
    result = submit()
    def callback(**kw):
        job = db.get(m.DiscoveryJob, result['job_id'])
        job.attempts += 1
        db.commit()
        return page('approved/a')
    job = step(callback)
    assert job.state == 'RUNNING' and job.attempts == 2
    assert not db.scalar(select(pipeline.items.c.object_key))
    assert job.checkpoint_pages_completed == 0


@pytest.mark.parametrize('scenario', ['cancel', 'scope', 'escape', 'token'])
def test_atomic_rejection(listing, scenario):
    db, source, submit, step = listing
    result = submit()
    def callback(**kw):
        if scenario == 'cancel':
            m.cancel_discovery_job(result['job_id'], db)
        elif scenario == 'scope':
            source.destination_prefix = 'moved/'
            db.commit()
        elif scenario == 'escape':
            return page('approved/a', 'unapproved/b')
        elif scenario == 'token':
            return dict(page('approved/a'), IsTruncated=True)
        return page('approved/a')
    job = step(callback)
    assert job.state == ('CANCELLED' if scenario == 'cancel' else 'FAILED')
    assert db.scalar(select(pipeline.batches.c.state)) == job.state
    assert not db.scalar(select(pipeline.items.c.object_key))
    assert job.checkpoint_pages_completed == 0


def test_empty_prefix_registration_is_inert_and_idempotent(scope):
    db, source, objects = scope
    first = m.create_incremental_pipeline(source.id, request_body(), db)
    assert first == m.create_incremental_pipeline(source.id, request_body(), db)
    config = db.get(m.WaveCreationConfiguration, first['configuration_id'])
    data = json.loads(config.parameters_json)
    assert data['approved_prefix'] == 'approved/' and data['pipeline_priority'] == 0
    assert data['approved_project'] == source.migration_project_id
    assert data['approved_connection'] == source.aws_connection_id
    listed = m.list_wave_configurations(source.id, None, 50, db, persisted_only=True)
    assert len(listed['items']) == 1
    assert listed['items'][0]['status'] == 'WAITING_FOR_FILES'
    assert not listed['items'][0]['can_edit']
    assert source.discovery_generation == 7 and all(not obj.wave_id for obj in objects)
    for model in (m.DynamicPipelineRun, m.Wave, m.Task, m.DiscoveryJob, m.TransferQueueItem):
        assert db.scalar(select(func.count()).select_from(model)) == 0


def test_prefix_and_destination_conflicts(scope):
    db, source, _ = scope
    source.s3_prefix = 'approved/'
    db.commit()
    def create(prefix, **fields):
        return m.create_incremental_pipeline(source.id, request_body(prefix_uri=prefix, **fields), db)
    root = 's3://config-bucket/approved/'
    create(root+'a/')
    for invalid in [root, root+'a/b/', root+'a%2F', 's3://other/approved/',
                    's3://config-bucket/other/', root+'partial', 's3://config-bucket/']:
        with pytest.raises(HTTPException):
            create(invalid)
        db.rollback()
    with pytest.raises(HTTPException):
        create(root+'b/', destination_bucket='changed')
    db.rollback()
    assert create(root+'b/')['status'] == pipeline.WAITING


def test_strict_opt_in():
    for invalid in [dict(incremental=False), dict(incremental=1), dict(storage_class='GLACIER'),
                    dict(pipeline_priority=False), dict(pipeline_priority=21),
                    dict(restore_tier='BULK'), dict(max_bytes=0)]:
        with pytest.raises(ValidationError):
            request_body(**invalid)


def test_route_requires_operator_and_legacy_pipeline_rejects_incremental_fields():
    role = m.auth_route_requirement('/api/sources/1/waves/incremental', 'POST')
    assert role == m.ConsoleRole.OPERATOR
    assert not m.auth_role_permits('VIEWER', role)
    assert m.auth_role_permits('OPERATOR', role)
    legacy = dict(restore_days=3, restore_tier='BULK')
    assert 'incremental' not in m.DynamicWaveCreate(**legacy).model_dump()
    for key in ('incremental', 'prefix_uri', 'pipeline_priority'):
        with pytest.raises(ValidationError):
            m.DynamicWaveCreate(**legacy, **{key: getattr(request_body(), key)})


def test_paused_project_blocks_registration(scope):
    db, source, _ = scope
    source.migration_project.status = 'PAUSED'
    db.commit()
    with pytest.raises(HTTPException) as caught:
        m.create_incremental_pipeline(source.id, request_body(), db)
    assert caught.value.status_code == 409
    assert not db.scalar(select(m.WaveCreationConfiguration.id))
