"""One bounded manual discovery while the transfer pilot stays off."""
from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import select

from app import express_priority as priority, incremental_pipeline as inc, main, real_worker
from app.express_pilot_scope import inspect_batch
from app.main import release_dynamic_restore_horizon
from test_incremental_pipeline import inventory, page, request_body, session


@pytest.fixture
def first_batch(inventory, monkeypatch, request):
    from app.express_preparation import FirstBatch
    db, source, _ = inventory
    source.migration_project = main.MigrationProject(name='first-batch')
    db.commit()
    sample = page('approved/first')
    entry = sample['Contents'][0]
    entry['Size'] = getattr(request, 'param', entry['Size'])
    entry['LastModified'] -= timedelta(days=1)
    scope = FirstBatch(
        source_id=source.id, project_id=source.migration_project_id, bucket=source.s3_bucket,
        region=source.aws_region, connection_id=source.aws_connection_id,
        region_id=source.aws_connection_region_id, endpoint=source.aws_endpoint_snapshot_json,
        destination='target', route='', prefix='approved/', key=entry['Key'],
        size=entry['Size'], etag='opaque', modified=entry['LastModified'])
    assert not priority.PILOT_ENABLED and priority.APPROVED_BATCH is None
    assert priority.PREPARATION_SCOPE is None and not priority.PREPARATION_OPERATOR_APPROVED
    monkeypatch.setattr(priority, 'PREPARATION_SCOPE', scope)
    with pytest.raises(HTTPException):
        main.create_incremental_pipeline(source.id, request_body(), db)
    monkeypatch.setattr(priority, 'PREPARATION_OPERATOR_APPROVED', True)
    config = main.create_incremental_pipeline(source.id, request_body(), db)
    def submit(request):
        return main.request_incremental_discovery(source.id, config['configuration_id'],
            inc.DiscoveryRequest(request_id=request, revision=config['revision']), db)
    job_id = submit('first-request')['job_id']
    assert submit('different-request')['job_id'] == job_id
    calls = []
    def fetch(**kwargs):
        calls.append(kwargs)
        assert calls == [dict(Bucket=scope.bucket, Prefix=scope.prefix, MaxKeys=2)]
        return sample
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: (SimpleNamespace(list_objects_v2=fetch), None, None))
    def step():
        job = real_worker.claim_discovery_job(db, 300)
        assert job and job.id == job_id
        inc.run(db, source, None, job)
        db.expire_all()
        return job
    def accept():
        main.choose_incremental_scope(source.id, config['configuration_id'],
            inc.PreviewChoice(job_id=job_id, revision=config['revision'], choice='INCLUDE_LISTED'), db)
    return db, scope, sample, submit, step, accept


@pytest.fixture
def prepared(first_batch):
    from app.express_pilot_scope import ApprovedBatch
    db, scope, _, submit, step, accept = first_batch
    job = step()
    assert job.state == 'PAUSED', job.error
    assert not db.scalar(select(main.Wave.id))
    accept()
    assert step().state == 'SUCCEEDED', job.error
    assert submit('another-request') == dict(job_id=job.id, state='ADMITTED')
    options = dict(job_id=job.id, source_id=scope.source_id, project_id=scope.project_id,
        prefix=scope.prefix, destination=scope.destination, route=scope.route, max_objects=1,
        max_bytes=scope.size)
    report = inspect_batch(db, **options, require_all_multipart=True)
    assert report['scope_matches'] and not report['pilot_authorized']
    assert report['bytes'] == scope.size and report['objects'] == 1
    run = db.scalars(select(main.DynamicPipelineRun)).one()
    assert not main.wave_configurations.admit_run(db, run)
    assert not priority.PILOT_ENABLED
    for model in (main.Task, main.RestoreAttempt, main.TransferQueueItem):
        assert not db.scalar(select(model.id))
    return ApprovedBatch(**options, expected_fingerprint=report['scope_fingerprint'])


def test_prepare_one_file_without_dispatch(first_batch, prepared, monkeypatch):
    from dataclasses import replace
    db, _, _, submit, _, _ = first_batch
    run = db.scalars(select(main.DynamicPipelineRun)).one()
    monkeypatch.setattr(priority, 'PREPARATION_SCOPE', None)
    monkeypatch.setattr(priority, 'PREPARATION_OPERATOR_APPROVED', False)
    assert not main.wave_configurations.admit_run(db, run)
    monkeypatch.setattr(priority, 'PILOT_OPERATOR_APPROVED', True)
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', replace(prepared, expected_fingerprint='0'*64))
    assert not main.wave_configurations.admit_run(db, run)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', prepared)
    assert main.wave_configurations.admit_run(db, run)
    with pytest.raises(HTTPException):
        submit('not-permitted')


@pytest.fixture
def ready_batch(first_batch, prepared, monkeypatch):
    from app import restore_submission
    db, scope, *_ = first_batch
    settings = main.runtime_settings(db)
    def schedule():
        release_dynamic_restore_horizon(db, settings)
        db.commit()
    schedule()
    assert not db.scalar(select(main.Task.id))
    monkeypatch.setattr(priority, 'PREPARATION_SCOPE', None)
    monkeypatch.setattr(priority, 'PREPARATION_OPERATOR_APPROVED', False)
    monkeypatch.setattr(priority, 'PILOT_OPERATOR_APPROVED', True)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', prepared)
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('unexpected AWS access'))
    schedule()
    task = real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS)
    assert task and task.kind == 'PREPARE_STANDARD'
    restore_submission.submit(db, task, settings, real_worker)
    db.expire_all()
    item = db.scalars(select(main.TransferQueueItem)).one()
    assert item.state == 'READY' and item.size_bytes == scope.size
    assert not db.scalar(select(main.RestoreAttempt.id))
    assert prepared.matches_item(db, item)
    return db, db.get(main.Source, scope.source_id), item


@pytest.mark.parametrize('change', ['missing', 'downgraded'])
def test_rollback_does_not_demote_prepared_p0_to_ordinary(ready_batch, monkeypatch, change):
    from app.express_window_reservation import WindowUnavailable
    from test_restored_transfer_priority import queued
    db, source, item = ready_batch
    monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
    monkeypatch.setattr(priority, 'PILOT_OPERATOR_APPROVED', False)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', None)
    if change == 'missing':
        db.execute(priority.policies.delete())
    else:
        db.execute(priority.policies.update().values(priority=1))
    item.priority_details_json = '{}'
    db.commit()
    assert main.select_global_transfer_lane_candidate(db, {source.id}) is None
    assert real_worker._continuous_ready_item_count(db, source.id, main.utcnow()) == 0
    with pytest.raises(WindowUnavailable):
        real_worker.express_dispatch_options(db, item, source)
    _, _, _, ordinary = queued(db, 'unrelated', source=source)
    task = db.scalars(select(main.Task).where(main.Task.kind == 'TRANSFER_CONTINUOUS')).one()
    assert real_worker.claim_continuous_transfer_batch(db, source, main.runtime_settings(db), task) == [ordinary]
    assert item.state == 'READY' and not item.lease_token


def test_prepared_multipart_refuses_ungated_worker_call(ready_batch, monkeypatch):
    from unittest.mock import Mock
    from sqlalchemy.orm import sessionmaker
    db, source, item = ready_batch
    db.execute(priority.policies.delete())
    db.commit()
    monkeypatch.setattr(real_worker, 'SessionLocal', sessionmaker(bind=db.bind))
    monkeypatch.setattr(real_worker, 'worker_pause_requested', lambda: False)
    s3 = Mock()
    s3.head_object.side_effect = AssertionError('unexpected HEAD before Express admission')
    with pytest.raises(real_worker.ExpressMultipartWindowClosed, match='PILOT_SCOPE_UNVERIFIED'):
        real_worker.transfer_object(s3, 'ns', source.s3_bucket, source.destination_bucket,
                                    item.object_id, 0, False)
    assert not s3.mock_calls
    db.expire_all()
    assert db.get(main.ObjectRecord, item.object_id).state == 'RESTORED'


@pytest.mark.parametrize('change', ['extra', 'truncated', 'archive', 'wrong_size', 'wrong_key', 'changed_date'])
def test_reject_unapproved_listing(first_batch, change):
    db, scope, sample, submit, step, _ = first_batch
    entry = sample['Contents'][0]
    if change == 'extra':
        sample['Contents'].append(page('approved/other')['Contents'][0])
        sample['KeyCount'] = 2
    elif change == 'truncated':
        sample.update(IsTruncated=True, NextContinuationToken='another-page')
    elif change == 'archive':
        entry['StorageClass'] = 'DEEP_ARCHIVE'
    elif change == 'wrong_size':
        entry['Size'] -= 1
    elif change == 'wrong_key':
        entry['Key'] += '.bak'
    else:
        entry['LastModified'] += timedelta(seconds=1)
    job = step()
    assert job.state == 'FAILED'
    assert submit('after-failure') == dict(job_id=job.id, state='FAILED')
    assert not db.scalar(select(inc.items.c.job_id))
    assert not db.scalar(select(main.Wave.id))


def test_recheck_identity_after_preview(first_batch):
    db, scope, _, _, step, accept = first_batch
    assert step().state == 'PAUSED'
    accept()
    db.execute(inc.items.update().values(etag='replacement'))
    db.commit()
    assert step().state == 'FAILED'
    assert not db.scalar(select(main.Wave.id))
    assert not db.scalar(select(main.ObjectRecord.id).where(main.ObjectRecord.object_key == scope.key))


def test_first_batch_rolls_back_if_final_inspection_fails(first_batch, monkeypatch):
    from app import express_pilot_scope
    db, scope, _, submit, step, accept = first_batch
    assert step().state == 'PAUSED'
    accept()
    observed = []
    def reject(session, **kwargs):
        observed.append(session.scalar(select(main.Wave.id)))
        return {'scope_matches': False}
    monkeypatch.setattr(express_pilot_scope, 'inspect_batch', reject)
    assert step().state == 'FAILED'
    assert len(observed) == 1 and observed[0]
    assert submit('retry-rollback')['state'] == 'FAILED'
    assert not db.scalar(select(main.Wave.id))
    assert not db.scalar(select(main.DynamicPipelineRun.id))
    assert not db.scalar(select(main.ObjectRecord.id).where(main.ObjectRecord.object_key == scope.key))


def test_first_batch_has_no_other_scope_or_parallel_approval(first_batch, monkeypatch):
    db, scope, _, submit, _, _ = first_batch
    for changes in (dict(pipeline_priority=1), dict(max_bytes=scope.size-1),
                    dict(prefix_uri='s3://config-bucket/another/')):
        with pytest.raises(HTTPException):
            main.create_incremental_pipeline(scope.source_id, request_body(**changes), db)
        db.rollback()
    assert main.list_wave_configurations(scope.source_id, None, 50, db, persisted_only=True)['incremental_enabled']
    monkeypatch.setattr(priority, 'PILOT_OPERATOR_APPROVED', True)
    assert not main.list_wave_configurations(scope.source_id, None, 50, db, persisted_only=True)['incremental_enabled']
    with pytest.raises(HTTPException):
        submit('different-build')
    db.rollback()
    assert not real_worker.claim_discovery_job(db, 300)
    assert not priority.PILOT_ENABLED


def test_withdraw_preparation_after_claim(first_batch, monkeypatch):
    db, scope, _, _, _, _ = first_batch
    job = real_worker.claim_discovery_job(db, 300)
    monkeypatch.setattr(priority, 'PREPARATION_OPERATOR_APPROVED', False)
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('unexpected AWS access'))
    inc.run(db, db.get(main.Source, scope.source_id), None, job)
    assert job.state == 'READY' and not job.worker_id
    assert not real_worker.claim_discovery_job(db, 300)
    assert not db.scalar(select(inc.items.c.job_id))


def test_route_drift_before_list_never_creates_client(first_batch, monkeypatch):
    db, scope, _, _, step, _ = first_batch
    db.execute(main.Source.__table__.update().where(main.Source.id == scope.source_id)
               .values(destination_bucket='another'))
    db.commit()
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('unexpected AWS access'))
    assert step().state == 'FAILED'
    assert not db.scalar(select(inc.items.c.job_id))
