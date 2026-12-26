"""One bounded manual discovery while the transfer pilot stays off."""
from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import select

from app import express_priority as priority, incremental_pipeline as inc, main, real_worker
from app.express_pilot_scope import inspect_batch
from test_incremental_pipeline import inventory, page, request_body, session


@pytest.fixture
def first_batch(inventory, monkeypatch):
    from app.express_preparation import FirstBatch
    db, source, _ = inventory
    source.migration_project = main.MigrationProject(name='first-batch')
    db.commit()
    sample = page('approved/first')
    entry = sample['Contents'][0]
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


def test_prepare_one_file_without_dispatch(first_batch, monkeypatch):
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
    monkeypatch.setattr(priority, 'PREPARATION_SCOPE', None)
    monkeypatch.setattr(priority, 'PREPARATION_OPERATOR_APPROVED', False)
    assert not main.wave_configurations.admit_run(db, run)
    monkeypatch.setattr(priority, 'PILOT_OPERATOR_APPROVED', True)
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', ApprovedBatch(**options, expected_fingerprint='0'*64))
    assert not main.wave_configurations.admit_run(db, run)
    monkeypatch.setattr(priority, 'APPROVED_BATCH',
                        ApprovedBatch(**options, expected_fingerprint=report['scope_fingerprint']))
    assert main.wave_configurations.admit_run(db, run)
    with pytest.raises(HTTPException):
        submit('not-permitted')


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
