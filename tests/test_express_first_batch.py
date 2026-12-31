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
    from legacy_express_api import install_pause
    install_pause(monkeypatch)
    from app import host_resources
    from app.express_preparation import FirstBatch
    # Exercise source holds independently of the test runner's machine load.
    monkeypatch.setattr(real_worker.DISCOVERY_RESOURCE_PROBE, 'sample', lambda:
        host_resources.Snapshot(30 * host_resources.GIB, 12 * host_resources.GIB, 0, 0))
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
    sample.update(Name=scope.bucket, Prefix=scope.prefix, MaxKeys=2)
    assert not priority.PILOT_ENABLED and priority.APPROVED_BATCH is None
    assert priority.PREPARATION_SCOPE is None and not priority.PREPARATION_OPERATOR_APPROVED
    from app import express_first_file
    import json
    proposal = express_first_file.parse_candidate(json.dumps(dict(
        project_id=scope.project_id, source_id=scope.source_id, bucket=scope.bucket,
        prefix_uri=request_body().prefix_uri, key=entry['Key'], size_bytes=entry['Size'],
        etag=entry['ETag'], storage_class=entry['StorageClass'],
        last_modified=entry['LastModified'].isoformat(), destination_bucket='target',
        destination_prefix='')).encode())
    assert express_first_file.inspect_candidate(db, proposal)['candidate_fingerprint'] == scope.request_id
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
        max_bytes=scope.size, expected_candidate=scope.request_id)
    report = inspect_batch(db, **options, require_all_multipart=True)
    assert report['scope_matches'] and report['first_file_checked'] and not report['pilot_authorized']
    from app.express_sample_contract import observation_tag
    assert report['observation_tag'] == observation_tag(scope.request_id, scope.size)
    assert scope.request_id not in str(report)
    assert report['bytes'] == scope.size and report['objects'] == 1
    run = db.scalars(select(main.DynamicPipelineRun)).one()
    assert not main.wave_configurations.admit_run(db, run)
    assert not priority.PILOT_ENABLED
    for model in (main.Task, main.RestoreAttempt, main.TransferQueueItem):
        assert not db.scalar(select(model.id))
    return ApprovedBatch(**options, expected_fingerprint=report['scope_fingerprint'])


def test_destination_ownership_invalidates_frozen_scope(first_batch, prepared):
    from dataclasses import asdict
    db, scope, *_ = first_batch
    assert prepared.matches(db)
    peer = main.Source(name='new-owner', s3_bucket='other', aws_region='us-east-1',
                       destination_bucket=scope.destination, destination_prefix='nested')
    db.add(peer)
    db.commit()
    result = inspect_batch(db, **asdict(prepared))
    assert result['reason'] == 'DESTINATION_CONFLICT' and not result['scope_matches']
    assert peer.name not in str(result) and scope.key not in str(result)
    assert not prepared.matches(db)
    assert not db.scalar(select(main.TransferQueueItem.id))


def test_destination_conflict_invalidates_frozen_scope(first_batch, prepared):
    from dataclasses import asdict
    db, scope, *_ = first_batch
    assert prepared.matches(db)
    db.add(main.ObjectRecord(source_id=scope.source_id, object_key='/' + scope.key,
        destination_object_key=scope.key, size_bytes=42, storage_class='STANDARD'))
    db.commit()
    result = inspect_batch(db, **asdict(prepared))
    assert result['reason'] == 'DESTINATION_CONFLICT' and not result['scope_matches']
    assert scope.key not in str(result) and 'observation_tag' not in result
    assert not prepared.matches(db)
    assert not db.scalar(select(main.TransferQueueItem.id))


def test_observe_prepared_file_after_restart(first_batch, prepared, monkeypatch):
    from dataclasses import asdict
    from app import maintenance

    db, scope, *_ = first_batch
    options = asdict(prepared)
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('Unexpected listing'))

    def inspect(**changes):
        return inspect_batch(db, **(options | changes), require_unstarted=True)

    assert inspect()['reason'] == 'NOT_OBSERVER_BUILD'
    monkeypatch.setattr(priority, 'PREPARATION_SCOPE', None)
    monkeypatch.setattr(priority, 'PREPARATION_OPERATOR_APPROVED', False)
    report = inspect()
    assert report['scope_matches'] and report['unstarted_checked'] and report['first_file_checked']
    assert not report['pilot_authorized'] and not report['preparation_authorized']
    assert report['scope_fingerprint'] == prepared.expected_fingerprint
    assert not inspect(expected_fingerprint='0'*64)['scope_matches']
    for key in ('expected_fingerprint', 'expected_candidate'):
        with pytest.raises(ValueError):
            inspect(**{key: None})
    obj = db.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == scope.key))
    wave = db.get(main.Wave, obj.wave_id)
    source = db.get(main.Source, scope.source_id)
    for row, field, value in (
            (obj, 'multipart_upload_marker', 'a'*32), (obj, 'transfer_progress_bytes', 10),
            (obj, 'delivery_integrity_status', 'OCI_ACCEPTED'), (obj, 'state', 'TRANSFERRED'),
            (obj, 'delivery_integrity_algorithm', 'SHA256_MULTIPART'),
            (wave, 'status', 'PAUSED'), (source, 'continuous_transfer_drain_requested', True),
            (wave, 'restore_reapproval_required', True), (wave, 'active_transfer_workers', 1),
            (wave, 'manifest_key', 'unconfirmed'), (source, 'status', 'PAUSED'),
            (source.migration_project, 'status', 'PAUSED')):
        old = getattr(row, field)
        setattr(row, field, value)
        db.flush()
        rejected = inspect()
        assert not rejected['scope_matches'] and 'scope_fingerprint' not in rejected, field
        setattr(row, field, old)
        db.flush()
    for other in (
            main.Task(wave_id=wave.id, kind='PREPARE_STANDARD', state='READY'),
            main.MultipartCheckpointPart(object_id=obj.id, part_number=1, size_bytes=5,
                                         etag='part', checksum_sha256='checksum'),
            main.TransferQueueItem(id=128, source_id=source.id, object_id=obj.id, wave_id=wave.id,
                                   size_bytes=obj.size_bytes, state='READY'),
            main.DynamicPipelineRun(source_id=source.id, status='SCHEDULED')):
        with db.begin_nested() as nested:
            db.add(other)
            db.flush()
            assert not inspect()['scope_matches']
            nested.rollback()
    assert inspect() == report
    db.execute(maintenance.control.update().values(active=True))
    assert inspect()['reason'] == 'MAINTENANCE_OR_UNKNOWN'
    assert not db.scalar(select(main.TransferQueueItem.id))


def test_prepared_scope_cli_repeats_observation_without_listing(first_batch, prepared, monkeypatch, capsys, tmp_path):
    import json
    import sys
    import subprocess
    from io import BytesIO
    from pathlib import Path
    from zipfile import ZipFile
    from sqlalchemy import event
    from sqlalchemy.orm import sessionmaker
    from app import express_pilot_scope, express_shadow, runtime_context

    db, scope, *_ = first_batch
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Read-only PostgreSQL scope and observer transaction')
    db.commit()
    monkeypatch.setattr(priority, 'PREPARATION_SCOPE', None)
    monkeypatch.setattr(priority, 'PREPARATION_OPERATOR_APPROVED', False)
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('No listing'))
    monkeypatch.setattr(main, 'SessionLocal', sessionmaker(bind=db.bind))
    monkeypatch.setattr(main, 'engine', db.bind)
    boot = '12345678-1234-4567-89ab-123456789abc'
    for module in (express_shadow, runtime_context):
        monkeypatch.setattr(module, 'RAIJIN_BUILD_REVISION', 'a'*40)
        monkeypatch.setattr(module, 'boot_identity', lambda: boot)
    queries = []

    def capture(conn, cursor, statement, *_):
        queries.append(' '.join(statement.lower().split()))

    def inspect():
        monkeypatch.setattr(sys, 'argv', ['scope', '--job-id', str(prepared.job_id),
            '--source-id', str(scope.source_id), '--project-id', str(scope.project_id),
            '--prefix', scope.prefix, '--destination', scope.destination, '--route', scope.route,
            '--max-objects', '1', '--max-bytes', str(scope.size), '--expected-candidate', scope.request_id,
            '--expected-fingerprint', prepared.expected_fingerprint, '--require-unstarted'])
        queries.clear()
        assert express_pilot_scope.run() == 0
        assert queries[0] == 'set transaction isolation level repeatable read read only'
        assert all(q.startswith(('set ', 'select ')) for q in queries)
        return capsys.readouterr().out

    event.listen(db.bind, 'before_cursor_execute', capture)
    try:
        checked = inspect()
        monkeypatch.setattr(sys, 'argv', ['shadow', '--prepared-scope', '--explain'])
        monkeypatch.setattr(sys, 'stdin', SimpleNamespace(buffer=BytesIO(checked.encode())))
        queries.clear()
        express_shadow.main()
        observed = capsys.readouterr().out
        assert queries[0] == 'set transaction isolation level repeatable read read only'
        reads = [q for q in queries if q.startswith('select ')]
        assert len(reads) == 4
        assert all('express_dispatch_control' in query for query in (reads[0], reads[-1]))
        candidate = json.loads(observed)['diagnostics']['candidate_file']
        assert candidate['size_bytes'] == scope.size
        assert scope.request_id not in observed and prepared.expected_fingerprint not in observed
        assert scope.key not in observed and scope.key not in checked
        final = inspect()
    finally:
        event.remove(db.bind, 'before_cursor_execute', capture)

    observer, bundle, after = (tmp_path/name for name in ('observer.json', 'bundle.zip', 'after.json'))
    observer.write_text(observed)
    after.write_text(final)
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision='a'*40, boot_id=boot,
            express_pilot_enabled=False, express_preparation_enabled=False,
            express_grants=json.loads(observed)['express_grants']['end'])))
    script = Path(__file__).resolve().parents[1]/'scripts/express-pilot-evidence.py'
    result = subprocess.run([sys.executable, str(script), str(observer), str(bundle),
                             '--express-only', '--candidate-scope', str(after)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    review = json.loads(result.stdout)
    assert review['candidate_scope']['prepared_scope_matches']
    assert 'persisted_preparation_grant' not in review['operational_checklist']
    assert 'persisted_dispatch_grant' not in review['operational_checklist']
    assert 'multipart_reservation' not in review['operational_checklist']
    assert not review['pilot_authorized'] and 'SHORT_OBSERVER_SAMPLE' in review['observer']['gaps']
    assert candidate['prepared_scope_tag'] not in result.stdout
    assert not db.scalar(select(main.Task.id)) and not db.scalar(select(main.TransferQueueItem.id))


def test_frozen_approval_rejects_changed_preparation_request(first_batch, prepared):
    from dataclasses import asdict, replace
    db, scope, *_ = first_batch
    assert prepared.matches(db)
    assert not replace(prepared, expected_candidate=None).matches(db)
    job = db.get(main.DiscoveryJob, prepared.job_id)
    job.checkpoint_pages_completed = 2
    db.commit()
    assert not prepared.matches(db)
    job.checkpoint_pages_completed = 1
    db.commit()
    obj = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.object_key == scope.key)).one()
    options = asdict(prepared)
    options.pop('expected_fingerprint')
    obj.etag = '"' + scope.etag
    db.commit()
    assert inspect_batch(db, **options)['reason'] == 'LISTING_IDENTITY_MISMATCH'
    obj.etag = 'replacement'
    db.execute(inc.items.update().where(inc.items.c.job_id == job.id).values(etag='replacement'))
    db.commit()
    # Even with both local copies of the ETag changed, a fresh inspection
    # must not issue a fingerprint for this same-size replacement.
    rejected = inspect_batch(db, **options)
    assert rejected['reason'] == 'FIRST_FILE_IDENTITY_MISMATCH'
    assert 'scope_fingerprint' not in rejected
    obj.etag = scope.etag
    db.execute(inc.items.update().where(inc.items.c.job_id == job.id).values(etag=scope.etag))
    db.commit()
    assert prepared.matches(db)
    db.execute(inc.items.insert().values(job_id=job.id, object_key='approved/second', size_bytes=0,
        etag='other', last_modified=scope.modified, storage_class='STANDARD', state='FOLDER_MARKER'))
    db.commit()
    assert not prepared.matches(db)
    db.execute(inc.items.delete().where(inc.items.c.object_key == 'approved/second'))
    db.commit()
    assert prepared.matches(db)
    db.execute(inc.batches.update().where(inc.batches.c.job_id == prepared.job_id)
               .values(request_id='0' * 64))
    db.commit()
    assert not prepared.matches(db)


def test_prepare_one_file_without_dispatch(first_batch, prepared, monkeypatch):
    from dataclasses import replace
    db, _, _, submit, _, _ = first_batch
    run = db.scalars(select(main.DynamicPipelineRun)).one()
    monkeypatch.setattr(priority, 'PREPARATION_SCOPE', None)
    monkeypatch.setattr(priority, 'PREPARATION_OPERATOR_APPROVED', False)
    assert not main.wave_configurations.admit_run(db, run)
    monkeypatch.setattr(priority, 'PILOT_OPERATOR_APPROVED', True)
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    from express_test_grant import grant_dispatch
    grant_dispatch(monkeypatch)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', replace(prepared, expected_fingerprint='0'*64))
    assert not main.wave_configurations.admit_run(db, run)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', prepared)
    assert main.wave_configurations.admit_run(db, run)
    with pytest.raises(HTTPException):
        submit('not-permitted')


@pytest.fixture
def scheduled_batch(first_batch, prepared, monkeypatch):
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
    from express_test_grant import grant_dispatch
    grant_dispatch(monkeypatch)
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('unexpected AWS access'))
    schedule()
    task = db.scalars(select(main.Task)).one()
    assert task.kind == 'PREPARE_STANDARD' and task.state == 'READY'
    return db, settings, task


@pytest.fixture
def ready_batch(first_batch, prepared, scheduled_batch):
    from app import restore_submission
    db, scope, *_ = first_batch
    db, settings, _ = scheduled_batch
    task = real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS)
    assert task and task.kind == 'PREPARE_STANDARD'
    restore_submission.submit(db, task, settings, real_worker)
    db.expire_all()
    item = db.scalars(select(main.TransferQueueItem)).one()
    assert item.state == 'READY' and item.size_bytes == scope.size
    assert not db.scalar(select(main.RestoreAttempt.id))
    assert prepared.matches_item(db, item)
    return db, db.get(main.Source, scope.source_id), item


def test_route_drift_skips_standard_preparation_before_poll_selection(scheduled_batch, prepared):
    db, _, task = scheduled_batch
    source = db.get(main.Source, prepared.source_id)
    task.available_at = main.utcnow() - timedelta(minutes=2)
    source.destination_prefix = 'changed/'
    poll = main.Task(wave=main.Wave(source=source, name='already-submitted', max_bytes=100,
        restore_days=3, restore_tier='BULK', status='RESTORING'), kind='POLL_RESTORE')
    db.add(poll)
    db.commit()
    assert not prepared.matches(db)
    assert real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS) == poll
    assert task.state == 'READY' and not task.attempts and not task.worker_id
    assert not db.scalar(select(main.TransferQueueItem.id))
    source.destination_prefix = prepared.route
    db.commit()
    assert real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS) == task
    assert not db.scalar(select(main.RestoreAttempt.id))


def test_changed_approved_route_preserves_ordinary_dispatch_page(ready_batch, prepared):
    from test_restored_transfer_priority import queued

    db, source, item = ready_batch
    task = db.scalars(select(main.Task).where(main.Task.kind == 'TRANSFER_CONTINUOUS')).one()
    task.available_at = main.utcnow() - timedelta(minutes=2)
    db.add_all(main.Task(wave_id=item.wave_id, kind=task.kind, available_at=task.available_at) for _ in range(63))
    source.destination_bucket = 'other-destination'
    peer, wave, _, normal = queued(db, 'ordinary')
    db.add(main.Task(wave_id=wave.id, kind=task.kind))
    db.commit()
    assert not prepared.matches_item(db, item)
    claimed = real_worker.claim_task(db, 300, frozenset({task.kind}))
    assert claimed and claimed.wave_id == wave.id
    assert real_worker._continuous_global_ready_item_count(db, main.utcnow()) == 1
    assert real_worker.claim_continuous_transfer_batch(db, peer, main.runtime_settings(db), claimed) == [normal]
    assert not task.attempts and not item.attempts and not item.lease_token
    assert item.state == 'READY' and not db.scalar(select(main.RestoreAttempt.id))
    source.destination_bucket = prepared.destination
    db.commit()
    assert prepared.matches_item(db, item)
    assert real_worker._continuous_ready_item_count(db, source.id, main.utcnow()) == 1


def test_dispatch_route_requires_literal_source_scope_and_frozen_selection(ready_batch):
    db, source, item = ready_batch
    run = db.get(main.DynamicPipelineRun, db.get(main.Wave, item.wave_id).pipeline_run_id)

    def ready():
        db.flush()
        return real_worker._continuous_ready_item_count(db, source.id, main.utcnow())

    assert ready() == 1
    for owner, field, changed in ((source, 's3_bucket', 'other-bucket'),
                                  (source, 's3_prefix', 'another/'),
                                  (run, 'selection_prefix', 'another/'),
                                  (run, 'selection_storage_class', 'GLACIER')):
        setattr(owner, field, changed)
        assert ready() == 0, field
        db.rollback()
    for field in ('prefix', 'bucket', 'destination', 'route'):
        db.execute(priority.policies.update().where(priority.policies.c.wave_id == item.wave_id)
                   .values({field: 'changed'}))
        assert ready() == 0, field
        db.rollback()
    # Configured prefixes replace the legacy whole-bucket scope.
    for prefix in ('Approved/', 'a_proved/', 'ap%/', 'approved/narrower/'):
        db.add(main.SourcePrefix(source_id=source.id, prefix=prefix))
    assert ready() == 0
    db.add(main.SourcePrefix(source_id=source.id, prefix='approved/'))
    assert ready() == 1


def test_locked_express_resume_does_not_block_ordinary_claim(ready_batch, monkeypatch):
    from sqlalchemy import text
    from sqlalchemy.orm import sessionmaker
    from test_express_priority import snapshot
    from test_restored_transfer_priority import queued

    db, source, item = ready_batch
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('requires PostgreSQL row locks')
    _, _, _, peer = queued(db, 'ordinary', source=source)
    obj = db.get(main.ObjectRecord, item.object_id)
    obj.multipart_upload_id, obj.multipart_upload_marker = 'checkpoint', 'marker'
    obj.multipart_part_size = 64 * 1024**2
    item.state = 'MULTIPART_RESUME'
    item.decision_reason = 'Durable OCI multipart checkpoint ready to resume'
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=2, effective_worker_cap=2))
    task = db.scalars(select(main.Task).where(main.Task.kind == 'TRANSFER_CONTINUOUS')).one()
    task.state = 'RUNNING'
    db.commit()
    point = snapshot(main.utcnow())
    monkeypatch.setattr(priority, 'published', lambda *_, **__: point)
    sessions = sessionmaker(bind=db.bind)
    # Reproduce an uncommitted checkpoint owner, including the cold priority
    # refresh that precedes the dispatcher's SKIP LOCKED candidate query.
    with sessions.begin() as owner:
        owner.get(main.TransferQueueItem, item.id, with_for_update=True)
        db.execute(text("SET LOCAL lock_timeout = '1s'"))
        assert real_worker.claim_continuous_transfer_batch(
            db, source, main.runtime_settings(db), task, max_items=1) == [peer]
        db.commit()
    db.refresh(item)
    assert item.state == 'MULTIPART_RESUME' and not item.attempts and not item.lease_token
    assert item.decision_reason == 'Durable OCI multipart checkpoint ready to resume'
    assert real_worker.claim_continuous_transfer_batch(
        db, source, main.runtime_settings(db), task, max_items=1) == [item]
    db.commit()
    db.refresh(obj)
    assert obj.multipart_upload_id == 'checkpoint'
    db.refresh(peer)
    assert item.attempts == peer.attempts == 1 and item.lease_token and peer.lease_token
    assert item.lease_token != peer.lease_token and item.dispatch_batch_id != peer.dispatch_batch_id
    assert not db.scalar(select(main.RestoreAttempt.id))


@pytest.mark.parametrize('mode', ['disabled', 'another-batch', 'legacy'])
def test_pending_standard_task_does_not_bypass_rollback(scheduled_batch, prepared, monkeypatch, mode):
    from dataclasses import replace
    db, _, pending = scheduled_batch
    if mode == 'another-batch':
        monkeypatch.setattr(priority, 'APPROVED_BATCH', replace(prepared, job_id=prepared.job_id + 1))
    elif mode == 'disabled':
        monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
        monkeypatch.setattr(priority, 'APPROVED_BATCH', None)
        db.execute(priority.policies.delete())
    wave = main.Wave(source_id=prepared.source_id, name='accepted', max_bytes=100,
                     restore_days=3, restore_tier='BULK', status='RESTORING')
    poll = main.Task(wave=wave, kind='POLL_RESTORE')
    db.add(poll)
    db.commit()
    if mode == 'legacy':
        result = main.claim_task(main.ClaimRequest(worker_id='legacy'), db)
        assert result['task_id'] == poll.id
    else:
        assert real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS) == poll
    db.refresh(pending)
    assert pending.state == 'READY' and pending.attempts == 0 and not pending.worker_id
    assert not db.scalar(select(main.TransferQueueItem.id))


def test_operator_pause_parks_claimed_standard_preparation(scheduled_batch, prepared):
    from app import restore_submission

    db, settings, task = scheduled_batch
    def claim():
        return real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS)
    assert claim() == task
    wave_id = task.wave_id
    main.pause_wave(wave_id, db)
    with pytest.raises(restore_submission.SubmissionHeld) as held:
        restore_submission.submit(db, task, settings, real_worker)
    restore_submission.release_submission_held(db, task, real_worker, held.value)
    db.expire_all()
    assert task.state == 'READY' and not task.worker_id and not task.attempts
    assert not task.failure_count and not task.lease_expires_at
    task.available_at = main.utcnow()
    db.commit()
    assert claim() is None
    assert main.resume_wave(wave_id, db)['status'] == 'RESTORE_SCHEDULED'
    assert claim() == task
    restore_submission.submit(db, task, settings, real_worker)
    assert db.scalars(select(main.TransferQueueItem)).one().state == 'READY'
    assert not db.scalar(select(main.RestoreAttempt.id))


def test_operator_pause_allows_reclaim_only_after_lost_preparation_lease_expires(scheduled_batch):
    db, settings, task = scheduled_batch
    kinds = real_worker.RAIKOU_RESTORE_TASK_KINDS
    assert real_worker.claim_task(db, 300, kinds) == task
    main.pause_wave(task.wave_id, db)
    with pytest.raises(HTTPException):
        main.resume_wave(task.wave_id, db)
    db.rollback()
    task.lease_expires_at = main.utcnow() - timedelta(seconds=1)
    db.commit()
    assert real_worker.claim_task(db, 300, kinds) is None
    assert main.resume_wave(task.wave_id, db)['status'] == 'RESTORE_SCHEDULED'
    assert real_worker.claim_task(db, 300, kinds) == task
    assert not db.scalar(select(main.RestoreAttempt.id))


def test_operator_pause_survives_stale_dispatcher_reconciliation(ready_batch):
    from sqlalchemy.orm import Session

    db, source, item = ready_batch
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Two independent sessions require PostgreSQL')
    wave = db.get(main.Wave, item.wave_id)
    wave.status = 'TRANSFERRING'
    db.commit()
    assert wave.status == 'TRANSFERRING'
    with Session(db.bind) as operator:
        assert main.pause_wave(wave.id, operator)['status'] == 'PAUSED'
    assert wave.status == 'TRANSFERRING'
    real_worker.reconcile_continuous_source_waves(db, source)
    db.commit()
    db.refresh(wave)
    assert wave.status == 'PAUSED'
    assert main.resume_wave(wave.id, db)['status'] == 'TRANSFERRING'


@pytest.mark.parametrize('state', ['MULTIPART_RESUME', 'RETRY_WAIT'])
def test_operator_pause_preserves_copy_checkpoint(ready_batch, prepared, state, monkeypatch):
    db, source, item = ready_batch
    wave = db.get(main.Wave, item.wave_id)
    obj = db.get(main.ObjectRecord, item.object_id)
    wave.status = 'TRANSFER_DRAINING'
    item.state, item.attempts = state, 2
    if state == 'RETRY_WAIT':
        item.retry_at = main.utcnow() + timedelta(hours=1)
    obj.multipart_upload_id, obj.multipart_upload_marker = 'parked', 'marker'
    obj.multipart_part_size = obj.transfer_progress_bytes = 64 * 1024**2
    db.commit()
    db.expire_all()
    before = (item.id, item.state, item.attempts, item.retry_at, obj.multipart_upload_id,
              obj.multipart_upload_marker, obj.multipart_part_size, obj.transfer_progress_bytes)
    tasks = db.execute(select(main.Task.id, main.Task.state)).all()
    for _ in range(2):
        assert main.pause_wave(wave.id, db)['status'] == 'PAUSED'
    real_worker.reconcile_continuous_source_waves(db, source)
    run = db.get(main.DynamicPipelineRun, wave.pipeline_run_id)
    assert main.refresh_dynamic_pipeline_run(db, run) in ('IN_PROGRESS', 'SCHEDULED')
    db.commit()
    assert item.state == state and wave.status == 'PAUSED'
    project = source.migration_project
    project.status = 'PAUSED'
    db.commit()
    main.resume_migration_project(project.id, db)
    assert wave.status == 'PAUSED'
    version = obj.version_id
    obj.version_id = 'unexpected-version'
    db.commit()
    with pytest.raises(HTTPException) as error:
        main.resume_wave(wave.id, db)
    assert error.value.headers['X-Raijin-Error-Code'] == 'EXPRESS_WAVE_HELD'
    assert wave.status == 'PAUSED'
    obj.version_id = version
    db.commit()
    monkeypatch.setattr(priority, 'dispatch_revision', lambda *a, **kw: None)
    assert main.resume_wave(wave.id, db)['status'] == 'TRANSFER_DRAINING'
    db.expire_all()
    assert before == (item.id, item.state, item.attempts, item.retry_at, obj.multipart_upload_id,
                      obj.multipart_upload_marker, obj.multipart_part_size, obj.transfer_progress_bytes)
    assert db.execute(select(main.Task.id, main.Task.state)).all() == tasks
    assert not db.scalar(select(main.TransferQueueItem.id).where(priority.dispatchable(main.TransferQueueItem, db)))
    assert not db.scalar(select(main.RestoreAttempt.id))
    wave.status = 'PAUSED'
    db.commit()
    with pytest.raises(HTTPException):
        main.resume_wave(wave.id, db)


@pytest.mark.parametrize('hold', ['paused_source', 'archived_project', 'paused_project', 'paused_run'])
def test_inactive_owner_parks_standard_preparation(scheduled_batch, prepared, hold):
    from app import restore_submission
    db, settings, task = scheduled_batch
    source = db.get(main.Source, prepared.source_id)
    run = db.scalars(select(main.DynamicPipelineRun)).one()
    owner = {'paused_run': run, 'paused_source': source}.get(hold, source.migration_project)
    field, value = ('archived_at', main.utcnow()) if hold == 'archived_project' else ('status', 'PAUSED')
    previous = getattr(owner, field)

    def set_hold(active):
        setattr(owner, field, value if active else previous)
        db.commit()

    def claim():
        return real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS)

    set_hold(True)
    assert not main.wave_configurations.admit_run(db, run)
    assert claim() is None
    set_hold(False)
    assert main.wave_configurations.admit_run(db, run)
    assert claim() == task
    set_hold(True)
    with pytest.raises(restore_submission.SubmissionHeld) as held:
        restore_submission.submit(db, task, settings, real_worker)
    restore_submission.release_submission_held(db, task, real_worker, held.value)
    db.expire_all()
    assert task.state == 'READY' and not task.attempts and not task.worker_id and not task.failure_count
    assert not db.scalar(select(main.TransferQueueItem.id))
    task.available_at = main.utcnow()
    set_hold(False)
    assert claim() == task
    restore_submission.submit(db, task, settings, real_worker)
    item = db.scalars(select(main.TransferQueueItem)).one()
    assert item.state == 'READY' and not db.scalar(select(main.RestoreAttempt.id))
    dispatchable = select(main.TransferQueueItem.id).where(priority.dispatchable(main.TransferQueueItem, db))
    assert db.scalar(dispatchable) == item.id
    set_hold(True)
    assert db.scalar(dispatchable) is None
    set_hold(False)
    assert db.scalar(dispatchable) == item.id


@pytest.mark.parametrize('boundary', ['before-work', 'after-page', 'before-enqueue', 'pause-before-enqueue',
                                     'owner-lost-before-enqueue', 'run-paused-before-enqueue',
                                     'reapproval-before-enqueue'])
def test_sei_rechecks_approval_after_claim(scheduled_batch, prepared, monkeypatch, boundary):
    from dataclasses import replace
    from app import restore_submission, restore_submission_state as store
    db, settings, task = scheduled_batch
    assert real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS) == task
    saved = []
    run_owner = db.execute(select(inc.run_owners)).mappings().one()
    run = db.get(main.DynamicPipelineRun, run_owner.run_id)
    run_status = run.status
    save = restore_submission._save
    def save_page(session, owner, context, progress, worker):
        save(session, owner, context, progress, worker)
        if ((boundary == 'after-page' and progress['phase'] == 'PREPARE')
                or (boundary.endswith('before-enqueue') and progress['phase'] == 'DIRECT')) and progress['cursor']:
            saved.append(db.scalar(select(store.preparations.c.progress_json)))
            if boundary == 'owner-lost-before-enqueue':
                with db.bind.begin() as other:
                    other.execute(inc.run_owners.delete().where(inc.run_owners.c.run_id == run_owner.run_id))
                return
            if boundary == 'reapproval-before-enqueue':
                with db.bind.begin() as other:
                    other.execute(main.Wave.__table__.update().where(
                        main.Wave.id == task.wave_id).values(restore_reapproval_required=True))
                return
            if boundary == 'run-paused-before-enqueue':
                with db.bind.begin() as other:
                    other.execute(main.DynamicPipelineRun.__table__.update().where(
                        main.DynamicPipelineRun.id == run_owner.run_id).values(status='PAUSED'))
                return
            if boundary == 'pause-before-enqueue':
                from sqlalchemy import update
                with db.bind.begin() as other:
                    other.execute(update(main.Source).where(main.Source.id == prepared.source_id).values(status='PAUSED'))
                return
            monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
            monkeypatch.setattr(priority, 'APPROVED_BATCH', None)
    monkeypatch.setattr(restore_submission, '_save', save_page)
    if boundary == 'before-work':
        monkeypatch.setattr(priority, 'APPROVED_BATCH', replace(prepared, expected_fingerprint='0'*64))
    original_status = db.get(main.Source, prepared.source_id).status
    with pytest.raises(restore_submission.SubmissionHeld) as held:
        restore_submission.submit(db, task, settings, real_worker)
    restore_submission.release_submission_held(db, task, real_worker, held.value)
    db.expire_all()
    assert task.state == 'READY' and not task.attempts and not task.worker_id and not task.failure_count
    if boundary == 'pause-before-enqueue':
        db.get(main.Source, prepared.source_id).status = original_status
    if boundary == 'run-paused-before-enqueue':
        run.status = run_status
    if boundary == 'reapproval-before-enqueue':
        task.available_at = main.utcnow()
        db.commit()
        assert real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS) is None
        db.get(main.Wave, task.wave_id).restore_reapproval_required = False
    if boundary == 'owner-lost-before-enqueue':
        db.execute(inc.run_owners.insert().values(**run_owner))
    if boundary == 'before-work':
        assert not db.scalar(select(store.preparations.c.task_id))
    else:
        assert saved == [db.scalar(select(store.preparations.c.progress_json))]
    assert not db.scalar(select(main.TransferQueueItem.id))
    assert not db.scalar(select(main.RestoreAttempt.id))
    monkeypatch.setattr(restore_submission, '_save', save)
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', prepared)
    task.available_at = main.utcnow()
    db.commit()
    assert real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS) == task
    restore_submission.submit(db, task, settings, real_worker)
    assert db.scalars(select(main.TransferQueueItem)).one().state == 'READY'
    assert not db.scalar(select(main.RestoreAttempt.id))


def test_sei_reclaims_interrupted_standard_only_to_park_on_rollback(scheduled_batch, prepared, monkeypatch):
    from contextlib import nullcontext
    from sqlalchemy.orm import sessionmaker
    from app import restore_execution, restore_submission, restore_submission_state as store
    db, settings, task = scheduled_batch
    assert real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS) == task
    save = restore_submission._save
    class Interrupted(BaseException):
        pass
    def interrupt(*args):
        save(*args)
        raise Interrupted
    with monkeypatch.context() as stopped:
        stopped.setattr(restore_submission, '_save', interrupt)
        with pytest.raises(Interrupted):
            restore_submission.submit(db, task, settings, real_worker)
    query = select(store.preparations.c.progress_json)
    checkpoint = db.scalars(query).one()
    task.worker_id = 'previous-sei'
    task.lease_expires_at = main.utcnow() - timedelta(seconds=5)
    attempts = task.attempts
    db.commit()
    monkeypatch.setattr(restore_execution, 'SessionLocal', sessionmaker(bind=db.bind, expire_on_commit=False))
    monkeypatch.setattr(real_worker, 'task_lease_heartbeat', lambda *_: nullcontext())
    monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', None)
    restore_execution.run_once()
    db.expire_all()
    assert task.state == 'READY' and task.attempts == attempts and task.failure_count == 0
    assert not task.worker_id and not task.lease_expires_at and task.error == 'PILOT_SCOPE_UNVERIFIED'
    assert db.scalars(query).one() == checkpoint
    assert not db.scalar(select(main.TransferQueueItem.id))
    task.available_at = main.utcnow()
    db.commit()
    restore_execution.run_once()
    db.expire_all()
    assert task.state == 'READY' and task.attempts == attempts and db.scalars(query).one() == checkpoint
    db.commit()
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', prepared)
    restore_execution.run_once()
    db.expire_all()
    assert task.state == 'SUCCEEDED' and task.attempts == attempts + 1
    assert db.scalars(select(main.TransferQueueItem)).one().state == 'READY'
    assert not db.scalar(select(main.RestoreAttempt.id))


def test_frozen_p0_cannot_fall_back_to_batch_restore(scheduled_batch):
    from app import restore_submission
    db, settings, task = scheduled_batch
    task.kind = 'SUBMIT_BATCH_RESTORE'
    task.wave.creation_configuration_id = None
    db.execute(priority.policies.delete())
    db.commit()
    assert real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS) == task
    with pytest.raises(real_worker.RestoreSubmissionError, match='Express waves cannot request restore'):
        restore_submission.submit(db, task, settings, real_worker)
    assert not db.scalar(select(main.RestoreAttempt.id))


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


@pytest.mark.parametrize('missing', ['policy', 'batch'])
def test_expired_queue_metadata_never_requests_express_restore(ready_batch, monkeypatch, missing):
    from app import express_decisions
    db, source, item = ready_batch
    monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
    db.execute((priority.policies if missing == 'policy' else inc.batch_runs).delete())
    now = main.utcnow()
    item.restore_expires_at = now - timedelta(seconds=1)
    db.commit()
    main.refresh_transfer_queue_priorities(db, source.id, now=now)
    db.commit()
    db.expire_all()
    wave = db.get(main.Wave, item.wave_id)
    obj = db.get(main.ObjectRecord, item.object_id)
    assert not wave.restore_reapproval_required and wave.status != 'RESTORE_REAPPROVAL_REQUIRED'
    assert item.state == 'READY' and obj.state == 'RESTORED'
    assert main.utc_timestamp(item.restore_expires_at) == now - timedelta(seconds=1)
    assert not db.scalar(select(main.RestoreAttempt.id))
    assert express_decisions.latest(db, [wave.id])[wave.id]['reason'] == 'STANDARD_SOURCE_MISMATCH'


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


@pytest.mark.parametrize('change', [
    {'MaxKeys': 1}, {'MaxKeys': 2.0}, {'KeyCount': True}, {'Prefix': None},
    {'StartAfter': 'approved/a'}, {'ContinuationToken': 'cursor'}, {'NextContinuationToken': ''},
    {'Delimiter': '/'}, {'CommonPrefixes': [{'Prefix': 'approved/group/'}]},
])
def test_first_page_rejects_filtered_or_ambiguous_results(change):
    request = dict(Bucket='source', Prefix='approved/', MaxKeys=2)
    response = dict(Name='source', Prefix='approved/', MaxKeys=2, **page('approved/first'))
    inc._verify_first_page(response, request)
    with pytest.raises(ValueError, match='First batch listing'):
        inc._verify_first_page(response | change, request)


@pytest.mark.parametrize('change', ['extra', 'truncated', 'archive', 'wrong_size', 'wrong_key', 'changed_date',
                                    'malformed_etag', 'other_bucket', 'other_prefix', 'missing_scope', 'restore_status'])
def test_reject_unapproved_listing(first_batch, change):
    db, scope, sample, submit, step, _ = first_batch
    entry = sample['Contents'][0]
    if change == 'restore_status':
        entry['RestoreStatus'] = {'IsRestoreInProgress': False, 'RestoreExpiryDate': main.utcnow()}
    elif change == 'other_bucket':
        sample['Name'] = 'unexpected-bucket'
    elif change == 'other_prefix':
        sample['Prefix'] = 'unexpected-prefix/'
    elif change == 'missing_scope':
        del sample['Name']
    elif change == 'extra':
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
    elif change == 'malformed_etag':
        entry['ETag'] += '"'
    else:
        entry['LastModified'] += timedelta(seconds=1)
    job = step()
    assert job.state == 'FAILED'
    assert job.checkpoint_pages_completed == job.checkpoint_objects_observed == 0
    assert 'unexpected-' not in job.error
    assert submit('after-failure') == dict(job_id=job.id, state='FAILED')
    assert not db.scalar(select(inc.items.c.job_id))
    assert not db.scalar(select(main.Wave.id))


@pytest.mark.parametrize('evidence', ['marker', 'upload', 'part', 'legacy', 'progress', 'clean',
                                      'multipart-time', 'receipt'])
def test_first_batch_does_not_adopt_unowned_transfer_evidence(first_batch, evidence):
    db, scope, _, _, step, accept = first_batch
    assert step().state == 'PAUSED'
    accept()
    obj = main.ObjectRecord(source_id=scope.source_id, object_key=scope.key,
        destination_object_key=scope.key, size_bytes=scope.size, storage_class='STANDARD',
        etag=scope.etag, last_modified=scope.modified)
    db.add(obj)
    db.flush()
    if evidence == 'marker':
        obj.multipart_upload_marker = 'a' * 32
    elif evidence == 'upload':
        obj.multipart_upload_id = 'private-id'
    elif evidence == 'part':
        db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1,
            etag='private-etag', size_bytes=4096, checksum_sha256='private-checksum'))
    elif evidence == 'legacy':
        obj.multipart_parts_json = '{"1":"private-etag"}'
    elif evidence == 'progress':
        obj.transfer_progress_bytes = 4096
    elif evidence == 'multipart-time':
        obj.multipart_updated_at = main.utcnow()
    elif evidence == 'receipt':
        obj.destination_checksum = 'private-receipt'
    db.commit()
    db.refresh(obj)
    residual = obj.multipart_updated_at, obj.destination_checksum
    before = (obj.multipart_upload_marker, obj.multipart_upload_id, obj.multipart_parts_json,
              obj.transfer_progress_bytes, db.scalar(select(main.MultipartCheckpointPart.etag)))
    job = step()
    assert job.state == 'SUCCEEDED'
    state = db.scalar(select(inc.batches.c.state).where(inc.batches.c.job_id == job.id))
    assert state == ('ADMITTED' if evidence == 'clean' else 'REVIEW')
    assert (obj.wave_id is not None) == (evidence == 'clean')
    if evidence != 'clean':
        assert not db.scalar(select(main.DynamicPipelineRun.id))
        assert not db.scalar(select(main.Wave.id))
        assert db.scalar(select(inc.items.c.state)) == 'REVIEW_STATE'
        assert (obj.multipart_updated_at, obj.destination_checksum) == residual
        assert before == (obj.multipart_upload_marker, obj.multipart_upload_id, obj.multipart_parts_json,
                          obj.transfer_progress_bytes, db.scalar(select(main.MultipartCheckpointPart.etag)))


@pytest.mark.parametrize('after_preview', [False, True])
def test_destination_conflict_stops_first_file_without_listing_or_admission(first_batch, monkeypatch, after_preview):
    db, scope, _, _, step, accept = first_batch
    if after_preview:
        assert step().state == 'PAUSED'
        accept()
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('Unexpected listing'))
    db.add(main.ObjectRecord(source_id=scope.source_id, object_key='/' + scope.key,
        destination_object_key=scope.key, size_bytes=123, storage_class='STANDARD'))
    db.commit()
    job = step()
    assert job.state == 'FAILED' and job.error == 'EXPRESS_DESTINATION_CONFLICT'
    assert job.checkpoint_pages_completed == int(after_preview)
    assert not db.scalar(select(main.Wave.id))
    assert not db.scalar(select(main.ObjectRecord.id).where(main.ObjectRecord.object_key == scope.key))
    parent = main.list_wave_configurations(scope.source_id, None, 50, db, persisted_only=True)['items'][0]
    assert parent['incremental']['destination_conflict'] is True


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


def test_single_use_preview_excludes_history_without_reopening_discovery(first_batch, monkeypatch):
    from dataclasses import replace
    db, scope, _, submit, step, _ = first_batch

    def parent():
        result = main.list_wave_configurations(scope.source_id, None, 50, db, persisted_only=True)
        assert scope.request_id not in str(result) and scope.key not in str(result)
        return next(item for item in result['items'] if item['mode'] == inc.MODE)

    assert parent()['preparation_mode'] == 'SINGLE_USE'
    job = step()
    preview = parent()
    assert preview['status'] == 'PREVIEW' and preview['preparation_mode'] == 'SINGLE_USE'
    monkeypatch.setattr(priority, 'PREPARATION_SCOPE', replace(scope, etag='different'))
    assert parent()['preparation_mode'] == 'OUT_OF_SCOPE'
    monkeypatch.setattr(priority, 'PREPARATION_SCOPE', scope)
    main.choose_incremental_scope(scope.source_id, preview['id'],
        inc.PreviewChoice(job_id=job.id, revision=preview['revision'], choice='NEW_ONLY'), db)
    assert step().state == 'SUCCEEDED'
    assert submit('same-approval') == dict(job_id=job.id, state='NO_NEW_FILES')
    finished = parent()
    assert finished['status'] == 'NO_NEW_FILES' and finished['preparation_mode'] == 'SINGLE_USE'
    assert finished['incremental']['admitted_objects'] == 0
    assert not db.scalar(select(main.Wave.id))
    assert not db.scalar(select(main.DynamicPipelineRun.id))
    monkeypatch.setattr(priority, 'PREPARATION_OPERATOR_APPROVED', False)
    assert 'preparation_mode' not in parent()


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


@pytest.mark.parametrize('boundary,blocker', [
    ('listing', 'source-pause'), ('materialization', 'source-pause'),
    ('listing', 'wave'), ('listing', 'project-drain'), ('listing', 'discovery'),
    ('materialization', 'pipeline'), ('materialization', 'global-drain'),
    ('materialization', 'source-drain'),
])
def test_first_file_waits_for_source_recovery(first_batch, monkeypatch, boundary, blocker):
    db, scope, _, submit, step, accept = first_batch
    source = db.get(main.Source, scope.source_id)
    if boundary == 'materialization':
        assert step().state == 'PAUSED'
        accept()
    if blocker == 'source-pause':
        previous_status, source.status = source.status, 'PAUSED'
    elif blocker == 'wave':
        target = main.Wave(source_id=source.id, name='other', status='PAUSED',
                           max_bytes=1024, restore_days=1, restore_tier='BULK')
        db.add(target)
    elif blocker == 'pipeline':
        target = main.DynamicPipelineRun(source_id=source.id, status='SCHEDULED')
        db.add(target)
    elif blocker == 'discovery':
        target = main.DiscoveryJob(source_id=source.id, state='PAUSED')
        db.add(target)
    else:
        target = {'source-drain': source, 'global-drain': db.get(main.RuntimeSettings, 1),
                  'project-drain': source.migration_project}[blocker]
        target.continuous_transfer_drain_requested = True
    db.commit()
    with monkeypatch.context() as held:
        held.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('Unexpected listing while held'))
        job = step()
    pages = int(boundary == 'materialization')
    assert job.state == 'READY' and job.attempts == pages
    assert not job.worker_id and not job.lease_expires_at and job.checkpoint_pages_completed == pages
    assert main.utc_timestamp(job.available_at) > main.utcnow()
    assert not db.scalar(select(inc.batch_runs.c.run_id))
    assert not db.scalar(select(main.ObjectRecord.id).where(main.ObjectRecord.object_key == scope.key))
    assert submit('retry-held')['job_id'] == job.id
    parent = main.list_wave_configurations(source.id, None, 50, db, persisted_only=True)['items'][0]
    assert parent['incremental']['preparation_held'] is True
    assert not real_worker.claim_discovery_job(db, 300)
    if blocker == 'source-pause':
        source.status = previous_status
    elif blocker == 'discovery':
        target.state = 'SUCCEEDED'
    elif blocker in ('wave', 'pipeline'):
        target.status = 'COMPLETED'
    else:
        target.continuous_transfer_drain_requested = False
    db.commit()
    retry_at = main.utc_timestamp(job.available_at) + timedelta(seconds=1)
    monkeypatch.setattr(real_worker, 'utcnow', lambda: retry_at)
    if not pages:
        assert step().state == 'PAUSED'
        accept()
    assert step().state == 'SUCCEEDED' and job.error is None
    assert job.checkpoint_pages_completed == 1
    assert db.scalars(select(inc.batch_runs.c.job_id)).all() == [job.id]


@pytest.mark.parametrize('action', ['cancel', 'replace'])
def test_first_file_hold_cannot_overwrite_concurrent_action(first_batch, monkeypatch, action):
    from sqlalchemy.orm import Session
    from app import express_preparation

    db, scope, _, submit, step, _ = first_batch
    source = db.get(main.Source, scope.source_id)
    source.continuous_transfer_drain_requested = True
    db.commit()
    check = express_preparation.source_hold

    def intervene(session, source, *, own_job_id):
        reason = check(session, source, own_job_id=own_job_id)
        assert reason == 'TRANSFER_DRAIN'
        with Session(db.bind) as concurrent:
            if action == 'cancel':
                main.cancel_discovery_job(own_job_id, concurrent)
            else:
                assert real_worker.claim_discovery_job(concurrent, 300).id == own_job_id
        return reason

    monkeypatch.setattr(express_preparation, 'source_hold', intervene)
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('Unexpected listing'))
    job = step()
    assert not db.scalar(select(inc.items.c.job_id))
    assert job.error != inc.PREPARATION_HELD
    if action == 'cancel':
        assert job.state == 'CANCELLED' and submit('retry-cancelled')['state'] == 'CANCELLED'
    else:
        assert job.state == 'RUNNING' and job.attempts == 2 and job.worker_id


def test_route_drift_before_list_never_creates_client(first_batch, monkeypatch):
    db, scope, _, _, step, _ = first_batch
    db.execute(main.Source.__table__.update().where(main.Source.id == scope.source_id)
               .values(destination_bucket='another'))
    db.commit()
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('unexpected AWS access'))
    assert step().state == 'FAILED'
    assert not db.scalar(select(inc.items.c.job_id))
