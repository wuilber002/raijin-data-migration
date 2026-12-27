import json
from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy import select, func

from app import express_priority, incremental_pipeline as pipeline, main as m
from app import real_worker as worker
from test_restored_transfer_priority import session
from test_wave_configurations import inventory
from test_raiju_direct_copy import clients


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
    from express_test_grant import grant_dispatch
    grant_dispatch(monkeypatch)
    return db, source, objects


@pytest.mark.parametrize('entry', ['dedicated', 'compatibility'])
def test_incremental_worker_entrypoint(listing, monkeypatch, entry):
    from sqlalchemy.orm import sessionmaker
    from app import discovery_execution, aws_permission_jobs
    db, source, submit, step = listing
    aws_permission_jobs.install(db.connection())
    db.commit()
    before = source.status, source.discovery_generation
    job_id = submit('deployed-worker')['job_id']
    executor = discovery_execution if entry == 'dedicated' else worker
    monkeypatch.setattr(executor, 'SessionLocal', sessionmaker(bind=db.bind))
    calls = []
    def fetch(**kwargs):
        calls.append(kwargs)
        return page('approved/entry')
    monkeypatch.setattr(worker, 'aws_clients', lambda *_: (SimpleNamespace(list_objects_v2=fetch), None, None))
    monkeypatch.setattr(worker, 'discovery_resource_reason', lambda *_: None)
    executor.run_once('raikou-ko')
    db.expire_all()
    job = db.get(m.DiscoveryJob, job_id)
    assert job.state == 'READY', job.error
    assert calls == [dict(Bucket=source.s3_bucket, Prefix='approved/', MaxKeys=1000)]
    job.available_at = m.utcnow()
    db.commit()
    executor.run_once('raikou-ko')
    db.expire_all()
    assert job.state == 'SUCCEEDED', job.error
    assert len(calls) == 1 and before == (source.status, source.discovery_generation)
    assert db.scalar(select(func.count()).select_from(m.Wave)) == 1
    assert not db.scalar(select(m.RestoreAttempt.id))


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


@pytest.mark.parametrize('choice', ['NEW_ONLY', 'INCLUDE_LISTED'])
def test_initial_preview_only_authorizes_listed_history(listing, choice):
    db, source, submit, step = listing
    result = submit()
    data = page('approved/history', 'approved/new')
    old = m.utcnow() - timedelta(days=1)
    data['Contents'][0]['LastModified'] = old
    job = step(lambda **kw: data)
    assert job.state == 'PAUSED', job.error
    assert not db.scalar(select(m.Wave.id))
    assert not db.scalar(select(m.ObjectRecord.id).where(m.ObjectRecord.object_key == 'approved/history'))
    listed = m.list_wave_configurations(source.id, None, 50, db, persisted_only=True)
    parent = listed['items'][0]
    assert parent['status'] == 'PREVIEW'
    assert parent['incremental']['historical_objects'] == 1
    assert parent['incremental']['historical_bytes'] == 50 * 1024**3
    assert parent['data_totals']['objects'] == 2
    with pytest.raises(HTTPException):
        submit('another-job')
    db.rollback()
    def choose(value, revision=1):
        return m.choose_incremental_scope(source.id, parent['id'], pipeline.PreviewChoice(
            job_id=result['job_id'], revision=revision, choice=value), db)
    with pytest.raises(HTTPException):
        choose(choice, 2)
    db.rollback()
    assert choose(choice) == choose(choice)
    with pytest.raises(HTTPException):
        choose('NEW_ONLY' if choice != 'NEW_ONLY' else 'INCLUDE_LISTED')
    db.rollback()
    assert step(None).state == 'SUCCEEDED', job.error
    expected = 1 if choice == 'NEW_ONLY' else 2
    assert db.scalar(select(pipeline.summaries.c.admitted_objects)) == expected
    assert db.scalar(select(func.count()).select_from(m.ImportPipelineItem)) == expected
    data['Contents'].append(dict(data['Contents'][0], Key='approved/other'))
    data['KeyCount'] += 1
    states = listed_batch(listing, 'another-job', data)
    assert states['approved/other'] == 'HISTORICAL_EXCLUDED'
    assert states['approved/history'] == ('RESERVED' if expected == 2 else 'HISTORICAL_EXCLUDED')
    assert db.scalar(select(func.count()).select_from(m.ImportPipelineItem)) == expected


@pytest.mark.parametrize('choice', ['INCLUDE_LISTED', 'NEW_ONLY'])
def test_historical_replacement_needs_review_only_for_included_keys(listing, choice, monkeypatch):
    db, source, submit, step = listing
    result = submit('historical-001')
    data = page('approved/hash', 'approved/size', 'approved/date', 'approved/unchanged', 'approved/folder/')
    data['Contents'][4]['Size'] = 0
    old = m.utcnow() - timedelta(days=2)
    for entry in data['Contents']:
        entry['LastModified'] = old
    job = step(lambda **kw: data)
    assert job.state == 'PAUSED'
    parent = db.scalar(select(pipeline.batches.c.configuration_id))
    m.choose_incremental_scope(source.id, parent, pipeline.PreviewChoice(
        job_id=result['job_id'], revision=1, choice=choice), db)
    assert step(None).state == 'SUCCEEDED'
    obj = m.ObjectRecord
    inventory_query = select(obj.id, obj.wave_id, obj.etag, obj.size_bytes, obj.last_modified).where(
        obj.object_key.startswith('approved/')).order_by(obj.id)
    original = db.execute(inventory_query).all()
    included = choice == 'INCLUDE_LISTED'
    assert len(original) == (4 if included else 0)
    data['Contents'][0]['ETag'] = '"replacement"'
    data['Contents'][1]['Size'] += 1
    data['Contents'][2]['LastModified'] += timedelta(hours=1)
    data['Contents'][4]['Size'] = 1  # A folder marker was never approved as a file.
    data['Contents'].append(dict(data['Contents'][0], Key='approved/unlisted'))
    data['KeyCount'] += 1
    job_id = submit('historical-002')['job_id']
    job = step(lambda **kw: data)
    assert job.state == 'READY'
    job.available_at = m.utcnow()
    db.commit()
    # The final block contains no changed revisions. Earlier review decisions must survive.
    monkeypatch.setattr(pipeline, 'RECONCILE_LIMIT', 2)
    for expected in ('READY', 'READY', 'SUCCEEDED'):
        assert step(None).state == expected
    states = dict(db.execute(select(pipeline.items.c.object_key, pipeline.items.c.state)
                             .where(pipeline.items.c.job_id == job_id)).all())
    changed = 'REVIEW_REVISION' if included else 'HISTORICAL_EXCLUDED'
    assert states == {'approved/hash': changed, 'approved/size': changed, 'approved/date': changed,
                      'approved/folder/': 'HISTORICAL_EXCLUDED',
                      'approved/unchanged': 'RESERVED' if included else 'HISTORICAL_EXCLUDED',
                      'approved/unlisted': 'HISTORICAL_EXCLUDED'}
    assert submit('historical-002')['state'] == ('REVIEW' if included else 'NO_NEW_FILES')
    assert db.execute(inventory_query).all() == original
    assert db.scalar(select(func.count()).select_from(m.ImportPipelineItem)) == len(original)
    assert not db.scalar(select(m.RestoreAttempt.id))


def test_incremental_not_full_inventory_evidence():
    from app import console_read_models as models
    row = dict(source_id=1, mode=pipeline.JOB_MODE, state='SUCCEEDED', completed_at=m.utcnow())
    encoded = models._encode_payload('discovery_jobs', row)
    assert encoded['kind'] == pipeline.JOB_MODE
    assert not encoded['report_inventory_complete']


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
    assert job.state == 'READY', job.error
    assert (job.checkpoint_pages_completed, job.checkpoint_objects_observed) == (2, 2)
    assert job.checkpoint_bytes_observed == 100*1024**3
    assert submit()['state'] == 'LISTED'
    assert db.scalar(select(pipeline.batches.c.excluded_count)) == 1
    assert set(db.scalars(select(pipeline.items.c.state))) == {'PENDING', 'EXCLUDED_CLASS'}
    assert db.scalar(select(func.count()).select_from(m.ObjectRecord)) == count
    job.available_at = m.utcnow()
    db.commit()
    assert step(None).state == 'SUCCEEDED', job.error
    assert submit()['state'] == 'REVIEW'
    assert submit('listing-2')['job_id'] != result['job_id']
    assert step(lambda **kw: page()).state == 'SUCCEEDED'
    assert submit('listing-2')['state'] == 'EMPTY'
    assert before == (source.status, source.discovery_generation, source.discovery_continuation_token)
    assert db.scalar(select(func.count()).select_from(m.ObjectRecord)) == count + 1
    assert db.scalar(select(m.Wave.id))
    assert not db.scalar(select(m.Task.id))


def listed_batch(listing, name, data):
    db, source, submit, step = listing
    result = submit(name)
    job = step(lambda **kw: data)
    assert job.state == 'READY', job.error
    job.available_at = m.utcnow()
    db.commit()
    job = step(None)
    assert job.state == 'SUCCEEDED', job.error
    return dict(db.execute(select(pipeline.items.c.object_key, pipeline.items.c.state)
        .where(pipeline.items.c.job_id == result['job_id'])).all())


def test_incremental_first_cursor_and_bounded_holds(scope):
    from sqlalchemy import event
    db, source, _ = scope
    sid = source.id
    parents, children = [], []
    for index in range(52):
        if index in (0, 2, 4):
            parent = m.WaveCreationConfiguration(source_id=sid, mode=pipeline.MODE)
            db.add(parent)
            db.flush()
            parents.append(parent.id)
        run = m.DynamicPipelineRun(source_id=sid, scheduled_restores=True,
            planner_version=m.IMPORT_PIPELINE_PLANNER_VERSION, queue_position=1 if index < 3 else 0,
            status='NEEDS_ATTENTION' if index == 1 else 'QUEUED')
        db.add(run)
        db.flush()
        config = m.WaveCreationConfiguration(source_id=sid, mode=pipeline.CHILD_MODE, pipeline_run_id=run.id)
        db.add(config)
        db.flush()
        children.append(config.id)
    db.commit()
    def fetch(cursor=None, limit=2):
        return m.list_wave_configurations(sid, cursor and cursor['next_before_id'], limit, db,
            persisted_only=True, incremental_first=True,
            before_incremental=bool(cursor and cursor['next_before_incremental']))
    first = fetch()
    assert first['next_before_incremental']
    second = fetch(first)
    assert not second['next_before_incremental']
    statements = []
    def capture(conn, cursor, statement, *args):
        statements.append(statement.lower())
    event.listen(db.bind, 'before_cursor_execute', capture)
    try:
        third = fetch(second, 50)
    finally:
        event.remove(db.bind, 'before_cursor_execute', capture)
    assert len(statements) < 10
    assert not any('from objects' in sql or 'from incremental_discovery_items' in sql for sql in statements)
    last = fetch(third)
    assert last['next_before_id'] is None
    rows = first['items'] + second['items'] + third['items'] + last['items']
    assert [row['id'] for row in rows] == parents[::-1] + children[::-1]
    for row in rows[-4:]:
        run = db.get(m.DynamicPipelineRun, row['pipeline_run_id'])
        assert row['queued_behind_run_id'] == m.wave_configurations.predecessor(db, run)
        assert row['source_blocked_by_run_id'] == m.import_pipeline_pool.blocker(db, run)
    assert rows[-3]['source_blocked_by_run_id'] == rows[-2]['pipeline_run_id']


def test_parent_waits_for_all_batches_not_just_last_listing(listing):
    db, source, submit, step = listing
    def parent():
        rows = m.list_wave_configurations(source.id, None, 50, db, persisted_only=True)['items']
        return next(row for row in rows if row['mode'] == 'incremental')
    listed_batch(listing, 'active-001', page('approved/first'))
    listed_batch(listing, 'active-002', page('approved/next'))
    first, second = db.scalars(select(m.DynamicPipelineRun).order_by(m.DynamicPipelineRun.id)).all()
    assert db.execute(select(pipeline.batch_runs).order_by(pipeline.batch_runs.c.run_id)).all() == [
        (first.id, submit('active-001')['job_id'], 0), (second.id, submit('active-002')['job_id'], 0)]
    assert parent()['incremental']['open_runs'] == 2
    submit('empty-003')
    assert step(lambda **kw: page()).state == 'SUCCEEDED'
    second.status = 'COMPLETED'
    db.commit()
    result = parent()
    assert result['status'] == 'IN_PROGRESS'
    assert result['incremental']['open_runs'] == 1
    assert result['incremental']['state'] == 'EMPTY'
    first.status = 'NEEDS_ATTENTION'
    db.commit()
    assert parent()['status'] == 'NEEDS_ATTENTION'
    first.status = 'COMPLETED'
    db.commit()
    assert parent()['status'] == 'WAITING_FOR_FILES'


def test_failed_audit_overrides_receipt_during_next_batch(listing):
    db, source, submit, _ = listing
    data = page('approved/a', 'approved/b')
    listed_batch(listing, 'audit-001', data)
    obj = db.scalar(select(m.ObjectRecord).where(m.ObjectRecord.object_key == 'approved/a'))
    obj.state = 'TRANSFERRED'
    obj.delivery_integrity_status = 'OCI_ACCEPTED'
    obj.delivery_integrity_verified_at = m.utcnow()
    db.commit()
    original_wave = obj.wave_id
    m.record_integrity(obj.id, m.IntegrityEvidence(
        checksum_algorithm='SHA256', verified=False, error='Destination mismatch'), db)
    data['Contents'].extend(page('approved/c')['Contents'])
    data['KeyCount'] += 1
    assert listed_batch(listing, 'audit-002', data) == {
        'approved/a': 'REVIEW_FAILURE', 'approved/b': 'RESERVED', 'approved/c': 'NEW'}
    assert submit('audit-002')['state'] == 'REVIEW'
    assert obj.wave_id == original_wave and obj.delivery_integrity_status == 'OCI_ACCEPTED'
    assert obj.integrity_error == 'Destination mismatch'
    m.record_integrity(obj.id, m.IntegrityEvidence(checksum_algorithm='SHA256',
        verified=True, source_checksum='same', destination_checksum='same'), db)
    assert listed_batch(listing, 'audit-003', data) == {
        'approved/a': 'DELIVERED', 'approved/b': 'RESERVED', 'approved/c': 'RESERVED'}
    assert db.scalar(select(func.count()).select_from(m.ImportPipelineItem)) == 3
    assert not db.scalar(select(m.RestoreAttempt.id))


def test_successive_lists_preserve_reservations_delivery_and_revision(listing):
    from app import restore_submission
    db, source, submit, step = listing
    data = page('approved/b', 'approved/c', 'approved/d')
    assert set(listed_batch(listing, 'batch-001', data).values()) == {'NEW'}
    first = db.scalar(select(m.Wave))
    assert first and express_priority.for_wave(db, first).priority == 0
    assert set(db.scalars(select(m.ObjectRecord.object_key).where(m.ObjectRecord.wave_id == first.id))) == {
        'approved/b', 'approved/c', 'approved/d'}
    assert set(listed_batch(listing, 'batch-002', data).values()) == {'RESERVED'}
    assert submit('batch-002')['state'] == 'NO_NEW_FILES'
    assert db.scalar(select(func.count()).select_from(m.DynamicPipelineRun)) == 1
    run = db.get(m.DynamicPipelineRun, first.pipeline_run_id)
    assert m._prepare_standard_waves(db, run, [first], 2, m.utcnow()) == {first.id}
    db.flush()
    assert list(db.scalars(select(m.Task.kind))) == ['PREPARE_STANDARD']
    obj = db.scalar(select(m.ObjectRecord).where(m.ObjectRecord.object_key == 'approved/b'))
    obj.delivery_integrity_status = 'OCI_ACCEPTED'
    obj.delivery_integrity_verified_at = m.utcnow()
    obj.state = 'TRANSFERRED'
    db.commit()
    data['Contents'][1]['ETag'] = '"changed"'
    data['Contents'].insert(0, page('approved/a')['Contents'][0])
    data['KeyCount'] += 1
    assert listed_batch(listing, 'batch-003', data) == {
        'approved/a': 'NEW', 'approved/b': 'DELIVERED', 'approved/c': 'REVIEW_REVISION', 'approved/d': 'RESERVED'}
    assert submit('batch-003')['state'] == 'REVIEW'
    assert obj.delivery_integrity_status == 'OCI_ACCEPTED' and obj.wave_id == first.id
    assert db.scalar(select(m.ObjectRecord.etag).where(m.ObjectRecord.object_key == 'approved/c')) == 'opaque'
    assert db.scalar(select(func.count()).select_from(m.ImportPipelineItem)) == 4
    with pytest.raises(worker.RestoreSubmissionError, match='Incremental waves'):
        restore_submission.submit(db, m.Task(kind='SUBMIT_BATCH_RESTORE', wave_id=first.id), None, worker)
    assert not db.scalar(select(m.RestoreAttempt.id))


@pytest.mark.parametrize('changed', [False, True])
def test_repeated_listing_key_preserves_checkpoints_and_identity(listing, changed):
    db, _, submit, step = listing
    result = submit()
    first = page('approved/a', token='second')
    job = step(lambda **kw: first)
    assert job.checkpoint_objects_observed == 1
    job.available_at = m.utcnow()
    db.commit()
    repeated = dict(first['Contents'][0])
    if changed:
        repeated['ETag'] = '"replacement"'
    second = page('approved/b')
    second['Contents'] = [repeated, repeated, *second['Contents']]
    second['KeyCount'] = 3

    def read(**kwargs):
        assert kwargs['ContinuationToken'] == 'second'
        return second

    job = step(read)
    keys = select(pipeline.items.c.object_key).where(pipeline.items.c.job_id == result['job_id'])
    if changed:
        assert job.state == 'FAILED'
        assert job.error == pipeline.LISTING_CONFLICT
        listing_row, = m.list_wave_configurations(
            job.source_id, None, 50, db, persisted_only=True)['items']
        assert listing_row['incremental']['listing_conflict'] is True
        assert 'error' not in listing_row['incremental']
        assert job.checkpoint_pages_completed == job.checkpoint_objects_observed == 1
        assert list(db.scalars(keys)) == ['approved/a']
        assert db.scalar(select(pipeline.batches.c.cursor)) == 'second'
        assert db.scalar(select(m.Wave.id)) is None
    else:
        assert job.state == 'READY'
        assert job.checkpoint_pages_completed == job.checkpoint_objects_observed == 2
        assert job.checkpoint_bytes_observed == 2 * first['Contents'][0]['Size']
        assert list(db.scalars(keys.order_by(pipeline.items.c.object_key))) == ['approved/a', 'approved/b']
        job.available_at = m.utcnow()
        db.commit()
        assert step(None).state == 'SUCCEEDED'
        assert db.scalar(select(func.count()).select_from(m.ImportPipelineItem)) == 2
        assert db.scalar(select(m.RestoreAttempt.id)) is None


@pytest.mark.parametrize('failure', [False, True])
def test_rollback_during_list_preserves_cursor_and_blocks_new_batches(listing, monkeypatch, failure):
    db, source, submit, step = listing
    submit()
    job = step(lambda **kw: page('approved/a', token='second'))
    job.available_at = m.utcnow()
    db.commit()

    def disable(**kw):
        assert kw['ContinuationToken'] == 'second'
        monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)
        if failure:
            raise TimeoutError()
        return page('approved/b')

    job = step(disable)
    assert job.state == 'READY' and job.worker_id is None
    assert job.checkpoint_objects_observed == 1
    assert worker.claim_discovery_job(db, 300) is None
    assert not db.scalar(select(m.Wave.id))
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    job = step(lambda **kw: page('approved/b') if kw['ContinuationToken'] == 'second' else pytest.fail())
    job.available_at = m.utcnow()
    db.commit()
    assert step(None).state == 'SUCCEEDED'
    run = db.scalars(select(m.DynamicPipelineRun)).one()
    assert m.wave_configurations.admit_run(db, run)
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)
    assert not m.wave_configurations.admit_run(db, run)
    assert db.scalar(select(func.count()).select_from(pipeline.items)) == 2


@pytest.mark.parametrize('change_at', ['before_next_page', 'during_next_page', 'before_reconcile'])
def test_changed_destination_keeps_discovery_checkpoint_and_creates_no_wave(listing, change_at):
    from sqlalchemy.orm import Session

    db, source, submit, step = listing
    source_id = source.id
    submit()
    token = None if change_at == 'before_reconcile' else 'second'
    job = step(lambda **_: page('approved/first', token=token))
    job_id = job.id
    job.available_at = m.utcnow()
    db.commit()

    def change_route():
        with Session(db.bind) as operator:
            operator.get(m.Source, source_id).destination_prefix = 'changed/'
            operator.commit()

    def list_page(**kwargs):
        assert change_at == 'during_next_page', 'Stale approval reached S3'
        assert kwargs['ContinuationToken'] == 'second'
        change_route()
        return page('approved/second')

    if change_at != 'during_next_page':
        change_route()
        db.expire_all()
    stopped = step(list_page)
    assert stopped.state == 'FAILED' and stopped.lease_expires_at is None
    assert stopped.checkpoint_pages_completed == stopped.checkpoint_objects_observed == 1
    batch = db.execute(select(pipeline.batches).where(pipeline.batches.c.job_id == job_id)).one()
    assert batch.state == 'FAILED' and batch.cursor == token
    assert db.scalars(select(pipeline.items.c.object_key)).all() == ['approved/first']
    for model in (m.DynamicPipelineRun, m.Wave, m.TransferQueueItem, m.RestoreAttempt):
        assert db.scalar(select(model.id).limit(1)) is None


def test_incremental_reaches_queue_without_aws_or_restore_slots(listing, monkeypatch):
    from app import restore_submission
    db, source, submit, step = listing
    listed_batch(listing, 'direct-001', page('approved/file'))
    monkeypatch.setattr(worker, 'aws_clients', lambda *a, **kw: pytest.fail('unexpected AWS access'))
    settings = m.runtime_settings(db)
    run = db.scalar(select(m.DynamicPipelineRun))
    wave = db.scalar(select(m.Wave))
    assert m._prepare_standard_waves(db, run, [wave], 2, m.utcnow()) == {wave.id}
    db.commit()
    task = worker.claim_task(db, 300, worker.RAIKOU_RESTORE_TASK_KINDS)
    assert task.kind == 'PREPARE_STANDARD'
    restore_submission.submit(db, task, settings, worker)
    db.expire_all()
    item = db.scalars(select(m.TransferQueueItem)).one()
    assert item.wave_id == wave.id and item.state == 'READY'
    assert express_priority.for_wave(db, wave).priority == 0
    assert not db.scalar(select(m.RestoreAttempt.id))


@pytest.mark.parametrize('rollback', [False, True])
def test_incremental_delivery_restart_and_replacement(listing, clients, monkeypatch, rollback):
    import io
    from unittest.mock import Mock
    from sqlalchemy.orm import sessionmaker
    from app import restore_submission
    from test_express_priority import snapshot

    db, source, submit, step = listing
    content = b'approved'
    data = page('approved/revision')
    entry = data['Contents'][0]
    entry['Size'] = len(content)
    listed_batch(listing, 'delivery-001', data)
    settings = m.runtime_settings(db)
    wave = db.scalar(select(m.Wave))
    run = db.get(m.DynamicPipelineRun, wave.pipeline_run_id)
    assert m._prepare_standard_waves(db, run, [wave], 2, m.utcnow()) == {wave.id}
    db.add(m.RuntimeLaneControlState(id=1, approved_workers=2, effective_worker_cap=2))
    db.commit()
    task = worker.claim_task(db, 300, worker.RAIKOU_RESTORE_TASK_KINDS)
    restore_submission.submit(db, task, settings, worker)
    point = snapshot(m.utcnow())
    monkeypatch.setattr(express_priority, 'published', lambda *a, **kw: point)
    dispatcher = worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'}))
    assert dispatcher, (wave.status, list(db.execute(select(m.Task.kind, m.Task.state))),
                        list(db.execute(select(m.express_decisions.history))))
    item, = worker.claim_continuous_transfer_batch(db, source, settings, dispatcher)
    oid, sid = item.object_id, source.id
    db.commit()
    if rollback:
        monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)
    factory = sessionmaker(bind=db.bind)
    monkeypatch.setattr(worker, 'SessionLocal', factory)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'transfer_progress_hint', Mock())
    s3 = Mock()
    s3.get_object_tagging.return_value = {'TagSet': []}
    response = dict(ETag=entry['ETag'], LastModified=entry['LastModified'], ContentLength=len(content))
    with worker.DirectCopyClients() as pool:
        def deliver(**changes):
            s3.get_object.return_value = dict(response, Body=io.BytesIO(content)) | changes
            return worker.transfer_object(s3, 'ns', source.s3_bucket, source.destination_bucket,
                                          oid, 0, True, direct_clients=pool)
        for change in [dict(ETag='"changed"'), dict(StorageClass='DEEP_ARCHIVE'),
                       dict(Restore='ongoing-request="true"'),
                       dict(LastModified=m.utcnow()+timedelta(seconds=1)), dict(ContentLength=1)]:
            with pytest.raises(RuntimeError, match='review required'):
                deliver(**change)
            assert s3.get_object.return_value['Body'].closed and not clients[0]
        s3.get_object_tagging.assert_not_called()
        assert deliver().object_id == oid
        assert s3.get_object.call_args.kwargs['IfMatch'] == '"opaque"'
        assert 'IfMatch' not in s3.get_object_tagging.call_args.kwargs
        clients[0][0].put_object.assert_called_once()
    # The dispatcher disappears after the receipt commits but before lease settlement.
    db.expire_all()
    at = m.utcnow() + timedelta(seconds=worker.CONTINUOUS_SETTLEMENT_GRACE_SECONDS + 1)
    monkeypatch.setattr(worker, 'utcnow', lambda: at)
    with factory.begin() as restarted:
        owner = restarted.get(m.Source, sid)
        assert worker.reconcile_completed_continuous_item_leases(restarted, owner) == 1
        assert worker.reconcile_completed_continuous_item_leases(restarted, owner) == 0
    assert item.state == 'TRANSFERRED' and not item.lease_token
    assert db.get(m.ObjectRecord, oid).delivery_integrity_status == 'OCI_ACCEPTED'
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    worker.reconcile_continuous_source_waves(db, source)
    db.flush()
    assert m.refresh_dynamic_pipeline_run(db, run) == 'COMPLETED'
    db.commit()
    parents = m.list_wave_configurations(source.id, None, 50, db, persisted_only=True)['items']
    parent = next(row for row in parents if row['mode'] == 'incremental')
    assert parent['status'] == 'WAITING_FOR_FILES'
    assert parent['incremental']['state'] == 'ADMITTED'
    assert listed_batch(listing, 'delivery-002', data) == {'approved/revision': 'DELIVERED'}
    assert not db.scalar(select(m.RestoreAttempt.id))
    assert db.scalar(select(func.count()).select_from(m.TransferQueueItem)) == 1


def test_bounded_reconciliation_survives_restart(listing, monkeypatch):
    db, source, submit, step = listing
    monkeypatch.setattr(pipeline, 'RECONCILE_LIMIT', 2)
    submit()
    job = step(lambda **kw: page('approved/c', 'approved/a', 'approved/b'))
    job.available_at = m.utcnow()
    db.commit()
    assert step(None).state == 'READY', job.error
    assert db.scalar(select(func.count()).select_from(m.ImportPipelineItem)) == 2
    assert db.scalar(select(pipeline.batches.c.cursor)) == 'approved/b'
    db.expire_all()
    assert step(None).state == 'SUCCEEDED'
    assert db.scalar(select(pipeline.batches.c.cursor)) is None
    ids = list(db.scalars(select(m.ImportPipelineItem.object_id)))
    assert len(set(ids)) == len(ids) == 3
    assert submit()['state'] == 'ADMITTED'


def test_invalid_reconciliation_cursor_cannot_hide_pending_keys(listing):
    db, source, submit, step = listing
    submit()
    job = step(lambda **kw: page('approved/a', 'approved/b'))
    job.available_at = m.utcnow()
    db.execute(pipeline.batches.update().where(pipeline.batches.c.job_id == job.id)
               .values(cursor='approved/a'))
    db.commit()
    assert step(None).state == 'FAILED'
    assert submit()['state'] == 'FAILED'
    assert not db.scalar(select(m.ImportPipelineItem.id))
    assert list(db.scalars(select(pipeline.items.c.state))) == ['PENDING', 'PENDING']


def test_concurrent_discovery_clicks_share_a_single_job(listing):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from sqlalchemy.orm import Session
    db, source, submit, step = listing
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row locks')
    source_id = source.id
    config_id = db.scalar(select(m.WaveCreationConfiguration.id))
    db.commit()
    gate = Barrier(2, timeout=10)
    def click(_):
        with Session(db.bind) as other:
            gate.wait()
            try:
                return m.request_incremental_discovery(source_id, config_id,
                    pipeline.DiscoveryRequest(request_id='same-request', revision=1), other)['job_id']
            except HTTPException as exc:
                assert exc.status_code == 409 and exc.headers['X-Raijin-Error-Code'] == 'SOURCE_CONFIGURATION_BUSY'
                return None
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(click, range(2)))
    assert set(results) - {None} == {submit('same-request')['job_id']}
    assert db.scalar(select(func.count()).select_from(m.DiscoveryJob)) == 1
    assert db.scalar(select(func.count()).select_from(pipeline.batches)) == 1


def test_failed_materialization_rolls_back_only_current_block(listing, monkeypatch):
    db, source, submit, step = listing
    monkeypatch.setattr(pipeline, 'RECONCILE_LIMIT', 1)
    submit()
    data = page('approved/a', 'approved/b')
    job = step(lambda **kw: data)
    job.available_at = m.utcnow()
    db.commit()
    assert step(None).state == 'READY'
    def fail(*args, **kwargs):
        raise RuntimeError('simulated materialization failure')
    with monkeypatch.context() as patch:
        patch.setattr(m, 'materialize_dynamic_pipeline_horizon', fail)
        assert step(None).state == 'FAILED'
    assert submit()['state'] == 'FAILED'
    assert db.scalar(select(pipeline.batches.c.cursor)) == 'approved/a'
    assert db.scalar(select(func.count()).select_from(m.ImportPipelineItem)) == 1
    assert not db.scalar(select(m.ObjectRecord.id).where(m.ObjectRecord.object_key == 'approved/b'))
    monkeypatch.setattr(pipeline, 'RECONCILE_LIMIT', 500)
    assert listed_batch(listing, 'retry-001', data) == {'approved/a': 'RESERVED', 'approved/b': 'NEW'}
    assert db.scalar(select(func.count()).select_from(m.ImportPipelineItem)) == 2


@pytest.mark.parametrize('reason', [None, 'RESOURCE_PRESSURE_TRANSACTION'])
def test_old_process_cannot_release_new_incremental_claim(listing, reason, monkeypatch):
    from sqlalchemy.orm import Session
    db, source, submit, step = listing
    result = submit()
    stale = worker.claim_discovery_job(db, 300)
    with Session(db.bind) as replacement:
        current = worker.claim_discovery_job(replacement, 300)
        assert current.id == result['job_id'] and current.attempts == 2
    db.expire(stale)
    assert stale.attempts == 2
    monkeypatch.setattr(worker, 'aws_clients', lambda *a: pytest.fail('obsolete owner called AWS'))
    pipeline.run(db, source, None, stale)
    with pytest.raises(worker.DiscoveryJobCancelled):
        worker.release_discovery_for_maintenance(db, stale, resource_reason=reason)
    db.refresh(stale)
    assert stale.state == 'RUNNING' and stale.attempts == 2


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


def test_ui_pilot_requires_admin_and_legacy_pipeline_rejects_incremental_fields():
    for path in ('waves/incremental', 'wave-configurations/1/incremental-scope',
                 'wave-configurations/1/incremental-discovery'):
        role = m.auth_route_requirement('/api/sources/1/' + path, 'POST')
        assert role == m.ConsoleRole.ADMIN
        assert not m.auth_role_permits('VIEWER', role)
        assert not m.auth_role_permits('OPERATOR', role)
        assert m.auth_role_permits('ADMIN', role)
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
