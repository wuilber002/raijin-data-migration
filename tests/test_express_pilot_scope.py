"""The operational scope check never changes leases or authorizes a pilot."""
import json

import pytest
from sqlalchemy import select, text

from app import express_priority, incremental_pipeline as inc, main
from app.express_pilot_scope import ApprovedBatch, inspect_batch as inspect_scope
from test_express_dispatch_control import stable_discovery_resources
from test_express_dispatch_window import publish_test_budget, seed_boundary_load
from express_test_window import set_slack
from test_incremental_pipeline import inventory, listed_batch, listing, page, scope, session


def _freeze_listing(listing, monkeypatch):
    db, source, _, _ = listing
    listed_batch(listing, 'approved-job', page('approved/one'))
    options = dict(job_id=db.scalar(select(inc.batches.c.job_id)), source_id=source.id,
                   project_id=source.migration_project_id, prefix='approved/', destination='target',
                   route='', max_objects=1, max_bytes=50 * 1024**3)
    approval = ApprovedBatch(**options, expected_fingerprint=inspect_scope(db, **options)['scope_fingerprint'])
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', approval)
    assert approval.matches(db)
    return approval


def test_scope_reads_persisted_identity_without_refreshing_worker_objects(listing, monkeypatch):
    from sqlalchemy import event

    db, _, _, _ = listing
    approval = _freeze_listing(listing, monkeypatch)
    member = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.object_key == 'approved/one')).one()
    original = member.version_id
    refreshed = []

    def on_refresh(target, *_):
        refreshed.append(target)

    event.listen(main.ObjectRecord, 'refresh', on_refresh)
    try:
        update = main.ObjectRecord.__table__.update().where(main.ObjectRecord.id == member.id)
        db.execute(update.values(version_id='drift'))
        assert member.version_id == original
        assert not approval.matches(db)
        db.execute(update.values(version_id=original))
        assert approval.matches(db)
        assert not refreshed
    finally:
        event.remove(main.ObjectRecord, 'refresh', on_refresh)


def test_transfer_approval_requires_intact_run_ownership(listing, monkeypatch):
    db, _, _, _ = listing
    approval = _freeze_listing(listing, monkeypatch)
    wave = db.scalars(select(main.Wave)).one()
    run = db.get(main.DynamicPipelineRun, wave.pipeline_run_id)
    child = db.get(main.WaveCreationConfiguration, wave.creation_configuration_id)
    owner = inc.run_owners
    owned = owner.c.run_id == run.id
    parent_id = db.scalar(select(owner.c.configuration_id).where(owned))
    db.execute(owner.delete().where(owned))
    assert not approval.matches(db)
    db.execute(owner.insert().values(run_id=run.id, configuration_id=child.id))
    assert not approval.matches(db, required_wave_id=wave.id)
    db.execute(owner.update().where(owned).values(configuration_id=parent_id))
    assert approval.matches(db)
    original_params = child.parameters_json
    for changes in (dict(parent_revision=0), dict(incremental_job_id=approval.job_id + 1),
                    dict(parent_configuration_id=child.id), dict(pipeline_priority=False),
                    dict(approved_route='other/')):
        child.parameters_json = json.dumps(dict(json.loads(original_params), **changes))
        assert not approval.matches(db), changes
    child.parameters_json = original_params
    for record, attribute, replacement in (
        (run, 'planner_version', 'unknown'),
        (run, 'selection_prefix', 'another/'), (run, 'selection_storage_class', 'GLACIER'),
        (child, 'mode', 'dynamic'), (child, 'revision', child.revision + 1),
        (child, 'parameters_json', '{}'), (child, 'parameters_json', 'invalid'),
    ):
        original = getattr(record, attribute)
        setattr(record, attribute, replacement)
        assert not approval.matches(db, required_run_id=run.id), attribute
        setattr(record, attribute, original)
        assert approval.matches(db), attribute


@pytest.mark.parametrize('evidence', ['both', 'policy', 'batch'])
def test_manual_restore_cannot_reset_parked_express_copy(listing, monkeypatch, evidence):
    from fastapi import HTTPException

    db, _, _, _ = listing
    _freeze_listing(listing, monkeypatch)
    wave = db.scalars(select(main.Wave)).one()
    obj = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id == wave.id)).one()
    wave.status = 'TRANSFER_DRAINING'
    obj.state, obj.restored_at = 'RESTORED', main.utcnow()
    obj.multipart_upload_id, obj.multipart_upload_marker = 'parked', 'marker'
    obj.multipart_part_size = obj.transfer_progress_bytes = 64 * 1024**2
    assert main.enqueue_available_transfer_objects(db, wave) == 1
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='READY')
    db.add(task)
    if evidence == 'policy':
        db.execute(inc.batch_runs.delete().where(inc.batch_runs.c.run_id == wave.pipeline_run_id))
    if evidence == 'batch':
        db.execute(express_priority.policies.delete().where(express_priority.policies.c.wave_id == wave.id))
    db.commit()
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)
    item = db.scalars(select(main.TransferQueueItem).where(main.TransferQueueItem.object_id == obj.id)).one()
    assert item.state == 'MULTIPART_RESUME'
    for action in (
        lambda: main.reprocess_wave(wave.id, main.WaveReprocessRequest(approve_new_restore=True), db),
        lambda: main.reprocess_preview(wave.id, db, managed_read=True),
        lambda: main.retry_restore_evidence(wave.id, db),
        lambda: main.resume_restore_evidence_poll(wave.id, 1, db),
        lambda: main.approve_individual_restore(wave.id, 1, obj.id, main.DeepAuditStart(confirmed=True), db),
    ):
        with pytest.raises(HTTPException) as error:
            action()
        assert error.value.status_code == 409
        assert error.value.headers['X-Raijin-Error-Code'] == 'EXPRESS_RESTORE_FORBIDDEN'
        db.rollback()
    assert wave.status == 'TRANSFER_DRAINING' and obj.state == 'RESTORED' and obj.restored_at
    assert (obj.multipart_upload_id, obj.transfer_progress_bytes) == ('parked', 64 * 1024**2)
    assert item.state == 'MULTIPART_RESUME' and task.state == 'READY'
    assert not db.scalar(select(main.Task.id).where(main.Task.kind != 'TRANSFER_CONTINUOUS'))
    if evidence == 'both':
        from app import copy_retry

        obj.state = item.state = 'FAILED'
        db.commit()
        selection = copy_retry.RetryRequest(confirmed=True, items=copy_retry.preview(db, wave.id)['items'])
        result = copy_retry.retry(db, wave.id, selection, actor='operator')
        assert result['requeued'] == 1 and result['restore_submitted'] is False
        assert item.state == 'MULTIPART_RESUME' and obj.multipart_upload_id == 'parked'
        assert not db.scalar(select(main.RestoreAttempt.id))


def test_manual_queue_does_not_submit_express_restore(listing, monkeypatch):
    from fastapi import HTTPException

    db, source, _, _ = listing
    _freeze_listing(listing, monkeypatch)
    wave = db.scalars(select(main.Wave)).one()
    wave.status = 'PLANNED'
    ordinary = main.Wave(source_id=source.id, name='ordinary', max_bytes=10**12,
                         restore_days=3, restore_tier='BULK', status='PLANNED')
    db.add(ordinary)
    db.commit()
    for action, target in ((main.queue_planned_wave, wave), (main.queue_all_planned_waves, source)):
        with pytest.raises(HTTPException) as error:
            action(target.id, db)
        assert error.value.status_code == 409
        assert error.value.headers['X-Raijin-Error-Code'] == 'EXPRESS_RESTORE_FORBIDDEN'
        assert wave.status == ordinary.status == 'PLANNED'
        assert not db.scalar(select(main.Task.id))
    wave.status = 'PAUSED'
    db.commit()
    with pytest.raises(HTTPException) as error:
        main.resume_wave(wave.id, db)
    assert error.value.headers['X-Raijin-Error-Code'] == 'EXPRESS_RESTORE_FORBIDDEN'
    assert wave.status == 'PAUSED'
    main.queue_planned_wave(ordinary.id, db)
    assert db.scalars(select(main.Task)).one().wave_id == ordinary.id


@pytest.mark.parametrize('evidence', ['both', 'policy', 'batch'])
def test_paused_express_batch_cannot_be_detached_by_legacy_actions(listing, monkeypatch, evidence):
    from fastapi import HTTPException

    db, _, _, _ = listing
    approval = _freeze_listing(listing, monkeypatch)
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)
    wave = db.scalars(select(main.Wave)).one()
    run_id, wave_id = wave.pipeline_run_id, wave.id
    main.pause_wave(wave_id, db)
    if evidence == 'policy':
        db.execute(inc.batch_runs.delete().where(inc.batch_runs.c.run_id == run_id))
    if evidence == 'batch':
        db.execute(express_priority.policies.delete().where(express_priority.policies.c.wave_id == wave_id))
    db.commit()
    for action in (
        lambda: main.delete_wave(wave_id, db),
        lambda: main.import_pipeline_recovery_preview(run_id, db, managed_read=True),
        lambda: main.recover_import_pipeline(run_id, main.PipelineRecoveryRequest(confirmed=True), db),
    ):
        with pytest.raises(HTTPException) as error:
            action()
        assert error.value.status_code == 409
        assert error.value.headers['X-Raijin-Error-Code'] == 'EXPRESS_BATCH_OWNED'
        db.rollback()
    assert wave.status == 'PAUSED'
    assert db.scalars(select(main.DynamicPipelineRun.id)).all() == [run_id]
    assert not db.get(main.PipelineRecovery, run_id)
    assert approval.matches(db) == (evidence == 'both')


def test_transfer_approval_refuses_restore_work_even_without_job_id(listing, monkeypatch):
    from dataclasses import asdict

    db, source, _, _ = listing
    approval = _freeze_listing(listing, monkeypatch)
    wave = db.scalars(select(main.Wave)).one()
    task = main.Task(wave_id=wave.id, kind='PREPARE_STANDARD', state='SUCCEEDED')
    db.add(task)
    db.commit()
    assert approval.matches(db)
    for kind, state in [('SUBMIT_BATCH_RESTORE', 'READY'), ('POLL_RESTORE', 'CANCELLED')]:
        task.kind, task.state = kind, state
        db.commit()
        assert not approval.matches(db)
        result = inspect_scope(db, **asdict(approval))
        assert result['reason'] == 'WAVE_RESTORE_OR_MEMBERSHIP_UNVERIFIED'
        assert 'scope_fingerprint' not in result
    unrelated = main.Wave(source_id=source.id, name='ordinary', max_bytes=10**12,
                          restore_days=3, restore_tier='BULK')
    db.add(unrelated)
    db.flush()
    task.wave_id = unrelated.id
    attempt = main.RestoreAttempt(wave_id=unrelated.id, aws_region=source.aws_region)
    db.add(attempt)
    db.commit()
    assert approval.matches(db)
    obj = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id == wave.id)).one()
    obj.restore_attempt_id = attempt.id
    db.commit()
    assert not approval.matches(db)


def test_fixed_batch_does_not_authorize_new_discovery(listing, monkeypatch):
    import pytest
    from fastapi import HTTPException
    from test_incremental_pipeline import request_body

    db, source, submit, _ = listing
    approval = _freeze_listing(listing, monkeypatch)
    with pytest.raises(HTTPException) as rejected:
        submit('another-list')
    assert rejected.value.status_code == 409
    db.rollback()
    with pytest.raises(HTTPException) as rejected:
        main.create_incremental_pipeline(source.id, request_body(prefix_uri='s3://config-bucket/other/'), db)
    assert rejected.value.status_code == 409
    db.rollback()
    assert not main.list_wave_configurations(source.id, None, 50, db, persisted_only=True)['incremental_enabled']
    assert db.scalars(select(main.DiscoveryJob.id)).all() == [approval.job_id]
    assert approval.matches(db)


def test_fixed_batch_preserves_other_discovery_cursor_and_ordinary_claim(listing, monkeypatch):
    from datetime import timedelta
    from app import real_worker as worker

    db, source, submit, step = listing
    approval = _freeze_listing(listing, monkeypatch)
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', None)
    submit('pending-job')
    pending = step(lambda **kw: page('approved/next', token='resume-here'))
    pending.available_at = main.utcnow() - timedelta(minutes=1)
    ordinary = main.DiscoveryJob(source_id=source.id, mode='REMOTE_LIST')
    db.add(ordinary)
    db.commit()
    attempts = pending.attempts
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', approval)
    assert worker.claim_discovery_job(db, 300).id == ordinary.id
    ordinary.state = 'SUCCEEDED'
    db.commit()
    assert worker.claim_discovery_job(db, 300) is None
    db.refresh(pending)
    assert pending.state == 'READY' and pending.attempts == attempts
    assert db.scalar(select(inc.batches.c.cursor).where(inc.batches.c.job_id == pending.id)) == 'resume-here'
    assert approval.matches(db)


def test_fixed_batch_stops_a_claimed_listing_before_provider_access(listing, monkeypatch):
    import pytest
    from app import real_worker as worker

    db, source, submit, _ = listing
    approval = _freeze_listing(listing, monkeypatch)
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', None)
    job_id = submit('pending-job')['job_id']
    job = worker.claim_discovery_job(db, 300)
    assert job.id == job_id
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', approval)
    monkeypatch.setattr(worker, 'aws_clients', lambda *_: pytest.fail('Unexpected AWS client'))
    inc.run(db, source, None, job)
    db.refresh(job)
    assert job.state == 'READY' and not job.worker_id and not job.lease_expires_at
    assert not job.checkpoint_pages_completed
    assert worker.claim_discovery_job(db, 300) is None


def test_fixed_batch_only_admits_the_inspected_run(listing, monkeypatch):
    db, source, _, _ = listing
    approval = _freeze_listing(listing, monkeypatch)
    approved_run = db.scalar(select(main.DynamicPipelineRun))
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', None)
    listed_batch(listing, 'another-job', page('approved/two'))
    other = db.scalar(select(main.DynamicPipelineRun).where(main.DynamicPipelineRun.id != approved_run.id))
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', approval)
    assert main.wave_configurations.admit_run(db, approved_run)
    assert not approval.matches(db, required_run_id=other.id)
    assert not main.wave_configurations.admit_run(db, other)
    obj = db.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == 'approved/one'))
    obj.version_id = 'replaced'
    db.flush()
    assert not main.wave_configurations.admit_run(db, approved_run)


def test_materialized_batch_scope_checks_exact_membership_and_both_caps(listing, monkeypatch):
    db, source, _, _ = listing
    listed_batch(listing, 'scope-inspection', page('approved/private-one', 'approved/private-two'))
    job_id = db.scalar(select(inc.batches.c.job_id))
    options = dict(job_id=job_id, project_id=source.migration_project_id, source_id=source.id,
                   prefix='approved/', destination='target', route='', max_objects=2,
                   max_bytes=100 * 1024**3)
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)

    def check(reason, **changes):
        result = inspect_scope(db, **(options | changes))
        assert result['reason'] == reason
        assert result['pilot_authorized'] is False
        assert result['scope_matches'] == (reason == 'MATCH')
        assert 'approved/' not in repr(result) and 'target' not in repr(result)
        return result

    db.rollback()
    if db.bind.dialect.name == 'postgresql':
        db.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
    result = check('MATCH')
    assert result['objects'] == 2 and result['bytes'] == options['max_bytes']
    assert result['all_objects_multipart'] and result['below_multipart_objects'] == 0
    assert check('MATCH', require_all_multipart=True) == result
    fingerprint = result['scope_fingerprint']
    assert result['scope_format'] == 1 and len(fingerprint) == 64
    assert check('MATCH', expected_fingerprint=fingerprint) == result
    check('WAVE_MEMBERSHIP_UNVERIFIED', required_wave_id=98765)
    assert check('MATCH', max_objects=3)['scope_fingerprint'] != fingerprint
    check('SCOPE_FINGERPRINT_MISMATCH', expected_fingerprint='0' * 64)
    check('BYTE_LIMIT_EXCEEDED', max_bytes=options['max_bytes'] - 1)
    check('OBJECT_LIMIT_EXCEEDED', max_objects=1)
    check('CONFIGURATION_SCOPE_MISMATCH', project_id=options['project_id'] + 1)
    check('CONFIGURATION_SCOPE_MISMATCH', prefix='approved/narrower/')
    check('CONFIGURATION_SCOPE_MISMATCH', route='changed')
    check('CONFIGURATION_SCOPE_MISMATCH', destination='changed')
    check('BATCH_NOT_FOUND', job_id=job_id + 1)
    db.rollback()
    wave = db.scalar(select(main.Wave))
    wave.batch_job_id = 'unexpected'
    db.flush()
    check('WAVE_RESTORE_OR_MEMBERSHIP_UNVERIFIED')
    wave.batch_job_id = None
    obj = db.scalar(select(main.ObjectRecord).where(main.ObjectRecord.wave_id == wave.id).limit(1))
    obj.wave_id = None
    db.flush()
    check('WAVE_RESTORE_OR_MEMBERSHIP_UNVERIFIED')
    obj.wave_id = wave.id
    obj.version_id = 'new-version'
    db.flush()
    check('SCOPE_FINGERPRINT_MISMATCH', expected_fingerprint=fingerprint)
    obj.version_id = None
    db.execute(inc.items.update().where(inc.items.c.object_key == 'approved/private-one').values(etag='different'))
    db.flush()
    check('LISTING_IDENTITY_MISMATCH')


def test_unfinished_batch_is_not_a_candidate(listing):
    db, source, submit, _ = listing
    job_id = submit('scope-unfinished')['job_id']
    result = inspect_scope(db, job_id=job_id, project_id=source.migration_project_id,
                           source_id=source.id, prefix='approved/', destination='target',
                           route='', max_objects=1, max_bytes=50 * 1024**3)
    assert result['reason'] == 'BATCH_NOT_FINALIZED'
    assert db.scalar(select(main.Wave.id)) is None


def test_ordered_joins_are_local_to_the_preflight_transaction(listing):
    import pytest
    from sqlalchemy.orm import Session
    from app.express_pilot_scope import bound_pilot_reads

    db = listing[0]
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL planning settings')
    with db.bind.connect() as conn, Session(bind=conn) as check:
        original = check.scalar(text('SHOW join_collapse_limit'))
        check.rollback()
        with check.begin():
            check.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
            check.execute(text('SET LOCAL join_collapse_limit = 6'))
            check.execute(text("SET LOCAL statement_timeout = '150ms'"))
            check.execute(text("SET LOCAL lock_timeout = '80ms'"))
            bound_pilot_reads(check)
            assert check.scalar(text('SHOW join_collapse_limit')) == '6'
            bound_pilot_reads(check, ordered_joins=True)
            assert check.scalar(text('SHOW join_collapse_limit')) == '1'
            assert check.scalar(text('SHOW statement_timeout')) == '150ms'
            assert check.scalar(text('SHOW lock_timeout')) == '80ms'
        assert check.scalar(text('SHOW join_collapse_limit')) == original


def test_postgres_scope_timeout_preserves_parent_transaction(listing, monkeypatch):
    import pytest
    from sqlalchemy.exc import OperationalError

    db, _, _, _ = listing
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Scope timeout uses PostgreSQL settings and savepoints')
    approval = ApprovedBatch(1, 1, 1, 'approved/', 'target', '', 1, 100, 'e' * 64)
    db.execute(text("SET LOCAL statement_timeout = '2s'"))
    db.execute(text("SET LOCAL lock_timeout = '70ms'"))

    def check(_, session):
        assert session.scalar(text('SHOW statement_timeout')) == '250ms'
        assert session.scalar(text('SHOW lock_timeout')) == '70ms'
        return True

    monkeypatch.setattr(ApprovedBatch, '_matches', check)
    assert approval.matches(db)
    assert db.scalar(text('SHOW statement_timeout')) == '2s'

    def slow(_, session):
        session.execute(text('SELECT pg_sleep(1)'))
        pytest.fail('The scope query bypassed the statement limit')

    monkeypatch.setattr(ApprovedBatch, '_matches', slow)
    assert not approval.matches(db)
    with pytest.raises(OperationalError) as error:
        approval.matches(db, propagate_database_error=True)
    assert error.value.orig.sqlstate == '57014'
    assert db.scalar(text('SELECT 1')) == 1
    assert db.scalar(text('SHOW statement_timeout')) == '2s'
    assert db.scalar(text('SHOW lock_timeout')) == '70ms'


def test_postgres_scope_read_cost_at_pilot_object_cap(listing, record_property):
    from math import ceil
    from time import perf_counter
    from types import SimpleNamespace

    import pytest
    from sqlalchemy import event
    from sqlalchemy.orm import sessionmaker
    from app.express_pilot_scope import MAX_OBJECTS

    db, source, _, _ = listing
    engine = db.bind
    if engine.dialect.name != 'postgresql':
        pytest.skip('Scope cost evidence requires PostgreSQL')
    data = page(*(f'approved/fixture-{i:03}' for i in range(MAX_OBJECTS)))
    for item in data['Contents']:
        item['Size'] = 10 * 1024**2
    listed_batch(listing, 'scope-max-cost', data)
    wave_id = db.scalar(select(main.Wave.id).limit(1))
    options = dict(job_id=db.scalar(select(inc.batches.c.job_id)), project_id=source.migration_project_id,
                   source_id=source.id, prefix='approved/', destination='target', route='',
                   max_objects=MAX_OBJECTS, max_bytes=MAX_OBJECTS * 10 * 1024**2)
    baseline = inspect_scope(db, **options)
    assert baseline['scope_matches'] and baseline['objects'] == MAX_OBJECTS
    approval = ApprovedBatch(**options, expected_fingerprint=baseline['scope_fingerprint'])
    candidate = SimpleNamespace(wave_id=wave_id, project_id=options['project_id'], source_id=options['source_id'])
    db.rollback()

    reads, elapsed = [], []
    factory = sessionmaker(bind=engine)

    def observe(_connection, _cursor, statement, *_):
        sql = ' '.join(statement.lower().split())
        if sql.startswith('select '):
            reads.append(sql)

    event.listen(engine, 'before_cursor_execute', observe)
    try:
        for _ in range(40):
            reads.clear()
            started = perf_counter()
            with factory() as check:
                assert approval.matches_item(check, candidate)
            elapsed.append((perf_counter() - started) * 1000)
            assert len(reads) <= 8
            object_reads = [sql for sql in reads if 'from objects' in sql or 'join objects' in sql]
            assert object_reads and all('limit' in sql for sql in object_reads)
            assert all('metadata_json' not in sql and 'multipart_parts_json' not in sql for sql in object_reads)
    finally:
        event.remove(engine, 'before_cursor_execute', observe)

    p95 = sorted(elapsed)[ceil(.95 * len(elapsed)) - 1]
    record_property('express_max_batch_scope_p95_ms', p95)
    print(f'EXPRESS_APPROVED_SCOPE_{MAX_OBJECTS} p95_ms={p95:.2f} max_ms={max(elapsed):.2f} selects={len(reads)}')


def test_scoped_concurrent_part_preflight_at_pilot_cap(listing, monkeypatch, record_property):
    """Time the real last check for four siblings; never issue an SDK call."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier, get_ident
    from time import perf_counter

    import pytest
    from sqlalchemy import event
    from sqlalchemy.orm import sessionmaker
    from app import express_window_reservation as windows, real_worker as worker
    from app.express_pilot_scope import MAX_OBJECTS
    from test_express_priority import snapshot

    db, source, _, _ = listing
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Parallel preflights require independent PostgreSQL sessions')
    listed_batch(listing, 'scoped-load', page(*(f'approved/load-{i:03}' for i in range(MAX_OBJECTS))))
    options = dict(job_id=db.scalar(select(inc.batches.c.job_id)), project_id=source.migration_project_id,
                   source_id=source.id, prefix='approved/', destination='target', route='',
                   max_objects=MAX_OBJECTS, max_bytes=MAX_OBJECTS * 50 * 1024**3)
    report = inspect_scope(db, **options, require_all_multipart=True)
    assert report['scope_matches'] and report['objects'] == MAX_OBJECTS
    approval = ApprovedBatch(**options, expected_fingerprint=report['scope_fingerprint'])
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', approval)
    windows.metadata.create_all(db.connection())
    settings = main.runtime_settings(db)
    settings.multipart_part_size_mib = 64
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=4, effective_worker_cap=4))
    wave = db.scalars(select(main.Wave)).one()
    first, sibling = db.scalars(select(main.ObjectRecord).where(
        main.ObjectRecord.wave_id == wave.id).order_by(main.ObjectRecord.id).limit(2)).all()
    wave.status, first.state = 'TRANSFER_DRAINING', 'RESTORED'
    upload = ('scoped-upload', 'a' * 32, 64 * 1024**2)
    first.multipart_upload_id, first.multipart_upload_marker, first.multipart_part_size = upload
    main.enqueue_available_transfer_objects(db, wave)
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    db.add(task)
    db.commit()
    stamp = main.utcnow()
    point = snapshot(stamp)
    sessions = sessionmaker(bind=db.bind)
    seed_boundary_load(sessions, point)
    publish_test_budget(db, point)
    db.commit()
    monkeypatch.setattr(main, 'utcnow', lambda: stamp)
    monkeypatch.setattr(worker, 'utcnow', lambda: stamp)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'SessionLocal', sessions)
    monkeypatch.setattr(express_priority, 'published', lambda *_, **__: point)
    claimed = worker.claim_continuous_transfer_batch(db, source, settings, task, max_items=1)
    assert [item.object_id for item in claimed] == [first.id]
    db.commit()
    gate = worker.express_dispatch_options(db, claimed[0], source)['express_window']
    db.commit()
    width = windows.MAX_BATCH_PARTS
    start = Barrier(width, timeout=15)
    timings = []
    identity_ms = []
    risk_ms = []
    membership_ms = []
    membership_statements = []
    coordinator = get_ident()

    def before(_conn, _cursor, sql, _params, context, _many):
        if 'FROM express_multipart_window_reservations' in sql and 'FROM transfer_queue_items' in sql:
            context.identity_started = perf_counter()
        # Exclude the coordinator's separate check when reserving each grant.
        if get_ident() != coordinator and 'ix_objects_express_slack' in sql and 'FROM transfer_queue_items' in sql:
            context.risk_started = perf_counter()
        if get_ident() != coordinator and 'FROM import_pipeline_items' in sql and 'objects.object_key' in sql:
            context.membership_started = perf_counter()
            if not membership_statements:
                membership_statements.append((sql, _params))

    def after(_conn, _cursor, _sql, _params, context, _many):
        if hasattr(context, 'identity_started'):
            identity_ms.append((perf_counter() - context.identity_started) * 1000)
        if hasattr(context, 'risk_started'):
            risk_ms.append((perf_counter() - context.risk_started) * 1000)
        if hasattr(context, 'membership_started'):
            membership_ms.append((perf_counter() - context.membership_started) * 1000)

    def preflight(number):
        start.wait()
        before = perf_counter()
        gate.before_part_call(issuance, upload, number, trace[number])
        return (perf_counter() - before) * 1000

    event.listen(db.bind, 'before_cursor_execute', before)
    event.listen(db.bind, 'after_cursor_execute', after)
    try:
        with ThreadPoolExecutor(max_workers=width) as pool:
            for turn in range(10):
                numbers = range(1 + turn * width, 1 + (turn + 1) * width)
                issuance, trace = windows.PartIssuance(), {}
                with gate.admit((upload[2],) * width, part_numbers=numbers, request_ids=trace,
                                upload_id=upload[0], issuance=issuance) as count:
                    assert count == width
                    # No payload or network: stand in for completed receipts only
                    # after every concurrent preflight has succeeded.
                    timings.extend(pool.map(preflight, numbers))
                    for number in numbers:
                        issuance.checkpointed(number, trace[number])
    finally:
        event.remove(db.bind, 'before_cursor_execute', before)
        event.remove(db.bind, 'after_cursor_execute', after)
    assert len(identity_ms) == len(timings)
    assert len(risk_ms) == len(timings)
    assert len(membership_ms) == len(timings)
    with db.bind.connect() as connection:
        connection.exec_driver_sql('SET LOCAL join_collapse_limit = 1')
        sql, params = membership_statements[0]
        plan = connection.exec_driver_sql(
            'EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + sql, params).scalar()[0]['Plan']

    def inventory_nodes(node):
        if node.get('Relation Name') == 'objects':
            yield node
        for child in node.get('Plans', ()):
            yield from inventory_nodes(child)

    probes = list(inventory_nodes(plan))
    assert len(probes) == 1 and probes[0]['Node Type'] in ('Index Scan', 'Index Only Scan'), probes
    assert 'object_id' in probes[0]['Index Cond']
    assert probes[0]['Actual Rows'] == 1 and probes[0]['Actual Loops'] == MAX_OBJECTS
    membership_p95 = sorted(membership_ms)[(95 * len(membership_ms) + 99) // 100 - 1]
    record_property('express_membership_concurrent_p95_ms', membership_p95)
    print(f'EXPRESS_MEMBERSHIP p95_ms={membership_p95:.2f} max_ms={max(membership_ms):.2f}')
    risk_p95 = sorted(risk_ms)[(95 * len(risk_ms) + 99) // 100 - 1]
    record_property('express_risk_concurrent_p95_ms', risk_p95)
    print(f'EXPRESS_RISK_CONCURRENT p95_ms={risk_p95:.2f} max_ms={max(risk_ms):.2f}')
    identity_p95 = sorted(identity_ms)[(95 * len(identity_ms) + 99) // 100 - 1]
    record_property('express_identity_p95_ms', identity_p95)
    print(f'EXPRESS_IDENTITY p95_ms={identity_p95:.2f} max_ms={max(identity_ms):.2f}')
    with pytest.raises(windows.CommitNotStarted, match='PILOT_SCOPE_UNVERIFIED'):
        with gate.admit(()):
            assert gate.issue_hold(upload) is None
            sibling.version_id = 'changed-after-approval'
            db.commit()
            gate.before_commit_call(point['payload']['valid_until'], upload)
    assert db.scalar(select(windows.reservation.c.id)) is None
    assert db.scalar(select(windows.part_requests.c.token)) is None
    assert db.scalar(select(main.RestoreAttempt.id)) is None
    p95 = sorted(timings)[(95 * len(timings) + 99) // 100 - 1]
    record_property('express_scoped_concurrent_preflight_p95_ms', p95)
    print(f'EXPRESS_SCOPED parts={len(timings)} width={width} objects={MAX_OBJECTS} '
          f'p95_ms={p95:.2f} max_ms={max(timings):.2f}')


def test_claim_and_executor_reject_outside_batch_and_fingerprint_drift(listing, monkeypatch):
    from datetime import timedelta
    from sqlalchemy.orm import sessionmaker
    from app import real_worker as worker
    from app.express_window_reservation import WindowUnavailable, metadata
    from test_express_priority import snapshot
    from test_restored_transfer_priority import queued
    import pytest

    db, source, _, _ = listing
    data = page('approved/a-small', 'approved/candidate')
    data['Contents'][0]['Size'] = worker.DIRECT_SHA_LIMIT
    listed_batch(listing, 'scope-candidate', data)
    job_id = db.scalar(select(inc.batches.c.job_id))
    wave = db.scalar(select(main.Wave))
    obj = db.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == 'approved/candidate'))
    small = db.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == 'approved/a-small'))
    options = dict(job_id=job_id, source_id=source.id, project_id=source.migration_project_id,
                   prefix='approved/', destination='target', route='', max_objects=2,
                   max_bytes=obj.size_bytes + small.size_bytes)
    report = inspect_scope(db, **options)
    assert report['scope_matches'] and not report['all_objects_multipart']
    assert report['below_multipart_objects'] == 1
    assert report['below_multipart_bytes'] == report['direct_copy_limit_bytes'] == worker.DIRECT_SHA_LIMIT
    strict = inspect_scope(db, **options, require_all_multipart=True)
    assert strict['reason'] == 'MULTIPART_MINIMUM_NOT_MET'
    assert not strict['scope_matches'] and not strict['pilot_authorized'] and 'scope_fingerprint' not in strict
    fingerprint = report['scope_fingerprint']
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH',
                        ApprovedBatch(**options, expected_fingerprint=fingerprint))
    metadata.create_all(db.connection())
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=4, effective_worker_cap=4))
    db.commit()
    normal_source, _, _, normal = queued(db, 'unrelated')
    assert express_priority.candidate(db, {normal.source_id}, main.utcnow(), claim=True) is None
    assert worker.express_dispatch_options(db, normal, normal_source) == {}

    # Make the exact candidate ready without a provider call.
    wave.status, obj.state = 'TRANSFER_DRAINING', 'RESTORED'
    item = db.scalar(select(main.TransferQueueItem).where(main.TransferQueueItem.object_id == obj.id))
    if item is None:
        item = main.TransferQueueItem(project_id=source.migration_project_id, source_id=source.id,
            wave_id=wave.id, object_id=obj.id, size_bytes=obj.size_bytes)
        db.add(item)
    item.state, item.available_at = 'READY', main.utcnow()
    small.state = 'RESTORED'
    small_item = db.scalar(select(main.TransferQueueItem).where(main.TransferQueueItem.object_id == small.id))
    if small_item is None:
        small_item = main.TransferQueueItem(project_id=source.migration_project_id, source_id=source.id,
            wave_id=wave.id, object_id=small.id, size_bytes=small.size_bytes)
        db.add(small_item)
    small_item.state, small_item.available_at = 'READY', item.available_at - timedelta(seconds=5)
    db.flush()
    point = snapshot(main.utcnow())
    monkeypatch.setattr(express_priority, 'published', lambda *_, **__: point)
    assert main.select_global_transfer_lane_candidate(
        db, {source.id, normal_source.id}, record_decision=False) is item
    assert express_priority.candidate(db, {source.id}, main.utcnow(), claim=True) is item
    assert small_item.state == 'READY' and small_item.attempts == 0
    item.state, item.lease_token = 'LEASED', 'test-lease'
    item.lease_expires_at = main.utcnow() + timedelta(minutes=1)
    db.commit()
    monkeypatch.setattr(worker, 'SessionLocal', sessionmaker(bind=db.bind))
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    gate = worker.express_dispatch_options(db, item, source)['express_window']
    obj.version_id = 'replaced'
    db.commit()
    with pytest.raises(WindowUnavailable, match='PILOT_SCOPE_UNVERIFIED'):
        with gate.admit((4,)):
            pytest.fail('A changed scope granted a part reservation')
    with pytest.raises(WindowUnavailable, match='PILOT_SCOPE_UNVERIFIED'):
        worker.express_dispatch_options(db, item, source)
    item.state = 'READY'
    item.lease_token = item.lease_expires_at = None
    db.add(main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='READY',
                     available_at=item.available_at))
    db.flush()
    assert express_priority.candidate(db, {source.id}, main.utcnow(), claim=True) is None
    # A rejected batch must not displace an ordinary dispatcher before
    # the claim, or cause a running dispatcher to drain its slots.
    holds = []
    assert main.select_global_transfer_lane_candidate(
        db, {source.id, normal_source.id}, express_holds=holds) is normal
    assert [decision[2] for decision in holds] == ['PILOT_SCOPE_UNVERIFIED']
    assert not worker.global_lane_has_competing_ready_item(db, normal_source.id)
    assert not worker.running_guest_needs_spare_slots(
        db, normal_source.id, source.id, main.utcnow(), guest_has_active_copy=True)
    assert item.attempts == 0 and not item.lease_token
    assert item.size_bytes > worker.DIRECT_SHA_LIMIT
    obj.version_id = None
    db.flush()
    assert worker.global_lane_has_competing_ready_item(db, normal_source.id)


def test_scoped_claim_screens_one_part_and_blocks_a_second_lease(listing, monkeypatch):
    from datetime import timedelta
    from app import real_worker as worker, restore_slack
    from app.express_window_reservation import metadata
    from test_express_priority import snapshot

    db, source, _, _ = listing
    listed_batch(listing, 'partial-window', page('approved/first', 'approved/second'))
    first, second = db.scalars(select(main.ObjectRecord).where(
        main.ObjectRecord.wave_id.is_not(None)).order_by(main.ObjectRecord.object_key)).all()
    wave = db.get(main.Wave, first.wave_id)
    options = dict(job_id=db.scalar(select(inc.batches.c.job_id)), source_id=source.id,
                   project_id=source.migration_project_id, prefix='approved/', destination='target',
                   route='', max_objects=2, max_bytes=first.size_bytes + second.size_bytes)
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', ApprovedBatch(
        **options, expected_fingerprint=inspect_scope(db, **options)['scope_fingerprint']))
    metadata.create_all(db.connection())
    settings = main.runtime_settings(db)
    settings.multipart_part_size_mib = 64
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=3, effective_worker_cap=3))
    wave.status = 'TRANSFER_DRAINING'
    first.state = second.state = 'RESTORED'
    first.multipart_upload_id, first.multipart_upload_marker = 'checkpoint', 'marker'
    first.multipart_part_size = 512 * 1024**2
    main.enqueue_available_transfer_objects(db, wave)
    db.commit()
    older, newer = [db.scalar(select(main.TransferQueueItem).where(
        main.TransferQueueItem.object_id == obj.id)) for obj in (first, second)]
    stamp = main.utcnow()
    older.available_at = stamp - timedelta(minutes=1)
    db.commit()
    monkeypatch.setattr(main, 'utcnow', lambda: stamp)
    monkeypatch.setattr(worker, 'utcnow', lambda: stamp)
    point = snapshot(stamp)
    monkeypatch.setattr(express_priority, 'published', lambda *_, **__: point)
    budget = point['payload']

    def choose(slack):
        set_slack(budget, slack)
        return express_priority.candidate(db, {source.id}, stamp)

    # At 800 Mbps, the new upload needs 1 s plus 5 s for the checkpoint;
    # the frozen part needs 6 s plus 5 s. Exact equality is not enough.
    assert choose(6) is None
    assert choose(11) is newer
    assert choose(12) is older
    assert restore_slack.simulate(budget, first.size_bytes, stamp) == 'INSUFFICIENT_SLACK'
    budget['valid_until'] = stamp + timedelta(seconds=6)
    assert choose(100) is None
    budget['valid_until'] = stamp + timedelta(seconds=30)
    budget['healthy_samples'] = 1
    assert choose(100) is None
    budget['healthy_samples'] = 2
    assert choose(-1) is None
    assert choose(100) is older
    # An empty controller after a drain can screen one part, never treat
    # missing, busy, or explicitly unavailable capacity as an idle slot.
    lane = db.get(main.RuntimeLaneControlState, 1)
    lane.approved_workers = lane.effective_worker_cap = 0
    lane.host_worker_cap = 8
    lane.decision_reason = 'no eligible backlog'
    db.flush()
    assert choose(100) is older
    lane.decision_reason = 'critical expiry mode; no eligible backlog'
    db.flush()
    assert choose(100) is older
    assert choose(-1) is None
    for field, value in [('host_worker_cap', 0), ('host_worker_cap', None),
                         ('active_workers', 1), ('target_workers', 1),
                         ('decision_reason', 'unavailable')]:
        original = getattr(lane, field)
        setattr(lane, field, value)
        db.flush()
        assert choose(100) is None
        setattr(lane, field, original)
    budget['occupancy'].update(leased_objects=1, batches={'11': 4})
    assert choose(100) is None
    budget['occupancy'].update(leased_objects=0, batches={})
    assert lane.approved_workers == lane.effective_worker_cap == 0
    lane.approved_workers = lane.effective_worker_cap = 3
    db.flush()
    assert worker._continuous_ready_item_count(db, source.id, stamp) == 2
    assert worker._continuous_global_ready_item_count(db, stamp) == 2
    assert worker.ensure_transfer_task(db, wave, settings)
    db.commit()
    task = worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'}))
    assert task and task.wave_id == wave.id
    # A dispatcher must not yield its turn if the scope inspection
    # consumes the remaining checkpoint margin. The claim has the
    # same deadline even when its live restore-risk check is slow.
    from app import express_decisions
    budget['valid_until'] = stamp + timedelta(seconds=12)
    original = stamp
    initial_states = older.state, newer.state
    inspections = []
    with monkeypatch.context() as slow:
        verify = ApprovedBatch.matches_item

        def delayed_scope(*args):
            nonlocal stamp
            inspections.append(args[-1].id)
            result = verify(*args)
            stamp = original + timedelta(seconds=6)
            return result

        slow.setattr(ApprovedBatch, 'matches_item', delayed_scope)
        assert choose(100) is None
        assert inspections == [older.id]
    stamp = original
    with monkeypatch.context() as slow:
        risk = express_priority.risk_pending

        def delayed_risk(*args):
            nonlocal stamp
            result = risk(*args)
            stamp = original + timedelta(seconds=6)
            return result

        slow.setattr(express_priority, 'risk_pending', delayed_risk)
        assert not worker.claim_continuous_transfer_batch(db, source, settings, task)
        decision = express_decisions.latest(db.connection(), [wave.id])[wave.id]
        assert decision['reason'] == 'INSUFFICIENT_SLACK'
        assert (older.state, newer.state) == initial_states and older.attempts == newer.attempts == 0
        assert not older.lease_token and not newer.lease_token
    point.update(snapshot(stamp))
    budget = point['payload']
    with monkeypatch.context() as changed:
        db.add_all(main.RuntimeLaneMeasurement(observed_at=stamp-timedelta(seconds=age),
            aggregate_mbps=900, active_workers=2) for age in (0, 10, 20))
        db.flush()
        budget['sample_basis'] = restore_slack.sample_basis(restore_slack.recent_samples(db.connection()))

        def correct_rate(*args):
            result = risk(*args)
            db.get(main.RuntimeLaneMeasurement, budget['sample_basis'][1][0]).aggregate_mbps = 10
            db.flush()
            return result

        changed.setattr(express_priority, 'risk_pending', correct_rate)
        assert not worker.claim_continuous_transfer_batch(db, source, settings, task)
        assert express_decisions.latest(db.connection(), [wave.id])[wave.id]['reason'] == 'NEW_INPUT'
        assert (older.state, newer.state) == initial_states and older.attempts == newer.attempts == 0
        assert not older.lease_token and not newer.lease_token
    db.get(main.RuntimeLaneMeasurement, budget['sample_basis'][1][0]).aggregate_mbps = 900
    db.flush()
    assert worker.claim_continuous_transfer_batch(db, source, settings, task) == [older]
    db.commit()
    assert older.state == 'LEASED' and first.multipart_upload_id == 'checkpoint'
    # Even a lease already accounted in the snapshot cannot share the pilot.
    budget['occupancy'].update(batches={str(older.id): older.dispatch_batch_id}, leased_objects=1)
    assert choose(100) is None
    assert newer.state == 'READY' and newer.attempts == 0


def test_scoped_fit_looks_past_full_parts_at_batch_cap(listing, monkeypatch):
    from datetime import timedelta
    from app import real_worker as worker
    from app.express_pilot_scope import MAX_OBJECTS
    from app.express_window_reservation import metadata
    from test_express_priority import snapshot

    db, source, _, _ = listing
    part = 512 * 1024**2
    data = page(*(f'approved/file-{i:03}' for i in range(MAX_OBJECTS)))
    for entry in data['Contents']:
        entry['Size'] = part + 1
    listed_batch(listing, 'fit-at-cap', data)
    wave = db.scalars(select(main.Wave)).one()
    options = dict(job_id=db.scalar(select(inc.batches.c.job_id)), source_id=source.id,
                   project_id=source.migration_project_id, prefix='approved/', destination='target',
                   route='', max_objects=MAX_OBJECTS, max_bytes=MAX_OBJECTS * (part + 1))
    approval = ApprovedBatch(**options, expected_fingerprint=inspect_scope(db, **options)['scope_fingerprint'])
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', approval)
    metadata.create_all(db.connection())
    settings = main.runtime_settings(db)
    settings.multipart_part_size_mib = 512
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=3, effective_worker_cap=3))
    wave.status = 'TRANSFER_DRAINING'
    objects = db.scalars(select(main.ObjectRecord).where(
        main.ObjectRecord.wave_id == wave.id).order_by(main.ObjectRecord.id)).all()
    for obj in objects:
        obj.state = 'RESTORED'
    main.enqueue_available_transfer_objects(db, wave)
    db.commit()
    items = db.scalars(select(main.TransferQueueItem).where(
        main.TransferQueueItem.wave_id == wave.id).order_by(main.TransferQueueItem.object_id)).all()
    assert len(items) == MAX_OBJECTS
    stamp = main.utcnow()
    for index, current in enumerate(items):
        current.available_at = stamp - timedelta(seconds=MAX_OBJECTS-index)
    last = objects[-1]
    last.multipart_upload_id, last.multipart_upload_marker = 'saved', 'marker'
    last.multipart_part_size, last.transfer_progress_bytes = part, part
    items[-1].state = 'MULTIPART_RESUME'
    db.commit()
    monkeypatch.setattr(main, 'utcnow', lambda: stamp)
    monkeypatch.setattr(worker, 'utcnow', lambda: stamp)
    point = snapshot(stamp)
    monkeypatch.setattr(express_priority, 'published', lambda *_, **__: point)
    budget = point['payload']
    probes = []
    check = express_priority.shared_capacity

    def count(*args, **kwargs):
        probes.append(args[2].id)
        return check(*args, **kwargs)

    monkeypatch.setattr(express_priority, 'shared_capacity', count)

    def choose(slack):
        probes.clear()
        db.flush()
        set_slack(budget, slack)
        return express_priority.candidate(db, {source.id}, stamp)

    assert choose(7) is None  # A progress counter is not a part receipt.
    assert probes == [items[0].id, items[-1].id]
    # A smaller frozen part also qualifies when the default width does not.
    peer = objects[-2]
    peer.multipart_upload_id, peer.multipart_upload_marker = 'other', 'other-marker'
    peer.multipart_part_size = 64 * 1024**2
    assert choose(7) is items[-2]
    assert probes == [items[0].id, items[-2].id]
    peer.multipart_part_size = part
    db.add(main.MultipartCheckpointPart(object_id=last.id, part_number=1, size_bytes=part,
        etag='saved', checksum_sha256=worker.sha256_b64(b'saved')))
    assert choose(7) is items[-1]
    assert probes == [items[0].id, items[-1].id]
    assert choose(12) is items[0]  # No reordering when the oldest fits.
    assert choose(6) is None
    assert choose(7) is items[-1]
    # Do not drain the normal lane for a tail in a changed batch.
    objects[1].version_id = 'changed'
    assert choose(7) is None
    objects[1].version_id = None
    db.flush()
    assert worker.ensure_transfer_task(db, wave, settings)
    db.commit()
    task = worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'}))
    assert task and worker.claim_continuous_transfer_batch(db, source, settings, task) == [items[-1]]
    db.commit()
    assert items[-1].state == 'LEASED' and last.multipart_upload_id == 'saved'
    assert all(row.state == 'READY' and not row.lease_token and not row.attempts for row in items[:-1])


def _parked_batch(listing, monkeypatch):
    from datetime import timedelta
    from app import real_worker as worker
    from app.express_pilot_scope import MAX_OBJECTS
    from app.express_window_reservation import metadata
    from test_express_priority import snapshot

    db, source, _, _ = listing
    listed_batch(listing, 'parked-resumes', page(*(f'approved/file-{i:03}' for i in range(MAX_OBJECTS))))
    wave = db.scalars(select(main.Wave)).one()
    options = dict(job_id=db.scalar(select(inc.batches.c.job_id)), source_id=source.id,
                   project_id=source.migration_project_id, prefix='approved/', destination='target',
                   route='', max_objects=MAX_OBJECTS, max_bytes=MAX_OBJECTS * 50 * 1024**3)
    approval = ApprovedBatch(**options, expected_fingerprint=inspect_scope(db, **options)['scope_fingerprint'])
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', approval)
    metadata.create_all(db.connection())
    main.runtime_settings(db)
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=3, effective_worker_cap=3))
    wave.status = 'TRANSFER_DRAINING'
    objects = db.scalars(select(main.ObjectRecord).where(
        main.ObjectRecord.wave_id == wave.id).order_by(main.ObjectRecord.id)).all()
    for obj in objects:
        obj.state = 'RESTORED'
    main.enqueue_available_transfer_objects(db, wave)
    db.flush()
    items = db.scalars(select(main.TransferQueueItem).where(
        main.TransferQueueItem.wave_id == wave.id).order_by(main.TransferQueueItem.object_id)).all()
    assert len(items) == MAX_OBJECTS
    stamp = main.utcnow()
    width = worker.DIRECT_SHA_LIMIT
    invalid = [('upload', None, width), ('', 'marker', width), ('upload', '', width),
               ('\t', 'marker', width), ('upload', ' ', width),
               ('upload', 'marker', None), ('upload', 'marker', width - 1), (None, 'marker', width)]
    for index, (item, obj) in enumerate(zip(items, objects)):
        item.available_at = stamp - timedelta(seconds=MAX_OBJECTS-index)
        if item is not items[-1]:
            item.state = 'MULTIPART_RESUME'
            obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = invalid[index % len(invalid)]
    db.commit()
    monkeypatch.setattr(main, 'utcnow', lambda: stamp)
    point = snapshot(stamp)
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    monkeypatch.setattr(express_priority, 'published', lambda *_, **__: point)
    assert approval.matches(db)
    return db, source, stamp, items, objects


def test_scoped_orphan_parts_do_not_consume_a_turn_or_defer_restores(listing, monkeypatch):
    from app import express_admission, real_worker as worker

    db, source, stamp, items, objects = _parked_batch(listing, monkeypatch)
    # A missing upload identity does not make residual evidence a fresh upload.
    for obj in objects[:4]:
        obj.multipart_upload_id = obj.multipart_upload_marker = obj.multipart_part_size = None
    objects[3].transfer_progress_bytes = 4096
    objects[0].multipart_part_size = worker.DIRECT_SHA_LIMIT
    objects[1].multipart_parts_json = '{"1":{"etag":"saved"}}'
    part = main.MultipartCheckpointPart(object_id=objects[2].id, part_number=1,
        size_bytes=worker.DIRECT_SHA_LIMIT, etag='saved', checksum_sha256=worker.sha256_b64(b'saved'))
    db.add(part)
    db.commit()
    archive = main.Wave(restore_days=1)
    assert express_admission.preflight(db, archive, 8_200_000_000_000, False).reason == 'WITHIN_CAPACITY'
    assert worker._continuous_global_ready_item_count(db, stamp) == 1
    assert worker._continuous_ready_item_count(db, source.id, stamp) == 1
    assert express_priority.candidate(db, {source.id}, stamp) is items[-1]
    assert express_priority.candidate(db, {source.id}, stamp, claim=True) is items[-1]
    items[-1].state = 'CANCELLED'
    db.commit()
    assert express_admission.preflight(db, archive, 8_200_000_000_000, False).reason == 'NO_EXPRESS'
    assert express_priority.candidate(db, {source.id}, stamp, claim=True) is None
    assert all(not row.lease_token and not row.attempts for row in items)
    assert objects[0].multipart_part_size == worker.DIRECT_SHA_LIMIT
    assert objects[1].multipart_parts_json == '{"1":{"etag":"saved"}}'
    assert objects[3].transfer_progress_bytes == 4096
    assert db.get(main.MultipartCheckpointPart, (objects[2].id, 1)).etag == 'saved'


def test_scoped_resume_requires_a_representable_part_count(listing, monkeypatch):
    from app import raiju_multipart, real_worker as worker
    from app.express_window_reservation import metadata
    from test_express_priority import snapshot

    db, source, _, _ = listing
    width = raiju_multipart.DIRECT_SHA_LIMIT
    size = width * raiju_multipart.MAX_MULTIPART_PARTS
    data = page('approved/over', 'approved/boundary')
    for entry, amount in zip(data['Contents'], (size + 1, size)):
        entry['Size'] = amount
    listed_batch(listing, 'part-count-limit', data)
    options = dict(job_id=db.scalar(select(inc.batches.c.job_id)), source_id=source.id,
                   project_id=source.migration_project_id, prefix='approved/', destination='target',
                   route='', max_objects=2, max_bytes=2 * size + 1)
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', ApprovedBatch(
        **options, expected_fingerprint=inspect_scope(db, **options)['scope_fingerprint']))
    metadata.create_all(db.connection())
    main.runtime_settings(db)
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=1, effective_worker_cap=1))
    wave = db.scalars(select(main.Wave)).one()
    wave.status = 'TRANSFER_DRAINING'
    for obj in db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id == wave.id)):
        obj.state = 'RESTORED'
        obj.multipart_upload_id, obj.multipart_upload_marker = 'upload', 'marker'
        obj.multipart_part_size = width
    main.enqueue_available_transfer_objects(db, wave)
    db.flush()
    over, boundary = db.scalars(select(main.TransferQueueItem).where(
        main.TransferQueueItem.wave_id == wave.id).order_by(main.TransferQueueItem.size_bytes.desc())).all()
    over.state = boundary.state = 'MULTIPART_RESUME'
    db.commit()
    stamp = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: stamp)
    monkeypatch.setattr(express_priority, 'published', lambda *_, **__: snapshot(stamp))
    assert worker._continuous_global_ready_item_count(db, stamp) == 1
    assert express_priority.candidate(db, {source.id}, stamp, claim=True) is boundary
    assert not over.attempts and not over.lease_token


def test_scoped_parked_uploads_do_not_hide_the_last_dispatchable_file(listing, monkeypatch):
    from app import real_worker as worker
    db, source, stamp, items, objects = _parked_batch(listing, monkeypatch)
    assert worker._continuous_global_ready_item_count(db, stamp) == 1
    assert worker._continuous_ready_item_count(db, source.id, stamp) == 1
    holds = []
    assert express_priority.candidate(db, {source.id}, stamp, holds=holds) is items[-1]
    assert [h[2] for h in holds] == ['PILOT_SCOPE_UNVERIFIED']
    assert express_priority.candidate(db, {source.id}, stamp, claim=True) is items[-1]
    assert all(not row.lease_token and not row.attempts for row in items[:-1])
    assert objects[0].multipart_upload_id == 'upload' and objects[0].multipart_upload_marker is None


@pytest.mark.parametrize('delivered', ['TRANSFERRED', 'VERIFIED'])
def test_expired_express_lease_preserves_recent_delivery_until_settlement(listing, monkeypatch, delivered):
    from datetime import timedelta
    from app import express_admission, real_worker as worker

    db, source, now, items, objects = _parked_batch(listing, monkeypatch)
    item, obj = items[-1], objects[-1]
    item.state, item.lease_token = 'LEASED', 'closing'
    item.lease_expires_at = now - timedelta(seconds=1)
    obj.state, obj.transferred_at = delivered, now
    obj.delivery_integrity_status, obj.delivery_integrity_verified_at = 'OCI_ACCEPTED', now
    db.commit()
    monkeypatch.setattr(worker, 'utcnow', lambda: now)
    # The receipt has committed but the dispatcher's settlement grace is still open.
    assert worker.recover_expired_continuous_item_leases(db, source) == 0
    assert (item.state, item.lease_token) == ('LEASED', 'closing')
    assert not worker._continuous_global_ready_item_count(db, now)
    now += timedelta(seconds=worker.CONTINUOUS_SETTLEMENT_GRACE_SECONDS)
    assert worker.recover_expired_continuous_item_leases(db, source) == 1
    assert item.state == 'TRANSFERRED' and item.lease_token is None
    assert main.utc_timestamp(item.transferred_at) == main.utc_timestamp(obj.transferred_at)
    assert worker.recover_expired_continuous_item_leases(db, source) == 0
    assert not db.scalar(select(main.RestoreAttempt.id))
    assert obj.delivery_integrity_status == 'OCI_ACCEPTED'
    assert express_admission.preflight(db, main.Wave(restore_days=1), 8_279_900_000_000, False).reason == 'NO_EXPRESS'


def test_scoped_dispatch_waits_for_both_clocks_and_keeps_future_demand(listing, monkeypatch):
    from datetime import timedelta
    from app import express_admission, real_worker as worker

    db, source, stamp, items, _ = _parked_batch(listing, monkeypatch)
    item = items[-1]
    wave = db.get(main.Wave, item.wave_id)
    item.available_at = stamp + timedelta(seconds=10)
    item.retry_at = stamp + timedelta(seconds=5)
    item.state = 'RETRY_WAIT'
    db.commit()
    monkeypatch.setattr(worker, 'utcnow', lambda: stamp)
    assert worker.ensure_transfer_task(db, wave)
    db.commit()
    task = db.scalars(select(main.Task).where(main.Task.kind == 'TRANSFER_CONTINUOUS')).one()
    assert main.utc_timestamp(task.available_at) == item.available_at
    assert express_admission.preflight(db, main.Wave(restore_days=1), 8_279_900_000_000, False).reason == 'EXPRESS_PRESSURE'
    stamp = item.retry_at
    assert not worker._continuous_ready_item_count(db, source.id, stamp)
    assert not worker._continuous_global_ready_item_count(db, stamp)
    assert express_priority.candidate(db, {source.id}, stamp) is None
    stamp = item.available_at
    assert worker._continuous_global_ready_item_count(db, stamp) == 1
    assert express_priority.candidate(db, {source.id}, stamp) is item
    assert not item.lease_token and not item.attempts


@pytest.mark.parametrize('rollback', [False, True])
def test_ordinary_arrival_wakes_only_pristine_delayed_express_dispatcher(listing, monkeypatch, rollback):
    from datetime import timedelta
    from app import real_worker as worker
    from test_restored_transfer_priority import queued

    db, source, stamp, items, _ = _parked_batch(listing, monkeypatch)
    item = items[-1]
    wave = db.get(main.Wave, item.wave_id)
    item.state = 'RETRY_WAIT'
    item.retry_at = stamp + timedelta(hours=1)
    db.commit()
    monkeypatch.setattr(worker, 'utcnow', lambda: stamp)
    assert worker.ensure_transfer_task(db, wave)
    db.commit()
    tasks = select(main.Task).where(main.Task.kind == 'TRANSFER_CONTINUOUS')
    task = db.scalars(tasks).one()
    assert main.utc_timestamp(task.available_at) == item.retry_at
    if rollback:
        monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)
        monkeypatch.setattr(express_priority, 'APPROVED_BATCH', None)
        monkeypatch.setattr(express_priority, 'dispatch_revision', lambda *a, **kw: None)
    _, ordinary, _, peer = queued(db, 'arrived-after-retry', source=source)
    for field, value in [('attempts', 1), ('error', 'backoff'), ('state', 'RUNNING'),
                         ('worker_id', 'other'), ('failure_count', 1)]:
        old = getattr(task, field)
        setattr(task, field, value)
        db.commit()
        assert not worker.ensure_transfer_task(db, ordinary)
        db.refresh(task)
        assert main.utc_timestamp(task.available_at) == item.retry_at
        setattr(task, field, old)
    db.commit()
    worker.ensure_transfer_task(db, ordinary)
    db.commit()
    db.refresh(task)
    assert db.scalars(tasks).one() is task
    assert main.utc_timestamp(task.available_at) == stamp
    assert worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'})) == task
    assert worker.claim_continuous_transfer_batch(db, source, main.runtime_settings(db), task) == [peer]
    assert item.state == 'RETRY_WAIT' and item.retry_at == stamp + timedelta(hours=1)
    assert not item.lease_token and not item.attempts


def test_eligible_express_arrival_wakes_dispatcher_without_advancing_ordinary_retry(listing, monkeypatch):
    from datetime import timedelta
    from app import real_worker as worker
    from test_restored_transfer_priority import queued

    db, source, stamp, items, _ = _parked_batch(listing, monkeypatch)
    item = items[-1]
    wave = db.get(main.Wave, item.wave_id)
    _, ordinary, _, peer = queued(db, 'ordinary-retry', source=source)
    peer.state = 'RETRY_WAIT'
    peer.retry_at = stamp + timedelta(hours=1)
    item.available_at = stamp + timedelta(hours=2)
    db.commit()
    monkeypatch.setattr(worker, 'utcnow', lambda: stamp)
    assert worker.ensure_transfer_task(db, ordinary)
    db.commit()
    tasks = select(main.Task).where(main.Task.kind == 'TRANSFER_CONTINUOUS')
    task = db.scalars(tasks).one()
    assert task.wave_id == ordinary.id and main.utc_timestamp(task.available_at) == peer.retry_at
    item.available_at = stamp
    db.commit()
    for target, field, value in [(express_priority, 'PILOT_ENABLED', False),
                                 (express_priority, 'dispatch_revision', lambda *a, **kw: None),
                                 (express_priority, 'published', lambda *a, **kw: None),
                                 (ApprovedBatch, 'matches_item', lambda *a: False)]:
        with monkeypatch.context() as denied:
            denied.setattr(target, field, value)
            assert not worker.ensure_transfer_task(db, wave)
            db.commit()
            db.refresh(task)
            assert main.utc_timestamp(task.available_at) == peer.retry_at
    assert express_priority.candidate(db, {source.id}, stamp) == item
    task.attempts = 1
    db.commit()
    assert not worker.ensure_transfer_task(db, wave)
    db.flush()
    db.refresh(task)
    assert main.utc_timestamp(task.available_at) == peer.retry_at
    task.attempts = 0
    db.commit()
    assert not worker.ensure_transfer_task(db, wave)
    db.commit()
    db.refresh(task)
    assert db.scalars(tasks).one() is task and task.wave_id == ordinary.id
    assert main.utc_timestamp(task.available_at) == stamp
    assert worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'})) == task
    assert worker.claim_continuous_transfer_batch(db, source, main.runtime_settings(db), task) == [item]
    assert peer.state == 'RETRY_WAIT' and peer.retry_at == stamp + timedelta(hours=1)
    assert not peer.lease_token and not peer.attempts


def test_contradictory_express_queue_expiry_is_not_future_copy_demand(listing, monkeypatch):
    from datetime import timedelta
    from app import express_admission, real_worker as worker

    db, source, stamp, items, _ = _parked_batch(listing, monkeypatch)
    item = items[-1]
    item.restore_expires_at = stamp + timedelta(days=3)
    db.commit()
    assert express_priority.candidate(db, {source.id}, stamp) is None
    assert not worker._continuous_global_ready_item_count(db, stamp)
    assert not worker.ensure_transfer_task(db, db.get(main.Wave, item.wave_id))
    assert express_admission.preflight(db, main.Wave(restore_days=1), 8_279_900_000_000, False).reason == 'NO_EXPRESS'
    assert not item.lease_token and not item.attempts and item.restore_expires_at is not None


@pytest.mark.parametrize('field', [
    'queue_timestamp', 'transferred_at', 'delivery_integrity_verified_at', 'delivery_integrity_status',
    'delivery_integrity_algorithm', 'delivery_integrity_checksum',
])
def test_express_delivery_fragment_blocks_a_stale_resume_but_not_its_lease_charge(listing, monkeypatch, field):
    from datetime import timedelta
    from app import express_admission, real_worker as worker

    db, source, stamp, items, objects = _parked_batch(listing, monkeypatch)
    item, obj = items[-1], objects[-1]
    item.state = 'MULTIPART_RESUME'
    obj.multipart_upload_id, obj.multipart_upload_marker = 'saved', 'marker'
    obj.multipart_part_size = worker.DIRECT_SHA_LIMIT
    db.commit()
    assert express_priority.candidate(db, {source.id}, stamp) is item
    if field == 'queue_timestamp':
        item.transferred_at = stamp
    else:
        setattr(obj, field, {'delivery_integrity_status': 'OCI_ACCEPTED',
                             'delivery_integrity_algorithm': 'SHA256_MULTIPART',
                             'delivery_integrity_checksum': 'prior-receipt'}.get(field, stamp))
    db.commit()
    assert express_priority.candidate(db, {source.id}, stamp, claim=True) is None
    assert not worker._continuous_global_ready_item_count(db, stamp)
    assert not worker.ensure_transfer_task(db, db.get(main.Wave, item.wave_id))

    def pressure():
        return express_admission.preflight(db, main.Wave(restore_days=1), 8_279_900_000_000, False).reason

    assert pressure() == 'NO_EXPRESS'
    assert obj.multipart_upload_id == 'saved' and item.state == 'MULTIPART_RESUME'
    assert not item.lease_token and not item.attempts
    item.state, item.lease_token, item.lease_expires_at = 'LEASED', 'active', stamp + timedelta(minutes=1)
    db.commit()
    assert pressure() == 'RESTORE_RISK'


def test_stale_resume_after_delivery_does_not_defer_new_restores(listing, monkeypatch):
    from app import express_admission, real_worker as worker

    db, source, stamp, items, objects = _parked_batch(listing, monkeypatch)
    item, obj = items[-1], objects[-1]
    item.state = 'MULTIPART_RESUME'
    obj.state, obj.transferred_at = 'TRANSFERRED', stamp
    obj.delivery_integrity_status, obj.delivery_integrity_verified_at = 'OCI_ACCEPTED', stamp
    db.commit()
    assert express_priority.candidate(db, {source.id}, stamp) is None
    assert express_admission.preflight(db, main.Wave(restore_days=1), 8_279_900_000_000, False).reason == 'NO_EXPRESS'
    assert not worker._continuous_ready_item_count(db, source.id, stamp)
    assert not worker._continuous_global_ready_item_count(db, stamp)
    assert item.state == 'MULTIPART_RESUME' and obj.delivery_integrity_status == 'OCI_ACCEPTED'


@pytest.mark.parametrize('hold', ['paused_run', 'wave_reapproval'])
def test_held_execution_does_not_compete_or_refund_an_existing_lease(listing, monkeypatch, hold):
    from datetime import timedelta
    from app import express_admission, real_worker

    db, source, stamp, items, _ = _parked_batch(listing, monkeypatch)
    run = db.scalars(select(main.DynamicPipelineRun)).one()
    archive = main.Wave(restore_days=1)

    def pressure():
        return express_admission.preflight(db, archive, 8_279_900_000_000, False).reason

    assert pressure() == 'EXPRESS_PRESSURE'
    wave = db.get(main.Wave, items[-1].wave_id)
    owner, field, value = ((run, 'status', 'PAUSED') if hold == 'paused_run'
                           else (wave, 'restore_reapproval_required', True))
    original = getattr(owner, field)
    setattr(owner, field, value)
    db.commit()
    assert real_worker._continuous_global_ready_item_count(db, stamp) == 0
    assert express_priority.candidate(db, {source.id}, stamp) is None
    assert express_priority.candidate(db, {source.id}, stamp, claim=True) is None
    assert pressure() == 'NO_EXPRESS'
    item = items[-1]
    item.state, item.lease_token = 'LEASED', 'already-started'
    item.lease_expires_at = stamp + timedelta(minutes=1)
    db.commit()
    assert pressure() == 'RESTORE_RISK'
    item.state, item.lease_token, item.lease_expires_at = 'READY', None, None
    setattr(owner, field, original)
    db.commit()
    assert pressure() == 'EXPRESS_PRESSURE'
    assert express_priority.candidate(db, {source.id}, stamp, claim=True) is item


def test_scoped_parked_uploads_only_charge_committed_work(listing, monkeypatch):
    from datetime import timedelta
    from app import express_admission, real_worker as worker
    from app.express_window_reservation import reservation

    db, source, stamp, items, objects = _parked_batch(listing, monkeypatch)
    archive = main.Wave(restore_days=1)

    def admit(size=8_279_900_000_000):
        db.flush()
        return express_admission.preflight(db, archive, size, False)

    # 80 GB spare: enough for one file but not two. Only the last file can run.
    assert admit(8_200_000_000_000).reason == 'WITHIN_CAPACITY'
    assert admit().reason == 'EXPRESS_PRESSURE'
    items[-1].state = 'CANCELLED'
    assert admit().reason == 'NO_EXPRESS'
    objects[0].multipart_upload_marker = 'confirmed'
    assert admit().reason == 'EXPRESS_PRESSURE'
    assert express_priority.candidate(db, {source.id}, stamp) is items[0]
    objects[0].multipart_upload_marker = None
    items[0].state, items[0].lease_token = 'LEASED', 'owned'
    items[0].lease_expires_at = stamp + timedelta(minutes=1)
    assert admit().reason == 'RESTORE_RISK'
    # A partial rollback must not refund an in-flight P0 lease.
    db.execute(express_priority.policies.delete())
    assert admit().reason == 'RESTORE_RISK'
    items[0].state, items[0].lease_token = 'MULTIPART_RESUME', None
    db.execute(reservation.insert().values(id=1, token='d'*32, item_id=items[0].id,
        lease_token='owned', part_count=1, reserved_bytes=worker.DIRECT_SHA_LIMIT, valid_until=stamp))
    assert admit().reason == 'RESTORE_RISK'
    assert db.scalar(select(reservation.c.token)) == 'd'*32


def test_postgres_checkpoint_demand_at_scope_cap(listing, monkeypatch):
    from time import perf_counter
    from sqlalchemy import event
    from app import express_admission, real_worker as worker

    if listing[0].bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL demand cost')
    db, _, _, items, objects = _parked_batch(listing, monkeypatch)
    part = 512 * 1024**2
    for item, obj in zip(items, objects):
        item.state = 'MULTIPART_RESUME'
        obj.multipart_upload_id, obj.multipart_upload_marker = f'upload-{item.id}', f'marker-{item.id}'
        obj.multipart_part_size, obj.transfer_progress_bytes = part, part * 99
    db.flush()
    db.execute(text("""
        INSERT INTO multipart_checkpoint_parts
            (object_id, part_number, etag, checksum_sha256, size_bytes, updated_at)
        SELECT id, n, 'etag', :checksum, :width, CURRENT_TIMESTAMP
        FROM objects CROSS JOIN generate_series(1,99) AS n WHERE wave_id = :wave
    """), dict(checksum=worker.sha256_b64(b'part'), width=part, wave=items[0].wave_id))
    db.commit()
    db.execute(text('ANALYZE multipart_checkpoint_parts'))
    reads, times = [], []

    def capture(_conn, _cursor, sql, params, *_):
        if 'multipart_checkpoint_parts.checksum_sha256' in sql:
            reads.append((sql, params))

    event.listen(db.bind, 'before_cursor_execute', capture)
    try:
        for _ in range(20):
            start = perf_counter()
            verdict = express_admission.preflight(db, main.Wave(restore_days=1), 8_200_000_000_000, False)
            times.append(1000 * (perf_counter() - start))
            assert verdict.reason == 'WITHIN_CAPACITY'
    finally:
        event.remove(db.bind, 'before_cursor_execute', capture)
    assert len(reads) == len(times)
    sql, params = reads[0]
    # Fresh-upload eligibility checks for empty legacy JSON in WHERE.
    # The volume calculation itself uses only normalized receipts.
    assert 'multipart_parts_json' not in sql.split('FROM transfer_queue_items', 1)[0] and 'LIMIT' in sql
    plan = db.connection().exec_driver_sql('EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON) ' + sql, params).scalar()[0]

    def receipts(node):
        if node.get('Relation Name') == 'multipart_checkpoint_parts' and 'checksum_sha256' in str(node.get('Output')):
            yield node
        for child in node.get('Plans', []):
            yield from receipts(child)

    probes = list(receipts(plan['Plan']))
    assert len(probes) == 1 and probes[0]['Actual Loops'] == len(items), probes
    assert probes[0]['Actual Rows'] == 99 and probes[0]['Node Type'] != 'Seq Scan'
    print(f'EXPRESS_RESUME objects={len(items)} p95_ms={sorted(times)[18]:.2f} '
          f'aggregate_ms={plan["Execution Time"]:.2f}')


def test_restore_pressure_counts_only_checkpointed_resume_remainder(listing, monkeypatch):
    from app import express_admission, real_worker as worker
    from app.express_window_reservation import reservation

    db, source, stamp, items, objects = _parked_batch(listing, monkeypatch)
    archive = main.Wave(restore_days=1)
    obj, item = objects[-1], items[-1]
    part = 512 * 1024**2
    assert obj.size_bytes == 100 * part
    item.state = 'MULTIPART_RESUME'
    obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = 'upload', 'marker', part
    obj.transfer_progress_bytes = 99 * part

    def decide(spare=1_000_000_000):
        db.flush()
        return express_admission.preflight(db, archive, 8_280_000_000_000 - spare, False).reason

    assert decide() == 'EXPRESS_PRESSURE'
    parts = [main.MultipartCheckpointPart(object_id=obj.id, part_number=n, size_bytes=part,
             etag='etag', checksum_sha256=worker.sha256_b64(b'test')) for n in range(1, 101)]
    db.add_all(parts[:99])
    assert decide() == 'WITHIN_CAPACITY'
    assert decide(500_000_000) == 'EXPRESS_PRESSURE'
    for field, invalid in [('part_number', 100), ('size_bytes', part - 1),
                           ('etag', ' '), ('checksum_sha256', 'not-a-receipt'),
                           ('checksum_sha256', 'B' * 43 + '=')]:
        original = getattr(parts[98], field)
        setattr(parts[98], field, invalid)
        assert decide() == 'EXPRESS_PRESSURE', field
        setattr(parts[98], field, original)
    db.add(parts[99])
    assert decide() == 'EXPRESS_PRESSURE'
    obj.transfer_progress_bytes = obj.size_bytes
    assert decide(200_000_000) == 'WITHIN_CAPACITY'
    obj.multipart_parts_json = '{"legacy":"not-proof"}'
    db.flush()
    # A stale identity map or the legacy JSON cannot replace a missing receipt.
    db.execute(main.MultipartCheckpointPart.__table__.delete().where(
        main.MultipartCheckpointPart.object_id == obj.id, main.MultipartCheckpointPart.part_number == 1))
    assert decide() == 'EXPRESS_PRESSURE'
    db.execute(main.MultipartCheckpointPart.__table__.insert().values(object_id=obj.id, part_number=1,
        size_bytes=part, etag='etag', checksum_sha256=worker.sha256_b64(b'test')))
    assert decide() == 'WITHIN_CAPACITY'
    db.execute(reservation.insert().values(id=1, token='d'*32, item_id=item.id, lease_token='old',
        part_count=1, reserved_bytes=part, valid_until=stamp))
    assert decide(200_000_000) == 'RESTORE_RISK'
    assert decide() == 'EXPRESS_PRESSURE'
    assert item.state == 'MULTIPART_RESUME' and obj.multipart_upload_id == 'upload'


def test_scoped_resume_screens_short_tail_and_commit_without_skipping_receipts(listing, monkeypatch):
    import pytest
    from sqlalchemy.orm import sessionmaker
    from app import real_worker as worker
    from app.express_window_reservation import WindowUnavailable, metadata
    from test_express_priority import snapshot

    db, source, _, _ = listing
    part = worker.DIRECT_SHA_LIMIT
    data = page('approved/tail')
    data['Contents'][0]['Size'] = 2 * part + 1
    listed_batch(listing, 'resume-tail', data)
    obj = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id.is_not(None))).one()
    wave = db.get(main.Wave, obj.wave_id)
    options = dict(job_id=db.scalar(select(inc.batches.c.job_id)), source_id=source.id,
                   project_id=source.migration_project_id, prefix='approved/', destination='target',
                   route='', max_objects=1, max_bytes=obj.size_bytes)
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', ApprovedBatch(
        **options, expected_fingerprint=inspect_scope(db, **options)['scope_fingerprint']))
    metadata.create_all(db.connection())
    settings = main.runtime_settings(db)
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=3, effective_worker_cap=3))
    obj.state, wave.status = 'RESTORED', 'TRANSFER_DRAINING'
    obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = 'upload', 'marker', part
    main.enqueue_available_transfer_objects(db, wave)
    db.commit()
    item = db.scalar(select(main.TransferQueueItem).where(main.TransferQueueItem.object_id == obj.id))
    item.state = 'MULTIPART_RESUME'
    stamp = main.utcnow()
    monkeypatch.setattr(main, 'utcnow', lambda: stamp)
    monkeypatch.setattr(worker, 'utcnow', lambda: stamp)
    point = snapshot(stamp)
    monkeypatch.setattr(express_priority, 'published', lambda *_, **__: point)
    budget = point['payload']
    budget['conservative_mbps'] = 8

    def choose(slack):
        db.flush()
        set_slack(budget, slack)
        return express_priority.candidate(db, {source.id}, stamp)

    def receipt(number, size):
        row = main.MultipartCheckpointPart(object_id=obj.id, part_number=number,
            size_bytes=size, etag='etag', checksum_sha256=worker.sha256_b64(b'test'))
        db.add(row)
        return row

    obj.transfer_progress_bytes = 2 * part
    assert choose(7) is None  # Progress alone cannot discount a full part.
    receipt(1, part)
    second = receipt(3, part)
    assert choose(7) is None
    second.part_number, second.size_bytes = 2, part - 1
    assert choose(7) is None
    second.size_bytes, second.etag = part, ' '
    assert choose(7) is None
    second.etag, second.checksum_sha256 = 'etag', ''
    assert choose(7) is None
    second.checksum_sha256 = 'B' * 43 + '='
    assert choose(7) is None
    second.checksum_sha256 = worker.sha256_b64(b'test')
    second.etag = '\t'
    assert choose(7) is None
    second.etag = 'etag'
    assert choose(6) is None  # One second for the tail plus the five-second guard.
    assert choose(7) is item
    obj.transfer_progress_bytes = obj.size_bytes
    assert choose(6) is None
    receipt(3, 1)
    assert choose(5) is None
    assert choose(6) is item
    assert worker.ensure_transfer_task(db, wave, settings)
    db.commit()
    task = worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'}))
    assert task and worker.claim_continuous_transfer_batch(db, source, settings, task) == [item]
    db.commit()
    monkeypatch.setattr(worker, 'SessionLocal', sessionmaker(bind=db.bind))
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    gate = worker.express_dispatch_options(db, item, source)['express_window']
    db.commit()
    # If reconciliation finds a missing full part, it still needs a real grant.
    with pytest.raises(WindowUnavailable, match='NO_PART_FITS'):
        with gate.admit((part,)):
            pytest.fail('A commit-only screen must never authorize sending a part')
    with gate.admit(()) as allowed:
        assert allowed == 1


@pytest.mark.parametrize('drift', ['version', 'restore'])
def test_sibling_drift_after_reservation_vetoes_provider_calls(listing, monkeypatch, drift):
    from datetime import timedelta
    from sqlalchemy.orm import sessionmaker
    from app import express_admission, real_worker as worker
    from app.express_window_reservation import CommitNotStarted, PartIssuance, WindowUnavailable, metadata, reservation
    from test_express_priority import snapshot
    import pytest

    db, source, _, _ = listing
    listed_batch(listing, 'scope-boundary', page('approved/first', 'approved/sibling'))
    first, sibling = db.scalars(select(main.ObjectRecord).where(
        main.ObjectRecord.wave_id.is_not(None)).order_by(main.ObjectRecord.object_key)).all()
    wave = db.get(main.Wave, first.wave_id)
    options = dict(job_id=db.scalar(select(inc.batches.c.job_id)), source_id=source.id,
                   project_id=source.migration_project_id, prefix='approved/', destination='target',
                   route='', max_objects=2, max_bytes=first.size_bytes + sibling.size_bytes)
    monkeypatch.setattr(express_priority, 'APPROVED_BATCH', ApprovedBatch(
        **options, expected_fingerprint=inspect_scope(db, **options)['scope_fingerprint']))
    metadata.create_all(db.connection())
    main.runtime_settings(db)
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=2, effective_worker_cap=2))
    stamp = main.utcnow()
    first.state, wave.status = 'RESTORED', 'TRANSFER_DRAINING'
    first.multipart_upload_id, first.multipart_upload_marker, first.multipart_part_size = 'upload', 'marker', 4
    item = db.scalar(select(main.TransferQueueItem).where(main.TransferQueueItem.object_id == first.id))
    if item is None:
        item = main.TransferQueueItem(project_id=source.migration_project_id, source_id=source.id,
            wave_id=wave.id, object_id=first.id, size_bytes=first.size_bytes)
        db.add(item)
    item.state, item.lease_token, item.lease_expires_at = 'LEASED', 'lease', stamp + timedelta(minutes=1)
    publish_test_budget(db, snapshot(stamp))
    db.commit()
    monkeypatch.setattr(worker, 'SessionLocal', sessionmaker(bind=db.bind))
    monkeypatch.setattr(worker, 'utcnow', lambda: stamp)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(express_priority, 'published', lambda *_, **__: snapshot(stamp))
    monkeypatch.setattr(express_admission, 'awaiting_capture', lambda *_: False)
    gate = worker.express_dispatch_options(db, item, source)['express_window']
    read_modes = []
    real_match = ApprovedBatch.matches_item

    def inspect_mode(approval, db, item):
        if db.bind.dialect.name == 'postgresql':
            read_modes.append((db.scalar(text('SHOW transaction_isolation')),
                               db.scalar(text('SHOW transaction_read_only')),
                               db.scalar(text('SHOW join_collapse_limit'))))
        return real_match(approval, db, item)

    monkeypatch.setattr(ApprovedBatch, 'matches_item', inspect_mode)
    upload = ('upload', 'marker', 4)
    issuance = PartIssuance()
    trace = {}
    with pytest.raises(WindowUnavailable, match='PILOT_SCOPE_UNVERIFIED'):
        with gate.admit((4,), part_numbers=(1,), request_ids=trace, upload_id='upload', issuance=issuance):
            assert gate.issue_hold(upload) is None
            if db.bind.dialect.name == 'postgresql':
                assert read_modes[-1] == ('repeatable read', 'on', '1')
            if drift == 'version':
                sibling.version_id = 'replacement'
            else:
                restore = main.Task(wave_id=sibling.wave_id, kind='SUBMIT_BATCH_RESTORE', state='CANCELLED')
                db.add(restore)
            db.commit()
            gate.before_part_call(issuance, upload, 1, trace[1])
    assert db.scalar(select(reservation.c.id)) is None
    if drift == 'version':
        sibling.version_id = None
    else:
        db.delete(restore)
    db.commit()
    with pytest.raises(CommitNotStarted, match='PILOT_SCOPE_UNVERIFIED'):
        with gate.admit(()):
            if drift == 'version':
                sibling.version_id = 'newer'
            else:
                db.add(main.Task(wave_id=sibling.wave_id, kind='POLL_RESTORE', state='FAILED'))
            db.commit()
            gate.before_commit_call(stamp + timedelta(seconds=5), upload)
    assert db.scalar(select(reservation.c.id)) is None
