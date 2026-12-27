"""Real Raiju entrypoint and multipart coordinator across isolated processes."""
import base64
import hashlib
import io
import json
import os
from dataclasses import replace
from datetime import timedelta
from multiprocessing import get_context
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app import express_priority, main, real_worker as worker, restore_submission
from test_incremental_pipeline import inventory, listing, listed_batch, page, scope, session
from test_express_first_batch import first_batch, prepared, ready_batch, scheduled_batch
from test_express_dispatch_control import pilot as dispatch_pilot, stable_discovery_resources
from app import console_read_models as rm, incremental_pipeline, restore_slack
from app.express_pilot_scope import ApprovedBatch, inspect_batch
from test_console_read_models import settle
from test_restore_preparation import inventory as restore_inventory
from test_restored_transfer_priority import queued


PART_BYTES = 16 * 1024**2
FILE_BYTES = 4 * PART_BYTES + 1


def _sei_turn(schema, now, approval, sender):
    from app import restore_execution as executor

    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL'])
    assert url.host in ('127.0.0.1', 'localhost') and url.database == 'maintenance_test'
    assert schema.startswith('restore_priority_test_') and schema.replace('_', '').isalnum()
    engine = create_engine(url, connect_args={'options': f'-c search_path={schema}'})
    executor.SessionLocal = worker.SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)
    main.utcnow = worker.utcnow = rm.now = lambda: now
    express_priority.APPROVED_BATCH = approval
    express_priority.PILOT_ENABLED = True
    from express_test_grant import grant_in_child
    grant_in_child()
    s3, batch = Mock(), Mock()
    s3.put_object.return_value = {'ETag': '"manifest-etag"'}
    batch.create_job.return_value = {'JobId': 'simulated-archive-job'}
    worker.aws_clients = lambda *a, **kw: (s3, batch, '123456789012')
    worker.aws_operation_config = lambda *a, **kw: dict(
        control_bucket='control', control_prefix='raijin', batch_role_arn='test-role')
    worker.validate_restore_preflight = lambda *a, **kw: None
    worker.capture_source_completion_estimate = lambda *a, **kw: None
    executor.run_once('raikou-sei')
    sender.send((s3.put_object.call_count, batch.create_job.call_count))
    sender.close()
    engine.dispose()


def test_sei_restart_roundtrip_fences_raiju_until_restore_is_observed(restore_inventory, monkeypatch):
    from app import express_admission
    from test_express_priority import pilot

    inv = restore_inventory
    db = inv.session
    engine = db.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Process restart requires shared PostgreSQL')
    inv.add(3)
    inv.wave.restore_days = 1
    run = main.DynamicPipelineRun(source_id=inv.source.id, status='SCHEDULED',
        scheduled_restores=True, target_max_bytes=10**12, target_transfer_seconds=10,
        max_objects=1000, restore_horizon_waves=2, restore_days=1, restore_tier='BULK')
    db.add(run)
    db.flush()
    inv.wave.pipeline_run_id = run.id
    inv.task.state = 'READY'
    inv.task.worker_id = None
    inv.task.available_at = main.utcnow()
    express_source, _, _, express_item, express_task, _, _ = pilot(db, monkeypatch, persisted=True)
    now = main.utcnow() + timedelta(seconds=1)
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    monkeypatch.setattr(worker, 'utcnow', lambda: now)
    monkeypatch.setattr(rm, 'now', lambda: now)
    # An already-requested wave creates cumulative pressure independently
    # of the new candidate and is never touched by the submission worker.
    protected = main.Wave(source_id=inv.source.id, name='earlier-restore', max_bytes=10**12,
        restore_days=1, restore_tier='BULK', status='RESTORING')
    db.add(protected)
    db.flush()
    db.add(main.ObjectRecord(source_id=inv.source.id, wave_id=protected.id, object_key='archive/earlier',
        storage_class='DEEP_ARCHIVE', state='RESTORING', size_bytes=10**12,
        restore_requested_at=now-timedelta(hours=18)))
    db.add_all(main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
        aggregate_mbps=10, active_workers=2) for age in (0, 20, 40))
    db.commit()
    schema = db.scalar(text('SELECT current_schema()'))
    with engine.begin() as c:
        rm.install(c)
    rm.start_bootstrap(engine)
    settle(engine, max_turns=200)

    def turn():
        return _process_turn(_sei_turn, schema, now, None)

    assert turn() == (1, 0)
    db.expire_all()
    assert inv.task.state == 'READY' and inv.task.attempts == inv.task.failure_count == 0
    assert inv.task.error.startswith(express_admission.CAPACITY_HOLD_PREFIX)
    assert not express_admission.awaiting_capture(db, {})
    # Advance retry eligibility without moving the clock away from
    # PostgreSQL's real capture timestamps.
    inv.task.available_at = now
    db.commit()
    for _ in range(4):
        now += timedelta(seconds=1)
        db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
        db.commit()
        settle(engine, max_turns=200)
    assert turn() == (0, 1)
    db.expire_all()
    assert inv.task.state == 'SUCCEEDED' and inv.wave.batch_job_id == 'simulated-archive-job'
    assert express_admission.awaiting_capture(db, {})
    assert not worker.claim_continuous_transfer_batch(db, express_source, inv.settings, express_task)
    db.rollback()
    settle(engine, max_turns=200)
    point = express_priority.published(db, claim=False)
    assert point and point['payload']['pending_restore_bytes'] == 10**12 + 3
    assert point['payload']['observed_submissions'] == [inv.task.id]
    assert not express_admission.awaiting_capture(db, point['payload'])
    # The new snapshot may need one more independent healthy measurement.
    now += timedelta(seconds=1)
    db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
    db.commit()
    settle(engine, max_turns=200)
    assert worker.claim_continuous_transfer_batch(db, express_source, inv.settings, express_task) == [express_item]


def _release_urgent_restore(sessions, now):
    """Simulate a newly available restore from a different source."""
    with sessions() as db:
        _, wave, obj, item = queued(db, 'urgent-archive', restored=True)
        # The SQLAlchemy default uses host time, which can be minutes
        # ahead of the spawned workers' simulated dispatch clock.
        obj.restored_at = item.available_at = item.created_at = now
        obj.restore_expires_at = item.restore_expires_at = now + timedelta(minutes=2)
        obj.planned_transfer_seconds = item.predicted_transfer_seconds = 10
        assert worker.ensure_transfer_task(db, wave)
        db.commit()
        assert express_priority.risk_pending(db, main.runtime_settings(db), now)


def _authorized_turn(*args):
    _turn(*args, runtime_dispatch=True)


def _turn(schema, stage, modified, now, approval, sender, *, runtime_dispatch=False):
    from app import transfer_execution as executor, transfer_timing
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL'])
    assert url.host in ('127.0.0.1', 'localhost') and url.database == 'maintenance_test'
    assert schema.startswith('restore_priority_test_') and schema.replace('_', '').isalnum()
    engine = create_engine(url, connect_args={'options': f'-c search_path={schema}'})
    executor.SessionLocal = worker.SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)
    worker.WORKER_ID = 'raiju-restart'
    express_priority.APPROVED_BATCH = approval
    express_priority.PILOT_ENABLED = approval is not None
    if runtime_dispatch:
        # Match the isolated transfer artifact in the parent. Each fresh
        # worker must discover the current grant in PostgreSQL for itself.
        from app import runtime_context
        express_priority.PILOT_OPERATOR_APPROVED = True
        main.RAIJIN_BUILD_REVISION = 'a' * 40
        runtime_context.boot_identity = lambda: 'a' * 36
    else:
        from express_test_grant import grant_in_child
        grant_in_child()
    telemetry = []
    transfer_timing._emit_console = lambda payload, **kw: telemetry.append(payload)
    main.utcnow = rm.now = worker.utcnow = lambda: now
    worker._raiju_host_capacity = lambda *_: worker.RaijuHostCapacity(8, 1, 'test', 8 << 30, 12 << 30)
    s3, dest = Mock(), Mock()
    dest.base_client.endpoint = 'https://oci.test'
    archive = Mock()
    archive.get_object.return_value = dict(Body=io.BytesIO(b'x'), ContentLength=1)
    archive.get_object_tagging.return_value = {'TagSet': []}
    worker.aws_clients = lambda _, region, source: (
        archive if source.s3_bucket == 'urgent-archive' else s3, None, None)
    worker.read_oci_runtime_config = lambda: {}
    worker.oci.auth.signers.InstancePrincipalsSecurityTokenSigner = object
    worker.resolve_object_storage_namespace = lambda *_: ('test', None)
    worker.object_storage_client = lambda *a, **kw: dest
    s3.head_object.return_value = dict(ETag='"opaque"', ContentLength=FILE_BYTES, LastModified=modified)
    s3.get_object_tagging.return_value = {'TagSet': []}
    def read(**args):
        assert args['IfMatch'] == '"opaque"'
        lo, hi = map(int, args['Range'][6:].split('-'))
        assert lo % PART_BYTES == 0 and hi == min(lo + PART_BYTES, FILE_BYTES) - 1
        return dict(s3.head_object.return_value, ContentRange=f'bytes {lo}-{hi}/{FILE_BYTES}',
                    ContentLength=hi - lo + 1, Body=io.BytesIO(bytes([lo // PART_BYTES + 1]) * (hi - lo + 1)))
    s3.get_object.side_effect = read
    dest.create_multipart_upload.return_value.data.upload_id = 'restart'
    if stage == 'lost-create':
        def lose_creation_reply(namespace, bucket, details, **options):
            with executor.SessionLocal() as check:
                marker = check.scalar(select(main.ObjectRecord.multipart_upload_marker).where(
                    main.ObjectRecord.size_bytes == FILE_BYTES))
                assert marker and options['opc_client_request_id'] == 'raijin-create-' + marker
                assert details.metadata['opc-meta-raijin-express-upload'] == marker
            raise TimeoutError('create response lost')
        dest.create_multipart_upload.side_effect = lose_creation_reply
    part_digests = {}
    receipt = {}
    dest.list_multipart_upload_parts.return_value = SimpleNamespace(headers={}, data=[
        dict(partNumber=i, size=PART_BYTES if i <= 4 else 1, etag=str(i))
        for i in range(1, 6 if stage == 'commit-only' else 5)])

    if stage == 'reconcile':
        def missing_parts(*args, **kwargs):
            assert args[3] == 'restart'
            sender.send('before-reconciliation')
            assert sender.poll(240) and sender.recv() == 'release'
            return SimpleNamespace(headers={}, data=[])
        dest.list_multipart_upload_parts.side_effect = missing_parts

    def hold_for_readers():
        sender.send('four-parts-in-flight')
        assert sender.poll(240) and sender.recv() == 'release'

    if sender.readable:
        # Both processes use one frozen lane instant. Do not let wall-clock
        # dispatcher timeouts renew the same lease while test time stands still.
        wait = worker.wait
        worker.wait = lambda futures, timeout, return_when: wait(futures, return_when=return_when)

    in_flight = Barrier(4, action=hold_for_readers if sender.readable else None,
                        timeout=15) if stage in ('arrival', 'reconcile', 'revoke', 'prequeue') else None

    def upload(ns, bucket, key, uid, number, payload, **kw):
        assert uid == 'restart' and 1 <= number <= 5
        assert len(payload) == (PART_BYTES if number <= 4 else 1)
        assert payload.count(bytes([number])) == len(payload)
        if stage == 'lost-commit':
            part_digests[number] = hashlib.sha256(payload).digest()
        if stage == 'lost-part':
            assert isinstance(kw['retry_strategy'], worker.oci.retry.NoneRetryStrategy)
            if number == 2:
                raise TimeoutError('part response lost')
        if in_flight and number <= 4:
            in_flight.wait()
            if stage == 'arrival' and number == 1:
                _release_urgent_restore(executor.SessionLocal, now)
        return SimpleNamespace(headers={'etag': str(number)})
    dest.upload_part.side_effect = upload
    def commit(ns, bucket, key, upload_id, details, **kwargs):
        from app.express_window_reservation import commit_intent

        assert [part.part_num for part in details.parts_to_commit] == [1, 2, 3, 4, 5]
        with executor.SessionLocal() as independent:
            intent = independent.execute(select(commit_intent)).mappings().one()
            assert (intent['endpoint'], intent['namespace'], intent['bucket'], intent['object_key']) == (
                'https://oci.test', ns, bucket, key)
            assert intent['upload_id'] == upload_id == 'restart'
            assert intent['size_bytes'] == FILE_BYTES
        if stage == 'lost-commit':
            # Model the provider receipt from accepted bytes and creation
            # metadata, not the checksum or marker stored by the client.
            digest = hashlib.sha256(b''.join(part_digests[p.part_num] for p in details.parts_to_commit))
            receipt.update(dest.create_multipart_upload.call_args.args[2].metadata)
            receipt.update({'ETag': 'accepted', 'Content-Length': str(FILE_BYTES),
                            'opc-multipart-sha256': base64.b64encode(digest.digest()).decode() + '-5'})
            raise TimeoutError('commit response lost')

    dest.commit_multipart_upload.side_effect = commit
    failures = []
    copy = worker.transfer_object
    def observe_copy(*args, **kwargs):
        try:
            return copy(*args, **kwargs)
        except Exception as error:
            failures.append((type(error).__name__, str(error)))
            raise
    worker.transfer_object = observe_copy
    if stage in ('stop', 'reconcile'):
        run = worker.raiju_multipart.run
        def stop_after_window(numbers, size, cap, check, copy, save, digest, report, **options):
            def interrupt(*values):
                report(*values)
                worker.request_worker_shutdown()
            return run(numbers, size, cap, check, copy, save, digest, interrupt, **options)
        worker.raiju_multipart.run = stop_after_window
    if stage == 'before-commit':
        from app.express_window_reservation import DurableWindow, commit_intent
        prepare = DurableWindow.prepare_commit

        def after_intent(gate, *args, **kwargs):
            deadline = prepare(gate, *args, **kwargs)
            with executor.SessionLocal() as check:
                assert check.scalar(select(commit_intent.c.upload_id)) == 'restart'
            _release_urgent_restore(executor.SessionLocal, now)
            return deadline

        DurableWindow.prepare_commit = after_intent
    handoff = executor.run_once('raiju')
    if stage in ('arrival', 'before-commit', 'prequeue'):
        assert handoff and failures == [('ExpressMultipartWindowClosed', 'RESTORE_RISK')], failures
    if stage == 'revoke':
        assert failures == [('ExpressMultipartWindowClosed', 'DISPATCH_PAUSED')], failures
    if stage == 'commit-only':
        s3.get_object.assert_not_called()
        dest.list_multipart_upload_parts.assert_called_once()
    if stage == 'urgent':
        assert not s3.mock_calls and not failures
        archive.get_object.assert_called_once_with(Bucket='urgent-archive', Key='urgent-archive')
        dest.put_object.assert_called_once()
        assert dest.put_object.call_args.args[1:] == ('destination', 'urgent-archive', b'x')
    else:
        assert not archive.mock_calls
        dest.put_object.assert_not_called()
    if stage == 'lost-create':
        assert failures == [('ExpressMultipartWindowClosed', 'EXPRESS_CREATE_UNCONFIRMED')], failures
        s3.get_object.assert_not_called()
        dest.abort_multipart_upload.assert_not_called()
    if stage in ('rollback', 'wrong-scope', 'owner-held', 'wave-held', 'pressure', 'idle', 'fenced',
                 'part-fenced', 'create-fenced', 'revoked'):
        assert not s3.mock_calls and not dest.mock_calls
    windows = [row['multipart'] for row in telemetry if 'multipart' in row]
    first = (4, 4 * PART_BYTES)
    expected = {'stop': [first], 'reconcile': [first], 'arrival': [first], 'revoke': [first], 'resume': [(1, 1)],
                'prequeue': [first], 'lost-part': [(4, 3 * PART_BYTES)],
                'before-commit': [first, (1, 1)], 'lost-commit': [first, (1, 1)]}
    with executor.SessionLocal() as db:
        item = db.scalars(select(main.TransferQueueItem).where(
            main.TransferQueueItem.size_bytes == FILE_BYTES)).one()
        from app import express_decisions
        from app.express_window_reservation import reservation
        retained = db.execute(select(reservation.c.part_count, reservation.c.reserved_bytes)).all()
        context = (stage, failures, retained, windows, dest.upload_part.call_count, item.state, item.decision_reason,
                   db.get(main.Wave, item.wave_id).status, db.get(main.ObjectRecord, item.object_id).state,
                   list(db.execute(select(express_decisions.history.c.reason))),
                   [row.get('no_claim_reasons') for row in telemetry],
                   item.available_at, item.retry_at, now,
                   list(db.execute(select(main.Task.state, main.Task.available_at, main.Task.error))))
    assert [(row['parallel_parts'], row['bytes']) for row in windows] == expected.get(stage, []), context
    if stage in ('lost-part', 'part-fenced'):
        assert retained == [first], context
        if stage == 'lost-part':
            assert failures == [('TimeoutError', 'part response lost')], context
            assert windows[0]['outcome'] == 'incomplete'
            from app.express_window_reservation import part_requests
            with executor.SessionLocal() as db:
                requests = dict(db.execute(select(part_requests.c.part_number, part_requests.c.client_request_id)).all())
            assert len(set(requests.values())) == 4
            assert requests == {call.args[4]: call.kwargs['opc_client_request_id']
                                for call in dest.upload_part.call_args_list}
    else:
        assert retained == ([(0, 0)] if stage in ('lost-commit', 'fenced') else []), context
    commits = [row['multipart_commit'] for row in telemetry if 'multipart_commit' in row]
    for point in commits:
        assert point['express'] is True
        assert 0 <= point['before_call_ms'] <= point['elapsed_ms']
    if stage == 'lost-commit':
        assert failures == [('TimeoutError', 'commit response lost')], context
        assert [row['outcome'] for row in commits] == ['unconfirmed'], context
        assert 'provider_ms' not in commits[0]
    elif stage in ('resume', 'commit-only'):
        assert [row['outcome'] for row in commits] == ['recorded'], context
        assert 0 <= commits[0]['provider_ms'] <= commits[0]['elapsed_ms']
    else:
        assert not commits, context
    if stage in expected:
        assert any('claim' in row.get('phases', {}) for row in telemetry)
    calls = (sorted(call.args[4] for call in dest.upload_part.call_args_list),
             dest.create_multipart_upload.call_count, dest.commit_multipart_upload.call_count)
    sender.send((calls, receipt) if stage == 'lost-commit' else calls)
    sender.close()
    engine.dispose()


@pytest.fixture
def restart_lane(listing, monkeypatch):
    db, source, _, _ = listing
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Process restart requires shared PostgreSQL')
    data = page('approved/restart')
    entry = data['Contents'][0]
    entry['Size'] = FILE_BYTES
    listed_batch(listing, 'worker-restart', data)
    options = dict(job_id=db.scalar(select(incremental_pipeline.batches.c.job_id)),
                   project_id=source.migration_project_id, source_id=source.id,
                   prefix='approved/', destination='target', route='', max_objects=1, max_bytes=FILE_BYTES)
    report = inspect_batch(db, **options, require_all_multipart=True)
    assert report['scope_matches'] and report['objects'] == 1 and report['bytes'] == FILE_BYTES
    approval = ApprovedBatch(**options, expected_fingerprint=report['scope_fingerprint'])
    run = db.scalars(select(main.DynamicPipelineRun)).one()
    wave = db.scalars(select(main.Wave)).one()
    assert main._prepare_standard_waves(db, run, [wave], 2, main.utcnow()) == {wave.id}
    db.commit()
    task = worker.claim_task(db, 300, worker.RAIKOU_RESTORE_TASK_KINDS)
    restore_submission.submit(db, task, main.runtime_settings(db), worker)
    return _restart_budget(db, source, entry['LastModified'], approval, monkeypatch)


def _restart_budget(db, source, modified, approval, monkeypatch, protected_bytes=10**12):
    from app import express_window_reservation

    schema = db.scalar(text('SELECT current_schema()'))
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=2, effective_worker_cap=2))
    main.runtime_settings(db).raiju_transfer_timing_enabled = True
    main.runtime_settings(db).multipart_part_size_mib = PART_BYTES // 1024**2
    at = main.utcnow() + timedelta(seconds=1)
    protected = main.Wave(source_id=source.id, name='protected', max_bytes=10**12,
                          restore_days=3, restore_tier='BULK', status='RESTORING')
    db.add(protected)
    db.flush()
    db.add(main.ObjectRecord(source_id=source.id, wave_id=protected.id, object_key='archive/pending',
        storage_class='DEEP_ARCHIVE', state='RESTORING', size_bytes=protected_bytes,
        restore_requested_at=at-timedelta(days=3)+timedelta(hours=6)))
    db.add_all(main.RuntimeLaneMeasurement(observed_at=at-timedelta(seconds=age),
        aggregate_mbps=900, active_workers=2) for age in (0,20,40))
    db.commit()
    monkeypatch.setattr(main, 'utcnow', lambda: at)
    monkeypatch.setattr(rm, 'now', lambda: at)
    with db.bind.begin() as connection:
        # Reproduce the tables installed by production migrations 160/161/165.
        express_window_reservation.metadata.create_all(connection)
        rm.install(connection)
    rm.start_bootstrap(db.bind)
    settle(db.bind, max_turns=200)
    return schema, modified, at, approval


def _process_turn(target, *args, on_upload=None, on_listing=None):
    ctx = get_context('spawn')
    receiver, sender = ctx.Pipe(duplex=on_upload is not None or on_listing is not None)
    child = ctx.Process(target=target, args=(*args, sender))
    child.start()
    sender.close()
    try:
        if on_listing is not None:
            assert receiver.poll(50) and receiver.recv() == 'before-reconciliation'
            on_listing()
            receiver.send('release')
        if on_upload is not None:
            assert receiver.poll(50) and receiver.recv() == 'four-parts-in-flight'
            on_upload()
            receiver.send('release')
        assert receiver.poll(50), f'No evidence returned by {target.__name__}'
        result = receiver.recv()
        child.join(5)
        assert child.exitcode == 0, (target.__name__, child.exitcode)
        return result
    finally:
        receiver.close()
        if child.is_alive():
            child.terminate()
            child.join(5)
            if child.is_alive():
                child.kill()
                child.join(5)
        child.close()


def test_lost_commit_fences_restart_until_assisted_delivery(listing, restart_lane, monkeypatch):
    from app import express_commit_recovery as recovery, express_decisions, maintenance
    from app.express_window_reservation import commit_intent, reservation

    db = listing[0]
    schema, modified, now, approval = restart_lane
    engine = db.bind
    sessions = sessionmaker(bind=engine, expire_on_commit=False)
    # A second independent sample is required after bootstrap before
    # the scheduler can admit a normal scoped Express dispatch.
    now += timedelta(seconds=1)
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    monkeypatch.setattr(rm, 'now', lambda: now)
    db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
    db.commit()
    settle(engine, max_turns=200)
    calls, receipt = _process_turn(_turn, schema, 'lost-commit', modified, now, approval)
    assert calls == ([1, 2, 3, 4, 5], 1, 1)
    db.expire_all()
    item = db.scalars(select(main.TransferQueueItem).where(
        main.TransferQueueItem.source_id == approval.source_id)).one()
    obj = db.get(main.ObjectRecord, item.object_id)
    assert express_decisions.latest(db.connection(), [item.wave_id])[item.wave_id]['reason'] == (
        'EXPRESS_OUTCOME_UNCONFIRMED')

    def evidence():
        db.expire_all()
        assert item.state == 'MULTIPART_RESUME' and not item.lease_token
        assert item.attempts == 0 and not item.retry_at and not item.transferred_at
        assert obj.multipart_upload_id == 'restart' and not obj.transferred_at
        parts = db.execute(select(main.MultipartCheckpointPart.__table__).order_by(
            main.MultipartCheckpointPart.part_number)).all()
        assert [part.part_number for part in parts] == [1, 2, 3, 4, 5]
        grant = db.execute(select(reservation)).one()
        intent = db.execute(select(commit_intent)).one()
        assert grant.token == intent.token and intent.object_id == obj.id
        return grant, intent, parts

    saved = evidence()
    db.commit()
    settle(engine, max_turns=200)
    assert _process_turn(_turn, schema, 'fenced', modified, now, approval) == ([], 0, 0)
    assert evidence() == saved
    db.commit()
    # Keep maintenance heartbeats and recovery on the same simulated
    # timeline regardless of test order or host startup latency.
    monkeypatch.setattr(maintenance, 'now', lambda: now)
    monkeypatch.setattr(recovery, 'utcnow', lambda: now)
    run = maintenance.enter(engine, actor='test', reason='Test restart recovery')['execution_id']
    for component in maintenance.COMPONENTS:
        assert maintenance.admit(engine, component, worker=True) is None
    assert maintenance.status(engine, inspect_work=False)['quiescent']
    dest = Mock()
    dest.base_client.endpoint = 'https://oci.test'
    dest.head_object.return_value = SimpleNamespace(status=200, headers=receipt)

    def recover(apply):
        return recovery.reconcile(sessions, item.id, run, client_factory=lambda: dest,
                                  apply=apply, worker_fenced=apply)

    with monkeypatch.context() as stale:
        stale.setattr(recovery, 'utcnow', lambda: now + timedelta(seconds=31))
        with pytest.raises(recovery.RecoveryBlocked, match='WORKER_FENCE_UNVERIFIED'):
            recover(True)
        dest.head_object.assert_not_called()
    # The restarted process has no in-memory dispatch snapshot. Changing
    # just the S3 revision time must veto both modes before an OCI read.
    original_modified = obj.last_modified
    obj.last_modified += timedelta(seconds=1)
    db.commit()
    for apply in (False, True):
        with pytest.raises(recovery.RecoveryBlocked, match='LOCAL_IDENTITY_CHANGED'):
            recover(apply)
    dest.head_object.assert_not_called()
    assert evidence() == saved
    obj.last_modified = original_modified
    db.commit()
    assert recover(False) == 'OCI_COMMIT_VERIFIED'
    assert evidence() == saved
    db.commit()
    assert recover(True) == 'DELIVERY_RECONCILED'
    with pytest.raises(recovery.RecoveryBlocked, match='NO_EXACT_COMMIT_RESERVATION'):
        recover(True)
    assert [call[0] for call in dest.mock_calls] == ['head_object', 'head_object']
    assert not maintenance.resume(engine, execution_id=run)['active']
    # The normal controller, not a manual status rewrite, closes the
    # wave after recovery. A later pass must not repeat the transition.
    with sessions() as controller:
        worker.reconcile_controller_sources(controller)
        worker.reconcile_controller_sources(controller)
    settle(engine, max_turns=200)
    assert _process_turn(_turn, schema, 'idle', modified, now, approval) == ([], 0, 0)
    db.expire_all()
    assert item.state == obj.state == 'TRANSFERRED' and obj.delivery_integrity_status == 'OCI_ACCEPTED'
    assert db.get(main.Wave, item.wave_id).status == 'COMPLETED'
    assert len(db.scalars(select(main.Event.id).where(
        main.Event.wave_id == item.wave_id, main.Event.kind == 'CONTINUOUS_WAVE_COMPLETED')).all()) == 1
    assert not obj.multipart_upload_id and not db.scalar(select(main.MultipartCheckpointPart.part_number))
    assert json.loads(obj.multipart_parts_json) == {
        str(part.part_number): dict(etag=part.etag, size=part.size_bytes, sha256=part.checksum_sha256)
        for part in saved[2]}
    assert not db.scalar(select(main.RestoreAttempt.id))
    assert not db.scalar(select(commit_intent.c.token))
    assert len(db.scalars(select(main.Event.id).where(
        main.Event.kind == 'EXPRESS_MULTIPART_COMMIT_RECONCILED')).all()) == 1
    # Verification settles a delivery but never invents a successful
    # Raiju segment for the timed-out provider call.
    from app import express_delivery_evidence as delivery
    db.commit()
    end = db.scalar(text('SELECT statement_timestamp()'))
    report = delivery.measure(engine, end - timedelta(minutes=15), end)
    assert report['status'] == 'OBSERVED', report
    lane = report['lanes']['EXPRESS']
    assert lane['assisted_files'] == lane['files'] == 1
    assert lane['bytes'] == lane['assisted_bytes'] == FILE_BYTES
    assert lane['missing_credit_files'] == lane['multiple_credit_files'] == 0
    assert db.scalars(select(main.TransferLaneSegment.bytes_transferred).where(
        main.TransferLaneSegment.queue_item_id == item.id)).all() == [0]


@pytest.mark.parametrize('first_batch', [FILE_BYTES], indirect=True, ids=['one-file'])
@pytest.mark.parametrize('arrival', ['arrival', 'before-commit', 'queue-readers', 'revoke', 'prequeue'])
def test_urgent_restore_preempts_scoped_upload_then_raiju_resumes(
        first_batch, dispatch_pilot, monkeypatch, arrival):
    from app import express_decisions
    from app.express_window_reservation import commit_intent, reservation

    db, approval, _, post = dispatch_pilot
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Independent workers require shared PostgreSQL')
    assert post('authorize')['revision'] == 1
    settings = main.runtime_settings(db)
    worker.release_dynamic_restore_horizon(db, settings)
    task = worker.claim_task(db, 300, worker.RAIKOU_RESTORE_TASK_KINDS)
    assert task and task.kind == 'PREPARE_STANDARD'
    restore_submission.submit(db, task, settings, worker)
    source = db.get(main.Source, approval.source_id)
    schema, modified, now, approval = _restart_budget(
        db, source, first_batch[1].modified, approval, monkeypatch)
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    # The parent can also enqueue a restore. Keep its dispatcher eligible
    # on the same lane clock as the spawned workers, not host wall time.
    monkeypatch.setattr(worker, 'utcnow', lambda: now)
    monkeypatch.setattr(rm, 'now', lambda: now)

    def refresh():
        nonlocal now
        now += timedelta(seconds=1)
        db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
        db.commit()
        settle(db.bind, max_turns=200)

    def read_while_copying():
        from test_express_queue import verify_http_readers

        engine = db.bind
        factory = sessionmaker(bind=engine, expire_on_commit=False)
        with factory() as session:
            grant = session.execute(select(reservation)).one()
            assert (grant.part_count, grant.reserved_bytes) == (4, 4 * PART_BYTES)
            item = session.get(main.TransferQueueItem, grant.item_id)
            assert item.lease_token == grant.lease_token and item.source_id == approval.source_id
            source = session.get(main.Source, item.source_id)
            project = session.get(main.MigrationProject, approval.project_id)
            wave = session.get(main.Wave, item.wave_id)
            summary = dict(project_name=project.name, source_name=source.name, source_id=source.id, files=1)

        def check_queue(payload):
            lane, report = payload['continuous_lane'], payload['express']
            assert report['leased_objects'] == report['objects'] == 1 and report['confirmed_objects'] == 0, report
            assert lane['copying_sources'] == [summary]
            assert (lane['active_items'], lane['idle_workers'], lane['worker_capacity']) == (1, 7, 8)
            card, = lane['workers']
            assert (card['source_name'], card['wave_id'], card['wave_name']) == (source.name, wave.id, wave.name)
            assert card['total_bytes'] == FILE_BYTES and card['priority_band'] == item.priority_band

        settle(engine, max_turns=200)
        verify_http_readers(engine, factory, monkeypatch, check_queue=check_queue)
        with factory() as session:
            assert session.execute(select(reservation)).one() == grant

    def turn(stage, expected, on_upload=None):
        db.commit()
        assert _process_turn(_authorized_turn, schema, stage, modified, now, approval, on_upload=on_upload) == expected
        db.expire_all()
        assert not db.scalar(select(reservation.c.id))
        assert not db.scalar(select(commit_intent.c.token))
        assert not db.scalar(select(main.RestoreAttempt.id))
        assert not db.scalar(select(main.Task.id).where(main.Task.state == 'FAILED'))
        assert not db.scalar(select(main.TransferQueueItem.id).where(
            main.TransferQueueItem.lease_token.is_not(None)))

    refresh()
    commit_only = arrival == 'before-commit'
    sent = [1, 2, 3, 4, 5] if commit_only else [1, 2, 3, 4]
    if arrival == 'queue-readers':
        monkeypatch.setattr(main, 'utcnow', lambda: rm.panels.reference_time() or now)
        gate = rm.panels.configure_reader(db.bind, 'transfer-queue', 0, promote=True)
        assert gate['matches'] and gate['promoted']
        turn('arrival', (sent, 1, 0), on_upload=read_while_copying)
    elif arrival == 'prequeue':
        def poll_before_refill():
            # Four calls are in flight. The poll has published a deadline
            # but the ordinary controller has not yet exposed this copy.
            with sessionmaker(bind=db.bind)() as poller:
                _, _, pending, row = queued(poller, 'urgent-archive', restored=True)
                poller.delete(row)
                pending.restored_at = now
                pending.restore_expires_at = now + timedelta(hours=10)
                pending.planned_transfer_seconds = 3600
                poller.commit()

        turn('prequeue', (sent, 1, 0), on_upload=poll_before_refill)
        pending = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.object_key == 'urgent-archive')).one()
        assert not db.scalar(select(main.TransferQueueItem.id).where(main.TransferQueueItem.object_id == pending.id))
        assert express_priority.risk_pending(db, settings, now)
        wave = db.get(main.Wave, pending.wave_id)
        assert main.enqueue_available_transfer_objects(db, wave, now) == 1
        assert worker.ensure_transfer_task(db, wave)
        db.commit()
    elif arrival == 'revoke':
        def revoke():
            assert db.execute(select(reservation.c.part_count)).scalar_one() == 4
            assert post('revoke', 1)['state'] == 'REVOKED'
            assert not express_priority.dispatch_permitted(db)
            db.commit()
        turn('revoke', (sent, 1, 0), on_upload=revoke)
        _release_urgent_restore(sessionmaker(bind=db.bind), now)
    else:
        turn(arrival, (sent, 1, 0))
    hot = db.scalars(select(main.TransferQueueItem).where(
        main.TransferQueueItem.source_id == approval.source_id)).one()
    cold = db.scalars(select(main.TransferQueueItem).where(
        main.TransferQueueItem.source_id != approval.source_id)).one()
    obj = db.get(main.ObjectRecord, hot.object_id)
    archived = db.get(main.ObjectRecord, cold.object_id)
    assert cold.state == 'READY' and cold.attempts == 0 and cold.retry_at is None
    reason = 'DISPATCH_PAUSED' if arrival == 'revoke' else 'RESTORE_RISK'
    assert express_decisions.latest(db.connection(), [hot.wave_id])[hot.wave_id]['reason'] == reason

    def parked():
        assert hot.state == 'MULTIPART_RESUME' and hot.attempts == 0 and hot.retry_at is None
        assert obj.multipart_upload_id == 'restart'
        assert obj.transfer_progress_bytes == (FILE_BYTES if commit_only else 4 * PART_BYTES)
        rows = db.execute(select(main.MultipartCheckpointPart.__table__).order_by(
            main.MultipartCheckpointPart.part_number)).all()
        assert [row.part_number for row in rows] == sent
        return rows

    saved = parked()
    # The next turn must deliver the urgent restore without waiting for
    # another observer sample or manually changing the parked task.
    turn('urgent', ([], 0, 0))
    assert parked() == saved
    assert cold.state == 'TRANSFERRED' and cold.attempts == 1
    assert archived.delivery_integrity_status == 'OCI_ACCEPTED'
    assert archived.transferred_at < archived.restore_expires_at
    refresh()
    refresh()
    if arrival == 'revoke':
        # No urgent work left and healthy capacity: only the revoked
        # grant prevents the next process from completing the file.
        budget = express_priority.published(db, claim=True)['payload']
        assert budget['reason'] == 'OBSERVED' and budget['healthy_samples'] == 2
        assert worker.reconcile_restored_transfer_lane(db, settings) == 0
        turn('revoked', ([], 0, 0))
        assert parked() == saved
        from app.express_dispatch_control import previous_dispatch_held
        assert db.scalar(select(previous_dispatch_held()))
        assert post('authorize', 2)['revision'] == 3
        assert express_priority.dispatch_revision(db) == 3
        # Revocation drained the previous dispatcher. Let the controller,
        # not a manual task insert, release the parked work exactly once.
        assert worker.reconcile_restored_transfer_lane(db, settings) == 1
        db.commit()
        assert worker.reconcile_restored_transfer_lane(db, settings) == 0
        refresh()
        lane = main.RuntimeLaneControlState
        drained = db.execute(select(lane.approved_workers, lane.effective_worker_cap,
            lane.active_workers, lane.target_workers, lane.host_worker_cap, lane.decision_reason)).one()
        point = express_priority.published(db, claim=True)['payload']
        assert drained[:5] == (0, 0, 0, 0, 8), drained
        assert not point['occupancy']['batches'], point['occupancy']
        holds = []
        chosen = express_priority.candidate(db, {approval.source_id}, now, holds=holds)
        assert chosen is hot, (drained, holds)
    turn('commit-only' if commit_only else 'resume', ([] if commit_only else [5], 0, 1))
    assert hot.state == 'TRANSFERRED' and hot.attempts == 1
    assert obj.delivery_integrity_status == 'OCI_ACCEPTED'
    assert not db.scalar(select(main.MultipartCheckpointPart.part_number))
    turn('idle', ([], 0, 0))
    assert cold.attempts == hot.attempts == 1
    if arrival == 'revoke':
        assert post('revoke', 3)['revision'] == 4
        assert not db.scalar(select(previous_dispatch_held()))
    if arrival == 'arrival':
        from app.express_delivery_evidence import measure, measure_dispatches

        db.commit()
        end = db.scalar(text('SELECT statement_timestamp()'))
        report = measure(db.bind, end - timedelta(minutes=15), end)
        assert report['status'] == 'OBSERVED', json.dumps(report)
        assert report['lanes']['EXPRESS']['bytes'] == FILE_BYTES
        assert report['lanes']['EXPRESS']['redispatched_files'] == 1
        assert report['lanes']['RESTORED']['bytes'] == 1
        intervals = measure_dispatches(db.bind, end - timedelta(minutes=15), end)
        assert intervals['status'] == 'OBSERVED', json.dumps(intervals)
        hot_work = intervals['lanes']['EXPRESS']
        assert hot_work['first_dispatches'] == hot_work['redispatches'] == 1
        assert hot_work['checkpoint_holds'] == 1 and not hot_work['retry_returns']
        assert intervals['lanes']['RESTORED']['first_dispatches'] == 1


@pytest.mark.parametrize('first_batch', [FILE_BYTES], indirect=True, ids=['one-file'])
def test_reconciled_parts_hold_sei_across_worker_restarts(first_batch, prepared, ready_batch, monkeypatch):
    """A stale one-byte remainder must not finance a concurrent restore."""
    from app import express_admission, express_window_reservation as windows

    db, source, item = ready_batch
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Independent workers require shared PostgreSQL')
    schema, modified, now, approval = _restart_budget(
        db, source, first_batch[1].modified, prepared, monkeypatch)
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    monkeypatch.setattr(rm, 'now', lambda: now)

    def refresh():
        nonlocal now
        now += timedelta(seconds=1)
        db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
        db.commit()
        settle(db.bind, max_turns=200)

    def transfer(stage, **callbacks):
        db.commit()
        calls = _process_turn(_turn, schema, stage, modified, now, approval, **callbacks)
        db.expire_all()
        assert not db.scalar(select(windows.reservation.c.id))
        assert not db.scalar(select(windows.part_requests.c.token))
        assert not db.scalar(select(windows.commit_intent.c.token))
        return calls

    refresh()
    assert transfer('stop') == ([1, 2, 3, 4], 1, 0)
    obj = db.get(main.ObjectRecord, item.object_id)
    assert item.state == 'MULTIPART_RESUME' and obj.transfer_progress_bytes == FILE_BYTES - 1
    refresh()
    captured = {}

    def publish_before_reconciliation():
        settle(db.bind, max_turns=200)
        db.expire_all()
        budget = express_priority.published(db, claim=False)['payload']
        charge = budget['occupancy']['standard_charges'][str(item.id)]
        assert charge['remaining_bytes'] == 1 and charge['batch_id'] == item.dispatch_batch_id
        assert budget['pending_restore_bytes'] == 10**12 and budget['healthy_samples'] == 2
        captured['budget'] = budget
        db.commit()

    def attempt_during_upload():
        db.expire_all()
        grant = db.execute(select(windows.reservation)).one()
        assert grant.item_id == item.id and grant.lease_token == item.lease_token
        assert grant.reserved_bytes == 4 * PART_BYTES and obj.transfer_progress_bytes == 0
        budget = captured['budget']
        # Leave one full second plus half a batch. At this rate the stale
        # remainder fits, while the four calls already in flight do not.
        per_second = int(budget['conservative_mbps'] * 1_000_000 / 8)
        size = (86400 - restore_slack.MARGIN - 1) * per_second - 2 * PART_BYTES - 10**12
        assert size > 0
        run = main.DynamicPipelineRun(source_id=source.id, status='SCHEDULED', scheduled_restores=True,
            target_max_bytes=size, target_transfer_seconds=10, max_objects=2, restore_horizon_waves=2,
            restore_days=1, restore_tier='BULK')
        db.add(run)
        db.flush()
        wave = main.Wave(source_id=source.id, name='next-archive', pipeline_run_id=run.id,
                         status='RESTORE_SCHEDULED', restore_days=1, restore_tier='BULK',
                         max_bytes=size, restore_submission_deadline_at=now)
        db.add(wave)
        db.flush()
        for i, volume in enumerate((size // 2, size - size // 2)):
            db.add(main.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=f'archive/new-{i}',
                storage_class='DEEP_ARCHIVE', state='WAVE_ASSIGNED', size_bytes=volume))
        task = main.Task(wave_id=wave.id, kind='SUBMIT_BATCH_RESTORE', state='READY', available_at=now)
        db.add(task)
        db.commit()
        assert _process_turn(_sei_turn, schema, now, approval) == (1, 0)
        db.expire_all()
        assert task.error == express_admission.CAPACITY_HOLD_PREFIX + 'RESTORE_RISK', task.error
        assert (task.state, task.attempts, task.failure_count) == ('READY', 0, 0)
        attempt = db.scalars(select(main.RestoreAttempt)).one()
        assert attempt.wave_id == wave.id and not attempt.job_id and attempt.manifest_etag
        captured.update(task=task, attempt=attempt.id, wave=wave, size=size)
        assert db.execute(select(windows.reservation)).one() == grant
        db.commit()

    assert transfer('reconcile', on_listing=publish_before_reconciliation,
                    on_upload=attempt_during_upload) == ([1, 2, 3, 4], 0, 0)
    assert obj.transfer_progress_bytes == FILE_BYTES - 1 and obj.multipart_upload_id == 'restart'
    assert item.state == 'MULTIPART_RESUME' and not item.lease_token and not item.attempts
    refresh()
    assert transfer('resume') == ([5], 0, 1)
    assert item.state == 'TRANSFERRED' and obj.delivery_integrity_status == 'OCI_ACCEPTED'
    task = captured['task']
    assert task.available_at > now
    now = task.available_at
    refresh()
    refresh()
    assert _process_turn(_sei_turn, schema, now, approval) == (0, 1)
    db.expire_all()
    attempt = db.scalars(select(main.RestoreAttempt)).one()
    assert attempt.id == captured['attempt'] and attempt.job_id == 'simulated-archive-job'
    assert task.state == 'SUCCEEDED' and task.failure_count == 0
    assert captured['wave'].batch_job_id == attempt.job_id and not obj.restore_requested_at
    assert express_admission.awaiting_capture(db, {})
    refresh()
    final = express_priority.published(db, claim=False)['payload']
    assert final['pending_restore_bytes'] == 10**12 + captured['size']
    assert not express_admission.awaiting_capture(db, final)
    assert transfer('idle') == ([], 0, 0)


@pytest.mark.parametrize('first_batch', [FILE_BYTES], indirect=True, ids=['one-file'])
@pytest.mark.parametrize('protected_bytes,pressure,recovery', [
    (10**12, 10, 900),
    (10**10, 1, 6),
], ids=['full-window', 'tail-only'])
def test_restart_raiju_with_pressure_then_resume_once(
        first_batch, prepared, ready_batch, monkeypatch, protected_bytes, pressure, recovery):
    db, source, ready = ready_batch
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Process restart requires shared PostgreSQL')
    scope = first_batch[1]
    assert ready.size_bytes == FILE_BYTES and prepared.matches_item(db, ready)
    schema, modified, now, approval = _restart_budget(
        db, source, scope.modified, prepared, monkeypatch, protected_bytes)
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    monkeypatch.setattr(rm, 'now', lambda: now)

    def preserved_state():
        from app import express_decisions
        return [db.execute(select(table).order_by(*table.primary_key.columns)).all() for table in (
            main.MultipartCheckpointPart.__table__, main.WaveCreationConfiguration.__table__,
            express_priority.policies, express_decisions.history, incremental_pipeline.batch_runs,
            incremental_pipeline.run_owners, incremental_pipeline.items)]

    owner = source if recovery == 6 else source.migration_project
    wave = db.get(main.Wave, ready.wave_id)
    field, hold = ('status', 'PAUSED') if recovery == 6 else ('archived_at', now)
    original = getattr(owner, field)
    for stage, expected in [('stop', ([1,2,3,4], 1, 0)), ('rollback', ([], 0, 0)),
                            ('wrong-scope', ([], 0, 0)),
                            ('owner-held', ([], 0, 0)),
                            ('wave-held', ([], 0, 0)),
                            ('pressure', ([], 0, 0)),
                            ('resume', ([5], 0, 1)), ('idle', ([], 0, 0))]:
        if stage == 'owner-held':
            setattr(owner, field, hold)
            before_hold = preserved_state()
        elif stage == 'wave-held':
            setattr(owner, field, original)
            wave.restore_reapproval_required = True
            before_hold = preserved_state()
        elif stage == 'pressure':
            wave.restore_reapproval_required = False
        for rate in ([recovery]*4 if stage == 'resume' else [pressure] if stage == 'pressure' else [900]):
            # PG capture triggers use clock_timestamp(). Keep the synthetic
            # clock within the 15s lag guard even on a fast test host.
            now += timedelta(seconds=1)
            db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=rate, active_workers=2))
            db.commit()
            settle(db.bind, max_turns=200)
        with db.bind.connect() as connection:
            point = rm.read_snapshot(connection, restore_slack.SCOPE, 0)['payload']
            assert point['pending_restore_bytes'] == protected_bytes
            assert point['reason'] == ('AT_RISK' if stage == 'pressure' else 'OBSERVED'), (stage, point)
            assert point['healthy_samples'] == (0 if stage == 'pressure' else 2)
            if stage == 'resume' and recovery == 6:
                from app.express_window_reservation import DISPATCH_CHECKPOINT_GUARD_SECONDS as guard
                until = restore_slack.timestamp(point['valid_until'])
                assert not restore_slack.checkpoint_fits(point, PART_BYTES, now, until, guard)
                assert restore_slack.checkpoint_fits(point, 1, now, until, guard)
        # Carry the original approval across worker restarts; never recalculate
        # it from whatever the new worker happens to see.
        active_scope = None if stage == 'rollback' else approval
        if stage == 'wrong-scope':
            active_scope = replace(approval, expected_fingerprint='0' * 64)
        result = _process_turn(_turn, schema, stage, modified, now, active_scope)
        db.expire_all()
        item = db.scalars(select(main.TransferQueueItem)).one()
        obj = db.get(main.ObjectRecord, item.object_id)
        assert item.id == ready.id and obj.object_key == scope.key
        assert prepared.matches_item(db, item) == (stage != 'wave-held')
        assert result == expected, (stage, item.state, item.decision_reason,
            list(db.execute(select(main.Task.state, main.Task.error))))
        assert not item.lease_token and not db.scalar(select(main.RestoreAttempt.id))
        parts = set(db.scalars(select(main.MultipartCheckpointPart.part_number)))
        if stage == 'stop':
            before_rollback = preserved_state()
        if stage == 'rollback':
            assert preserved_state() == before_rollback
        if stage == 'owner-held':
            assert getattr(owner, field) and preserved_state() == before_hold
        if stage == 'wave-held':
            assert wave.restore_reapproval_required and preserved_state() == before_hold
        if stage in ('stop', 'rollback', 'wrong-scope', 'owner-held', 'wave-held', 'pressure'):
            assert item.state == 'MULTIPART_RESUME' and obj.transfer_progress_bytes == 4 * PART_BYTES
            assert obj.multipart_part_size == PART_BYTES
            assert parts == {1,2,3,4} and obj.multipart_upload_id == 'restart'
        else:
            assert item.state == 'TRANSFERRED' and obj.delivery_integrity_status == 'OCI_ACCEPTED'
            assert not parts
