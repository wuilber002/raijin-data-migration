from concurrent.futures import Future
import io
import json
import time
from threading import Barrier
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError
from sqlalchemy import event, inspect, select, text
from sqlalchemy.orm import sessionmaker

from app import express_priority as priority, express_window_reservation as windows
from app import console_read_models as models, main, maintenance, real_worker as worker, restore_slack
from test_express_priority import prepare, snapshot
from express_test_window import set_slack
from test_restored_transfer_priority import queued, session


def test_live_multipart_dispatch_yields_to_restore_pressure(dispatch, monkeypatch):
    """Exercise the scheduler, real part executor and durable grant together."""
    sessions, source, item, _, point = dispatch
    engine = sessions.kw['bind']
    if engine.dialect.name != 'postgresql':
        pytest.skip('Part executor and competing reservation need a shared PostgreSQL database')
    from app import express_decisions
    stamp = point['computed_at']
    monkeypatch.setattr(worker, 'utcnow', lambda: stamp)
    monkeypatch.setattr(main, 'utcnow', lambda: stamp)
    data = b'abcdefghijklmnopq'
    source_id, item_id, object_id, wave_id = source.id, item.id, item.object_id, item.wave_id
    with sessions() as db:
        _, _, urgent_obj, urgent = queued(db, 'arriving-restore', restored=True)
        urgent_id = urgent.id
        urgent.state = 'RETRY_WAIT'
        urgent.retry_at = stamp + timedelta(hours=1)
        urgent_obj.restore_expires_at = stamp + timedelta(days=2)
        urgent.restore_expires_at = urgent_obj.restore_expires_at
        urgent.predicted_transfer_seconds = 10
        current = db.get(main.TransferQueueItem, item_id)
        current.state, current.lease_token, current.lease_owner, current.lease_expires_at = 'READY', None, None, None
        current.attempts = 0
        current.size_bytes = len(data)
        obj = db.get(main.ObjectRecord, object_id)
        obj.state, obj.size_bytes = 'RESTORED', len(data)
        task = db.scalar(select(main.Task).where(main.Task.wave_id == wave_id))
        task.worker_id, task.lease_expires_at = worker.WORKER_ID, stamp + timedelta(minutes=5)
        db.commit()
        task_id = task.id

    s3, dest = Mock(), Mock()
    dest.base_client.endpoint = 'https://oci.test'
    s3.head_object.return_value = {'ETag': '"source"', 'ContentLength': len(data)}
    s3.get_object_tagging.return_value = {'TagSet': []}
    dest.create_multipart_upload.return_value.data.upload_id = 'test-window'
    uploaded, veto, batch_timings = {}, [], []
    elapsed, reservation_timings = [], []
    released = []
    in_flight = Barrier(4, timeout=15)

    def read(**options):
        assert options['IfMatch'] == '"source"'
        lo, hi = map(int, options['Range'][6:].split('-'))
        return dict(s3.head_object.return_value, ContentRange=f'bytes {lo}-{hi}/{len(data)}',
                    ContentLength=hi - lo + 1, Body=io.BytesIO(data[lo:hi+1]))

    def upload(_ns, _bucket, _key, upload_id, number, body, **_):
        assert upload_id == 'test-window'
        # Raise pressure only after all four SDK calls have started.
        in_flight.wait()
        if number == 1:
            with sessions() as db:
                grant = db.execute(select(windows.reservation)).one()
                assert grant.item_id == item_id and grant.part_count == 4
                lease = db.get(main.TransferQueueItem, item_id)
                competitor = worker.express_dispatch_options(db, lease, db.get(main.Source, source_id))['express_window']
            with pytest.raises(windows.WindowUnavailable, match='WINDOW_ALREADY_RESERVED'):
                with competitor.admit((4,)):
                    pytest.fail('Competing reservation spent an in-flight window')
            with sessions.begin() as db:
                protected = db.get(main.TransferQueueItem, urgent_id)
                protected.restore_expires_at = stamp + timedelta(seconds=75)
                db.flush()
                assert priority.risk_pending(db, main.runtime_settings(db), stamp)
                veto.append(time.monotonic())
        uploaded[number] = body
        return SimpleNamespace(headers={'etag': str(number)})

    s3.get_object.side_effect = read
    dest.upload_part.side_effect = upload
    monkeypatch.setattr(worker, 'aws_clients', lambda *_: (s3, None, None))
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_: ('test', None))
    monkeypatch.setattr(worker, 'object_storage_client', lambda *_, **__: dest)
    monkeypatch.setattr(worker, 'DIRECT_SHA_LIMIT', 4)
    monkeypatch.setattr(worker, 'effective_multipart_part_size', lambda *_: 4)
    monkeypatch.setattr(worker, '_transfer_timing_settings', SimpleNamespace(enabled=True, start=lambda _: None))
    monkeypatch.setattr(worker, '_raiju_host_capacity',
        lambda *_: worker.RaijuHostCapacity(8, 1, 'test', 8 << 30, 12 << 30))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *_, **__: (1, None))
    monkeypatch.setattr(worker, 'emit_multipart_timing',
        lambda _source, count, size, seconds, phases, **kw: batch_timings.append((count, size, seconds, phases, kw)))
    monkeypatch.setattr(worker, 'emit_multipart_reservation_timing',
        lambda *values: reservation_timings.append(values))
    settle_window = windows.DurableWindow._settle

    def observe_settlement(gate, grant):
        with sessions() as db:
            checkpoints = list(db.scalars(select(main.MultipartCheckpointPart.part_number)
                .where(main.MultipartCheckpointPart.object_id == object_id)))
            assert sorted(checkpoints) == [1, 2, 3, 4]
        settle_window(gate, grant)
        elapsed.append(time.monotonic() - veto[0])

    monkeypatch.setattr(windows.DurableWindow, '_settle', observe_settlement)
    with sessions() as db:
        settings = main.runtime_settings(db)
        worker.transfer_continuous(db, db.get(main.Task, task_id), settings)
        db.expire_all()
        current = db.get(main.TransferQueueItem, item_id)
        assert current.state == 'MULTIPART_RESUME'
        assert current.attempts == 0 and current.lease_token is None
        released.append(time.monotonic() - veto[0])
        assert db.get(main.ObjectRecord, object_id).transfer_progress_bytes == 16
        assert db.scalar(select(windows.reservation.c.id)) is None
        assert db.scalar(select(windows.commit_intent.c.token)) is None
        assert 'RESTORE_RISK' in db.scalars(select(express_decisions.history.c.reason)
            .where(express_decisions.history.c.wave_id == wave_id)).all()
        assert db.scalar(select(main.RestoreAttempt.id)) is None
    assert sorted(uploaded) == [1, 2, 3, 4]
    assert b''.join(uploaded[i] for i in sorted(uploaded)) == data[:16]
    assert len(elapsed) == 1 and 0 <= elapsed[0] <= released[0]
    assert [(count, size) for count, size, *_ in batch_timings] == [(4, 16)]
    (measured_source, granted, admission, settlement, held), = reservation_timings
    assert (measured_source, granted) == (source_id, 4)
    assert admission > 0 and settlement > 0
    _, _, seconds, phases, options = batch_timings[0]
    assert options['express'] is True and held >= admission + seconds + settlement
    assert seconds > 0 and {'download', 'upload', 'checkpoint', 'client', 'express_guard'} <= phases.keys()
    print(f'Express isolated restore-pressure rehearsal: batch={seconds:.4f}s '
          f'pressure_to_reservation_release={elapsed[0]:.4f}s '
          f'pressure_to_lease_release={released[0]:.4f}s; phases={phases}')
    dest.commit_multipart_upload.assert_not_called()
    assert isinstance(dest.create_multipart_upload.call_args.kwargs['retry_strategy'],
                      worker.oci.retry.NoneRetryStrategy)
    assert s3.get_object.call_count == dest.upload_part.call_count == 4


def publish_test_budget(db, point):
    """Persist the publication envelope for a synthetic restore observation."""
    connection = db.connection()
    for table in (models.control, models.snapshots):
        table.create(connection, checkfirst=True)
    if db.scalar(select(models.control.c.id).where(models.control.c.id == 1)) is None:
        db.execute(models.control.insert().values(id=1, tenant_id='fixture', capture_enabled=True,
            state='SHADOW', baseline_complete=True, generation=point['generation'],
            version=point['version'], updated_at=point['computed_at']))
    models._store(connection, models.state(connection), restore_slack.SCOPE, 0, point['version'],
                  point['payload'], computed_at=point['computed_at'])


@pytest.fixture
def dispatch(session, monkeypatch):
    source, wave, obj, item, run, config = prepare(session, 'p0-dispatch')
    priority.freeze(session, wave, run, config, source)
    obj.etag = 'source'
    obj.size_bytes = item.size_bytes = 20 * 1024**2
    item.state = 'READY'
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING')
    session.add_all([task, main.RuntimeLaneControlState(id=1, approved_workers=4, effective_worker_cap=4)])
    settings = main.runtime_settings(session)
    session.commit()
    windows.metadata.create_all(session.bind)
    sessions = sessionmaker(bind=session.bind)
    monkeypatch.setattr(worker, 'SessionLocal', sessions)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    from express_test_grant import grant_dispatch
    grant_dispatch(monkeypatch)
    point = snapshot(main.utcnow())
    publish_test_budget(session, point)
    monkeypatch.setattr(priority, 'published', lambda *_, **__: point)
    assert worker.claim_continuous_transfer_batch(session, source, settings, task, max_items=1) == [item]
    session.commit()
    gate = worker.express_dispatch_options(session, item, source)['express_window']
    session.rollback()
    return sessions, source, item, gate, point


@pytest.fixture
def archive_dispatch(dispatch, monkeypatch):
    from app import express_import as p, express_import_authority as auth
    sessions, source, item, _, point = dispatch
    p.metadata.create_all(sessions.kw['bind'])
    s3, dest = multipart_clients(sessions, item, monkeypatch)
    at = point['computed_at']
    monkeypatch.setattr(worker, 'utcnow', lambda: at)
    with sessions.begin() as db:
        q = db.get(main.TransferQueueItem, item.id)
        wave = db.get(main.Wave, q.wave_id)
        run = db.get(main.DynamicPipelineRun, wave.pipeline_run_id)
        config = db.get(main.WaveCreationConfiguration, wave.creation_configuration_id)
        obj = db.get(main.ObjectRecord, q.object_id)
        db.execute(priority.policies.delete())
        wave.planner_mode = 'P0_IMPORT'
        run.status = 'IN_PROGRESS'
        run.planner_version = p.PLANNER
        obj.storage_class = 'DEEP_ARCHIVE'
        obj.restored_at = at
        expiry = (at + timedelta(days=3)).replace(microsecond=0)
        obj.restore_expires_at = q.restore_expires_at = expiry
        from email.utils import format_datetime
        s3.head_object.return_value.update(StorageClass='DEEP_ARCHIVE',
            Restore=f'ongoing-request="false", expiry-date="{format_datetime(expiry, usegmt=True)}"')
        obj.planned_transfer_seconds = q.predicted_transfer_seconds = 60
        db.add(main.ImportPipelineItem(id=1, pipeline_run_id=run.id, wave_id=wave.id, object_id=obj.id, sequence=1))
        db.execute(p.approvals.insert().values(run_id=run.id, source_id=source.id,
            configuration_id=config.id, revision=config.revision, actor_id=1, created_at=at, scope='scope'))
        db.execute(p.members.insert().values(run_id=run.id, object_id=obj.id, identity=p.identity(source, obj)))
        db.execute(p.active.insert().values(slot=1, run_id=run.id, wave_id=wave.id))
        db.flush()
        assert auth.bind(db, wave, obj, at)
        assert not auth.dispatch(db, q.id, q.lease_token, run.id + 1, at)
        assert not auth.dispatch(db, q.id, 'stale', run.id, at)
        gate = worker.express_dispatch_options(db, q, source)['express_window']
    return sessions, source, item, gate, s3, dest, at


def test_import_claim_with_ordinary_peer_and_without_pilot(archive_dispatch, monkeypatch):
    from app import express_dispatch_control, express_import as p
    sessions, source, item, _, _, _, at = archive_dispatch
    monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
    monkeypatch.setattr(express_dispatch_control, 'active_window', lambda *a, **kw: None)
    monkeypatch.setattr(main, 'utcnow', lambda: at)
    with sessions() as db:
        src = db.get(main.Source, source.id)
        _, _, _, peer = queued(db, 'peer', source=src)
        q = db.get(main.TransferQueueItem, item.id)
        obj = db.get(main.ObjectRecord, q.object_id)
        q.state, q.lease_token, q.lease_expires_at = 'READY', None, None
        q.available_at = peer.available_at = at
        obj.state = 'RESTORED'
        db.get(main.Wave, q.wave_id).status = 'RESTORING'
        db.commit()
        assert worker._continuous_ready_item_count(db, src.id, at) == 2
        assert priority.candidate(db, {src.id}, at) == q
        q.retry_at = at + timedelta(minutes=1)
        db.commit()
        assert priority.candidate(db, {src.id}, at) is None
        q.retry_at = None
        db.execute(p.approvals.update().values(revoked_at=at))
        db.commit()
        assert worker._continuous_ready_item_count(db, src.id, at) == 1
        assert priority.candidate(db, {src.id}, at) is None
        db.execute(p.approvals.update().values(revoked_at=None))
        db.commit()
        task = db.scalar(select(main.Task).where(main.Task.wave_id == q.wave_id))
        assert worker.claim_continuous_transfer_batch(db, src, main.runtime_settings(db), task, max_items=1) == [q]
        assert peer.state == 'READY'
        db.commit()
        assert worker.express_dispatch_options(db, q, src)['express_window'].import_run_id


def test_import_reprices_older_standard_batch(archive_dispatch, dispatch):
    from app import express_import as p
    sessions, source, item, gate, _, _, at = archive_dispatch
    point = dispatch[-1]
    with sessions.begin() as db:
        q = db.get(main.TransferQueueItem, item.id)
        obj = db.get(main.ObjectRecord, q.object_id)
        obj.storage_class = 'STANDARD'
        obj.restore_expires_at = q.restore_expires_at = None
        obj.size_bytes = q.size_bytes = 20 * 1024**2
        db.execute(p.members.update().values(identity=p.identity(source, obj),
                                             expires_at=at + timedelta(hours=1)))
        previous = q.dispatch_batch_id
        replacement = main.TransferDispatchBatch(source_id=q.source_id, wave_id=q.wave_id)
        db.add(replacement)
        db.flush()
        q.dispatch_batch_id = replacement.id
        db.flush()
        gate = worker.express_dispatch_options(db, q, source)['express_window']
        charge = dict(batch_id=previous, object_id=q.object_id, source_id=q.source_id,
                      wave_id=q.wave_id, size_bytes=q.size_bytes, remaining_bytes=q.size_bytes)
        key = str(q.id)
        busy = dict(leased_objects=1, batches={key: previous}, additional_bytes=q.size_bytes,
                    standard_charges={key: charge})
    budget = point['payload']
    budget.update(occupancy=busy, conservative_mbps=8)
    set_slack(budget, 6)
    with pytest.raises(windows.WindowUnavailable, match='INSUFFICIENT_SLACK'):
        with gate.admit((16 * 1024**2,)):
            pytest.fail('An older batch must not cover the cost of this part')
    set_slack(budget, 60)
    with gate.admit((1024,)) as count:
        assert count == 1
    busy['batches'][key] = previous + 1000
    with pytest.raises(windows.WindowUnavailable, match='OCCUPANCY_UNCERTAIN'):
        gate.check_unresolved()


def test_import_skipped_approval_never_grants_until_relocked(archive_dispatch, monkeypatch):
    from app import express_import_authority as auth
    sessions, _, _, gate, _, _, _ = archive_dispatch
    original = auth.dispatch
    def skip_locked(*args, lock=False):
        return None if lock else original(*args)
    with monkeypatch.context() as patch:
        patch.setattr(auth, 'dispatch', skip_locked)
        with pytest.raises(windows.WindowUnavailable, match='APPROVAL_BUSY'):
            with gate.admit((1024,)):
                pytest.fail('unlocked authorization')
    with gate.admit((1024,)) as count:
        assert count == 1


@pytest.mark.parametrize('change', ['busy', 'revoked', 'lost'])
def test_import_finalization_without_capacity_pin(archive_dispatch, monkeypatch, change):
    from app import express_import as p
    sessions, source, item, gate, s3, dest, at = archive_dispatch
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        obj.multipart_upload_id, obj.multipart_upload_marker = 'parked-upload', 'a' * 32
        obj.multipart_part_size, obj.transfer_progress_bytes = 4, 5
        for number, payload in enumerate((b'1234', b'5'), 1):
            db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=number,
                size_bytes=len(payload), etag='accepted', checksum_sha256=worker.sha256_b64(payload)))
    dest.list_multipart_upload_parts.return_value = SimpleNamespace(headers={}, data=[
        dict(part_number=1, size=4, etag='accepted'), dict(part_number=2, size=1, etag='accepted')])
    original = gate.prepare_commit

    def prepare(*args, **kwargs):
        deadline = original(*args, **kwargs)
        with sessions.begin() as db:
            if change == 'revoked':
                db.execute(p.approvals.update().values(revoked_at=at))
            elif change == 'lost':
                db.get(main.TransferQueueItem, item.id).lease_token = 'replacement'
        return deadline

    monkeypatch.setattr(gate, 'prepare_commit', prepare)
    monkeypatch.setattr(worker, '_transfer_timing_settings', SimpleNamespace(enabled=True))
    monkeypatch.setattr(priority, 'published', Mock(side_effect=AssertionError('capacity pin')))
    monkeypatch.setattr(gate, 'observe', Mock(side_effect=AssertionError('capacity pin')))

    def transfer():
        worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket,
            item.object_id, 0, False, configured_multipart_part_size=4, express_window=gate)

    if change == 'busy':
        transfer()
        dest.commit_multipart_upload.assert_called_once()
        assert gate.timing.point['reused_bytes'] == 5
        assert list(gate.timing.point['finalization_ms']) == [
            'parts_verified', 'commit_requested', 'oci_accepted', 'receipt_persisted']
        with sessions() as db:
            assert db.get(main.ObjectRecord, item.object_id).delivery_integrity_status == 'OCI_ACCEPTED'
    else:
        with pytest.raises((windows.CommitNotStarted, worker.ExpressMultipartWindowClosed),
                           match='DISPATCH_PAUSED|LEASE_LOST'):
            transfer()
        assert gate.timing.point['last_stage'] == 'parts_verified'
        dest.commit_multipart_upload.assert_not_called()
    dest.upload_part.assert_not_called()
    s3.get_object.assert_not_called()


def test_import_creation_preflight_does_not_pin_console(archive_dispatch, monkeypatch):
    _, _, _, gate, _, _, _ = archive_dispatch
    publish = Mock(wraps=priority.published)
    monkeypatch.setattr(priority, 'published', publish)
    gate.check_unresolved()
    assert publish.call_args.kwargs == {'claim': False}


def test_import_rechecks_archive_member_before_each_part(archive_dispatch):
    from app import express_import as p
    sessions, _, _, gate, _, _, at = archive_dispatch
    gate.check_unresolved()
    with gate.admit((1024,)) as count:
        assert count == 1
        assert not gate.issue_hold((None, None, None))
        with sessions.begin() as db:
            db.execute(p.approvals.update().values(revoked_at=at))
        assert gate.issue_hold((None, None, None)) == 'DISPATCH_PAUSED'
    with pytest.raises(windows.WindowUnavailable, match='DISPATCH_PAUSED'):
        gate.check_unresolved()


@pytest.mark.parametrize('case', ['short', 'expired', 'revoke', 'refresh'])
def test_archive_transfer_revalidates_before_remote_writes(archive_dispatch, monkeypatch, case):
    from app import express_import as p
    sessions, source, item, gate, s3, dest, at = archive_dispatch
    if sessions.kw['bind'].dialect.name != 'postgresql':
        pytest.skip('The part executor uses independent database sessions')
    if case == 'short':
        monkeypatch.setattr(worker, 'DIRECT_SHA_LIMIT', 16)
    elif case == 'refresh':
        original = gate.before_part_call
        calls = []
        def renew(issuance, upload, number, request_id):
            calls.append(number)
            if len(calls) == 1:
                raise windows.WindowUnavailable('NEW_INPUT')
            original(issuance, upload, number, request_id)
        monkeypatch.setattr(gate, 'before_part_call', renew)
        monkeypatch.setattr(worker._worker_shutdown_requested, 'wait', lambda seconds: False)
    elif case == 'expired':
        s3.head_object.return_value.pop('Restore')
    else:
        read = s3.get_object.side_effect

        def revoke(**kwargs):
            with sessions.begin() as db:
                db.execute(p.approvals.update().values(revoked_at=at))
            return read(**kwargs)

        s3.get_object.side_effect = revoke

    def transfer():
        worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket,
            item.object_id, 0, False, configured_multipart_part_size=16, express_window=gate)

    if case in ('short', 'refresh'):
        transfer()
        if case == 'refresh':
            assert calls == [1, 1]
            dest.create_multipart_upload.assert_called_once()
        dest.upload_part.assert_called_once()
        dest.commit_multipart_upload.assert_called_once()
        with sessions() as db:
            assert db.get(main.ObjectRecord, item.object_id).state == 'TRANSFERRED'
    else:
        with pytest.raises(worker.IncrementalSourceMismatch if case == 'expired' else worker.ExpressMultipartWindowClosed):
            transfer()
        dest.upload_part.assert_not_called()
        dest.commit_multipart_upload.assert_not_called()
        if case == 'expired':
            dest.create_multipart_upload.assert_not_called()
    dest.put_object.assert_not_called()


@pytest.mark.parametrize('change', ['risk', 'suspended', 'rebuild', 'failure', 'missing', 'budget-failure'])
def test_part_requires_the_original_healthy_publication(dispatch, change):
    sessions, _, item, gate, point = dispatch
    upload = ('upload', 'a' * 32, 4)
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = upload
    issuance, trace = windows.PartIssuance(), {}
    with pytest.raises(windows.WindowUnavailable, match='NEW_INPUT'):
        with gate.admit((4,), part_numbers=(1,), request_ids=trace, upload_id='upload', issuance=issuance):
            # An unrelated control version advance is not a new budget.
            with sessions.begin() as db:
                db.execute(models.control.update().values(version=point['version'] + 1))
            assert gate.issue_hold(upload) is None
            with sessions.begin() as db:
                if change == 'risk':
                    # A revised deadline can change the budget without any
                    # new physical sample or even a new projection version.
                    at = point['computed_at'] + timedelta(milliseconds=1)
                    budget = dict(point['payload'], observed_at=at, reason='AT_RISK', healthy_samples=0,
                                  minimum_slack_seconds=-10, windows=[dict(slack_seconds=-10)])
                    publish_test_budget(db, dict(point, computed_at=at, payload=budget))
                elif change == 'missing':
                    db.execute(models.snapshots.delete().where(models.snapshots.c.scope_type == restore_slack.SCOPE))
                elif change == 'budget-failure':
                    version = point['version'] + 1
                    c = db.connection()
                    models._store(c, models.state(c), restore_slack.FAILURE_SCOPE, 0, version,
                                  dict(failed_version=version))
                else:
                    changes = {'suspended': dict(state='SUSPENDED'), 'rebuild': dict(generation='other'),
                               'failure': dict(consecutive_failures=1)}
                    db.execute(models.control.update().values(**changes[change]))
            gate.before_part_call(issuance, upload, 1, trace[1])
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.id)) is None
        assert db.scalar(select(windows.part_requests.c.token)) is None


@pytest.mark.parametrize('interrupted', [False, True])
def test_part_preflight_only_accepts_submissions_accounted_for_at_admission(dispatch, interrupted):
    from app import restore_submission_state as store

    sessions, _, item, gate, point = dispatch
    with sessions() as db:
        _, wave, _, restored = queued(db, 'accounted', restored=True, expires=True)
        restored.predicted_transfer_seconds = 60
        wave.status = 'RESTORING'
        task = main.Task(wave_id=wave.id, kind='SUBMIT_BATCH_RESTORE', state='SUCCEEDED')
        db.add(task)
        obj = db.get(main.ObjectRecord, item.object_id)
        upload = ('upload', 'a' * 32, 4)
        obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = upload
        db.flush()
        point['payload']['observed_submissions'] = [task.id]
        db.commit()
    with gate.admit((4,), part_numbers=(1,), request_ids={}, upload_id='upload'):
        assert gate.issue_hold(upload) is None
        with sessions() as db:
            _, wave, _, restored = queued(db, 'new-restore', restored=True, expires=True)
            restored.predicted_transfer_seconds = 60
            wave.status = 'TRANSFER_DRAINING'
            wave.batch_job_id = 'polled-before-issue'
            task = main.Task(wave_id=wave.id, kind='SUBMIT_BATCH_RESTORE', state='SUCCEEDED')
            db.add(task)
            db.flush()
            if interrupted:
                wave.status, task.state = 'PAUSED', 'CANCELLED'
                family = dict(phase='AWS_ACCEPTED', applied_cursor=0, issue_started=True)
                db.execute(store.preparations.insert().values(task_id=task.id, wave_id=wave.id,
                    protocol=store.VERSION, context_json='{}', updated_at=main.utcnow(),
                    progress_json=json.dumps(dict(phase='SUBMIT', families={'GLACIER': family}))))
            # A later publication cannot retroactively fund this grant.
            point['payload']['observed_submissions'].append(task.id)
            db.commit()
        assert gate.issue_hold(upload) == 'RESTORE_CAPTURE_PENDING'


def seed_boundary_load(sessions, point):
    at = point['computed_at']
    with sessions() as db:
        source, wave, _, _ = queued(db, 'non-urgent')
        source_id, project_id, wave_id = source.id, source.migration_project_id, wave.id
    with sessions.begin() as db:
        db.execute(text("""
            INSERT INTO runtime_lane_measurements (observed_at, aggregate_mbps, active_workers)
            SELECT CAST(:at AS timestamptz) - n * interval '20 seconds', 900, 2
            FROM generate_series(0, 99999) AS n
        """), {'at': at})
        point['payload']['sample_basis'] = restore_slack.sample_basis(
            restore_slack.recent_samples(db.connection()))
        ids = range(1000, 9000)
        db.execute(main.ObjectRecord.__table__.insert(), [
            dict(id=i, source_id=source_id, wave_id=wave_id, object_key=f'archive/{i}',
                 storage_class='DEEP_ARCHIVE', state='RESTORED', size_bytes=50_000_000_000,
                 planned_transfer_seconds=4*3600, restore_expires_at=at + timedelta(hours=48)) for i in ids])
        db.execute(main.TransferQueueItem.__table__.insert(), [
            dict(source_id=source_id, project_id=project_id, wave_id=wave_id,
                 object_id=i, size_bytes=50_000_000_000, state='READY', predicted_transfer_seconds=4*3600,
                 restore_expires_at=at + timedelta(hours=48)) for i in ids])


def test_sdk_boundary_reads_are_bounded_with_long_measurement_history(dispatch):
    sessions, _, item, gate, point = dispatch
    engine = sessions.kw['bind']
    if engine.dialect.name != 'postgresql':
        pytest.skip('This rehearsal exercises the production PostgreSQL query path')
    gate.clock = lambda: point['computed_at']
    seed_boundary_load(sessions, point)
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = 'upload', 'a' * 32, 4

    def record(_conn, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
        if 'FROM express_multipart_window_reservations' in sql and not identity_query:
            identity_query.append((sql, _args[0]))
        if 'FROM runtime_lane_measurements' in sql and not measured:
            measured.append((sql, _args[0]))
        if 'FROM transfer_queue_items LEFT OUTER JOIN LATERAL' in sql and not queued_deadlines:
            queued_deadlines.append((sql, _args[0]))

    timings = []
    statements = []
    identity_query = []
    measured = []
    queued_deadlines = []
    trace = {}
    with gate.admit((4,), part_numbers=(1,), request_ids=trace, upload_id='upload'):
        event.listen(engine, 'before_cursor_execute', record)
        try:
            for _ in range(40):
                # Rehearse the full preflight with a fresh single-use fence;
                # no provider call is made during this query measurement.
                issuance = windows.PartIssuance()
                issuance.arm(point['payload']['valid_until'], trace)
                started = time.perf_counter()
                gate.before_part_call(issuance, ('upload', 'a' * 32, 4), 1, trace[1])
                timings.append((time.perf_counter() - started) * 1000)
                assert issuance.close()
        finally:
            event.remove(engine, 'before_cursor_execute', record)
        # The singleton reservation must still exist or its predicate
        # short-circuits the identity lookup before the queue is read.
        with engine.connect() as connection:
            identity_sql, identity_params = identity_query[0]
            connection.exec_driver_sql('SET LOCAL join_collapse_limit = 1')
            identity_plan = connection.exec_driver_sql(
                'EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + identity_sql, identity_params).scalar()[0]
            risk_sql, risk_params = queued_deadlines[0]
            risk_plan = connection.exec_driver_sql(
                'EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + risk_sql, risk_params).scalar()[0]['Plan']
            # Avoid relying on physical order: every archive item is now
            # urgent. Roll back the synthetic deadlines on connection close.
            connection.exec_driver_sql("""
                UPDATE transfer_queue_items SET restore_expires_at = CURRENT_TIMESTAMP
                WHERE object_id BETWEEN 1000 AND 8999
            """)
            assert connection.exec_driver_sql(risk_sql, risk_params).scalar_one() is True
            urgent_plan = connection.exec_driver_sql(
                'EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + risk_sql, risk_params).scalar()[0]['Plan']
    assert len(statements) == 40 * 7
    for start in range(0, len(statements), 7):
        mode, limits, identity, samples, capture, risk, peers = statements[start:start+7]
        assert mode == 'set transaction isolation level repeatable read read only'
        assert 'set_config' in limits and 'statement_timeout' in limits
        assert all(sql.startswith('select ') for sql in (identity, samples, capture, risk, peers))
        assert 'where transfer_queue_items.id =' in identity
        assert 'from runtime_lane_measurements' in samples and 'limit' in samples
        assert 'exists' in capture and 'from tasks' in capture
        assert 'from transfer_queue_items left outer join lateral' in risk and 'limit' in risk
        assert 'order by' not in risk
        assert 'planned_transfer_seconds' in risk and 'ix_objects_express_slack' in risk
        assert 'from transfer_queue_items' in peers and 'limit' in peers
        assert 'from express_multipart_window_reservations' in identity
        assert 'from console_read_snapshots' in identity and 'payload_json' not in identity
    with engine.connect() as connection:
        statement, params = measured[0]
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + statement, params).scalar()[0]['Plan']

    def nodes(node):
        yield node
        for child in node.get('Plans', []):
            yield from nodes(child)

    objects = [node for node in nodes(risk_plan) if node.get('Relation Name') == 'objects']
    assert not any(node['Node Type'] == 'Sort' for node in nodes(risk_plan))
    assert len(objects) == 2, objects
    paths = [node for node in objects if node.get('Index Name') == 'ix_objects_express_slack']
    assert len(paths) == 1, objects
    assert 'planned_transfer_seconds' in paths[0]['Index Cond'] and paths[0]['Actual Rows'] == 0, paths
    probes = [node for node in objects if node is not paths[0]]
    assert len(probes) == 1 and probes[0]['Node Type'] in ('Index Scan', 'Index Only Scan')
    assert 'object_id' in probes[0]['Index Cond']
    # 8,001 waiting records and the in-flight Express lease.
    assert probes[0]['Actual Rows'] <= 1 and probes[0]['Actual Loops'] == 8002
    urgent_probes = [node for node in nodes(urgent_plan) if node.get('Relation Name') == 'objects'
                     and 'object_id' in node.get('Index Cond', '')]
    assert len(urgent_probes) == 1 and 1 <= urgent_probes[0]['Actual Loops'] <= 3
    for relation in ('transfer_queue_items', 'objects'):
        lookups = [node for node in nodes(identity_plan['Plan']) if node.get('Relation Name') == relation]
        assert len(lookups) == 1 and lookups[0]['Node Type'] in ('Index Scan', 'Index Only Scan')
        assert lookups[0]['Actual Rows'] == 1
    reads = [node for node in nodes(plan) if node.get('Relation Name') == 'runtime_lane_measurements']
    assert plan['Node Type'] == 'Limit' and plan['Actual Rows'] == 3
    assert len(reads) == 1 and reads[0]['Node Type'] in ('Index Scan', 'Index Only Scan')
    assert reads[0]['Actual Rows'] <= 5
    assert plan['Shared Hit Blocks'] + plan['Shared Read Blocks'] < 30
    print(f'Express SDK boundary: 100000 samples, 8000 restored queue items, 40 checks, '
          f'p95={sorted(timings)[37]:.2f}ms max={max(timings):.2f}ms; '
          f'risk_ms={risk_plan["Actual Total Time"]:.3f} urgent_ms={urgent_plan["Actual Total Time"]:.3f} '
          f'urgent_probes={urgent_probes[0]["Actual Loops"]} '
          f'identity_planning={identity_plan["Planning Time"]:.3f}ms '
          f'identity_execution={identity_plan["Execution Time"]:.3f}ms '
          f'sample_scan_rows={reads[0]["Actual Rows"]} '
          f'sample_execution={plan["Actual Total Time"]:.3f}ms')


@pytest.mark.parametrize('change, reason', [
    ('delivery', 'SCOPE_CHANGED'), ('queue_timestamp', 'SCOPE_CHANGED'),
    ('scope', 'SCOPE_CHANGED'), ('revision', 'SCOPE_CHANGED'), ('lease', 'LEASE_LOST'), ('maintenance', 'MAINTENANCE_ACTIVE'),
    ('pressure', 'RESTORE_RISK'), ('stale', 'UNKNOWN_VERSION'), ('paused_source', 'DISPATCH_PAUSED'),
])
def test_each_dispatch_window_revalidates_after_a_durable_batch(dispatch, monkeypatch, change, reason):
    sessions, source, item, gate, point = dispatch
    gate.check_unresolved()
    with gate.admit((1024**2,)):
        with sessions() as db:
            assert db.scalar(select(windows.reservation.c.item_id)) == item.id
    with sessions.begin() as db:
        assert db.scalar(select(windows.reservation.c.id)) is None
        if change == 'scope':
            db.get(main.Source, source.id).destination_bucket = 'changed'
        if change == 'paused_source':
            db.get(main.Source, source.id).status = 'PAUSED'
        if change == 'revision':
            db.get(main.ObjectRecord, item.object_id).etag = 'replacement'
        if change == 'delivery':
            db.get(main.ObjectRecord, item.object_id).delivery_integrity_verified_at = main.utcnow()
        if change == 'queue_timestamp':
            db.get(main.TransferQueueItem, item.id).transferred_at = main.utcnow()
        if change == 'lease':
            db.get(main.TransferQueueItem, item.id).lease_token = 'replaced'
    if change == 'maintenance':
        maintenance.enter(sessions.kw['bind'], actor='fixture', reason='test pause')
    if change == 'pressure':
        monkeypatch.setattr(priority, 'risk_pending', lambda *_: True)
    if change == 'stale':
        point['payload']['valid_until'] = point['computed_at'] - timedelta(seconds=1)
    with pytest.raises(windows.WindowUnavailable, match=reason):
        with gate.admit(()):
            pytest.fail('commit started after a veto')
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.id)) is None


def test_uncertain_dispatch_blocks_only_express_and_cannot_regrant(dispatch):
    sessions, source, item, gate, _ = dispatch
    with pytest.raises(TimeoutError):
        with gate.admit((1024**2,)):
            raise TimeoutError('outcome unknown')
    with sessions() as db:
        _, _, _, normal = queued(db, 'normal')
        assert worker.express_dispatch_options(db, normal, db.get(main.Source, normal.source_id)) == {}
        assert db.scalar(select(windows.reservation.c.item_id)) == item.id
        parked = db.get(main.TransferQueueItem, item.id)
        parked.state, parked.lease_token = 'MULTIPART_RESUME', None
        db.flush()
        assert priority.candidate(db, {source.id}, main.utcnow(), claim=True) is None
        db.commit()
    with pytest.raises(windows.WindowUnavailable, match='WINDOW_ALREADY_RESERVED'):
        gate.check_unresolved()


def lease_ordinary_file(sessions, now, size):
    with sessions() as db:
        source, wave, obj, peer = queued(db, 'ordinary')
        batch = main.TransferDispatchBatch(source_id=source.id, wave_id=wave.id)
        db.add(batch)
        db.flush()
        obj.size_bytes = peer.size_bytes = size
        peer.state, peer.lease_token = 'LEASED', 'other-raiju'
        peer.dispatch_batch_id = batch.id
        peer.lease_expires_at = now + timedelta(minutes=5)
        ids = peer.id, batch.id
        db.commit()
        return ids


def test_only_matching_standard_occupancy_covers_the_current_batch(dispatch):
    sessions, source, item, _, point = dispatch
    start = point['computed_at']
    gate = windows.for_dispatch(sessions, item.id, item.lease_token, source_bucket=source.s3_bucket,
                                destination_bucket=source.destination_bucket, clock=lambda: start,
                                pause_requested=lambda: False)
    part = 16 * 1024**2
    key = str(item.id)
    assert item.dispatch_batch_id
    charge = dict(batch_id=item.dispatch_batch_id, object_id=item.object_id, source_id=item.source_id,
                  wave_id=item.wave_id, size_bytes=item.size_bytes, remaining_bytes=item.size_bytes)
    busy = dict(batches={key: item.dispatch_batch_id}, leased_objects=1, additional_bytes=item.size_bytes)
    budget = point['payload']
    budget.update(occupancy=busy, conservative_mbps=8)
    set_slack(budget, 6)

    def blocked(reason='NO_PART_FITS'):
        with pytest.raises(windows.WindowUnavailable, match=reason):
            with gate.admit((part,)):
                pytest.fail('Unexpected admission')

    blocked()  # Older observations have no evidence of the individual cost.
    for mismatch in (dict(object_id=item.object_id+1), dict(batch_id=item.dispatch_batch_id+1),
                     dict(source_id=item.source_id+1), dict(wave_id=item.wave_id+1),
                     dict(size_bytes=item.size_bytes+1), dict(remaining_bytes=part-1)):
        busy['standard_charges'] = {key: dict(charge, **mismatch)}
        blocked()
    busy['standard_charges'] = {key: charge}
    busy['additional_bytes'] -= 1
    blocked()
    busy['additional_bytes'] += 1
    budget['reason'] = 'AT_RISK'
    blocked('AT_RISK')
    budget['reason'] = 'OBSERVED'
    # A covered part still needs 17 seconds of real time plus the five-second guard.
    budget['valid_until'] = start + timedelta(seconds=22)
    blocked()
    budget['valid_until'] = start + timedelta(seconds=30)
    with gate.admit((part,)) as count:
        assert count == 1
        assert gate._active_grant.issue_before == start + timedelta(seconds=1)
        assert gate._active_grant.reserved_bytes == part
        assert gate.issue_hold((None, None, None)) is None
        lease_ordinary_file(sessions, start, 1)
        assert gate.issue_hold((None, None, None)) == 'INSUFFICIENT_SLACK'


def test_part_rechecks_competing_bytes_for_the_full_grant(dispatch):
    sessions, source, item, _, point = dispatch
    start = point['computed_at']
    now = start
    gate = windows.for_dispatch(sessions, item.id, item.lease_token, source_bucket=source.s3_bucket,
                                destination_bucket=source.destination_bucket, clock=lambda: now,
                                pause_requested=lambda: False)
    upload = ('upload', 'a' * 32, 4)
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = upload
    # 800 Mbps, 30 s validity, 5 s guard. The eight-byte grant must be
    # charged in full even when checking the first four-byte part.
    with gate.admit((4, 4), part_numbers=(1, 2), request_ids={}, upload_id='upload'):
        peer, _ = lease_ordinary_file(sessions, start, 2_299_999_996)
        assert gate.issue_hold(upload) is None
        now += timedelta(seconds=1)
        assert gate.issue_hold(upload) == 'INSUFFICIENT_SLACK'
        with sessions.begin() as db:
            db.get(main.TransferQueueItem, peer).state = 'TRANSFERRED'
        assert gate.issue_hold(upload) is None


def test_departing_peer_does_not_extend_the_armed_checkpoint_deadline(dispatch):
    sessions, _, item, gate, point = dispatch
    now = point['computed_at']
    gate.clock = lambda: now
    upload = ('upload', 'a' * 32, 4)
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = upload
    peer, _ = lease_ordinary_file(sessions, now, 2_299_999_999)
    issuance, trace = windows.PartIssuance(), {}
    with pytest.raises(windows.WindowUnavailable, match='STALE_BUDGET'):
        with gate.admit((4,), part_numbers=(1,), request_ids=trace, upload_id='upload', issuance=issuance):
            with sessions.begin() as db:
                db.get(main.TransferQueueItem, peer).state = 'TRANSFERRED'
            now += timedelta(seconds=1)
            gate.before_part_call(issuance, upload, 1, trace[1])
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.id)) is None


def test_replaced_reservation_is_not_authority_to_send_or_settle(dispatch):
    sessions, _, item, gate, _ = dispatch
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        upload = ('upload', 'a' * 32, 4)
        obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = upload
    issuance, trace = windows.PartIssuance(), {}
    with pytest.raises(RuntimeError, match='reservation lost before settlement'):
        with gate.admit((4,), part_numbers=(1,), request_ids=trace, upload_id='upload', issuance=issuance):
            with sessions.begin() as db:
                db.execute(windows.reservation.update().values(token='b' * 32))
            with pytest.raises(windows.WindowUnavailable, match='LEASE_LOST'):
                gate.before_part_call(issuance, upload, 1, trace[1])
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.token)) == 'b' * 32


@pytest.mark.parametrize('change', ['request', 'missing', 'extra', 'upload', 'size', 'intent',
                                    'after-checkpoint', 'after-veto'])
def test_part_batch_requires_exact_durable_requests(dispatch, change):
    sessions, _, item, gate, _ = dispatch
    upload = ('upload', 'a' * 32, 4)
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = upload
    issuance, trace = windows.PartIssuance(), {}
    requests = windows.part_requests
    with pytest.raises(windows.WindowUnavailable, match='EXPRESS_OUTCOME_UNCONFIRMED'):
        with gate.admit((4, 1), part_numbers=(2, 4), request_ids=trace, upload_id='upload', issuance=issuance):
            assert gate.issue_hold(upload) is None
            if change == 'after-checkpoint':
                for number in trace:
                    gate.before_part_call(issuance, upload, number, trace[number])
                    issuance.checkpointed(number, trace[number])
            with sessions.begin() as db:
                token = db.scalar(select(windows.reservation.c.token))
                sibling = requests.c.part_number == 4
                if change == 'missing':
                    db.execute(requests.delete().where(sibling))
                elif change == 'extra':
                    db.execute(requests.insert().values(token=token, part_number=3,
                        client_request_id='extra', upload_id='upload', size_bytes=4))
                elif change == 'intent':
                    db.execute(windows.commit_intent.insert().values(token=token, object_id=item.object_id,
                        upload_id='upload', upload_marker='a' * 32, endpoint='endpoint', namespace='namespace',
                        bucket='bucket', object_key='key', size_bytes=13, source_etag='source', checksum='sum'))
                else:
                    edits = {'upload': dict(upload_id='other'), 'size': dict(size_bytes=2)}
                    db.execute(requests.update().where(sibling).values(
                        **edits.get(change, dict(client_request_id='replacement'))))
                saved = db.execute(select(requests).order_by(requests.c.part_number)).all()
            if change == 'after-veto':
                raise windows.WindowUnavailable('DISPATCH_PAUSED')
            if change != 'after-checkpoint':
                # Even the unchanged part cannot start under a mixed grant.
                with pytest.raises(windows.WindowUnavailable):
                    gate.before_part_call(issuance, upload, 2, trace[2])
    assert not trace
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.token)) == token
        assert db.execute(select(requests).order_by(requests.c.part_number)).all() == saved
        assert db.scalar(select(windows.commit_intent.c.token)) == (token if change == 'intent' else None)


@pytest.mark.parametrize('race', ['replace', 'append', 'intent'])
def test_concurrent_trace_change_rolls_back_entire_settlement(dispatch, race):
    sessions, _, item, gate, _ = dispatch
    engine = sessions.kw['bind']
    if engine.dialect.name != 'postgresql':
        pytest.skip('Settlement and evidence changes require independent transactions')
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = ('upload', 'a' * 32, 4)
    requests = windows.part_requests

    def change_after_grant_delete(_conn, _cursor, sql, *_args):
        if sql.startswith('DELETE FROM express_multipart_part_requests'):
            with sessions.begin() as db:
                if race == 'replace':
                    db.execute(requests.update().where(requests.c.part_number == 2)
                        .values(client_request_id='replacement'))
                elif race == 'append':
                    token = db.scalar(select(requests.c.token))
                    db.execute(requests.insert().values(token=token, part_number=3, size_bytes=4,
                        client_request_id='extra', upload_id='upload'))
                else:
                    token = db.scalar(select(requests.c.token))
                    db.execute(windows.commit_intent.insert().values(token=token, object_id=item.object_id,
                        upload_id='upload', upload_marker='a' * 32, endpoint='endpoint', namespace='namespace',
                        bucket='bucket', object_key='key', size_bytes=8, source_etag='source', checksum='sum'))

    event.listen(engine, 'before_cursor_execute', change_after_grant_delete)
    try:
        with pytest.raises(windows.WindowUnavailable, match='EXPRESS_OUTCOME_UNCONFIRMED'):
            with gate.admit((4, 4), part_numbers=(1, 2), request_ids={}, upload_id='upload'):
                pass
    finally:
        event.remove(engine, 'before_cursor_execute', change_after_grant_delete)
    with sessions() as db:
        token = db.scalar(select(windows.reservation.c.token))
        assert token
        rows = dict(db.execute(select(requests.c.part_number, requests.c.client_request_id)
            .where(requests.c.token == token)).all())
        assert rows[1].startswith('raijin-')
        if race == 'replace':
            assert rows[2] == 'replacement'
        elif race == 'append':
            assert rows[2].startswith('raijin-') and rows[3] == 'extra'
        else:
            assert rows[2].startswith('raijin-') and db.scalar(select(windows.commit_intent.c.token)) == token


def test_already_budgeted_lease_is_not_recharged_or_replaced(dispatch):
    sessions, _, _, gate, point = dispatch
    start = point['computed_at']
    gate.clock = lambda: start
    peer, batch = lease_ordinary_file(sessions, start, 50_000_000_000)
    accounted = {str(peer): batch}
    point['payload']['occupancy'].update(leased_objects=1, batches=accounted)
    with gate.admit(()):
        assert gate.issue_hold((None, None, None)) is None
        with sessions.begin() as db:
            db.get(main.TransferQueueItem, peer).lease_expires_at = start
        assert gate.issue_hold((None, None, None)) == 'OCCUPANCY_UNCERTAIN'
        with sessions.begin() as db:
            current = db.get(main.TransferQueueItem, peer)
            current.lease_expires_at = start + timedelta(minutes=1)
            replacement = main.TransferDispatchBatch(source_id=current.source_id, wave_id=current.wave_id)
            db.add(replacement)
            db.flush()
            current.dispatch_batch_id = replacement.id
            accounted[str(peer)] = replacement.id
        assert gate.issue_hold((None, None, None)) == 'OCCUPANCY_UNCERTAIN'


def prepare_buffer_change(sessions, now):
    """Only the operating reserve changes after the usual admission checks."""
    with sessions() as db:
        _, _, obj, peer = queued(db, 'buffer-peer', restored=True)
        peer.predicted_transfer_seconds = 10
        obj.restore_expires_at = peer.restore_expires_at = now + timedelta(hours=10)
        db.commit()
        assert not priority.risk_pending(db, main.runtime_settings(db), now)


def raise_buffer(db):
    settings = db.get(main.RuntimeSettings, 1)
    assert settings.continuous_transfer_min_buffer_seconds == 3 * 3600
    settings.continuous_transfer_min_buffer_seconds = 5 * 3600


def add_restore_pressure(sessions, now, kind):
    with sessions() as db:
        _, wave, obj, queued_item = queued(db, 'another-project', restored=True)
        queued_id = queued_item.id
        if kind == 'pending-capture':
            db.add(main.Task(wave_id=wave.id, kind='SUBMIT_BATCH_RESTORE', state='RUNNING'))
        elif kind == 'prequeue-slack':
            db.delete(queued_item)
            obj.planned_transfer_seconds = 3600
            obj.restore_expires_at = now + timedelta(hours=10)
        elif kind == 'unqueued-risk':
            db.delete(queued_item)
            obj.restore_expires_at = now + timedelta(minutes=10)
        elif kind == 'undated-restore':
            queued_item.predicted_transfer_seconds = 120
        elif kind == 'unqueued-undated':
            db.delete(queued_item)
        elif kind in ('stale-deadline', 'urgent-lease'):
            obj.restore_expires_at = now + timedelta(minutes=10)
            queued_item.restore_expires_at = now + timedelta(days=2)
            queued_item.predicted_transfer_seconds = 120
            if kind == 'urgent-lease':
                obj.state = 'TRANSFERRING'
                queued_item.state, queued_item.lease_token = 'LEASED', 'other-worker'
                queued_item.lease_expires_at = now + timedelta(minutes=5)
        else:
            queued_item.state = 'RETRY_WAIT'
            queued_item.retry_at = now + timedelta(minutes=10)
            queued_item.restore_expires_at = now + timedelta(hours=12)
            queued_item.predicted_transfer_seconds = 4 * 3600
        db.commit()
        return queued_id


@pytest.mark.parametrize('hold', ['STALE_BUDGET', 'source', 'project', 'global', 'pause', 'lease', 'maintenance',
                                  'wave-reapproval',
                                  'paused_source', 'urgent-lease', 'buffer-change', 'undated-restore', 'unqueued-undated',
                                  'retry-risk', 'unqueued-risk', 'prequeue-slack', 'stale-deadline', 'pending-capture', 'large-lease',
                                  'destination-route', 'object-version', 'regional-profile', 'upload-id',
                                  'upload-marker', 'part-size', 'bandwidth', 'aws-auth',
                                  'new-sample', 'revised-sample', 'guard', 'shortened-lease',
                                  'object-state', 'queue-size', 'queue-expiry', 'queue-batch', 'part-trace',
                                  'delivery', 'queue-timestamp'])
def test_final_source_read_cannot_start_upload_after_hold(dispatch, monkeypatch, hold):
    sessions, source, item, gate, point = dispatch
    if sessions.kw['bind'].dialect.name != 'postgresql':
        pytest.skip('The part executor uses independent database sessions')
    now = point['computed_at']
    monkeypatch.setattr(worker, 'utcnow', lambda: now)
    gate.clock = lambda: now
    payload = b'12345'
    if hold == 'buffer-change':
        prepare_buffer_change(sessions, now)
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        obj.size_bytes = db.get(main.TransferQueueItem, item.id).size_bytes = len(payload)
        modified = obj.last_modified
        if hold in ('new-sample', 'revised-sample'):
            db.add_all(main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
                aggregate_mbps=900, active_workers=2) for age in (0, 20, 40))
            db.flush()
            point['payload']['sample_basis'] = restore_slack.sample_basis(
                restore_slack.recent_samples(db.connection()))
    s3, dest = Mock(), Mock()
    s3.head_object.return_value = dict(ETag='"source"', ContentLength=len(payload), LastModified=modified)
    dest.create_multipart_upload.return_value.data.upload_id = 'parked-upload'

    def read(**kwargs):
        nonlocal now
        if hold == 'STALE_BUDGET':
            now = point['payload']['valid_until']
        elif hold == 'guard':
            now = point['payload']['valid_until'] - timedelta(seconds=gate.guard + 1)
        elif hold == 'large-lease':
            lease_ordinary_file(sessions, now, 50_000_000_000)
        elif hold in ('retry-risk', 'unqueued-risk', 'stale-deadline', 'urgent-lease', 'pending-capture',
                      'undated-restore', 'unqueued-undated', 'prequeue-slack'):
            add_restore_pressure(sessions, now, hold)
        elif hold == 'shortened-lease':
            with sessions.begin() as db:
                db.get(main.TransferQueueItem, item.id).lease_expires_at = now + timedelta(seconds=2)
        else:
            with sessions.begin() as db:
                if hold == 'part-trace':
                    db.execute(windows.part_requests.update().values(client_request_id='replacement'))
                elif hold == 'buffer-change':
                    raise_buffer(db)
                elif hold == 'paused_source':
                    db.get(main.Source, source.id).status = 'PAUSED'
                elif hold == 'wave-reapproval':
                    db.get(main.Wave, item.wave_id).restore_reapproval_required = True
                elif hold == 'maintenance':
                    db.execute(maintenance.control.update().values(active=True))
                elif hold == 'source':
                    db.get(main.Source, source.id).continuous_transfer_drain_requested = True
                elif hold == 'project':
                    db.get(main.MigrationProject, source.migration_project_id).continuous_transfer_drain_requested = True
                elif hold == 'global':
                    db.get(main.RuntimeSettings, 1).continuous_transfer_drain_requested = True
                elif hold == 'pause':
                    db.get(main.Wave, item.wave_id).status = 'PAUSED'
                elif hold == 'destination-route':
                    db.get(main.Source, source.id).destination_prefix = 'different/'
                elif hold == 'object-version':
                    db.get(main.ObjectRecord, item.object_id).version_id = 'different'
                elif hold == 'object-state':
                    db.get(main.ObjectRecord, item.object_id).state = 'TRANSFERRED'
                elif hold == 'delivery':
                    db.get(main.ObjectRecord, item.object_id).delivery_integrity_status = 'OCI_ACCEPTED'
                elif hold == 'queue-timestamp':
                    db.get(main.TransferQueueItem, item.id).transferred_at = now
                elif hold == 'queue-size':
                    db.get(main.TransferQueueItem, item.id).size_bytes += 1
                elif hold == 'queue-expiry':
                    db.get(main.TransferQueueItem, item.id).restore_expires_at = now + timedelta(hours=5)
                elif hold == 'queue-batch':
                    db.get(main.TransferQueueItem, item.id).dispatch_batch_id = None
                elif hold == 'regional-profile':
                    db.get(main.AwsConnectionRegion, source.aws_connection_region_id).active = False
                elif hold == 'upload-id':
                    db.get(main.ObjectRecord, item.object_id).multipart_upload_id = 'replacement-upload'
                elif hold == 'upload-marker':
                    db.get(main.ObjectRecord, item.object_id).multipart_upload_marker = 'b' * 32
                elif hold == 'part-size':
                    db.get(main.ObjectRecord, item.object_id).multipart_part_size = 8
                elif hold == 'bandwidth':
                    db.get(main.RuntimeSettings, 1).max_throughput_mbps = 100
                elif hold == 'aws-auth':
                    auth_error = ClientError({'Error': {'Code': 'InvalidClientTokenId'}}, 'AssumeRole')
                    assert main.aws_auth_blocker.record_failure(db, db.get(main.Source, source.id), auth_error)
                elif hold == 'new-sample':
                    db.add(main.RuntimeLaneMeasurement(observed_at=now+timedelta(seconds=1),
                        aggregate_mbps=10, active_workers=2))
                elif hold == 'revised-sample':
                    old_id = point['payload']['sample_basis'][-1][0]
                    db.get(main.RuntimeLaneMeasurement, old_id).aggregate_mbps = 10
                else:
                    db.get(main.TransferQueueItem, item.id).lease_token = 'replacement'
        lo, hi = map(int, kwargs['Range'].removeprefix('bytes=').split('-'))
        return dict(s3.head_object.return_value, ContentRange=f'bytes {lo}-{hi}/{len(payload)}',
                    ContentLength=hi - lo + 1, Body=io.BytesIO(payload[lo:hi+1]))

    s3.get_object.side_effect = read
    monkeypatch.setattr(worker, 'DIRECT_SHA_LIMIT', 4)
    monkeypatch.setattr(worker, 'object_storage_client', lambda *a, **kw: dest)
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)
    reason = {'pause': 'DISPATCH_PAUSED', 'lease': 'LEASE_LOST', 'STALE_BUDGET': 'STALE_BUDGET',
              'wave-reapproval': 'DISPATCH_PAUSED',
              'paused_source': 'DISPATCH_PAUSED',
              'maintenance': 'MAINTENANCE_ACTIVE',
              'retry-risk': 'RESTORE_RISK', 'unqueued-risk': 'RESTORE_RISK', 'stale-deadline': 'RESTORE_RISK',
              'pending-capture': 'RESTORE_CAPTURE_PENDING', 'urgent-lease': 'RESTORE_RISK',
              'undated-restore': 'RESTORE_RISK', 'unqueued-undated': 'RESTORE_RISK', 'prequeue-slack': 'RESTORE_RISK',
              'buffer-change': 'RESTORE_RISK',
              'large-lease': 'INSUFFICIENT_SLACK',
              'guard': 'STALE_BUDGET', 'shortened-lease': 'LEASE_LOST',
              'destination-route': 'SCOPE_CHANGED', 'object-version': 'SCOPE_CHANGED',
              'object-state': 'SCOPE_CHANGED', 'queue-size': 'SCOPE_CHANGED',
              'delivery': 'SCOPE_CHANGED', 'queue-timestamp': 'SCOPE_CHANGED',
              'part-trace': 'EXPRESS_OUTCOME_UNCONFIRMED',
              'queue-expiry': 'SCOPE_CHANGED', 'queue-batch': 'SCOPE_CHANGED',
              'regional-profile': 'ROUTE_UNAVAILABLE', 'upload-id': 'EXPRESS_UPLOAD_CHANGED',
              'upload-marker': 'EXPRESS_UPLOAD_CHANGED', 'part-size': 'EXPRESS_UPLOAD_CHANGED',
              'bandwidth': 'BANDWIDTH_LIMIT_CHANGED', 'aws-auth': 'ROUTE_UNAVAILABLE',
              'new-sample': 'NEW_INPUT', 'revised-sample': 'NEW_INPUT'}.get(hold, 'DRAINING')
    with pytest.raises(worker.ExpressMultipartWindowClosed, match=reason):
        worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket,
                               item.object_id, 0, False, configured_multipart_part_size=4, express_window=gate)
    dest.upload_part.assert_not_called()
    dest.commit_multipart_upload.assert_not_called()
    with sessions() as db:
        if hold == 'part-trace':
            assert db.scalar(select(windows.reservation.c.id)) == 1
            assert db.scalar(select(windows.part_requests.c.client_request_id)) == 'replacement'
            return
        assert db.scalar(select(windows.reservation.c.id)) is None
        assert db.scalar(select(windows.part_requests.c.token)) is None
        assert db.get(main.ObjectRecord, item.object_id).multipart_upload_id == (
            'replacement-upload' if hold == 'upload-id' else 'parked-upload')


@pytest.mark.parametrize('change, reason', [('drain', 'DRAINING'), ('route', 'SCOPE_CHANGED'),
                                            ('progress', 'EXPRESS_CREATE_UNCONFIRMED')])
def test_source_metadata_read_cannot_race_express_upload_creation(dispatch, monkeypatch, change, reason):
    sessions, source, item, gate, _ = dispatch
    s3, dest = Mock(), Mock()

    def head(**_):
        with sessions.begin() as db:
            current = db.get(main.Source, source.id)
            if change == 'drain':
                current.continuous_transfer_drain_requested = True
            elif change == 'progress':
                db.get(main.ObjectRecord, item.object_id).transfer_progress_bytes = 4096
            else:
                current.destination_prefix = 'changed'
        return dict(ETag='"source"', ContentLength=item.size_bytes)

    s3.head_object.side_effect = head
    monkeypatch.setattr(worker, 'DIRECT_SHA_LIMIT', 4)
    monkeypatch.setattr(worker, 'object_storage_client', lambda *a, **kw: dest)
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)
    with pytest.raises(worker.ExpressMultipartWindowClosed, match=reason):
        worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket,
                               item.object_id, 0, False, express_window=gate)
    s3.head_object.assert_called_once()
    assert not dest.mock_calls
    with sessions() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        assert obj.multipart_upload_id is None and obj.multipart_upload_marker is None
        if change == 'progress':
            assert obj.transfer_progress_bytes == 4096
        assert db.scalar(select(windows.reservation.c.id)) is None


@pytest.mark.parametrize('change,reason', [
    ('maintenance', 'MAINTENANCE_ACTIVE'), ('drain', 'DRAINING'), ('lease', 'LEASE_LOST'),
    ('wave-reapproval', 'DISPATCH_PAUSED'),
    ('paused_source', 'DISPATCH_PAUSED'),
    ('expiry', 'STALE_BUDGET'), ('restore', 'RESTORE_CAPTURE_PENDING'), ('buffer-change', 'RESTORE_RISK'),
    ('undated-restore', 'RESTORE_RISK'), ('unqueued-undated', 'RESTORE_RISK'), ('prequeue-slack', 'RESTORE_RISK'),
    ('guard', 'INSUFFICIENT_SLACK'), ('publication', 'NEW_INPUT'),
    ('marker', 'EXPRESS_CREATE_UNCONFIRMED'), ('part', 'EXPRESS_CREATE_UNCONFIRMED'),
    ('progress', 'EXPRESS_CREATE_UNCONFIRMED'),
    ('prior-receipt', 'SCOPE_CHANGED'),
])
def test_create_rechecks_after_marker_commit(dispatch, monkeypatch, change, reason):
    sessions, source, item, _, point = dispatch
    now = point['computed_at']
    if change == 'buffer-change':
        prepare_buffer_change(sessions, now)
    monkeypatch.setattr(worker, 'utcnow', lambda: now)
    with sessions() as db:
        gate = worker.express_dispatch_options(db, item, source)['express_window']
    s3, dest = Mock(), Mock()
    s3.head_object.return_value = dict(ETag='"source"', ContentLength=item.size_bytes)
    dest.create_multipart_upload.side_effect = TimeoutError('unexpected provider call')
    monkeypatch.setattr(worker, 'object_storage_client', lambda *_: dest)
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)
    details = worker.oci.object_storage.models.CreateMultipartUploadDetails
    seen = []

    def after_marker(**kwargs):
        nonlocal now
        if change in ('undated-restore', 'unqueued-undated', 'prequeue-slack'):
            add_restore_pressure(sessions, now, change)
        with sessions.begin() as db:
            obj = db.get(main.ObjectRecord, item.object_id)
            assert obj.multipart_upload_marker and not obj.multipart_upload_id
            seen.append(obj.multipart_upload_marker)
            if change == 'progress':
                obj.transfer_progress_bytes = 4096
            elif change == 'prior-receipt':
                obj.delivery_integrity_status = 'OCI_ACCEPTED'
            elif change == 'maintenance':
                db.execute(maintenance.control.update().values(active=True))
            elif change == 'buffer-change':
                raise_buffer(db)
            elif change == 'paused_source':
                db.get(main.Source, source.id).status = 'PAUSED'
            elif change == 'wave-reapproval':
                db.get(main.Wave, item.wave_id).restore_reapproval_required = True
            elif change == 'drain':
                db.get(main.Source, source.id).continuous_transfer_drain_requested = True
            elif change == 'lease':
                db.get(main.TransferQueueItem, item.id).lease_token = 'replacement'
            elif change == 'expiry':
                now = point['payload']['valid_until']
            elif change == 'guard':
                now = point['payload']['valid_until'] - timedelta(seconds=gate.guard + 1)
            elif change == 'publication':
                db.execute(models.control.update().values(state='SUSPENDED'))
            elif change == 'restore':
                db.add(main.Task(wave_id=item.wave_id, kind='SUBMIT_BATCH_RESTORE', state='RUNNING'))
            elif change == 'marker':
                obj.multipart_upload_marker = 'b' * 32
            elif change == 'part':
                db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1, size_bytes=4,
                    etag='preserved', checksum_sha256='preserved'))
        return details(**kwargs)

    monkeypatch.setattr(worker.oci.object_storage.models, 'CreateMultipartUploadDetails', after_marker)
    with pytest.raises(worker.ExpressMultipartWindowClosed) as held:
        worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket,
                               item.object_id, 0, False, express_window=gate)
    assert len(seen) == 1
    dest.create_multipart_upload.assert_not_called()
    assert str(held.value) == reason
    s3.get_object.assert_not_called()
    dest.upload_part.assert_not_called()
    dest.commit_multipart_upload.assert_not_called()
    with sessions() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        assert obj.multipart_upload_id is None
        assert obj.multipart_upload_marker == {'marker': 'b'*32, 'part': seen[0], 'progress': seen[0]}.get(change)
        if change == 'progress':
            assert obj.transfer_progress_bytes == 4096
        if change == 'part':
            assert db.get(main.MultipartCheckpointPart, (item.object_id, 1)).etag == 'preserved'
        if change == 'lease':
            assert db.get(main.TransferQueueItem, item.id).lease_token == 'replacement'
        assert db.scalar(select(windows.reservation.c.id)) is None


def test_lost_express_create_receipt_prevents_duplicate_upload(dispatch, monkeypatch):
    sessions, source, item, gate, _ = dispatch
    s3, dest = Mock(), Mock()
    s3.head_object.return_value = dict(ETag='"source"', ContentLength=item.size_bytes)
    seen = []

    def lost_response(_ns, _bucket, details, **options):
        with sessions() as db:
            obj = db.get(main.ObjectRecord, item.object_id)
            marker = obj.multipart_upload_marker
            assert marker and obj.multipart_upload_id is None
            assert details.metadata['opc-meta-raijin-express-upload'] == marker
            assert options['opc_client_request_id'] == f'raijin-create-{marker}'
            seen.append(marker)
        raise TimeoutError('Response lost')

    dest.create_multipart_upload.side_effect = lost_response
    monkeypatch.setattr(worker, 'DIRECT_SHA_LIMIT', 4)
    monkeypatch.setattr(worker, 'object_storage_client', lambda *_: dest)
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)

    for express in (gate, gate, None):
        with pytest.raises(worker.ExpressMultipartWindowClosed, match='EXPRESS_CREATE_UNCONFIRMED'):
            worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket,
                                   item.object_id, 0, False, express_window=express)
    dest.create_multipart_upload.assert_called_once()
    s3.head_object.assert_called_once()
    dest.upload_part.assert_not_called()
    dest.commit_multipart_upload.assert_not_called()
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        assert obj.multipart_upload_marker == seen[0] and obj.multipart_upload_id is None
        current = db.get(main.TransferQueueItem, item.id)
        worker.release_express_window_at_checkpoint(current, obj)
        from app.transfer_retry_report import reason_for
        assert current.state == 'MULTIPART_RESUME'
        assert reason_for(current.state, current.priority_details_json, current.decision_reason) == (
            'EXPRESS_CREATE_UNCONFIRMED')
        db.flush()
        assert priority.candidate(db, {source.id}, main.utcnow(), claim=True) is None


def test_expired_lease_publishes_unconfirmed_create_hold_without_reclaim(dispatch, monkeypatch):
    from app import express_decisions

    sessions, source, item, _, point = dispatch
    now = point['computed_at'] + timedelta(minutes=5)
    monkeypatch.setattr(worker, 'utcnow', lambda: now)
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        obj.state, obj.multipart_upload_marker = 'TRANSFERRING', 'e' * 32
        current = db.get(main.TransferQueueItem, item.id)
        current.lease_expires_at = now - timedelta(seconds=1)
        current.attempts = 1
    with sessions.begin() as db:
        assert worker.recover_expired_continuous_item_leases(db, db.get(main.Source, source.id)) >= 1
        current = db.get(main.TransferQueueItem, item.id)
        obj = db.get(main.ObjectRecord, item.object_id)
        assert current.lease_token is None and current.attempts == 1
        assert current.decision_reason == 'EXPRESS_CREATE_UNCONFIRMED'
        assert json.loads(current.priority_details_json)['resume_reason'] == 'EXPRESS_CREATE_UNCONFIRMED'
        assert obj.multipart_upload_marker == 'e' * 32 and obj.multipart_upload_id is None
        assert priority.candidate(db, {source.id}, now, claim=True) is None
        decision = express_decisions.latest(db.connection(), [item.wave_id], holds_only=True)[item.wave_id]
        assert decision['reason'] == current.decision_reason and decision['item_id'] == item.id


@pytest.mark.parametrize('changed', ['marker', 'upload', 'version', 'parts', 'progress'])
def test_late_express_create_receipt_does_not_replace_checkpoint(dispatch, monkeypatch, changed):
    sessions, source, item, gate, _ = dispatch
    s3, dest = Mock(), Mock()
    s3.head_object.return_value = dict(ETag='"source"', ContentLength=item.size_bytes)

    def late_response(*_, **__):
        with sessions.begin() as db:
            current = db.get(main.ObjectRecord, item.object_id)
            if changed == 'marker':
                current.multipart_upload_marker = 'b' * 32
            elif changed == 'upload':
                current.multipart_upload_id = 'different-upload'
            elif changed == 'version':
                current.version_id = 'different-version'
            elif changed == 'progress':
                current.transfer_progress_bytes = 4096
            elif changed == 'parts':
                db.add(main.MultipartCheckpointPart(object_id=current.id, part_number=1, size_bytes=4,
                    etag='preserved', checksum_sha256='preserved'))
        return SimpleNamespace(data=SimpleNamespace(upload_id='late-upload'))

    dest.create_multipart_upload.side_effect = late_response
    monkeypatch.setattr(worker, 'DIRECT_SHA_LIMIT', 4)
    monkeypatch.setattr(worker, 'object_storage_client', lambda *_: dest)
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)
    with pytest.raises(worker.ExpressMultipartWindowClosed, match='EXPRESS_CREATE_UNCONFIRMED'):
        worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket,
                               item.object_id, 0, False, express_window=gate)
    dest.upload_part.assert_not_called()
    dest.commit_multipart_upload.assert_not_called()
    with sessions() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        assert obj.multipart_upload_id == ('different-upload' if changed == 'upload' else None)
        part = db.scalar(select(main.MultipartCheckpointPart).where(
            main.MultipartCheckpointPart.object_id == obj.id))
        if changed == 'parts':
            assert part.etag == 'preserved'
        else:
            assert part is None
        if changed == 'progress':
            assert obj.transfer_progress_bytes == 4096 and obj.multipart_upload_marker


def multipart_clients(sessions, item, monkeypatch):
    payload = b'12345'
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        obj.size_bytes = db.get(main.TransferQueueItem, item.id).size_bytes = len(payload)
        modified = obj.last_modified
    s3, dest = Mock(), Mock()
    s3.head_object.return_value = dict(ETag='"source"', ContentLength=len(payload), LastModified=modified)
    dest.base_client.endpoint = 'https://oci.test'
    dest.create_multipart_upload.return_value.data.upload_id = 'parked-upload'
    dest.upload_part.return_value = SimpleNamespace(headers={'etag': 'accepted'})

    def read(**kwargs):
        lo, hi = map(int, kwargs['Range'].removeprefix('bytes=').split('-'))
        return dict(s3.head_object.return_value, ContentRange=f'bytes {lo}-{hi}/{len(payload)}',
                    ContentLength=hi - lo + 1, Body=io.BytesIO(payload[lo:hi+1]))

    s3.get_object.side_effect = read
    monkeypatch.setattr(worker, 'DIRECT_SHA_LIMIT', 4)
    # Keep the multipart module's minimum consistent with this five-byte fixture.
    monkeypatch.setattr(worker.raiju_multipart, 'DIRECT_SHA_LIMIT', 4)
    monkeypatch.setattr(worker, 'object_storage_client', lambda *a, **kw: dest)
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)
    return s3, dest


@pytest.mark.parametrize('case', ['valid', 'invalid', 'noncanonical', 'assembly-error', 'veto', 'extra'])
def test_resume_checks_receipts_before_reserving_commit(dispatch, monkeypatch, case):
    sessions, source, item, gate, point = dispatch
    if sessions.kw['bind'].dialect.name != 'postgresql':
        pytest.skip('The part executor uses independent database sessions')
    monkeypatch.setattr(worker, 'utcnow', lambda: point['computed_at'])
    gate.clock = worker.utcnow
    s3, dest = multipart_clients(sessions, item, monkeypatch)
    dest.list_multipart_upload_parts.return_value = SimpleNamespace(headers={}, data=[
        dict(part_number=1, size=4, etag='accepted'), dict(part_number=2, size=1, etag='accepted')])
    bad = {'invalid': '!' * 44, 'noncanonical': 'B' * 43 + '=', 'veto': '!' * 44}
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        obj.multipart_upload_id, obj.multipart_upload_marker = 'parked-upload', 'a' * 32
        obj.multipart_part_size, obj.transfer_progress_bytes = 4, 5
        for number, payload in enumerate((b'1234', b'5'), 1):
            checksum = worker.sha256_b64(payload)
            db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=number,
                size_bytes=len(payload), etag='accepted',
                checksum_sha256=bad.get(case, checksum) if number == 2 else checksum))
        if case == 'extra':
            db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=3, size_bytes=1,
                etag='unexpected', checksum_sha256=worker.sha256_b64(b'6')))

    def resume():
        worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket,
                               item.object_id, 0, False, configured_multipart_part_size=4, express_window=gate)

    if case == 'veto':
        denied = Mock(side_effect=windows.WindowUnavailable('INSUFFICIENT_SLACK'))
        monkeypatch.setattr(gate, 'admit', denied)
        with pytest.raises(worker.ExpressMultipartWindowClosed, match='INSUFFICIENT_SLACK'):
            resume()
        assert denied.call_args.args[0] == (1,)
        dest.commit_multipart_upload.assert_not_called()
    elif case == 'extra':
        with pytest.raises(RuntimeError, match='receipt count'):
            resume()
        dest.commit_multipart_upload.assert_not_called()
    elif case == 'assembly-error':
        monkeypatch.setattr(worker.oci.object_storage.models, 'CommitMultipartUploadDetails',
                            Mock(side_effect=ValueError('local assembly')))
        with pytest.raises(ValueError, match='local assembly'):
            resume()
        dest.commit_multipart_upload.assert_not_called()
    else:
        resume()
        dest.commit_multipart_upload.assert_called_once()
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.id)) is None
    dest.create_multipart_upload.assert_not_called()
    if case in bad and case != 'veto':
        dest.upload_part.assert_called_once()
        assert dest.upload_part.call_args.args[4] == 2
        s3.get_object.assert_called_once()
        assert s3.get_object.call_args.kwargs['Range'] == 'bytes=4-4'
    else:
        dest.upload_part.assert_not_called()
        s3.get_object.assert_not_called()


@pytest.mark.parametrize('change', ['destination_key', 'source_key', 'route', 'revision', 'queue_size', 'pause',
                                    'delivery', 'queue_timestamp'])
def test_commit_response_only_confirms_the_dispatched_file(dispatch, monkeypatch, change):
    sessions, source, item, gate, point = dispatch
    if sessions.kw['bind'].dialect.name != 'postgresql':
        pytest.skip('The part executor uses independent database sessions')
    monkeypatch.setattr(worker, 'utcnow', lambda: point['computed_at'])
    gate.clock = worker.utcnow
    s3, dest = multipart_clients(sessions, item, monkeypatch)

    def during_commit(*args, **kwargs):
        with sessions.begin() as db:
            db.execute(text("SET LOCAL lock_timeout = '1s'"))
            obj = db.get(main.ObjectRecord, item.object_id)
            if change == 'destination_key':
                obj.destination_object_key = 'different-destination'
            elif change == 'source_key':
                obj.object_key = 'different-source'
            elif change == 'route':
                db.get(main.Source, source.id).destination_bucket = 'new-bucket'
            elif change == 'revision':
                obj.is_current_revision = False
            elif change == 'queue_size':
                db.get(main.TransferQueueItem, item.id).size_bytes += 1
            elif change == 'delivery':
                obj.delivery_integrity_checksum = 'earlier-receipt'
            elif change == 'queue_timestamp':
                db.get(main.TransferQueueItem, item.id).transferred_at = main.utcnow()
            else:
                db.get(main.Source, source.id).status = 'PAUSED'

    dest.commit_multipart_upload.side_effect = during_commit

    def transfer():
        return worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket,
                                      item.object_id, 0, False, configured_multipart_part_size=4, express_window=gate)

    if change == 'pause':
        transfer()
    else:
        with pytest.raises(worker.ExpressMultipartWindowClosed, match='COMMIT_IDENTITY_CHANGED'):
            transfer()
    dest.commit_multipart_upload.assert_called_once()
    assert dest.upload_part.call_count == 2
    with sessions() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        token = db.scalar(select(windows.reservation.c.token))
        intent = db.execute(select(windows.commit_intent)).one_or_none()
        parts = sorted(db.scalars(select(main.MultipartCheckpointPart.part_number)))
        if change == 'pause':
            assert obj.state == 'TRANSFERRED' and obj.transferred_at
            assert not token and not intent and not parts and not obj.multipart_upload_id
        else:
            assert obj.state != 'TRANSFERRED' and not obj.transferred_at
            assert token and intent.token == token
            assert intent.upload_id == obj.multipart_upload_id == 'parked-upload'
            assert parts == [1, 2]
            if change == 'delivery':
                assert obj.delivery_integrity_checksum == 'earlier-receipt'


@pytest.mark.parametrize('stop_reason', ['STALE_BUDGET', 'DISPATCH_PAUSED', 'EXPRESS_UPLOAD_CHANGED',
                                       'wave-reapproval',
                                       'MAINTENANCE_ACTIVE', 'paused_source', 'buffer-change', 'undated-restore', 'unqueued-undated',
                                       'RESTORE_RISK', 'stale-deadline', 'urgent-lease', 'prequeue-slack', 'RESTORE_CAPTURE_PENDING', 'CONTROLLER_UNAVAILABLE',
                                       'BANDWIDTH_LIMIT_CHANGED', 'ROUTE_UNAVAILABLE', 'INSUFFICIENT_SLACK',
                                       'NEW_INPUT', 'guard', 'SCOPE_CHANGED', 'intent-replaced', 'prior-receipt',
                                       'intent-replaced-pause', 'intent-removed', 'mixed-evidence'])
def test_commit_intent_is_retired_only_if_unchanged_when_worker_stops_before_oci(dispatch, monkeypatch, stop_reason):
    sessions, source, item, gate, point = dispatch
    if sessions.kw['bind'].dialect.name != 'postgresql':
        pytest.skip('The part executor uses independent database sessions')
    now = point['computed_at']
    stop = False
    monkeypatch.setattr(worker, 'utcnow', lambda: now)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: stop)
    gate.clock = lambda: now
    s3, dest = multipart_clients(sessions, item, monkeypatch)
    prepare_commit = gate.prepare_commit
    if stop_reason == 'buffer-change':
        prepare_buffer_change(sessions, now)

    def after_intent(*args, **kwargs):
        nonlocal now, stop
        deadline = prepare_commit(*args, **kwargs)
        with sessions() as db:
            assert db.scalar(select(windows.commit_intent.c.token))
        if stop_reason.startswith('intent-replaced'):
            with sessions.begin() as db:
                db.execute(windows.commit_intent.update().values(upload_id='replacement'))
            stop = stop_reason == 'intent-replaced-pause'
        elif stop_reason == 'intent-removed':
            with sessions.begin() as db:
                db.execute(windows.commit_intent.delete())
        elif stop_reason == 'mixed-evidence':
            with sessions.begin() as db:
                token = db.scalar(select(windows.commit_intent.c.token))
                db.execute(windows.part_requests.insert().values(token=token, part_number=1,
                    client_request_id='unresolved', upload_id='parked-upload', size_bytes=4))
        elif stop_reason == 'DISPATCH_PAUSED':
            stop = True
        elif stop_reason == 'paused_source':
            with sessions.begin() as db:
                db.get(main.Source, source.id).status = 'PAUSED'
        elif stop_reason == 'wave-reapproval':
            with sessions.begin() as db:
                db.get(main.Wave, item.wave_id).restore_reapproval_required = True
        elif stop_reason == 'MAINTENANCE_ACTIVE':
            with sessions.begin() as db:
                db.execute(maintenance.control.update().values(active=True))
        elif stop_reason == 'buffer-change':
            with sessions.begin() as db:
                raise_buffer(db)
        elif stop_reason in ('stale-deadline', 'urgent-lease', 'undated-restore', 'unqueued-undated', 'prequeue-slack'):
            add_restore_pressure(sessions, now, stop_reason)
        elif stop_reason in ('RESTORE_RISK', 'RESTORE_CAPTURE_PENDING'):
            add_restore_pressure(sessions, now, 'retry-risk' if stop_reason == 'RESTORE_RISK' else 'pending-capture')
        elif stop_reason == 'INSUFFICIENT_SLACK':
            lease_ordinary_file(sessions, now, 50_000_000_000)
        elif stop_reason == 'NEW_INPUT':
            with sessions.begin() as db:
                db.execute(models.control.update().values(capture_enabled=False))
        elif stop_reason == 'CONTROLLER_UNAVAILABLE':
            def slow_read(session, *_):
                assert session.scalar(text('SHOW transaction_read_only')) == 'on'
                assert session.scalar(text('SHOW statement_timeout')) == '250ms'
                session.execute(text('SELECT pg_sleep(1)'))
                pytest.fail('Restore preflight exceeded its statement limit')
            monkeypatch.setattr(priority, 'risk_pending', slow_read)
        elif stop_reason == 'guard':
            now = point['payload']['valid_until'] - timedelta(seconds=gate.guard)
        elif stop_reason == 'SCOPE_CHANGED':
            with sessions.begin() as db:
                db.get(main.ObjectRecord, item.object_id).state = 'TRANSFERRED'
        elif stop_reason == 'prior-receipt':
            with sessions.begin() as db:
                db.get(main.TransferQueueItem, item.id).transferred_at = now
        elif stop_reason == 'EXPRESS_UPLOAD_CHANGED':
            with sessions.begin() as db:
                db.get(main.ObjectRecord, item.object_id).multipart_upload_marker = 'b' * 32
        elif stop_reason == 'BANDWIDTH_LIMIT_CHANGED':
            with sessions.begin() as db:
                db.get(main.RuntimeSettings, 1).max_throughput_mbps = 100
        elif stop_reason == 'ROUTE_UNAVAILABLE':
            with sessions.begin() as db:
                auth_error = ClientError({'Error': {'Code': 'InvalidClientTokenId'}}, 'GetCallerIdentity')
                assert main.aws_auth_blocker.record_failure(db, db.get(main.Source, source.id), auth_error)
        else:
            now = deadline
        return deadline

    monkeypatch.setattr(gate, 'prepare_commit', after_intent)
    expected = {'guard': 'STALE_BUDGET', 'paused_source': 'DISPATCH_PAUSED',
                'prior-receipt': 'SCOPE_CHANGED',
                'wave-reapproval': 'DISPATCH_PAUSED',
                'undated-restore': 'RESTORE_RISK', 'unqueued-undated': 'RESTORE_RISK', 'prequeue-slack': 'RESTORE_RISK',
                'buffer-change': 'RESTORE_RISK',
                'stale-deadline': 'RESTORE_RISK', 'urgent-lease': 'RESTORE_RISK'}.get(stop_reason, stop_reason)
    conflict = stop_reason.startswith('intent-') or stop_reason == 'mixed-evidence'
    if conflict:
        expected = 'COMMIT_IDENTITY_CHANGED'
    with pytest.raises(worker.ExpressMultipartWindowClosed, match=expected):
        worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket,
                               item.object_id, 0, False, configured_multipart_part_size=4, express_window=gate)
    assert dest.upload_part.call_count == 2
    dest.commit_multipart_upload.assert_not_called()
    with sessions() as db:
        token = db.scalar(select(windows.reservation.c.token))
        assert bool(token) == conflict
        intent = db.execute(select(windows.commit_intent)).one_or_none()
        if conflict and stop_reason != 'intent-removed':
            assert intent.token == token
            assert intent.upload_id == ('parked-upload' if stop_reason == 'mixed-evidence' else 'replacement')
        else:
            assert intent is None
        if stop_reason == 'mixed-evidence':
            request = db.execute(select(windows.part_requests)).one()
            assert request.token == token and request.client_request_id == 'unresolved'
        assert db.get(main.ObjectRecord, item.object_id).multipart_upload_id == 'parked-upload'
        assert sorted(db.scalars(select(main.MultipartCheckpointPart.part_number))) == [1, 2]


@pytest.mark.parametrize('outcome', ['veto', 'ambiguous', 'recorded', 'lease_changed',
                                     'InvalidObjectState', 'RestoreNotAvailable', 'source_mismatch',
                                     'stale_source_error', 'deadline_before_submit', 'ordinary_archive'])
def test_dispatcher_passes_committed_p0_lease_to_the_executor(dispatch, monkeypatch, outcome):
    ambiguous = outcome == 'ambiguous'
    source_failure = outcome in ('InvalidObjectState', 'RestoreNotAvailable', 'source_mismatch', 'stale_source_error')
    sessions, _, item, _, _ = dispatch
    submitted = []

    class Executor:
        def __init__(self, **_):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def submit(self, fn, *args, **kwargs):
            future = Future()
            try:
                future.set_result(fn(*args, **kwargs))
            except Exception as error:
                future.set_exception(error)
            return future

    def transfer(*args, express_window=None):
        assert args[4] == item.object_id
        if outcome == 'ordinary_archive':
            assert express_window is None
            submitted.append(item.id)
            raise ClientError({'Error': {'Code': 'InvalidObjectState'}}, 'GetObject')
        with sessions() as db:
            current = db.get(main.TransferQueueItem, item.id)
            assert current.state == 'LEASED' and current.lease_token == express_window.lease_token
        express_window.check_unresolved()
        submitted.append(express_window.item_id)
        if source_failure:
            with sessions.begin() as db:
                obj = db.get(main.ObjectRecord, item.object_id)
                obj.multipart_upload_id, obj.multipart_upload_marker = 'keep-upload', 'c' * 32
                db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1,
                    size_bytes=4, etag='keep-part', checksum_sha256='A' * 43 + '='))
                if outcome == 'stale_source_error':
                    db.get(main.TransferQueueItem, item.id).lease_token = 'replacement'
            monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
            if outcome == 'source_mismatch':
                raise worker.IncrementalSourceMismatch('private data')
            code = 'InvalidObjectState' if outcome == 'stale_source_error' else outcome
            raise ClientError({'Error': {'Code': code}, 'ResponseMetadata': {'HTTPStatusCode': 403}}, 'GetObject')
        if outcome in ('recorded', 'lease_changed'):
            with sessions.begin() as db:
                obj = db.get(main.ObjectRecord, item.object_id)
                obj.state, obj.transferred_at = 'TRANSFERRED', main.utcnow()
                obj.delivery_integrity_algorithm = 'SHA256_MULTIPART'
                obj.delivery_integrity_status = 'OCI_ACCEPTED'
                obj.delivery_integrity_verified_at = obj.transferred_at
                checksum = obj.delivery_integrity_checksum = 'B' * 43 + '='
                receipt = worker.Delivery(obj.id, obj.size_bytes, obj.transferred_at)
                if outcome == 'lease_changed':
                    db.get(main.TransferQueueItem, item.id).lease_token = 'replacement'
            raise worker.ExpressReceiptUnconfirmed(receipt, checksum)
        if ambiguous:
            with sessions.begin() as db:
                obj = db.get(main.ObjectRecord, item.object_id)
                obj.multipart_upload_id = 'held-upload'
                obj.multipart_upload_marker = 'c' * 32
                db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1,
                    size_bytes=obj.size_bytes, etag='part', checksum_sha256='A' * 43 + '='))
            with express_window.admit(()):
                with sessions() as db:
                    express_window.prepare_commit(db, obj=db.get(main.ObjectRecord, item.object_id),
                        endpoint='https://oci.test', namespace='ns', bucket=args[3],
                        key='approved/file', checksum='B' * 43 + '=')
                raise TimeoutError('commit outcome unknown')
        monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
        raise worker.ExpressMultipartWindowClosed('RESTORE_RISK')

    allocation = dict(target=1, effective_worker_cap=1, observed_lane_mbps=0, observed_per_raiju_mbps=0,
                      host_capacity_factor=1, host_capacity_reason='test', marginal_gain_mbps=0, reason='test')
    monkeypatch.setattr(worker, 'ThreadPoolExecutor', Executor)
    monkeypatch.setattr(worker, 'transfer_object', transfer)
    if outcome == 'deadline_before_submit':
        options = worker.express_dispatch_options

        def inject_deadline(db, current, source):
            result = options(db, current, source)
            current.restore_expires_at = main.utcnow() - timedelta(seconds=1)
            return result

        monkeypatch.setattr(worker, 'express_dispatch_options', inject_deadline)
    monkeypatch.setattr(worker, 'aws_clients', lambda *_: (None, None, None))
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *_: ('test', None))
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_, **__: dict(allocation))
    monkeypatch.setattr(worker, '_continuous_aggregate_rate_sample', lambda *_, **__: (0, False))
    monkeypatch.setattr(worker, '_continuous_operational_ceiling_mbps', lambda *_, **__: (100, 0))
    monkeypatch.setattr(worker, '_raiju_host_capacity', lambda *_: SimpleNamespace(effective_cap=1, factor=1, reason='test'))
    monkeypatch.setattr(worker.LaneConcurrencyController, 'desired_workers', lambda *_, **__: (1, None))

    with sessions() as db:
        task = db.scalar(select(main.Task).where(main.Task.wave_id == item.wave_id))
        task.worker_id = worker.WORKER_ID
        task.lease_expires_at = main.utcnow() + timedelta(minutes=5)
        current = db.get(main.TransferQueueItem, item.id)
        current.state, current.lease_token, current.lease_owner, current.lease_expires_at = 'READY', None, None, None
        current.attempts = 0
        db.get(main.ObjectRecord, item.object_id).state = 'RESTORED'
        if outcome == 'ordinary_archive':
            db.execute(priority.policies.delete())
            original = db.get(main.ObjectRecord, item.object_id)
            original.storage_class = 'DEEP_ARCHIVE'
            original.restore_requested_at = main.utcnow() - timedelta(days=1)
        settings = db.get(main.RuntimeSettings, 1)
        db.commit()
        worker.transfer_continuous(db, task, settings)
        db.refresh(current)
        if outcome == 'ordinary_archive':
            assert submitted == [item.id]
            assert current.state == 'REAPPROVAL_REQUIRED'
            assert db.get(main.Wave, item.wave_id).restore_reapproval_required
            return
        if outcome == 'deadline_before_submit':
            assert not submitted
            assert current.state == 'READY' and current.lease_token is None and current.attempts == 0
            assert not db.get(main.Wave, item.wave_id).restore_reapproval_required
            return
        if source_failure:
            from app import express_decisions
            assert submitted == [item.id]
            wave = db.get(main.Wave, item.wave_id)
            obj = db.get(main.ObjectRecord, item.object_id)
            assert not wave.restore_reapproval_required and wave.status != 'RESTORE_REAPPROVAL_REQUIRED'
            assert not db.scalar(select(main.RestoreAttempt.id))
            assert obj.multipart_upload_id == 'keep-upload'
            assert db.scalar(select(main.MultipartCheckpointPart.etag)) == 'keep-part'
            if outcome == 'stale_source_error':
                assert current.state == 'LEASED' and current.lease_token == 'replacement'
                assert obj.state not in ('FAILED', 'RESTORE_REQUESTED')
                return
            assert current.state == obj.state == 'FAILED'
            assert current.retry_at is None and current.lease_token is None
            assert not db.scalar(select(main.Event.id).where(main.Event.kind.in_(
                ['RESTORE_REAPPROVAL_REQUIRED', 'CONTINUOUS_TRANSFER_PERMISSION_REQUIRED'])))
            assert express_decisions.latest(db, [wave.id])[wave.id]['reason'] == 'STANDARD_SOURCE_MISMATCH'
            evidence = json.loads(current.priority_details_json)['last_transfer_error']
            assert 'private data' not in evidence['message']
            if outcome != 'source_mismatch':
                assert evidence['aws']['error_code'] == outcome
            return
        if outcome in ('recorded', 'lease_changed'):
            assert submitted == [item.id]
            if outcome == 'recorded':
                assert current.state == 'TRANSFERRED' and current.lease_token is None
                assert current.retry_at is None
                assert db.scalar(select(main.TransferLaneSegment.bytes_transferred).where(
                    main.TransferLaneSegment.queue_item_id == item.id)) == current.size_bytes
            else:
                assert current.state == 'LEASED' and current.lease_token == 'replacement'
            return
        assert current.state == ('MULTIPART_RESUME' if ambiguous else 'READY')
        assert current.attempts == 0 and current.lease_token is None
        held = db.scalar(select(windows.reservation.c.item_id))
        assert held == (item.id if ambiguous else None)
    assert submitted == [item.id]
    if not ambiguous:
        return

    from app import express_decisions

    def retained(db):
        obj = main.ObjectRecord.__table__.c
        queue = main.TransferQueueItem.__table__.c
        return (
            db.execute(select(windows.reservation)).all(),
            db.execute(select(windows.commit_intent)).all(),
            db.execute(select(main.MultipartCheckpointPart.__table__).where(
                main.MultipartCheckpointPart.object_id == item.object_id)).all(),
            db.execute(select(obj.multipart_upload_id, obj.multipart_upload_marker,
                obj.delivery_integrity_status).where(obj.id == item.object_id)).one(),
            db.execute(select(queue.state, queue.attempts, queue.lease_token).where(queue.id == item.id)).one(),
            db.execute(select(priority.policies).where(priority.policies.c.wave_id == item.wave_id)).one(),
            db.execute(select(express_decisions.history).where(express_decisions.history.c.wave_id == item.wave_id)
                .order_by(express_decisions.history.c.id)).all(),
        )

    with sessions() as db:
        _, normal_wave, normal_obj, normal_item = queued(db, 'ordinary-after-express-rollback')
        _, restore_wave, restore_obj, restore_item = queued(
            db, 'scheduled-restore-during-express-rollback', restored=True)
        db.delete(restore_item)
        restore_wave.status = 'RESTORING'
        restore_obj.state, restore_obj.restored_at = 'RESTORE_REQUESTED', None
        restore_task = main.Task(wave_id=restore_wave.id, kind='POLL_RESTORE', state='READY',
                                 available_at=main.utcnow() + timedelta(minutes=10))
        discovery = main.DiscoveryJob(source_id=item.source_id, mode='INCREMENTAL_PREFIX', state='READY',
            checkpoint_pages_completed=2, checkpoint_objects_observed=5)
        db.add_all([discovery, restore_task,
                    main.Task(wave_id=normal_wave.id, kind='TRANSFER_CONTINUOUS', state='READY')])
        db.commit()
        discovery_id, normal_wave_id, normal_obj_id, normal_item_id = (
            discovery.id, normal_wave.id, normal_obj.id, normal_item.id)
        before = retained(db)
        assert all(before)
        restore_id = restore_task.id
        restore_before = (restore_task.state, restore_task.available_at, restore_task.attempts)

    engine = sessions.kw['bind']
    target = 'a' * 40
    run = maintenance.enter(engine, actor='test', reason='Controlled Express reversal', revision=target)
    for component in maintenance.COMPONENTS:
        assert maintenance.admit(engine, component, worker=True) is None
    assert maintenance.status(engine, inspect_work=False)['state'] == 'QUIESCENT'
    with sessions() as db:
        assert worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'})) is None
        assert worker.claim_discovery_job(db, 300) is None

    # Simulate installing a P0-disabled artifact, not a production updater run.
    tables = inspect(engine).get_table_names()
    maintenance.mark(engine, 'UPDATING', execution_id=run['execution_id'])
    monkeypatch.setattr(priority, 'PILOT_ENABLED', False)
    monkeypatch.setenv('RAIJIN_BUILD_REVISION', target)
    maintenance.mark(engine, 'PAUSED_AFTER_UPDATE', execution_id=run['execution_id'],
        update_result=dict(maintenance_id=run['execution_id'], state='SUCCEEDED', current_revision=target))
    paused = maintenance.status(engine, inspect_work=False)
    for component in maintenance.COMPONENTS:
        assert maintenance.admit(engine, component, worker=True) is None
    acknowledged = maintenance.status(engine, inspect_work=False)
    assert {row['component'] for row in acknowledged['workers']
            if row['state'] == 'HELD' and row['revision'] == target
            and main.utc_timestamp(row['last_seen_at']) >= main.utc_timestamp(paused['updated_at'])
            } == set(maintenance.COMPONENTS)
    with sessions() as db:
        assert retained(db) == before
        assert inspect(engine).get_table_names() == tables
    assert not maintenance.resume(engine, execution_id=run['execution_id'])['active']

    ordinary_submitted = []
    with sessions() as db:
        def ordinary_transfer(*args, **kwargs):
            assert not kwargs and args[4] == normal_obj_id
            obj = db.get(main.ObjectRecord, normal_obj_id)
            obj.state, obj.transferred_at = 'TRANSFERRED', main.utcnow()
            ordinary_submitted.append(obj.id)

        monkeypatch.setattr(worker, 'transfer_object', ordinary_transfer)
        assert worker.claim_discovery_job(db, 300) is None
        ordinary_task = worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'}))
        assert ordinary_task.wave_id == normal_wave_id
        worker.transfer_continuous(db, ordinary_task, db.get(main.RuntimeSettings, 1))
        assert db.get(main.TransferQueueItem, normal_item_id).state == 'TRANSFERRED'
        assert retained(db) == before
        saved_job = db.get(main.DiscoveryJob, discovery_id)
        assert (saved_job.state, saved_job.checkpoint_pages_completed, saved_job.checkpoint_objects_observed) == ('READY', 2, 5)
        assert db.scalar(select(main.RestoreAttempt.id)) is None
        saved_restore = db.get(main.Task, restore_id)
        assert (saved_restore.state, saved_restore.available_at, saved_restore.attempts) == restore_before
    assert ordinary_submitted == [normal_obj_id]
