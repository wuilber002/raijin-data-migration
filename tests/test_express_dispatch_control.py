"""Operational dispatch must narrow, never expand, a separate batch approval."""
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from app import express_priority as priority, main, real_worker
import legacy_dispatch as control
import legacy_express_api
from app import express_window_reservation as windows, maintenance, restore_submission
from test_express_first_batch import inventory, session, first_batch, prepared
from test_express_dispatch_window import publish_test_budget
from test_express_priority import snapshot


@pytest.fixture(autouse=True)
def stable_discovery_resources(monkeypatch):
    from app import host_resources
    monkeypatch.setattr(real_worker.DISCOVERY_RESOURCE_PROBE, 'sample', lambda:
        host_resources.Snapshot(30 * host_resources.GIB, 12 * host_resources.GIB, 0, 0))


@pytest.fixture
def pilot(first_batch, prepared, monkeypatch):
    legacy_express_api.install(monkeypatch)
    db, scope, *_ = first_batch
    monkeypatch.setattr(priority, 'PREPARATION_SCOPE', None)
    monkeypatch.setattr(priority, 'PREPARATION_OPERATOR_APPROVED', False)
    monkeypatch.setattr(priority, 'PILOT_OPERATOR_APPROVED', True)
    monkeypatch.setattr(priority, 'APPROVED_BATCH', prepared)
    monkeypatch.setattr(priority, 'PILOT_ENABLED', True)
    monkeypatch.setattr(main, 'RAIJIN_BUILD_REVISION', 'a' * 40)
    monkeypatch.setattr(control.runtime_context, 'boot_identity', lambda: 'a'*36)
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('Unexpected AWS request'))
    windows.metadata.create_all(db.connection())
    user = main.ConsoleUser(username='admin', password_hash='unused', role='ADMIN')
    db.add(user)
    db.commit()
    principal = dict(role='ADMIN', id=user.id)
    request = SimpleNamespace(state=SimpleNamespace(console_principal=principal))
    status = control.status(db, scope.source_id)
    assert status['state'] == 'OFF' and not priority.dispatch_permitted(db)
    assert not priority.observer_build() and not priority.incremental_discovery_enabled()
    assert control.status(db, scope.source_id + 1) is None
    assert scope.key not in str(status) and prepared.expected_fingerprint not in str(status)

    def post(action, revision=0, **changes):
        fields = ['job_id', 'build']
        if action == 'authorize':
            fields.extend(['boot', 'generation'])
        payload = {name: status[name] for name in fields}
        if action == 'authorize':
            payload['gates_accepted'] = dict.fromkeys(control.GATES, True)
        payload.update(confirm=True, revision=revision)
        return legacy_express_api.manage_express_dispatch(scope.source_id, action, payload | changes, request, db)
    return db, prepared, principal, post


def previous_dispatch(db):
    """A different source was revoked after saving an upload creation marker."""
    from app.incremental_pipeline import batch_runs
    from test_restored_transfer_priority import queued

    source, wave, obj, item = queued(db, 'previous-private')
    run = main.DynamicPipelineRun(source_id=source.id)
    db.add(run)
    db.flush()
    wave.pipeline_run_id = run.id
    db.add(main.ImportPipelineItem(pipeline_run_id=run.id, object_id=obj.id, sequence=1, wave_id=wave.id))
    db.execute(batch_runs.insert().values(run_id=run.id, job_id=9001, priority=0))
    stamp = main.utcnow() - timedelta(hours=2)
    db.execute(control.dispatch_control.insert().values(id=1, revision=2, source_id=source.id,
        job_id=9001, build='b'*40, boot='old-boot', generation=0, candidate='c'*64,
        fingerprint='d'*64, issued_at=stamp, expires_at=stamp + timedelta(hours=1),
        revoked_at=stamp + timedelta(minutes=30)))
    obj.multipart_upload_marker = 'private-marker'
    item.state = 'MULTIPART_RESUME'
    db.commit()
    return obj, item


def test_new_batch_cannot_replace_unsettled_dispatch(pilot):
    from app.express_grant_observation import GrantConflict, bundle_snapshot, observe, require_inactive

    db, batch, _, post = pilot
    obj, item = previous_dispatch(db)
    point = observe(db.bind)
    assert point['previous_dispatch_held'] is True and point['multipart_reserved'] is False
    assert bundle_snapshot(db) == point and 'private' not in str(point)
    with pytest.raises(GrantConflict):
        require_inactive(point)
    with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_HELD'):
        post('authorize', 2)
    db.rollback()
    panel = control.status(db, batch.source_id)
    assert panel['state'] == 'PREVIOUS_DISPATCH_HELD' and 'private' not in str(panel)
    assert obj.multipart_upload_marker == 'private-marker'
    assert db.scalar(select(control.dispatch_control.c.job_id)) == 9001
    assert not db.scalar(select(windows.reservation.c.id))
    assert not db.scalar(select(main.ConsoleAuthAuditEvent.id))

    obj.multipart_upload_marker = None
    item.state = 'LEASED'
    item.lease_token = 'private-lease'
    item.lease_expires_at = main.utcnow() - timedelta(hours=1)
    db.commit()
    with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_HELD'):
        post('authorize', 2)
    db.rollback()
    assert control.status(db, batch.source_id)['state'] == 'PREVIOUS_DISPATCH_HELD'

    # A complete receipt can retain audit JSON without holding the lane.
    item.lease_token = item.lease_expires_at = None
    item.state = obj.state = 'TRANSFERRED'
    item.transferred_at = obj.transferred_at = main.utcnow()
    obj.delivery_integrity_algorithm, obj.delivery_integrity_status = 'SHA256_MULTIPART', 'OCI_ACCEPTED'
    obj.multipart_upload_marker = None
    obj.multipart_parts_json = '{"1":"retained-audit-history"}'
    db.commit()
    assert control.status(db, batch.source_id)['state'] == 'PREVIOUS_DISPATCH_HELD'
    obj.delivery_integrity_verified_at = obj.transferred_at
    obj.delivery_integrity_checksum = 'private-checksum'
    db.commit()
    assert control.status(db, batch.source_id)['state'] == 'PREVIOUS_DISPATCH_HELD'
    obj.delivery_integrity_checksum = real_worker.sha256_b64(b'complete')
    db.commit()
    clear = observe(db.bind)
    assert clear == dict(point, previous_dispatch_held=False)
    require_inactive(clear)
    assert control.status(db, batch.source_id)['state'] == 'REVOKED'
    assert post('authorize', 2)['state'] == 'AUTHORIZED'


def test_scenario_snapshot_distinguishes_unrevoked_from_effective_dispatch(pilot, monkeypatch):
    from app.express_scenario_capture import control_point

    db, batch, _, post = pilot
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Requires a read-only PostgreSQL control snapshot')
    assert control_point(db.bind)['active_dispatch_revision'] is None
    assert post('authorize')['state'] == 'AUTHORIZED'
    active = control_point(db.bind)
    assert active['active_dispatch_revision'] == 1
    assert active['grants']['dispatch'] == dict(state='UNREVOKED', revision=1)
    assert batch.expected_candidate not in str(active) and batch.expected_fingerprint not in str(active)
    later = main.utcnow() + timedelta(hours=2)
    monkeypatch.setattr(control, '_now', lambda: later)
    expired = control_point(db.bind)
    assert expired['grants'] == active['grants'] and expired['active_dispatch_revision'] is None


def test_dispatch_panel_reports_conflicts_without_exposing_another_scope(pilot, monkeypatch):
    from app.express_authorization import grants
    db, batch, _, post = pilot
    db.execute(grants.insert().values(id=1, source_id=batch.source_id+1, revision=1,
        proposal='private', build='b'*40, fingerprint='c'*64, expires_at=main.utcnow()-timedelta(hours=1)))
    db.commit()
    pending = control.status(db, batch.source_id)
    assert pending['state'] == 'PREPARATION_PENDING' and 'private' not in str(pending)
    with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_HELD'):
        post('authorize')
    db.rollback()
    db.execute(grants.update().values(proposal=None, revision=2))
    db.commit()
    assert post('authorize')['state'] == 'AUTHORIZED'
    with monkeypatch.context() as drift:
        drift.setattr(priority, 'APPROVED_BATCH', replace(batch, expected_candidate='e'*64))
        assert control.status(db, batch.source_id)['state'] == 'OTHER_BATCH'
        with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_CHANGED'):
            post('revoke', 1)
        db.rollback()
    assert post('revoke', 1)['state'] == 'REVOKED'


def test_missing_restore_index_blocks_grant_but_not_revocation(pilot):
    from app import express_restore_index as sparse
    db, batch, _, post = pilot
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL online index check')
    assert control.status(db, batch.source_id)['restore_index'] == 'READY'
    assert sparse.bundle_status(db) == 'READY'
    assert post('authorize')['state'] == 'AUTHORIZED'
    db.connection().exec_driver_sql(f'ALTER INDEX {sparse.NAME} RENAME TO parked_index')
    pending = control.status(db, batch.source_id)
    assert pending['state'] == 'AUTHORIZED' and pending['restore_index'] == 'MISSING'
    assert priority.unqueued_restore_risk(db, main.runtime_settings(db), main.utcnow())
    assert post('revoke', 1)['state'] == 'REVOKED'
    db.connection().exec_driver_sql(f'CREATE INDEX {sparse.NAME} ON objects (wave_id, id, source_id)')
    assert not db.scalar(select(sparse.READY))
    assert control.status(db, batch.source_id)['restore_index'] == 'INCOMPATIBLE'
    assert sparse.bundle_status(db) == 'INCOMPATIBLE'
    with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_HELD'):
        post('authorize', 2)
    db.rollback()
    assert control.status(db, batch.source_id)['state'] == 'REVOKED'


def test_admin_fence_and_stale_decisions(pilot, monkeypatch):
    db, batch, principal, post = pilot
    def controls():
        return (dict(express_dispatch=control.configuration_snapshot(db, batch.source_id))
                if principal['role'] == 'ADMIN' else {})
    assert controls()['express_dispatch']['state'] == 'OFF'
    with monkeypatch.context() as disabled:
        disabled.setattr(priority, 'PILOT_OPERATOR_APPROVED', False)
        assert controls()['express_dispatch'] is None
        with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_DISABLED'):
            post('authorize')
    assert not hasattr(main, 'manage_express_dispatch')
    for role in ['OPERATOR', 'VIEWER']:
        principal['role'] = role
        assert 'express_dispatch' not in controls()
        with pytest.raises(HTTPException) as err:
            post('authorize')
        assert err.value.status_code == 403
    principal['role'] = 'ADMIN'
    for changed in [dict(confirm=1), dict(revision=True), dict(build='b'*40),
                    dict(job_id=batch.job_id+1), dict(generation=99), dict(boot='other'),
                    dict(gates_accepted=True), dict(gates_accepted={}),
                    dict(gates_accepted=dict.fromkeys(control.GATES, True) | {'ui_async': False})]:
        with pytest.raises(HTTPException):
            post('authorize', **changed)
        db.rollback()
    with monkeypatch.context() as drift:
        drift.setattr(priority, 'APPROVED_BATCH', replace(batch, expected_fingerprint='f'*64))
        with pytest.raises(HTTPException):
            post('authorize')
        db.rollback()
    result = post('authorize')
    assert priority.dispatch_permitted(db)
    assert result['state'] == 'AUTHORIZED'
    assert controls()['express_dispatch'] == result
    for field, value in [('PILOT_OPERATOR_APPROVED', False), ('PILOT_ENABLED', False),
                         ('OPERATIONAL_PREPARATION', True), ('APPROVED_BATCH', None),
                         ('APPROVED_BATCH', replace(batch, expected_candidate='d'*64))]:
        with monkeypatch.context() as changed:
            changed.setattr(priority, field, value)
            assert not priority.dispatch_permitted(db)
    with monkeypatch.context() as changed:
        changed.setattr(control, '_now', lambda: result['expires_at'])
        assert not priority.dispatch_permitted(db)
    with monkeypatch.context() as changed:
        changed.setattr(control.runtime_context, 'boot_identity', lambda: 'b'*36)
        assert not priority.dispatch_permitted(db)
    db.execute(maintenance.control.update().values(generation=1))
    db.commit()
    assert not priority.dispatch_permitted(db)
    assert post('revoke', 1)['state'] == 'REVOKED'
    with pytest.raises(HTTPException):
        post('authorize')
    assert not priority.dispatch_permitted(db)
    assert db.scalars(select(main.ConsoleAuthAuditEvent.event_type)).all() == [
        'EXPRESS_DISPATCH_AUTHORIZED', 'EXPRESS_DISPATCH_REVOKED']


@pytest.fixture
def leased(pilot, monkeypatch):
    db, batch, principal, post = pilot
    settings = main.runtime_settings(db)
    def schedule():
        db.commit()
        real_worker.release_dynamic_restore_horizon(db, settings)
    schedule()
    assert not db.scalar(select(main.Task.id))
    assert post('authorize')['state'] == 'AUTHORIZED'
    assert priority.dispatch_permitted(db, lock=True)
    assert batch.matches(db)
    schedule()
    task = db.scalars(select(main.Task)).one()
    assert task.kind == 'PREPARE_STANDARD'
    post('revoke', 1)
    assert real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS) is None
    db.rollback()
    post('authorize', 2)
    task = real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS)
    restore_submission.submit(db, task, settings, real_worker)
    db.expire_all()
    item = db.scalars(select(main.TransferQueueItem)).one()
    assert item.state == 'READY' and not db.scalar(select(main.RestoreAttempt.id))
    source = db.get(main.Source, batch.source_id)
    obj = db.get(main.ObjectRecord, item.object_id)
    stamp = main.utcnow()
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=2, effective_worker_cap=2))
    obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = 'upload', 'marker', 16777216
    publish_test_budget(db, snapshot(stamp))
    db.commit()
    monkeypatch.setattr(real_worker, 'SessionLocal', sessionmaker(bind=db.bind))
    monkeypatch.setattr(real_worker, 'utcnow', lambda: stamp)
    monkeypatch.setattr(real_worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(priority, 'published', lambda *_, **__: snapshot(stamp))
    transfer = real_worker.claim_task(db, 300, frozenset({'TRANSFER_CONTINUOUS'}))
    assert transfer and real_worker.claim_continuous_transfer_batch(db, source, settings, transfer) == [item]
    db.commit()
    assert item.state == 'LEASED' and item.lease_token
    gate = real_worker.express_dispatch_options(db, item, source)['express_window']
    db.commit()
    return db, post, gate, stamp


@pytest.mark.parametrize('stage', ['part', 'commit'])
def test_unsettled_window_does_not_occupy_dispatch_slots_after_lease_recovery(leased, stage):
    from test_restored_transfer_priority import queued

    db, _, gate, stamp = leased
    item = db.scalars(select(main.TransferQueueItem)).one()
    source = db.get(main.Source, item.source_id)
    wave = db.get(main.Wave, item.wave_id)
    task = db.scalars(select(main.Task).where(main.Task.kind == 'TRANSFER_CONTINUOUS')).one()
    db.commit()
    requests = ()
    upload = ('upload', 'marker', 16777216)
    with pytest.raises(TimeoutError):
        if stage == 'part':
            issuance, ids = windows.PartIssuance(), {}
            with gate.admit((100,), part_numbers=(1,), request_ids=ids, upload_id='upload', issuance=issuance):
                gate.before_part_call(issuance, upload, 1, ids[1])
                requests = (windows.PartRequest(1, ids[1], 'upload', 100),)
                raise TimeoutError
        else:
            with gate.admit(()):
                obj = db.get(main.ObjectRecord, item.object_id)
                until = gate.prepare_commit(db, obj=obj, endpoint='https://oci.test', namespace='ns',
                                            bucket=source.destination_bucket, key=obj.object_key,
                                            checksum='B' * 43 + '=')
                gate.before_commit_call(until, upload)
                raise TimeoutError
    grant = db.execute(select(windows.reservation)).one()
    assert grant.item_id == item.id and grant.reserved_bytes == (100 if stage == 'part' else 0)
    item.lease_expires_at = stamp - timedelta(seconds=1)
    task.state, task.worker_id, task.lease_expires_at = 'SUCCEEDED', None, None
    db.commit()
    assert real_worker.recover_expired_continuous_item_leases(db, source) > 0
    db.commit()
    assert priority.dispatch_permitted(db)
    assert item.state == 'MULTIPART_RESUME' and item.lease_token is None
    assert priority.candidate(db, {source.id}, stamp) is None
    assert real_worker._continuous_ready_item_count(db, source.id, stamp) == 0
    assert real_worker._continuous_global_ready_item_count(db, stamp) == 0
    assert not real_worker.ensure_transfer_task(db, wave)

    # Earlier P0 anchors must not hide ordinary work beyond the task page.
    task.state = 'READY'
    task.available_at = stamp - timedelta(minutes=2)
    db.add_all(main.Task(wave_id=wave.id, kind=task.kind, available_at=task.available_at) for _ in range(63))
    peer, other_wave, _, normal = queued(db, 'ordinary')
    db.add(main.Task(wave_id=other_wave.id, kind=task.kind, available_at=stamp))
    db.commit()
    kinds = frozenset({task.kind})
    claimed = real_worker.claim_task(db, 300, kinds)
    assert claimed and claimed.wave_id == other_wave.id
    settings = main.runtime_settings(db)
    assert real_worker.claim_continuous_transfer_batch(db, peer, settings, claimed) == [normal]
    claimed.state = 'SUCCEEDED'
    _, _, _, local = queued(db, 'same-source', source=source)
    assert real_worker._continuous_ready_item_count(db, source.id, stamp) == 1
    claimed = real_worker.claim_task(db, 300, kinds)
    assert claimed and claimed.wave_id == wave.id
    assert real_worker.claim_continuous_transfer_batch(db, source, settings, claimed) == [local]
    assert db.execute(select(windows.reservation)).one() == grant
    assert item.state == 'MULTIPART_RESUME' and item.lease_token is None
    assert db.get(main.ObjectRecord, item.object_id).multipart_upload_id == 'upload'
    assert not db.scalar(select(main.RestoreAttempt.id))

    # Simulated external proof can settle an exact part, not an armed
    # commit. The latter still requires separate delivery reconciliation.
    proof = windows.RecoveryEvidence(item.id, grant.lease_token, grant.token, True, True, requests)
    assert windows.recover_orphan(db, item.id, grant.lease_token, grant.token, evidence=proof) == (stage == 'part')
    db.commit()
    assert real_worker._continuous_ready_item_count(db, source.id, stamp) == int(stage == 'part')
    assert bool(db.scalar(select(windows.commit_intent.c.token))) == (stage == 'commit')


def test_first_dispatch_backlog_observes_grant_scope_and_revocation(pilot):
    from app.express_delivery_evidence import measure_backlog

    db, batch, _, post = pilot
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL read-only snapshots')
    grant = post('authorize')
    assert grant['state'] == 'AUTHORIZED'
    expiry = grant['expires_at']
    settings = main.runtime_settings(db)
    real_worker.release_dynamic_restore_horizon(db, settings)
    task = real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS)
    restore_submission.submit(db, task, settings, real_worker)
    item = db.scalars(select(main.TransferQueueItem)).one()
    source = db.get(main.Source, batch.source_id)

    def reasons():
        db.commit()
        report = measure_backlog(db.bind, wave_id=item.wave_id)
        assert not report['pilot_authorized'] and report['status'] == 'OBSERVED'
        return set(report['lanes']['EXPRESS'])

    assert reasons() == {'WAITING'}
    original = item.available_at
    item.available_at = expiry - timedelta(microseconds=1)
    assert reasons() == {'NOT_YET_AVAILABLE'}
    item.available_at = expiry
    assert reasons() == {'OUTSIDE_DISPATCH_WINDOW'}
    item.state = 'RETRY_WAIT'
    item.retry_at = expiry - timedelta(microseconds=1)
    assert reasons() == {'OUTSIDE_DISPATCH_WINDOW'}
    item.available_at = original
    assert reasons() == {'RETRY_SCHEDULED'}
    item.retry_at = expiry
    assert reasons() == {'OUTSIDE_DISPATCH_WINDOW'}
    item.retry_at = expiry + timedelta(seconds=1)
    assert reasons() == {'OUTSIDE_DISPATCH_WINDOW'}
    item.retry_at, item.state = None, 'READY'
    source.destination_prefix = 'drift/'
    assert reasons() == {'PILOT_HELD'}
    source.destination_prefix = batch.route
    assert reasons() == {'WAITING'}
    obj = db.get(main.ObjectRecord, item.object_id)
    for owner, field, value in ((item, 'transferred_at', main.utcnow()),
                                (obj, 'delivery_integrity_status', 'OCI_ACCEPTED')):
        setattr(owner, field, value)
        db.commit()
        report = measure_backlog(db.bind, wave_id=item.wave_id)
        assert report['status'] == 'PARTIAL' and not report['lanes']
        assert report['excluded'] == {'UNMATCHED_QUEUE': 1}
        setattr(owner, field, None)
        assert reasons() == {'WAITING'}
    post('revoke', 1)
    assert reasons() == {'PILOT_HELD'}
    item.available_at = expiry
    assert reasons() == {'PILOT_HELD'}
    db.refresh(item)
    assert item.state == 'READY' and not item.lease_token and not item.attempts
    assert not db.scalar(select(main.RestoreAttempt.id))


@pytest.mark.parametrize('clock', ['available_at', 'retry_at'])
def test_restore_pressure_stops_at_dispatch_expiry(pilot, monkeypatch, clock):
    from app import express_admission as admission

    db, batch, _, post = pilot
    settings = main.runtime_settings(db)
    expiry = post('authorize')['expires_at']
    real_worker.release_dynamic_restore_horizon(db, settings)
    task = real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS)
    assert task.kind == 'PREPARE_STANDARD'
    restore_submission.submit(db, task, settings, real_worker)
    item = db.scalars(select(main.TransferQueueItem)).one()
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=2, effective_worker_cap=2))
    now = main.utcnow()
    point = snapshot(now)
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    monkeypatch.setattr(priority, 'published', lambda *_, **__: point)
    point['payload'].update(windows=[], minimum_slack_seconds=None, restored_bytes=0)
    point['payload']['occupancy']['additional_bytes'] = 0
    item.state, item.available_at, item.retry_at = 'RETRY_WAIT', now, now
    archive = main.Wave(restore_days=1)

    def pressure():
        db.commit()
        return admission.preflight(db, archive, 8_250_000_000_000, False).reason

    setattr(item, clock, expiry - timedelta(microseconds=1))
    assert pressure() == 'EXPRESS_PRESSURE'
    setattr(item, clock, expiry)
    assert pressure() == 'NO_EXPRESS'
    setattr(item, clock, expiry + timedelta(seconds=1))
    assert pressure() == 'NO_EXPRESS'
    # An operator can renew while Sei waits for the lane barrier. The
    # second query must use the new cutoff, not the pre-lock decision.
    prior = control.active_window(db)
    extended = control.DispatchWindow(prior.revision + 2, expiry + timedelta(minutes=1))
    with monkeypatch.context() as changed:
        reads = iter([prior, extended])
        changed.setattr(control, 'active_window', lambda _: next(reads))
        assert pressure() == 'EXPRESS_DEMAND_CHANGED'
    with monkeypatch.context() as changed:
        from sqlalchemy.exc import OperationalError

        def unavailable(_):
            raise OperationalError(None, None, RuntimeError('grant read failed'))

        changed.setattr(control, 'active_window', unavailable)
        assert pressure() == 'PILOT_SCOPE_UNVERIFIED'
    assert item.state == 'RETRY_WAIT' and not item.attempts and not item.lease_token
    assert not db.scalar(select(main.RestoreAttempt.id))
    assert batch.matches(db)
    # The operator may explicitly renew the same dispatch later. Only that
    # new decision puts this retry back inside the authorized interval.
    monkeypatch.setattr(control, '_now', lambda: now + timedelta(minutes=2))
    assert post('revoke', 1)['state'] == 'REVOKED'
    assert post('authorize', 2)['expires_at'] > expiry + timedelta(seconds=1)
    assert pressure() == 'EXPRESS_PRESSURE'
    assert post('revoke', 3)['state'] == 'REVOKED'
    assert pressure() == 'NO_EXPRESS'
    # Neither revocation nor a future retry releases already committed work.
    item.state, item.lease_token = 'LEASED', 'live'
    item.lease_expires_at = now + timedelta(minutes=3)
    assert pressure() == 'RESTORE_RISK'
    item.state, item.lease_token, item.lease_expires_at = 'MULTIPART_RESUME', None, None
    db.execute(windows.reservation.insert().values(id=1, token='e'*32, item_id=item.id,
        lease_token='live', part_count=1, reserved_bytes=item.size_bytes, valid_until=now))
    assert pressure() == 'RESTORE_RISK'
    assert db.scalar(select(windows.reservation.c.token)) == 'e'*32
    assert not db.scalar(select(main.RestoreAttempt.id))


def test_drained_lane_needs_measured_capacity_even_with_a_live_grant(pilot, monkeypatch):
    db, batch, _, post = pilot
    settings = main.runtime_settings(db)
    assert post('authorize')['state'] == 'AUTHORIZED'
    real_worker.release_dynamic_restore_horizon(db, settings)
    task = real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS)
    assert task.kind == 'PREPARE_STANDARD'
    restore_submission.submit(db, task, settings, real_worker)
    item = db.scalars(select(main.TransferQueueItem)).one()
    db.add(main.RuntimeLaneControlState(id=1, approved_workers=0, effective_worker_cap=0,
        active_workers=0, target_workers=0, host_worker_cap=8, decision_reason=priority.EMPTY_LANE))
    db.commit()
    stamp = main.utcnow()
    point = snapshot(stamp)
    monkeypatch.setattr(priority, 'published', lambda *_, **__: point)
    for reason in ('MISSING_SAMPLES', 'NO_MEASURED_CAPACITY', 'STALE_SAMPLES'):
        point['payload'].update(reason=reason, healthy_samples=0, conservative_mbps=None)
        holds = []
        assert priority.candidate(db, {batch.source_id}, stamp, holds=holds) is None
        assert [row[2] for row in holds] == [reason]
        assert item.state == 'READY' and not item.lease_token and not item.attempts
    point.update(snapshot(stamp))
    assert priority.candidate(db, {batch.source_id}, stamp) is item
    assert not item.lease_token and not db.scalar(select(main.RestoreAttempt.id))


@pytest.mark.parametrize('hold', ['paused_run', 'wave_reapproval'])
def test_held_execution_blocks_issue_without_losing_the_grant_or_upload(leased, hold):
    db, post, gate, stamp = leased
    run = db.scalars(select(main.DynamicPipelineRun)).one()
    item = db.scalars(select(main.TransferQueueItem)).one()
    wave = db.get(main.Wave, item.wave_id)
    owner, field, value = ((run, 'status', 'PAUSED') if hold == 'paused_run'
                           else (wave, 'restore_reapproval_required', True))
    original = getattr(owner, field)
    upload = ('upload', 'marker', 16777216)
    with gate.admit((100,), part_numbers=(1,), request_ids={}, upload_id='upload'):
        assert gate.issue_hold(upload) is None
        setattr(owner, field, value)
        db.commit()
        assert gate.issue_hold(upload) == 'PILOT_SCOPE_UNVERIFIED'
        setattr(owner, field, original)
        db.commit()
        assert gate.issue_hold(upload) is None
    assert db.get(main.ObjectRecord, item.object_id).multipart_upload_id == 'upload'
    with pytest.raises(windows.CommitNotStarted, match='PILOT_SCOPE_UNVERIFIED'):
        with gate.admit(()):
            setattr(owner, field, value)
            db.commit()
            gate.before_commit_call(stamp + timedelta(seconds=5), upload)
    assert not db.scalar(select(windows.reservation.c.id))
    assert control.status(db, item.source_id)['state'] == 'AUTHORIZED'
    assert post('revoke', 3)['state'] == 'REVOKED'


def test_operator_pause_during_part_requires_settlement_and_preserves_revocation(leased):
    db, post, gate, _ = leased
    item = db.scalars(select(main.TransferQueueItem)).one()
    obj = db.get(main.ObjectRecord, item.object_id)
    wave = db.get(main.Wave, item.wave_id)
    stage, token = wave.status, item.lease_token
    upload = ('upload', 'marker', 16777216)
    with gate.admit((100,), part_numbers=(1,), request_ids={}, upload_id='upload'):
        assert gate.issue_hold(upload) is None
        assert main.pause_wave(wave.id, db)['status'] == 'PAUSED'
        assert gate.issue_hold(upload) == 'DISPATCH_PAUSED'
        assert item.state == 'LEASED' and item.lease_token == token
        with pytest.raises(HTTPException) as held:
            main.resume_wave(wave.id, db)
        assert held.value.headers['X-Raijin-Error-Code'] == 'EXPRESS_WAVE_HELD'
        db.rollback()
        assert db.scalar(select(windows.reservation.c.lease_token)) == token
        db.commit()
    with pytest.raises(HTTPException):
        main.resume_wave(wave.id, db)
    db.rollback()
    real_worker.release_express_window_at_checkpoint(item, obj)
    db.commit()
    post('revoke', 3)
    assert control.status(db, item.source_id)['state'] == 'LIFECYCLE_HELD'
    assert main.resume_wave(wave.id, db)['status'] == stage
    assert not priority.dispatch_permitted(db)
    assert control.status(db, item.source_id)['state'] == 'REVOKED'
    assert item.state == 'MULTIPART_RESUME' and obj.multipart_upload_id == 'upload'
    assert post('authorize', 4)['state'] == 'AUTHORIZED'


def test_dispatch_reissue_obeys_active_lifecycle_and_drain(leased):
    db, post, _, _ = leased
    item = db.scalars(select(main.TransferQueueItem)).one()
    item.state, item.lease_token, item.lease_expires_at = 'MULTIPART_RESUME', None, None
    wave = db.get(main.Wave, item.wave_id)
    run = db.get(main.DynamicPipelineRun, wave.pipeline_run_id)
    source = db.get(main.Source, item.source_id)
    project = source.migration_project
    settings = main.runtime_settings(db)
    db.commit()
    assert post('revoke', 3)['state'] == 'REVOKED'
    for owner, field, value in (
        (run, 'status', 'PAUSED'), (run, 'status', 'HISTORICAL'),
        (run, 'status', 'CANCELLED'), (run, 'status', 'NEEDS_ATTENTION'),
        (run, 'completed_at', main.utcnow()), (wave, 'status', 'PAUSED'),
        (wave, 'restore_reapproval_required', True),
        (source, 'status', 'PAUSED'), (project, 'status', 'PAUSED'),
        (project, 'archived_at', main.utcnow()),
        *((row, 'continuous_transfer_drain_requested', True) for row in (settings, project, source)),
    ):
        original = getattr(owner, field)
        setattr(owner, field, value)
        db.commit()
        with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_HELD'):
            post('authorize', 4)
        db.rollback()
        panel = control.status(db, item.source_id)
        assert panel['state'] == 'LIFECYCLE_HELD' and panel['revision'] == 4
        assert not priority.dispatch_permitted(db)
        setattr(owner, field, original)
        db.commit()
    assert post('authorize', 4)['state'] == 'AUTHORIZED'
    assert db.get(main.ObjectRecord, item.object_id).multipart_upload_id == 'upload'


def test_operator_pause_does_not_hide_an_already_committed_delivery(leased):
    db, post, _, _ = leased
    item = db.scalars(select(main.TransferQueueItem)).one()
    obj = db.get(main.ObjectRecord, item.object_id)
    wave = db.get(main.Wave, item.wave_id)
    main.pause_wave(wave.id, db)
    item.state = obj.state = 'TRANSFERRED'
    item.lease_token = item.lease_owner = item.lease_expires_at = None
    obj.multipart_upload_id = obj.multipart_upload_marker = None
    obj.transferred_at = item.transferred_at = main.utcnow()
    obj.delivery_integrity_algorithm, obj.delivery_integrity_status = 'SHA256_MULTIPART', 'OCI_ACCEPTED'
    db.commit()
    post('revoke', 3)
    for verified, checksum in (
        (None, real_worker.sha256_b64(b'complete')),
        (obj.transferred_at, None),
        (obj.transferred_at, ' '),
        (obj.transferred_at, 'private-invalid'),
        (obj.transferred_at + timedelta(seconds=1), real_worker.sha256_b64(b'complete')),
    ):
        obj.delivery_integrity_verified_at, obj.delivery_integrity_checksum = verified, checksum
        db.commit()
        with pytest.raises(HTTPException, match='EXPRESS_WAVE_HELD'):
            main.resume_wave(wave.id, db)
        db.rollback()
        assert wave.status == 'PAUSED'
        assert control.status(db, item.source_id)['state'] == 'CHECKPOINT_HELD'
        assert db.scalar(select(control.previous_dispatch_held()))
    obj.delivery_integrity_verified_at = obj.transferred_at
    obj.delivery_integrity_checksum = real_worker.sha256_b64(b'complete')
    db.commit()
    assert main.resume_wave(wave.id, db)['status'] == 'COMPLETED'
    assert control.status(db, item.source_id)['state'] == 'DELIVERY_RECORDED'
    assert not priority.dispatch_permitted(db)
    assert item.state == 'TRANSFERRED' and not db.scalar(select(main.RestoreAttempt.id))


def test_new_authorization_cannot_revive_an_old_dispatcher(leased):
    db, post, gate, _ = leased
    post('revoke', 3)
    with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_HELD'):
        post('authorize', 4)
    db.rollback()
    item = db.scalars(select(main.TransferQueueItem)).one()
    item.state, item.lease_token, item.lease_expires_at = 'MULTIPART_RESUME', None, None
    db.commit()
    assert post('authorize', 4)['state'] == 'AUTHORIZED'
    assert priority.dispatch_revision(db) == 5
    with pytest.raises(windows.WindowUnavailable, match='DISPATCH_PAUSED'):
        gate.check_unresolved()
    with pytest.raises(windows.WindowUnavailable, match='DISPATCH_PAUSED'):
        gate.before_create_call('marker', 100)


@pytest.mark.parametrize('invalid', ['lost_create', 'missing_marker', 'missing_width', 'orphaned_parts',
                                     'queue_timestamp', 'prior_receipt', 'orphaned_progress'])
def test_reauthorization_rejects_uncertain_multipart_identity(leased, invalid):
    db, post, _, _ = leased
    batch = control.artifact()
    item = db.scalars(select(main.TransferQueueItem)).one()
    obj = db.get(main.ObjectRecord, item.object_id)
    item.state, item.lease_token, item.lease_expires_at = 'MULTIPART_RESUME', None, None
    if invalid in ('lost_create', 'orphaned_parts', 'orphaned_progress'):
        obj.multipart_upload_id = obj.multipart_part_size = None
    if invalid in ('missing_marker', 'orphaned_parts', 'orphaned_progress'):
        obj.multipart_upload_marker = None
    if invalid == 'orphaned_progress':
        obj.transfer_progress_bytes = 4096
    if invalid == 'missing_width':
        obj.multipart_part_size = None
    if invalid == 'orphaned_parts':
        obj.multipart_parts_json = '{"1": "private"}'
    if invalid == 'queue_timestamp':
        item.transferred_at = main.utcnow()
    if invalid == 'prior_receipt':
        obj.delivery_integrity_status = 'OCI_PREEXISTING'
    db.commit()
    checkpoint = (obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size,
                  obj.multipart_parts_json, obj.transfer_progress_bytes)
    post('revoke', 3)
    with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_HELD'):
        post('authorize', 4)
    db.rollback()
    panel = control.status(db, batch.source_id)
    assert panel['state'] == 'CHECKPOINT_HELD' and panel['revision'] == 4
    assert 'private' not in str(panel) and not priority.dispatch_permitted(db)
    assert (obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size,
            obj.multipart_parts_json, obj.transfer_progress_bytes) == checkpoint


def test_retirement_requires_exact_receipt_then_revokes_once(leased):
    from app.production_migrations import retire_legacy_express, ProductionMigrationError
    db, _, _, _ = leased
    item = db.scalars(select(main.TransferQueueItem)).one()
    obj = db.get(main.ObjectRecord, item.object_id)
    with pytest.raises(ProductionMigrationError):
        retire_legacy_express(db.connection())
    assert db.scalar(select(control.dispatch_control.c.revoked_at)) is None
    obj.multipart_upload_id = obj.multipart_upload_marker = None
    obj.state, item.state = 'TRANSFERRED', 'TRANSFERRED'
    obj.transferred_at = item.transferred_at = main.utcnow()
    obj.delivery_integrity_verified_at = obj.transferred_at
    obj.delivery_integrity_checksum = real_worker.sha256_b64(b'complete')
    obj.delivery_integrity_algorithm, obj.delivery_integrity_status = 'SHA256_MULTIPART', 'OCI_ACCEPTED'
    item.lease_token = item.lease_owner = item.lease_expires_at = None
    db.flush()
    for _ in range(2):
        retire_legacy_express(db.connection())
    assert db.scalar(select(control.dispatch_control.c.revoked_at)) is not None
    audit = main.ConsoleAuthAuditEvent
    assert len(db.scalars(select(audit).where(audit.detail_json.contains('PILOT_RETIRED'))).all()) == 1
    db.expire_all()
    assert obj.state == 'TRANSFERRED' and obj.delivery_integrity_status == 'OCI_ACCEPTED'


def test_reauthorization_distinguishes_completed_delivery_from_orphaned_parts(leased):
    db, post, _, _ = leased
    item = db.scalars(select(main.TransferQueueItem)).one()
    obj = db.get(main.ObjectRecord, item.object_id)
    obj.multipart_upload_id = obj.multipart_upload_marker = None
    obj.multipart_parts_json = '{"1":"retained-audit-history"}'
    obj.state, item.state = 'VERIFIED', 'TRANSFERRED'
    obj.transferred_at = item.transferred_at = main.utcnow()
    obj.delivery_integrity_verified_at = obj.transferred_at
    obj.delivery_integrity_checksum = real_worker.sha256_b64(b'complete')
    obj.delivery_integrity_algorithm, obj.delivery_integrity_status = 'SHA256_MULTIPART', 'OCI_ACCEPTED'
    item.lease_token = item.lease_expires_at = None
    db.commit()
    assert post('revoke', 3)['state'] == 'REVOKED'
    assert control.status(db, item.source_id)['state'] == 'DELIVERY_RECORDED'
    with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_HELD'):
        post('authorize', 4)
    db.rollback()
    assert 'retained-audit-history' in obj.multipart_parts_json
    assert not priority.dispatch_permitted(db)
    item.transferred_at = None
    db.flush()
    assert control.status(db, item.source_id)['state'] == 'CHECKPOINT_HELD'


def test_first_authorization_rejects_completion_stamp(pilot):
    db, _, _, post = pilot
    run = db.scalars(select(main.DynamicPipelineRun)).one()
    run.completed_at = main.utcnow()
    db.commit()
    with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_SCOPE_CHANGED'):
        post('authorize')
    assert not priority.dispatch_permitted(db)


def test_first_authorization_rejects_prior_copy(pilot):
    db, batch, _, post = pilot
    db.scalars(select(main.Wave)).one().status = 'TRANSFER_DRAINING'
    db.commit()
    with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_SCOPE_CHANGED'):
        post('authorize')
    assert not priority.dispatch_permitted(db)


@pytest.mark.parametrize('archived_identity', [False, True])
def test_destination_ownership_after_reservation_vetoes_issue(leased, archived_identity):
    db, _, gate, _ = leased
    with gate.admit((100,), part_numbers=(1,), request_ids={}, upload_id='upload'):
        db.add(main.Source(name='other-owner', s3_bucket='other', aws_region='us-east-1',
            destination_bucket='target', destination_identity_copy=archived_identity,
            archived_at=main.utcnow() if archived_identity else None))
        db.commit()
        assert gate.issue_hold(('upload', 'marker', 16777216)) == 'PILOT_SCOPE_UNVERIFIED'


def test_destination_conflict_after_reservation_vetoes_issue(leased):
    db, _, gate, _ = leased
    obj = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id.is_not(None))).one()
    with gate.admit((100,), part_numbers=(1,), request_ids={}, upload_id='upload'):
        db.add(main.ObjectRecord(source_id=obj.source_id, object_key='/' + obj.object_key,
            destination_object_key=obj.destination_object_key, size_bytes=123, storage_class='STANDARD'))
        db.commit()
        assert gate.issue_hold(('upload', 'marker', 16777216)) == 'PILOT_SCOPE_UNVERIFIED'
    assert obj.multipart_upload_id == 'upload'


def test_expiry_during_issue_checks_blocks_write(leased, monkeypatch):
    db, _, gate, _ = leased
    expires = main.utc_timestamp(db.scalar(select(control.dispatch_control.c.expires_at)))
    original = priority.risk_pending
    with gate.admit((100,), part_numbers=(1,), request_ids={}, upload_id='upload'):
        def delayed_read(*args, **kwargs):
            result = original(*args, **kwargs)
            monkeypatch.setattr(control, '_now', lambda: expires)
            return result
        monkeypatch.setattr(priority, 'risk_pending', delayed_read)
        assert gate.issue_hold(('upload', 'marker', 16777216)) == 'DISPATCH_PAUSED'


def test_live_grant_checked_again_in_new_snapshot(leased):
    from sqlalchemy import event
    db, _, gate, _ = leased
    reads = []
    def count(conn, cursor, sql, *args):
        if 'FROM express_dispatch_control' in sql:
            reads.append(conn.get_transaction())
    with gate.admit((100,), part_numbers=(1,), request_ids={}, upload_id='upload'):
        event.listen(db.bind, 'before_cursor_execute', count)
        try:
            assert gate.issue_hold(('upload', 'marker', 16777216)) is None
        finally:
            event.remove(db.bind, 'before_cursor_execute', count)
    assert len(reads) == 2 and reads[0] is not reads[1]
    assert not any(tx.is_active for tx in reads)


def test_postgres_competing_grants_before_first_row(pilot):
    from legacy_preparation import lock_grant_issuance
    from sqlalchemy.orm import Session

    db, batch, _, post = pilot
    if db.get_bind().dialect.name != 'postgresql':
        pytest.skip('PostgreSQL transaction advisory locks')
    with Session(db.bind) as other:
        lock_grant_issuance(other)
        with pytest.raises(HTTPException, match='EXPRESS_REFRESH_REQUIRED'):
            post('authorize')
        db.rollback()
        assert not db.scalar(select(control.dispatch_control.c.id))
        other.rollback()
    assert post('authorize')['state'] == 'AUTHORIZED'


def test_revoke_dispatch_does_not_wait_for_checkpoint_metadata(pilot, monkeypatch):
    db, batch, principal, post = pilot
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL table locks')
    post('authorize')
    request = SimpleNamespace(state=SimpleNamespace(console_principal=principal))

    def page():
        db.connection().exec_driver_sql("SET LOCAL lock_timeout = '350ms'")
        result = dict(express_dispatch=control.configuration_snapshot(db, batch.source_id))
        assert batch.expected_candidate not in str(result) and batch.expected_fingerprint not in str(result)
        assert db.connection().exec_driver_sql("SHOW lock_timeout").scalar() == '350ms'
        return result['express_dispatch']

    with db.bind.connect() as blocker:
        blocker.exec_driver_sql('LOCK multipart_checkpoint_parts IN ACCESS EXCLUSIVE MODE')
        with monkeypatch.context() as drift:
            drift.setattr(priority, 'APPROVED_BATCH', replace(batch, expected_candidate='b'*64))
            assert page()['state'] == 'CONTROL_UNAVAILABLE'
        panel = page()
        assert panel['state'] == 'REVOKE_ONLY'
        receipt = post('revoke', panel['revision'])
        assert receipt['state'] == 'REVOKED' and receipt['revision'] == 2
        assert blocker.scalar(select(control.dispatch_control.c.revoked_at)) is not None
        assert page()['state'] == 'CONTROL_UNAVAILABLE'
        with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_CHANGED'):
            post('revoke', panel['revision'])
        db.rollback()
    assert control.status(db, batch.source_id)['state'] == 'REVOKED'


def test_unreadable_decision_never_invents_a_grant_or_revision(pilot):
    from sqlalchemy.exc import OperationalError
    db, batch, _, post = pilot
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL table locks')
    post('authorize')
    with db.bind.connect() as blocker:
        blocker.exec_driver_sql('LOCK express_dispatch_control IN ACCESS EXCLUSIVE MODE')
        db.connection().exec_driver_sql("SET LOCAL lock_timeout = '30ms'")
        with pytest.raises(OperationalError) as error:
            control.configuration_snapshot(db, batch.source_id)
        assert error.value.orig.sqlstate == '55P03'
        assert db.connection().exec_driver_sql("SHOW lock_timeout").scalar() == '30ms'
    panel = control.configuration_snapshot(db, batch.source_id)
    assert panel['state'] == 'AUTHORIZED' and panel['revision'] == 1


def test_postgres_dispatch_lock_serializes_revocation(pilot):
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.orm import Session
    db, batch, principal, post = pilot
    if db.get_bind().dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row locking')
    post('authorize')
    assert priority.dispatch_permitted(db, lock=True)
    with Session(db.get_bind()) as other:
        payload = dict(revision=1, job_id=batch.job_id, build=main.RAIJIN_BUILD_REVISION, confirm=True)
        with pytest.raises(OperationalError) as error:
            control.change(other, batch.source_id, principal['id'], payload, revoke=True)
        assert error.value.orig.sqlstate == '55P03'
        other.rollback()
        db.commit()
        control.change(other, batch.source_id, principal['id'], payload, revoke=True)
        other.commit()
    assert not priority.dispatch_permitted(db)


@pytest.mark.parametrize('stage', ['before_part', 'after_part', 'lost_reply', 'commit'])
def test_revoke_at_issuance(leased, stage):
    db, post, gate, stamp = leased
    upload = ('upload', 'marker', 16777216)
    if stage == 'commit':
        with pytest.raises(windows.CommitNotStarted, match='DISPATCH_PAUSED'):
            with gate.admit(()):
                post('revoke', 3)
                gate.before_commit_call(stamp + timedelta(seconds=5), upload)
    else:
        issuance = windows.PartIssuance()
        ids = {}
        with pytest.raises(windows.WindowUnavailable, match='DISPATCH_PAUSED'):
            with gate.admit((100, 100), part_numbers=(1, 2), request_ids=ids,
                            upload_id='upload', issuance=issuance):
                assert gate.issue_hold(upload) is None
                if stage != 'before_part':
                    gate.before_part_call(issuance, upload, 1, ids[1])
                post('revoke', 3)
                if stage == 'after_part':
                    issuance.checkpointed(1, ids[1])
                gate.before_part_call(issuance, upload, 2, ids[2])
    assert bool(db.scalar(select(windows.reservation.c.id))) == (stage == 'lost_reply')
    source_id = control.artifact().source_id
    state = control.status(db, source_id)['state']
    assert state == ('MULTIPART_PENDING' if stage == 'lost_reply' else 'REVOKED')
    if stage == 'lost_reply':
        with pytest.raises(HTTPException, match='EXPRESS_DISPATCH_HELD'):
            post('authorize', 4)
    assert not priority.dispatch_permitted(db)
    with pytest.raises(windows.WindowUnavailable, match='DISPATCH_PAUSED'):
        gate.check_unresolved()
