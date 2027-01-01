"""Unrunnable source backlog cannot repeatedly drain a healthy transfer lane."""

from datetime import datetime, timedelta, timezone
import json

import oci
import pytest
from botocore.exceptions import ClientError
from sqlalchemy import func, select

from app import main, real_worker as worker
from test_restored_transfer_priority import queued, session


def test_idle_raiju_publishes_capacity_without_changing_dispatch_limits(session, monkeypatch):
    from types import SimpleNamespace
    settings = main.runtime_settings(session)
    caps = iter([11, 11, 6])
    monkeypatch.setattr(worker, "_raiju_host_capacity", lambda _: SimpleNamespace(effective_cap=next(caps)))
    worker.publish_raiju_capacity(session, settings)
    state = session.get(main.RuntimeLaneControlState, 1)
    assert state.host_worker_cap == 11
    state.effective_worker_cap, state.target_workers = 2, 1
    session.commit()
    stamp = state.updated_at
    worker.publish_raiju_capacity(session, settings)
    worker.publish_raiju_capacity(session, settings)
    session.refresh(state)
    assert (state.host_worker_cap, state.effective_worker_cap, state.target_workers) == (6, 2, 1)
    assert worker._utc_timestamp(state.updated_at) == worker._utc_timestamp(stamp)


def test_transfer_entrypoint_returns_handoff_only_after_maintenance_ack(monkeypatch):
    from types import SimpleNamespace
    from contextlib import nullcontext
    from app import transfer_execution as execution

    events = []
    class Factory:
        kw = {"bind": object()}
        def __call__(self):
            return nullcontext(SimpleNamespace(scalars=lambda *_: []))

    permits = iter(["first", None, "last"])
    monkeypatch.setattr(execution, "SessionLocal", Factory())
    monkeypatch.setattr(execution.maintenance, "admit", lambda *a, **kw: next(permits))
    monkeypatch.setattr(execution.maintenance, "finish",
                        lambda engine, token, *a, **kw: events.append(token))
    monkeypatch.setattr(execution, "runtime_settings", lambda _: SimpleNamespace(task_lease_seconds=300))
    monkeypatch.setattr(execution, "publish_raiju_capacity", lambda *_: None)
    monkeypatch.setattr(execution, "recover_legacy_namespace_blocked_transfers", lambda _: None)
    tasks = iter([SimpleNamespace(kind="TRANSFER_CONTINUOUS"), None])
    monkeypatch.setattr(execution, "claim_task", lambda *a: next(tasks))
    monkeypatch.setattr(execution, "transfer_continuous", lambda *a: True)
    assert execution.run_once("raiju") is True
    assert events == ["first"]
    assert execution.run_once("raiju") is None  # maintenance denies re-entry
    assert events == ["first"]
    assert execution.run_once("raiju") is None  # competing work disappeared
    assert events == ["first", "last"]


@pytest.mark.parametrize("role", ["raiju", "raikou-sei"])
def test_handoff_only_skips_raiju_delay_and_rechecks_shutdown(monkeypatch, role):
    from app import component_worker as component
    calls, delays, heartbeats = [], [], []
    outcomes = [True, None, RuntimeError(), RuntimeError(), True]
    monkeypatch.setattr(component, "ROLE", role)
    monkeypatch.setattr(component.signal, "signal", lambda *_: None)
    monkeypatch.setattr(component, "write_heartbeat", lambda state: heartbeats.append(state))
    monkeypatch.setattr(component, "worker_shutdown_requested", lambda: len(calls) == len(outcomes))
    monkeypatch.setattr(component.time, "sleep", lambda seconds: delays.append((len(calls), seconds)))

    def execute(current):
        calls.append(current)
        outcome = outcomes[len(calls) - 1]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    component.main(execute)
    assert calls == [role] * 5
    assert heartbeats == ["STARTING", "READY", "READY", "RETRYING", "RETRYING", "READY", "STOPPED"]
    expected = [(2, 5), (3, 5), (4, 10)]
    assert delays == (expected if role == "raiju" else [(1, 5), *expected, (5, 5)])


@pytest.mark.parametrize('state', ['absent', 'FAILED', 'PAUSED', 'CANCELLED', 'delayed'])
@pytest.mark.parametrize('current_restored', [False, True])
def test_backlog_without_executable_dispatcher_does_not_force_yield(session, state, current_restored):
    current, _, _, current_item = queued(session, 'healthy', restored=current_restored, expires=current_restored)
    competitor, wave, _, competitor_item = queued(session, 'invalid-credentials', restored=True, expires=True)
    if current_restored:
        competitor_item.restore_expires_at = current_item.restore_expires_at-timedelta(days=1)
    task = None
    if state != 'absent':
        task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS',
            state='READY' if state == 'delayed' else state,
            available_at=datetime.now(timezone.utc)+timedelta(hours=1) if state == 'delayed'
            else datetime.now(timezone.utc)-timedelta(seconds=1),
            error='ClientError (HTTP 403 InvalidClientTokenId AssumeRole)')
        session.add(task)
        session.commit()
    # Object readiness is deliberately unchanged. Restored precedence still
    # wins global object selection, but there is no executable handoff yet.
    assert main.select_global_transfer_lane_candidate(session, {current.id, competitor.id},
        record_decision=False).id == competitor_item.id
    assert not worker.global_lane_should_yield_after_fill(session, current.id, 8, 8)
    # At the actual READY boundary normal restore precedence takes effect.
    if task is None:
        task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS')
        session.add(task)
    task.state, task.error = 'READY', None
    task.available_at = datetime.now(timezone.utc)-timedelta(seconds=1)
    session.commit()
    assert worker.global_lane_should_yield_after_fill(session, current.id, 8, 8)


def test_ready_task_on_another_wave_of_the_competing_source_is_executable(session):
    current, _, _, _ = queued(session, 'healthy')
    competitor, _, _, _ = queued(session, 'restored', restored=True, expires=True)
    _, anchor, _, item = queued(session, 'anchor', source=competitor)
    item.state = 'TRANSFERRED'
    session.add(main.Task(wave_id=anchor.id, kind='TRANSFER_CONTINUOUS'))
    session.commit()
    assert worker.global_lane_has_competing_ready_item(session, current.id)


def test_ordinary_competitor_gets_bounded_quantum_without_draining_every_cohort(session):
    current, _, _, _ = queued(session, 'quantum-current')
    _, competitor_wave, _, _ = queued(session, 'quantum-competitor')
    session.add(main.Task(wave_id=competitor_wave.id, kind='TRANSFER_CONTINUOUS'))
    session.commit()
    assert not worker.global_lane_should_yield_after_fill(session, current.id, 8, 8, elapsed_seconds=1)
    assert not worker.global_lane_should_yield_after_fill(session, current.id, 64, 8, elapsed_seconds=30)
    assert not worker.global_lane_should_yield_after_fill(session, current.id, 511, 8, elapsed_seconds=119.99)
    assert worker.global_lane_should_yield_after_fill(session, current.id, 512, 8, elapsed_seconds=1)
    assert worker.global_lane_should_yield_after_fill(session, current.id, 8, 8, elapsed_seconds=120)


def test_restored_competitor_preempts_ordinary_quantum_at_safe_cohort_boundary(session):
    current, _, _, _ = queued(session, 'normal-quantum')
    _, competitor_wave, _, _ = queued(session, 'restored-quantum', restored=True, expires=True)
    session.add(main.Task(wave_id=competitor_wave.id, kind='TRANSFER_CONTINUOUS'))
    session.commit()
    assert not worker.global_lane_should_yield_after_fill(session, current.id, 7, 8, elapsed_seconds=1)
    assert worker.global_lane_should_yield_after_fill(session, current.id, 8, 8, elapsed_seconds=1)


def test_safe_restore_does_not_churn_the_first_cohort(session):
    current, _, _, _ = queued(session, 'owner')
    _, wave, _, item = queued(session, 'safe', restored=True, expires=True)
    item.predicted_transfer_seconds = 60
    main.runtime_settings(session)
    session.add(main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS'))
    session.commit()
    probe = worker.global_lane_should_yield_after_fill
    assert not probe(session, current.id, 8, 8, elapsed_seconds=1)
    assert not probe(session, current.id, 63, 8, elapsed_seconds=14.9)
    assert probe(session, current.id, 64, 8, elapsed_seconds=1)
    assert probe(session, current.id, 8, 8, elapsed_seconds=15)
    assert not probe(session, current.id, 255, 8, elapsed_seconds=44, small_run=255)
    assert probe(session, current.id, 256, 8, elapsed_seconds=3, small_run=256)
    assert probe(session, current.id, 8, 8, elapsed_seconds=45, small_run=8)
    item.restore_expires_at = main.utcnow() + timedelta(minutes=20)
    session.commit()
    assert probe(session, current.id, 8, 8, elapsed_seconds=1, small_run=8)
    assert not session.scalar(select(func.count(main.TransferLaneDecision.id)))
    assert item.attempts == 0 and not item.lease_token


def test_small_turn_does_not_starve_an_ordinary_competitor(session):
    current, _, _, _ = queued(session, 'small-owner')
    _, wave, _, _ = queued(session, 'ordinary')
    session.add(main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS'))
    session.commit()
    probe = worker.global_lane_should_yield_after_fill
    assert not probe(session, current.id, 512, 8, elapsed_seconds=1, small_run=512)
    assert probe(session, current.id, 1024, 8, elapsed_seconds=1, small_run=1024)
    assert probe(session, current.id, 512, 8, elapsed_seconds=120, small_run=512)
    assert probe(session, current.id, 512, 8, elapsed_seconds=1, small_run=7)


def test_unaligned_competitor_never_drains_a_healthy_source(session):
    current, _, _, _ = queued(session, 'aligned-current')
    competitor, competitor_wave, _, _ = queued(session, 'unaligned-competitor')
    competitor.aws_connection_region.active = False
    session.add(main.Task(wave_id=competitor_wave.id, kind='TRANSFER_CONTINUOUS'))
    session.commit()
    assert not worker.global_lane_has_competing_ready_item(session, current.id)
    assert not worker.global_lane_should_yield_after_fill(session, current.id, 512, 8, elapsed_seconds=120)
    competitor.aws_connection_region.active = True
    session.commit()
    assert worker.global_lane_has_competing_ready_item(session, current.id)


@pytest.mark.parametrize('phase', ['aws', 'oci'])
def test_real_dispatch_setup_failure_releases_only_unstarted_batch_and_keeps_source_backoff(session, monkeypatch, phase):
    source, wave, obj, item = queued(session, 'setup-failure')
    other, _, _, foreign = queued(session, 'other')
    foreign.state, foreign.lease_owner = 'LEASED', 'different-worker'
    foreign.lease_token = 'foreign-token'
    foreign.lease_expires_at = datetime.now(timezone.utc)+timedelta(minutes=5)
    task = main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='RUNNING',
        worker_id=worker.WORKER_ID, attempts=1)
    session.add(task)
    session.commit()
    allocation = dict(target=3, effective_worker_cap=3, observed_lane_mbps=0,
        observed_per_raiju_mbps=0, host_capacity_factor=1, host_capacity_reason='test',
        marginal_gain_mbps=0, reason='test')
    monkeypatch.setattr(worker, '_continuous_raiju_worker_count', lambda *_a, **_k: dict(allocation))
    monkeypatch.setattr(worker, 'ThreadPoolExecutor', lambda **_k: pytest.fail('Object executor started before preflight'))
    error = (ClientError({'Error': {'Code': 'InvalidClientTokenId'},
        'ResponseMetadata': {'HTTPStatusCode': 403}}, 'AssumeRole') if phase == 'aws'
        else oci.exceptions.ServiceError(401, 'NotAuthenticated', {}, 'secret'))
    def fail(*_a, **_k):
        assert not session.in_transaction()
        raise error
    monkeypatch.setattr(worker, 'aws_clients', fail if phase == 'aws' else lambda *_a: (None, None, None))
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', lambda: None)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', fail)
    with pytest.raises(type(error)):
        worker.transfer_continuous(session, task, main.runtime_settings(session))
    # Exercise the actual outer failure transition as run_once does.
    worker.fail_permanently(session, task, worker.safe_worker_error_summary(error))
    assert item.state == 'READY' and item.lease_owner is None and item.lease_token is None
    assert item.lease_expires_at is None and obj.state == 'RESTORED'
    assert foreign.state == 'LEASED' and foreign.lease_owner == 'different-worker'
    assert foreign.lease_token == 'foreign-token'
    batch = session.get(main.TransferDispatchBatch, item.dispatch_batch_id)
    assert batch.state == 'FAILED' and batch.completed_at
    assert session.scalar(select(func.count()).select_from(main.TransferLaneSegment)) == 0
    assert session.scalar(select(func.count()).select_from(main.MultipartCheckpointPart)) == 0
    assert not worker.ensure_transfer_task(session, wave)
    assert not worker.global_lane_has_competing_ready_item(session, other.id)
    # Another controller/process after restart sees the same durable hold.
    session.expire_all()
    assert not worker.ensure_transfer_task(session, session.get(main.Wave, wave.id))
    task.available_at = datetime.now(timezone.utc)-timedelta(seconds=1)
    session.commit()
    if phase == 'aws':
        # STS authentication holds require an explicit validated unlock;
        # expiration of the task backoff must not clear that incident.
        assert main.aws_auth_blocker.is_blocked(session, source)
        assert not worker.ensure_transfer_task(session, wave)
        assert not worker.global_lane_has_competing_ready_item(session, other.id)
    else:
        assert worker.ensure_transfer_task(session, wave)
        session.commit()
        assert worker.global_lane_has_competing_ready_item(session, other.id)


def test_oci_error_evidence_keeps_only_safe_correlation_fields():
    error = oci.exceptions.ServiceError(401, 'NotAuthenticated',
        {'opc-request-id': 'abc/123:retry-1', 'Authorization': 'secret-header'},
        'token=secret-message patient=patient-id', operation_name='put_object',
        request_endpoint='https://example.invalid/p/secret-par/o/private-object')
    evidence = worker.oci_transfer_error_evidence(error)
    assert evidence == dict(provider='OCI', http_status=401, error_code='NotAuthenticated',
        operation='put_object', request_id='abc/123:retry-1')
    item = main.TransferQueueItem(attempts=2, priority_details_json='{}')
    worker._remember_transfer_error(item, worker.safe_worker_error_summary(error), evidence=evidence)
    details = json.loads(item.priority_details_json)['last_transfer_error']
    assert details['oci'] == evidence and 'aws' not in details
    assert not any(secret in item.priority_details_json for secret in
        ('secret-header', 'secret-message', 'patient-id', 'secret-par', 'private-object'))
    # OCI's instance-principal client already refreshes/retries a 401 once.
    # Persist a terminal error after that boundary, not an unlimited SDK/task
    # retry cycle. Existing failed objects are not silently requeued.
    assert worker.classify_task_error(error)[0] == 'failed'


def test_hostile_oci_correlation_metadata_is_not_exported():
    error = oci.exceptions.ServiceError(401, 'token=secret-code',
        {'opc-request-id': 'bearer=secret-request'}, 'secret-message',
        operation_name='https://example.invalid/p/secret-par')
    assert worker.oci_transfer_error_evidence(error) == dict(provider='OCI', http_status=401)
    assert worker.oci_transfer_error_evidence(RuntimeError('secret-message')) is None
