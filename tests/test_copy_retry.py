"""Copy-only recovery against SQLite/PostgreSQL; no live cloud operations."""
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import timedelta
from types import SimpleNamespace

import oci
import pytest
from fastapi import HTTPException
from sqlalchemy import func, select

from app import copy_retry as retry, main, maintenance, real_worker as worker
from test_restored_transfer_priority import queued, session


def failed(session, **kwargs):
    source, wave, obj, item = queued(session, "copy-recovery", **kwargs)
    worker.mark_transfer_item_failed(session, item, obj, "OCI 401",
                                    evidence={"provider": "OCI", "http_status": 401})
    maintenance.locked_control(session.connection())
    session.commit()
    return source, wave, obj, item


def selection(session, wave):
    return retry.RetryRequest(confirmed=True, items=[row for row in retry.preview(session, wave.id)["items"] if row["eligible"]])


def test_unlock_preserves_history_pauses_and_checkpoint_without_restore(session):
    source, wave, obj, item = failed(session)
    source.continuous_transfer_drain_requested = True
    source.migration_project.status = "PAUSED"
    settings = main.runtime_settings(session)
    settings.continuous_transfer_drain_requested = True
    item.attempts = 13
    obj.multipart_upload_id, obj.multipart_parts_json = "checkpoint", '{"1":"etag"}'
    wave.batch_job_id = "existing-aws-job"
    session.commit()
    prior_error = retry.details(item)["last_transfer_error"]
    result = retry.retry(session, wave.id, selection(session, wave), actor="operator")
    assert result["requeued"] == 1 and result["restore_submitted"] is False
    assert item.state == "MULTIPART_RESUME" and obj.state == "RESTORED" and item.attempts == 13
    assert obj.multipart_upload_id == "checkpoint" and obj.multipart_parts_json == '{"1":"etag"}'
    assert wave.batch_job_id == "existing-aws-job"
    assert source.continuous_transfer_drain_requested and settings.continuous_transfer_drain_requested
    assert source.migration_project.status == "PAUSED"
    assert retry.details(item)["last_transfer_error"] == prior_error
    assert retry.policy(item)["manual_cycles"] == 1
    assert session.scalar(select(func.count()).select_from(main.RestoreAttempt)) == 0
    assert session.scalar(select(func.count()).select_from(main.Task)) == 0
    assert session.scalar(select(main.Event.kind)) == "SELECTIVE_COPY_RETRY_APPROVED"


@pytest.mark.parametrize("change", ["state", "delivery", "revision", "expired", "unknown-expiry", "lease", "pause", "reapproval", "archived"])
def test_changed_selection_is_rejected_atomically(session, change):
    source, wave, obj, item = failed(session, restored=True, expires=True)
    obj.restore_expires_at = item.restore_expires_at
    session.commit()
    payload = selection(session, wave)
    if change == "state": item.state = "READY"
    elif change == "delivery": obj.transferred_at = main.utcnow()
    elif change == "revision": obj.is_current_revision = False
    elif change == "expired": obj.restore_expires_at = main.utcnow() - timedelta(seconds=1)
    elif change == "unknown-expiry": obj.restore_expires_at = None
    elif change == "lease": item.lease_owner = "worker"
    elif change == "pause": wave.status = "PAUSED"
    elif change == "reapproval": wave.restore_reapproval_required = True
    else: source.archived_at = main.utcnow()
    session.commit()
    with pytest.raises(HTTPException) as error:
        retry.retry(session, wave.id, payload, actor="operator")
    assert error.value.status_code == 409
    session.rollback()
    assert obj.state == "FAILED" and not session.scalar(select(main.Event.id))


def test_confirmation_maintenance_and_duplicate_post(session):
    _, wave, obj, item = failed(session)
    payload = selection(session, wave)
    payload.confirmed = False
    with pytest.raises(HTTPException, match="Confirme"):
        retry.retry(session, wave.id, payload, actor="operator")
    payload.confirmed = True
    session.execute(maintenance.control.update().values(active=True, state="QUIESCENT")); session.commit()
    with pytest.raises(HTTPException) as error:
        retry.retry(session, wave.id, payload, actor="operator")
    assert error.value.status_code == 423 and item.state == "FAILED"
    session.rollback()
    session.execute(maintenance.control.update().values(active=False, state="NORMAL")); session.commit()
    retry.retry(session, wave.id, payload, actor="operator")
    with pytest.raises(HTTPException) as error:
        retry.retry(session, wave.id, payload, actor="operator")
    assert error.value.status_code == 409
    session.rollback()
    assert item.state == "READY" and obj.state == "RESTORED"


def test_pagination_and_selectivity(session):
    source, wave, obj, item = failed(session)
    for index in range(102):
        extra = main.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=f"extra-{index}",
                                  size_bytes=1, storage_class="STANDARD", state="FAILED")
        session.add(extra); session.flush()
        session.add(main.TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=extra.id,
                                           size_bytes=1, state="FAILED"))
    session.commit()
    page = retry.preview(session, wave.id)
    assert len(page["items"]) == 100 and page["next_after_id"]
    next_page = retry.preview(session, wave.id, page["next_after_id"])
    assert len(next_page["items"]) == 3 and next_page["next_after_id"] is None
    retry.retry(session, wave.id, retry.RetryRequest(confirmed=True, items=[page["items"][0]]), actor="operator")
    assert item.state == "READY"
    assert session.scalar(select(func.count()).select_from(main.TransferQueueItem).where(main.TransferQueueItem.state == "FAILED")) == 102


def test_bulk_pages_over_thousand_items_with_fixed_upper_bound(session):
    source, wave, obj, item = failed(session)
    objects=[main.ObjectRecord(source_id=source.id,wave_id=wave.id,object_key=f'bulk-{index}',
        size_bytes=1,storage_class='STANDARD',state='FAILED') for index in range(1005)]
    session.add_all(objects);session.flush()
    session.add_all([main.TransferQueueItem(source_id=source.id,wave_id=wave.id,object_id=obj.id,
        size_bytes=1,state='FAILED') for obj in objects]);session.commit()
    first=retry.preview(session,wave.id);upper=first['upper_bound_id']
    late=main.ObjectRecord(source_id=source.id,wave_id=wave.id,object_key='late',size_bytes=1,
        storage_class='STANDARD',state='FAILED')
    session.add(late);session.flush()
    late_item=main.TransferQueueItem(source_id=source.id,wave_id=wave.id,object_id=late.id,size_bytes=1,state='FAILED')
    session.add(late_item);session.commit()
    total=0;after=0
    while True:
        page=retry.preview(session,wave.id,after,upper)
        assert page['upper_bound_id']==upper and len(page['items'])<=100
        eligible=[row for row in page['items'] if row['eligible']]
        if eligible:
            total+=retry.retry(session,wave.id,retry.RetryRequest(confirmed=True,items=eligible),actor='operator')['requeued']
        if page['next_after_id'] is None:break
        after=page['next_after_id']
    assert total==1006 and late_item.state=='FAILED'
    assert session.scalar(select(func.count()).select_from(main.RestoreAttempt))==0


def test_three_durable_401_retries_then_block_and_manual_new_cycle(session, monkeypatch):
    _, wave, obj, item = failed(session)
    now = main.utcnow()
    monkeypatch.setattr(worker, "utcnow", lambda: now)
    error = oci.exceptions.ServiceError(401, "NotAuthenticated", {}, "secret")
    for number, seconds in enumerate((60, 300, 900, None), 1):
        item.state, obj.state = "LEASED", "TRANSFERRING"
        item.lease_token, item.lease_owner = "token", "worker"
        assert worker.schedule_oci_auth_copy_retry(session, item, obj, error)
        session.commit(); session.expire_all()
        assert retry.policy(item)["oci_401_failures"] == number
        assert "secret" not in item.priority_details_json
        if seconds:
            assert item.state == "RETRY_WAIT" and obj.state == "RESTORED"
            assert retry.aware(item.retry_at) == now + timedelta(seconds=seconds)
            assert item.lease_token is None and item.lease_owner is None
            main.refresh_transfer_queue_priorities(session, item.source_id)
            session.commit(); session.expire_all()
            assert retry.policy(item)["oci_401_failures"] == number
        else:
            assert item.state == "FAILED" and obj.state == "FAILED" and item.retry_at is None
    retry.retry(session, wave.id, selection(session, wave), actor="operator")
    assert retry.policy(item)["oci_401_failures"] == 0
    assert worker.schedule_oci_auth_copy_retry(session, item, obj, error)
    assert retry.policy(item)["oci_401_failures"] == 1


@pytest.mark.parametrize("error", [oci.exceptions.ServiceError(403, "AccessDenied", {}, "secret"),
                                   RuntimeError("checksum mismatch"), ConnectionError("timeout")])
def test_automatic_policy_does_not_expand_to_403_integrity_or_other_errors(session, error):
    _, _, obj, item = failed(session)
    assert not worker.schedule_oci_auth_copy_retry(session, item, obj, error)
    assert item.state == "FAILED" and not retry.policy(item)


@pytest.mark.parametrize("expiry", ["expired", "unknown", "valid"])
def test_auto_retry_does_not_renew_restore(session, expiry):
    _, _, obj, item = failed(session, restored=True, expires=True)
    obj.restore_expires_at = (main.utcnow() + timedelta(days=1) if expiry == "valid" else
                             main.utcnow() - timedelta(seconds=1) if expiry == "expired" else None)
    assert worker.schedule_oci_auth_copy_retry(session, item, obj, oci.exceptions.ServiceError(401, "NotAuthenticated", {}, "secret"))
    assert item.state == ("RETRY_WAIT" if expiry == "valid" else "FAILED")
    assert session.scalar(select(func.count()).select_from(main.RestoreAttempt)) == 0


def test_two_operators_do_not_unlock_twice(session):
    if session.bind.dialect.name != "postgresql": pytest.skip("PostgreSQL row-lock contract")
    from sqlalchemy.orm import sessionmaker
    _, wave, _, item = failed(session)
    wave_id, item_id, payload = wave.id, item.id, selection(session, wave)
    session.commit()
    factory = sessionmaker(bind=session.bind, expire_on_commit=False)
    def unlock(_):
        with factory() as local:
            try: return retry.retry(local, wave_id, payload, actor="operator")["requeued"]
            except HTTPException as error: return error.status_code
    with ThreadPoolExecutor(max_workers=2) as pool: results = list(pool.map(unlock, range(2)))
    assert sorted(results) == [1, 409]
    session.expire_all()
    assert session.get(main.TransferQueueItem, item_id).state == "READY"
    assert session.scalar(select(func.count()).select_from(main.Event)) == 1


def test_real_dispatch_retries_then_blocks_only_401_item(session, monkeypatch):
    source, wave, obj, item = queued(session, "auth-loop")
    _, _, healthy, healthy_item = queued(session, "healthy-loop", source=source)
    retry.save_policy(healthy_item, dict(protocol=1, oci_401_failures=2))
    settings, pending = main.runtime_settings(session), {}
    settings.continuous_transfer_batch_max_objects = 3
    class Executor:
        def __init__(self, **kwargs): pass
        def __enter__(self): return self
        def __exit__(self, *_): assert not pending
        def submit(self, _fn, _s3, _ns, _bucket, _dest, object_id, *_):
            future = Future(); pending[future] = object_id
            return future
    def complete(futures, **_):
        future = next(iter(futures)); object_id = pending.pop(future)
        if object_id == obj.id: future.set_exception(oci.exceptions.ServiceError(401, "NotAuthenticated", {}, "secret"))
        else:
            done = session.get(main.ObjectRecord, object_id)
            done.state, done.transferred_at = "TRANSFERRED", main.utcnow()
            session.commit(); future.set_result(None)
        return {future}, set(futures) - {future}
    allocation = dict(target=3, effective_worker_cap=3, observed_lane_mbps=0, observed_per_raiju_mbps=0,
        host_capacity_factor=1, host_capacity_reason="test", marginal_gain_mbps=0, reason="test")
    monkeypatch.setattr(worker, "ThreadPoolExecutor", Executor)
    monkeypatch.setattr(worker, "wait", complete)
    monkeypatch.setattr(worker, "worker_pause_requested", lambda: False)
    monkeypatch.setattr(worker, "aws_clients", lambda *_: (None, None, None))
    monkeypatch.setattr(worker, "read_oci_runtime_config", lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, "InstancePrincipalsSecurityTokenSigner", lambda: None)
    monkeypatch.setattr(worker, "resolve_object_storage_namespace", lambda *_: ("test", None))
    monkeypatch.setattr(worker, "_continuous_raiju_worker_count", lambda *_a, **_k: dict(allocation))
    monkeypatch.setattr(worker, "_continuous_aggregate_rate_sample", lambda *_a, **_k: (0, False))
    monkeypatch.setattr(worker, "_continuous_operational_ceiling_mbps", lambda *_a, **_k: (100, 0))
    monkeypatch.setattr(worker, "_raiju_host_capacity", lambda *_: SimpleNamespace(effective_cap=3, factor=1, reason="test"))
    monkeypatch.setattr(worker.LaneConcurrencyController, "desired_workers", lambda *_a, **_k: (3, None))
    for failure in range(1, 5):
        if failure > 1: item.retry_at = main.utcnow() - timedelta(seconds=1)
        task = main.Task(wave_id=wave.id, kind="TRANSFER_CONTINUOUS", state="RUNNING", worker_id=worker.WORKER_ID, attempts=1)
        session.add(task); session.commit()
        worker.transfer_continuous(session, task, settings)
        session.expire_all()
        assert retry.policy(item)["oci_401_failures"] == failure
        assert item.state == ("RETRY_WAIT" if failure < 4 else "FAILED")
        assert healthy_item.state == "TRANSFERRED"
        assert retry.policy(healthy_item)["oci_401_failures"] == 0
        assert not session.scalar(select(main.TransferQueueItem.id).where(main.TransferQueueItem.state == "LEASED"))
