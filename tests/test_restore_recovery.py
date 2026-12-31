from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import select

from app import main as m, real_worker as worker, restore_recovery as recovery, wave_health
from test_restore_preparation import inventory, session


def test_interrupted_refresh_and_approved_multipart(inventory, monkeypatch):
    inv = inventory
    db, wave = inv.session, inv.wave
    run = m.DynamicPipelineRun(source_id=inv.source.id, status="SCHEDULED", scheduled_restores=True)
    db.add(run)
    db.flush()
    wave.pipeline_run_id = run.id
    wave.status = "RESTORE_DRAINING"
    inv.task.state = "CANCELLED"
    inv.add(4)
    inv.add(1, storage="STANDARD", start=4)
    objects = list(db.scalars(select(m.ObjectRecord).order_by(m.ObjectRecord.id)))
    for n, obj in enumerate(objects):
        obj.etag = "abc"
        if obj.storage_class == "STANDARD":
            obj.state = "RESTORED"
            db.add(m.TransferQueueItem(wave_id=wave.id, source_id=wave.source_id, object_id=obj.id,
                size_bytes=1, state="READY"))
            continue
        obj.state = "RESTORE_REQUESTED" if n else "WAVE_ASSIGNED"
        db.add(m.TransferQueueItem(wave_id=wave.id, source_id=wave.source_id, object_id=obj.id,
            size_bytes=1, state="CANCELLED", decision_reason=recovery.CHECK if n else recovery.APPROVED))
    objects[0].multipart_upload_id = "saved"
    objects[0].transfer_progress_bytes = 1
    db.commit()
    assert wave_health.collect(db)["waves"][wave.id]["missing_restore"]
    with pytest.raises(HTTPException):
        m.reprocess_preview(wave.id, db)
    recovery.recover(db)
    db.commit()
    recovery.recover(db)
    task = db.scalars(select(m.Task).where(m.Task.kind == "POLL_RESTORE")).one()
    task.state, task.worker_id = "RUNNING", worker.WORKER_ID
    db.commit()
    expired = 'ongoing-request="false", expiry-date="Thu, 31 Dec 2026 00:00:00 GMT"'
    from datetime import datetime, timezone
    monkeypatch.setattr(m, 'utcnow', lambda: datetime(2026,12,31,6,43,56,tzinfo=timezone.utc))
    responses = {objects[0].object_key: expired, objects[1].object_key: expired,
                 objects[2].object_key: 'ongoing-request="true"',
                 objects[3].object_key: 'ongoing-request="false", expiry-date="Fri, 01 Jan 2100 00:00:00 GMT"'}
    def head(**args):
        result = dict(ETag="abc", ContentLength=1, StorageClass="DEEP_ARCHIVE", VersionId=args.get("VersionId"))
        if args["Key"] in responses:
            result["Restore"] = responses[args["Key"]]
        return result
    clients = worker.aws_clients
    monkeypatch.setattr(worker, "aws_clients", lambda *a, **kw: (SimpleNamespace(head_object=head), None, None))
    worker.poll_restore(db, task, inv.settings)
    assert task.state == "READY" and not task.failure_count
    assert wave.poll_count == 1 and wave.availability_head_requests == 4 and wave.last_poll_at
    assert wave.last_availability_poll_objects == 4
    assert wave_health.collect(db)['recovery'][wave.id]['counts'] == {
        'EXPIRED': 2, 'IN_PROGRESS': 1, 'AVAILABLE': 1}
    assert objects[3].state == "RESTORED"
    with pytest.raises(HTTPException):
        m.reprocess_preview(wave.id, db)
    responses.clear()
    db.scalar(select(m.TransferQueueItem).where(m.TransferQueueItem.object_id == objects[2].id)).retry_at = None
    task.state = "RUNNING"
    db.commit()
    worker.poll_restore(db, task, inv.settings)
    assert task.state == "SUCCEEDED" and not inv.requests
    assert wave.status == "RESTORE_REAPPROVAL_REQUIRED"
    preview = m.reprocess_preview(wave.id, db)
    assert preview["affected_objects"] == 2 and preview["affected_bytes"] == 2
    with pytest.raises(HTTPException):
        m.reprocess_wave(wave.id, m.WaveReprocessRequest(approve_new_restore=True, restore_scope="old"), db)
    m.reprocess_wave(wave.id, m.WaveReprocessRequest(approve_new_restore=True,
        restore_scope=preview["restore_scope"]), db)
    db.expire_all()
    worker.reconcile_continuous_source_waves(db, inv.source)
    assert wave.status == "RESTORE_SCHEDULED"
    assert objects[0].multipart_upload_id == "saved" and objects[0].transfer_progress_bytes == 1
    assert [obj.state for obj in objects] == ["WAVE_ASSIGNED"] * 3 + ["RESTORED"] * 2
    assert not inv.requests
    monkeypatch.setattr(worker, "aws_clients", clients)
    submission = m.Task(wave_id=wave.id, kind="SUBMIT_BATCH_RESTORE", state="RUNNING", worker_id=worker.WORKER_ID)
    db.add(submission)
    db.commit()
    worker.submit_restore(db, submission, inv.settings)
    assert len(inv.requests) == 1
    assert set(db.scalars(select(m.RestoreObjectResult.object_id))) == {o.id for o in objects[:3]}
    assert objects[0].multipart_upload_id == "saved"


def test_ambiguous_oci_listing_never_discards_checkpoint():
    import oci
    denied = oci.exceptions.ServiceError(404, "NotAuthorizedOrNotFound", {}, "protected")
    assert not worker.multipart_upload_is_definitively_missing(denied)
    part = dict(partNumber=1, size=42, etag="tag")
    client = SimpleNamespace(list_multipart_upload_parts=lambda *a, **kw: SimpleNamespace(data=[part, part]))
    with pytest.raises(RuntimeError, match="Ambiguous"):
        worker.multipart_parts_on_oci(client, "ns", "bucket", "key", "upload")


def test_unknown_first_page_does_not_hide_later_archive(inventory):
    inv = inventory
    db, wave = inv.session, inv.wave
    wave.status = "RESTORE_REQUESTED"
    inv.task.kind = "POLL_RESTORE"
    inv.source.aws_connection.restore_poll_requests_per_second = 1
    inv.add(2)
    items = []
    for obj in db.scalars(select(m.ObjectRecord).order_by(m.ObjectRecord.id)):
        obj.state, obj.etag = "RESTORE_REQUESTED", "abc"
        items.append(m.TransferQueueItem(wave_id=wave.id, source_id=wave.source_id, object_id=obj.id,
            size_bytes=1, state="CANCELLED", decision_reason=recovery.CHECK))
    db.add_all(items)
    db.commit()
    for tag in ("different", "abc"):
        inv.task.state = "RUNNING"
        db.commit()
        s3 = SimpleNamespace(head_object=lambda **kw: dict(ETag=tag, VersionId=kw.get("VersionId"),
            ContentLength=1, StorageClass="DEEP_ARCHIVE"))
        recovery.poll(db, wave, inv.task, inv.settings, s3, lambda: None, worker)
        db.expire_all()
    assert items[0].retry_at and items[1].state == "REAPPROVAL_REQUIRED"
    assert inv.task.state == "READY" and not inv.requests
    with pytest.raises(HTTPException):
        m.reprocess_preview(wave.id, db)
    for n in (2, 3):
        items[0].retry_at = None
        inv.task.state = "RUNNING"
        db.commit()
        tag = "different"
        recovery.poll(db, wave, inv.task, inv.settings, s3, lambda: None, worker)
        db.expire_all()
        assert inv.task.state == ("READY" if n == 2 else "FAILED")
    assert not inv.task.failure_count and not inv.requests
    health = wave_health.collect(db)
    assert health['waves'][wave.id]['evidence_hold']
    assert health['recovery'][wave.id]['reasons'] == {'ETAG': 1}
    recovery.recover(db)
    assert not db.scalar(select(recovery.live(wave.id)))
    assert m.retry_restore_evidence(wave.id, db)['affected_objects'] == 1
    task = db.scalars(select(m.Task).where(m.Task.state == "READY")).one()
    task.state = 'RUNNING'
    tag = 'abc'
    db.commit()
    recovery.poll(db, wave, task, inv.settings, s3, lambda: None, worker)
    assert wave.restore_reapproval_required and not inv.requests
    assert wave.id not in wave_health.collect(db)['waves']
