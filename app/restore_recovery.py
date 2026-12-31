"""Repair interrupted, object-scoped evidence checks without submitting restores."""
import json
import time
from collections import Counter
from datetime import timedelta
from hashlib import sha256

from fastapi import HTTPException
from sqlalchemy import and_, func, or_, select

from app import main as m

Q, O, W, T = m.TransferQueueItem, m.ObjectRecord, m.Wave, m.Task
CHECK = "Awaiting authoritative HeadObject evidence refresh"
APPROVED = "Awaiting availability after approved selective restore reprocessing"
CONFIRMED = "Previously approved archive confirmed by HeadObject"
ARCHIVED = "HeadObject confirmed archive; explicit restore approval required"
ACTIVE = ("RESTORE_REQUESTED", "RESTORING", "RESTORE_DRAINING", "TRANSFER_DRAINING",
          "RESTORE_REAPPROVAL_REQUIRED", "RESTORE_SCHEDULED")
PENDING = ("RESTORE_REQUESTED", "RESTORE_REQUEST_ACCEPTED", "RESTORING")
LIMIT = 3
HOLD = "RESTORE_EVIDENCE_UNVERIFIED:"
SUMMARY = "RESTORE_EVIDENCE_PAGE"


def retry_held(db, wave):
    """Resume only the last evidence hold. Never change the approved selection."""
    last = db.scalar(select(T).where(T.wave_id == wave.id, T.kind == "POLL_RESTORE")
                     .order_by(T.id.desc()).limit(1))
    if not last or last.state != "FAILED" or not (last.error or "").startswith(HOLD):
        return None
    db.refresh(wave, with_for_update=True)
    if (wave.status != "RESTORE_REQUESTED" or wave.restore_reapproval_required
            or wave.source.archived_at or wave.source.status == "PAUSED"
            or db.scalar(select(live(wave.id)))):
        changed()
    count = db.scalar(pending(wave.id).with_only_columns(func.count(Q.id)))
    if not count:
        changed()
    db.add(T(wave_id=wave.id, kind="POLL_RESTORE"))
    m.record_event(db, "RESTORE_EVIDENCE_RESUMED", "Operator requested new evidence checks only.",
                   source_id=wave.source_id, wave_id=wave.id)
    db.commit()
    return {"wave_id": wave.id, "status": wave.status, "affected_objects": count}


def members(wid):
    return select(Q, O).join(O, O.id == Q.object_id).where(
        Q.wave_id == wid, O.wave_id == wid, Q.source_id == O.source_id,
        O.storage_class.in_(("GLACIER", "DEEP_ARCHIVE")),
        O.state.in_((*PENDING, "WAVE_ASSIGNED", "RESTORED")))


def pending(wid):
    return members(wid).where(or_(
        and_(Q.state == "CANCELLED", Q.decision_reason == CHECK),
        and_(Q.state == "CANCELLED", Q.decision_reason == APPROVED, O.state == "WAVE_ASSIGNED"),
        and_(Q.state == "REAPPROVAL_REQUIRED", Q.decision_reason.is_distinct_from(ARCHIVED)),
        and_(Q.state.in_(("AVAILABLE", "READY", "RETRY_WAIT", "MULTIPART_RESUME")),
             Q.restore_expires_at <= m.utcnow())))


def approved(wid):
    return members(wid).where(Q.state == "CANCELLED", Q.decision_reason.in_((APPROVED, CONFIRMED)),
                              O.state == "WAVE_ASSIGNED")


def exists(query):
    return query.with_only_columns(Q.id).exists()


def live(wid):
    return select(T.id).where(T.wave_id == wid, T.state.in_(("RUNNING", "READY", "PAUSED")),
        T.kind.in_(("POLL_RESTORE", "SUBMIT_BATCH_RESTORE", "PREPARE_STANDARD"))).exists()


def missing():
    return select(W.id).where(W.status.in_(ACTIVE), ~live(W.id),
        or_(exists(pending(W.id)),
            and_(W.status.in_(("RESTORE_REQUESTED", "RESTORE_DRAINING", "RESTORING")),
                 select(O.id).where(O.wave_id == W.id, O.state.in_(PENDING)).exists()),
            and_(W.status.not_in(("RESTORE_SCHEDULED", "RESTORE_REAPPROVAL_REQUIRED")), exists(approved(W.id)))))


def recover(db):
    """Only resume our own evidence workflow, never infer approval from status."""
    from app import maintenance
    last_poll = select(T.state).where(T.wave_id == W.id, T.kind == "POLL_RESTORE").order_by(
        T.id.desc()).limit(1).scalar_subquery()
    candidates = select(W).join(m.Source).where(
        W.status.in_(ACTIVE), m.Source.archived_at.is_(None), ~live(W.id),
        ~select(m.MigrationProject.id).where(m.MigrationProject.id == m.Source.migration_project_id,
            m.MigrationProject.status == "PAUSED").exists(),
        last_poll.is_distinct_from("FAILED"),
        ~m.express_priority.requires_window(W.id),
        or_(exists(pending(W.id)), and_(W.status.in_(("RESTORE_DRAINING", "TRANSFER_DRAINING", "RESTORING")),
            W.batch_job_id.is_(None), exists(approved(W.id)))))
    if not db.scalar(candidates.with_only_columns(W.id).limit(1)):
        return
    if maintenance.locked_control(db.connection(), shared=True)["active"]:
        return
    for wave in db.scalars(candidates.order_by(W.id).limit(8).with_for_update(of=W, skip_locked=True)
                           .execution_options(populate_existing=True)):
        if db.scalar(select(live(wave.id))):
            continue
        if db.scalar(select(exists(pending(wave.id)))):
            wave.status = "RESTORE_REQUESTED"
            wave.restore_reapproval_required = False
            db.add(T(wave_id=wave.id, kind="POLL_RESTORE"))
            m.record_event(db, "RESTORE_EVIDENCE_RESUMED", "Resumed S3 evidence checks without submission.",
                           source_id=wave.source_id, wave_id=wave.id)
        elif not wave.restore_reapproval_required and wave.pipeline_run_id and db.scalar(
                select(exists(approved(wave.id)))):
            wave.status = "RESTORE_SCHEDULED"


def guard(db, wave):
    unapproved = select(O.id).where(O.wave_id == wave.id, O.state == "WAVE_ASSIGNED",
        ~select(Q.id).where(Q.wave_id == wave.id, Q.object_id == O.id,
            Q.state == "CANCELLED", Q.decision_reason == CONFIRMED).exists()).limit(1)
    if (db.scalar(select(exists(pending(wave.id))))
            or (wave.restore_reapproval_required and db.scalar(unapproved))
            or (not wave.restore_reapproval_required and db.scalar(select(exists(approved(wave.id)))))):
        raise HTTPException(409, "Restore recovery pending", headers={"X-Raijin-Error-Code": "RESTORE_PENDING"})


def scoped_rows(query):
    return query.with_only_columns(O.id, O.size_bytes, O.version_id, O.etag, O.object_key,
                                   O.storage_class, O.is_current_revision)


def scope(wave):
    return sha256(repr((wave.id, wave.source_id, wave.restore_days, wave.restore_tier,
                        wave.source.s3_bucket, wave.source.aws_region)).encode())


def changed():
    raise HTTPException(409, "Restore approval scope changed", headers={"X-Raijin-Error-Code": "RESTORE_CHANGED"})


def poll(db, wave, task, settings, client, checkpoint, worker):
    """A short page per lease. Never use a Batch receipt as availability proof."""
    from app.express_import_restore import observe
    limit = max(1, min(50, wave.source.aws_connection.restore_poll_requests_per_second or 10))
    def due():
        return pending(wave.id).where(or_(Q.retry_at.is_(None), Q.retry_at <= m.utcnow(),
            Q.state != "CANCELLED"))
    rows = list(db.execute(due().order_by(Q.id).limit(limit)))
    started = time.monotonic()
    results = []
    for item, obj in rows:
        checkpoint()
        if not obj.is_current_revision or obj.source_id != wave.source_id:
            raise ValueError("Restore evidence revision changed")
        results.append((item.id, obj.id, obj.object_key, obj.version_id, obj.etag, obj.size_bytes,
                        observe(client, wave.source, obj, m.utcnow())))
    elapsed = time.monotonic() - started
    db.refresh(task, with_for_update=True)
    db.refresh(wave, with_for_update=True)
    checkpoint()
    counts, reasons = Counter(), Counter()
    hold = None
    for qid, oid, key, version, tag, size, evidence in results:
        pair = db.execute(pending(wave.id).where(Q.id == qid, O.id == oid, O.object_key == key,
            O.version_id == version, O.etag == tag, O.size_bytes == size, O.is_current_revision.is_(True))
            .with_for_update().execution_options(populate_existing=True)).first()
        if not pair:
            counts["STALE"] += 1
            continue
        item, obj = pair
        counts[evidence.state] += 1
        details = json.loads(item.priority_details_json or "{}")
        previous = details.get("restore_evidence") or {}
        retries = 0
        if evidence.state == "UNVERIFIED":
            reason = evidence.reason or "RESPONSE"
            reasons[reason] += 1
            retries = 1 + (previous.get("retries", 0) if previous.get("task") == task.id else 0)
            if retries >= LIMIT:
                hold = f"{HOLD}{reason}:{obj.id}"
        details["restore_evidence"] = dict(task=task.id, state=evidence.state, reason=evidence.reason,
            retries=retries, observed_at=m.utcnow().isoformat(),
            expires_at=evidence.expires_at.isoformat() if evidence.expires_at else None)
        item.priority_details_json = json.dumps(details, sort_keys=True)
        if evidence.state == "AVAILABLE":
            obj.state, obj.restored_at, obj.restore_expires_at = "RESTORED", m.utcnow(), evidence.expires_at
            item.state, item.decision_reason, item.retry_at = "CANCELLED", "Availability confirmed by HeadObject", None
        elif evidence.state in ("ARCHIVED", "EXPIRED") and item.decision_reason == APPROVED and obj.state == "WAVE_ASSIGNED":
            item.decision_reason, item.retry_at = CONFIRMED, None
        elif evidence.state in ("ARCHIVED", "EXPIRED"):
            obj.state, item.state, item.decision_reason = "RESTORE_REQUESTED", "REAPPROVAL_REQUIRED", ARCHIVED
            item.retry_at = None
        else:
            if item.decision_reason != APPROVED:
                obj.state, item.state, item.decision_reason = "RESTORE_REQUESTED", "CANCELLED", CHECK
            item.retry_at = None if retries >= LIMIT else m.utcnow() + timedelta(minutes=5)
    if results:
        wave.last_poll_at, wave.poll_count = m.utcnow(), (wave.poll_count or 0) + 1
        worker.persist_restore_poll_metrics(wave, dict(requests=len(results), elapsed_seconds=elapsed))
        m.record_event(db, SUMMARY, json.dumps(dict(task=task.id, counts=counts, reasons=reasons,
            held=hold), sort_keys=True), source_id=wave.source_id, wave_id=wave.id)
    if hold:
        # Do not mark the historical AWS job failed or spend another restore.
        task.state, task.lease_expires_at, task.error = "FAILED", None, hold
        db.commit()
        return
    db.flush()
    if db.scalar(select(exists(pending(wave.id)))):
        worker.schedule_restore_check(db, task, 1 if db.scalar(select(exists(due()))) else 300)
        return
    wave.restore_reapproval_detected_at = wave.restore_reapproval_reason = None
    if db.scalar(select(Q.id).where(Q.wave_id == wave.id, Q.state == "REAPPROVAL_REQUIRED").limit(1)):
        wave.status, wave.restore_reapproval_required = "RESTORE_REAPPROVAL_REQUIRED", True
        wave.restore_reapproval_reason = ARCHIVED
        wave.restore_reapproval_detected_at = m.utcnow()
    elif db.scalar(select(exists(approved(wave.id)))):
        wave.status = "RESTORE_SCHEDULED"
    elif db.scalar(select(O.id).where(O.wave_id == wave.id, O.state.in_(PENDING)).limit(1)):
        worker.schedule_restore_check(db, task, 1)
        return
    else:
        wave.status = "RESTORED"
    release = wave.transfer_release_policy == "AS_OBJECTS_AVAILABLE" or wave.status == "RESTORED"
    if release and worker.enqueue_available_transfer_objects(db, wave, m.utcnow()):
        worker.ensure_transfer_task(db, wave, settings)
    worker.succeed(db, task)
