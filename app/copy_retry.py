"""Bounded, durable copy-only recovery; never submits a restore or unpauses work."""
from datetime import datetime, timezone
import hashlib
import json

from fastapi import HTTPException
from pydantic import BaseModel, Field, StrictBool
from sqlalchemy import select

PAGE_SIZE = 100
OCI_AUTH_DELAYS = (60, 300, 900)
COPY_WAVE_STATES = {"RESTORED", "TRANSFERRING", "TRANSFER_DRAINING", "TRANSFERRED_WITH_ERRORS", "FAILED"}


class Selection(BaseModel):
    queue_item_id: int = Field(gt=0)
    fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")


class RetryRequest(BaseModel):
    confirmed: StrictBool = False
    items: list[Selection] = Field(min_length=1, max_length=PAGE_SIZE)


def details(item):
    try:
        value = json.loads(item.priority_details_json or "{}")
    except (TypeError, ValueError):
        value = {}
    return value if isinstance(value, dict) else {}


def policy(item):
    value = details(item).get("copy_retry", {})
    return value if isinstance(value, dict) else {}


def save_policy(item, value):
    current = details(item)
    current["copy_retry"] = value
    item.priority_details_json = json.dumps(current, sort_keys=True)


def aware(value):
    return value.replace(tzinfo=timezone.utc) if value and value.tzinfo is None else value


def availability_block(item, obj, now):
    from app import main as m
    if obj.transferred_at or item.transferred_at or obj.delivery_integrity_status or obj.delivery_integrity_verified_at:
        return "Há evidência de entrega/integridade; revise antes de repetir a cópia."
    if not obj.is_current_revision or obj.wave_id != item.wave_id or obj.source_id != item.source_id:
        return "Revisão ou vínculo do objeto mudou."
    if m.object_requires_restore(obj):
        if not obj.restored_at or not obj.restore_expires_at:
            return "Restore sem evidência de validade; atualize a evidência separadamente."
        expiry = min(aware(obj.restore_expires_at), aware(item.restore_expires_at or obj.restore_expires_at))
        if expiry <= aware(now):
            return "Cópia restaurada expirada; esta ação não solicita novo restore."
    return None


def fingerprint(item, obj, wave):
    # Optimistic fence only, not authorization. Eligibility is rechecked under locks.
    value = [[getattr(item, name) for name in (
        "id", "source_id", "wave_id", "object_id", "state", "updated_at", "attempts",
        "lease_token", "lease_owner", "lease_expires_at", "restore_expires_at", "transferred_at")],
        [getattr(obj, name) for name in (
            "id", "source_id", "wave_id", "state", "is_current_revision", "size_bytes", "etag", "version_id",
            "storage_class", "archive_status", "restored_at", "restore_expires_at", "transferred_at",
            "delivery_integrity_status", "delivery_integrity_verified_at", "integrity_verified_at",
            "multipart_upload_id", "multipart_updated_at", "transfer_progress_at")],
        [wave.id, wave.source_id, wave.status, wave.batch_job_id]]
    def encode(value):
        return aware(value).isoformat() if isinstance(value, datetime) else str(value)
    return hashlib.sha256(json.dumps(value, default=encode, sort_keys=True).encode()).hexdigest()


def blocked(item, obj, wave, source, now):
    if source.archived_at or wave.restore_reapproval_required or wave.status not in COPY_WAVE_STATES:
        return "Wave pausada, histórica ou fora da etapa de cópia; revise separadamente."
    if item.source_id != source.id or item.wave_id != wave.id:
        return "Vínculo da fila mudou."
    if item.state != "FAILED" or obj.state != "FAILED":
        return "O item não está mais bloqueado por falha de cópia."
    if item.lease_token or item.lease_owner or item.lease_expires_at:
        return "O item ainda possui reserva de execução."
    return availability_block(item, obj, now)


def preview(session, wave_id, after_id=0, until_id=None):
    from app import main as m
    wave = m.wave_or_404(session, wave_id)
    source = m.source_or_404(session, wave.source_id)
    if until_id is None:
        until_id = session.scalar(select(m.TransferQueueItem.id).where(
            m.TransferQueueItem.wave_id == wave.id, m.TransferQueueItem.state == 'FAILED'
        ).order_by(m.TransferQueueItem.id.desc()).limit(1)) or 0
    rows = list(session.execute(select(m.TransferQueueItem, m.ObjectRecord).join(
        m.ObjectRecord, m.ObjectRecord.id == m.TransferQueueItem.object_id
    ).where(m.TransferQueueItem.wave_id == wave.id, m.TransferQueueItem.state == "FAILED",
            m.TransferQueueItem.id > after_id, m.TransferQueueItem.id <= until_id)
            .order_by(m.TransferQueueItem.id).limit(PAGE_SIZE + 1)))
    items, now = [], m.utcnow()
    for item, obj in rows[:PAGE_SIZE]:
        reason, recovery = blocked(item, obj, wave, source, now), policy(item)
        items.append(dict(queue_item_id=item.id, object_id=obj.id, size_bytes=obj.size_bytes,
                          storage_class=obj.storage_class, eligible=reason is None, blocked_reason=reason,
                          fingerprint=fingerprint(item, obj, wave),
                          oci_401_failures=recovery.get("oci_401_failures", 0)))
    return dict(wave_id=wave.id, items=items, next_after_id=items[-1]["queue_item_id"] if len(rows) > PAGE_SIZE else None,
                page_size=PAGE_SIZE, upper_bound_id=until_id, auto_retry_delays_seconds=list(OCI_AUTH_DELAYS))


def retry(session, wave_id, payload, *, actor):
    from app import main as m, maintenance
    if not payload.confirmed:
        raise HTTPException(409, "Confirme que a causa foi corrigida antes de desbloquear a cópia.")
    selected = {item.queue_item_id: item.fingerprint for item in payload.items}
    if len(selected) != len(payload.items):
        raise HTTPException(422, "Seleção contém itens duplicados.")
    m.bound_operational_read(session)
    control = maintenance.locked_control(session.connection(), shared=True)
    if control["active"] or control["state"] != "NORMAL":
        raise HTTPException(423, "Encerre a manutenção antes de desbloquear cópias.")
    initial = m.wave_or_404(session, wave_id)
    source = session.scalar(select(m.Source).where(m.Source.id == initial.source_id)
                            .with_for_update().execution_options(populate_existing=True))
    wave = session.scalar(select(m.Wave).where(m.Wave.id == wave_id)
                          .with_for_update().execution_options(populate_existing=True))
    rows = list(session.execute(select(m.TransferQueueItem, m.ObjectRecord).join(
        m.ObjectRecord, m.ObjectRecord.id == m.TransferQueueItem.object_id
    ).where(m.TransferQueueItem.id.in_(selected), m.TransferQueueItem.wave_id == wave.id)
      .order_by(m.TransferQueueItem.id).with_for_update(of=[m.TransferQueueItem, m.ObjectRecord])
      .execution_options(populate_existing=True)))
    if len(rows) != len(selected):
        raise HTTPException(409, "Seleção mudou. Atualize a prévia; nenhum item foi desbloqueado.")
    now = m.utcnow()
    for item, obj in rows:
        reason = blocked(item, obj, wave, source, now)
        if reason or fingerprint(item, obj, wave) != selected[item.id]:
            raise HTTPException(409, reason or "Seleção mudou. Atualize a prévia; nenhum item foi desbloqueado.")
    if session.scalar(select(m.Task.id).where(m.Task.wave_id == wave.id,
            m.Task.kind != "TRANSFER_CONTINUOUS", m.Task.state.in_(["READY", "RUNNING"])).limit(1)):
        raise HTTPException(409, "Há tarefa de restore/controle nesta wave; aguarde antes de desbloquear.")
    for item, obj in rows:
        old = policy(item)
        save_policy(item, dict(protocol=1, oci_401_failures=0,
                              manual_cycles=int(old.get("manual_cycles", 0)) + 1,
                              last_manual_at=now.isoformat(), actor=str(actor)))
        obj.state, obj.integrity_error = "RESTORED", None
        item.state = "MULTIPART_RESUME" if obj.multipart_upload_id else "READY"
        item.retry_at, item.available_at, item.updated_at = None, now, now
        item.decision_reason = "Operator approved copy-only retry after correction; no new restore"
        if item.state == "MULTIPART_RESUME":
            from app.transfer_retry_report import remember_resume
            remember_resume(item, "OPERATOR_RETRY")
    if wave.status in {"FAILED", "TRANSFERRED_WITH_ERRORS"}:
        wave.status = "TRANSFER_DRAINING"
    m.record_event(session, "SELECTIVE_COPY_RETRY_APPROVED",
                   f"Actor {actor}: copy-only retry approved for queue IDs {sorted(selected)}; no new restore; pauses preserved",
                   source_id=source.id, wave_id=wave.id)
    session.commit()
    return dict(wave_id=wave.id, requeued=len(rows), restore_submitted=False, pauses_preserved=True)
