"""Generate historical pilot state for regression tests. Never mounted by FastAPI."""
from fastapi import HTTPException, Request as FastAPIRequest
from sqlalchemy.orm import Session
from app.main import console_principal, ConsoleRole, express_priority
import legacy_dispatch as express_dispatch_control
import legacy_preparation as express_authorization


def install(monkeypatch):
    """Reproduce pre-178 data in isolated test databases."""
    from app import express_authorization as auth, express_dispatch_control as dispatch, incremental_pipeline
    monkeypatch.setattr(auth, 'active_scope', express_authorization.active_scope)
    for name in ('artifact', 'paused_checkpoint'):
        monkeypatch.setattr(dispatch, name, getattr(express_dispatch_control, name), raising=False)
    monkeypatch.setattr(dispatch, 'active_window', lambda *a, **kw: express_dispatch_control.active_window(*a, **kw))
    monkeypatch.setattr(incremental_pipeline, 'record_materialization', record_file)
    install_pause(monkeypatch)


def install_pause(monkeypatch):
    from app import main, express_dispatch_control as dispatch
    monkeypatch.setattr(main, '_resume_express_checkpoint', resume_single)
    monkeypatch.setattr(dispatch, 'artifact', express_dispatch_control.artifact)


def resume_single(session, wave, stage):
    from sqlalchemy import select, and_
    from app.main import (express_window_reservation_table, Task, TaskState, TransferQueueItem,
                          utcnow, _express_wave_held)
    batch = express_dispatch_control.artifact(session)
    if (wave.status != "PAUSED" or not batch or not batch.matches(session, required_wave_id=wave.id)
            or session.scalar(select(express_window_reservation_table.c.id).limit(1))):
        _express_wave_held()
    checkpoint = session.scalar(select(express_dispatch_control.paused_checkpoint(batch, wave.id)))
    items = session.scalars(select(TransferQueueItem).where(
        TransferQueueItem.wave_id == wave.id).limit(2).execution_options(populate_existing=True)).all()
    if len(items) > 1:
        _express_wave_held()
    item = items[0] if items else None
    if checkpoint == "DELIVERY_RECORDED":
        # A final commit already in flight at pause can still settle.
        wave.status = "COMPLETED"
    elif checkpoint != "READY":
        _express_wave_held()
    elif stage == "RESTORE_SCHEDULED":
        # An interrupted Sei cannot park its own task after a crash. Let
        # normal lease recovery reclaim it, without changing its owner here.
        expired = and_(Task.state == TaskState.RUNNING, Task.lease_expires_at.is_not(None),
                       Task.lease_expires_at < utcnow())
        if item or session.scalar(select(Task.id).where(
                Task.wave_id == wave.id, Task.kind == "PREPARE_STANDARD",
                Task.state != TaskState.READY, ~expired).limit(1)):
            _express_wave_held()
        wave.status = stage
    elif (not item or item.state not in ("READY", "RETRY_WAIT", "MULTIPART_RESUME")
          or item.lease_token or item.lease_owner or item.lease_expires_at
          or item.project_id != batch.project_id or item.source_id != batch.source_id
          or not session.scalar(select(TransferQueueItem.id).where(
              TransferQueueItem.id == item.id, express_priority.scoped_multipart(TransferQueueItem)))):
        _express_wave_held()
    else:
        wave.status = stage


def record_file(session, scope, job_id):
    express_dispatch_control.freeze_file(session, scope, job_id, scope.verify_materialization(session, job_id))

def manage_express_dispatch(source_id: int, action: str, payload: dict, request: FastAPIRequest,
                            session: Session) -> dict:
    from sqlalchemy.exc import SQLAlchemyError
    principal = console_principal(request)
    if principal["role"] != ConsoleRole.ADMIN:
        raise HTTPException(403, "EXPRESS_ADMIN_REQUIRED")
    if action not in ("authorize", "revoke"):
        raise HTTPException(422, "EXPRESS_INVALID_ACTION")
    try:
        result = express_dispatch_control.change(session, source_id, principal["id"], payload,
                                                  revoke=action == "revoke")
        session.commit()
        return result
    except SQLAlchemyError:
        session.rollback()
        raise HTTPException(409, "EXPRESS_REFRESH_REQUIRED") from None


def manage_express_preparation(source_id: int, action: str, payload: dict, request: FastAPIRequest,
                               session: Session) -> dict:
    from sqlalchemy.exc import SQLAlchemyError
    principal = console_principal(request)
    if principal["role"] != ConsoleRole.ADMIN:
        raise HTTPException(403, "EXPRESS_ADMIN_REQUIRED")
    try:
        if action in ("review", "authorize") and "inventory_key" in payload:
            if "proposal" in payload or "selection" in payload:
                raise ValueError("Conflicting file selection")
            payload = payload.copy()
            payload["proposal"] = express_authorization.InventoryFile(source_id, payload.pop("inventory_key"))
        elif action in ("review", "authorize") and "selection" in payload:
            payload = payload.copy()
            payload["proposal"] = express_authorization.selected_proposal(
                payload.get("proposal"), payload.pop("selection"))
        if action == "review" and payload.keys() == {"proposal"}:
            return express_authorization.review(session, source_id, payload["proposal"])
        required = {"revision", "build", "confirm"}
        if action == "authorize":
            required.update(("proposal", "fingerprint"))
            if "resume_job" in payload:
                required.add("resume_job")
            elif "description" in payload and express_priority.ui_build():
                required.add("description")
        if (action not in ("authorize", "revoke") or payload.keys() != required
                or payload["confirm"] is not True):
            raise ValueError("Invalid confirmation")
        result = express_authorization.change(session, source_id, principal["id"],
            revision=payload["revision"], build=payload["build"], revoke=action == "revoke",
            proposal=payload.get("proposal"), fingerprint=payload.get("fingerprint"),
            resume_job=payload.get("resume_job"))
        if action == "authorize" and express_priority.ui_build() and not payload.get("resume_job"):
            result["discovery"] = express_authorization.start_file(
                session, source_id, result["revision"], description=payload.get("description", ""))
        session.commit()
        return result
    except (ValueError, OverflowError, RecursionError):
        raise HTTPException(422, "EXPRESS_INVALID_PROPOSAL") from None
    except SQLAlchemyError:
        session.rollback()
        raise HTTPException(409, "EXPRESS_REFRESH_REQUIRED") from None
