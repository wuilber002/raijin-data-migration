"""Role-specific orchestration for the Raikou::Sei restore worker.

Only durable restore task claiming and dispatch live here. Shared task
primitives stay in ``real_worker`` so the first extraction is backwards
compatible; changes to those shared primitives still require a full rollout.
"""

from __future__ import annotations

from app import maintenance
from app import real_worker as shared_worker
from app.restore_submission import SubmissionHeld, release_submission_held
from app.real_worker import (
    DeepAuditQueuePaused,
    GracefulWorkerShutdown,
    RAIKOU_RESTORE_TASK_KINDS,
    SessionLocal,
    classify_task_error,
    claim_task,
    cloud_backend,
    fail_permanently,
    poll_restore,
    release_task_for_graceful_shutdown,
    retry,
    runtime_context,
    runtime_settings,
    submit_restore,
)


ROLE = "raikou-sei"
# Controlled Phase 2 rollout probe: restore-only replacement validation.
ROLLOUT_PROBE = "phase2-restore-1"


@maintenance.guarded_worker
def run_once(role: str = ROLE) -> None:
    """Claim and execute one restore task at a durable task boundary."""
    if role != ROLE:
        raise RuntimeError(f"Restore execution does not support role {role!r}")
    with SessionLocal() as session:
        settings = runtime_settings(session)
        allowed_task_kinds = RAIKOU_RESTORE_TASK_KINDS
        task = claim_task(session, settings.task_lease_seconds, allowed_task_kinds)
        if not task:
            return
        try:
            if task.kind in shared_worker.PREPARATION_KINDS:
                submit_restore(session, task, settings)
            elif task.kind == "POLL_RESTORE":
                poll_restore(session, task, settings)
            else:
                raise RuntimeError(f"Unsupported restore worker task {task.kind}")
        except SubmissionHeld as error:
            release_submission_held(session, task, shared_worker, error)
        except DeepAuditQueuePaused:
            session.rollback()
        except GracefulWorkerShutdown as error:
            session.rollback()
            release_task_for_graceful_shutdown(session, task, str(error))
        except Exception as error:
            session.rollback()
            disposition, summary = classify_task_error(error)
            if disposition == "retry":
                retry(
                    session,
                    task,
                    summary,
                )
            else:
                fail_permanently(session, task, summary)
