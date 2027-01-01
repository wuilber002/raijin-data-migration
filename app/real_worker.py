"""Durable AWS S3 to OCI Object Storage worker.

It is deliberately separate from the API process. All external calls happen
only after durable state is committed, and all progress is represented by a
task lease or source discovery state so a VM restart is recoverable.
"""

from __future__ import annotations

import base64
import csv
import gzip
import hashlib
import io
import json
import math
import os
import re
import signal
import socket
import statistics
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from functools import lru_cache, wraps
from urllib.parse import quote, unquote, urlparse
from uuid import UUID, NAMESPACE_URL, uuid4, uuid5

import oci
from botocore.config import Config
from botocore.credentials import RefreshableCredentials
from botocore.exceptions import BotoCoreError, ClientError, ParamValidationError
from botocore.session import get_session as get_botocore_session
from app.aws_call_audit import audited_session, redact_aws_message
from app import maintenance
from app.restore_submission import SubmissionHeld, RegionRouteHeld, release_submission_held
from app import discovery_statistics
from app import copy_retry
from app import express_priority
from app import transfer_resume_preference
from app import wave_completion_preference
from app.object_rate import ObjectRate
from app import forecast_cache
from app.transfer_finalizer import Completion, Delivery, LaneFinalizer
from sqlalchemy import inspect, tuple_
from sqlalchemy.engine import Engine
from app import aws_auth_blocker
from app import wave_configurations
from app import import_pipeline_pool
from app import guest_claim, host_resources
from app import database_activity
from app.transfer_timing import (
    TransferTiming, claim_stage, clear_handoff, emit_replan_timing, emit_multipart_timing, emit_multipart_reservation_timing,
)
from app import raiju_multipart
from sqlalchemy import and_, bindparam, case, delete, extract, func, or_, select, text, update
from sqlalchemy.exc import DBAPIError

from app.duration_format import format_duration
from app.throughput import planning_mbps
from app.oci_runtime import resolve_object_storage_namespace
from app.main import DynamicReplanEvidenceChanged, WaveRecoverySnapshot, WaveAvailabilityCache, TransferRiskBoundsCache, RuntimeSettings
from app.main import _ensure_replan_evidence_fresh, REPLAN_ACTIVE_WAVE_STATES
from app.main import prefer_restored_transfer_query
from app.main import CONTINUOUS_PIPELINE_MAX_WAVE_HORIZON
from app.main import (
    AwsConnection, DiscoveryJob, Event, MigrationProject, MultipartCheckpointPart, ObjectRecord, ObjectState, RestoreAttempt, RestoreObjectResult, SessionLocal, Source, Task, TaskState, TransferAutoscaleState, TransferDispatchBatch, TransferLaneMeasurement, TransferLaneSegment, RuntimeLaneControlState, RuntimeLaneMeasurement, TransferQueueItem, TransferQueueState, merge_discovery_rows, refresh_source_inventory_size_cache, source_key_in_scope, source_prefix_values,
    CONTINUOUS_PIPELINE_WAVE_HORIZON, DynamicPipelineRun, RAIJU_MIN_WORKERS, TRANSFER_LANE_CLAIM_CANDIDATE_PAGE_SIZE, Wave, capture_source_completion_estimate, cloud_backend, complete_project_transfer_drain_if_idle, connection_role_arn, continuous_transfer_drain_requested, enqueue_available_transfer_objects, import_pipeline_run, mark_restore_reapproval_required, materialize_dynamic_pipeline_horizon, normalized_archive_status, object_destination_key, object_requires_restore, parse_aws_connection_payload, publish_console_change_hint, read_oci_runtime_config, reconcile_archived_source_work, record_event, refresh_dynamic_pipeline_run, refresh_due_global_aws_pricing, refresh_transfer_queue_priorities, release_dynamic_restore_horizon as _release_dynamic_restore_horizon, replan_dynamic_pipeline, resolve_destination_object_key, restore_availability_poll_delay_seconds, restore_result_diagnostics, runtime_context, runtime_settings, select_global_transfer_lane_candidate, source_endpoint_configuration, transfer_priority, utcnow,
)

# Raiju is the operational worker identity.  Raikou is the separate governance
# identity that plans and protects the migration; both use the same durable
# queue and roles remain intentionally small and explicit.
# Keep the hostname fallback for local development/tests that do not use it.
WORKER_ID = os.getenv("RAIJIN_WORKER_ID", f"raiju-{socket.gethostname()}")
# The two worker identities share PostgreSQL's durable queue but never claim
# each other's responsibility. ``all`` preserves a simple local invocation.
WORKER_ROLE = os.getenv("RAIJIN_WORKER_ROLE", "all").strip().lower()
PREPARATION_KINDS = frozenset({"SUBMIT_BATCH_RESTORE", "PREPARE_STANDARD"})
RAIKOU_RESTORE_TASK_KINDS = PREPARATION_KINDS | {"POLL_RESTORE"}
RAIKOU_AUDIT_TASK_KINDS = frozenset({"VERIFY_WAVE"})
RAIKOU_TASK_KINDS = RAIKOU_RESTORE_TASK_KINDS | RAIKOU_AUDIT_TASK_KINDS


def read_transfer_timing_setting():
    """Read separately from the dispatcher transaction; fail closed."""
    try:
        with SessionLocal() as timing_session:
            enabled = timing_session.scalar(select(RuntimeSettings.raiju_transfer_timing_enabled)
                                            .where(RuntimeSettings.id == 1))
        return bool(enabled)
    except Exception:
        return False


class TransferTimingSettingsPoller:
    """One sleeping poller per process; a slow DB never blocks a dispatch."""
    def __init__(self, interval=30):
        self.enabled = False
        self._lock = threading.Lock()
        self._thread = None
        self._stop = threading.Event()
        self._interval = interval

    def start(self, initial):
        with self._lock:
            if self._thread is None:
                self.enabled = bool(initial)
                self._thread = threading.Thread(target=self._run, name='raiju-timing-config', daemon=True)
                self._thread.start()

    def _run(self):
        while not self._stop.wait(self._interval):
            self.enabled = read_transfer_timing_setting()


_transfer_timing_settings = TransferTimingSettingsPoller()


class DeepAuditQueuePaused(RuntimeError):
    """The operator paused the optional OCI reread queue."""


class RestorePollMaintenancePause(RuntimeError):
    """Restore polling reached a committed page while maintenance is active."""


def restore_poll_maintenance_checkpoint(session):
    try:
        active=maintenance.checkpoint_requested(session)
    except maintenance.MaintenanceActive as error:
        raise RestorePollMaintenancePause('Estado de manutenção indisponível; acompanhamento retido.') from error
    if active:
        raise RestorePollMaintenancePause('Acompanhamento de restore retido em checkpoint.')


def _recoverable_restore_polls():
    """Common fences for interrupted monitoring of a proven successful Batch job."""
    from sqlalchemy.orm import aliased

    other = aliased(Task)
    superseded = select(other.id).where(
        other.wave_id == Task.wave_id, other.kind.in_(RAIKOU_RESTORE_TASK_KINDS),
        other.id != Task.id, or_(other.id > Task.id,
            other.state.in_((TaskState.READY, TaskState.RUNNING, TaskState.PAUSED)))
    ).exists()
    latest = select(func.max(RestoreAttempt.id)).where(
        RestoreAttempt.wave_id == Wave.id).correlate(Wave).scalar_subquery()
    candidates = select(Task, Wave, RestoreAttempt).select_from(Task).join(
        Wave, Wave.id == Task.wave_id).join(Source, Source.id == Wave.source_id).join(
        RestoreAttempt, RestoreAttempt.id == latest).outerjoin(
        MigrationProject, MigrationProject.id == Source.migration_project_id).outerjoin(
        DynamicPipelineRun, DynamicPipelineRun.id == Wave.pipeline_run_id).where(
        Task.state == TaskState.FAILED, Task.kind == 'POLL_RESTORE',
        Task.lease_expires_at.is_(None), ~superseded,
        Wave.status.in_(('RESTORING', 'RESTORE_DRAINING')), Wave.restore_reapproval_required.is_(False),
        Source.archived_at.is_(None), Source.status != 'PAUSED',
        or_(MigrationProject.id.is_(None), MigrationProject.status != 'PAUSED'),
        or_(Wave.pipeline_run_id.is_(None), DynamicPipelineRun.status.not_in(('PAUSED', 'HISTORICAL', 'CANCELLED'))),
        RestoreAttempt.job_id == Wave.batch_job_id, RestoreAttempt.job_id != '',
        RestoreAttempt.aws_region == Source.aws_region, RestoreAttempt.created_at <= Task.created_at,
        RestoreAttempt.job_status == 'Complete', RestoreAttempt.completed_at.is_not(None),
        RestoreAttempt.expected_objects > 0, RestoreAttempt.failed_objects == 0,
        RestoreAttempt.succeeded_objects == RestoreAttempt.expected_objects,
    )
    return candidates


def recover_aws_auth_restore_polls(session):
    """Recover pre-breaker failures only after a later verified STS unlock."""
    blocks = aws_auth_blocker.blocks
    candidates = _recoverable_restore_polls().where(
        or_(Task.error.startswith('ClientError (HTTP 403 InvalidClientTokenId AssumeRole): '),
            Task.error.startswith('ClientError (HTTP 403 InvalidClientTokenId GetCallerIdentity): ')),
        RestoreAttempt.failure_summary == (
            'Raijin polling/report processing failed after AWS accepted Batch job ' +
            RestoreAttempt.job_id + ': ' + Task.error),
        select(blocks.c.context_key).where(
            blocks.c.connection_id == Source.aws_connection_id,
            blocks.c.aws_region == Source.aws_region, blocks.c.state == 'CLEARED',
            blocks.c.unblocked_at > Task.created_at).exists(),
    ).order_by(Task.id).limit(8)
    if not session.scalar(candidates.with_only_columns(Task.id).limit(1)):
        return 0
    if maintenance.locked_control(session.connection(), shared=True)['active']:
        return 0
    recovered = 0
    for task, wave, attempt in session.execute(candidates.with_for_update(
            of=(Wave, Task, RestoreAttempt, Source), skip_locked=True).execution_options(populate_existing=True)):
        source = session.get(Source, wave.source_id, populate_existing=True)
        scope = aws_auth_blocker.context(source)
        if not scope:
            continue
        # The administrator may have validated via another source sharing this
        # exact STS profile. Task creation alone does not date the failure.
        unlocked = session.scalar(select(blocks.c.unblocked_at).where(
            blocks.c.context_key == scope['context_key'], blocks.c.state == 'CLEARED',
            blocks.c.error_code == 'InvalidClientTokenId',
            blocks.c.unblocked_at >= blocks.c.last_failure_at
        ).with_for_update(skip_locked=True))
        if not unlocked or not session.scalar(select(Event.id).where(
                Event.wave_id == wave.id, Event.kind == 'TASK_FAILED_PERMANENTLY',
                Event.created_at >= task.created_at, Event.created_at < unlocked,
                Event.message == 'POLL_RESTORE requires operator action: ' + task.error).limit(1)):
            continue
        # Keep the real failure and counts for audit. Only monitoring is new.
        poll = Task(wave_id=wave.id, kind='POLL_RESTORE', state=TaskState.READY,
                    available_at=max(_utc_timestamp(task.available_at), _utc_timestamp(utcnow())))
        session.add(poll)
        attempt.failure_summary = None
        session.flush()
        event(session, 'RESTORE_POLL_AWS_AUTH_RECOVERED',
              f'Polling #{poll.id} resumed after AWS validation; failed task #{task.id}, '
              f'attempt #{attempt.id} retained. No new restore requested.',
              source_id=wave.source_id, wave_id=wave.id)
        recovered += 1
    return recovered


def recover_maintenance_restore_polls(session):
    """Requeue only legacy maintenance failures, never a restore submission."""
    candidates = _recoverable_restore_polls().where(
        Task.error == 'RestorePollMaintenancePause',
        or_(RestoreAttempt.failure_summary.is_(None), RestoreAttempt.failure_summary == (
            'Raijin polling/report processing failed after AWS accepted Batch job ' +
            RestoreAttempt.job_id + ': RestorePollMaintenancePause')),
    ).order_by(Task.id).limit(8)
    if not session.scalar(candidates.with_only_columns(Task.id).limit(1)):
        return 0
    if maintenance.locked_control(session.connection(), shared=True)['active']:
        return 0
    recovered = 0
    for task, wave, attempt in session.execute(candidates.with_for_update(
            of=(Wave, Task, RestoreAttempt), skip_locked=True).execution_options(populate_existing=True)):
        # Preserve prior availability checks and their counters. Undo only
        # the interruption that the old worker charged as a failed claim.
        task.attempts = max(0, task.attempts - 1)
        task.failure_count = max(0, task.failure_count - 1)
        task.state, task.available_at = TaskState.READY, utcnow()
        task.worker_id = task.error = None
        attempt.failure_summary = None
        event(session, 'RESTORE_POLL_MAINTENANCE_RECOVERED',
              f'Polling #{task.id} recuperado após RestorePollMaintenancePause; '
              f'tentativa #{attempt.id} preservada, sem novo pedido de restore.',
              source_id=wave.source_id, wave_id=wave.id)
        recovered += 1
    return recovered


def release_poll_for_maintenance(session, task_id, wave_id):
    """Release only our still-running claim without disturbing operator holds."""
    session.rollback()
    changed=session.execute(update(Task).where(Task.id==task_id,Task.state==TaskState.RUNNING,
        Task.worker_id==WORKER_ID).values(state=TaskState.READY,worker_id=None,lease_expires_at=None,
            error=None,attempts=case((Task.attempts>0,Task.attempts-1),else_=0)),
        execution_options={'synchronize_session':False}).rowcount
    if changed:
        event(session,'RESTORE_POLL_MAINTENANCE_CHECKPOINT',
            'Acompanhamento retido em checkpoint; resultados confirmados e restore AWS preservados.',wave_id=wave_id)
    session.commit()
    return bool(changed)
RAIJU_TASK_KINDS = frozenset({"TRANSFER_CONTINUOUS"})
# Aggregate task families are used by scheduling and observability; runtime
# identities themselves are always the explicit Raikō roles below.
TRANSFER_TASK_KINDS = RAIJU_TASK_KINDS
LEGACY_NAMESPACE_CONFIGURATION_ERROR = "OCI Object Storage namespace is absent from runtime configuration"
# The split topology has one controller and three independent consumers. The
# controller alone plans/releases work, keeping global decisions serialized;
# discovery and audit cannot delay restore submission or polling.
RAIKOU_CONTROLLER_ROLES = frozenset({"raikou-shin", "all"})
RAIKOU_DISCOVERY_ROLES = frozenset({"raikou-ko", "all"})
# This is an administrative hard safety bound, not a target.  The controller
# must still prove the benefit of every worker below it.  A 24-worker ceiling
# leaves enough headroom on the pre-production VM and prevents a recurrence of
# the former 49→56 runaway while the dynamic host budget is evaluated.
RAIJU_MAX_WORKERS = max(RAIJU_MIN_WORKERS, int(os.getenv("RAIJU_MAX_WORKERS", "24")))
ORDINARY_SOURCE_QUANTUM_OBJECTS = 512
ORDINARY_SOURCE_QUANTUM_SECONDS = 120.0
SMALL_SOURCE_QUANTUM_OBJECTS = 1024
# Earliest rotation for a competing restore with verified slack. These are
# admission limits, never a delay or a minimum number of queued objects.
SAFE_RESTORE_TURN = (64, 15.0)
SMALL_SAFE_RESTORE_TURN = (256, 45.0)
# Pool capacity is an admission constraint too.  It deliberately reserves
# connections for governance/API work instead of treating every PostgreSQL
# connection as available to concurrent Raijus.
RAIJU_DB_SAFE_WORKERS = max(
    RAIJU_MIN_WORKERS,
    int(os.getenv("RAIJU_DB_SAFE_WORKERS", str(max(RAIJU_MIN_WORKERS, int(os.getenv("RAIJU_DB_POOL_SIZE", "20")) - 4)))),
)
# A restarted lane starts from the smallest known productive cohort, then
# proves the need for every extra slot through aggregate utilization. Historic
# batch targets may have been inflated by older models and are never trusted
# as a resume target.
RAIJU_BOOTSTRAP_WORKERS = 8
# A cooperative handoff never interrupts an object or a multipart part.  This
# short fence only suppresses repeated *handoff decisions* while an already
# chosen normal Raiju is still completing its current object.  Urgent objects
# remain eligible for the next free slot at all times.
COOPERATIVE_PREEMPTION_COOLDOWN_SECONDS = 60
# Historical rows can contain the two legacy pseudo classes. New rows keep
# ``INTELLIGENT_TIERING`` plus its HeadObject ``archive_status`` instead.
ARCHIVE_CLASSES = {"GLACIER", "DEEP_ARCHIVE", "INTELLIGENT_TIERING_ARCHIVE_ACCESS", "INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS"}


def intelligent_tiering_archive_object(obj: ObjectRecord) -> bool:
    """Identify current and pre-v7 representations of an IT archive object."""
    return str(getattr(obj, "storage_class", "") or "").upper() in {
        "INTELLIGENT_TIERING",
        "INTELLIGENT_TIERING_ARCHIVE_ACCESS",
        "INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS",
    }
# A lane hold protects virtual restore-retention time while Raiju owns durable
# work. Rechecking the same restore every second does not make that work
# faster; it only churns the governance queue and event history.
# A Python thread blocked inside an SDK call cannot be cancelled safely. Do
# not let its process heartbeat hide the failure forever: after this interval
# without a durable object checkpoint the Raiju process exits and Podman
# restarts it. The queue lease and OCI multipart checkpoint remain durable.
TRANSFER_FUTURE_STALL_SECONDS = 10 * 60
# Object delivery is committed by an object worker immediately before the
# dispatcher closes its queue lease. Governance must not mistake that normal
# settlement interval for a process interruption.
CONTINUOUS_SETTLEMENT_GRACE_SECONDS = 30
# Setup errors must not reserve copy capacity while credentials/configuration
# await correction. Retain the existing five-minute recovery cadence durably
# on the failed task, rather than on abandoned object leases.
TRANSFER_SETUP_BACKOFF_SECONDS = 300
# Critical streams keep the lane, while non-critical streams retain a small
# progress floor so sockets and multipart transactions remain healthy.
CONTINUOUS_NONCRITICAL_RATE_FLOOR_BYTES_PER_SECOND = 1024 * 1024
# Both normal and deadline-priority operation open a capacity experiment only
# after a robust window remains below the operational floor. At 90% or more
# the lane is already healthy: keep the proven Raijus, but do not add pressure
# merely to chase the last few percent of a noisy provider/network ceiling.
# High utilization is never a reason to remove a productive Raiju.
CRITICAL_CONCURRENCY_SCALE_UP_UTILIZATION = .90
CRITICAL_CONCURRENCY_STABLE_SAMPLES = 3
# The normal lane uses the aggregate, measured rate—not the per-object rate
# after the configured bandwidth limiter has divided the link.  The gap
# between scale-up and scale-down is intentional hysteresis: it lets a
# recently changed concurrency settle before a new decision is made.
LANE_CONCURRENCY_SCALE_UP_UTILIZATION = .90
LANE_CONCURRENCY_STABLE_SAMPLES = 12
LANE_EXPERIMENT_VALIDATION_SAMPLES = 12
LANE_CONCURRENCY_TARGET_UTILIZATION = .90
LANE_CONCURRENCY_SATURATED_UTILIZATION = .97
LANE_RATE_SAMPLE_WINDOW_SECONDS = 20
LANE_EXPERIMENT_SETTLE_SECONDS = 60
LANE_EXPERIMENT_COOLDOWN_SECONDS = 60
# A rejected extra Raiju is not retried on every object boundary, but neither
# does one noisy cohort become a permanent capacity verdict. Six hours gives
# the lane a materially different object mix before one controlled re-probe.
LANE_GROWTH_REPROBE_SECONDS = 6 * 60 * 60
# The observed ceiling is allowed to replace the configured target only after
# one hour of independent windows and only when it is already close enough to
# the configured link to prove that the lane was genuinely exercised.
LANE_EFFECTIVE_CEILING_MIN_SAMPLES = 180
LANE_EFFECTIVE_CEILING_MIN_CONFIGURED_RATIO = .85
# Publishing UI hints is throttled independently of durable part checkpoints.
TRANSFER_PROGRESS_HINT_INTERVAL_SECONDS = 5.0
RESTORE_PROGRESS_HINT_INTERVAL_SECONDS = 5.0
_transfer_progress_hint_lock = threading.Lock()
_transfer_progress_hint_at: dict[tuple[str, int], float] = {}
_transfer_progress_project_cache: dict[int, tuple[int | None, float]] = {}
_restore_progress_hint_at: dict[tuple[str, int], float] = {}


def transfer_progress_hint(session, source_id: int, wave_id: int) -> bool:
    """Coalesce durable Raiju checkpoints into bounded project-scoped SSE hints.

    The hint carries IDs only. The browser rereads committed progress from its
    existing API; no object key, byte count or credential enters the stream.
    """
    now = time.monotonic()
    with _transfer_progress_hint_lock:
        cached = _transfer_progress_project_cache.get(source_id)
    if cached is None or now - cached[1] >= 60:
        project_id = session.scalar(select(Source.migration_project_id).where(Source.id == source_id))
        with _transfer_progress_hint_lock:
            _transfer_progress_project_cache[source_id] = (project_id, now)
            if len(_transfer_progress_project_cache) > 1024:
                for stale_id, (_, observed_at) in list(_transfer_progress_project_cache.items()):
                    if observed_at < now - 60:
                        _transfer_progress_project_cache.pop(stale_id, None)
    else:
        project_id = cached[0]
    key = ("project", int(project_id)) if project_id is not None else ("source", source_id)
    with _transfer_progress_hint_lock:
        last = _transfer_progress_hint_at.get(key)
        if last is not None and now - last < TRANSFER_PROGRESS_HINT_INTERVAL_SECONDS:
            return False
        _transfer_progress_hint_at[key] = now
        if len(_transfer_progress_hint_at) > 1024:
            cutoff = now - 60
            for stale_id, sent_at in list(_transfer_progress_hint_at.items()):
                if sent_at < cutoff:
                    _transfer_progress_hint_at.pop(stale_id, None)
    # One project-level hint must refresh the currently selected source even
    # when a different source won this project's coalescing window. Retaining
    # that one source ID would incorrectly suppress updates in other tabs.
    publish_console_change_hint(
        session, kind="TRANSFER_PROGRESS",
        source_id=source_id if project_id is None else None,
        wave_id=wave_id if project_id is None else None,
        migration_project_id=project_id,
    )
    return True


def restore_progress_hint(session, source: Source, wave: Wave) -> bool:
    """Signal committed Batch/availability checkpoints without flooding SSE."""
    now = time.monotonic()
    project_id = source.migration_project_id
    key = ("project", int(project_id)) if project_id is not None else ("source", source.id)
    with _transfer_progress_hint_lock:
        last = _restore_progress_hint_at.get(key)
        if last is not None and now - last < RESTORE_PROGRESS_HINT_INTERVAL_SECONDS:
            return False
        _restore_progress_hint_at[key] = now
        if len(_restore_progress_hint_at) > 1024:
            for stale_key, sent_at in list(_restore_progress_hint_at.items()):
                if sent_at < now - 60:
                    _restore_progress_hint_at.pop(stale_key, None)
    publish_console_change_hint(
        session, kind="RESTORE_PROGRESS",
        source_id=source.id if project_id is None else None,
        wave_id=wave.id if project_id is None else None,
        migration_project_id=project_id,
    )
    return True


# SIGTERM is a normal operational event (release rollout, host maintenance),
# not a failed transfer.  The flag is deliberately process-wide so transfer
# threads can stop at their next durable object/part boundary without trying
# to cancel a live SDK call from another thread.
_worker_shutdown_requested = threading.Event()


class GracefulWorkerShutdown(RuntimeError):
    """Raised after a transfer has reached a restart-safe checkpoint."""


class ExpressMultipartWindowClosed(GracefulWorkerShutdown):
    """A multipart batch cannot start inside the current Express window."""


class IncrementalSourceMismatch(RuntimeError):
    """A non-retryable source conflict, without exposing the key or response headers."""


class ExpressReceiptUnconfirmed(RuntimeError):
    """OCI returned success but the local delivery commit did not acknowledge."""

    def __init__(self, receipt, checksum):
        super().__init__("Express delivery commit unconfirmed")
        self.receipt = receipt
        self.checksum = checksum

    def matches(self, obj):
        return (obj is not None and obj.state == ObjectState.TRANSFERRED
                and obj.id == self.receipt.object_id and obj.size_bytes == self.receipt.size
                and obj.transferred_at is not None
                and _utc_timestamp(obj.transferred_at) == _utc_timestamp(self.receipt.transferred_at)
                and obj.delivery_integrity_status == "OCI_ACCEPTED"
                and obj.delivery_integrity_verified_at is not None
                and obj.delivery_integrity_algorithm == "SHA256_MULTIPART"
                and bool(self.checksum) and obj.delivery_integrity_checksum == self.checksum
                and not obj.multipart_upload_id and not obj.multipart_upload_marker)


def release_express_window_at_checkpoint(item, obj, reason=None):
    from app.transfer_retry_report import EXPRESS_HOLDS, EXPRESS_REFRESH
    release_transfer_at_checkpoint(item, obj)
    from app.transfer_retry_report import remember_resume
    if obj and obj.multipart_upload_marker and not obj.multipart_upload_id:
        item.state = TransferQueueState.MULTIPART_RESUME
        item.decision_reason = "EXPRESS_CREATE_UNCONFIRMED"
        remember_resume(item, item.decision_reason)
        return
    item.decision_reason = "Express multipart window closed; delivery evidence preserved"
    if reason in EXPRESS_REFRESH:
        item.retry_at = utcnow() + timedelta(seconds=5)
    if reason in EXPRESS_HOLDS:
        item.decision_reason += ": " + reason
    if item.state == TransferQueueState.MULTIPART_RESUME:
        remember_resume(item, reason if reason in EXPRESS_HOLDS else "EXPRESS_WINDOW_CLOSED")


def revalidate_express(operation, check, *, progress=None, renewal_trace=None):
    """Retry only at a settled boundary, never inside a grant or an SDK call."""
    from app.transfer_retry_report import EXPRESS_REFRESH
    from app.express_window_reservation import WindowUnavailable
    # A long upload spans many capacity publications. Only consecutive
    # holds without a durable receipt consume its renewal allowance.
    previous = progress() if progress else None
    retries = 0
    deadline = None
    started_wait = None
    capture_wait = False
    contention = False
    while True:
        try:
            return operation()
        except (ExpressMultipartWindowClosed, WindowUnavailable) as exc:
            if renewal_trace is not None:
                renewal_trace.interrupted(str(exc))
            if str(exc) not in EXPRESS_REFRESH:
                raise
            if progress:
                current = progress()
                if current > previous:
                    retries, deadline, previous = 0, None, current
                    started_wait, capture_wait = None, False
                    contention = False
                if started_wait is None:
                    started_wait = time.monotonic()
                # A capture barrier can require two distinct healthy samples.
                # Keep the settled session, never the expired capacity grant.
                # Changing reasons cannot restart the clock.
                capture_wait |= str(exc) in ('RESTORE_CAPTURE_PENDING', 'RECOVERING', 'UNAVAILABLE')
                contention |= str(exc) in ('CONTROLLER_UNAVAILABLE', 'PEER_WINDOW_BUSY')
                # A competing grant or lane lock owns no part of our own
                # authorization. Re-enter all fences on a fresh transaction.
                seconds = 120 if contention else 65 if capture_wait else 30
                deadline = started_wait + seconds
                if retries >= (seconds + 1) // 2 or time.monotonic() >= deadline:
                    raise
            elif retries >= 4:
                raise
            retries += 1
            check()
            delay = .25 if progress and retries == 1 and str(exc) == 'NEW_INPUT' else 2
            # A concurrent publication can finish in a fraction of a second.
            # Retry the full admission, never reuse the previous grant.
            if progress and str(exc) == 'UNAVAILABLE' and retries <= 3:
                delay = (.25, .5, 1)[retries - 1]
            if deadline is not None:
                delay = min(delay, max(0, deadline - time.monotonic()))
            started = time.monotonic()
            _worker_shutdown_requested.wait(delay)
            if renewal_trace is not None:
                renewal_trace.waited(time.monotonic() - started)
            check()
            if deadline is not None and time.monotonic() > deadline:
                raise


def request_worker_shutdown(_signal_number=None, _frame=None) -> None:
    """Ask the worker to stop claiming work after durable settlement."""
    _worker_shutdown_requested.set()


def worker_shutdown_requested() -> bool:
    return _worker_shutdown_requested.is_set()


_maintenance_pause_cache = (0.0, False)


def worker_pause_requested() -> bool:
    """Cooperative boundary only; maintenance must not terminate the worker loop."""
    global _maintenance_pause_cache
    if worker_shutdown_requested():
        return True
    observed, active = _maintenance_pause_cache
    if time.monotonic() - observed >= 1:
        active = maintenance.is_active(SessionLocal.kw["bind"])
        _maintenance_pause_cache = (time.monotonic(), active)
    return active


class ContinuousBandwidthPlan:
    """Thread-safe, source-wide bandwidth allocation for active Raijus."""

    def __init__(self, total_rate: float, critical_priority: int):
        self.total_rate = max(0.0, float(total_rate))
        self.critical_priority = int(critical_priority)
        self._priorities: dict[int, int] = {}
        self._lock = threading.Lock()

    def register(self, object_id: int, priority: int) -> None:
        with self._lock:
            self._priorities[int(object_id)] = int(priority)

    def unregister(self, object_id: int) -> None:
        with self._lock:
            self._priorities.pop(int(object_id), None)

    def update(self, object_id: int, priority: int) -> None:
        with self._lock:
            if int(object_id) in self._priorities:
                self._priorities[int(object_id)] = int(priority)

    def rate_for(self, object_id: int) -> float:
        with self._lock:
            priorities = dict(self._priorities)
        if not priorities or self.total_rate <= 0:
            return self.total_rate
        critical = [key for key, value in priorities.items() if value >= self.critical_priority]
        if not critical:
            return self.total_rate / len(priorities)
        if int(object_id) in critical:
            ordinary = len(priorities) - len(critical)
            reserved = min(
                self.total_rate * .20,
                ordinary * CONTINUOUS_NONCRITICAL_RATE_FLOOR_BYTES_PER_SECOND,
            )
            return max(1.0, (self.total_rate - reserved) / len(critical))
        ordinary = max(1, len(priorities) - len(critical))
        return min(
            CONTINUOUS_NONCRITICAL_RATE_FLOOR_BYTES_PER_SECOND,
            self.total_rate * .20 / ordinary,
        )


class LaneConcurrencyController:
    """Run one durable, serial capacity experiment at a time.

    The target is never calculated from Mbps per Raiju: the source-wide
    limiter deliberately changes that figure as streams are added.  Instead,
    this policy uses independent aggregate-byte samples. The dispatcher
    may instead run a local object-rate trial, never both at once.
    """

    def __init__(self, initial_workers: int, minimum_workers: int, link_mbps: float,
                 minimum_marginal_gain_mbps: float = 5.0):
        self.minimum_workers = max(1, int(minimum_workers))
        self.link_mbps = max(0.0, float(link_mbps))
        self.minimum_marginal_gain_mbps = max(0.0, float(minimum_marginal_gain_mbps))
        self.target = max(self.minimum_workers, int(initial_workers))
        self.approved_target = self.target
        self._samples: list[float] = []
        self._underfilled_windows = 0
        self._growth_baseline_mbps: float | None = None
        self._growth_baseline_noise_mbps = 0.0
        self.decision_ceiling_mbps = self.link_mbps
        self._post_growth_mbps: list[float] = []
        self._experiment_started_at: datetime | None = None
        self._cooldown_until: datetime | None = None
        self._growth_blocked = False
        self.last_marginal_gain_mbps = 0.0

    @staticmethod
    def _median(values: list[float]) -> float:
        return float(statistics.median(values)) if values else 0.0

    @staticmethod
    def _noise(values: list[float]) -> float:
        if len(values) < 3:
            return 0.0
        centre = statistics.median(values)
        return float(statistics.median(abs(value - centre) for value in values)) * 1.4826

    def restore(self, state: TransferAutoscaleState | RuntimeLaneControlState) -> None:
        """Restore controller memory after a cooperative process recycle."""
        self.approved_target = max(self.minimum_workers, int(state.approved_workers or self.target))
        self.target = max(self.minimum_workers, int(state.target_workers or self.approved_target))
        self.last_marginal_gain_mbps = float(state.marginal_gain_mbps or 0)
        self._growth_baseline_mbps = float(state.baseline_mbps) if state.experiment_target else None
        self._growth_baseline_noise_mbps = float(state.baseline_noise_mbps or 0)
        self.decision_ceiling_mbps = (max(1.0, float(state.decision_ceiling_mbps or self.link_mbps))
                                      if self.link_mbps > 0 else 0.0)
        # SQLite intentionally returns ``DateTime(timezone=True)`` columns
        # without tzinfo.  The local provider path therefore needs
        # the same UTC normalization as PostgreSQL-backed production paths.
        self._experiment_started_at = (
            _utc_timestamp(state.experiment_started_at)
            if state.experiment_started_at else None
        )
        self._cooldown_until = (
            _utc_timestamp(state.cooldown_until) if state.cooldown_until else None
        )
        self._growth_blocked = bool(state.growth_blocked)
        if self._growth_blocked and self._cooldown_until is None:
            # Upgrade states written by releases where a rejected experiment
            # meant "blocked until the lane drains". Anchor the new bounded
            # cooldown to the last durable controller update; if that evidence
            # is already old, fresh samples may begin immediately.
            legacy_anchor = (
                _utc_timestamp(state.updated_at) if state.updated_at else utcnow()
            )
            self._cooldown_until = legacy_anchor + timedelta(
                seconds=LANE_GROWTH_REPROBE_SECONDS
            )
        # Older recovery paths could clear ``growth_blocked`` after a lane
        # drain but retain the six-hour rejection timestamp. That stale timer
        # then silently prevented a fresh, full-cohort experiment even though
        # the rejected cohort no longer existed.
        if (not self._growth_blocked and self._cooldown_until
                and self.last_marginal_gain_mbps < 0):
            self._cooldown_until = None
        try:
            self._samples = [float(value) for value in json.loads(state.sample_history_json or "[]")][-LANE_CONCURRENCY_STABLE_SAMPLES:]
            self._post_growth_mbps = [float(value) for value in json.loads(state.experiment_samples_json or "[]")][-LANE_EXPERIMENT_VALIDATION_SAMPLES:]
        except (TypeError, ValueError):
            self._samples, self._post_growth_mbps = [], []

    def persist(self, state: TransferAutoscaleState | RuntimeLaneControlState, *, active_workers: int,
                effective_cap: int, observed_mbps: float, sample_is_new: bool,
                capacity_reason: str, reason: str) -> None:
        state.approved_workers = int(self.approved_target)
        state.target_workers = int(self.target)
        state.active_workers = int(active_workers)
        state.effective_worker_cap = int(effective_cap)
        state.observed_lane_mbps = float(observed_mbps)
        # ``updated_at`` describes controller activity; ``observed_at`` is
        # evidence time and may advance only with a new aggregate-byte window.
        # Refreshing it while merely carrying the last rate forward made a
        # days-old sample look current in the API and UI.
        if sample_is_new and observed_mbps > 0:
            state.observed_at = utcnow()
        state.sample_history_json = json.dumps(self._samples[-LANE_CONCURRENCY_STABLE_SAMPLES:], separators=(",", ":"))
        state.baseline_mbps = float(self._growth_baseline_mbps or 0)
        state.baseline_noise_mbps = float(self._growth_baseline_noise_mbps)
        state.decision_ceiling_mbps = float(self.decision_ceiling_mbps)
        state.experiment_target = int(self.target) if self._growth_baseline_mbps is not None else None
        state.experiment_started_at = self._experiment_started_at if self._growth_baseline_mbps is not None else None
        state.experiment_samples_json = json.dumps(self._post_growth_mbps[-LANE_EXPERIMENT_VALIDATION_SAMPLES:], separators=(",", ":"))
        state.cooldown_until = self._cooldown_until
        state.growth_blocked = bool(self._growth_blocked)
        state.marginal_gain_mbps = float(self.last_marginal_gain_mbps)
        state.capacity_reason = capacity_reason
        state.decision_reason = reason

    def desired_workers(self, available_objects: int, *, active_workers: int,
                        observed_mbps: float, sample_is_new: bool = True,
                        effective_cap: int | None = None,
                        operational_ceiling_mbps: float | None = None,
                        now: datetime | None = None) -> tuple[int, str | None]:
        now = now or utcnow()
        available_objects = max(0, int(available_objects))
        if available_objects <= 0:
            self._underfilled_windows = 0
            self._samples.clear()
            self.target = 0
            self.approved_target = 0
            self._growth_baseline_mbps = None
            self._post_growth_mbps = []
            self._growth_blocked = False
            return 0, express_priority.EMPTY_LANE
        ceiling = min(RAIJU_MAX_WORKERS, available_objects, max(1, int(effective_cap or RAIJU_MAX_WORKERS)))
        floor = min(self.minimum_workers, ceiling)
        self.target = min(ceiling, max(floor, self.target or floor))
        self.approved_target = min(ceiling, max(floor, self.approved_target or floor))
        active_workers = max(0, int(active_workers))
        observed_mbps = max(0.0, float(observed_mbps))
        candidate_ceiling = max(1.0, float(operational_ceiling_mbps or self.link_mbps))
        # Never let an empirical estimate exceed the configured contract or
        # collapse into a self-fulfilling low target.
        self.decision_ceiling_mbps = min(
            self.link_mbps,
            max(self.link_mbps * LANE_EFFECTIVE_CEILING_MIN_CONFIGURED_RATIO,
                candidate_ceiling),
        ) if self.link_mbps > 0 else 0.0

        # A rejected growth experiment is evidence only for the cohort that
        # actually produced it. If the lane later falls below that cohort,
        # retaining a six-hour block would reuse a five-Raaju measurement to
        # decide a one-Raaju execution. Preserve the productive target, but
        # discard the experiment and require fresh full-cohort samples before
        # attempting another expansion.
        underfilled_recovery = False
        proven_cohort = max(floor, min(self.target, self.approved_target))
        # Completions briefly free a slot before refill. Heartbeats and
        # repeated reads of the same rate cannot erase a six-hour decision.
        if not self._growth_blocked or active_workers >= proven_cohort:
            self._underfilled_windows = 0
        elif sample_is_new and observed_mbps > 0:
            self._underfilled_windows += 1
        if self._underfilled_windows >= LANE_CONCURRENCY_STABLE_SAMPLES:
            self._underfilled_windows = 0
            self._growth_blocked = False
            self._cooldown_until = None
            self._growth_baseline_mbps = None
            self._growth_baseline_noise_mbps = 0.0
            self._post_growth_mbps = []
            self._samples = []
            self.last_marginal_gain_mbps = 0.0
            underfilled_recovery = True

        # Never promote stale object rates to independent evidence. The real
        # caller supplies one measurement only after a new aggregate window;
        # the default keeps focused unit tests ergonomic.
        if not sample_is_new or observed_mbps <= 0:
            return self.target, (
                "previous lane experiment invalidated because the admitted cohort is underfilled"
                if underfilled_recovery else None
            )
        if (self._growth_blocked and self._cooldown_until
                and now >= self._cooldown_until):
            # Evidence collected before the long cooldown is not independent
            # enough to reopen capacity. Start a fresh three-window sequence;
            # persisting ``cooldown_until=None`` also lets a restarted Raiju
            # continue that sequence without reusing the rejected cohort.
            self._samples = []
            self._cooldown_until = None
        if active_workers < self.target:
            self._samples.clear()
            return self.target, (
                "previous lane experiment invalidated because the admitted cohort is underfilled"
                if underfilled_recovery else None
            )

        self._samples.append(observed_mbps)
        self._samples = self._samples[-LANE_CONCURRENCY_STABLE_SAMPLES:]
        # A pending experiment obtains three *new* windows after a real
        # settling interval.  It cannot be short-circuited by completion-loop
        # heartbeats or reused rate records.
        if self._growth_baseline_mbps is not None:
            if self._experiment_started_at and (now - self._experiment_started_at).total_seconds() < LANE_EXPERIMENT_SETTLE_SECONDS:
                return self.target, None
            self._post_growth_mbps.append(observed_mbps)
            if len(self._post_growth_mbps) < LANE_EXPERIMENT_VALIDATION_SAMPLES:
                return self.target, None
            post = self._median(self._post_growth_mbps)
            self.last_marginal_gain_mbps = round(post - self._growth_baseline_mbps, 2)
            required_gain = max(
                self.minimum_marginal_gain_mbps,
                (self.link_mbps or self._growth_baseline_mbps) * .015,
                2 * max(
                    self._growth_baseline_noise_mbps,
                    self._noise(self._post_growth_mbps),
                ),
            )
            self._growth_baseline_mbps = None
            self._growth_baseline_noise_mbps = 0.0
            self._post_growth_mbps = []
            self._experiment_started_at = None
            self._cooldown_until = now + timedelta(seconds=LANE_EXPERIMENT_COOLDOWN_SECONDS)
            if self.last_marginal_gain_mbps < required_gain:
                self._growth_blocked = True
                self._cooldown_until = now + timedelta(seconds=LANE_GROWTH_REPROBE_SECONDS)
                # Do not kill a productive stream. Future admissions naturally
                # return to the previously approved target at object boundaries.
                if (not self.decision_ceiling_mbps or
                        post / self.decision_ceiling_mbps < LANE_CONCURRENCY_SATURATED_UTILIZATION):
                    self.target = min(self.target, self.approved_target)
                return self.target, (
                    f"lane experiment rejected at {self.target}: marginal gain "
                    f"{self.last_marginal_gain_mbps:.2f} Mbps is below robust minimum "
                    f"{required_gain:.2f} Mbps; growth is blocked for a six-hour "
                    "cooldown and three fresh under-target samples"
                )
            self.approved_target = self.target
            return self.target, (
                f"lane experiment accepted at {self.target}: marginal gain "
                f"{self.last_marginal_gain_mbps:.2f} Mbps"
            )

        if self._growth_blocked:
            if self._cooldown_until and now < self._cooldown_until:
                return self.target, None
            # Re-open exactly one serial experiment only when fresh evidence
            # still says the configured link is under-filled. High utilization
            # is never a reason to remove or needlessly probe Raijus.
            if (len(self._samples) < LANE_CONCURRENCY_STABLE_SAMPLES
                    or (self.decision_ceiling_mbps > 0 and
                        max(self._samples) >= self.decision_ceiling_mbps * LANE_CONCURRENCY_SCALE_UP_UTILIZATION)):
                return self.target, None
            self._growth_blocked = False
            self._cooldown_until = None
        if self._cooldown_until and now < self._cooldown_until:
            return self.target, None
        if len(self._samples) < LANE_CONCURRENCY_STABLE_SAMPLES:
            return self.target, None
        baseline = self._median(self._samples)
        utilization = baseline / self.decision_ceiling_mbps if self.decision_ceiling_mbps > 0 else 0.0
        # All windows must be below the lower boundary. A single low sample
        # after a saturated lane is ordinary transfer jitter, not capacity
        # evidence.
        if (utilization < LANE_CONCURRENCY_SCALE_UP_UTILIZATION
                and (self.decision_ceiling_mbps <= 0 or
                     max(self._samples) < self.decision_ceiling_mbps * LANE_CONCURRENCY_SCALE_UP_UTILIZATION)
                and self.target < ceiling):
            self.target += 1
            self._growth_baseline_mbps = baseline
            self._growth_baseline_noise_mbps = self._noise(self._samples)
            self._post_growth_mbps = []
            self._experiment_started_at = now
            return self.target, (
                f"lane experiment started at {self.target}: robust aggregate utilization "
                f"{utilization:.1%} is below {LANE_CONCURRENCY_SCALE_UP_UTILIZATION:.0%}"
            )
        return self.target, None


class CriticalConcurrencyController:
    """Find the smallest critical-stream count that keeps the link busy.

    A proven productive critical lane is held. Its target can contract only
    with the normal backlog ceiling; callers never terminate a live object.
    """

    def __init__(self, initial_workers: int, link_mbps: float,
                 minimum_marginal_gain_mbps: float = 5.0):
        self.initial_workers = max(1, int(initial_workers))
        self.link_mbps = max(1.0, float(link_mbps))
        self.minimum_marginal_gain_mbps = max(0.0, float(minimum_marginal_gain_mbps))
        self.target: int | None = None
        self._underutilized_samples = 0
        self._settling_samples = 0
        self._growth_baseline_mbps: float | None = None
        self._post_growth_mbps: list[float] = []
        self._growth_blocked = False
        self._growth_hold_reported = False
        self.last_marginal_gain_mbps = 0.0

    def desired_workers(self, normal_target: int, *, critical: bool,
                        active_workers: int, observed_mbps: float) -> tuple[int, str | None]:
        normal_target = max(0, int(normal_target))
        active_workers = max(0, int(active_workers))
        observed_mbps = max(0.0, float(observed_mbps))
        if not critical or normal_target <= 0:
            changed = self.target is not None
            self.target = None
            self._underutilized_samples = 0
            self._settling_samples = 0
            self._growth_baseline_mbps = None
            self._post_growth_mbps = []
            self._growth_blocked = False
            return normal_target, "critical mode cleared" if changed else None

        if self.target is None:
            self.target = min(normal_target, self.initial_workers)
            self._underutilized_samples = 0
            return self.target, f"critical mode started with {self.target} Raiju(s)"

        self.target = min(normal_target, max(1, self.target))
        utilization = observed_mbps / self.link_mbps
        enough_live_samples = active_workers >= self.target and observed_mbps > 0
        if not enough_live_samples:
            self._underutilized_samples = 0
            return self.target, None
        if self._settling_samples:
            self._settling_samples -= 1
            return self.target, None
        if self._growth_baseline_mbps is not None:
            self._post_growth_mbps.append(observed_mbps)
            if len(self._post_growth_mbps) < CRITICAL_CONCURRENCY_STABLE_SAMPLES:
                return self.target, None
            self.last_marginal_gain_mbps = round(
                statistics.median(self._post_growth_mbps) - self._growth_baseline_mbps, 2
            )
            self._growth_baseline_mbps = None
            self._post_growth_mbps = []
            if self.last_marginal_gain_mbps < self.minimum_marginal_gain_mbps:
                self._growth_blocked = True
                if not self._growth_hold_reported:
                    self._growth_hold_reported = True
                    return self.target, (
                        f"critical concurrency held at {self.target}: measured marginal gain "
                        f"{self.last_marginal_gain_mbps:.2f} Mbps is below configured minimum "
                        f"{self.minimum_marginal_gain_mbps:.2f} Mbps"
                    )
                return self.target, None
            self._growth_hold_reported = False
        if self._growth_blocked:
            # Kept for compatibility with callers outside the continuous
            # lane. A failed experiment is not invalidated by a later rate
            # collapse; that pattern caused the historical runaway.
            self._underutilized_samples = 0
            return self.target, None
        if enough_live_samples and utilization < CRITICAL_CONCURRENCY_SCALE_UP_UTILIZATION:
            self._underutilized_samples += 1
            if self._underutilized_samples >= CRITICAL_CONCURRENCY_STABLE_SAMPLES and self.target < normal_target:
                baseline = observed_mbps
                self.target += 1
                self._underutilized_samples = 0
                self._settling_samples = CRITICAL_CONCURRENCY_STABLE_SAMPLES
                self._growth_baseline_mbps = baseline
                self._post_growth_mbps = []
                return self.target, (
                    f"critical concurrency increased to {self.target}: observed link utilization "
                    f"{utilization:.1%} remained below {CRITICAL_CONCURRENCY_SCALE_UP_UTILIZATION:.0%}"
                )
        else:
            self._underutilized_samples = 0
        return self.target, None


class RestoreReapprovalRequired(RuntimeError):
    """A restored copy disappeared before transfer and a paid retry is required."""


def stalled_transfer_future_item_ids(session, item_ids: list[int], now: datetime | None = None,
                                     stall_seconds: int = TRANSFER_FUTURE_STALL_SECONDS) -> list[int]:
    """Return executor-owned transfers with no durable progress checkpoint."""
    if not item_ids:
        return []
    reference = now or utcnow()
    cutoff = reference - timedelta(seconds=max(1, int(stall_seconds)))
    stalled: list[int] = []
    rows = session.execute(
        select(TransferQueueItem.id, TransferQueueItem.last_dispatched_at,
               ObjectRecord.transfer_progress_at)
        .join(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
        .where(
            TransferQueueItem.id.in_(item_ids),
            TransferQueueItem.state == TransferQueueState.LEASED,
        )
    )
    for item_id, dispatched_at, progress_at in rows:
        checkpoint = progress_at or dispatched_at
        if checkpoint is None:
            continue
        if checkpoint.tzinfo is None and cutoff.tzinfo is not None:
            checkpoint = checkpoint.replace(tzinfo=timezone.utc)
        if checkpoint < cutoff:
            stalled.append(int(item_id))
    return stalled
# Restore status is not queryable by an arbitrary set of object keys through
# ListObjectsV2. Poll only objects assigned to the wave with HeadObject rather
# than repeatedly scanning a full source prefix that may contain many other
# waves. Requests are bounded concurrently to preserve predictable pressure
# on S3 and the VM; this changes speed, not the number of billed HEAD calls.
RESTORE_POLL_HEAD_CONCURRENCY = 10
RESTORE_POLL_HEAD_REQUESTS_PER_SECOND = 10
RESTORE_POLL_HEAD_BATCH_SIZE = 1_000
# Commit each bounded S3 page with its cursor. Extra commits are preferable to
# holding10k ORM merge candidates/locks while API, restores and updates compete.
DISCOVERY_MAX_KEYS = 1000
DISCOVERY_CHECKPOINT_PAGES = 1
DISCOVERY_INVENTORY_CHECKPOINT_ROWS = 1000
DISCOVERY_REQUEST_CONFIG = Config(connect_timeout=5, read_timeout=20,
                                  retries={'total_max_attempts': 2, 'mode': 'standard'})
DISCOVERY_RESOURCE_PROBE = host_resources.Probe()
DISCOVERY_RESOURCE_RETRY_SECONDS = 30
DISCOVERY_TRANSACTION_SECONDS = 15
# The source scan has one worker and uses a deliberate ceiling of ten List API
# calls per second. It is far below S3's documented scaling envelope, while
# keeping the customer's API request burst and the VM/database pressure
# predictable. SlowDown after the SDK retry budget receives exponential wait.
DISCOVERY_REQUEST_INTERVAL_SECONDS = 0.1
DISCOVERY_MAX_THROTTLE_RETRIES = 5
# Explicit network bounds prevent an interrupted TCP stream from holding the
# only real worker forever. A task-level retry preserves its multipart
# checkpoint and lets the worker resume the accepted OCI parts safely.
AWS_CLIENT_CONFIG = Config(connect_timeout=10, read_timeout=120, retries={"max_attempts": 4, "mode": "standard"})


def object_storage_client(signer, *, runtime=None, timeout=None):
    """Use the normal OCI SDK with an optional deployment endpoint."""
    if runtime is None:
        runtime = read_oci_runtime_config()
    endpoint = str(runtime.get("object_storage_endpoint_url") or "").strip()
    ca_bundle = str(runtime.get("object_storage_ca_bundle_path") or "").strip()
    config = {}
    options = {"service_endpoint": endpoint} if endpoint else {}
    if timeout is not None:
        options["timeout"] = timeout
    client = oci.object_storage.ObjectStorageClient(config, signer=signer, **options)
    # OCI's SDK does not map an arbitrary config ``cert_bundle`` field to its
    # HTTP session.  Private endpoints must explicitly use the configured CA.
    if ca_bundle:
        client.base_client.session.verify = ca_bundle
    return client

# Retrying an invalid policy, a missing bucket, or a malformed Batch request
# only produces charged calls and hides the actionable fault.  Keep this list
# deliberately conservative: unknown programming/configuration errors fail
# visibly, while known service/network pressure is retried by the durable task.
TRANSIENT_AWS_CODES = {
    "RequestTimeout", "RequestTimeoutException", "SlowDown", "Throttling",
    "ThrottlingException", "TooManyRequestsException", "RequestLimitExceeded",
    "InternalError", "ServiceUnavailable", "ServiceUnavailableException",
}
PERMANENT_AWS_CODES = {
    "AccessDenied", "AccessDeniedException", "AllAccessDisabled", "NoSuchBucket",
    "NoSuchKey", "NoSuchVersion", "InvalidRequest", "InvalidArgument",
    "InvalidManifestContent", "MalformedPolicyDocument", "ValidationException",
    "KMS.NotFoundException", "KMS.AccessDeniedException",
}


def actionable_aws_error_summary(error: Exception) -> str:
    """Keep AWS IAM/action evidence for an operator without retaining secrets.

    The generic health views deliberately expose only status and service code.
    A terminal worker task is different: AWS often states the exact missing
    IAM action and resource in ``Error.Message``.  Preserve that bounded
    evidence after redacting values which can occur in signed URLs/headers.
    """
    response = getattr(error, "response", None) or {}
    metadata = response.get("ResponseMetadata", {}) if isinstance(response, dict) else {}
    detail = response.get("Error", {}) if isinstance(response, dict) else {}
    metadata = metadata if isinstance(metadata, dict) else {}
    detail = detail if isinstance(detail, dict) else {}
    status, code = metadata.get("HTTPStatusCode"), detail.get("Code")
    operation = getattr(error, "operation_name", None)
    context = " ".join(
        ([f"HTTP {status}"] if isinstance(status, int) and 100 <= status <= 599 else [])
        + [value for value in (code, operation) if isinstance(value, str)
           and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", value)]
    )
    summary = f"{type(error).__name__}{f' ({context})' if context else ''}"
    if isinstance(error, RuntimeError) and re.fullmatch(
        r"AWS connection .+ has no configured MIGRATION role", str(error)
    ):
        return "AWS connection migration_role_arn is not configured; configure its roles before retrying"
    if isinstance(error, ParamValidationError):
        # Botocore's report may contain object keys or supplied values. Expose
        # only the parameter name and failure kind, never the raw report.
        report = str(getattr(error, "kwargs", {}).get("report", ""))
        match = re.search(r"(Missing required parameter|Invalid (?:type|length) for parameter)\s*(?:in input:\s*)?[\"']?([A-Za-z][A-Za-z0-9_.]*)", report)
        if match:
            return f"{summary}: {match.group(1)} {match.group(2)}"
        return summary
    message = redact_aws_message(detail.get("Message"))
    if message:
        summary = f"{summary}: {message}"
    request_id = metadata.get("RequestId")
    if isinstance(request_id, str) and re.fullmatch(r"[A-Za-z0-9-]{1,128}", request_id):
        summary += f" [AWS Request ID: {request_id}]"
    return summary


def safe_worker_error_summary(error: Exception) -> str:
    """Persist bounded AWS evidence, never arbitrary exception text or credentials."""
    if isinstance(error, RestoreSubmissionError):
        return f"Restore submission failed at {error.phase}: {error.reason}"
    if isinstance(error, (ClientError, ParamValidationError)):
        return actionable_aws_error_summary(error)
    response = getattr(error, "response", None) or {}
    metadata = response.get("ResponseMetadata", {}) if isinstance(response, dict) else {}
    details = response.get("Error", {}) if isinstance(response, dict) else {}
    status = metadata.get("HTTPStatusCode") or getattr(error, "status", None)
    code = details.get("Code") or getattr(error, "code", None)
    operation = getattr(error, "operation_name", None)
    parts = []
    if isinstance(status, int) and 100 <= status <= 599:
        parts.append(f"HTTP {status}")
    for value in (code, operation):
        if isinstance(value, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,79}", value):
            parts.append(value)
    suffix = " (" + " ".join(parts) + ")" if parts else ""
    return f"{type(error).__name__}{suffix}"


class RestoreSubmissionError(RuntimeError):
    """Persist only a controlled restore phase and sanitized failure reason."""

    def __init__(self, phase: str, reason: str):
        self.phase = phase
        self.reason = reason
        super().__init__(f"Restore submission failed at {phase}: {reason}")


def restore_submission_error(phase: str, error: Exception) -> RestoreSubmissionError:
    """Preserve safe AWS authorization evidence for a failed restore submission."""
    detail = str(error) if isinstance(error, RuntimeError) else ""
    region = r"[a-z]{2}(?:-[a-z]+)+-\d"
    mismatch = re.fullmatch(rf"Control bucket region mismatch: ({region}); restore source bucket is ({region})", detail)
    if mismatch:
        reason = f"control bucket region {mismatch.group(1)} differs from source region {mismatch.group(2)}"
    else:
        mismatch = re.fullmatch(rf"Source AWS region mismatch: configured ({region}), bucket is ({region})", detail)
        reason = (f"configured source region {mismatch.group(1)} differs from bucket region {mismatch.group(2)}"
                  if mismatch else actionable_aws_error_summary(error))
    return RestoreSubmissionError(phase, reason)


def classify_task_error(error: Exception) -> tuple[str, str]:
    """Classify an external failure and retain sanitized AWS diagnostic fields.

    Returns ``(retry|failed, safe_summary)``.  The SDK already retries bounded
    request attempts; this decision controls only the durable queue retry.
    """
    summary = safe_worker_error_summary(error)
    # Controlled phase wrappers retain their safe summary, while disposition
    # follows the original SDK failure (e.g. CreateJob timed out after acceptance).
    if (isinstance(error, RestoreSubmissionError) or
            isinstance(error, RuntimeError) and str(error).startswith('S3 Batch completion-report processing failed:')) and error.__cause__ is not None:
        error = error.__cause__
    response = getattr(error, "response", None) or {}
    if not isinstance(response, dict):
        response = {}
    metadata, details = response.get("ResponseMetadata", {}), response.get("Error", {})
    status = metadata.get("HTTPStatusCode") or getattr(error, "status", None)
    code = details.get("Code") or getattr(error, "code", None)
    name = type(error).__name__
    sqlstate = getattr(getattr(error, 'orig', None), 'sqlstate', None)
    if sqlstate in {'57014', '55P03', '40001', '40P01', '25P03'}:
        return "retry", summary
    if code in TRANSIENT_AWS_CODES or status in {429, 500, 502, 503, 504}:
        return "retry", summary
    if code in PERMANENT_AWS_CODES or (isinstance(status, int) and 400 <= status < 500):
        return "failed", summary
    if isinstance(error, (ConnectionError, TimeoutError, socket.timeout)) or name in {
        "EndpointConnectionError", "ConnectTimeoutError", "ReadTimeoutError", "ConnectionClosedError",
    }:
        return "retry", summary
    return "failed", summary


def restored_object_is_unavailable(error: Exception) -> bool:
    """Return whether a transfer hit an expired/unavailable restored copy.

    ``InvalidObjectState`` is the S3 response for an archived object that is
    not currently restored.  It is deliberately narrower than generic 4xx
    errors: permissions, deleted keys and malformed requests must remain
    independently actionable and must never be misrepresented as a billable
    restore re-approval.
    """
    if isinstance(error, ClientError):
        code = ((error.response or {}).get("Error") or {}).get("Code")
        return code in {"InvalidObjectState", "RestoreNotAvailable"}
    return False


def event(session, kind: str, message: str, source_id: int | None = None, wave_id: int | None = None,
          migration_project_id: int | None = None) -> None:
    """Record source-local evidence with its derived project context."""
    if migration_project_id is None:
        if source_id is not None:
            migration_project_id = session.scalar(select(Source.migration_project_id).where(
                Source.id == source_id
            ))
        elif wave_id is not None:
            wave_context = session.execute(select(Source.id, Source.migration_project_id)
                .join(Wave, Wave.source_id == Source.id).where(Wave.id == wave_id)).one_or_none()
            if wave_context:
                source_id, migration_project_id = wave_context
    session.add(Event(kind=kind, message=message, source_id=source_id, wave_id=wave_id,
                      migration_project_id=migration_project_id))
    publish_console_change_hint(session, kind=kind, source_id=source_id, wave_id=wave_id,
                                migration_project_id=migration_project_id)


def connection_values(connection: AwsConnection) -> dict[str, str]:
    """Read the current connection payload; credentials never enter PostgreSQL."""
    signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
    bundle = oci.secrets.SecretsClient({}, signer=signer).get_secret_bundle(connection.secret_ocid).data
    values = parse_aws_connection_payload(base64.b64decode(bundle.secret_bundle_content.content).decode("utf-8").strip())
    if values["aws_account_id"] != connection.aws_account_id:
        raise RuntimeError("AWS connection Secret account ID no longer matches its registered connection")
    return values


def aws_operation_config(source: Source, settings, *, _allow_unobserved_job=False) -> dict[str, str]:
    """Resolve the immutable source-specific AWS connection configuration."""
    if not source.aws_connection:
        raise RuntimeError("Source has no AWS connection; migrate or archive it before worker execution")
    connection = source.aws_connection
    # Schema v2 places credentials in Vault only. Roles live on the connection
    # and the control bucket on the regional profile selected by the source.
    region = source.aws_connection_region
    from app.region_route_guard import snapshot_matches_profile
    observed_region = getattr(source, 'aws_bucket_region', None)
    if (getattr(connection, 'archived_at', None) is not None or not region or not getattr(region, 'active', False)
            or not source.aws_region or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', getattr(region, 'control_bucket', None) or '')
            or region.aws_connection_id != connection.id or region.aws_region != source.aws_region
            or (not observed_region and not _allow_unobserved_job)
            or (observed_region and observed_region != source.aws_region)
            or not snapshot_matches_profile(getattr(source, 'aws_endpoint_snapshot_json', None), region)):
        raise RuntimeError('Source has no matching AWS regional profile; default control bucket is not allowed')
    values = connection_values(connection)
    migration_role = connection_role_arn(connection, values, "MIGRATION")
    batch_role = connection.batch_operations_role_arn
    control_bucket = region.control_bucket
    return {
        "access_key_id": values["access_key_id"],
        "secret_access_key": values["secret_access_key"],
        "migration_role_arn": migration_role,
        "batch_role_arn": batch_role,
        "control_bucket": control_bucket,
        # Generated IDs, never a human label, isolate manifests/reports.
        "control_prefix": f"raijin/connections/{source.aws_connection.id}/sources/{source.id}",
        "expected_account_id": values["aws_account_id"],
    }


def aws_clients(settings, region: str, source: Source, *, _auth_probe=False, _request_config=None,
                _allow_unobserved_job=False):
    # The SDK region is a separate argument from the source. Never let a
    # stale checkpoint or caller route a correctly profiled source elsewhere.
    if not source or not region or region != source.aws_region:
        raise RuntimeError('AWS client region does not match the source region')
    if not _auth_probe:
        from sqlalchemy.orm import object_session
        owner_session = object_session(source)
        if owner_session is not None:
            aws_auth_blocker.require_available(owner_session, source)
    values = (aws_operation_config(source, settings, _allow_unobserved_job=True)
              if _allow_unobserved_job else aws_operation_config(source, settings))
    connection = source.aws_connection
    if not connection:
        raise RuntimeError("Source has no AWS connection")
    # The frozen source snapshot must match the associated regional profile;
    # missing or incompatible legacy snapshots were rejected above.
    endpoints = source_endpoint_configuration(source)
    addressing_style = endpoints["s3_addressing_style"]
    sts_endpoint = endpoints["sts_endpoint_url"]
    s3_endpoint = endpoints["s3_endpoint_url"]
    s3control_endpoint = endpoints["s3control_endpoint_url"]
    verify = endpoints["tls_ca_bundle_path"] or True
    base_config=AWS_CLIENT_CONFIG if _request_config is None else AWS_CLIENT_CONFIG.merge(_request_config)
    config = base_config.merge(Config(s3={"addressing_style": addressing_style}))
    bootstrap = audited_session(
        aws_access_key_id=values["access_key_id"],
        aws_secret_access_key=values["secret_access_key"],
        region_name=region,
        audit_context={"source_id": source.id, "connection_id": connection.id},
    )
    sts = bootstrap.client("sts", config=config, endpoint_url=sts_endpoint, verify=verify)

    def refresh_assumed_role() -> dict[str, str]:
        """Return botocore refresh metadata for a fresh migration-role session.

        Continuous lanes routinely outlive the one-hour STS session. Static
        credentials let an otherwise healthy lane collapse into repeated 403
        responses after that hour, both against AWS endpoints. Botocore
        serializes refreshes and renews these credentials before expiration
        while every S3 client keeps the same thread-safe session provider.
        """
        assumed = sts.assume_role(
            RoleArn=values["migration_role_arn"],
            RoleSessionName="raijin-data-migration-worker",
            DurationSeconds=3600,
        )["Credentials"]
        expiration = assumed["Expiration"]
        expiry_time = (
            expiration.astimezone(timezone.utc).isoformat()
            if isinstance(expiration, datetime) else str(expiration)
        )
        return {
            "access_key": assumed["AccessKeyId"],
            "secret_key": assumed["SecretAccessKey"],
            "token": assumed["SessionToken"],
            "expiry_time": expiry_time,
        }

    botocore_session = get_botocore_session()
    botocore_session._credentials = RefreshableCredentials.create_from_metadata(
        metadata=refresh_assumed_role(),
        refresh_using=refresh_assumed_role,
        method="sts-assume-role",
    )
    botocore_session.set_config_variable("region", region)
    session = audited_session(
        botocore_session=botocore_session,
        audit_context={"source_id": source.id, "connection_id": connection.id},
    )
    account_id = session.client("sts", config=config, endpoint_url=sts_endpoint, verify=verify).get_caller_identity()["Account"]
    if values["expected_account_id"] and account_id != values["expected_account_id"]:
        raise RuntimeError("Assumed AWS account does not match the registered AWS connection")
    return (
        session.client("s3", config=config, endpoint_url=s3_endpoint, verify=verify),
        session.client("s3control", config=config, endpoint_url=s3control_endpoint, verify=verify),
        account_id,
    )


def worker_can_reclaim_lease(task_worker_id: str | None, lease_expires_at, now) -> bool:
    """Whether this single-VM worker may recover an interrupted task now."""
    return task_worker_id == WORKER_ID or not lease_expires_at or lease_expires_at < now


@contextmanager
def task_lease_heartbeat(task_id: int, lease_seconds: int):
    """Renew a long-running task lease from an independent DB session.

    AWS calls can legitimately outlive the default five-minute lease. The
    heartbeat prevents another worker process from reclaiming the same durable
    task while the original process is still polling or waiting on SDK retries.
    """
    stop = threading.Event()
    interval = max(5, min(60, max(1, lease_seconds) // 3))

    def renew() -> None:
        while not stop.wait(interval):
            try:
                with SessionLocal() as heartbeat_session:
                    heartbeat_session.execute(update(Task).where(
                        Task.id == task_id,
                        Task.state == TaskState.RUNNING,
                        Task.worker_id == WORKER_ID,
                    ).values(lease_expires_at=utcnow() + timedelta(seconds=lease_seconds)))
                    heartbeat_session.commit()
            except Exception as error:
                print(f"task lease heartbeat failed for task {task_id}: {type(error).__name__}", flush=True)

    thread = threading.Thread(target=renew, name=f"task-{task_id}-lease-heartbeat", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        # An outstanding DB heartbeat is still local work. Do not acknowledge
        # a maintenance boundary while that thread can write after we return.
        # If it stalls, the outer operation remains registered and the host
        # drain timeout diagnoses it instead of pretending the worker is idle.
        thread.join()


def claim_task(session, lease_seconds: int, allowed_kinds: frozenset[str] | None = None) -> Task | None:
    from app.main import source_region_aligned_condition
    if maintenance.locked_control(session.connection(), shared=True)["active"]:
        session.rollback()
        return None
    now = utcnow()
    # The worker id is stable for this single-VM architecture.  After a
    # controlled service/VM restart, the replacement process can therefore
    # reclaim *its own* in-flight lease immediately and resume a multipart
    # checkpoint instead of idling until the previous lease timeout. A task
    # owned by another worker remains protected until that lease expires.
    available = (Task.state == TaskState.READY) | (
        (Task.state == TaskState.RUNNING) & (
            (Task.lease_expires_at < now) | (Task.worker_id == WORKER_ID)
        )
    )
    query = select(Task).join(Wave).join(Source).outerjoin(
        MigrationProject, Source.migration_project_id == MigrationProject.id
    ).where(
        available, Task.available_at <= now, Wave.status != "PAUSED", Source.archived_at.is_(None),
        or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED"),
    )
    # Poll accepted restores. A running transfer dispatcher may recover only
    # to settle its leases; the batch gate below prevents new object claims.
    # Never reclaim a restore submission into fresh AWS I/O while unaligned.
    query = query.where(or_(and_(Task.state == TaskState.RUNNING,
            Task.kind == 'TRANSFER_CONTINUOUS'),
        Task.kind.not_in((*PREPARATION_KINDS, 'TRANSFER_CONTINUOUS')),
        source_region_aligned_condition()))
    blocked_sources = aws_auth_blocker.blocked_source_ids(session)
    if blocked_sources:
        query = query.where(or_(Task.kind == 'VERIFY_WAVE', Source.id.not_in(blocked_sources), Task.state == TaskState.RUNNING))
    # Recheck a cross-configuration pause/failure even after submission was
    # queued. Filter before LIMIT: held work must not starve accepted-job polls.
    # Running operations retain their normal durable recovery path.
    if allowed_kinds is None or not PREPARATION_KINDS.isdisjoint(allowed_kinds):
        query = query.where(or_(Task.kind.not_in(PREPARATION_KINDS),Task.state != TaskState.READY,
            Wave.pipeline_run_id.is_(None),
            Wave.pipeline_run_id.not_in(import_pipeline_pool.blocked_submission_runs())))
        # Recover RUNNING leases so Sei can park their checkpoint on rollback.
        # Do not spend attempts or hide accepted-job polls behind held READY work.
        query = query.where(or_(Task.state != TaskState.READY,
            Task.kind != 'PREPARE_STANDARD', express_priority.standard_preparable(Task.wave_id, session)))
    if allowed_kinds is not None:
        query = query.where(Task.kind.in_(allowed_kinds))
    if (not express_priority.PILOT_ENABLED or express_priority.APPROVED_BATCH is not None) and (
            allowed_kinds is None or 'TRANSFER_CONTINUOUS' in allowed_kinds):
        # A dispatcher belongs to its source, not just its anchor wave. Keep
        # P0 anchors that can serve ordinary or scoped work, and allow lease recovery.
        # Otherwise parked dispatchers can fill the entire claim window.
        other = Wave.__table__.alias('dispatch_wave')
        ready = select(TransferQueueItem.id).join(
            other, other.c.id == TransferQueueItem.wave_id
        ).where(
            TransferQueueItem.source_id == Source.id,
            TransferQueueItem.state.in_([TransferQueueState.READY, TransferQueueState.RETRY_WAIT,
                                         TransferQueueState.MULTIPART_RESUME]),
            or_(TransferQueueItem.retry_at.is_(None), TransferQueueItem.retry_at <= now),
            other.c.status.not_in(['PAUSED', 'RESTORE_REAPPROVAL_REQUIRED']),
            express_priority.dispatchable(TransferQueueItem, session, now=now),
        ).correlate(Source).exists()
        query = query.where(or_(Task.kind != 'TRANSFER_CONTINUOUS', Task.state != TaskState.READY,
                                express_priority.ordinary(Task.wave_id), ready))
    candidates = list(session.scalars(
        query.order_by(Task.available_at, Task.id)
        .with_for_update(skip_locked=True, of=Task).limit(64)
    ))
    task = None
    # An interrupted dispatcher always resumes its own durable task before a
    # new global decision. Its multipart checkpoint and link lease remain the
    # authoritative safety boundary.
    for candidate in candidates:
        if candidate.state == TaskState.RUNNING and candidate.wave.source_id in blocked_sources:
            # Only own/expired leases reached this query. Reclaim to release
            # checkpoints locally; the AWS guard will hold without I/O.
            task = candidate
            break
        if candidate.kind == "TRANSFER_CONTINUOUS" and candidate.state == TaskState.RUNNING and candidate.worker_id == WORKER_ID:
            task = candidate
            break
    if task is None:
        for candidate in candidates:
            if candidate.kind != "TRANSFER_CONTINUOUS":
                task = candidate
                break
    if task is None:
        # The host has one physical network ceiling. Do not allow independent
        # source dispatchers to each allocate that ceiling concurrently.
        live_dispatcher = session.scalar(select(Task.id).where(
            Task.kind == "TRANSFER_CONTINUOUS",
            Task.state == TaskState.RUNNING,
            Task.lease_expires_at >= now,
        ).limit(1))
        if live_dispatcher is None:
            transfer_candidates = [candidate for candidate in candidates if candidate.kind == "TRANSFER_CONTINUOUS"]
            # A busy ordinary queue must not keep the single authorized
            # dispatcher outside every page. Reuse the complete claim filters;
            # global expiry and capacity still decide who gets the slot.
            if len(transfer_candidates) == 64 and express_priority.ui_build():
                from app import express_import
                owners = set(session.scalars(select(Wave.source_id).where(
                    Wave.id.in_(select(express_import.active.c.wave_id)))))
                owners.difference_update(t.wave.source_id for t in transfer_candidates)
                for owner_id in sorted(owners):
                    extra = session.scalar(query.where(Task.kind == 'TRANSFER_CONTINUOUS',
                        Task.state == TaskState.READY, Source.id == owner_id)
                        .order_by(Task.available_at, Task.id).with_for_update(skip_locked=True, of=Task).limit(1))
                    if extra:
                        transfer_candidates.append(extra)
            holds = []
            selected_item = select_global_transfer_lane_candidate(
                session, {candidate.wave.source_id for candidate in transfer_candidates}, now,
                express_holds=holds
            )
            if holds:
                from app import express_decisions
                if selected_item is None:
                    express_decisions.idle(session, holds[0])
                    return None
                express_decisions.record(session, *holds[0])
            if selected_item is not None:
                task = next((candidate for candidate in transfer_candidates
                             if candidate.wave.source_id == selected_item.source_id), None)
    if not task:
        return None
    resumed_continuous = (
        task.kind == "TRANSFER_CONTINUOUS"
        and str(task.error or "").startswith("Raiju graceful shutdown")
        and (task.state == TaskState.READY or task.worker_id == WORKER_ID)
    )
    task.state, task.worker_id = TaskState.RUNNING, WORKER_ID
    if resumed_continuous:
        # The durable shutdown event remains the audit evidence. Once the
        # dispatcher is actually reclaimed, presenting that recovered
        # condition as its current error is misleading.
        task.error = None
    task.attempts += 1
    task.lease_expires_at = now + timedelta(seconds=lease_seconds)
    event(session, "TASK_CLAIMED", f"Task {task.id} claimed by {WORKER_ROLE} worker", wave_id=task.wave_id)
    session.commit()
    return task


def claim_discovery_job(session, lease_seconds: int) -> DiscoveryJob | None:
    """Claim one source discovery from its own durable queue."""
    from app.main import source_region_aligned_condition
    if maintenance.locked_control(session.connection(), shared=True)["active"]:
        session.rollback()
        return None
    now = utcnow()
    available = (DiscoveryJob.state == TaskState.READY) | (
        (DiscoveryJob.state == TaskState.RUNNING) & (
            (DiscoveryJob.lease_expires_at < now) | (DiscoveryJob.worker_id == WORKER_ID)
        )
    )
    allowed = DiscoveryJob.mode.is_distinct_from('INCREMENTAL_PREFIX')
    preparation = express_priority.preparation_scope(session)
    if preparation is not None:
        allowed = or_(allowed, preparation.job_filter(DiscoveryJob))
    job = session.scalar(
        select(DiscoveryJob).join(Source).outerjoin(
            MigrationProject, Source.migration_project_id == MigrationProject.id
        )
        .where(
            available, DiscoveryJob.available_at <= now,
            True if express_priority.incremental_discovery_enabled() else allowed,
            or_(Source.id.not_in(aws_auth_blocker.blocked_source_ids(session)), DiscoveryJob.state == TaskState.RUNNING),
            source_region_aligned_condition(),
            or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED"),
        )
        .order_by(DiscoveryJob.available_at, DiscoveryJob.id)
        .with_for_update(skip_locked=True, of=DiscoveryJob).limit(1)
    )
    if not job:
        return None
    job.state, job.worker_id = TaskState.RUNNING, WORKER_ID
    if job.processing_started_at is None:
        job.processing_started_at = now
    job.attempts += 1
    job.lease_expires_at = now + timedelta(seconds=max(lease_seconds, 300))
    if job.mode in ('INCREMENTAL_PREFIX', 'P0_RECURRING'):
        # Session.commit expires ORM columns. A reload after a restart with
        # the same worker ID must not silently adopt the replacement claim.
        job._incremental_claim = (job.id, job.attempts, job.worker_id, job.lease_expires_at)
    event(session, "DISCOVERY_JOB_CLAIMED", f"Discovery job {job.id} claimed by real worker", source_id=job.source_id)
    session.commit()
    return job


class DiscoveryJobCancelled(Exception):
    """The operator stopped this discovery in a separate transaction."""


class DiscoveryMaintenancePause(GracefulWorkerShutdown):
    """A discovery was returned to its last durable checkpoint, not cancelled."""


class DiscoveryResourcePause(DiscoveryMaintenancePause):
    """Cooperative resource deferral, not an operational failure or new scan."""


def discovery_resource_reason(job):
    try:
        return host_resources.pressure(DISCOVERY_RESOURCE_PROBE.sample(),
            resuming=str(getattr(job, 'error', '') or '').startswith('RESOURCE_'))
    except host_resources.Unavailable:
        return 'RESOURCE_TELEMETRY_UNAVAILABLE'


def release_discovery_for_maintenance(session, job, *, resource_reason=None, region_reason=None):
    claim = getattr(job, '_incremental_claim', None)
    with session.no_autoflush:
        identity, expected_attempt, expected_owner, expected_lease = claim or (
            job.id, job.attempts, job.worker_id, job.lease_expires_at)
    session.rollback()
    # Serialize the hold with cancellation; never resurrect a CANCELLED job
    # if the operator committed after the caller's non-locking status probe.
    discovery_transaction_limits(session)
    job = session.scalar(select(DiscoveryJob).where(DiscoveryJob.id == identity)
                         .execution_options(populate_existing=True).with_for_update())
    current_lease = _utc_timestamp(job.lease_expires_at) if job and job.lease_expires_at else None
    expected_lease = _utc_timestamp(expected_lease) if expected_lease else None
    if (job is None or job.state != TaskState.RUNNING
            or ((region_reason or job.mode == 'INCREMENTAL_PREFIX')
                and (job.worker_id != expected_owner or job.attempts != expected_attempt
                     or current_lease != expected_lease))):
        session.rollback()
        raise DiscoveryJobCancelled(f"Discovery job #{identity} is no longer running")
    source = session.get(Source, job.source_id)
    if source and source.discovery_started_at and job.mode not in ('IMPORT_MISSING_KEYS', 'INCREMENTAL_PREFIX', 'P0_RECURRING'):
        started = source.discovery_started_at
        if started.tzinfo is None:
            started = started.replace(tzinfo=timezone.utc)
        source.discovery_elapsed_seconds = float(source.discovery_elapsed_seconds or 0) + max(0, (utcnow() - started).total_seconds())
        source.discovery_started_at = None
        source.status = "DISCOVERY_QUEUED"
    job.state, job.worker_id, job.lease_expires_at = TaskState.READY, None, None
    job.attempts = max(0, int(job.attempts or 0) - 1)
    if region_reason:
        previous = job.error
        job.error = region_reason
        job.available_at = utcnow() + timedelta(seconds=DISCOVERY_RESOURCE_RETRY_SECONDS)
        if previous != region_reason:
            event(session, 'DISCOVERY_REGION_CHECKPOINT',
                  'Discovery aguardando alinhamento regional; checkpoints confirmados preservados.', source_id=job.source_id)
    elif resource_reason:
        previous = job.error
        job.error = resource_reason
        job.available_at = utcnow() + timedelta(seconds=DISCOVERY_RESOURCE_RETRY_SECONDS)
        if previous != resource_reason:
            event(session, "DISCOVERY_RESOURCE_CHECKPOINT", "Discovery deferred by " + resource_reason +
                  "; committed S3/file checkpoints retained; automatic retry after resource recovery.", source_id=job.source_id)
    else:
        event(session, "DISCOVERY_MAINTENANCE_CHECKPOINT", "Discovery held at its last durable checkpoint; no progress was discarded from committed pages.", source_id=job.source_id)
    session.commit()


def ensure_discovery_region(session, job: DiscoveryJob) -> None:
    """Park a running discovery at its last durable cursor if its route changed."""
    if not persisted_source_region_ready(session, job.source_id):
        release_discovery_for_maintenance(session, job, region_reason='REGION_ALIGNMENT_REQUIRED')
        raise DiscoveryMaintenancePause('Discovery held for regional alignment')
    if job.error == 'REGION_ALIGNMENT_REQUIRED':
        job.error = None


def ensure_discovery_job_active(session, job: DiscoveryJob, *, lock: bool = False) -> None:
    """Read durable state without flushing stale ORM fields over cancellation.

    A row lock before each checkpoint/completion serializes the worker's
    commit against the operator's cancellation request.
    """
    if discovery_transaction_remaining(session) <= 0:
        release_discovery_for_maintenance(session, job, resource_reason='RESOURCE_PRESSURE_TRANSACTION')
        raise DiscoveryResourcePause('RESOURCE_PRESSURE_TRANSACTION')
    discovery_transaction_limits(session, track=lock)
    statement = select(DiscoveryJob.state).where(DiscoveryJob.id == job.id)
    if lock:
        statement = statement.with_for_update()
    with session.no_autoflush:
        state = session.scalar(statement)
    if state != TaskState.RUNNING:
        session.rollback()
        raise DiscoveryJobCancelled(f"Discovery job #{job.id} is {state}")
    if discovery_transaction_remaining(session) <= 0:
        release_discovery_for_maintenance(session, job, resource_reason='RESOURCE_PRESSURE_TRANSACTION')
        raise DiscoveryResourcePause('RESOURCE_PRESSURE_TRANSACTION')
    if worker_shutdown_requested():
        release_discovery_for_maintenance(session, job)
        raise DiscoveryMaintenancePause('Discovery held for graceful worker shutdown')
    if maintenance.is_active(session.get_bind()):
        release_discovery_for_maintenance(session, job)
        raise DiscoveryMaintenancePause("Discovery held for maintenance")
    resource_reason = discovery_resource_reason(job)
    if resource_reason:
        release_discovery_for_maintenance(session, job, resource_reason=resource_reason)
        raise DiscoveryResourcePause(resource_reason)
    if str(getattr(job, 'error', '') or '').startswith('RESOURCE_'):
        job.error = None
        event(session, 'DISCOVERY_RESOURCE_RESUMED', 'Discovery resumed at its durable checkpoint after resource recovery.',
              source_id=job.source_id)
    session.info['discovery_last_guard'] = time.monotonic()


def discovery_transaction_remaining(session):
    transaction = session.get_transaction()
    observed, started = session.info.get('discovery_transaction_clock', (None, 0))
    if transaction is None or observed is not transaction:
        return DISCOVERY_TRANSACTION_SECONDS
    return DISCOVERY_TRANSACTION_SECONDS - (time.monotonic() - started)


def discovery_transaction_limits(session, *, track=True):
    """Local to each page transaction; never change the API/transfer pool."""
    transaction = session.get_transaction()
    observed, _started = session.info.get('discovery_transaction_clock', (None, 0))
    if transaction is None:
        session.begin()
        transaction = session.get_transaction()
    if observed is not transaction:
        if track:
            session.info['discovery_transaction_clock'] = (transaction, time.monotonic())
        else:
            session.info.pop('discovery_transaction_clock', None)
    if session.get_bind().dialect.name == 'postgresql':
        milliseconds = max(1, min(5000, int(discovery_transaction_remaining(session) * 1000)))
        with session.no_autoflush:
            session.execute(text("SET LOCAL lock_timeout='500ms'"))
            session.execute(text(f"SET LOCAL statement_timeout='{milliseconds}ms'"))
            session.execute(text("SET LOCAL idle_in_transaction_session_timeout='60s'"))


def discovery_chunk_guard(session, job):
    """Cheap per-row deadline, with durable checks at most one second apart.

    A deadline rolls back this bounded chunk. An already-running statement is
    still governed by its SQL timeout; this is not a hard thread interruption.
    """
    if (worker_shutdown_requested() or discovery_transaction_remaining(session) <= 0 or
            time.monotonic() - session.info.get('discovery_last_guard', 0) >= 1):
        ensure_discovery_job_active(session, job)


def discovery_wait(session, job, seconds):
    """Throttle/backoff remains responsive to maintenance and SIGTERM."""
    until = time.monotonic() + max(0, seconds)
    while time.monotonic() < until:
        if job:
            ensure_discovery_job_active(session, job)
        time.sleep(min(1, max(0, until - time.monotonic())))


def prepare_discovery_statistics(session, source, job):
    if job:
        ensure_discovery_job_active(session, job, lock=True)
    else:
        discovery_transaction_limits(session)
    session.execute(select(Source.id).where(Source.id == source.id).with_for_update()).scalar_one()
    discovery_statistics.prepare(session, source, job)
    session.commit()
    done = False
    while not done:
        if job:
            ensure_discovery_job_active(session, job, lock=True)
            job.lease_expires_at = utcnow() + timedelta(seconds=300)
        else:
            discovery_transaction_limits(session)
        session.execute(select(Source.id).where(Source.id == source.id).with_for_update()).scalar_one()
        done = discovery_statistics.baseline_page(session, source, job, ObjectRecord.__table__)
        session.commit()
        if not done:
            discovery_wait(session, job, .01)


def account_discovery_inserts(session, source, job, rows):
    discovery_statistics.apply(session, source.id, job,
        [(item.get('storage_class'), 1, int(item['size_bytes'])) for item in rows])


def finish_discovery_statistics(session, source, job):
    discovery_statistics.finish(session, source, job)


def discovery_database_work(function):
    @wraps(function)
    def guarded(session, source, settings, job=None):
        identity = getattr(job, 'id', None) if job is not None else None
        try:
            return function(session, source, settings, job)
        except DBAPIError as error:
            code = getattr(error.orig, 'sqlstate', None) or getattr(error.orig, 'pgcode', None)
            session.rollback()
            if identity is not None and code in {'57014', '55P03', '25P03'}:
                durable_job = session.get(DiscoveryJob, identity)
                if durable_job is not None:
                    release_discovery_for_maintenance(session, durable_job,
                        resource_reason='RESOURCE_PRESSURE_DATABASE')
                    raise DiscoveryResourcePause('RESOURCE_PRESSURE_DATABASE') from None
            raise
    return guarded


def succeed(session, task: Task, next_kind: str | None = None) -> None:
    if next_kind:
        session.add(Task(wave_id=task.wave_id, kind=next_kind))
    task.state, task.lease_expires_at, task.error = TaskState.SUCCEEDED, None, None
    event(session, "TASK_SUCCEEDED", f"Real worker completed {task.kind}", wave_id=task.wave_id)
    session.commit()


def _wake_delayed_express_dispatcher(session, lane, source_id, now):
    """Wake a waiting source, not the delayed file or a failed worker."""
    if lane.state != TaskState.READY or _utc_timestamp(lane.available_at) <= now:
        return
    # A delayed P0 can be the source's only dispatcher even after rollback.
    # Never bypass worker backoff or move a task owned by another worker.
    pristine = select(Task).where(
        Task.id == lane.id, Task.wave_id == lane.wave_id,
        Task.kind == 'TRANSFER_CONTINUOUS', Task.state == TaskState.READY,
        Task.available_at == lane.available_at, Task.worker_id.is_(None), Task.lease_expires_at.is_(None),
        Task.error.is_(None), Task.attempts == 0, Task.failure_count == 0,
    )
    anchor_filter = express_priority.requires_window(Task.wave_id)
    approved = express_priority.dispatch_scope(session)[1]
    if approved is not None and source_id == approved.source_id:
        # A deferred ordinary retry can also own the source's only dispatcher.
        # Probe before locking it; the actual claim still checks admission again.
        is_express = session.scalar(pristine.with_only_columns(anchor_filter))
        if is_express is None:
            return
        if not is_express:
            item = express_priority.candidate(session, {source_id}, now)
            if item is None or not approved.matches_item(session, item):
                return
            anchor_filter = ~anchor_filter
    task = session.scalar(pristine.where(anchor_filter).with_for_update(skip_locked=True)
                          .execution_options(populate_existing=True))
    if task and _continuous_ready_item_count(session, source_id, now):
        task.available_at = now


def ensure_transfer_task(session, wave: Wave, settings=None) -> bool:
    """Ensure the source-scoped continuous lane has one Raiju dispatcher.

    The durable task anchors operational history to the first eligible wave,
    but it consumes object-level items from every eligible wave of the source.
    That distinction keeps waves as restore/accounting boundaries without
    allowing one partially restored wave to monopolize copy capacity.
    """
    source = wave.source
    if continuous_transfer_drain_requested(session, source.id):
        return False
    # A previous Raiju can disappear after it claims an object but before it
    # records the next dispatcher. Recover the object *before* looking for a
    # live task or an eligible item, otherwise an expired LEASED row is
    # invisible forever to the normal READY-only admission query.
    recover_expired_continuous_item_leases(session, source)
    if aws_auth_blocker.is_blocked(session, source):
        return False
    live_lane = session.execute(select(Task.id, Task.wave_id, Task.state, Task.available_at).join(Wave).join(Source).where(
        Task.kind == "TRANSFER_CONTINUOUS",
        Task.state.in_([TaskState.READY, TaskState.RUNNING]),
        Wave.source_id == source.id,
        Wave.status != "PAUSED",
        Source.archived_at.is_(None),
    ).limit(1)).first()
    if live_lane is not None:
        _wake_delayed_express_dispatcher(session, live_lane, source.id, utcnow())
        return False
    setup_backoff = session.scalar(select(Task.id).join(Wave).where(
        Wave.source_id == source.id, Task.kind == "TRANSFER_CONTINUOUS",
        Task.state == TaskState.FAILED, Task.available_at > utcnow(),
    ).limit(1))
    if setup_backoff is not None:
        return False
    # Leases and retry delays are wall-clock concerns.  Deadline scoring uses
    # the source clock, used by a source execution.
    refresh_transfer_queue_priorities(session, source.id, now=_continuous_source_now(source))
    now = utcnow()
    boundary = case((TransferQueueItem.retry_at.is_not(None), TransferQueueItem.retry_at), else_=now)
    approved = express_priority.dispatch_scope(session)[1]
    scoped = approved is not None and source.id == approved.source_id
    if scoped:
        # Never park an entire source behind a future P0 when another
        # eligible file can already use its dispatcher.
        release = express_priority.release_time(TransferQueueItem)
        boundary = case((express_priority.ordinary(TransferQueueItem.wave_id), boundary),
                        (release > now, release), else_=now)
    selected_row = session.execute(select(TransferQueueItem, boundary.label('dispatch_at')).join(
        Wave, Wave.id == TransferQueueItem.wave_id).join(Source).where(
        TransferQueueItem.source_id == source.id,
        express_priority.dispatchable(TransferQueueItem, session),
        TransferQueueItem.state.in_([
            TransferQueueState.READY,
            TransferQueueState.MULTIPART_RESUME,
            TransferQueueState.RETRY_WAIT,
        ]),
        Wave.status != "PAUSED", Source.archived_at.is_(None),
    ).order_by(
        # A delayed retry remains durable work.  Its dispatcher is queued for
        # the retry boundary instead of being lost after a previous batch
        # succeeds, while immediately eligible work still wins by priority.
        boundary,
        TransferQueueItem.priority_score.desc(),
        TransferQueueItem.restore_expires_at.is_(None),
        TransferQueueItem.restore_expires_at,
        TransferQueueItem.available_at,
        TransferQueueItem.id,
    ).limit(1)).first()
    if selected_row is None:
        return False
    item, dispatch_at = selected_row
    selected = session.get(Wave, item.wave_id)
    scheduled_at = _utc_timestamp(dispatch_at) if scoped or item.state == TransferQueueState.RETRY_WAIT else now
    session.add(Task(
        wave_id=selected.id,
        kind="TRANSFER_CONTINUOUS",
        available_at=max(now, scheduled_at),
    ))
    event(
        session,
        "CONTINUOUS_TRANSFER_DISPATCHER_QUEUED",
        f"Raikou queued the continuous transfer dispatcher from wave '{selected.name}'; "
        f"next item priority {item.priority_score}/100 ({item.priority_band})"
        f"{' after its retry boundary' if scheduled_at > now and item.retry_at else ''}.",
        source_id=source.id,
        wave_id=selected.id,
    )
    return True


def recover_legacy_namespace_configuration_failures(session) -> int:
    """Resume only legacy transfer tasks blocked before namespace auto-discovery.

    Older releases marked this local configuration omission as permanent even
    though no S3 or OCI object operation had begun.  Once the current runtime
    can resolve the tenancy namespace through the Instance Principal, returning
    those exact dispatchers to READY is safe and avoids an unnecessary paid
    restore/reprocess cycle.
    """
    tasks = list(session.scalars(select(Task).join(Wave).join(Source).where(
        Task.kind == "TRANSFER_CONTINUOUS",
        Task.state == TaskState.FAILED,
        Task.error.contains(LEGACY_NAMESPACE_CONFIGURATION_ERROR),
        Wave.status == "FAILED",
        Source.archived_at.is_(None),
    )))
    if not tasks:
        return 0
    try:
        runtime = read_oci_runtime_config()
        resolve_object_storage_namespace(
            oci.auth.signers.InstancePrincipalsSecurityTokenSigner(), runtime
        )
    except Exception:
        return 0

    recovered = 0
    for task in tasks:
        task.state, task.worker_id, task.lease_expires_at = TaskState.READY, None, None
        task.available_at = utcnow()
        task.error = None
        wave = session.get(Wave, task.wave_id)
        if wave:
            wave.status = "TRANSFERRING"
            event(
                session,
                "TRANSFER_NAMESPACE_AUTO_RECOVERED",
                "Transfer dispatcher resumed after OCI Object Storage namespace auto-discovery; no new AWS restore was submitted.",
                source_id=wave.source_id,
                wave_id=wave.id,
            )
        recovered += 1
    if recovered:
        session.commit()
    return recovered


REFILL_EXTRA_PAGES = 7
REFILL_SECONDS = 3.0
REFILL_WAVE_STATES = ("RESTORING", "RESTORE_DRAINING", "RESTORED", "TRANSFER_DRAINING")


def _admit_transfer_page(session, wave):
    if wave.transfer_release_policy != "AS_OBJECTS_AVAILABLE" and session.scalar(
        select(ObjectRecord.id).where(ObjectRecord.wave_id == wave.id,
            ObjectRecord.state.in_((ObjectState.RESTORE_REQUESTED,
                ObjectState.RESTORE_REQUEST_ACCEPTED, ObjectState.RESTORING))).limit(1)
    ) is not None:
        return 0
    return enqueue_available_transfer_objects(session, wave)


def refill_transfer_pages(session, full_pages, checkpoint):
    """Controller only, after the normal pass committed. Never hold locks across pages."""
    from collections import deque
    from app.main import TRANSFER_LANE_ADMISSION_PAGE_SIZE
    pending = deque(full_pages)
    deadline = time.monotonic() + REFILL_SECONDS
    for _ in range(REFILL_EXTRA_PAGES):
        if not pending or time.monotonic() >= deadline:
            break
        checkpoint()
        wave_id = pending.popleft()
        wave = session.scalar(select(Wave).join(Source).outerjoin(
            MigrationProject, MigrationProject.id == Source.migration_project_id
        ).where(Wave.id == wave_id, Wave.status.in_(REFILL_WAVE_STATES),
            Source.archived_at.is_(None),
            or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED"))
            .execution_options(populate_existing=True))
        if wave and _admit_transfer_page(session, wave) == TRANSFER_LANE_ADMISSION_PAGE_SIZE:
            pending.append(wave_id)
        session.commit()


def reconcile_restored_transfer_lane(session, settings=None, *, full_pages=None) -> int:
    """Release the next eligible wave when Raiju's transfer lane is free.

    Restore polling is intentionally not the sole place that releases a
    transfer.  A poll can finish while a Raiju batch is active; without this
    reconciliation durable, available objects could remain idle after that
    batch drains.  There is no percentage threshold: object availability is
    the release condition for the continuous lane.

    The ordering and single-lane rules stay centralized in
    :func:`ensure_transfer_task`.  This pass merely retries the durable
    hand-off on subsequent governance cycles.
    """
    from app.main import TRANSFER_LANE_ADMISSION_PAGE_SIZE
    released = 0
    waves = session.scalars(
        select(Wave)
        .join(Source)
        .where(
            Wave.status.in_(REFILL_WAVE_STATES),
            Source.archived_at.is_(None),
        )
        .order_by(Wave.source_id, Wave.planned_transfer_start_at, Wave.id)
    )
    for wave in waves:
        # Releases are idempotent. This also migrates any already-restored
        # operational work from the former wave-exclusive executor to the
        # continuous lane without another AWS call.
        admitted = _admit_transfer_page(session, wave)
        if full_pages is not None and admitted == TRANSFER_LANE_ADMISSION_PAGE_SIZE:
            full_pages.append(wave.id)
        if ensure_transfer_task(session, wave, settings):
            released += 1
            event(
                session,
                "RESTORED_TRANSFER_RECONCILED",
                "Restored wave promoted after its transfer lane became available",
                source_id=wave.source_id,
                wave_id=wave.id,
            )
    return released


def retry_classification(task: Task, error: Exception | str) -> str:
    """Classify retry evidence without turning a transient into a failure."""
    message = str(error).lower()
    if task.kind in RAIKOU_RESTORE_TASK_KINDS or any(
        token in message for token in ("restore", "not restored", "invalidobjectstate")
    ):
        return "RESTORE_AVAILABILITY"
    if task.kind == "TRANSFER_CONTINUOUS" or any(
        token in message for token in ("timeout", "connection", "throttle", "multipart")
    ):
        return "TRANSFER_TRANSIENT"
    if any(token in message for token in ("aws", "oci", "credential", "accessdenied")):
        return "CONTROL_PLANE_TRANSIENT"
    return "UNCLASSIFIED_TRANSIENT"


def schedule_restore_check(session, task, delay):
    """Normal monitoring is not a failed attempt. Preserve prior failure history."""
    task.state, task.lease_expires_at = TaskState.READY, None
    task.available_at = utcnow() + timedelta(seconds=delay)
    task.error = None
    event(session, "RESTORE_POLL_SCHEDULED",
          f"Task {task.id}: next restore check in {format_duration(delay)}", wave_id=task.wave_id)
    session.commit()


def retry(session, task: Task, error: Exception | str, seconds: int | None = None) -> None:
    delay = seconds if seconds is not None else min(1800, max(60, task.attempts * 60))
    task.state, task.lease_expires_at = TaskState.READY, None
    task.available_at = utcnow() + timedelta(seconds=delay)
    classification = retry_classification(task, error)
    task.error = str(error)[:8000]
    task.failure_count = int(task.failure_count or 0) + 1
    if task.kind == "TRANSFER_CONTINUOUS":
        wave = session.get(Wave, task.wave_id)
        # A retry remains a transfer in progress.  Reverting to RESTORED made
        # a single wave visually oscillate between RESTORING/TRANSFERRING and
        # obscured an otherwise healthy retry.
        if wave and wave.status == "TRANSFERRING":
            wave.status = "TRANSFERRING"
    event(session, "TASK_RETRY_QUEUED",
          f"{classification}: {task.kind} retry in {format_duration(delay)}: {task.error}",
          wave_id=task.wave_id)
    session.commit()


def release_task_for_graceful_shutdown(session, task: Task, message: str) -> None:
    """Return cooperative work immediately without charging a failed attempt."""
    now = utcnow()
    task.state = TaskState.READY
    task.worker_id = None
    task.lease_expires_at = None
    # Preserve the task's original FIFO position. Replacing ``available_at``
    # with the shutdown instant moved a partially audited wave behind every
    # later queued audit, so a deployment resumed a new wave instead of the
    # one whose durable object checkpoints it had just released.
    if task.available_at is None or _utc_timestamp(task.available_at) > now:
        task.available_at = now
    task.error = None
    task.attempts = max(0, int(task.attempts or 0) - 1)
    event(
        session,
        "TASK_RELEASED_FOR_GRACEFUL_SHUTDOWN",
        message,
        wave_id=task.wave_id,
    )
    session.commit()


def fail_permanently(session, task: Task, error: str) -> None:
    """End a task that cannot succeed without an operator correction."""
    task.state, task.lease_expires_at, task.error = TaskState.FAILED, None, error[:8000]
    task.failure_count = int(task.failure_count or 0) + 1
    wave = session.get(Wave, task.wave_id)
    # A Batch job may have been accepted by AWS even when a later, local
    # polling/report-processing step fails. Persist that distinction on the
    # attempt itself so the operator can see that re-submitting a paid restore
    # is not necessarily required.
    if wave and task.kind == "POLL_RESTORE":
        attempt = session.scalar(
            select(RestoreAttempt)
            .where(RestoreAttempt.wave_id == wave.id)
            .order_by(RestoreAttempt.id.desc())
        )
        if attempt and attempt.job_id and not attempt.failure_summary:
            attempt.failure_summary = (
                "Raijin polling/report processing failed after AWS accepted "
                f"Batch job {attempt.job_id}: {task.error}"
            )[:8000]
    if wave and wave.status not in {"PAUSED", "VERIFIED", "RESTORE_REQUEST_FAILED", "RESTORE_REAPPROVAL_REQUIRED"}:
        wave.status = "FAILED"
    if wave and task.kind in PREPARATION_KINDS and wave.pipeline_run_id is not None:
        halt_pipeline_after_permanent_restore_failure(session, wave, task.error)
    record_permanent_task_failure_incident(session, task)
    session.commit()


def halt_pipeline_after_permanent_restore_failure(session, wave: Wave, error: str) -> None:
    """Stop a pipeline before a permanent restore error can create more cost.

    A submission preflight failure is normally connection, control-bucket or
    IAM configuration, therefore it is source-wide rather than a property of
    one object.  Cancelling only not-yet-claimed submissions is intentional:
    an already running worker must finish and record its own durable outcome.
    """
    run = session.get(DynamicPipelineRun, wave.pipeline_run_id)
    if run is None:
        return
    first_halt = run.status != "NEEDS_ATTENTION"
    run.status, run.completed_at = "NEEDS_ATTENTION", None
    cancelled = session.execute(update(Task).where(
        Task.kind.in_(PREPARATION_KINDS),
        Task.state == TaskState.READY,
        Task.wave_id.in_(select(Wave.id).where(Wave.pipeline_run_id == run.id)),
    ).values(
        state=TaskState.CANCELLED,
        worker_id=None,
        lease_expires_at=None,
        error="Cancelled because this pipeline requires operator action after a permanent restore-submission failure.",
    )).rowcount or 0
    if first_halt:
        event(
            session,
            "DYNAMIC_PIPELINE_HALTED",
            f"Pipeline run {run.id} halted after permanent restore-submission failure in wave "
            f"'{wave.name}'; cancelled {cancelled} queued restore submission(s). "
            f"Operator action is required before reprocessing. Cause: {error[:500]}",
            source_id=wave.source_id,
            wave_id=wave.id,
        )


def record_permanent_task_failure_incident(session, task: Task) -> None:
    """Keep one operator incident for a burst of identical task failures.

    Every failed task is retained in ``tasks`` as durable evidence.  The event
    stream instead represents the operator incident, so a CA or endpoint
    outage affecting many transfer tasks does not become dozens of visually
    indistinguishable alerts.  The event is updated with its aggregate count
    during a fifteen-minute incident window.
    """
    message = f"{task.kind} requires operator action: {task.error}"
    cutoff = utcnow() - timedelta(minutes=15)
    candidates = list(session.scalars(select(Event).where(
        Event.kind == "TASK_FAILED_PERMANENTLY",
        Event.wave_id == task.wave_id,
        Event.created_at >= cutoff,
    ).order_by(Event.created_at.desc()).with_for_update()))
    for candidate in candidates:
        previous = candidate.message.split(" [repeated ", 1)[0]
        if previous != message:
            continue
        match = re.search(r"\[repeated (\d+) task failures in the same 15-minute incident;", candidate.message)
        count = int(match.group(1)) if match else 1
        candidate.message = (
            f"{message} [repeated {count + 1} task failures in the same 15-minute incident; "
            f"last at {utcnow().isoformat()}]"
        )
        return
    event(session, "TASK_FAILED_PERMANENTLY", message, wave_id=task.wave_id)


def discover(session, source: Source, settings, job: DiscoveryJob | None = None) -> None:
    if job:
        ensure_discovery_job_active(session, job, lock=True)
    source.status, source.discovery_error = "DISCOVERING", None
    source.discovery_started_at = utcnow()
    session.commit()
    remote_discover(session, source, settings, job)


INTELLIGENT_TIERING_PROBE_BATCH_SIZE = max(1, int(os.getenv(
    "RAIJIN_INTELLIGENT_TIERING_PROBE_BATCH_SIZE", "25"
)))
DISCOVERY_PROGRESS_HINT_INTERVAL_SECONDS = 5.0


def discovery_progress_hint(session, source_id: int, last_sent_at: float | None) -> float:
    """Coalesce committed checkpoint refreshes without sending object data over SSE."""
    now = time.monotonic()
    if last_sent_at is None or now - last_sent_at >= DISCOVERY_PROGRESS_HINT_INTERVAL_SECONDS:
        publish_console_change_hint(session, kind="DISCOVERY_PROGRESS", source_id=source_id)
        return now
    return last_sent_at


def enrich_intelligent_tiering_archive_status(session, source: Source, settings, job: DiscoveryJob) -> None:
    """Persist per-object HeadObject access tiers without creating a wave.

    A discovery job owns this optional enrichment so it is durable and visible
    in the normal discovery queue.  It always chooses the smallest remaining
    object across region-aligned sources in the project/connection and records ``DIRECT_ACCESS`` when
    ArchiveStatus is absent.  Therefore each observed object disappears from
    the candidate set and a restarted worker continues safely from the next
    unobserved item.
    """
    from app.main import source_region_aligned_condition
    if source.migration_project_id is None or source.aws_connection_id is None:
        raise RuntimeError("Intelligent-Tiering enrichment requires a project-owned AWS source")
    ensure_discovery_job_active(session, job)
    ensure_discovery_region(session, job)
    targets = list(session.scalars(select(ObjectRecord).join(Source).where(
        Source.migration_project_id == source.migration_project_id,
        Source.aws_connection_id == source.aws_connection_id,
        Source.archived_at.is_(None),
        source_region_aligned_condition(),
        ObjectRecord.is_current_revision.is_(True),
        ObjectRecord.state == ObjectState.DISCOVERED,
        ObjectRecord.storage_class == "INTELLIGENT_TIERING",
        ObjectRecord.archive_status.is_(None),
    ).order_by(ObjectRecord.size_bytes, ObjectRecord.object_key, ObjectRecord.id).limit(
        INTELLIGENT_TIERING_PROBE_BATCH_SIZE
    )))
    if not targets:
        ensure_discovery_job_active(session, job, lock=True)
        job.state, job.lease_expires_at, job.completed_at = TaskState.SUCCEEDED, None, utcnow()
        event(
            session, "INTELLIGENT_TIERING_ARCHIVE_PROBE_COMPLETED",
            (f"HeadObject discovery enrichment completed after {job.checkpoint_objects_observed} object(s); "
             "no additional region-aligned Intelligent-Tiering object is currently eligible for observation."),
            source_id=source.id,
        )
        session.commit()
        return
    clients: dict[int, object] = {}
    processed = 0
    for target in targets:
        ensure_discovery_job_active(session, job)
        ensure_discovery_region(session, job)
        target_source = target.source
        if not persisted_source_region_ready(session, target_source.id):
            continue
        s3 = clients.get(target_source.id)
        if s3 is None:
            s3, _, _ = aws_clients(settings, target_source.aws_region, target_source)
            clients[target_source.id] = s3
        arguments = {"Bucket": target_source.s3_bucket, "Key": target.object_key}
        if target.version_id:
            arguments["VersionId"] = target.version_id
        response = s3.head_object(**arguments)
        processed += 1
        status = normalized_archive_status(response.get("ArchiveStatus"))
        target.archive_status = status or "DIRECT_ACCESS"
        job.checkpoint_objects_observed = int(job.checkpoint_objects_observed or 0) + 1
        job.checkpoint_bytes_observed = int(job.checkpoint_bytes_observed or 0) + int(target.size_bytes or 0)
        job.checkpoint_recorded_at = utcnow()
        if status in {"ARCHIVE_ACCESS", "DEEP_ARCHIVE_ACCESS"}:
            ensure_discovery_job_active(session, job, lock=True)
            job.state, job.lease_expires_at, job.completed_at = TaskState.SUCCEEDED, None, utcnow()
            event(
                session, "INTELLIGENT_TIERING_ARCHIVE_CANDIDATE_FOUND",
                (f"HeadObject classified '{target.object_key}' as {status}. It is now eligible for the "
                 "operational Batch certification restore; no restore was requested by the enrichment."),
                source_id=target_source.id,
            )
            session.commit()
            return
    ensure_discovery_job_active(session, job, lock=True)
    job.state, job.lease_expires_at = TaskState.READY, None
    job.available_at = utcnow()
    event(
        session, "INTELLIGENT_TIERING_ARCHIVE_PROBE_PROGRESS",
        (f"HeadObject enriched {processed} Intelligent-Tiering object(s), all DIRECT_ACCESS; "
         f"{job.checkpoint_objects_observed} object(s) observed in this search."),
        source_id=source.id,
    )
    session.commit()


def restore_reapproval_is_required(wave: Wave) -> bool:
    """Return whether a wave has reached the terminal restore approval gate.

    This is deliberately based on both the durable flag and the visible
    status.  A poll and a transfer run in separate database sessions, so a
    stale poll must never turn a stopped wave back into ``RESTORING`` after a
    transfer has detected that a new, potentially billable restore is needed.
    """
    return bool(wave.restore_reapproval_required) or wave.status == "RESTORE_REAPPROVAL_REQUIRED"


def finish_superseded_restore_poll(session, task: Task, wave: Wave) -> None:
    """Finish a stale polling task without changing a terminal wave state."""
    task.state, task.lease_expires_at = TaskState.CANCELLED, None
    task.error = "Superseded: the wave requires explicit approval for a new restore"
    event(
        session,
        "RESTORE_POLL_SUPERSEDED",
        "Availability polling stopped because the wave requires explicit approval for a new restore",
        source_id=wave.source_id,
        wave_id=wave.id,
    )
    session.commit()


def inventory_timestamp(value: str | None):
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


@discovery_database_work
def import_s3_inventory_manifest(session, source: Source, settings, job: DiscoveryJob) -> None:
    """Stream every S3 Inventory shard directly from S3 with a durable cursor.

    Inventory CSV shards have no header. The manifest's ``fileSchema`` is the
    authority for their positional columns. The job cursor is a shard index
    plus the number of rows committed within that shard; an interruption can
    reread only the uncommitted tail and never exposes a partial inventory.
    """
    if not job.inventory_manifest_uri:
        raise RuntimeError("Inventory manifest URI is missing")
    ensure_discovery_job_active(session, job, lock=True)
    parsed = urlparse(job.inventory_manifest_uri)
    manifest_bucket, manifest_key = parsed.netloc, parsed.path.lstrip("/")
    source.status, source.discovery_error, source.discovery_started_at = "DISCOVERING", None, utcnow()
    session.commit()
    prepare_discovery_statistics(session, source, job)
    ensure_discovery_region(session, job)
    s3, _, _ = aws_clients(settings, source.aws_region, source, _request_config=DISCOVERY_REQUEST_CONFIG)
    manifest_response = s3.get_object(Bucket=manifest_bucket, Key=manifest_key)
    manifest_body = manifest_response['Body']
    try:
        manifest_raw = manifest_body.read(8 * 1024**2 + 1)
        if len(manifest_raw) > 8 * 1024**2:
            raise RuntimeError('S3 Inventory manifest exceeds the 8 MiB metadata budget')
        manifest = json.loads(manifest_raw)
    finally:
        manifest_body.close()
    schema = [field.strip() for field in str(manifest.get("fileSchema") or "").split(",")]
    files = manifest.get("files") or []
    if not schema or not files or "Key" not in schema or "Size" not in schema:
        raise RuntimeError("S3 Inventory manifest has no CSV files or required Key/Size schema")
    if manifest.get("sourceBucket") and str(manifest["sourceBucket"]).removeprefix("arn:aws:s3:::") != source.s3_bucket:
        raise RuntimeError("S3 Inventory manifest source bucket does not match this Raijin source")
    inserted = 0
    last_progress_hint_at = None
    for file_index in range(job.inventory_file_index, len(files)):
        ensure_discovery_region(session, job)
        file_key = files[file_index].get("key")
        if not file_key:
            raise RuntimeError(f"S3 Inventory manifest shard {file_index} has no key")
        response = s3.get_object(Bucket=manifest_bucket, Key=file_key)
        body = response["Body"]
        raw = gzip.GzipFile(fileobj=body) if file_key.endswith(".gz") else body
        text_stream = io.TextIOWrapper(raw, encoding="utf-8", newline="")
        reader = csv.DictReader(text_stream, fieldnames=schema)
        skip_rows = job.inventory_rows_completed if file_index == job.inventory_file_index else 0
        pending: list[dict] = []
        processed_since_checkpoint = 0
        row_number = 0

        def checkpoint() -> None:
            nonlocal inserted, processed_since_checkpoint, last_progress_hint_at
            if not processed_since_checkpoint:
                return
            ensure_discovery_job_active(session, job, lock=True)
            if pending:
                if job.is_rediscovery:
                    added, _updated, _changed = merge_discovery_rows(session, source, pending, job,
                        checkpoint_guard=lambda: discovery_chunk_guard(session, job))
                    inserted += added
                    source.discovery_objects_inserted += added
                else:
                    session.bulk_insert_mappings(ObjectRecord, pending)
                    account_discovery_inserts(session, source, job, pending)
                    inserted += len(pending)
                    source.discovery_objects_inserted += len(pending)
            job.inventory_rows_completed = row_number
            # ``pending`` contains the valid, in-scope objects observed in
            # this durable chunk.  It must be recorded before clearing the
            # buffer so a resumed job never reports the source-wide total.
            job.checkpoint_objects_observed += len(pending)
            job.checkpoint_bytes_observed += sum(int(item["size_bytes"]) for item in pending)
            job.checkpoint_recorded_at = utcnow()
            job.lease_expires_at = utcnow() + timedelta(seconds=max(settings.task_lease_seconds, 300))
            last_progress_hint_at = discovery_progress_hint(session, source.id, last_progress_hint_at)
            session.commit()
            pending.clear()
            processed_since_checkpoint = 0

        try:
            for row in reader:
                row_number += 1
                if row_number % 500 == 0:
                    ensure_discovery_job_active(session, job)
                if row_number <= skip_rows:
                    continue
                processed_since_checkpoint += 1
                key = unquote((row.get("Key") or "").strip())
                if key and source_key_in_scope(source, key):
                    try:
                        size = int(row.get("Size") or 0)
                    except ValueError:
                        size = -1
                    if size >= 0:
                        pending.append({
                            "source_id": source.id, "object_key": key,
                            "destination_object_key": resolve_destination_object_key(source, key),
                            "version_id": (row.get("VersionId") or "").strip() or None,
                            "size_bytes": size,
                            "etag": (row.get("ETag") or "").strip('"') or None,
                            "storage_class": (row.get("StorageClass") or "").strip() or None,
                            "archive_status": normalized_archive_status(row.get("IntelligentTieringAccessTier")),
                            "last_modified": inventory_timestamp(row.get("LastModifiedDate")),
                            "state": ObjectState.DISCOVERED,
                        })
                if processed_since_checkpoint >= DISCOVERY_INVENTORY_CHECKPOINT_ROWS:
                    checkpoint()
            checkpoint()
        finally:
            text_stream.close()
            body.close()
        job.inventory_file_index, job.inventory_rows_completed = file_index + 1, 0
        source.discovery_pages_completed += 1
        job.checkpoint_pages_completed += 1
        job.checkpoint_recorded_at = utcnow()
        job.lease_expires_at = utcnow() + timedelta(seconds=max(settings.task_lease_seconds, 300))
        ensure_discovery_job_active(session, job, lock=True)
        last_progress_hint_at = discovery_progress_hint(session, source.id, last_progress_hint_at)
        session.commit()
    ensure_discovery_job_active(session, job, lock=True)
    finished_at = utcnow()
    if source.discovery_started_at:
        source.discovery_elapsed_seconds = float(source.discovery_elapsed_seconds or 0) + max(0, (finished_at - source.discovery_started_at).total_seconds())
    source.discovery_started_at, source.discovery_completed_at, source.status = None, finished_at, "DISCOVERED"
    source.last_discovery_mode, source.discovery_generation = job.mode, int(source.discovery_generation or 0) + 1
    finish_discovery_statistics(session, source, job)
    job.state, job.error, job.lease_expires_at, job.completed_at = TaskState.SUCCEEDED, None, None, finished_at
    detail = f"new {job.objects_new}, updated {job.objects_updated}, changed {job.objects_changed}" if job.is_rediscovery else f"{inserted} object(s) in this run"
    event(session, "INVENTORY_MANIFEST_IMPORTED", f"S3 Inventory manifest import completed: {detail}; {source.discovery_objects_inserted} new object(s) across {source.discovery_pages_completed} shard(s)", source_id=source.id)
    session.commit()


@discovery_database_work
def remote_discover(session, source: Source, settings, job: DiscoveryJob | None = None) -> None:
    if job:
        ensure_discovery_job_active(session, job)
        ensure_discovery_region(session, job)
    prepare_discovery_statistics(session, source, job)
    s3, _, _ = aws_clients(settings, source.aws_region, source, _request_config=DISCOVERY_REQUEST_CONFIG)
    # Discovering through a regional S3 endpoint without checking the bucket
    # region first produces a vague PermanentRedirect during ListObjectsV2.
    # Persist the observed region and stop before listing any inventory so the
    # operator can choose the correct regional connection/VPCE safely.
    bucket_region = reported_bucket_region(s3, source.s3_bucket)
    source.aws_bucket_region = bucket_region
    if bucket_region != source.aws_region:
        raise RuntimeError(
            f"Source AWS region mismatch: connection is {source.aws_region}, "
            f"bucket '{source.s3_bucket}' is {bucket_region}"
        )
    inserted = 0
    continuation_token = source.discovery_continuation_token
    prefixes = source_prefix_values(source)
    prefix_index = min(max(0, int(source.discovery_prefix_index or 0)), len(prefixes))
    pending_rows: list[dict] = []
    pending_pages = 0
    pending_token = continuation_token
    pending_prefix = None
    next_request_at = 0.0
    connection = source.aws_connection
    request_interval = 1.0 / max(1, int(getattr(connection, "discovery_requests_per_second", 10) or 10))
    last_progress_hint_at = None

    def checkpoint_batch() -> None:
        """Atomically persist a bounded discovery batch and its S3 cursor."""
        nonlocal inserted, pending_pages, last_progress_hint_at
        if not pending_pages:
            return
        if job:
            ensure_discovery_job_active(session, job, lock=True)
        if pending_rows:
            # Mappings bypass the ORM identity map, keeping memory bounded even
            # when a bucket contains tens of millions of objects.
            if job and job.is_rediscovery:
                added, _updated, _changed = merge_discovery_rows(session, source, pending_rows, job,
                    checkpoint_guard=lambda: discovery_chunk_guard(session, job))
                inserted += added
            else:
                session.bulk_insert_mappings(ObjectRecord, pending_rows)
                account_discovery_inserts(session, source, job, pending_rows)
                inserted += len(pending_rows)
        source.discovery_pages_completed += pending_pages
        source.discovery_objects_inserted += (inserted - source.discovery_objects_inserted) if job and job.is_rediscovery else len(pending_rows)
        source.discovery_continuation_token = pending_token
        source.discovery_prefix_index = prefix_index
        if job:
            job.checkpoint_pages_completed += pending_pages
            job.checkpoint_objects_observed += len(pending_rows)
            job.checkpoint_bytes_observed += sum(int(item["size_bytes"]) for item in pending_rows)
            job.checkpoint_prefix = pending_prefix
            job.checkpoint_recorded_at = utcnow()
            job.lease_expires_at = utcnow() + timedelta(seconds=max(settings.task_lease_seconds, 300))
            last_progress_hint_at = discovery_progress_hint(session, source.id, last_progress_hint_at)
        session.commit()
        pending_rows.clear()
        pending_pages = 0

    while prefix_index < len(prefixes):
        if job:
            ensure_discovery_job_active(session, job)
        current_prefix = prefixes[prefix_index]
        request = {"Bucket": source.s3_bucket, "Prefix": current_prefix, "MaxKeys": DISCOVERY_MAX_KEYS}
        if continuation_token:
            request["ContinuationToken"] = continuation_token
        throttle_attempt = 0
        while True:
            if job:
                ensure_discovery_job_active(session, job)
                ensure_discovery_region(session, job)
            wait = next_request_at - time.monotonic()
            if wait > 0:
                discovery_wait(session, job, wait)
            try:
                page = s3.list_objects_v2(**request)
                next_request_at = time.monotonic() + request_interval
                break
            except ClientError as error:
                code = (error.response.get("Error") or {}).get("Code")
                if code not in {"SlowDown", "Throttling", "ThrottlingException", "RequestLimitExceeded"} or throttle_attempt >= DISCOVERY_MAX_THROTTLE_RETRIES:
                    raise
                throttle_attempt += 1
                # Do not checkpoint ahead of S3. The next request keeps the
                # same continuation token, so this retry cannot skip keys.
                discovery_wait(session, job, min(30, 2 ** throttle_attempt))
                next_request_at = time.monotonic() + request_interval
        items = page.get("Contents", [])
        pending_rows.extend({
            "source_id": source.id,
            "object_key": item["Key"],
            "destination_object_key": resolve_destination_object_key(source, item["Key"]),
            "size_bytes": item["Size"],
            "etag": item.get("ETag", "").strip('"') or None,
            "storage_class": item.get("StorageClass"),
            "last_modified": item.get("LastModified"),
            "state": ObjectState.DISCOVERED,
        } for item in items)
        pending_pages += 1
        pending_prefix = current_prefix
        continuation_token = page.get("NextContinuationToken")
        if not continuation_token:
            prefix_index += 1
        pending_token = continuation_token
        if pending_pages >= DISCOVERY_CHECKPOINT_PAGES or not continuation_token:
            checkpoint_batch()
    if job:
        ensure_discovery_job_active(session, job, lock=True)
    finished_at = utcnow()
    if source.discovery_started_at:
        source.discovery_elapsed_seconds = float(source.discovery_elapsed_seconds or 0) + max(0, (finished_at - source.discovery_started_at).total_seconds())
    source.discovery_started_at = None
    source.discovery_continuation_token, source.discovery_prefix_index = None, 0
    source.status, source.discovery_completed_at = "DISCOVERED", finished_at
    source.last_discovery_mode, source.discovery_generation = "REMOTE_LIST", int(source.discovery_generation or 0) + 1
    finish_discovery_statistics(session, source, job)
    if job:
        job.state, job.error, job.lease_expires_at, job.completed_at = TaskState.SUCCEEDED, None, None, finished_at
    detail = f"new {job.objects_new}, updated {job.objects_updated}, changed {job.objects_changed}" if job and job.is_rediscovery else f"inserted {inserted} object(s)"
    event(session, "DISCOVERY_COMPLETED", f"Remote discovery completed: {detail}; {source.discovery_objects_inserted} new object(s) across {source.discovery_pages_completed} ListObjectsV2 page(s)", source_id=source.id)
    session.commit()


def restored_from_head_response(response: dict) -> bool:
    """Whether S3's HeadObject Restore header says an archive is available."""
    return restore_expiry_from_head_response(response) is not None


def restore_expiry_from_head_response(response: dict):
    """Parse S3's documented `x-amz-restore` expiry date without another call."""
    restore = str(response.get("Restore") or "")
    flags = re.findall(r'(?:^|,)\s*ongoing-request\s*=\s*"([^"]*)"', restore.lower())
    dates = re.findall(r'(?:^|,)\s*expiry-date\s*=\s*"([^"]+)"', restore, re.IGNORECASE)
    if flags != ['false'] or len(dates) != 1:
        return None
    try:
        value = parsedate_to_datetime(dates[0])
        return value.astimezone(timezone.utc) if value.tzinfo else None
    except (TypeError, ValueError, OverflowError):
        # Missing evidence for this object must not discard the rest of the poll.
        return None


def should_poll_restore_with_head(wave_archive_objects: int, source_objects: int) -> bool:
    """Compatibility helper: availability polling is now always wave-scoped."""
    return True


def restored_pending_archives_from_head(s3, source: Source, archives: list[ObjectRecord],
                                        progress_callback=None, before_batch=None, observation_callback=None) -> tuple[dict[int, datetime | None], dict[str, float | int]]:
    """Return only wave objects observed as restored by bounded HeadObject calls.

    Each request is for one still-pending archive object belonging to this
    wave. S3 has no multi-key HeadObject API and ListObjectsV2 only supports a
    prefix, so this avoids scanning unrelated source objects while retaining
    durable per-object evidence.
    """
    ready: dict[int, datetime | None] = {}
    metrics: dict[str, float | int] = {"requests": 0, "throttle_retries": 0, "elapsed_seconds": 0.0}
    started_at = time.monotonic()
    connection = source.aws_connection
    bucket_name = source.s3_bucket
    requests_per_second = max(1, int(getattr(connection, "restore_poll_requests_per_second", RESTORE_POLL_HEAD_REQUESTS_PER_SECOND) or RESTORE_POLL_HEAD_REQUESTS_PER_SECOND))
    concurrency = max(1, int(getattr(connection, "restore_poll_concurrency", RESTORE_POLL_HEAD_CONCURRENCY) or RESTORE_POLL_HEAD_CONCURRENCY))
    # Plain immutable values remain safe after a progress callback commits the
    # SQLAlchemy session and expires ORM instances.
    from app.restore_object_observation import tiering_state
    targets = [(obj.id, obj.object_key, obj.version_id, intelligent_tiering_archive_object(obj),
                getattr(obj, 'etag', None), getattr(obj, 'size_bytes', None)) for obj in archives]

    def check(target) -> tuple[dict, bool, datetime | None]:
        _, object_key, version_id, tiering, etag, size = target
        arguments = {"Bucket": bucket_name, "Key": object_key}
        if version_id:
            arguments["VersionId"] = version_id
        elif observation_callback and etag:
            arguments["IfMatch"] = '"' + etag.strip('"') + '"'
        response = s3.head_object(**arguments)
        if observation_callback and not version_id and (
                not etag or (response.get('ETag') or '').strip('"') != etag.strip('"')
                or response.get('ContentLength') != size):
            return {'ResponseMetadata': response.get('ResponseMetadata')}, False, None
        # An Intelligent-Tiering archive restore returns the object to
        # Frequent Access. It therefore has no temporary Restore expiry; its
        # ArchiveStatus simply disappears once it is readable.
        if tiering and observation_callback:
            available = tiering_state(response) == 'AVAILABLE'
            expiry = None
        elif tiering:
            available = (response.get("StorageClass") in (None, "INTELLIGENT_TIERING")
                    and normalized_archive_status(response.get("ArchiveStatus")) is None
                    and 'ongoing-request="true"' not in str(response.get("Restore") or "").lower())
            expiry = None
        else:
            expiry = restore_expiry_from_head_response(response)
            available = expiry is not None and expiry > utcnow()
        return response, available, expiry

    try:
        for start in range(0, len(targets), RESTORE_POLL_HEAD_BATCH_SIZE):
            batch = targets[start:start + RESTORE_POLL_HEAD_BATCH_SIZE]
            for second_start in range(0, len(batch), requests_per_second):
                if before_batch:
                    before_batch()
                second_batch = batch[second_start:second_start + requests_per_second]
                second_started_at = time.monotonic()
                with ThreadPoolExecutor(max_workers=min(concurrency, len(second_batch)),
                                        thread_name_prefix="raijin-restore-poll") as executor:
                    futures = {executor.submit(check, obj):obj[0] for obj in second_batch}
                    for future in as_completed(futures):
                        metrics["requests"] = int(metrics["requests"]) + 1
                        try:
                            response, available, expires = future.result()
                        except ClientError as error:
                            code = str((error.response or {}).get("Error", {}).get("Code", ""))
                            if code in TRANSIENT_AWS_CODES:
                                metrics["throttle_retries"] = int(metrics["throttle_retries"]) + 1
                            if observation_callback:
                                observation_callback(futures[future], error.response or {}, False, True)
                                continue
                            raise
                        except Exception:
                            if observation_callback:
                                observation_callback(futures[future], {}, False, True)
                            raise
                        if observation_callback:
                            observation_callback(futures[future], response, available, False)
                        if available:
                            ready[futures[future]] = expires
                # This is an explicit start-rate ceiling in addition to SDK
                # retries and concurrency. It protects S3 and makes API cost
                # and load predictable for large waves.
                has_next = second_start + requests_per_second < len(batch) or start + len(batch) < len(targets)
                remaining = 1.0 - (time.monotonic() - second_started_at)
                if has_next and remaining > 0:
                    time.sleep(remaining)
            metrics["elapsed_seconds"] = round(time.monotonic() - started_at, 3)
            if progress_callback:
                progress_callback(dict(metrics), dict(ready))
    except Exception as error:
        metrics["elapsed_seconds"] = round(time.monotonic() - started_at, 3)
        setattr(error, "raijin_restore_poll_metrics", metrics)
        setattr(error, "raijin_restore_poll_ready", dict(ready))
        raise
    metrics["elapsed_seconds"] = round(time.monotonic() - started_at, 3)
    return ready, metrics


def persist_restore_poll_metrics(wave: Wave, metrics: dict[str, float | int]) -> None:
    """Persist request/load evidence regardless of a successful poll outcome."""
    requests = int(metrics.get("requests", 0) or 0)
    elapsed = float(metrics.get("elapsed_seconds", 0) or 0)
    throttles = int(metrics.get("throttle_retries", 0) or 0)
    wave.availability_head_requests = int(wave.availability_head_requests or 0) + requests
    wave.availability_poll_elapsed_seconds = float(wave.availability_poll_elapsed_seconds or 0) + elapsed
    wave.availability_throttle_retries = int(wave.availability_throttle_retries or 0) + throttles
    wave.last_availability_poll_objects, wave.last_availability_poll_seconds = requests, elapsed


def record_restore_forecast_delay(session, settings, wave: Wave, attempt: RestoreAttempt,
                                  pending_objects: int, available_objects: int) -> bool:
    """Alert only when the documented full window elapsed with no first HEAD hit.

    The AWS submission remains immutable. The independent controller owns
    reforecasting; polling must not run a source-wide historical scan in the
    restore worker's transaction.
    """
    if available_objects or not attempt.created_at:
        return False
    expected_seconds = max(1, int(
        wave.predicted_restore_complete_seconds
        or (48 * 3600 if str(wave.restore_tier).upper() == "BULK" else 12 * 3600)
    ))
    now = utcnow()
    submitted_at = attempt.created_at
    if submitted_at.tzinfo is None and now.tzinfo is not None:
        submitted_at = submitted_at.replace(tzinfo=timezone.utc)
    elapsed_seconds = max(0, int((now - submitted_at).total_seconds()))
    if elapsed_seconds < expected_seconds:
        return False
    latest = session.scalar(select(Event).where(
        Event.wave_id == wave.id,
        Event.kind == "RESTORE_FORECAST_DELAYED",
    ).order_by(Event.created_at.desc(), Event.id.desc()).limit(1))
    if latest:
        latest_at = latest.created_at
        if latest_at.tzinfo is None and now.tzinfo is not None:
            latest_at = latest_at.replace(tzinfo=timezone.utc)
        if (now - latest_at).total_seconds() < 1800:
            return False
    event(
        session,
        "RESTORE_FORECAST_DELAYED",
        f"No HeadObject restore availability after {format_duration(elapsed_seconds)} versus expected "
        f"{format_duration(expected_seconds)}; {pending_objects} object(s) remain pending. "
        "The controller will reforecast future waves independently; the AWS submission was not changed.",
        source_id=wave.source_id,
        wave_id=wave.id,
    )
    return True


def archive_objects(session, wave_id: int) -> list[ObjectRecord]:
    return [
        obj for obj in session.scalars(select(ObjectRecord).where(
            ObjectRecord.wave_id == wave_id,
            ObjectRecord.state == ObjectState.WAVE_ASSIGNED,
        ).order_by(ObjectRecord.object_key))
        if object_requires_restore(obj)
    ]


def classify_intelligent_tiering_access(s3, source: Source, objects: list[ObjectRecord], *, before_batch=None) -> tuple[dict[int, str | None], dict[str, int]]:
    """Observe Intelligent-Tiering archive status for only one pending wave.

    ListObjectsV2 never reveals this information.  A targeted, rate-limited
    HeadObject pass avoids an inventory-wide API storm while ensuring that a
    later GetObject is never used as a probe for an archived object.
    """
    targets = [
        (obj.id, obj.object_key, obj.version_id)
        for obj in objects
        if str(obj.storage_class or "").upper() == "INTELLIGENT_TIERING"
    ]
    observed: dict[int, str | None] = {}
    metrics = {"requests": 0, "archive_access": 0, "deep_archive_access": 0, "direct_access": 0}
    if not targets:
        return observed, metrics
    connection = source.aws_connection
    per_second = max(1, int(getattr(connection, "restore_poll_requests_per_second", RESTORE_POLL_HEAD_REQUESTS_PER_SECOND) or RESTORE_POLL_HEAD_REQUESTS_PER_SECOND))
    concurrency = max(1, int(getattr(connection, "restore_poll_concurrency", RESTORE_POLL_HEAD_CONCURRENCY) or RESTORE_POLL_HEAD_CONCURRENCY))

    def head(target: tuple[int, str, str | None]) -> tuple[int, str | None]:
        object_id, key, version_id = target
        arguments = {"Bucket": source.s3_bucket, "Key": key}
        if version_id:
            arguments["VersionId"] = version_id
        response = s3.head_object(**arguments)
        # Persist an explicit negative observation.  NULL means no HeadObject
        # classification has happened yet and is therefore eligible for the
        # targeted discovery enrichment used by permission certification.
        return object_id, normalized_archive_status(response.get("ArchiveStatus")) or "DIRECT_ACCESS"

    for offset in range(0, len(targets), per_second):
        if before_batch is not None:
            before_batch()
        batch = targets[offset:offset + per_second]
        started = time.monotonic()
        with ThreadPoolExecutor(max_workers=min(concurrency, len(batch)), thread_name_prefix="raijin-it-classify") as executor:
            futures = [executor.submit(head, target) for target in batch]
            for future in as_completed(futures):
                object_id, status = future.result()
                observed[object_id] = status
                metrics["requests"] += 1
                if status == "ARCHIVE_ACCESS":
                    metrics["archive_access"] += 1
                elif status == "DEEP_ARCHIVE_ACCESS":
                    metrics["deep_archive_access"] += 1
                else:
                    metrics["direct_access"] += 1
        if offset + per_second < len(targets):
            remaining = 1.0 - (time.monotonic() - started)
            if remaining > 0:
                time.sleep(remaining)
    return observed, metrics


def batch_manifest_fields(has_versions: bool) -> list[str]:
    """Field names mandated by the S3 Batch Operations CSV manifest format."""
    return ["Bucket", "Key"] + (["VersionId"] if has_versions else [])


def reported_bucket_region(client, bucket: str) -> str:
    """Read HeadBucket's region header, including redirects from a wrong endpoint."""
    try:
        response = client.head_bucket(Bucket=bucket)
        headers = response.get("ResponseMetadata", {}).get("HTTPHeaders", {})
    except Exception as error:
        headers = (getattr(error, "response", {}) or {}).get("ResponseMetadata", {}).get("HTTPHeaders", {})
        if not headers.get("x-amz-bucket-region"):
            raise
    region = headers.get("x-amz-bucket-region")
    if not region:
        raise RuntimeError(f"AWS did not return a region for bucket '{bucket}'")
    return "eu-west-1" if region == "EU" else region


def validate_restore_preflight(session, source: Source, s3, operation: dict[str, str]) -> None:
    """Block a charged Batch job when region or control-bucket topology is invalid."""
    source_region = reported_bucket_region(s3, source.s3_bucket)
    control_region = reported_bucket_region(s3, operation["control_bucket"])
    source.aws_bucket_region = source_region
    if source.aws_region != source_region:
        raise RuntimeError(f"Source AWS region mismatch: configured {source.aws_region}, bucket is {source_region}")
    if control_region != source_region:
        raise RuntimeError(f"Control bucket region mismatch: {control_region}; restore source bucket is {source_region}")


def import_completion_report(session, s3, operation: dict[str, str], attempt: RestoreAttempt, objects=None, *, checkpoint=None, before_cloud=None, pending_only=False, conditional=False) -> tuple[bool, dict[str, int]]:
    """Compatibility entry point; evidence is matched in bounded database pages."""
    from app.restore_completion_import import import_report
    return import_report(session, s3, operation, attempt, checkpoint=checkpoint, before_cloud=before_cloud,
                         pending_only=pending_only, conditional=conditional)


def fail_restore_attempt(session, task: Task, wave: Wave, attempt: RestoreAttempt, message: str) -> None:
    attempt.failure_summary, attempt.completed_at = message[:8000], utcnow()
    wave.status, wave.batch_job_status = "RESTORE_REQUEST_FAILED", attempt.job_status
    event(session, "RESTORE_REQUEST_FAILED", message[:8000], source_id=wave.source_id, wave_id=wave.id)
    fail_permanently(session, task, message)


def submit_restore(session, task: Task, settings) -> None:
    wave = session.get(Wave, task.wave_id)
    run = session.get(DynamicPipelineRun, wave.pipeline_run_id) if wave.pipeline_run_id else None
    if run and run.restore_validation_wave_id is not None and wave.id != run.restore_validation_wave_id:
        # Defense in depth: a task queued by an older API or recovered lease
        # must not bypass the durable one-wave operator gate.
        task.state, task.worker_id, task.lease_expires_at = TaskState.CANCELLED, None, None
        task.error = "Cancelled: isolated pipeline restore validation is holding later waves"
        event(session, "PIPELINE_RESTORE_VALIDATION_TASK_HELD", task.error,
              source_id=wave.source_id, wave_id=wave.id)
        session.commit()
        return
    # Durable, bounded preparation owns the paid request identity across restarts.
    from app import restore_submission
    import sys
    with task_lease_heartbeat(task.id, settings.task_lease_seconds):
        try:
            restore_submission.submit(session, task, settings, sys.modules[__name__])
        except BaseException:
            # Release locks before joining an outstanding heartbeat, which may
            # itself be waiting for this transaction's final task-row fence.
            session.rollback()
            raise

def checkpoint_batch_describe_progress(attempt: RestoreAttempt, job: dict) -> None:
    """Persist monotonic AWS task counts even before its Batch job completes."""
    attempt.job_status = job.get("Status")
    progress = job.get("ProgressSummary", {}) or {}
    attempt.succeeded_objects = max(
        int(attempt.succeeded_objects or 0),
        int(progress.get("NumberOfTasksSucceeded") or 0),
    )
    attempt.failed_objects = max(
        int(attempt.failed_objects or 0),
        int(progress.get("NumberOfTasksFailed") or 0),
    )


def missing_batch_receipt(attempt_ids):
    return (RestoreObjectResult.attempt_id.in_(attempt_ids),
            func.upper(func.coalesce(RestoreObjectResult.task_status, 'PENDING')) == 'PENDING')


def restore_object_packets(session, wave_id, *, attempt_id=None, pending_only=False,
                           missing_batch_evidence=None):
    """Finite keyset walk of only the scalar columns needed by Sei (max 500)."""
    from types import SimpleNamespace
    cursor = 0
    ceiling = session.scalar(select(func.max(ObjectRecord.id)).where(ObjectRecord.wave_id == wave_id)) or 0
    fields = (ObjectRecord.etag, ObjectRecord.size_bytes) if attempt_id is not None else ()
    while cursor < ceiling:
        query = select(ObjectRecord.id, ObjectRecord.object_key, ObjectRecord.version_id,
            ObjectRecord.storage_class, ObjectRecord.archive_status, ObjectRecord.state, *fields).where(
                ObjectRecord.wave_id == wave_id, ObjectRecord.id > cursor, ObjectRecord.id <= ceiling)
        if attempt_id is not None:
            query = query.where(ObjectRecord.restore_attempt_id == attempt_id)
        if pending_only:
            query = query.where(ObjectRecord.state.in_([
                ObjectState.RESTORE_REQUESTED, ObjectState.RESTORE_REQUEST_ACCEPTED, ObjectState.RESTORING]))
        if missing_batch_evidence is not None:
            missing = select(RestoreObjectResult.id).where(
                RestoreObjectResult.object_id == ObjectRecord.id,
                RestoreObjectResult.attempt_id == ObjectRecord.restore_attempt_id,
                *missing_batch_receipt(missing_batch_evidence),
            ).exists()
            query = query.where(missing if attempt_id is not None else ~missing)
        rows = session.execute(query.order_by(ObjectRecord.id).limit(500)).mappings().all()
        if not rows:
            return
        cursor = rows[-1]['id']
        yield [SimpleNamespace(**row) for row in rows]


def hold_restore_poll_for_region(session, task: Task, wave: Wave, source: Source, message: str) -> None:
    """Preserve an existing job without issuing AWS calls or burning retries."""
    if task.error != message:
        event(session, 'RESTORE_POLL_REGION_HELD', message, source_id=source.id, wave_id=wave.id)
    task.state, task.worker_id, task.lease_expires_at = TaskState.READY, None, None
    task.available_at = utcnow() + timedelta(minutes=5)
    task.attempts = max(0, int(task.attempts or 0) - 1)
    task.error = message
    session.commit()


def restore_poll_route_unchanged(session, expected: dict) -> bool:
    """Recheck the frozen route of an existing job without inferring region."""
    from app.main import AwsConnectionRegion
    from app.region_route_guard import FIELDS, route_matches
    return session.scalar(select(Source.id).join(AwsConnection, Source.aws_connection_id == AwsConnection.id)
        .join(AwsConnectionRegion, Source.aws_connection_region_id == AwsConnectionRegion.id).where(
            Source.id == expected['source_id'], Source.archived_at.is_(None), Source.s3_bucket == expected['bucket'],
            Source.aws_region == expected['region'], Source.aws_connection_id == expected['connection_id'],
            Source.aws_connection_region_id == expected['profile_id'],
            Source.aws_endpoint_snapshot_json == expected['snapshot'],
            or_(Source.aws_bucket_region.is_(None), Source.aws_bucket_region == '',
                Source.aws_bucket_region == expected['region']),
            AwsConnection.archived_at.is_(None), AwsConnection.aws_account_id == expected['account_id'],
            AwsConnection.secret_ocid == expected['secret_ocid'],
            AwsConnection.migration_role_arn.is_not_distinct_from(expected['migration_role_arn']),
            AwsConnectionRegion.aws_connection_id == expected['connection_id'],
            AwsConnectionRegion.aws_region == expected['region'], AwsConnectionRegion.active.is_(True),
            AwsConnectionRegion.control_bucket == expected['control_bucket'],
            route_matches(Source.aws_endpoint_snapshot_json,
                          *(getattr(AwsConnectionRegion, field) for field in FIELDS))).limit(1)) is not None


def recover_individual_restore(session, task, wave, attempt_id, s3, settings, checkpoint, route):
    """Send at most one direct request per approval; a lost response is not retried."""
    from app.restore_object_observation import recovery

    rows = session.execute(select(recovery).where(recovery.c.wave_id == wave.id,
        recovery.c.attempt_id == attempt_id, recovery.c.state == 'APPROVED')
        .order_by(recovery.c.object_id).limit(1).with_for_update()).mappings().all()
    for approval in rows:
        key = {name:approval[name] for name in ('wave_id','attempt_id','object_id')}
        def save(state):
            session.execute(recovery.update().filter_by(**key).values(state=state))
            event(session,'INDIVIDUAL_RESTORE_RESULT',
                  f"Attempt #{attempt_id}, object #{key['object_id']}: {state}.",
                  source_id=wave.source_id,wave_id=wave.id)
            session.commit()
        checkpoint()
        restore_poll_maintenance_checkpoint(session)
        obj = session.get(ObjectRecord,key['object_id'],populate_existing=True)
        if (not obj or obj.source_id != wave.source_id or obj.wave_id != wave.id
                or obj.restore_attempt_id != attempt_id or not obj.is_current_revision
                or obj.object_key != approval['object_key'] or obj.version_id != approval['version_id']
                or obj.state not in {ObjectState.RESTORE_REQUESTED,ObjectState.RESTORE_REQUEST_ACCEPTED,ObjectState.RESTORING}
                or not session.scalar(select(RestoreObjectResult.id).where(
                    RestoreObjectResult.object_id == obj.id, *missing_batch_receipt((attempt_id,))).limit(1))):
            save('NO_LONGER_ELIGIBLE')
            continue
        source = wave.source
        if source.aws_bucket_region != source.aws_region or not restore_poll_route_unchanged(session,route):
            return
        if utcnow() - _utc_timestamp(approval['approved_at']) > timedelta(hours=24):
            save('APPROVAL_EXPIRED')
            continue
        args = dict(Bucket=source.s3_bucket,Key=obj.object_key,ExpectedBucketOwner=route['account_id'])
        if obj.version_id:
            args['VersionId'] = obj.version_id
        elif obj.etag:
            args['IfMatch'] = '"' + obj.etag.strip('"') + '"'
        else:
            save('IDENTITY_UNVERIFIED')
            continue
        try:
            response = s3.head_object(**args)
        except (ClientError, BotoCoreError):
            save('RECHECK_UNAVAILABLE')
            continue
        from app.restore_object_observation import tiering_state
        if tiering_state(response) != 'ARCHIVED':
            save('NO_LONGER_ARCHIVED')
            continue
        if not obj.version_id and ((response.get('ETag') or '').strip('"') != obj.etag.strip('"')
                or response.get('ContentLength') != obj.size_bytes):
            save('IDENTITY_UNVERIFIED')
            continue
        # RestoreObject does not support If-Match. For unversioned objects
        # use the fresh identity check immediately before the one-shot call.
        args.pop('IfMatch',None)
        client,_,_ = aws_clients(settings, source.aws_region, source,
            _request_config=Config(retries={'total_max_attempts':1,'mode':'standard'}))
        checkpoint()
        restore_poll_maintenance_checkpoint(session)
        if not restore_poll_route_unchanged(session,route):
            return
        # Commit before entering the SDK. A crash at this boundary leaves
        # UNKNOWN; a restarted worker may only observe, never resubmit.
        claimed = session.execute(recovery.update().filter_by(**key)
            .where(recovery.c.state == 'APPROVED').values(state='UNKNOWN')).rowcount
        session.commit()
        if claimed != 1:
            continue
        try:
            result = client.restore_object(**args, RestoreRequest={'GlacierJobParameters':{
                'Tier':'Standard' if wave.restore_tier == 'STANDARD' else 'Bulk'}})
        except ClientError as error:
            if error.response.get('Error',{}).get('Code') == 'RestoreAlreadyInProgress':
                save('IN_PROGRESS')
            elif error.response.get('ResponseMetadata',{}).get('HTTPStatusCode') == 403:
                save('ACCESS_DENIED')
            elif error.response.get('ResponseMetadata',{}).get('HTTPStatusCode') in {400,404}:
                save('REJECTED')
            return
        except (BotoCoreError, OSError):
            return
        status = result.get('ResponseMetadata',{}).get('HTTPStatusCode')
        if status in {200,202}:
            save('ACCEPTED')


def poll_restore(session, task: Task, settings) -> None:
    from app import restore_submission
    from app import restore_object_observation as observation_store, console_read_models as rm
    from app.restore_diagnostics import pending_evidence_failure
    import sys
    def checkpoint():
        restore_submission._check(session, task, sys.modules[__name__])
    wave, source = session.get(Wave, task.wave_id), session.get(Wave, task.wave_id).source
    restore_poll_maintenance_checkpoint(session)
    def hold_initial_route(message):
        locked_task = session.scalar(select(Task).where(Task.id == task.id)
            .with_for_update().execution_options(populate_existing=True))
        checkpoint()
        hold_restore_poll_for_region(session, locked_task, wave, source, message)
    if restore_reapproval_is_required(wave):
        finish_superseded_restore_poll(session, task, wave)
        return
    # A reprocess keeps historic failed attempts as immutable evidence. Poll
    # only attempts currently referenced by unfinished objects, otherwise an
    # old terminal job could block a corrected submission.
    attempts = list(session.scalars(select(RestoreAttempt).join(
        ObjectRecord, ObjectRecord.restore_attempt_id == RestoreAttempt.id,
    ).where(
        RestoreAttempt.wave_id == wave.id,
        RestoreAttempt.job_id.is_not(None),
        ObjectRecord.state.in_({
            ObjectState.RESTORE_REQUESTED, ObjectState.RESTORE_REQUEST_ACCEPTED,
            ObjectState.RESTORING,
        }),
    ).distinct().order_by(RestoreAttempt.id)))
    if not attempts and wave.batch_job_id:
        existing_attempt = session.scalar(select(RestoreAttempt).where(
            RestoreAttempt.wave_id == wave.id, RestoreAttempt.job_id == wave.batch_job_id))
        if not existing_attempt:
            hold_initial_route(
                'Job legado sem tentativa e região comprovadas; acompanhamento aguardando revisão assistida.')
            return
        attempts = [existing_attempt]
    if any(attempt.aws_region != source.aws_region for attempt in attempts):
        # A Batch job is regional. Never describe a known job using a
        # different source region; retain it for a later safe revalidation.
        message = 'A região da tentativa de restore difere da região atual da source; acompanhamento aguardando revisão.'
        hold_initial_route(message)
        return
    # An accepted job may be monitored before the bucket observation is
    # revalidated, but its report must never be read using a default control
    # bucket or an endpoint from a different regional profile.
    from app.region_route_guard import snapshot_matches_profile
    connection, profile = source.aws_connection, source.aws_connection_region
    if (not connection or connection.archived_at is not None or not profile
            or not profile.active or profile.aws_connection_id != source.aws_connection_id
            or profile.aws_region != source.aws_region
            or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', profile.control_bucket or '')
            or not snapshot_matches_profile(source.aws_endpoint_snapshot_json, profile)):
        hold_initial_route(
            'Rota regional do job não está comprovada; acompanhamento aguardando revisão assistida.')
        return
    frozen_poll_route = dict(source_id=source.id, bucket=source.s3_bucket, region=source.aws_region,
        connection_id=source.aws_connection_id, profile_id=source.aws_connection_region_id,
        snapshot=source.aws_endpoint_snapshot_json, account_id=connection.aws_account_id,
        secret_ocid=connection.secret_ocid, migration_role_arn=connection.migration_role_arn,
        control_bucket=profile.control_bucket)
    if not restore_poll_route_unchanged(session, frozen_poll_route):
        hold_initial_route(
            'Rota regional do job mudou ou diverge do bucket; acompanhamento aguardando revisão assistida.')
        return
    # The completion report lives under the source-specific Raijin prefix.
    if attempts and not source.aws_bucket_region:
        operation = aws_operation_config(source, settings, _allow_unobserved_job=True)
        s3, s3control, account_id = aws_clients(settings, source.aws_region, source,
                                                 _allow_unobserved_job=True)
    else:
        operation = aws_operation_config(source, settings)
        s3, s3control, account_id = aws_clients(settings, source.aws_region, source)
    from app import restore_recovery
    if session.scalar(select(restore_recovery.exists(restore_recovery.pending(wave.id)))) and not session.scalar(
            select(express_priority.requires_window(wave.id))):
        def evidence_checkpoint():
            checkpoint()
            restore_poll_maintenance_checkpoint(session)
            if not restore_poll_route_unchanged(session, frozen_poll_route):
                raise restore_submission.RegionRouteHeld("Restore evidence route changed")
        with task_lease_heartbeat(task.id, settings.task_lease_seconds):
            restore_recovery.poll(session, wave, task, settings, s3, evidence_checkpoint, sys.modules[__name__])
        return
    attempt = attempts[-1] if attempts else None
    waiting_message = None
    evidence_error = None
    incomplete_attempts = []
    for current_attempt in attempts:
        reread_pending = pending_evidence_failure(current_attempt.failure_summary)
        last_check = None
        if not reread_pending and current_attempt.completed_at is not None and current_attempt.report_manifest_key is not None:
            continue
        if reread_pending and current_attempt.completed_at and current_attempt.report_manifest_key:
            last_check = session.scalar(select(observation_store.rechecks.c.checked_at).where(
                observation_store.rechecks.c.attempt_id == current_attempt.id))
            if (last_check and _utc_timestamp(last_check) > utcnow()-timedelta(hours=6)
                    and current_attempt.job_status in {'Complete','Completed'}
                    and current_attempt.succeeded_objects == current_attempt.expected_objects
                    and not current_attempt.failed_objects and wave.planner_mode != 'PERMISSION_PREFLIGHT'):
                incomplete_attempts.append(current_attempt.id)
                continue
        current_attempt.batch_describe_requests = int(current_attempt.batch_describe_requests or 0) + 1
        job = s3control.describe_job(AccountId=account_id, JobId=current_attempt.job_id)["Job"]
        checkpoint_batch_describe_progress(current_attempt, job)
        if current_attempt.job_id == wave.batch_job_id:
            wave.batch_job_status = current_attempt.job_status
        if job["Status"] not in {"Complete", "Completed"}:
            if job["Status"] in {"Failed", "Cancelled", "Canceled"}:
                fail_restore_attempt(session, task, wave, current_attempt, f"Batch job {current_attempt.job_id} ended as {job['Status']}")
                return
            waiting_message = f"Batch job {current_attempt.job_id} status is {job['Status']}"
            continue
        if not restore_poll_route_unchanged(session, frozen_poll_route):
            # Preserve the response already received, but do not read a
            # completion report through a route that has since changed.
            session.commit()
            locked_task = session.scalar(select(Task).where(Task.id == task.id)
                .with_for_update().execution_options(populate_existing=True))
            checkpoint()
            hold_restore_poll_for_region(session, locked_task, wave, source,
                'Rota regional do job mudou durante o acompanhamento; novas consultas aguardam revisão.')
            return
        # The report import is atomic and can roll back. Keep the already
        # observed DescribeJob response even when that import is interrupted.
        session.commit()
        def before_report_cloud():
            checkpoint()
            if not restore_poll_route_unchanged(session, frozen_poll_route):
                raise RegionRouteHeld('Restore poll regional route changed')
        try:
            with task_lease_heartbeat(task.id, settings.task_lease_seconds):
                before_report_cloud()
                report_available, report_metrics = import_completion_report(session, s3, operation, current_attempt,
                    checkpoint=checkpoint, before_cloud=before_report_cloud,
                    pending_only=reread_pending, **({'conditional':True} if last_check is not None else {}))
            current_attempt.completion_report_list_requests = int(current_attempt.completion_report_list_requests or 0) + report_metrics["list_requests"]
            current_attempt.completion_report_get_requests = int(current_attempt.completion_report_get_requests or 0) + report_metrics["get_requests"]
        except RegionRouteHeld:
            session.rollback()  # Do not publish a partial completion report.
            locked_task = session.scalar(select(Task).where(Task.id == task.id)
                .with_for_update().execution_options(populate_existing=True))
            checkpoint()
            hold_restore_poll_for_region(session, locked_task, wave, source,
                'Rota regional do job mudou durante o acompanhamento; novas consultas aguardam revisão.')
            return
        except (SubmissionHeld, GracefulWorkerShutdown):
            session.rollback()
            raise
        except Exception as error:
            summary = actionable_aws_error_summary(error)
            raise RuntimeError(f"S3 Batch completion-report processing failed: {summary}") from error
        if not report_available:
            if reread_pending:
                fail_restore_attempt(session, task, wave, current_attempt, current_attempt.failure_summary)
                return
            waiting_message = "Batch job is complete; waiting for per-object completion report evidence"
            continue
        diagnosis = restore_result_diagnostics(session, current_attempt.id)
        observed = sum(diagnosis[key] for key in ('raw_succeeded','accepted_equivalent','unexpected_failed','pending_evidence'))
        if observed != current_attempt.expected_objects:
            if reread_pending:
                fail_restore_attempt(session, task, wave, current_attempt, current_attempt.failure_summary)
                return
            # A readable report is not proof that its membership is complete.
            # Keep polling the accepted job; never infer zero or resubmit it.
            evidence_error = (f'Batch completion evidence is incomplete: {observed}/'
                f'{current_attempt.expected_objects} object outcome(s); accepted job preserved')
            continue
        partial_evidence = (diagnosis['pending_evidence'] > 0
            and diagnosis['unexpected_failed'] == 0 and diagnosis['effective_accepted'] > 0
            and current_attempt.succeeded_objects == current_attempt.expected_objects
            and current_attempt.failed_objects == 0
            and wave.planner_mode != 'PERMISSION_PREFLIGHT')
        if diagnosis["action_required"]:
            reason = diagnosis["reasons"][0] if diagnosis["reasons"] else {"code": "UNKNOWN", "count": diagnosis["unexpected_failed"]}
            message = (f"S3 Batch restore requires operator action: {reason['count']} object(s) reported "
                       f"{reason['code']}; {diagnosis['effective_accepted']}/{current_attempt.expected_objects} "
                       "requests are accepted or already in progress")
            if not partial_evidence:
                fail_restore_attempt(session, task, wave, current_attempt, message)
                return
            current_attempt.completed_at = current_attempt.completed_at or utcnow()
            current_attempt.failure_summary = message
            incomplete_attempts.append(current_attempt.id)
            rm._upsert(session.connection(), observation_store.rechecks,
                dict(attempt_id=current_attempt.id,checked_at=utcnow()), ('attempt_id',), ('checked_at',))
            # Keep raw Batch evidence unchanged. Availability checks below
            # are independent observations, not replacement Batch receipts.
            session.commit()
            continue
        current_attempt.completed_at, current_attempt.failure_summary = utcnow(), None
        # Minimal bounded packets avoid materializing the complete wave in the
        # identity map, while preserving the existing archive predicate.
        for packet in restore_object_packets(session, wave.id, attempt_id=current_attempt.id):
            identities = [obj.id for obj in packet if object_requires_restore(obj)
                          and obj.state in {ObjectState.RESTORE_REQUESTED, ObjectState.RESTORING}]
            if identities:
                session.execute(update(ObjectRecord).where(ObjectRecord.id.in_(identities),
                    ObjectRecord.restore_attempt_id == current_attempt.id,
                    ObjectRecord.state.in_([ObjectState.RESTORE_REQUESTED, ObjectState.RESTORING]))
                    .values(state=ObjectState.RESTORE_REQUEST_ACCEPTED), execution_options={'synchronize_session':False})
        event(session, "RESTORE_REQUEST_ACCEPTED",
              f"Batch job {current_attempt.job_id}: {diagnosis['raw_succeeded']} succeeded and "
              f"{diagnosis['accepted_equivalent']} already in progress; all {current_attempt.expected_objects} "
              "archive objects accepted with per-object evidence",
              source_id=source.id, wave_id=wave.id)
    if waiting_message or evidence_error:
        wave.status = "RESTORING"
        wave.last_poll_at, wave.poll_count = utcnow(), wave.poll_count + 1
        delay = min(1800, 300 + wave.poll_count * 60)
        if evidence_error:
            retry(session, task, evidence_error, delay)
        else:
            schedule_restore_check(session, task, delay)
        return
    if attempts:
        wave.status = "RESTORING" if incomplete_attempts else "RESTORE_REQUEST_ACCEPTED"
        if not incomplete_attempts and wave.planner_mode == "PERMISSION_OPERATIONAL" and not session.scalar(select(Event.id).where(
            Event.wave_id == wave.id,
            Event.kind == "BATCH_OPERATION_PERMISSION_CERTIFIED",
        ).limit(1)):
            event(
                session,
                "BATCH_OPERATION_PERMISSION_CERTIFIED",
                (f"Batch Operations permission certified by the per-object completion report for "
                 f"{sum(attempt.expected_objects for attempt in attempts)} object(s). The productive wave "
                 "will continue through restore availability and OCI transfer."),
                source_id=source.id,
                wave_id=wave.id,
            )
        session.commit()
    # A permission preflight intentionally ends at the durable per-object
    # Batch completion report.  AWS accepting CreateJob alone does not prove
    # that the Batch role could read the manifest and invoke RestoreObject;
    # the accepted task outcome does.  Do not wait for the temporary copy to
    # become available and do not admit this diagnostic object to Raikou.
    if wave.planner_mode == "PERMISSION_PREFLIGHT":
        wave.status = "RESTORE_PERMISSION_VALIDATED"
        event(
            session, "PERMISSION_PREFLIGHT_RESTORE_VALIDATED",
            (f"Restore permission preflight validated by S3 Batch completion report for "
             f"{sum(attempt.expected_objects for attempt in attempts)} object(s); "
             "availability polling and transfer were intentionally not started."),
            source_id=source.id, wave_id=wave.id,
        )
        succeed(session, task)
        return
    # The availability/expiry values are collected from the same targeted
    # polling response needed to decide readiness. No inferred restore time is
    # stored: restored_at remains the Raijin observation timestamp only.
    poll_method = "HeadObject (pending wave objects)"
    checkpointed = {"requests": 0, "throttle_retries": 0, "elapsed_seconds": 0.0}

    def persist_poll_progress(metrics: dict[str, float | int], ready: dict[int, datetime | None]) -> None:
        """Checkpoint a bounded polling slice without double-counting it."""
        delta = {
            "requests": int(metrics.get("requests", 0) or 0) - int(checkpointed["requests"]),
            "throttle_retries": int(metrics.get("throttle_retries", 0) or 0) - int(checkpointed["throttle_retries"]),
            "elapsed_seconds": float(metrics.get("elapsed_seconds", 0) or 0) - float(checkpointed["elapsed_seconds"]),
        }
        if any(value > 0 for value in delta.values()):
            persist_restore_poll_metrics(wave, delta)
        wave.last_availability_poll_objects = int(metrics.get("requests", 0) or 0)
        wave.last_availability_poll_seconds = float(metrics.get("elapsed_seconds", 0) or 0)
        if ready:
            observed_at = utcnow()
            for restored_object in session.scalars(select(ObjectRecord).where(
                ObjectRecord.id.in_(list(ready)),
                ObjectRecord.wave_id == wave.id,
            )):
                if restored_object.state in {
                    ObjectState.RESTORE_REQUESTED, ObjectState.RESTORE_REQUEST_ACCEPTED, ObjectState.RESTORING,
                }:
                    restored_object.state = ObjectState.RESTORED
                    restored_object.restored_at = restored_object.restored_at or observed_at
                    restored_object.restore_expires_at = ready.get(restored_object.id)
        checkpointed.update(metrics)
        if any(value > 0 for value in delta.values()) or ready:
            restore_progress_hint(session, source, wave)
        session.commit()

    def check_packets(packets, *, unconfirmed_attempt=None):
        from app import restore_object_observation as monitor, console_read_models as rm
        unconfirmed = unconfirmed_attempt is not None
        for packet in packets:
            checkpoint()
            restore_poll_maintenance_checkpoint(session)
            pending_archives = packet if unconfirmed else [obj for obj in packet if object_requires_restore(obj)]
            if not pending_archives:
                continue
            if worker_shutdown_requested():
                raise GracefulWorkerShutdown('Sei shutdown requested after availability checkpoint')
            base = dict(checkpointed)
            observed = {}
            def observation(identity, response, available, error):
                meta = response.get('ResponseMetadata') or {}
                state, archive = monitor.classify(response, available)
                observed[identity] = dict(wave_id=wave.id, attempt_id=unconfirmed_attempt,
                    object_id=identity, state='UNVERIFIED' if error else state,
                    archive_status=archive, observed_at=utcnow(), http_status=meta.get('HTTPStatusCode'),
                    request_id=str(meta.get('RequestId') or '')[:128] or None)
            def progress(metrics, ready):
                if observed:
                    rm._upsert(session.connection(), monitor.observations, list(observed.values()),
                        ('wave_id','attempt_id','object_id'), ('state','archive_status','observed_at','http_status','request_id'))
                    observed.clear()
                persist_poll_progress({key:base[key]+metrics.get(key,0) for key in base}, ready)
            def before_batch():
                if not restore_poll_route_unchanged(session, frozen_poll_route):
                    raise RegionRouteHeld('Restore poll regional route changed')
            try:
                ready, metrics = restored_pending_archives_from_head(
                    s3, source, pending_archives, progress_callback=progress, before_batch=before_batch,
                    **({'observation_callback':observation} if unconfirmed else {}))
                progress(metrics, ready)
            except RegionRouteHeld as error:
                progress(getattr(error, 'raijin_restore_poll_metrics', {}),
                         getattr(error, 'raijin_restore_poll_ready', {}))
                # Do not overwrite a pause/cancellation or a new owner that
                # arrived while the already-started request was completing.
                locked_task = session.scalar(select(Task).where(Task.id == task.id)
                    .with_for_update().execution_options(populate_existing=True))
                checkpoint()
                hold_restore_poll_for_region(session, locked_task, wave, source,
                    'Rota regional do job mudou durante o acompanhamento; novas consultas aguardam revisão.')
                return False
            except Exception as error:
                progress(getattr(error, 'raijin_restore_poll_metrics', {}), {})
                if unconfirmed and isinstance(error, ClientError):
                    status = error.response.get('ResponseMetadata', {}).get('HTTPStatusCode')
                    if status in (403, 404):
                        # A missing/denied lookup does not prove availability.
                        # Keep the object pending without failing accepted work.
                        continue
                wave.last_poll_at, wave.poll_count = utcnow(), wave.poll_count + 1
                session.commit()
                raise
            # The helper paces within a packet. Keep its start-rate ceiling
            # across packet boundaries too (do not concatenate two tail bursts).
            time.sleep(1)
        return True

    with task_lease_heartbeat(task.id, settings.task_lease_seconds):
        if not check_packets(restore_object_packets(session, wave.id, pending_only=True,
                missing_batch_evidence=incomplete_attempts or None)):
            return
        if incomplete_attempts:
            # Persist and release proven work before a separate probe of the
            # unmatched rows, so a lookup error there cannot block delivery.
            if wave.transfer_release_policy == "AS_OBJECTS_AVAILABLE":
                checkpoint()
                restore_poll_maintenance_checkpoint(session)
                if enqueue_available_transfer_objects(session, wave, utcnow()):
                    ensure_transfer_task(session, wave, settings)
                session.commit()
            for identity in incomplete_attempts:
                recover_individual_restore(session, task, wave, identity, s3, settings, checkpoint,
                                           frozen_poll_route)
                if not check_packets(restore_object_packets(session, wave.id, attempt_id=identity,
                        pending_only=True, missing_batch_evidence=(identity,)), unconfirmed_attempt=identity):
                    return
    availability_observed_at = utcnow()
    for packet in restore_object_packets(session, wave.id):
        checkpoint()
        restore_poll_maintenance_checkpoint(session)
        direct = [obj.id for obj in packet if not object_requires_restore(obj) and obj.state in {
            ObjectState.RESTORE_REQUESTED, ObjectState.RESTORE_REQUEST_ACCEPTED, ObjectState.RESTORING, ObjectState.WAVE_ASSIGNED}]
        if direct and incomplete_attempts:
            held = set(session.scalars(select(RestoreObjectResult.object_id).where(
                RestoreObjectResult.object_id.in_(direct), *missing_batch_receipt(incomplete_attempts))))
            direct = [identity for identity in direct if identity not in held]
        pending_ids = [obj.id for obj in packet if object_requires_restore(obj) and obj.state in {
            ObjectState.RESTORE_REQUESTED, ObjectState.RESTORE_REQUEST_ACCEPTED}]
        if direct:
            session.execute(update(ObjectRecord).where(ObjectRecord.id.in_(direct), ObjectRecord.wave_id==wave.id,
                ObjectRecord.state.in_([ObjectState.RESTORE_REQUESTED, ObjectState.RESTORE_REQUEST_ACCEPTED,
                                       ObjectState.RESTORING, ObjectState.WAVE_ASSIGNED]))
                .values(state=ObjectState.RESTORED, restored_at=func.coalesce(ObjectRecord.restored_at, availability_observed_at)),
                execution_options={'synchronize_session':False})
        if pending_ids:
            session.execute(update(ObjectRecord).where(ObjectRecord.id.in_(pending_ids), ObjectRecord.wave_id==wave.id,
                ObjectRecord.state.in_([ObjectState.RESTORE_REQUESTED, ObjectState.RESTORE_REQUEST_ACCEPTED]))
                .values(state=ObjectState.RESTORING), execution_options={'synchronize_session':False})
        session.commit()
    # One aggregate for the wave, not a second scan of ready rows. Direct
    # objects never count as a restore hit; a delivered archive still does.
    obj = ObjectRecord
    waiting = obj.state.in_([ObjectState.RESTORE_REQUESTED, ObjectState.RESTORE_REQUEST_ACCEPTED,
                             ObjectState.RESTORING])
    deep = or_(obj.storage_class.in_(("DEEP_ARCHIVE", "INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS")),
               and_(obj.storage_class == "INTELLIGENT_TIERING", obj.archive_status == "DEEP_ARCHIVE_ACCESS"))
    pending, deep_pending, observed, requested_at = session.execute(select(
        func.count().filter(waiting),
        func.count().filter(waiting, deep),
        func.count().filter(obj.restore_requested_at.is_not(None), obj.restored_at.is_not(None)),
        func.min(obj.restore_requested_at).filter(waiting),
    ).where(obj.wave_id == wave.id)).one()
    wave.last_poll_at, wave.poll_count = utcnow(), wave.poll_count + 1
    if pending:
        wave.status = "RESTORING"
        record_restore_forecast_delay(
            session, settings, wave, attempt, pending, observed,
        )
        released = (
            enqueue_available_transfer_objects(session, wave, availability_observed_at)
            if wave.transfer_release_policy == "AS_OBJECTS_AVAILABLE" else 0
        )
        if released:
            ensure_transfer_task(session, wave, settings)
            event(session, "RESTORE_OBJECTS_RELEASED", f"{released} object(s) released immediately to the continuous transfer lane while {pending} remain unavailable", source_id=source.id, wave_id=wave.id)
        session.commit()
        delay = restore_availability_poll_delay_seconds(
            requested_at or (attempt.completed_at if attempt else None),
            utcnow(),
            wave.restore_tier,
            partial_availability=bool(observed),
            transfer_strategy=wave.transfer_release_policy,
            pending_objects=int(pending),
            predicted_first_seconds=wave.predicted_restore_first_seconds,
            express=wave.planner_mode == "P0_IMPORT",
            deep_only=deep_pending == pending and not incomplete_attempts,
        )
        if incomplete_attempts and not observed:
            delay = max(delay, min(3600, 60 * 2 ** min(6, int(task.failure_count or 0))))
        if incomplete_attempts:
            retry(session, task, f"{pending} pending object(s); incomplete Batch evidence", delay)
        else:
            schedule_restore_check(session, task, delay)
        return
    wave.status = "RESTORED"
    for current_attempt in attempts:
        if current_attempt.id in incomplete_attempts:
            current_attempt.failure_summary = None
            event(session, "RESTORE_AVAILABILITY_RECOVERED",
                  f"Attempt #{current_attempt.id}: availability verified independently; missing Batch receipts were not inferred.",
                  source_id=source.id, wave_id=wave.id)
    earliest_expiry = session.scalar(select(func.min(ObjectRecord.restore_expires_at)).where(ObjectRecord.wave_id==wave.id))
    expiry_text = f"; earliest temporary-copy expiry {earliest_expiry.isoformat()}" if earliest_expiry else ""
    event(session, "RESTORE_AVAILABLE", f"All wave objects are available for transfer; readiness checked with {poll_method}{expiry_text}", source_id=source.id, wave_id=wave.id)
    enqueue_available_transfer_objects(session, wave, availability_observed_at)
    ensure_transfer_task(session, wave, settings)
    succeed(session, task)


DIRECT_SHA_LIMIT = raiju_multipart.DIRECT_SHA_LIMIT
DEFAULT_MULTIPART_PART_SIZE = 64 * 1024 * 1024
MAX_MULTIPART_PARTS = raiju_multipart.MAX_MULTIPART_PARTS
effective_multipart_part_size = raiju_multipart.effective_multipart_part_size
COPY_CHUNK_SIZE = 8 * 1024 * 1024


def sha256_b64(data: bytes) -> str:
    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


def expected_part_size(total_size: int, part_number: int, part_size: int) -> int:
    """Return the exact size of a 1-based OCI multipart part."""
    start = (part_number - 1) * part_size
    return max(0, min(part_size, total_size - start))


def multipart_parts_on_oci(client, namespace: str, bucket: str, key: str, upload_id: str) -> dict[int, dict]:
    """List already accepted parts, including pagination, without reading data."""
    result: dict[int, dict] = {}
    page = None
    while True:
        kwargs = {"limit": 1000}
        if page:
            kwargs["page"] = page
        from app.raiju_ownership import fence
        fence()()
        response = client.list_multipart_upload_parts(namespace, bucket, key, upload_id, **kwargs)
        # OCI's SDK commonly returns a bare list,
        # JSON endpoint is decoded by the SDK as ``{"parts": [...]}``.  Both
        # are legitimate transport shapes and must reconcile to the exact
        # same durable checkpoint.
        payload = response.data
        if isinstance(payload, dict):
            rows = payload.get("parts", [])
        else:
            rows = getattr(payload, "parts", payload)
        for part in rows:
            if isinstance(part, dict):
                part_number = part.get("part_number", part.get("partNumber", part.get("partNum", part.get("part_num"))))
                etag, size = part.get("etag"), part.get("size")
            else:
                part_number = getattr(part, "part_number", getattr(part, "part_num", None))
                etag, size = part.etag, part.size
            if part_number is None or etag is None or size is None:
                raise RuntimeError("OCI multipart part response is missing number, etag, or size")
            if int(part_number) in result or int(part_number) < 1 or not str(etag).strip():
                raise RuntimeError("Ambiguous OCI multipart receipt")
            result[int(part_number)] = {"etag": etag, "size": int(size)}
        page = getattr(response, "headers", {}).get("opc-next-page")
        if not page:
            return result


def reusable_multipart_part(remote: dict | None, evidence: dict, expected_size: int) -> bool:
    """A part is reusable only when OCI and local SHA evidence agree it exists."""
    return bool(remote and remote.get("size") == expected_size and evidence.get("sha256"))


def multipart_upload_is_definitively_missing(error: Exception) -> bool:
    """Whether OCI authoritatively says that an upload transaction is gone.

    A restart, a temporary TLS failure, or a malformed response must never be
    treated as a missing upload.  The former implementation caught every
    exception while listing parts and erased the local checkpoint, turning a
    recoverable control-plane hiccup into a complete re-upload.
    """
    return (isinstance(error, oci.exceptions.ServiceError) and error.status == 404
            and error.code == "MultipartUploadNotFound")


def reconcile_multipart_checkpoint(client, namespace: str, bucket: str, key: str,
                                   upload_id: str) -> dict[int, dict] | None:
    """Read accepted OCI parts without ever masking a transient failure.

    ``None`` is reserved for OCI's explicit ``404`` response.  Callers may
    start a replacement transaction only in that one case.
    """
    try:
        return multipart_parts_on_oci(client, namespace, bucket, key, upload_id)
    except Exception as error:
        if multipart_upload_is_definitively_missing(error):
            return None
        raise RuntimeError(
            "Unable to reconcile the durable OCI multipart checkpoint; "
            "preserving it for retry"
        ) from error


def multipart_audit_matches(part_evidence: dict, destination_digests: list[bytes]) -> bool:
    """Compare OCI reread part digests with the durable source-part evidence."""
    if len(part_evidence) != len(destination_digests):
        return False
    for number, digest in enumerate(destination_digests, start=1):
        if part_evidence.get(str(number), {}).get("sha256") != base64.b64encode(digest).decode("ascii"):
            return False
    return True


class DirectCopyClients:
    """One OCI connection pool per executor thread, scoped to one lane task."""
    def __init__(self):
        self.local = threading.local()
        self.clients = {}
        self.lock = threading.Lock()

    def discard(self):
        entry = getattr(self.local, "entry", None)
        if entry is not None:
            self.local.entry = None
            with self.lock:
                self.clients.pop(id(entry[2]), None)
            with suppress(Exception):
                entry[2].base_client.session.close()

    def acquire(self):
        runtime = read_oci_runtime_config()
        route = (runtime.get("object_storage_endpoint_url"), runtime.get("object_storage_ca_bundle_path"))
        now = time.monotonic()
        entry = getattr(self.local, "entry", None)
        if entry is not None and entry[0] == route and 0 <= now - entry[1] < 300:
            return entry[2]
        self.discard()
        signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
        client = object_storage_client(signer, runtime=runtime)
        self.local.entry = (route, now, client)
        with self.lock:
            self.clients[id(client)] = client
        return client

    def __enter__(self):
        return self

    def __exit__(self, *_):
        # The executor exits first, so no thread is still using a client.
        for client in self.clients.values():
            with suppress(Exception):
                client.base_client.session.close()
        self.clients.clear()
        self.local = threading.local()


def _standard_source_read(response):
    """An omitted class is acceptable only without archive or restore evidence."""
    return (response.get("StorageClass", "STANDARD") == "STANDARD"
            and "ArchiveStatus" not in response and "Restore" not in response)


def _check_incremental_range(part, head, start, expected, total, *, imported=False):
    """Bind the response to the requested position and the previously checked HEAD."""
    if (part.get("ContentRange") != f"bytes {start}-{start + expected - 1}/{total}"
            or type(part.get("ContentLength")) is not int or part["ContentLength"] != expected
            or part.get("ETag") != head["ETag"]
            or part.get("VersionId") != head.get("VersionId")
            or part.get("LastModified") != head.get("LastModified")
            or (not imported and not _standard_source_read(part))
            or (imported and (part.get('StorageClass', 'STANDARD') != head.get('StorageClass', 'STANDARD')
                              or part.get('ArchiveStatus') or part.get('DeleteMarker')))):
        raise IncrementalSourceMismatch("S3 range does not match the incremental object; review required")


def transfer_object(s3, namespace: str, source_bucket: str, destination_bucket: str,
                    object_id: int, rate_bytes_per_second: float, preserve_s3_tags: bool,
                    configured_multipart_part_size: int = DEFAULT_MULTIPART_PART_SIZE,
                    rate_resolver=None, direct_clients=None, *, express_window=None) -> Delivery | None:
    """Copy one object using an independent database session.

    A SQLAlchemy session is never shared between file workers. AWS credentials
    are assumed once per wave. Direct copies may reuse the thread's OCI
    client; multipart transfers still own an independent client. The optional
    Express gate is called on the coordinator thread, before each new batch.
    It admits a prefix of part sizes (zero pauses), or receives an empty
    tuple for final commit authorization.
    """
    with SessionLocal() as worker_session, ExitStack() as final_window:
        from app import checkpoint_guard
        from app.raiju_ownership import fence
        verify_owner = fence()
        verify_owner()
        renewal_trace = None
        if worker_pause_requested():
            raise GracefulWorkerShutdown("Raiju shutdown requested before object transfer")
        if express_window is not None and hasattr(express_window, "check_unresolved"):
            from app.express_window_reservation import WindowUnavailable
            try:
                if getattr(express_window, 'import_run_id', None):
                    def check_start():
                        if worker_pause_requested():
                            raise GracefulWorkerShutdown("Stopped during Express revalidation")
                    if _transfer_timing_settings.enabled:
                        from app.transfer_timing import ExpressTiming
                        renewal_trace = ExpressTiming(object_id, express_window.item_id, express_window.import_run_id)
                        express_window.timing = renewal_trace
                        final_window.callback(renewal_trace.finish)
                    revalidate_express(express_window.check_unresolved, check_start, renewal_trace=renewal_trace)
                else:
                    express_window.check_unresolved()
            except WindowUnavailable as exc:
                raise ExpressMultipartWindowClosed(str(exc)) from exc
        checkpoint_guard.limit(worker_session)
        from app import incremental_pipeline
        from app.main import WaveCreationConfiguration as configuration
        # Read membership together with the object, including after pilot shutdown.
        membership = (select(Wave.id).join(configuration, configuration.id == Wave.creation_configuration_id)
                      .where(Wave.id == ObjectRecord.wave_id, configuration.mode == incremental_pipeline.CHILD_MODE)
                      .exists())
        result = worker_session.execute(select(ObjectRecord, membership,
            express_priority.requires_window(ObjectRecord.wave_id))
            .where(ObjectRecord.id == object_id)).first()
        if result is None:
            return
        obj, incremental, protected = result
        if obj.multipart_upload_marker and not obj.multipart_upload_id:
            raise ExpressMultipartWindowClosed("EXPRESS_CREATE_UNCONFIRMED")
        if express_window is None and obj.multipart_upload_marker:
            from app.express_window_reservation import reservation
            if worker_session.scalar(select(reservation.c.id)
                    .join(TransferQueueItem, TransferQueueItem.id == reservation.c.item_id)
                    .where(TransferQueueItem.object_id == obj.id)):
                raise ExpressMultipartWindowClosed("WINDOW_ALREADY_RESERVED")
        if obj.state not in {ObjectState.RESTORED, ObjectState.TRANSFERRING}:
            return
        from app.express_window_reservation import DurableWindow
        imported = isinstance(express_window, DurableWindow) and express_window.import_run_id is not None
        if imported or protected:
            wave = worker_session.get(Wave, obj.wave_id)
            if imported:
                if (not wave or wave.planner_mode != 'P0_IMPORT' or wave.pipeline_run_id != express_window.import_run_id
                        or not worker_session.scalar(select(TransferQueueItem.id).where(
                            TransferQueueItem.id == express_window.item_id, TransferQueueItem.object_id == obj.id,
                            TransferQueueItem.wave_id == wave.id, TransferQueueItem.lease_token == express_window.lease_token))):
                    raise ExpressMultipartWindowClosed("P0_SELECTION_CHANGED")
            elif wave and wave.planner_mode == 'P0_IMPORT':
                raise ExpressMultipartWindowClosed("P0_IMPORT_HELD")
        # Use the same durable intent and commit evidence even for a single short part.
        empty_import = imported and obj.size_bytes == 0
        direct = empty_import or (obj.size_bytes <= DIRECT_SHA_LIMIT and not imported)
        if not direct and protected and express_window is None:
            raise ExpressMultipartWindowClosed("PILOT_SCOPE_UNVERIFIED")
        if express_window is not None and ((direct and not empty_import) or (not imported and obj.storage_class != 'STANDARD') or not obj.etag):
            raise ValueError("Express multipart windows require a pinned multipart object")
        destination_key = object_destination_key(obj)
        # Keep an accumulated active-copy duration.  A stopped worker may
        # resume this object later; downtime is intentionally not counted.
        if obj.state != ObjectState.TRANSFERRING:
            obj.transfer_elapsed_seconds = 0
        obj.state, obj.transfer_started_at = ObjectState.TRANSFERRING, utcnow()
        # Preserve the latest durable multipart progress until OCI has been
        # reconciled.  Restarting a Raiju must not make a resumed copy appear
        # to restart from zero in the operational UI.
        # Equal timestamps identify a startup heartbeat, not a reconciled
        # byte counter. Keep the UI progress but do not sample it yet.
        obj.transfer_progress_at, obj.transfer_rate_mbps = obj.transfer_started_at, 0
        worker_session.commit()

        from app.raiju_throughput import identity, sampler
        sample_key = identity(object_id, _utc_timestamp(obj.transfer_started_at))
        sampler.begin(sample_key, wave_id=obj.wave_id, source_id=obj.source_id, size_bytes=obj.size_bytes)
        final_window.callback(sampler.finish, sample_key)
        args = {"Bucket": source_bucket, "Key": obj.object_key}
        if obj.version_id:
            args["VersionId"] = obj.version_id
        read_args = dict(args)
        if imported:
            read_args['IfMatch'] = '"' + obj.etag.strip('"') + '"'
        elif incremental:
            if not obj.etag or not obj.last_modified or not obj.is_current_revision:
                raise RuntimeError("Incremental object lacks current discovery evidence")
            read_args['IfMatch'] = '"' + obj.etag.strip('"') + '"'
        # Only direct copies consume a full GET. Multipart reads use pinned ranges.
        verify_owner()
        response = s3.get_object(**read_args) if direct and not empty_import else s3.head_object(**read_args)
        wrong_class = (incremental or express_window is not None) and not _standard_source_read(response)
        if imported:
            from app.express_import_restore import inspect as inspect_restore
            evidence = inspect_restore(obj, response, utcnow())
            expected_expiry = _utc_timestamp(obj.restore_expires_at) if obj.restore_expires_at else None
            wrong_class = evidence.state != 'AVAILABLE' or evidence.expires_at != expected_expiry
        changed_revision = incremental and (
            response.get('ETag') != read_args['IfMatch']
            or (obj.version_id and response.get('VersionId') != obj.version_id)
            or response.get('ContentLength') != obj.size_bytes
            or not isinstance(response.get('LastModified'), datetime)
            or _utc_timestamp(response['LastModified']) != _utc_timestamp(obj.last_modified))
        if wrong_class or changed_revision:
            if direct and response.get('Body') is not None:
                response['Body'].close()
            raise IncrementalSourceMismatch("S3 object changed since incremental discovery; review required")
        if not direct and (response.get("ContentLength", obj.size_bytes) != obj.size_bytes or
                           (obj.etag and str(response.get("ETag", "")).strip('"') != obj.etag.strip('"'))):
            raise RuntimeError("S3 object changed since discovery; refusing multipart copy")
        if preserve_s3_tags:
            verify_owner()
        tags = s3.get_object_tagging(**args).get("TagSet", []) if preserve_s3_tags else []
        body = response["Body"] if direct and not empty_import else None
        # OCI metadata is preserved where supported. S3 object tags have no
        # equivalent OCI tag API, so their complete evidence remains in the
        # control database and a bounded JSON copy is stored as metadata.
        metadata = {str(k).lower(): str(v) for k, v in response.get("Metadata", {}).items()}
        metadata.pop("raijin-express-upload", None)
        # These immutable source facts let a later OCI-only reconciliation
        # prove that the object is associated with this discovered S3 version
        # without downloading the payload again.
        if obj.etag:
            metadata["raijin-source-etag"] = obj.etag
        if obj.last_modified:
            metadata["raijin-source-last-modified"] = obj.last_modified.isoformat()
        # This immutable provenance marks multipart sessions originated by
        # Raiju.  It lets operational diagnostics distinguish future
        # migration remnants from any independent OCI-compatible client.
        metadata["raijin-object-id"] = str(obj.id)
        tags_json = json.dumps({tag["Key"]: tag["Value"] for tag in tags}, separators=(",", ":"), ensure_ascii=False)
        if preserve_s3_tags:
            metadata["raijin-tags-json"] = tags_json[:1800]
        progress_bytes = 0
        elapsed_baseline = time.monotonic()

        def record_progress(size: int, part=None) -> None:
            nonlocal progress_bytes, elapsed_baseline
            now = time.monotonic()
            elapsed = obj.transfer_elapsed_seconds + max(0, now - elapsed_baseline)
            rate = recent_rate.record(size, now)
            stamp = utcnow()

            def write():
                if part:
                    number, evidence = part
                    worker_session.merge(MultipartCheckpointPart(
                        object_id=object_id, part_number=number, etag=evidence["etag"],
                        size_bytes=size, checksum_sha256=evidence["sha256"], updated_at=stamp,
                    ))
                    obj.multipart_updated_at = stamp
                obj.transfer_progress_bytes = progress_bytes + size
                obj.transfer_progress_at = stamp
                obj.transfer_elapsed_seconds = elapsed
                obj.transfer_rate_mbps = rate
                transfer_progress_hint(worker_session, obj.source_id, obj.wave_id)

            checkpoint_guard.persist(worker_session, write)
            progress_bytes += size
            elapsed_baseline = now
            sampler.accepted(sample_key, size, multipart=True)

        if not direct or direct_clients is None:
            signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
            oci_client = object_storage_client(signer)
        full_digest = hashlib.sha256()

        def check_pause():
            if worker_pause_requested():
                raise GracefulWorkerShutdown("Raiju shutdown requested at source-read checkpoint")

        def current_rate():
            return float(rate_resolver(object_id) if rate_resolver else rate_bytes_per_second)

        def read_part(part_body, limit: int) -> bytes:
            """Read one source payload at the lane's assigned pace.

            A Raiju formerly consumed an entire multipart part before checkpointing, which
            fast as the local disk allowed and slept only after its local OCI
            upload. Concurrent Raijus therefore produced repeated disk bursts
            well above the configured lane rate, starving the web host. Pace
            small source reads instead, retaining the same aggregate lane
            budget while keeping disk demand smooth and bounded.
            """
            chunks, remaining, consumed = [], limit, 0
            started = time.monotonic()
            while remaining:
                chunk = part_body.read(min(COPY_CHUNK_SIZE, remaining))
                if not chunk:
                    break
                chunks.append(chunk)
                full_digest.update(chunk)
                remaining -= len(chunk)
                consumed += len(chunk)
                effective_rate = float(rate_resolver(object_id) if rate_resolver else rate_bytes_per_second)
                if effective_rate > 0:
                    delay = (consumed / effective_rate) - (time.monotonic() - started)
                    if delay > 0:
                        _worker_shutdown_requested.wait(delay)
                if worker_pause_requested():
                    raise GracefulWorkerShutdown(
                        "Raiju shutdown requested after paced source-read checkpoint"
                    )
            return b"".join(chunks)

        if empty_import:
            from app.express_empty import deliver
            checksum_b64 = base64.b64encode(full_digest.digest()).decode("ascii")
            if direct_clients is not None:
                oci_client = direct_clients.acquire()
            worker_session.commit()
            try:
                deliver(express_window, oci_client, namespace, destination_bucket, destination_key,
                        metadata, response.get("ContentType"), checksum_b64,
                        (obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size))
            except WindowUnavailable as exc:
                raise ExpressMultipartWindowClosed(str(exc)) from exc
            checkpoint_guard.limit(worker_session)
            transfer_progress_hint(worker_session, obj.source_id, obj.wave_id)
            delivery_algorithm, delivery_checksum = "SHA256", checksum_b64
        elif direct:
            payload = read_part(body, obj.size_bytes)
            if len(payload) != obj.size_bytes:
                raise RuntimeError(f"S3 object ended early: expected {obj.size_bytes} bytes, received {len(payload)}")
            checksum_b64 = base64.b64encode(full_digest.digest()).decode("ascii")
            if direct_clients is not None:
                oci_client = direct_clients.acquire()
            try:
                verify_owner()
                oci_client.put_object(
                    namespace, destination_bucket, destination_key, payload,
                    content_length=obj.size_bytes, content_type=response.get("ContentType"), opc_meta=metadata,
                    opc_checksum_algorithm="SHA256", opc_content_sha256=checksum_b64,
                )
            except Exception:
                if direct_clients is not None:
                    direct_clients.discard()
                raise
            # A direct PUT has no intermediate checkpoint. Persist progress
            # and delivery evidence atomically in the final commit below.
            checkpoint_guard.limit(worker_session)
            transfer_progress_hint(worker_session, obj.source_id, obj.wave_id)
            delivery_algorithm, delivery_checksum = "SHA256", checksum_b64
        else:
            # A multipart upload is a durable transaction.  Do not abort it on
            # a transient failure: its upload id and accepted-part evidence are
            # checkpointed in PostgreSQL and a subsequent worker resumes it.
            upload_id = obj.multipart_upload_id
            persisted_parts = {
                str(row.part_number): {
                    "etag": row.etag, "size": row.size_bytes,
                    "sha256": row.checksum_sha256,
                }
                for row in worker_session.scalars(select(MultipartCheckpointPart).where(
                    MultipartCheckpointPart.object_id == obj.id
                ))
            }
            if not persisted_parts:
                persisted_parts = json.loads(obj.multipart_parts_json or "{}")
                for number, evidence in persisted_parts.items():
                    worker_session.merge(MultipartCheckpointPart(
                        object_id=obj.id, part_number=int(number), etag=evidence["etag"],
                        size_bytes=int(evidence["size"]),
                        checksum_sha256=evidence["sha256"], updated_at=utcnow(),
                    ))
            remote_parts: dict[int, dict] = {}
            if upload_id:
                try:
                    reconciled_parts = reconcile_multipart_checkpoint(
                        oci_client, namespace, destination_bucket, destination_key, upload_id
                    )
                except RuntimeError as exc:
                    # Ambiguous 404: keep both the grant and upload identity.
                    cause = exc.__cause__
                    if (hasattr(express_window, "prepare_commit")
                            and isinstance(cause, oci.exceptions.ServiceError)
                            and cause.status == 404 and cause.code == "NotFound"):
                        raise ExpressMultipartWindowClosed("EXPRESS_UPLOAD_UNCONFIRMED") from exc
                    raise
                if reconciled_parts is None:
                    if hasattr(express_window, "prepare_commit"):
                        raise ExpressMultipartWindowClosed("EXPRESS_UPLOAD_UNCONFIRMED")
                    # OCI explicitly reports this upload as absent. Clear only
                    # its local checkpoint and start a fresh transaction;
                    # completed destination objects are never removed.
                    upload_id, persisted_parts, remote_parts = None, {}, {}
                    obj.multipart_upload_id, obj.multipart_parts_json = None, "{}"
                    obj.multipart_upload_marker = None
                    worker_session.execute(delete(MultipartCheckpointPart).where(
                        MultipartCheckpointPart.object_id == obj.id
                    ))
                    worker_session.commit()
                else:
                    remote_parts = reconciled_parts
            if not upload_id:
                create_options = {}
                new_part_size = effective_multipart_part_size(obj.size_bytes, configured_multipart_part_size)
                durable_create = hasattr(express_window, "check_unresolved")
                if durable_create:
                    first_size = min(obj.size_bytes, new_part_size)
                    # Source metadata and OCI client preparation can consume
                    # the initial grant. Recheck before creating remote state.
                    from app.express_window_reservation import WindowUnavailable
                    try:
                        express_window.check_unresolved()
                    except WindowUnavailable as exc:
                        raise ExpressMultipartWindowClosed(str(exc)) from exc
                    marker = uuid4().hex
                    creation_identity = (
                        ObjectRecord.id == obj.id, ObjectRecord.is_current_revision.is_(True),
                        ObjectRecord.wave_id == obj.wave_id, ObjectRecord.source_id == obj.source_id,
                        ObjectRecord.object_key == obj.object_key, ObjectRecord.size_bytes == obj.size_bytes,
                        ObjectRecord.destination_object_key == obj.destination_object_key,
                        ObjectRecord.version_id.is_not_distinct_from(obj.version_id),
                        ObjectRecord.etag.is_not_distinct_from(obj.etag),
                        ObjectRecord.last_modified.is_not_distinct_from(obj.last_modified),
                        express_priority.empty_multipart_checkpoint(ObjectRecord),
                    )
                    claimed = worker_session.execute(update(ObjectRecord).where(
                        *creation_identity, ObjectRecord.multipart_upload_marker.is_(None),
                        ObjectRecord.multipart_upload_id.is_(None)).values(
                            multipart_upload_marker=marker, multipart_updated_at=utcnow()))
                    if claimed.rowcount != 1:
                        raise ExpressMultipartWindowClosed("EXPRESS_CREATE_UNCONFIRMED")
                    worker_session.commit()
                    create_options.update(retry_strategy=oci.retry.NoneRetryStrategy(),
                                          opc_client_request_id=f"raijin-create-{marker}")
                else:
                    obj.multipart_upload_marker = uuid4().hex if hasattr(express_window, "prepare_commit") else None
                upload_marker = marker if durable_create else obj.multipart_upload_marker
                if upload_marker:
                    metadata["raijin-express-upload"] = upload_marker
                details = oci.object_storage.models.CreateMultipartUploadDetails(
                    object=destination_key, content_type=response.get("ContentType"),
                    # CreateMultipartUploadDetails expects the full OCI header names.
                    metadata={f"opc-meta-{key}": value for key, value in metadata.items()},
                )
                if durable_create:
                    try:
                        express_window.before_create_call(marker, first_size)
                    except WindowUnavailable as exc:
                        # This stack has not entered the SDK. An interrupted
                        # process or a lost response must never use this path.
                        unused = worker_session.execute(update(ObjectRecord).where(
                            *creation_identity, ObjectRecord.multipart_upload_marker == marker,
                            ObjectRecord.multipart_upload_id.is_(None)).values(
                                multipart_upload_marker=None, multipart_updated_at=utcnow()))
                        if unused.rowcount != 1:
                            raise ExpressMultipartWindowClosed("EXPRESS_CREATE_UNCONFIRMED") from exc
                        worker_session.commit()
                        raise ExpressMultipartWindowClosed(str(exc)) from exc
                try:
                    verify_owner()
                    create = oci_client.create_multipart_upload(
                        namespace, destination_bucket, details, opc_checksum_algorithm="SHA256", **create_options)
                    upload_id = create.data.upload_id
                    if durable_create and (not isinstance(upload_id, str) or not 1 <= len(upload_id) <= 255):
                        raise ValueError("Invalid multipart creation receipt")
                except Exception as exc:
                    if durable_create:
                        raise ExpressMultipartWindowClosed("EXPRESS_CREATE_UNCONFIRMED") from exc
                    raise
                if durable_create:
                    # A late response must not replace another local checkpoint
                    # or attach an upload to a changed object revision.
                    attached = worker_session.execute(update(ObjectRecord).where(
                        *creation_identity, ObjectRecord.multipart_upload_marker == marker,
                        ObjectRecord.multipart_upload_id.is_(None),
                    ).values(multipart_upload_id=upload_id, multipart_part_size=new_part_size,
                             multipart_parts_json="{}", multipart_updated_at=utcnow()))
                    if attached.rowcount != 1:
                        raise ExpressMultipartWindowClosed("EXPRESS_CREATE_UNCONFIRMED")
                else:
                    obj.multipart_upload_id = upload_id
                    obj.multipart_part_size = new_part_size
                    obj.multipart_parts_json, obj.multipart_updated_at = "{}", utcnow()
                    worker_session.execute(delete(MultipartCheckpointPart).where(
                        MultipartCheckpointPart.object_id == obj.id
                    ))
                worker_session.commit()

            part_size = int(obj.multipart_part_size or effective_multipart_part_size(obj.size_bytes, configured_multipart_part_size))
            sampler.multipart(sample_key, part_size)
            upload_identity = (upload_id, obj.multipart_upload_marker, obj.multipart_part_size)
            total_parts = (obj.size_bytes + part_size - 1) // part_size
            size, source_id = obj.size_bytes, obj.source_id
            missing = []
            completed_bytes = 0
            for number in range(1, total_parts + 1):
                check_pause()
                expected = expected_part_size(size, number, part_size)
                remote = remote_parts.get(number)
                evidence = persisted_parts.get(str(number), {})
                if (reusable_multipart_part(remote, evidence, expected)
                        and remote["etag"] == evidence.get("etag")
                        and evidence.get("size") == expected
                        and express_priority.valid_part_receipt(evidence.get("etag"), evidence.get("sha256"))):
                    completed_bytes += expected
                else:
                    missing.append(number)
            recent_rate = raiju_multipart.RecentRate()
            express_part_request_ids = {}
            part_issuance = None
            if completed_bytes or obj.transfer_progress_bytes:
                progress_bytes = completed_bytes
                record_progress(0)

            # Pin every range to the same version. Never mix a replaced key
            # with parts already accepted for the discovered object.
            ranges = dict(args)
            budget = raiju_multipart.ReadBudget(current_rate, check_pause, _worker_shutdown_requested.wait)
            if response.get("ETag"):
                ranges["IfMatch"] = response["ETag"]

            def read_range(body, expected):
                chunks = []
                remaining = expected
                while remaining:
                    amount = min(COPY_CHUNK_SIZE, remaining)
                    budget.charge(amount)
                    chunk = body.read(amount)
                    if not chunk:
                        raise ConnectionError("Short S3 range for multipart part")
                    remaining -= len(chunk)
                    chunks.append(chunk)
                return b"".join(chunks)

            def copy_part(number):
                expected = expected_part_size(size, number, part_size)
                with sampler.copying_part(sample_key, expected):
                    return transfer_part(number, expected)

            def transfer_part(number, expected):
                start = (number - 1) * part_size
                times = dict(download=0., upload=0., checksum=0.)
                for attempt in range(2):
                    check_pause()
                    try:
                        before = time.monotonic()
                        verify_owner()
                        part = s3.get_object(**ranges, Range=f"bytes={start}-{start + expected - 1}")
                        try:
                            if incremental or express_window is not None:
                                _check_incremental_range(part, response, start, expected, size, imported=imported)
                            payload = read_range(part["Body"], expected)
                        finally:
                            part["Body"].close()
                        times["download"] += time.monotonic() - before
                        before = time.monotonic()
                        digest = sha256_b64(payload)
                        times["checksum"] += time.monotonic() - before
                        check_pause()
                        before = time.monotonic()
                        request_options = {}
                        if hasattr(express_window, "prepare_commit"):
                            request_options = {
                                "opc_client_request_id": express_part_request_ids[number],
                                "retry_strategy": oci.retry.NoneRetryStrategy(),
                            }
                        client = clients.acquire()
                        if part_issuance is not None:
                            times["client"] = time.monotonic() - before
                            before = time.monotonic()
                            check_pause()
                            express_window.before_part_call(part_issuance, upload_identity, number,
                                                            request_options["opc_client_request_id"])
                            times["express_guard"] = time.monotonic() - before
                            before = time.monotonic()
                        verify_owner()
                        uploaded = client.upload_part(
                            namespace, destination_bucket, destination_key, upload_id, number, payload,
                            content_length=expected, opc_checksum_algorithm="SHA256", opc_content_sha256=digest,
                            **request_options,
                        )
                        times["upload"] += time.monotonic() - before
                        etag = uploaded.headers["etag"]
                        if part_issuance is not None and (not isinstance(etag, str) or not etag.strip()):
                            raise ExpressMultipartWindowClosed("EXPRESS_OUTCOME_UNCONFIRMED")
                        return payload, {"etag": etag, "size": expected, "sha256": digest}, times
                    except GracefulWorkerShutdown:
                        raise
                    except Exception as exc:
                        if express_window is not None or attempt or classify_task_error(exc)[0] != "retry":
                            raise
                        raiju_multipart.record_retry()
                        payload = None
                        clients.discard()
                        _worker_shutdown_requested.wait(.25)

            checkpointed = set()

            def checkpoint(number, evidence):
                record_progress(evidence["size"], (number, evidence))
                persisted_parts[str(number)] = evidence
                if part_issuance is not None:
                    # record_progress commits the receipt. A failed commit or
                    # missing response must leave this exact request pending.
                    part_issuance.checkpointed(number, express_part_request_ids[number])
                    checkpointed.add(number)
                    if renewal_trace is not None:
                        renewal_trace.checkpoint(evidence["size"])

            slot_evidence = {}

            def report(*values):
                if imported:
                    express_window.observe_part_reads(values[0], values[3])
                if _transfer_timing_settings.enabled:
                    emit_multipart_timing(source_id, *values, express=express_window is not None,
                                          object_id=object_id, concurrency=slot_evidence)

            def report_incomplete(*values):
                if _transfer_timing_settings.enabled:
                    emit_multipart_timing(source_id, *values, outcome='incomplete', express=express_window is not None,
                                          object_id=object_id, concurrency=slot_evidence)

            @contextmanager
            def admit_window(sizes, **evidence):
                from app.express_window_reservation import WindowUnavailable
                try:
                    if hasattr(express_window, "admit"):
                        measure = _transfer_timing_settings.enabled and evidence.get('issuance') is not None
                        before = time.monotonic() if measure else None
                        with express_window.admit(sizes, **evidence) as allowed:
                            entered = time.monotonic() if measure else None
                            yield allowed
                            finished = time.monotonic() if measure else None
                        if measure:
                            settled = time.monotonic()
                            emit_multipart_reservation_timing(
                                source_id, allowed, entered - before, settled - finished, settled - before,
                            )
                    else:
                        allowed = express_window(sizes)
                        if type(allowed) is int and allowed == 0:
                            raise ExpressMultipartWindowClosed("Express window no longer admits work")
                        yield allowed
                except WindowUnavailable as exc:
                    raise ExpressMultipartWindowClosed(str(exc)) from exc

            def admit_batch(batch):
                from app.express_window_reservation import DurableWindow, PartIssuance

                nonlocal part_issuance
                evidence = {}
                if hasattr(express_window, "prepare_commit"):
                    evidence.update(part_numbers=batch, request_ids=express_part_request_ids, upload_id=upload_id)
                if isinstance(express_window, DurableWindow):
                    part_issuance = PartIssuance()
                    evidence['issuance'] = part_issuance
                return admit_window(tuple(expected_part_size(size, number, part_size) for number in batch), **evidence)

            resumed_window = False
            with DirectCopyClients() as clients:
                timing_options = {"report_incomplete": report_incomplete, "evidence": slot_evidence} if _transfer_timing_settings.enabled else {}
                if imported:
                    # Release host slots and settle all issued requests before waiting.
                    # On re-entry the full lease, scope, risk and capacity gates run again.
                    worker_session.commit()
                    from app.express_sample_contract import MAX_BATCH_PARTS
                    # Retain performance history for this file only, never an old permit.
                    policy = raiju_multipart.Parallelism(ceiling=MAX_BATCH_PARTS)
                    def run_remaining():
                        nonlocal resumed_window
                        if resumed_window:
                            express_window.check_unresolved()
                        try:
                            raiju_multipart.run([n for n in missing if n not in checkpointed],
                                part_size, _raiju_host_capacity, check_pause, copy_part, checkpoint,
                                None if completed_bytes or resumed_window else full_digest, report,
                                admit_batch=admit_batch, executor=pool, policy=policy, **timing_options)
                        except ExpressMultipartWindowClosed:
                            resumed_window = True
                            raise
                    try:
                        # Keep thread-local OCI clients, not permits or outstanding
                        # writes, across settled revalidations of this one file.
                        with raiju_multipart.part_pool() as pool:
                            revalidate_express(run_remaining, check_pause, progress=lambda: len(checkpointed),
                                               renewal_trace=renewal_trace)
                    except WindowUnavailable as exc:
                        raise ExpressMultipartWindowClosed(str(exc)) from exc
                elif express_window is not None:
                    raiju_multipart.run(missing, part_size, _raiju_host_capacity, check_pause,
                                        copy_part, checkpoint, None if completed_bytes else full_digest, report,
                                        admit_batch=admit_batch, **timing_options)
                else:
                    raiju_multipart.run(missing, part_size, _raiju_host_capacity, check_pause,
                                        copy_part, checkpoint, None if completed_bytes else full_digest, report, **timing_options)
            check_pause()
            commit_started = time.monotonic() if _transfer_timing_settings.enabled else None
            # Finish local validation and SDK request assembly before taking
            # the shared commit reservation. No provider call is possible yet.
            if express_window is not None and len(persisted_parts) != total_parts:
                raise RuntimeError("Unexpected Express multipart receipt count")
            parts, part_digests = [], []
            for number in range(1, total_parts + 1):
                evidence = persisted_parts[str(number)]
                if express_window is not None and not express_priority.valid_part_receipt(
                        evidence.get("etag"), evidence.get("sha256")):
                    raise RuntimeError("Invalid Express multipart receipt")
                part_digests.append(base64.b64decode(evidence["sha256"], validate=True))
                parts.append(oci.object_storage.models.CommitMultipartUploadPartDetails(
                    part_num=number, etag=evidence["etag"]))
            if progress_bytes != size or any(len(d) != 32 for d in part_digests):
                raise RuntimeError("Multipart upload has incomplete part evidence")
            if renewal_trace is not None:
                renewal_trace.finalization('parts_verified', reused_bytes=completed_bytes)
            delivery_algorithm = "SHA256_MULTIPART"
            delivery_checksum = base64.b64encode(hashlib.sha256(b"".join(part_digests)).digest()).decode("ascii")
            commit_options = {}
            commit_details = oci.object_storage.models.CommitMultipartUploadDetails(parts_to_commit=parts)
            commit_deadline = None
            if hasattr(express_window, "prepare_commit"):
                endpoint = getattr(getattr(oci_client, "base_client", None), "endpoint", None)
                metadata_json = json.dumps(response.get("Metadata", {}))
                parts_json = json.dumps(persisted_parts, separators=(",", ":"))
                commit_options["retry_strategy"] = oci.retry.NoneRetryStrategy()
            if express_window is not None:
                check_pause()
                # Only retry entry, never a prepared intent or an OCI call.
                def enter_commit():
                    return final_window.enter_context(admit_window(()))
                commit_allowed = revalidate_express(enter_commit, check_pause, renewal_trace=renewal_trace) if imported else enter_commit()
                if type(commit_allowed) is not int or commit_allowed != 1:
                    raise ExpressMultipartWindowClosed("Express window no longer admits the final commit")
            if hasattr(express_window, "prepare_commit"):
                obj.metadata_json, obj.tags_json = metadata_json, tags_json
                obj.multipart_parts_json = parts_json
                commit_deadline = express_window.prepare_commit(worker_session, obj=obj, endpoint=endpoint,
                    namespace=namespace, bucket=destination_bucket, key=destination_key, checksum=delivery_checksum)
            if commit_started is not None:
                from app.transfer_timing import emit_multipart_commit_timing
                call_started = None
                provider_seconds = None
                recorded = False

                def report_commit():
                    if call_started is None:
                        return
                    emit_multipart_commit_timing(
                        source_id, time.monotonic() - commit_started,
                        'recorded' if recorded else 'unconfirmed',
                        provider_seconds=provider_seconds, before_call_seconds=call_started - commit_started,
                        express=express_window is not None)

                # Never report a veto as an attempted commit. Cover every
                # exit after issuance, including failures staging the receipt.
                final_window.callback(report_commit)
            if hasattr(express_window, "before_commit_call"):
                from app.express_window_reservation import CommitNotStarted

                try:
                    check_pause()
                except GracefulWorkerShutdown as exc:
                    raise CommitNotStarted("DISPATCH_PAUSED") from exc
                express_window.before_commit_call(commit_deadline, upload_identity)
            if commit_started is not None:
                call_started = time.monotonic()
            verify_owner()
            if renewal_trace is not None:
                renewal_trace.finalization('commit_requested')
            oci_client.commit_multipart_upload(
                namespace, destination_bucket, destination_key, upload_id,
                commit_details,
                **commit_options,
            )
            if commit_started is not None:
                provider_seconds = time.monotonic() - call_started
            if renewal_trace is not None:
                renewal_trace.finalization('oci_accepted')
            checkpoint_guard.limit(worker_session)
            if hasattr(express_window, "stage_delivery"):
                express_window.stage_delivery(worker_session, object_id=object_id, checksum=delivery_checksum)
            obj.multipart_upload_id, obj.multipart_updated_at = None, utcnow()
            obj.multipart_upload_marker = None
            obj.multipart_parts_json = json.dumps(persisted_parts, separators=(",", ":"))
            worker_session.execute(delete(MultipartCheckpointPart).where(
                MultipartCheckpointPart.object_id == obj.id
            ))
        # A resumed multipart transfer may deliberately skip already-accepted
        # source ranges, so a linear source SHA-256 is unavailable in that run.
        # Per-part SHA-256 evidence and OCI acceptance remain the normal
        # cryptographic control; a deep audit can request a full reread later.
        checksum = full_digest.hexdigest() if direct or not (completed_bytes or resumed_window) else None
        obj.metadata_json, obj.tags_json = json.dumps(response.get("Metadata", {})), tags_json
        obj.source_checksum, obj.destination_checksum = checksum, None
        # OCI independently verifies the submitted SHA-256 before accepting a
        # direct object or every multipart part. This is the normal integrity
        # control; a full destination reread remains an explicit deep audit.
        obj.checksum_algorithm, obj.integrity_verified_at, obj.integrity_error = ("SHA256" if checksum else "SHA256_MULTIPART_PARTS"), None, None
        obj.delivery_integrity_algorithm = delivery_algorithm
        obj.delivery_integrity_checksum = delivery_checksum
        obj.delivery_integrity_status, obj.delivery_integrity_verified_at = "OCI_ACCEPTED", utcnow()
        obj.transfer_elapsed_seconds += max(0, time.monotonic() - elapsed_baseline)
        obj.state, obj.transferred_at = ObjectState.TRANSFERRED, utcnow()
        obj.transfer_progress_bytes, obj.transfer_progress_at, obj.transfer_rate_mbps = obj.size_bytes, utcnow(), 0
        receipt = Delivery(object_id, obj.size_bytes, obj.transferred_at,
                           reused_bytes=0 if direct else completed_bytes)
        try:
            worker_session.commit()
        except Exception as exc:
            if not direct and hasattr(express_window, "stage_delivery"):
                raise ExpressReceiptUnconfirmed(receipt, delivery_checksum) from exc
            raise
        if renewal_trace is not None and not direct:
            renewal_trace.finalization('receipt_persisted')
        if direct:
            sampler.accepted(sample_key, receipt.size)
        if not direct and commit_started is not None:
            recorded = True
        return receipt


def _continuous_source_now(source: Source) -> datetime:
    return utcnow()


def _utc_timestamp(value: datetime) -> datetime:
    """Normalize SQLite test rows without changing PostgreSQL UTC values."""
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def _lane_event_summary(session, source: Source, kind: str, message: str,
                        *, wave_id: int | None = None, interval_seconds: int = 300) -> None:
    """Keep durable batches as full evidence without emitting one event/object."""
    latest = session.scalar(select(Event).where(
        Event.source_id == source.id, Event.kind == kind,
    ).order_by(Event.created_at.desc(), Event.id.desc()).limit(1))
    now = utcnow()
    if latest and (now - _utc_timestamp(latest.created_at)).total_seconds() < interval_seconds:
        return
    event(session, kind, message, source_id=source.id, wave_id=wave_id)


@dataclass(frozen=True)
class RaijuHostCapacity:
    effective_cap: int
    factor: float
    reason: str
    memory_available_bytes: int
    memory_total_bytes: int
    load_ratio: float = 0.0
    memory_ratio: float = 1.0
    swap_ratio: float = 1.0


def _raiju_host_capacity(multipart_part_size: int = DEFAULT_MULTIPART_PART_SIZE) -> RaijuHostCapacity:
    """Return an enforceable host/database admission budget.

    A Raiju can retain a multipart part plus Python/SDK/socket overhead.  The
    estimate is intentionally pessimistic; it protects PostgreSQL and
    the OS before the lane can turn available memory into swap pressure.
    """
    cpu_count = max(1, os.cpu_count() or 1)
    try:
        load_ratio = os.getloadavg()[0] / cpu_count
    except (AttributeError, OSError):
        load_ratio = 0.0
    mem_total = mem_available = swap_total = swap_free = 0
    try:
        with open("/proc/meminfo", encoding="utf-8") as meminfo:
            values = dict(
                line.split(":", 1) for line in meminfo if ":" in line
            )
        mem_total = int(values.get("MemTotal", "0 kB").split()[0] or 0)
        mem_available = int(values.get("MemAvailable", "0 kB").split()[0] or 0)
        swap_total = int(values.get("SwapTotal", "0 kB").split()[0] or 0)
        swap_free = int(values.get("SwapFree", "0 kB").split()[0] or 0)
    except (OSError, ValueError):
        pass
    # /proc reports KiB.  Reserve one GiB for non-Raiju processes and retain
    # one 64 MiB part plus a conservative 32 MiB runtime allowance per slot.
    mem_total_bytes, mem_available_bytes = mem_total * 1024, mem_available * 1024
    try:
        container_sample = host_resources.Probe().sample()
        mem_available_bytes = min(mem_available_bytes, container_sample.memory_headroom_bytes)
        if container_sample.own_limit_bytes is not None:
            mem_total_bytes = min(mem_total_bytes, container_sample.own_limit_bytes)
    except host_resources.Unavailable:
        # Missing telemetry is not permission to fill an unknown container.
        mem_available_bytes = 0
    reserve_bytes = 1024 * 1024 * 1024
    per_raiju_bytes = max(96 * 1024 * 1024, int(multipart_part_size) + 32 * 1024 * 1024)
    memory_cap = max(
        RAIJU_MIN_WORKERS,
        int(max(0, mem_available_bytes - reserve_bytes) // per_raiju_bytes),
    ) if mem_total_bytes else RAIJU_MAX_WORKERS
    memory_ratio = (mem_available_bytes / mem_total_bytes) if mem_total_bytes else 0.0
    swap_ratio = (swap_free / swap_total) if swap_total else 1.0
    cap = min(RAIJU_MAX_WORKERS, RAIJU_DB_SAFE_WORKERS, memory_cap)
    factor, reason = 1.0, "host and database capacity available"
    if load_ratio >= .95 or memory_ratio <= .10 or swap_ratio <= .15:
        cap = min(cap, RAIJU_MIN_WORKERS)
        factor, reason = .50, "host pressure: admission capped at transfer floor"
    elif load_ratio >= .75 or memory_ratio <= .20 or swap_ratio <= .30:
        cap = min(cap, max(RAIJU_MIN_WORKERS, math.floor(cap * .75)))
        factor, reason = .75, "host pressure: admission capped below nominal capacity"
    if memory_cap < min(RAIJU_MAX_WORKERS, RAIJU_DB_SAFE_WORKERS):
        reason = f"{reason}; memory budget permits {memory_cap} Raiju(s)"
    if RAIJU_DB_SAFE_WORKERS < RAIJU_MAX_WORKERS:
        reason = f"{reason}; database safe ceiling is {RAIJU_DB_SAFE_WORKERS}"
    return RaijuHostCapacity(
        effective_cap=max(RAIJU_MIN_WORKERS, cap), factor=factor, reason=reason,
        memory_available_bytes=mem_available_bytes, memory_total_bytes=mem_total_bytes,
        load_ratio=load_ratio, memory_ratio=memory_ratio, swap_ratio=swap_ratio,
    )


def _raiju_host_capacity_factor() -> tuple[float, str]:
    """Compatibility view used by existing telemetry and contract tests."""
    capacity = _raiju_host_capacity()
    return capacity.factor, capacity.reason


def _continuous_raiju_worker_count(session, source: Source, available_objects: int,
                                   max_throughput_mbps: int, *, settings=None,
                                   details: bool = False):
    """Return a safe bootstrap/resume target for the live lane controller.

    Historical object rates remain useful diagnostics, but they must not
    decide expansion: each rate is already affected by the source-wide
    bandwidth share assigned to the object.  The live controller takes all
    scale decisions from measured aggregate lane throughput instead.
    """
    if available_objects <= 0:
        empty = {"target": 0, "observed_lane_mbps": 0.0, "observed_per_raiju_mbps": 0.0,
                 "host_capacity_factor": 1.0, "host_capacity_reason": "no eligible backlog",
                 "effective_worker_cap": 0,
                 "marginal_gain_mbps": 0.0, "reason": "no eligible backlog"}
        return empty if details else 0
    floor = min(RAIJU_MIN_WORKERS, available_objects)
    capacity = _raiju_host_capacity(
        int(getattr(settings, "multipart_part_size_mib", 64) or 64) * 1024 * 1024
    )
    capacity_factor, capacity_reason = capacity.factor, capacity.reason
    # The previous target is runtime evidence, not source-local evidence.
    # A second source must resume the conservative lane cohort rather than
    # bootstrap a competing cohort of its own.
    previous = session.scalar(select(TransferDispatchBatch.worker_target).where(
        TransferDispatchBatch.worker_target > 0,
    ).order_by(TransferDispatchBatch.started_at.desc(), TransferDispatchBatch.id.desc()).limit(1))
    previous_target = int(previous or floor)
    # Start a resumed lane from the smallest proven cohort, not from the last
    # batch target. Historical targets can be inflated by an older model or a
    # transient restart; treating them as capacity evidence would recreate 30+
    # Raijus before a single fresh aggregate measurement. The controller adds
    # one cooperative slot only after 12 samples below the 90% operational floor.
    bootstrap_target = min(previous_target, max(floor, RAIJU_BOOTSTRAP_WORKERS))
    chosen = min(RAIJU_MAX_WORKERS, available_objects, bootstrap_target, capacity.effective_cap)
    chosen = max(floor, chosen)
    autoscale_reason = (
        "resuming conservative productive cohort; aggregate feedback will tune concurrency"
        if previous else "cold-start floor; aggregate feedback will tune concurrency"
    )
    if capacity_factor < 1:
        # Capacity samples fluctuate around the host thresholds. The event is
        # an operator signal that the admitted cohort changed, not a per-loop
        # telemetry stream; do not emit a new incident merely because the
        # explanatory wording switches between adjacent pressure bands.
        guard_signature = f"Raikou limited Raiju admission to {chosen}/{previous_target}"
        message = (
            f"{guard_signature}: {capacity_reason}; "
            f"load={capacity.load_ratio:.2f}, memory_available={capacity.memory_ratio:.0%}, "
            f"swap_free={capacity.swap_ratio:.0%}"
        )
        # This decision is evaluated on every dispatcher heartbeat.  Keep the
        # evidence when it changes, but avoid turning a persistent capacity
        # guard into an event flood that hides actual transfer failures.
        latest = session.scalar(select(Event).where(
            Event.source_id.is_(None), Event.kind == "RAIJU_AUTOSCALE_HOST_GUARD",
        ).order_by(Event.created_at.desc(), Event.id.desc()).limit(1))
        now = utcnow()
        if (latest is None or not str(latest.message or "").startswith(guard_signature + ":") or
                (now - _utc_timestamp(latest.created_at)).total_seconds() >= 3600):
            event(session, "RAIJU_AUTOSCALE_HOST_GUARD", message)
    result = {"target": chosen, "observed_lane_mbps": 0.0,
              "observed_per_raiju_mbps": 0.0,
              "host_capacity_factor": capacity_factor, "host_capacity_reason": capacity_reason,
              "host_worker_cap": capacity.effective_cap,
              "effective_worker_cap": min(available_objects, capacity.effective_cap),
              "marginal_gain_mbps": 0.0, "reason": autoscale_reason}
    return result if details else chosen


def _continuous_new_stream_rate(total_rate: float, desired_workers: int,
                                occupied_rates: list[float] | tuple[float, ...] = (),
                                starts_remaining: int = 1) -> float:
    """Allocate a fair share without turning later slots into 1 B/s streams."""
    if total_rate <= 0:
        return 0.0  # Zero is the byte reader's no-pacing sentinel, not 1 B/s.
    total_rate = float(total_rate)
    desired_workers = max(1, int(desired_workers))
    fair_share = total_rate / desired_workers
    remaining = max(1.0, total_rate - sum(max(0.0, float(rate)) for rate in occupied_rates))
    return max(1.0, min(fair_share, remaining / max(1, int(starts_remaining))))


def _continuous_critical_work_exists(session, source_id: int, critical_priority: int) -> bool:
    return bool(session.scalar(select(func.count(TransferQueueItem.id)).where(
        TransferQueueItem.source_id == source_id,
        TransferQueueItem.state.in_([
            TransferQueueState.READY, TransferQueueState.LEASED,
            TransferQueueState.RETRY_WAIT, TransferQueueState.MULTIPART_RESUME,
        ]),
        TransferQueueItem.priority_score >= int(critical_priority),
    )) or 0)


def publish_raiju_capacity(session, settings) -> None:
    """Publish even on an empty lane, without fabricating a controller decision."""
    cap = _raiju_host_capacity(int(settings.multipart_part_size_mib) * 1024 * 1024).effective_cap
    lane = RuntimeLaneControlState.__table__
    if session.scalar(select(lane.c.host_worker_cap).where(lane.c.id == 1)) == cap:
        return
    # A second worker can be starting at the same time. Do not replace the
    # controller's limits or advance its decision timestamp on a capacity change.
    if session.get_bind().dialect.name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    session.execute(insert(lane).values(id=1, host_worker_cap=cap).on_conflict_do_update(
        index_elements=[lane.c.id], set_={"host_worker_cap": cap},
        where=lane.c.host_worker_cap.is_distinct_from(cap)))
    session.commit()


def _runtime_lane_control_state(session) -> RuntimeLaneControlState:
    """Lock the singleton controller that governs the shared physical lane."""
    state = session.scalar(select(RuntimeLaneControlState).where(
        RuntimeLaneControlState.id == 1
    ).with_for_update())
    if state is None:
        state = RuntimeLaneControlState(id=1)
        session.add(state)
        session.flush()
    return state


def _lane_progress_baseline(state) -> dict[str, int] | None:
    """A missing or corrupt snapshot is not an empty pre-dispatch window."""
    if state.sample_at is None:
        return None
    try:
        previous = json.loads(state.sample_progress_json)
    except (TypeError, ValueError):
        return None
    if not isinstance(previous, dict) or any(
            type(value) is not int or value < 0 for value in previous.values()):
        return None
    return previous


def _continuous_aggregate_rate_sample(session, state: RuntimeLaneControlState,
                                      item_ids: list[int], *, now: datetime,
                                      completed_bytes: int = 0) -> tuple[float, bool]:
    """Measure lane rate from monotonic progress deltas in a new time window.

    Summing each object's last instantaneous rate lets the same persisted
    checkpoint influence several control decisions.  The controller instead
    records one source-local progress snapshot and accepts a sample only once
    its window elapsed. Completed bytes supplied by the owning dispatcher are
    limited to the current window and exclude any previously sampled progress.
    New active objects establish a baseline rather than inventing earlier I/O.
    """
    previous_rate = float(state.observed_lane_mbps or 0)
    if not item_ids and not completed_bytes:
        return previous_rate, False
    previous = _lane_progress_baseline(state)
    # Measure every active Raiju, including work admitted by another source.
    # ``item_ids`` remains accepted for compatibility with the call site but is
    # deliberately not a controller boundary.
    rows = session.execute(select(
        ObjectRecord.id, ObjectRecord.transfer_progress_bytes, ObjectRecord.transfer_started_at,
    ).join(TransferQueueItem, TransferQueueItem.object_id == ObjectRecord.id).where(
        TransferQueueItem.state == TransferQueueState.LEASED,
        # A durable delivery can remain leased until the async finalizer
        # commits. Only settlement may count its last bytes.
        ObjectRecord.state == ObjectState.TRANSFERRING,
        ObjectRecord.transfer_progress_at.is_not(None),
        (ObjectRecord.transfer_started_at.is_(None)
         | (ObjectRecord.transfer_progress_at > ObjectRecord.transfer_started_at)),
        ObjectRecord.transfer_progress_bytes.between(0, ObjectRecord.size_bytes),
    )).all()
    current = {str(object_id): progress for object_id, progress, _started in rows}
    if not current and not completed_bytes:
        return previous_rate, False
    sample_at = _utc_timestamp(state.sample_at) if state.sample_at else None
    elapsed = (now - sample_at).total_seconds() if sample_at else 0
    if previous is None or elapsed < 0 or elapsed > 3 * LANE_RATE_SAMPLE_WINDOW_SECONDS:
        state.sample_at = now
        state.sample_progress_json = json.dumps(current, separators=(",", ":"))
        return previous_rate, False
    if elapsed < LANE_RATE_SAMPLE_WINDOW_SECONDS:
        return previous_rate, False
    # A first appearance has no previous interval, so it cannot fabricate a
    # high lane rate. It becomes eligible on the next independent window.
    # A retry may have the same object ID but a different recovered offset.
    delta = sum(max(0, progress - previous[str(object_id)])
                for object_id, progress, started in rows
                if str(object_id) in previous and (not started or _utc_timestamp(started) < sample_at))
    delta += max(0, int(completed_bytes))
    if delta <= 0:
        # Roll the baseline even when no comparable object progressed.  In
        # particular, a complete object-set rotation has no intersection with
        # the former snapshot; keeping that snapshot forever prevents every
        # later object from ever becoming measurable.  This refresh is not a
        # throughput sample and therefore must not move ``observed_at``.
        state.sample_at = now
        state.sample_progress_json = json.dumps(current, separators=(",", ":"))
        return previous_rate, False
    rate = round((delta * 8) / elapsed / 1_000_000, 2)
    state.sample_at = now
    state.sample_progress_json = json.dumps(current, separators=(",", ":"))
    state.observed_lane_mbps = rate
    state.observed_at = now
    if isinstance(state, TransferAutoscaleState):
        # Direct source measurements are retained for source forecasts and
        # historical drill-down. Live Raiju control uses RuntimeLaneControlState
        # and therefore writes RuntimeLaneMeasurement below instead.
        session.add(TransferLaneMeasurement(
            source_id=state.source_id, observed_at=now,
            aggregate_mbps=rate, active_workers=len(current),
        ))
    else:
        session.add(RuntimeLaneMeasurement(
            observed_at=now,
            aggregate_mbps=rate,
            active_workers=len(current),
        ))
    return rate, True


def _completed_bytes_in_sample(state, object_id: int, size_bytes: int, started_at: datetime,
                               *, reused_bytes: int = 0) -> int:
    """Conservative completed-byte contribution since the current baseline."""
    previous = _lane_progress_baseline(state)
    if previous is None or started_at is None or not 0 <= reused_bytes <= size_bytes:
        return 0
    key = str(object_id)
    if key not in previous and _utc_timestamp(started_at) < _utc_timestamp(state.sample_at):
        return 0
    return max(0, size_bytes - max(previous.get(key, 0), reused_bytes))


def _continuous_operational_ceiling_mbps(session, configured_or_source: float | int,
                                         configured_mbps: float | None = None,
                                         *, now: datetime) -> tuple[float, int]:
    """Return a trustworthy recent P95, or the configured link contract.

    A low-throughput epoch cannot redefine success downward. The empirical
    ceiling is accepted only after at least one hour of independent 20-second
    windows and when its P95 already proves at least 85% of the configured
    link. This lets an efficient cohort satisfy the >=90% operational goal
    without adding pressure or making a degraded lane look healthy.
    """
    # ``configured_mbps`` is retained only for direct historical tests. Live
    # dispatchers pass one value and always consume the runtime-wide series.
    configured_value = float(configured_or_source if configured_mbps is None else configured_mbps)
    if configured_value <= 0:
        return 0.0, 0  # No saturation contract; retain serial growth/host guards.
    if configured_mbps is None:
        configured = max(1.0, float(configured_or_source))
        query = select(RuntimeLaneMeasurement.aggregate_mbps).where(
            RuntimeLaneMeasurement.observed_at >= now - timedelta(hours=6),
            RuntimeLaneMeasurement.aggregate_mbps > 0,
        ).order_by(RuntimeLaneMeasurement.observed_at.desc()).limit(1080)
    else:
        configured = max(1.0, float(configured_mbps))
        query = select(TransferLaneMeasurement.aggregate_mbps).where(
            TransferLaneMeasurement.source_id == int(configured_or_source),
            TransferLaneMeasurement.observed_at >= now - timedelta(hours=6),
            TransferLaneMeasurement.aggregate_mbps > 0,
        ).order_by(TransferLaneMeasurement.observed_at.desc()).limit(1080)
    samples = list(session.scalars(query))
    if len(samples) < LANE_EFFECTIVE_CEILING_MIN_SAMPLES:
        return configured, len(samples)
    ordered = sorted(float(value) for value in samples)
    p95 = ordered[min(len(ordered) - 1, math.ceil(len(ordered) * .95) - 1)]
    if p95 < configured * LANE_EFFECTIVE_CEILING_MIN_CONFIGURED_RATIO:
        return configured, len(samples)
    return min(configured, p95), len(samples)


def _continuous_item_query(source_id: int, now: datetime,
                           minimum_priority: int | None = None):
    query = (
        select(TransferQueueItem)
        .join(Wave, Wave.id == TransferQueueItem.wave_id)
        .where(
            express_priority.ordinary(TransferQueueItem.wave_id),
            TransferQueueItem.source_id == source_id,
            TransferQueueItem.state.in_([
                TransferQueueState.READY, TransferQueueState.RETRY_WAIT,
                TransferQueueState.MULTIPART_RESUME,
            ]),
            or_(TransferQueueItem.retry_at.is_(None), TransferQueueItem.retry_at <= now),
            Wave.status.not_in(["PAUSED", "RESTORE_REAPPROVAL_REQUIRED"]),
        )
    )
    if minimum_priority is not None:
        query = query.where(TransferQueueItem.priority_score >= int(minimum_priority))
    # The expiration is the stable database-side urgency order. Scores are
    # refreshed on a bounded candidate page immediately before this query,
    # avoiding a full source scan for every free worker slot.
    return transfer_resume_preference.without_uncertain_reservation(query).order_by(
            TransferQueueItem.restore_expires_at.is_(None),
            TransferQueueItem.restore_expires_at,
            TransferQueueItem.priority_score.desc(),
            TransferQueueItem.available_at,
            TransferQueueItem.id,
        )


def _continuous_ready_item_count(session, source_id: int, now: datetime) -> int:
    """Return dispatchable work up to the maximum number of usable slots."""
    candidates = (
        select(TransferQueueItem.id).join(Wave, Wave.id == TransferQueueItem.wave_id).where(
            express_priority.dispatchable(TransferQueueItem, session, now=now),
            TransferQueueItem.source_id == source_id,
            TransferQueueItem.state.in_([
                TransferQueueState.READY, TransferQueueState.RETRY_WAIT,
                TransferQueueState.MULTIPART_RESUME,
            ]),
            or_(TransferQueueItem.retry_at.is_(None), TransferQueueItem.retry_at <= now),
            Wave.status.not_in(["PAUSED", "RESTORE_REAPPROVAL_REQUIRED"]),
        ).limit(RAIJU_MAX_WORKERS).subquery()
    )
    return int(session.scalar(select(func.count()).select_from(candidates)) or 0)


def _continuous_global_ready_item_count(session, now: datetime) -> int:
    """Count up to the shared lane's maximum capacity, not the whole backlog."""
    candidates = select(TransferQueueItem.id).join(
        Wave, Wave.id == TransferQueueItem.wave_id
    ).join(Source, Source.id == TransferQueueItem.source_id).where(
        express_priority.dispatchable(TransferQueueItem, session, now=now),
        Source.archived_at.is_(None),
        TransferQueueItem.state.in_([
            TransferQueueState.READY, TransferQueueState.RETRY_WAIT,
            TransferQueueState.MULTIPART_RESUME,
        ]),
        or_(TransferQueueItem.retry_at.is_(None), TransferQueueItem.retry_at <= now),
        Wave.status.not_in(["PAUSED", "RESTORE_REAPPROVAL_REQUIRED"]),
    ).limit(RAIJU_MAX_WORKERS).subquery()
    return int(session.scalar(select(func.count()).select_from(candidates)) or 0)


def _continuous_global_leased_count(session, completed=()) -> int:
    query = select(func.count(TransferQueueItem.id)).join(
        Source, Source.id == TransferQueueItem.source_id
    ).where(Source.archived_at.is_(None), TransferQueueItem.state == TransferQueueState.LEASED)
    if completed:
        query = query.where(or_(TransferQueueItem.lease_token.is_(None),
                                tuple_(TransferQueueItem.id, TransferQueueItem.lease_token).not_in(completed)))
    return int(session.scalar(query) or 0)


def _safe_aws_provider_message(value: object) -> str:
    """Preserve AWS authorization context without persisting bearer material."""
    message = str(value or "")
    message = re.sub(r"(?i)(x-amz-security-token|signature|credential|token)=([^\s&]+)", r"\1=[REDACTED]", message)
    message = re.sub(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b", "[AWS_ACCESS_KEY_REDACTED]", message)
    return message[:8000]


def aws_transfer_error_evidence(error: Exception, source: Source, obj: ObjectRecord | None) -> dict:
    """Create durable, operator-actionable evidence for one failed S3 read."""
    response = getattr(error, "response", None) or {}
    detail = response.get("Error", {}) if isinstance(response, dict) else {}
    metadata = response.get("ResponseMetadata", {}) if isinstance(response, dict) else {}
    evidence = {
        "provider": "AWS",
        "operation": str(getattr(error, "operation_name", "") or type(error).__name__),
        "http_status": metadata.get("HTTPStatusCode"),
        "error_code": detail.get("Code"),
        "provider_message": _safe_aws_provider_message(detail.get("Message")),
        "request_id": metadata.get("RequestId"),
        "source_bucket": source.s3_bucket,
        # Keys can contain sensitive business identifiers. The stable digest
        # lets an operator correlate a failed record without exporting it.
        "object_key_sha256": hashlib.sha256((obj.object_key if obj else "").encode("utf-8")).hexdigest() if obj else None,
    }
    return {key: value for key, value in evidence.items() if value not in (None, "")}


def oci_transfer_error_evidence(error: Exception) -> dict | None:
    """Keep provider correlation fields, never exception text, URLs or headers."""
    if not isinstance(error, oci.exceptions.ServiceError):
        return None
    evidence = {"provider": "OCI"}
    if type(error.status) is int and 100 <= error.status <= 599:
        evidence["http_status"] = error.status
    for name, attribute, pattern in (
        ("error_code", "code", r"[A-Za-z][A-Za-z0-9_.-]{0,79}"),
        ("operation", "operation_name", r"[A-Za-z][A-Za-z0-9_.-]{0,79}"),
        ("request_id", "request_id", r"[A-Za-z0-9/_.:+-]{1,256}"),
    ):
        value = getattr(error, attribute, None)
        if isinstance(value, str) and re.fullmatch(pattern, value):
            evidence[name] = value
    return evidence


def _remember_transfer_error(item: TransferQueueItem, message: str, *, evidence: dict | None = None) -> None:
    """Persist failure evidence separately from mutable scheduling rationale."""
    try:
        details = json.loads(item.priority_details_json or "{}")
    except (TypeError, ValueError):
        details = {}
    if not isinstance(details, dict):
        details = {}
    details["last_transfer_error"] = {
        "message": message[:8000],
        "at": utcnow().isoformat(),
        "attempt": int(item.attempts or 0),
    }
    if evidence:
        provider = "oci" if evidence.get("provider") == "OCI" else "aws"
        details["last_transfer_error"][provider] = evidence
    item.priority_details_json = json.dumps(details, sort_keys=True)


def _multipart_failure_site(error: Exception | None) -> str | None:
    """Report only the deepest coordinator line, never stack text or object keys."""
    frame = error.__traceback__ if error is not None else None
    site = None
    while frame is not None:
        if frame.tb_frame.f_globals is vars(raiju_multipart):
            site = f"raiju_multipart.py:{frame.tb_lineno}"
        frame = frame.tb_next
    return site


def permanent_transfer_error_message(error: Exception, summary: str) -> str:
    """Return an operator-safe, actionable explanation for a terminal copy error."""
    response = getattr(error, "response", None) or {}
    code = ((response.get("Error") or {}).get("Code") or "").strip()
    operation = str(getattr(error, "operation_name", "") or "").strip()
    if code in {"AccessDenied", "AccessDeniedException"} and operation == "GetObject":
        return (
            "AWS denied s3:GetObject for the migration role. Grant s3:GetObject "
            "(and s3:GetObjectVersion when versioned objects are migrated) on the source bucket path."
        )
    if code in {"AccessDenied", "AccessDeniedException"} and operation == "GetObjectTagging":
        return "AWS denied s3:GetObjectTagging for the migration role; grant it on the source bucket path or disable S3 tag preservation."
    return f"Permanent transfer error: {summary}"


def mark_transfer_item_failed(session, item: TransferQueueItem, obj: ObjectRecord | None, message: str,
                              *, evidence: dict | None = None) -> None:
    """Make a non-retryable object failure visible without creating retry churn."""
    item.state = TransferQueueState.FAILED
    item.retry_at = item.lease_expires_at = None
    item.lease_token = item.lease_owner = None
    item.decision_reason = message[:8000]
    _remember_transfer_error(item, item.decision_reason, evidence=evidence)
    if obj:
        obj.state = ObjectState.FAILED
        obj.integrity_error = message[:8000]


def schedule_oci_auth_copy_retry(session, item, obj, error) -> bool:
    """Handle OCI 401 only: SDK refresh already failed; bound durable recovery.

    Existing FAILED entries are never swept back into the queue automatically.
    """
    if not isinstance(error, oci.exceptions.ServiceError) or error.status != 401:
        return False
    now, previous = utcnow(), copy_retry.policy(item)
    failures = max(0, int(previous.get("oci_401_failures", 0))) + 1
    previous.update(protocol=1, oci_401_failures=failures, last_failure_at=now.isoformat())
    copy_retry.save_policy(item, previous)
    reason = copy_retry.availability_block(item, obj, now) if obj else "Object unavailable"
    evidence = oci_transfer_error_evidence(error)
    if failures > len(copy_retry.OCI_AUTH_DELAYS) or reason:
        mark_transfer_item_failed(session, item, obj,
            "OCI 401 retry budget exhausted; operator correction/unlock required" if not reason else reason,
            evidence=evidence)
        event(session, "COPY_RETRY_BLOCKED", f"Queue item {item.id}: OCI authentication recovery blocked; no new restore",
              source_id=item.source_id, wave_id=item.wave_id)
        return True
    delay = copy_retry.OCI_AUTH_DELAYS[failures - 1]
    item.state = TransferQueueState.RETRY_WAIT
    item.retry_at = now + timedelta(seconds=delay)
    item.lease_token = item.lease_owner = item.lease_expires_at = None
    item.decision_reason = f"OCI 401: automatic copy retry {failures}/3 in {delay}s; no new restore"
    obj.state = ObjectState.RESTORED
    _remember_transfer_error(item, safe_worker_error_summary(error), evidence=evidence)
    event(session, "COPY_RETRY_SCHEDULED", f"Queue item {item.id}: retry {failures}/3 scheduled in {delay}s after OCI 401",
          source_id=item.source_id, wave_id=item.wave_id)
    return True


def quarantine_legacy_permanent_transfer_failures(session) -> int:
    """Stop retry storms left by releases that retried known IAM denials.

    This is intentionally narrow: only persisted AccessDenied/GetObject
    evidence is converted. Network errors and unknown failures keep their
    existing retry semantics.
    """
    items = list(session.scalars(select(TransferQueueItem).where(
        TransferQueueItem.state == TransferQueueState.RETRY_WAIT,
    )))
    affected: list[TransferQueueItem] = []
    for item in items:
        try:
            details = json.loads(item.priority_details_json or "{}")
        except (TypeError, ValueError):
            continue
        message = str((details.get("last_transfer_error") or {}).get("message") or "") if isinstance(details, dict) else ""
        if "AccessDenied" not in message or "GetObject" not in message:
            continue
        obj = session.get(ObjectRecord, item.object_id)
        mark_transfer_item_failed(
            session, item, obj,
            "AWS denied s3:GetObject for the migration role. Grant s3:GetObject "
            "(and s3:GetObjectVersion when versioned objects are migrated) on the source bucket path.",
        )
        affected.append(item)
    for wave_id in {item.wave_id for item in affected}:
        wave = session.get(Wave, wave_id)
        if wave:
            event(
                session, "CONTINUOUS_TRANSFER_PERMISSION_REQUIRED",
                f"{sum(1 for item in affected if item.wave_id == wave_id)} object(s) were stopped because AWS denied s3:GetObject. Update the migration role policy, then reprocess the wave.",
                source_id=wave.source_id, wave_id=wave.id,
            )
    return len(affected)


def reconcile_continuous_lane_history(session, source: Source) -> tuple[int, int]:
    """Close attempt history orphaned when durable truth outlives a worker."""
    now = utcnow()
    rows = list(session.execute(
        select(TransferLaneSegment, TransferQueueItem)
        .join(TransferQueueItem, TransferQueueItem.id == TransferLaneSegment.queue_item_id)
        .where(
            TransferLaneSegment.source_id == source.id,
            TransferLaneSegment.completed_at.is_(None),
            TransferQueueItem.state != TransferQueueState.LEASED,
        )
        .order_by(TransferLaneSegment.id)
        .with_for_update(skip_locked=True)
        .limit(TRANSFER_LANE_CLAIM_CANDIDATE_PAGE_SIZE)
    ))
    for segment, item in rows:
        obj = session.get(ObjectRecord, item.object_id)
        successful = item.state == TransferQueueState.TRANSFERRED or (
            obj is not None and obj.state in [ObjectState.TRANSFERRED, ObjectState.VERIFIED]
        )
        later_delivery_segment = session.scalar(select(TransferLaneSegment.id).where(
            TransferLaneSegment.queue_item_id == item.id,
            TransferLaneSegment.id != segment.id,
            TransferLaneSegment.completed_at.is_not(None),
            TransferLaneSegment.bytes_transferred > 0,
        ).order_by(TransferLaneSegment.id.desc()).limit(1))
        end = (
            (obj.transferred_at if obj is not None else None)
            or item.transferred_at
            or item.updated_at
            or now
        )
        if end.tzinfo is None and segment.started_at.tzinfo is not None:
            end = end.replace(tzinfo=timezone.utc)
        if segment.started_at.tzinfo is None and end.tzinfo is not None:
            end = end.replace(tzinfo=None)
        segment.completed_at = max(segment.started_at, end)
        segment.bytes_transferred = (
            int(obj.size_bytes or 0)
            if successful and obj and later_delivery_segment is None else 0
        )
        segment.exit_reason = (
            "reconciled after Raiju interruption; superseded by later durable delivery evidence"
            if later_delivery_segment is not None else (
                "reconciled after Raiju interruption; OCI delivery was already durable"
                if successful else
                f"reconciled after Raiju interruption; queue item is {item.state}"
            )
        )
    if rows:
        session.flush()

    orphaned_batches = list(session.scalars(
        select(TransferDispatchBatch).where(
            TransferDispatchBatch.source_id == source.id,
            TransferDispatchBatch.state == "CLAIMED",
            ~select(TransferQueueItem.id).where(
                TransferQueueItem.dispatch_batch_id == TransferDispatchBatch.id,
                TransferQueueItem.state == TransferQueueState.LEASED,
            ).exists(),
        )
        .order_by(TransferDispatchBatch.id)
        .with_for_update(skip_locked=True)
        .limit(TRANSFER_LANE_CLAIM_CANDIDATE_PAGE_SIZE)
    ))
    for batch in orphaned_batches:
        batch.state = "COMPLETED"
        batch.completed_at = now
    if rows or orphaned_batches:
        _lane_event_summary(
            session, source, "CONTINUOUS_LANE_HISTORY_RECONCILED",
            f"Raikou closed interrupted lane history: {len(rows)} segment(s), "
            f"{len(orphaned_batches)} dispatch batch(es).",
        )
    return len(rows), len(orphaned_batches)


def reconcile_completed_continuous_item_leases(session, source: Source, *, check_history=True) -> int:
    """Finalize durable claims whose object copy survived a worker restart.

    Object delivery is committed by the transfer routine before the dispatcher
    records the queue transition.  If the worker/VM stops in that narrow
    interval, keeping the item as ``LEASED`` makes the dashboard report a
    fictitious Raiju and can strand the next dispatch cycle.  The destination
    evidence is decisive: a transferred or verified object completes its
    queue item after the settlement grace, regardless of the former lease expiry.
    """
    now = utcnow()
    settlement_cutoff = now - timedelta(seconds=CONTINUOUS_SETTLEMENT_GRACE_SECONDS)
    completed_items = list(session.execute(
        select(TransferQueueItem, ObjectRecord.transferred_at)
        .join(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
        .where(
            TransferQueueItem.source_id == source.id,
            TransferQueueItem.state == TransferQueueState.LEASED,
            ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]),
            ObjectRecord.transferred_at <= settlement_cutoff,
        ).order_by(TransferQueueItem.id)
        .execution_options(populate_existing=True)
        .with_for_update(skip_locked=True)
        .limit(TRANSFER_LANE_CLAIM_CANDIDATE_PAGE_SIZE)
    ))
    for item, delivered_at in completed_items:
        item.state = TransferQueueState.TRANSFERRED
        item.lease_token = item.lease_owner = None
        item.lease_expires_at = None
        item.transferred_at = delivered_at
        item.decision_reason = "reconciled after settlement grace; OCI delivery was already durable"
    session.flush()
    if not completed_items and not check_history:
        return 0
    repaired_segments, repaired_batches = reconcile_continuous_lane_history(session, source)
    if completed_items:
        _lane_event_summary(
            session, source, "CONTINUOUS_TRANSFER_LEASES_RECONCILED",
            f"Raikou reconciled completed Raiju leases after the settlement grace; latest batch: {len(completed_items)} item(s).",
        )
    # Preserve the public meaning of this return value (completed leases),
    # while still making a history-only repair visible to the caller so it
    # commits the transaction.
    return len(completed_items) or (repaired_segments + repaired_batches)


def recover_expired_continuous_item_leases(session, source: Source, *, check_history=True) -> int:
    """Return abandoned object claims after a Raiju/VM interruption.

    Task recovery alone is insufficient once claim ownership moved below the
    wave level.  The item lease is the exact idempotency fence: an expired
    lease becomes READY and retains any multipart checkpoint on the object.
    """
    completed = reconcile_completed_continuous_item_leases(session, source, check_history=check_history)
    now = utcnow()
    # Recovery is invoked on every claim. Bound it just like admission and
    # priority refresh; repeated dispatch cycles deterministically drain an
    # outage with millions of expired leases without creating one huge ORM
    # materialization or long transaction.
    # A receipt may have just committed, even after the settlement sweep.
    # Leave delivered objects for that sweep, including rows beyond its
    # page limit. Lock the object with its lease before declaring a retry.
    from sqlalchemy.orm import load_only
    items = list(session.execute(
        select(TransferQueueItem, ObjectRecord)
        .join(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
        .options(load_only(ObjectRecord.state, ObjectRecord.multipart_upload_marker,
                           ObjectRecord.multipart_upload_id))
        .where(
            TransferQueueItem.source_id == source.id,
            TransferQueueItem.state == TransferQueueState.LEASED,
            TransferQueueItem.lease_expires_at.is_not(None),
            TransferQueueItem.lease_expires_at < now,
            ObjectRecord.state.not_in([ObjectState.TRANSFERRED, ObjectState.VERIFIED]),
        ).order_by(TransferQueueItem.lease_expires_at, TransferQueueItem.id)
        .execution_options(populate_existing=True)
        .with_for_update(skip_locked=True)
        .limit(TRANSFER_LANE_CLAIM_CANDIDATE_PAGE_SIZE)
    ))
    for item, obj in items:
        item.state = TransferQueueState.MULTIPART_RESUME
        item.lease_token = item.lease_owner = None
        item.lease_expires_at = None
        item.decision_reason = "Raiju lease expired; resumable object returned to the continuous lane"
        from app.transfer_retry_report import remember_resume
        remember_resume(item, "LEASE_EXPIRED")
        if obj.multipart_upload_marker and not obj.multipart_upload_id:
            from app import express_decisions
            item.decision_reason = "EXPRESS_CREATE_UNCONFIRMED"
            remember_resume(item, item.decision_reason)
            express_decisions.record(session, item.wave_id, item.id, item.decision_reason, now)
        if obj.state == ObjectState.TRANSFERRING:
            obj.state = ObjectState.RESTORED
    if items:
        session.flush()
        repaired_segments, repaired_batches = reconcile_continuous_lane_history(session, source)
    else:
        repaired_segments = repaired_batches = 0
    if items:
        _lane_event_summary(session, source, "CONTINUOUS_TRANSFER_LEASES_RECOVERED",
                            f"Raikou recovered expired object leases; latest batch: {len(items)} item(s).")
    # A reservation is valid only while both the running normal object and its
    # critical successor are leased by this dispatcher. Clear abandoned links
    # so a later critical object can request a fresh safe handoff.
    stale_reservations = list(session.scalars(
        select(TransferQueueItem).where(
            TransferQueueItem.source_id == source.id,
            TransferQueueItem.preemption_successor_item_id.is_not(None),
        ).limit(TRANSFER_LANE_CLAIM_CANDIDATE_PAGE_SIZE)
    ))
    for target in stale_reservations:
        successor = session.get(TransferQueueItem, target.preemption_successor_item_id)
        if target.state != TransferQueueState.LEASED or successor is None or successor.state != TransferQueueState.LEASED or (
            successor.lease_expires_at is not None and successor.lease_expires_at < now
        ):
            target.preemption_successor_item_id = None
            target.preemption_requested_at = None
            target.decision_reason = "cooperative handoff reservation expired; normal dispatch resumed"
    return completed + len(items) + repaired_segments + repaired_batches


def recover_expired_continuous_lane_leases(session, settings) -> int:
    """Governance watchdog for an abandoned source lane.

    There may be no ready dispatcher precisely because the only remaining
    object is an expired lease. Sweep those sources independently of the
    task queue, return the item to its resumable state, and enqueue one
    source-scoped dispatcher. This is safe for REAL too: leases use wall
    clock time and this recovery uses wall-clock time.
    """
    now = utcnow()
    source_ids = list(session.scalars(select(TransferQueueItem.source_id)
        .join(Source, Source.id == TransferQueueItem.source_id)
        .where(
            TransferQueueItem.state == TransferQueueState.LEASED,
            TransferQueueItem.lease_expires_at.is_not(None),
            TransferQueueItem.lease_expires_at < now,
            Source.archived_at.is_(None),
        ).distinct()))
    recovered = 0
    for source_id in source_ids:
        source = session.get(Source, source_id)
        if not source:
            continue
        recovered += recover_expired_continuous_item_leases(session, source)
        anchor = session.scalar(select(Wave).where(
            Wave.source_id == source.id, Wave.status != "PAUSED",
        ).order_by(Wave.id).limit(1))
        if anchor:
            ensure_transfer_task(session, anchor, settings)
    return recovered


@lru_cache(maxsize=1)
def _persisted_source_region_query():
    """Reuse SQL structure only; every execution still reads the database."""
    from app.main import source_region_aligned_condition
    return select(Source.id).where(
        Source.id == bindparam('region_guard_source_id'), source_region_aligned_condition())


def persisted_source_region_ready(session, source_id: int) -> bool:
    """Check the current persisted route, not an ORM object's cached profile."""
    return session.scalar(_persisted_source_region_query(),
                          {'region_guard_source_id': source_id}) is not None


class DispatchPriorityWindow(WaveAvailabilityCache):
    """Task-local page cadence; never cache candidate rows or authorization."""
    page_at = None
    history_at = None

    def due(self, now):
        return self.page_at is None or not 0 <= now - self.page_at < 5.0


def claim_continuous_transfer_batch(session, source: Source, settings, task: Task,
                                    max_items: int | None = None,
                                    minimum_priority: int | None = None, *,
                                    express_item_id: int | None = None,
                                    availability_cache: WaveAvailabilityCache | None = None,
                                    risk_bounds_cache: TransferRiskBoundsCache | None = None) -> list[TransferQueueItem]:
    """Claim a small source-local batch without ever splitting an object.

    A critical batch is intentionally smaller.  This is the preemption
    mechanism: Raiju only commits the currently assigned objects to a thread
    pool; unstarted claimed entries are returned immediately, allowing a
    newly released critical object to take the next slot safely.

    The object and byte values in ``RuntimeSettings`` are *upper bounds*,
    never an admission threshold.  As soon as one restored object is durable
    in the lane it is a valid one-object batch; waiting to fill a 100-object
    or 1-GiB batch could let a temporary restored copy expire.
    """
    connection = session.connection()
    claim_stage('admission', connection)
    if maintenance.locked_control(connection, shared=True)["active"]:
        return []
    from app.main import source_region_alignment
    if not source_region_alignment(source)["ready"]:
        return []
    # A dispatcher can retain an ORM source across multiple batches. Re-read
    # the persisted route on each claim; a previously loaded profile may have
    # been disabled or replaced by another transaction since the last batch.
    if not persisted_source_region_ready(session, source.id):
        return []
    if continuous_transfer_drain_requested(session, source.id):
        return []
    if aws_auth_blocker.is_blocked(session, source):
        return []
    # Priority/expiry belongs to the source timeline; task retries and leases
    # are deliberately real-time so a virtual date can never make an item
    # permanently ineligible for retry.
    window = availability_cache if isinstance(availability_cache, DispatchPriorityWindow) else None
    # Only independent history repair can wait. Recover actual leases on every
    # claim and repair their history immediately, including on a warm page.
    history_now = time.monotonic()
    check_history = window is None or window.history_at is None or not 0 <= history_now - window.history_at < 5
    claim_stage('lease_recovery')
    recovered = recover_expired_continuous_item_leases(session, source, check_history=check_history)
    if window is not None and check_history:
        window.history_at = history_now
    priority_now = _continuous_source_now(source)
    claim_now = utcnow()
    observed_at = time.monotonic()
    # Preemption filters by persisted score, so refresh before applying that filter.
    reuse_page = window is not None and not recovered and minimum_priority is None and not window.due(observed_at)
    claim_stage('priority_refresh')
    if not reuse_page:
        refresh_transfer_queue_priorities(session, source.id, now=priority_now, availability_cache=availability_cache)
        if window is not None:
            window.page_at = observed_at
    claim_stage('restore_preference')
    ordinary_eligible = _continuous_item_query(source.id, claim_now, minimum_priority).where(
            or_(TransferQueueItem.restore_expires_at.is_(None),
                TransferQueueItem.restore_expires_at > priority_now))
    query, _restored = prefer_restored_transfer_query(session, ordinary_eligible, source.id)
    candidate_limit = TRANSFER_LANE_CLAIM_CANDIDATE_PAGE_SIZE
    if max_items is not None:
        candidate_limit = min(candidate_limit, max(1, int(max_items)))
    claim_stage('express')
    express = None if minimum_priority is not None else express_priority.candidate(
        session, {source.id}, claim_now, claim=True)
    if express_item_id is not None and (express is None or express.id != express_item_id):
        return []  # Never substitute an ordinary object on a protected offer.
    candidates = [express] if express is not None else []
    preferred_id = None
    completion_turn = False
    ordinary_turn = False
    protect_restore = False
    risk_key = None
    claim_stage('expiry_risk')
    if _restored and express is None:
        # The normal page is ordered by expiry. Check a cached source-wide
        # bound before using an exact real-object slack probe so a large,
        # urgent object cannot be hidden behind an earlier but safer expiry.
        eligible = query.order_by(None).where(TransferQueueItem.restore_expires_at.is_not(None))
        if session.scalar(eligible.with_only_columns(TransferQueueItem.id).limit(1)) is not None:
            observed = risk_bounds_cache.clock() if risk_bounds_cache else time.monotonic()
            risk_key = ('claim', source.id, minimum_priority)
            bounds = risk_bounds_cache.get(risk_key, observed) if risk_bounds_cache else None
            if bounds is None:
                bounds = tuple(session.execute(eligible.with_only_columns(
                    func.min(TransferQueueItem.restore_expires_at),
                    func.min(TransferQueueItem.predicted_transfer_seconds),
                    func.max(TransferQueueItem.predicted_transfer_seconds))).one())
                if risk_bounds_cache:
                    risk_bounds_cache.put(risk_key, bounds, observed)
            expiry, shortest, longest = bounds
            protect_restore = expiry is not None and (shortest is None or float(shortest) <= 0
                or transfer_priority(expiry, float(longest or 0), settings, priority_now)[1] in {'URGENT', 'CRITICAL'})
            if expiry is not None and shortest is not None and float(shortest) > 0 and transfer_priority(
                    expiry, float(longest or 0), settings, priority_now)[1] in {'URGENT', 'CRITICAL'}:
                exact_at = risk_bounds_cache.clock() if risk_bounds_cache else time.monotonic()
                exact = risk_bounds_cache.get_exact(risk_key, exact_at) if risk_bounds_cache else None
                if not exact:
                    predicted = TransferQueueItem.predicted_transfer_seconds
                    duration = case((predicted < 1, 1), else_=predicted)
                    retry = case((predicted * .2 < 60, 60), else_=predicted * .2)
                    slack = extract('epoch', TransferQueueItem.restore_expires_at) - duration - retry
                    rows = session.execute(eligible.with_only_columns(
                        TransferQueueItem.restore_expires_at, predicted, TransferQueueItem.id
                    ).order_by(slack, TransferQueueItem.id).limit(64)).all()
                    exact = tuple(tuple(row) for row in rows)
                    if risk_bounds_cache:
                        risk_bounds_cache.put_exact(risk_key, exact, exact_at)
                urgent_ids = []
                for actual_expiry, actual_prediction, actual_id in exact:
                    if actual_expiry is None or transfer_priority(
                            actual_expiry, float(actual_prediction), settings, priority_now)[1] not in {'URGENT', 'CRITICAL'}:
                        break
                    urgent_ids.append(actual_id)
                    if len(urgent_ids) >= candidate_limit:
                        break
                # Reapply all current eligibility, expiry and row-lock
                # checks: cached IDs are never an authorization.
                if urgent_ids:
                    locked = list(session.scalars(query.where(TransferQueueItem.id.in_(urgent_ids))
                        .execution_options(populate_existing=True).with_for_update(skip_locked=True)))
                    by_id = {item.id: item for item in locked}
                    for actual_id in urgent_ids:
                        if actual_id not in by_id and risk_bounds_cache:
                            risk_bounds_cache.discard_claim_id(risk_key, actual_id)
                    candidates = [by_id[item_id] for item_id in urgent_ids if item_id in by_id]
                verified_candidates = []
                for item in candidates:
                    try:
                        previous = json.loads(item.priority_details_json or '{}')
                    except (TypeError, ValueError):
                        previous = {}
                    if not isinstance(previous, dict):
                        previous = {}
                    checked_at = _continuous_source_now(source)
                    available_at = item.available_at
                    age = max(0.0, (_utc_timestamp(checked_at) - _utc_timestamp(available_at)).total_seconds()) if available_at else 0
                    old_availability = previous.get('wave_availability', 0)
                    if not isinstance(old_availability, (int, float)) or not math.isfinite(old_availability):
                        old_availability = 0
                    score, band, reason, details = transfer_priority(
                        item.restore_expires_at, float(item.predicted_transfer_seconds or 0), settings,
                        checked_at, size_bytes=int(item.size_bytes or 0), age_seconds=age,
                        wave_available_ratio=max(0, min(8, old_availability)) / 8,
                        source_business_priority=express_priority.scoring_priority(previous, source.business_priority))
                    if band not in {'URGENT', 'CRITICAL'}:
                        if risk_bounds_cache:
                            risk_bounds_cache.discard_claim_id(risk_key, item.id)
                        continue
                    if (score, band) != (item.priority_score, item.priority_band):
                        for key in ('last_transfer_error', 'copy_retry', 'effective_priority', 'priority_origin'):
                            if key in previous:
                                details[key] = previous[key]
                        item.priority_score, item.priority_band = score, band
                        item.decision_reason, item.priority_details_json = reason, json.dumps(details, sort_keys=True)
                    verified_candidates.append(item)
                candidates = verified_candidates
    if not candidates:
        ordinary_turn = minimum_priority is None and not protect_restore
        if ordinary_turn and risk_key is not None:
            permanent = ordinary_eligible.where(TransferQueueItem.restore_expires_at.is_(None))
            if transfer_resume_preference.ordinary_due(session) and session.scalar(
                    permanent.order_by(None).with_only_columns(TransferQueueItem.id).limit(1)) is not None:
                ordinary_eligible = query = permanent
                candidate_limit = 1
            else:
                ordinary_turn = False
                query = query.where(TransferQueueItem.restore_expires_at.is_not(None))
        if ordinary_turn:
            claim_stage('completion')
            finishing = wave_completion_preference.wave_ids(session, {source.id}, claim_now)
            finishing_active = wave_completion_preference.active_wave_ids(session, finishing, claim_now)
            tail, completion_turn = wave_completion_preference.restrict(
                session, ordinary_eligible, finishing, active=finishing_active)
            claim_stage('resume')
            candidates, preferred_id = transfer_resume_preference.ordinary_claim(
                session, tail if completion_turn else ordinary_eligible,
                tail if completion_turn else query, candidate_limit)
            if not candidates and completion_turn:
                completion_turn = False
                candidates, preferred_id = transfer_resume_preference.ordinary_claim(
                    session, ordinary_eligible, query, candidate_limit)
        else:
            candidates = list(session.scalars(query.execution_options(populate_existing=True)
                .with_for_update(skip_locked=True).limit(candidate_limit)))
        claim_stage('page_refresh')
        if reuse_page and candidates:
            from app.main import refresh_transfer_item_priorities
            refresh_transfer_item_priorities(session, candidates, runtime_settings(session), priority_now, window)
    if not candidates:
        return []
    claim_stage('eligibility')
    critical = candidates[0].priority_score >= int(settings.continuous_transfer_critical_priority)
    object_limit = int(
        settings.continuous_transfer_critical_batch_max_objects
        if critical else settings.continuous_transfer_batch_max_objects
    )
    if max_items is not None:
        object_limit = min(object_limit, max(1, int(max_items)))
    byte_limit = int(
        settings.continuous_transfer_critical_batch_max_bytes
        if critical else settings.continuous_transfer_batch_max_bytes
    )
    selected: list[TransferQueueItem] = []
    total_bytes = 0
    for item in candidates:
        # A restore can expire while the priority page is being refreshed or
        # while this transaction waits for its row lock. The cache never
        # authorizes a copy: recheck the candidate immediately before leasing.
        checked_at = _continuous_source_now(source)
        if item.restore_expires_at and _utc_timestamp(item.restore_expires_at) <= _utc_timestamp(checked_at):
            mark_restore_reapproval_required(session, item, 'Temporary restored copy expired before transfer',
                                             detected_at=checked_at)
            continue
        candidate_wave = session.get(Wave, item.wave_id)
        if not candidate_wave or candidate_wave.status in {'PAUSED', 'RESTORE_REAPPROVAL_REQUIRED'}:
            continue
        is_critical = item.priority_score >= int(settings.continuous_transfer_critical_priority)
        # Never mix an urgent microbatch with normal backlog.  A normal batch
        # may include elevated work, preserving deadline order.
        if critical != is_critical:
            break
        if selected and (len(selected) >= object_limit or total_bytes + item.size_bytes > byte_limit):
            break
        selected.append(item)
        total_bytes += int(item.size_bytes)
        if len(selected) >= object_limit:
            break
    if not selected:
        return []
    if preferred_id is not None and selected[0].id == preferred_id and not transfer_resume_preference.spend(session):
        # Another dispatcher claimed the preferential slot. Re-select on a
        # fresh scheduler turn rather than doubling the allowance.
        return []
    if ordinary_turn and any(item.state == TransferQueueState.READY for item in selected) and (
            preferred_id is not None or transfer_resume_preference.fresh_due(session)):
        transfer_resume_preference.repay(session)
    if risk_bounds_cache and risk_key is not None:
        selected_ids = {item.id for item in selected}
        for item in selected:
            risk_bounds_cache.discard_claim_id(risk_key, item.id)
        cached_source = risk_bounds_cache.get_exact(source.id, risk_bounds_cache.clock())
        if cached_source is not None and cached_source[2] in selected_ids:
            risk_bounds_cache.exact_entries.pop(source.id, None)
    lease_token = str(uuid4())
    lease_expires = utcnow() + timedelta(seconds=int(settings.task_lease_seconds))
    claim_stage('lease_write')
    lead_priority_reason = (transfer_resume_preference.REASON if selected[0].id == preferred_id
                            else selected[0].decision_reason or "priority refresh")
    if completion_turn:
        lead_priority_reason = wave_completion_preference.REASON + "; " + lead_priority_reason
    elif risk_key is not None and not protect_restore and minimum_priority is None and selected[0].restore_expires_at:
        lead_priority_reason = transfer_resume_preference.DEADLINE_REASON + "; " + lead_priority_reason
    dispatch_batch = TransferDispatchBatch(
        source_id=source.id,
        wave_id=selected[0].wave_id,
        task_id=task.id,
        priority_band="CRITICAL" if critical else selected[0].priority_band,
        priority_score=int(selected[0].priority_score or 0),
        object_limit=object_limit,
        byte_limit=byte_limit,
        object_count=len(selected),
        bytes_planned=total_bytes,
        reason=lead_priority_reason,
    )
    session.add(dispatch_batch)
    session.flush()
    # Load the bounded cohort in one query. Each object retains its own state
    # transition and durable queue lease; this only avoids one SELECT per id.
    objects_by_id = {obj.id: obj for obj in session.scalars(select(ObjectRecord).where(
        ObjectRecord.id.in_([item.object_id for item in selected])))}
    for item in selected:
        item.state = TransferQueueState.LEASED
        item.lease_token = lease_token
        item.lease_owner = WORKER_ID
        item.lease_expires_at = lease_expires
        item.attempts = int(item.attempts or 0) + 1
        item.dispatch_batch_id = dispatch_batch.id
        item.decision_reason = (
            (wave_completion_preference.REASON + "; " if completion_turn else "")
            + (transfer_resume_preference.REASON + "; " if item.id == preferred_id else "")
            + f"claimed by Raiju as {'critical' if critical else 'normal'} batch "
            f"({len(selected)} object(s), {total_bytes} bytes)"
        )
        obj = objects_by_id.get(item.object_id)
        if obj and obj.state == ObjectState.RESTORED:
            obj.state = ObjectState.TRANSFERRING
    lead = selected[0]
    if lead is express:
        from app import express_decisions
        express_decisions.record(session, lead.wave_id, lead.id, 'RESERVED', utcnow())
    _lane_event_summary(
        session, source, "CONTINUOUS_TRANSFER_DISPATCH_DECISION",
        (
            f"Raikou selected {len(selected)} {'critical' if critical else 'normal'} lane item(s) "
            f"({total_bytes} bytes); lead score={lead.priority_score}, band={lead.priority_band}; "
            f"reason={lead_priority_reason}"
        ),
        wave_id=lead.wave_id,
    )
    task.lease_expires_at = lease_expires
    session.flush()
    return selected


def global_lane_has_competing_ready_item(session, source_id: int, now: datetime | None = None, *,
                                         restored_only: bool = False,
                                         urgent_only: bool = False,
                                         risk_bounds_cache: TransferRiskBoundsCache | None = None) -> bool:
    """Preserve ordinary fairness; hand restored work to a real restored winner.

    Ordinary backlog alone must not empty a restored source's worker slots
    only to select that same source again. Reuse the authoritative urgency
    and durable fairness policy, but never record a decision during a probe.
    """
    reference = now or utcnow()
    # Queue eligibility alone is not executable competition. A source may
    # have a failed dispatcher (invalid credentials), or a READY task waiting
    # for its retry boundary. Draining a healthy cohort for either repeatedly
    # empties the physical lane only to select the healthy source again.
    # Use the same durable task boundary as claim_task; a newly restored
    # source competes as soon as Raikou queues its runnable dispatcher.
    from app.main import source_region_aligned_condition
    runnable_sources = set(session.scalars(select(Wave.source_id).join(
        Task, Task.wave_id == Wave.id
    ).join(Source, Source.id == Wave.source_id).where(
        Task.kind == "TRANSFER_CONTINUOUS", Task.state == TaskState.READY,
        # A shared task may be anchored to an expired sibling. Queue rows
        # still require their own eligible wave and a valid deadline.
        Task.available_at <= reference, Wave.status != "PAUSED",
        Wave.source_id != source_id, source_region_aligned_condition(),
    ).distinct())) - aws_auth_blocker.blocked_source_ids(session)
    if not runnable_sources:
        return False
    # Compare actual restore slack before Express, retries or finishing tails.
    winner = select_global_transfer_lane_candidate(
        session, runnable_sources | {source_id}, reference, record_decision=False,
        restored_only=True, urgent_only=True, risk_bounds_cache=risk_bounds_cache)
    if winner is not None:
        return winner.source_id != source_id
    if express_priority.dispatch_capable():
        express = express_priority.candidate(session, runnable_sources | {source_id}, reference)
        if express is not None:
            return express.source_id != source_id
    if urgent_only:
        return False
    eligible = select(TransferQueueItem.id).join(Wave).join(Source).outerjoin(
        MigrationProject, Source.migration_project_id == MigrationProject.id
    ).where(
        express_priority.ordinary(TransferQueueItem.wave_id),
        TransferQueueItem.state.in_([
            TransferQueueState.READY, TransferQueueState.RETRY_WAIT,
            TransferQueueState.MULTIPART_RESUME,
        ]),
        or_(TransferQueueItem.retry_at.is_(None), TransferQueueItem.retry_at <= reference),
        Wave.status.not_in(["PAUSED", "RESTORE_REAPPROVAL_REQUIRED"]), Source.archived_at.is_(None),
        Source.continuous_transfer_drain_requested.is_(False),
        or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED"),
        or_(MigrationProject.id.is_(None), MigrationProject.continuous_transfer_drain_requested.is_(False)),
    )
    eligible = transfer_resume_preference.without_uncertain_reservation(eligible)
    competing = session.scalar(eligible.where(TransferQueueItem.source_id.in_(runnable_sources)).limit(1))
    if competing is None:
        return False
    # Retain an executable finishing tail only against ordinary work.
    # The selector still checks actual expiry risk and P0 admission first.
    if wave_completion_preference.wave_ids(session, {source_id}, reference):
        finishing = select_global_transfer_lane_candidate(session, runnable_sources | {source_id},
            reference, record_decision=False, completion_only=True, risk_bounds_cache=risk_bounds_cache)
        if finishing is not None and finishing.source_id == source_id:
            return False
    _, restored = prefer_restored_transfer_query(session,
        eligible.where(TransferQueueItem.source_id == source_id), source_id)
    # Enumerate only the small source catalog. The existing selector probes
    # each source's leading eligible queue item, not the whole inventory.
    # When the current source has no restored work, the probe above already
    # established that it cannot win a restored-only selection. Avoid probing
    # its ordinary backlog again merely to check urgent competitors.
    source_ids = runnable_sources | ({source_id} if restored else set())
    if not restored_only:
        source_ids.add(source_id)
        if not restored:
            preferred = select_global_transfer_lane_candidate(session, source_ids, reference,
                record_decision=False, resume_only=True, risk_bounds_cache=risk_bounds_cache)
            return preferred is None or preferred.source_id != source_id
        if restored:
            restored_winner = select_global_transfer_lane_candidate(session, source_ids, reference,
                record_decision=False, restored_only=True, risk_bounds_cache=risk_bounds_cache)
            if restored_winner is not None and restored_winner.source_id == source_id and restored_winner.restore_expires_at:
                predicted = float(restored_winner.predicted_transfer_seconds or 0)
                settings = session.get(RuntimeSettings, 1)
                if settings is None or predicted <= 0 or transfer_priority(
                        restored_winner.restore_expires_at, predicted, settings, reference)[1] in {'URGENT', 'CRITICAL'}:
                    return False
    winner = select_global_transfer_lane_candidate(session, source_ids, reference,
        record_decision=False, restored_only=restored_only, risk_bounds_cache=risk_bounds_cache)
    return winner is not None and winner.source_id != source_id


def global_lane_should_yield_after_fill(session, source_id: int,
                                        dispatched_items: int,
                                        worker_target: int,
                                        active_workers: int | None = None, *,
                                        elapsed_seconds: float | None = None,
                                        small_run: int = 0,
                                        risk_bounds_cache: TransferRiskBoundsCache | None = None) -> bool:
    """Fill the initial cohort, then let its admitted objects finish.

    A source-scoped task is the durable credential boundary, but one physical
    lane is shared globally. A competing winner receives the next cohort;
    it must not prevent the current task from filling the Raijus already
    admitted by the autoscaler. In particular, a first 10-GiB object may be
    the whole byte-bounded initial batch even though thousands of READY items
    are behind it. Yielding at that point left four of five authorized Raijus
    idle until the long object completed.
    """
    target = max(1, int(worker_target))
    # A competing restore can end the cohort promptly; ordinary competitors
    # receive a bounded quantum so they are not starved by continuous refill.
    # active_workers remains accepted for compatibility; dispatched_items is
    # the admission counter, not the number of unfinished objects.
    if int(dispatched_items) < target:
        return False
    # Only extend a turn after a full cohort of consecutive small admissions.
    # Changing profiles or worker targets never restarts the clock.
    small = small_run >= target
    ordinary_limit = SMALL_SOURCE_QUANTUM_OBJECTS if small else ORDINARY_SOURCE_QUANTUM_OBJECTS
    if (elapsed_seconds is not None and int(dispatched_items) < max(ordinary_limit, target)
            and elapsed_seconds < ORDINARY_SOURCE_QUANTUM_SECONDS):
        objects, seconds = SMALL_SAFE_RESTORE_TURN if small else SAFE_RESTORE_TURN
        return global_lane_has_competing_ready_item(session, source_id, restored_only=True,
            urgent_only=dispatched_items < objects and elapsed_seconds < seconds,
            risk_bounds_cache=risk_bounds_cache)
    return global_lane_has_competing_ready_item(session, source_id,
        **({'risk_bounds_cache': risk_bounds_cache} if risk_bounds_cache is not None else {}))


def shared_refill_due(guest_task, guest_items, retry_after, now):
    """An idle local guest is RUNNING, so READY-only rotation cannot see it."""
    return guest_task is not None and not guest_items and now >= retry_after


def shared_guest_limit(target, active_guest, free, *, owner_ready, protected):
    """Split spare capacity only; never displace an admitted copy."""
    if protected or not owner_ready:
        return free
    return min(free, max(0, (target + 1) // 2 - active_guest))


def running_guest_needs_spare_slots(session, owner_id, guest_id, now, *,
                                    guest_has_active_copy, risk_bounds_cache=None):
    """Keep priority for protected work without repeating ordinary rotation.

    A running guest with a copy already started has received its turn. Its
    ordinary backlog alone cannot veto surplus slots after its bounded refill.
    An eligible Express or urgent restore still wins at the usual boundary.
    """
    pair = {owner_id, guest_id}
    urgent = select_global_transfer_lane_candidate(session, pair, now, record_decision=False,
        restored_only=True, urgent_only=True, risk_bounds_cache=risk_bounds_cache)
    if urgent is not None:
        return urgent.source_id == guest_id
    express = express_priority.candidate(session, pair, now)
    if express is not None:
        return express.source_id == guest_id
    finishing = (select_global_transfer_lane_candidate(session, pair, now,
        record_decision=False, completion_only=True, risk_bounds_cache=risk_bounds_cache)
        if wave_completion_preference.wave_ids(session, pair, now) else None)
    if finishing is not None:
        return finishing.source_id == guest_id
    if guest_has_active_copy:
        return False
    winner = select_global_transfer_lane_candidate(session, pair, now,
        record_decision=False, restored_only=guest_has_active_copy,
        urgent_only=guest_has_active_copy, risk_bounds_cache=risk_bounds_cache)
    return winner is not None and winner.source_id == guest_id


def _return_unstarted_queue_items(session, items: list[TransferQueueItem], reason: str) -> None:
    for item in items:
        item.state = TransferQueueState.READY
        item.lease_token = item.lease_owner = None
        item.lease_expires_at = None
        item.decision_reason = reason
        obj = session.get(ObjectRecord, item.object_id)
        if obj and obj.state == ObjectState.TRANSFERRING:
            obj.state = ObjectState.RESTORED


def release_transfer_at_checkpoint(item, obj) -> None:
    """A cooperative hold is not a transfer failure or a consumed retry."""
    item.state = TransferQueueState.MULTIPART_RESUME if obj and obj.multipart_upload_id else TransferQueueState.READY
    item.lease_token = item.lease_owner = item.lease_expires_at = None
    item.retry_at = None
    item.attempts = max(0, int(item.attempts or 0) - 1)
    item.decision_reason = "Cooperative maintenance/shutdown checkpoint; delivery evidence preserved"
    if item.state == TransferQueueState.MULTIPART_RESUME:
        from app.transfer_retry_report import remember_resume
        remember_resume(item, "COOPERATIVE_CHECKPOINT")
    if obj and obj.state == ObjectState.TRANSFERRING:
        obj.state = ObjectState.RESTORED
        obj.transfer_progress_at, obj.transfer_rate_mbps = utcnow(), 0


def choose_cooperative_preemption_target(session, source_id: int,
                                         running_item_ids: list[int],
                                         critical_item: TransferQueueItem,
                                         critical_priority: int,
                                         now: datetime | None = None) -> TransferQueueItem | None:
    """Choose one normal Raiju for a safe handoff at the next free slot.

    A Raiju is never interrupted in the middle of an object.  The selected
    normal item is therefore an auditable *handoff target*: it finishes its
    current object, after which the critical item wins the released slot by
    normal priority ordering.  The cooldown is written on that running normal
    item and is checked before another handoff event can be emitted.  It does
    not hide or delay the urgent item itself.
    """
    if not running_item_ids or int(critical_item.priority_score or 0) < critical_priority:
        return None
    reference = now or utcnow()
    rows = list(session.scalars(
        select(TransferQueueItem)
        .where(
            TransferQueueItem.source_id == source_id,
            TransferQueueItem.id.in_(running_item_ids),
            TransferQueueItem.state == TransferQueueState.LEASED,
            TransferQueueItem.priority_score < critical_priority,
        )
        .with_for_update(skip_locked=True)
    ))
    if not rows:
        return None
    # A source-wide handoff cooldown is represented by the running normal
    # claims.  Do not generate competing preemption decisions while any prior
    # target is still inside its fence.
    def cooldown_is_active(item: TransferQueueItem) -> bool:
        value = item.preemption_cooldown_until
        if value is None:
            return False
        if value.tzinfo is None and reference.tzinfo is not None:
            value = value.replace(tzinfo=reference.tzinfo)
        return value > reference

    if any(cooldown_is_active(item) for item in rows):
        return None

    # Keep the historical row visible to the cooldown check above, then
    # exclude it from a new reservation. This prevents a second critical item
    # from attaching to the same normal object after the short fence expires.
    rows = [item for item in rows if item.preemption_successor_item_id is None]
    if not rows:
        return None

    def remaining_seconds(item: TransferQueueItem) -> float:
        obj = session.get(ObjectRecord, item.object_id)
        remaining = max(0, int(item.size_bytes or 0) - int(getattr(obj, "transfer_progress_bytes", 0) or 0))
        rate_mbps = max(.1, float(getattr(obj, "transfer_rate_mbps", 0) or 0))
        return remaining * 8 / (rate_mbps * 1_000_000)

    target = min(rows, key=lambda item: (remaining_seconds(item), item.id))
    target.preemption_count = int(target.preemption_count or 0) + 1
    target.preemption_cooldown_until = reference + timedelta(seconds=COOPERATIVE_PREEMPTION_COOLDOWN_SECONDS)
    target.preemption_successor_item_id = critical_item.id
    target.preemption_requested_at = reference
    target.decision_reason = (
        "cooperative handoff target; finishes current object before critical "
        f"item {critical_item.id} is admitted"
    )
    return target


def reconcile_completed_continuous_task_anchors(session, source: Source) -> int:
    """Keep the source-wide Raiju dispatcher attached to pending lane work.

    ``TRANSFER_CONTINUOUS`` is intentionally source-scoped, although its
    durable task keeps a wave ID for operator history.  When that historical
    anchor completes while another wave still has ready/leased/retry work, the
    task must move to the pending wave.  Cancelling it would stop unrelated
    copies on the same source and is therefore unsafe.
    """
    pending_states = (
        TransferQueueState.READY, TransferQueueState.LEASED,
        TransferQueueState.RETRY_WAIT, TransferQueueState.MULTIPART_RESUME,
    )
    destination = session.scalar(
        select(Wave)
        .join(TransferQueueItem, TransferQueueItem.wave_id == Wave.id)
        .where(
            Wave.source_id == source.id,
            Wave.status != "PAUSED",
            TransferQueueItem.state.in_(pending_states),
        )
        .order_by(Wave.planned_transfer_start_at, Wave.id)
        .limit(1)
    )
    completed_tasks = list(session.scalars(
        select(Task)
        .join(Wave)
        .where(
            Wave.source_id == source.id,
            Wave.status.in_(["COMPLETED", "VERIFIED", "VERIFICATION_QUEUED"]),
            Task.kind == "TRANSFER_CONTINUOUS",
            Task.state.in_([TaskState.READY, TaskState.RUNNING]),
        )
        .with_for_update(skip_locked=True)
    ))
    reconciled = 0
    for task in completed_tasks:
        old_wave_id = task.wave_id
        if destination is not None:
            task.wave_id = destination.id
            task.error = None
            event(
                session,
                "CONTINUOUS_TRANSFER_DISPATCHER_REANCHORED",
                f"Raiju dispatcher task {task.id} reanchored from completed wave "
                f"{old_wave_id} to pending wave '{destination.name}' without interrupting the source lane.",
                source_id=source.id,
                wave_id=destination.id,
            )
            reconciled += 1
        elif task.state == TaskState.READY:
            # A READY task has no active I/O. A RUNNING task is left for its
            # owner to settle at a durable boundary, avoiding a false success
            # while it is still committing its final object.
            task.state, task.lease_expires_at, task.worker_id = TaskState.SUCCEEDED, None, None
            task.error = "Reconciled: source continuous lane already drained"
            event(
                session,
                "CONTINUOUS_TRANSFER_DISPATCHER_RETIRED",
                f"Idle Raiju dispatcher task {task.id} retired after completed wave {old_wave_id}; source lane is empty.",
                source_id=source.id,
                wave_id=old_wave_id,
            )
            reconciled += 1
    return reconciled


def refresh_pipeline_lifecycles(session, source: Source) -> None:
    """Operational lifecycle only; never implicitly release an attention gate."""
    for run in session.scalars(select(DynamicPipelineRun).where(DynamicPipelineRun.source_id==source.id,
            DynamicPipelineRun.status.not_in(('COMPLETED','HISTORICAL')),
            # Scheduled runs already refresh inside the admitted horizon.
            # Attention runs are deliberately excluded from that loop and
            # need the guarded terminal reconciliation below.
            or_(DynamicPipelineRun.scheduled_restores.is_(False),DynamicPipelineRun.status=='NEEDS_ATTENTION'))):
        if run.status=='NEEDS_ATTENTION':
            if not run.generation_completed_at or session.scalar(select(Wave.id).where(
                Wave.pipeline_run_id==run.id,Wave.status.not_in(('COMPLETED','VERIFIED','TRANSFERRED'))).limit(1)):
                continue
            if not session.scalar(select(Wave.id).where(Wave.pipeline_run_id==run.id,
                    Wave.status.in_(('COMPLETED','VERIFIED','TRANSFERRED'))).limit(1)):
                continue
        refresh_dynamic_pipeline_run(session,run)


def reconcile_continuous_source_waves(session, source: Source) -> None:
    """Derive wave status from object truth and durable lane entries."""
    from app.restore_diagnostics import pending_evidence_failure
    superseded_wave_ids = set(session.scalars(
        select(WaveRecoverySnapshot.wave_id).join(Wave).where(Wave.source_id == source.id)
    ))
    waves = select(Wave, express_priority.requires_window(Wave.id).label('express')).where(
        Wave.source_id == source.id)
    for wave, express in session.execute(waves):
        if wave.status in ("RESTORE_SCHEDULED", "READY_FOR_RESTORE", "RESTORE_REQUESTED",
                           "RESTORE_REAPPROVAL_REQUIRED") and wave.id not in superseded_wave_ids:
            continue
        if express or wave.status in ("RESTORING", "RESTORE_DRAINING", "TRANSFER_DRAINING",
                                      "RESTORED", "TRANSFERRING"):
            # A long-lived Raiju may have loaded the wave before the operator
            # paused it. Serialize derived status writes with that decision;
            # skip a busy wave until the next pass rather than wait on it.
            current = session.scalar(select(Wave.status).where(Wave.id == wave.id)
                                     .with_for_update(skip_locked=True, key_share=True))
            if current != wave.status:
                session.expire(wave, ['status'])
                continue
        # Recovery detaches every object from historical waves. An empty wave
        # is not a completed transfer: its immutable snapshot proves supersession.
        if wave.id in superseded_wave_ids:
            wave.status = "SUPERSEDED"
            continue
        if wave.status == "PAUSED":
            continue
        reapproval = session.scalar(select(TransferQueueItem.id).where(
            TransferQueueItem.wave_id == wave.id,
            TransferQueueItem.state == TransferQueueState.REAPPROVAL_REQUIRED,
        ).limit(1)) is not None
        pending_restore = session.scalar(select(ObjectRecord.id).where(
            ObjectRecord.wave_id == wave.id,
            ObjectRecord.state.in_([
                ObjectState.RESTORE_REQUESTED, ObjectState.RESTORE_REQUEST_ACCEPTED,
                ObjectState.RESTORING,
            ]),
        ).limit(1)) is not None
        outstanding = session.scalar(select(TransferQueueItem.id).where(
            TransferQueueItem.wave_id == wave.id,
            TransferQueueItem.state.in_([
                TransferQueueState.READY, TransferQueueState.LEASED,
                TransferQueueState.RETRY_WAIT, TransferQueueState.MULTIPART_RESUME,
            ]),
        ).limit(1)) is not None
        remaining = session.scalar(select(ObjectRecord.id).where(
            ObjectRecord.wave_id == wave.id,
            ObjectRecord.state.notin_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]),
        ).limit(1)) is not None
        failed_objects = session.scalar(select(ObjectRecord.id).where(
            ObjectRecord.wave_id == wave.id,
            ObjectRecord.state == ObjectState.FAILED,
        ).limit(1)) is not None
        verification_pending = session.scalar(select(Task.id).where(
            Task.wave_id == wave.id,
            Task.kind == "VERIFY_WAVE",
            Task.state.in_([TaskState.READY, TaskState.RUNNING]),
        ).order_by(Task.id.desc()).limit(1))
        if reapproval:
            wave.status = "RESTORE_REAPPROVAL_REQUIRED"
        elif verification_pending:
            # Transfer completion and deep-audit lifecycle are independent.
            # Once an audit is queued, ordinary lane reconciliation must not
            # present the wave as merely completed while its VERIFY_WAVE task
            # is waiting or already owned by Raikou.
            wave.status = "VERIFICATION_QUEUED"
        elif not remaining:
            unverified = session.scalar(select(ObjectRecord.id).where(
                ObjectRecord.wave_id == wave.id,
                ObjectRecord.state != ObjectState.VERIFIED,
            ).limit(1)) is not None
            terminal_status = "VERIFIED" if not unverified else "COMPLETED"
            recovered_failures = int(session.scalar(select(func.count(Task.id)).where(
                Task.wave_id == wave.id, Task.state == TaskState.FAILED,
            )) or 0)
            if wave.status != terminal_status:
                wave.status = terminal_status
                if terminal_status == "COMPLETED":
                    event(session, "CONTINUOUS_WAVE_COMPLETED", "All wave objects reached OCI through the continuous lane.", source_id=source.id, wave_id=wave.id)
            if recovered_failures and not session.scalar(select(Event.id).where(
                Event.wave_id == wave.id, Event.kind == "TASK_FAILURE_RECOVERED",
            ).limit(1)):
                # Also backfill the durable explanation for a wave that was
                # already completed before this release. The failed task stays
                # immutable; this only makes its recovered status explicit.
                event(
                    session,
                    "TASK_FAILURE_RECOVERED",
                    f"Wave completed with destination evidence; {recovered_failures} historical failed task(s) are retained as recovered evidence.",
                    source_id=source.id,
                    wave_id=wave.id,
                )
        elif failed_objects and not outstanding:
            wave.status = "TRANSFERRED_WITH_ERRORS"
        elif pending_restore:
            latest_poll = session.execute(select(Task.state, Task.error).where(
                Task.wave_id == wave.id, Task.kind == "POLL_RESTORE").order_by(Task.id.desc()).limit(1)).first()
            wave.status = ("RESTORE_REQUEST_FAILED" if latest_poll and latest_poll.state == TaskState.FAILED
                           and (wave.status == "RESTORE_REQUEST_FAILED" or pending_evidence_failure(latest_poll.error))
                           else "RESTORE_DRAINING" if outstanding else "RESTORING")
        elif outstanding:
            wave.status = "TRANSFER_DRAINING"

    reconcile_completed_continuous_task_anchors(session, source)

@contextmanager
def dispatch_boundary(session):
    """Release DB locks before executor.__exit__ joins unrelated long copies."""
    try:
        yield
    finally:
        if session.in_transaction():
            session.rollback()


def lane_client(session, settings, source, *, express_cache=None, wave_id=None):
    """Resolve credentials and assume the role outside the lane transaction."""
    from sqlalchemy.orm import Session, joinedload
    sid = source.id
    session.commit()
    with Session(session.get_bind()) as reader:
        snapshot = reader.scalar(select(Source).options(joinedload(Source.aws_connection),
            joinedload(Source.aws_connection_region)).where(Source.id == sid))
        if snapshot is None:
            raise RuntimeError('Source missing during Raiju setup')
        aws_auth_blocker.require_available(reader, snapshot)
        reader.expunge_all()
    if express_cache is None or not wave_id:
        return aws_clients(settings, snapshot.aws_region, snapshot)
    from app.region_route_guard import snapshot_matches_profile
    region = snapshot.aws_connection_region
    connection = snapshot.aws_connection
    if (not region or not connection or connection.archived_at or not region.active
            or region.aws_connection_id != connection.id or region.aws_region != snapshot.aws_region
            or snapshot.aws_bucket_region != snapshot.aws_region
            or not snapshot_matches_profile(snapshot.aws_endpoint_snapshot_json, region)):
        express_cache.clear()
        return aws_clients(settings, snapshot.aws_region, snapshot)
    key = (wave_id, sid, snapshot.s3_bucket, snapshot.destination_bucket,
           aws_auth_blocker.configuration_fingerprint(snapshot))
    now = time.monotonic()
    if express_cache.get('key') == key and now < express_cache['until']:
        return express_cache['client'], None, None
    express_cache.clear()
    result = aws_clients(settings, snapshot.aws_region, snapshot)
    express_cache.update(key=key, until=now + 60, client=result[0])
    return result


class ExpressOpportunity:
    """One short retry budget for a released slot; never a lease or permission."""
    def __init__(self):
        self.key = None
        self.until = self.cooldown = 0.0
        self.last_rejected = None

    def claim_delays(self, key):
        # One bounded allowance per offer, shared across changes of cause.
        # A repeatedly displaced file gets two more chances on the next slot.
        return (.1, .25, .5, .75, 1.) if key == self.last_rejected else (.1, .25, .5)

    @staticmethod
    def retryable_claim(details):
        return (details.get('measurement') in (None, 'OBSERVED')
                and details.get('cause') in ('PUBLICATION_LOCK_BUSY', 'PUBLICATION_CHANGED',
                                             'NEW_INPUT', 'SAMPLE_BASIS_CHANGED'))

    def retry(self, key, now, *, released, steady, reason, measurement):
        if (reason not in ('UNAVAILABLE', 'STALE_BUDGET', 'STALE_SAMPLES', 'RECOVERING')
                or measurement in ('AT_RISK', 'PENDING_RESTORE_UNCERTAIN', 'OCCUPANCY_UNCERTAIN')):
            return 0
        if self.key == key and now < self.until:
            return self.until - now
        if not released or now < self.cooldown:
            return 0
        self.key = key
        self.until = now + (15 if steady else 5)
        self.cooldown = now + 60
        return self.until - now


class DispatchWatchdog:
    """Track idle dispatchers, never the elapsed duration of an active copy."""
    def __init__(self):
        self.since = {}

    def due(self, source_id, now, *, busy):
        if busy:
            self.since.pop(source_id, None)
            return False
        if now - self.since.setdefault(source_id, now) < ORDINARY_SOURCE_QUANTUM_SECONDS:
            return False
        self.since[source_id] = now
        return True


class DeferredLaneHousekeeping:
    """Defer derived work around completions, but bound that deferral."""
    def __init__(self, clock=time.monotonic, interval=5.0, max_deferral=5.0):
        self.clock, self.interval, self.max_deferral = clock, interval, max_deferral
        self.due_at = clock() + interval

    def due(self, completed_waiting):
        now = self.clock()
        return now >= self.due_at and (not completed_waiting or now >= self.due_at + self.max_deferral)

    def completed(self):
        self.due_at = self.clock() + self.interval


def express_dispatch_options(session, item, source):
    """Resolve the same frozen policy for anchor and borrowed Raiju slots."""
    from app.express_window_reservation import WindowUnavailable, for_dispatch

    if not session.scalar(select(express_priority.requires_window(item.wave_id))):
        return {}
    wave = session.get(Wave, item.wave_id)
    if wave and wave.planner_mode == 'P0_IMPORT':
        from app.express_import_authority import dispatch
        deadline = dispatch(session, item.id, item.lease_token, wave.pipeline_run_id, utcnow())
        if not deadline or item.size_bytes is None or item.size_bytes < 0 or not express_priority.dispatch_capable():
            raise WindowUnavailable("P0_IMPORT_HELD")
        return {"express_window": for_dispatch(SessionLocal, item.id, item.lease_token,
            import_run_id=wave.pipeline_run_id, dispatch_revision=deadline,
            source_bucket=source.s3_bucket, destination_bucket=source.destination_bucket,
            clock=utcnow, pause_requested=worker_pause_requested)}
    revision = express_priority.dispatch_revision(session)
    if revision is None or not item.lease_token or item.size_bytes <= DIRECT_SHA_LIMIT:
        raise WindowUnavailable("EXPRESS_DISPATCH_NOT_ELIGIBLE")
    permitted, approved = express_priority.dispatch_scope(session)
    if not permitted or (approved is not None and not approved.matches_item(session, item)):
        raise WindowUnavailable("PILOT_SCOPE_UNVERIFIED")
    return {"express_window": for_dispatch(SessionLocal, item.id, item.lease_token,
        dispatch_revision=revision,
        source_bucket=source.s3_bucket, destination_bucket=source.destination_bucket,
        clock=utcnow, pause_requested=worker_pause_requested)}


def transfer_continuous(session, task: Task, settings) -> bool | None:
    """Move one durable, deadline-aware batch from the continuous lane.

    Waves are intentionally *not* the transfer lock.  A task uses its anchor
    wave only for auditable history; queue entries determine the actual
    objects and may belong to any currently eligible wave of that source.
    True requests one immediate global claim after a productive handoff.
    """
    availability_cache = DispatchPriorityWindow()
    risk_bounds_cache = TransferRiskBoundsCache()
    anchor = session.get(Wave, task.wave_id)
    if not anchor:
        task.state, task.lease_expires_at = TaskState.CANCELLED, None
        task.error = "Continuous lane anchor wave no longer exists"
        session.commit()
        return
    source = anchor.source
    if source.archived_at:
        task.state, task.lease_expires_at = TaskState.CANCELLED, None
        task.error = "Source is no longer eligible"
        session.commit()
        return
    from app.main import source_region_alignment
    if not source_region_alignment(source)['ready']:
        # An interrupted dispatcher can be reclaimed to park its durable
        # task, but an empty admission must not be interpreted as completion:
        # its queued objects and any existing leases remain untouched.
        task.state, task.worker_id, task.lease_expires_at = TaskState.READY, None, None
        task.attempts = max(0, int(task.attempts or 0) - 1)
        task.error = 'Região do bucket e perfil da conexão não estão alinhados.'
        event(session, 'CONTINUOUS_TRANSFER_REGION_HELD',
              'Transferência aguardando região validada; fila e leases preservados.',
              source_id=source.id, wave_id=anchor.id)
        session.commit()
        return
    if continuous_transfer_drain_requested(session, source.id):
        task.state, task.worker_id, task.lease_expires_at = TaskState.PAUSED, None, None
        task.error = "Paused: continuous transfer drain requested by operator"
        event(session, "CONTINUOUS_TRANSFER_DRAINING", "Raiju accepted the operator drain; no new object will be admitted.", source_id=source.id, wave_id=anchor.id)
        session.commit()
        return
    normal_concurrency: LaneConcurrencyController | None = None
    autoscale_state = _runtime_lane_control_state(session)
    sample_started = autoscale_state.sample_at
    if sample_started is not None and (utcnow() - _utc_timestamp(sample_started)).total_seconds() > 3 * LANE_RATE_SAMPLE_WINDOW_SECONDS:
        # A stopped dispatcher must not dilute a fresh window with hours of
        # inactivity or reuse unrelated object baselines after restart.
        autoscale_state.sample_at = None
        autoscale_state.sample_progress_json = '{}'
    if autoscale_state.sample_at is None:
        # Establish a genuine pre-dispatch baseline, including when all
        # future transfers are shorter than one sampling window.
        autoscale_state.sample_at = utcnow()
        autoscale_state.sample_progress_json = '{}'
    completed_window_bytes: dict[int, int] = {}
    # A fully drained lane is a genuine new capacity epoch. Preserve
    # approved knowledge, but permit one fresh experiment for work that
    # arrives after all prior Raijus settled. A process restart with live
    # leases does not take this branch and therefore keeps its guardrail.
    live_leases = _continuous_global_leased_count(session)
    if (not live_leases and autoscale_state.growth_blocked
            and not _continuous_global_ready_item_count(session, utcnow())):
        autoscale_state.growth_blocked = False
        autoscale_state.baseline_mbps = 0
        autoscale_state.experiment_target = None
        autoscale_state.experiment_started_at = None
        autoscale_state.experiment_samples_json = "[]"
        autoscale_state.sample_history_json = "[]"
        autoscale_state.cooldown_until = None
        autoscale_state.marginal_gain_mbps = 0
        autoscale_state.decision_reason = "new drained-lane epoch; prior growth block cleared"

    def record_allocation(batch: TransferDispatchBatch | None, allocation: dict) -> None:
        """Persist the exact Raikou decision with its capacity evidence."""
        if batch is None:
            return
        batch.worker_target = int(allocation["target"])
        batch.active_workers = int(allocation.get("active_workers", 0) or 0)
        batch.effective_worker_cap = int(allocation.get("effective_worker_cap", allocation["target"]) or 0)
        batch.observed_lane_mbps = float(allocation["observed_lane_mbps"])
        batch.observed_per_raiju_mbps = float(allocation["observed_per_raiju_mbps"])
        # The batch may repeat the last UI/controller rate while the
        # 20-second measurement window is still open. Preserve that
        # diagnostic value, but stamp it only when this decision received
        # a new byte-delta sample; forecasting consumes stamped samples.
        if allocation.get("sample_is_new"):
            batch.observed_at = allocation.get("observed_at") or utcnow()
        batch.host_capacity_factor = float(allocation["host_capacity_factor"])
        batch.host_capacity_reason = str(allocation["host_capacity_reason"])
        batch.marginal_gain_mbps = float(allocation["marginal_gain_mbps"])
        batch.autoscale_reason = str(allocation["reason"])

    _transfer_timing_settings.start(getattr(settings, 'raiju_transfer_timing_enabled', False))
    timing = TransferTiming(source.id, enabled=_transfer_timing_settings.enabled)
    initial = timing.call('claim', claim_continuous_transfer_batch,
                          session, source, settings, task, availability_cache=availability_cache,
                          risk_bounds_cache=risk_bounds_cache)
    if not initial:
        if not persisted_source_region_ready(session, source.id):
            timing.decision('region_hold'); timing.flush(final=True)
            task.state, task.worker_id, task.lease_expires_at = TaskState.READY, None, None
            task.attempts = max(0, int(task.attempts or 0) - 1)
            task.error = 'Região do bucket e perfil da conexão não estão alinhados.'
            event(session, 'CONTINUOUS_TRANSFER_REGION_HELD',
                  'Transferência aguardando região validada; fila e leases preservados.',
                  source_id=source.id, wave_id=anchor.id)
            session.commit()
            return
        if aws_auth_blocker.is_blocked(session, source):
            timing.decision('auth_hold'); timing.flush(final=True)
            hold_task_for_aws_auth(session, task)
            return
        if continuous_transfer_drain_requested(session, source.id):
            timing.decision('drain'); timing.flush(final=True)
            task.state, task.worker_id, task.lease_expires_at = TaskState.PAUSED, None, None
            task.error = "Paused: continuous transfer drain requested by operator"
            event(session, "CONTINUOUS_TRANSFER_DRAINING", "Raiju stopped before admitting a new object.", source_id=source.id, wave_id=anchor.id)
            session.commit()
            return
        timing.decision('claim_empty'); timing.flush(final=True)
        reconcile_continuous_source_waves(session, source)
        succeed(session, task)
        ensure_transfer_task(session, anchor, settings)
        session.commit()
        return

    # A batch is a durable selection boundary, not a barrier.  Only the
    # Raiju slots that can start immediately retain a lease; every other
    # selected object goes back to READY so a newly-restored critical item
    # can take the next free slot without interrupting active I/O.
    # The first durable claim can contain only one object when its size
    # already reaches the batch byte ceiling.  It must not make Raikou
    # conclude that only one slot is useful while thousands of READY
    # objects are still behind it in the same lane.
    ready_after_initial_claim = _continuous_ready_item_count(session, source.id, utcnow())
    global_ready_after_initial_claim = _continuous_global_ready_item_count(session, utcnow())
    # ``initial`` was just moved from READY to LEASED.  It is already
    # removed from the READY count, while ``live_leases`` was measured
    # immediately before this claim.  Count the newly reserved entries
    # explicitly; otherwise a one-object lane computes zero eligible
    # work, returns its only item to READY, and endlessly recreates an
    # empty dispatcher without ever starting Raiju I/O.
    allocation = _continuous_raiju_worker_count(
        session, source, live_leases + len(initial) + global_ready_after_initial_claim,
        int(settings.max_throughput_mbps), settings=settings, details=True,
    )
    if "host_worker_cap" in allocation:
        autoscale_state.host_worker_cap = allocation["host_worker_cap"]
    normal_concurrency = LaneConcurrencyController(
        allocation["target"], min(RAIJU_MIN_WORKERS, live_leases + global_ready_after_initial_claim),
        float(settings.max_throughput_mbps),
        float(getattr(settings, "continuous_transfer_min_marginal_gain_mbps", 5) or 0),
    )
    normal_concurrency.restore(autoscale_state)
    # A persisted target is evidence only after it has passed the current
    # host/database ceiling. A restarted process cannot revive a formerly
    # inflated target just because it was durable.
    normal_concurrency.target = min(allocation["target"], allocation["effective_worker_cap"])
    normal_concurrency.approved_target = min(
        normal_concurrency.target, allocation["effective_worker_cap"]
    )
    # Some leases can belong to another source dispatcher.  This process
    # may only fill capacity still available in the one physical lane.
    worker_ceiling = max(0, min(allocation["target"], allocation["effective_worker_cap"]) - live_leases)
    for batch_id in {item.dispatch_batch_id for item in initial if item.dispatch_batch_id}:
        batch = session.get(TransferDispatchBatch, batch_id)
        record_allocation(batch, allocation)
    active, deferred = initial[:worker_ceiling], initial[worker_ceiling:]
    _return_unstarted_queue_items(session, deferred, "returned before execution; next priority evaluation")
    cycle_dispatched_items = 0
    small_run = 0
    multipart_part_size = int(settings.multipart_part_size_mib) * 1024 * 1024
    setup_reservations = {item.id: item.lease_token for item in active}
    try:
        s3, _, _ = lane_client(session, settings, source)
        runtime = read_oci_runtime_config()
        namespace, _ = resolve_object_storage_namespace(
            oci.auth.signers.InstancePrincipalsSecurityTokenSigner(), runtime
        )
    except Exception as error:
        # No executor/object I/O exists yet. Return this batch's unstarted
        # reservations immediately: a bad STS token must not consume five
        # global Raiju slots until their leases expire. Do not release work
        # from a different dispatcher or change object/multipart evidence.
        auth_blocked = aws_auth_blocker.record_failure(session, source, error)
        owned = list(session.scalars(select(TransferQueueItem).where(
            tuple_(TransferQueueItem.id, TransferQueueItem.lease_token).in_(list(setup_reservations.items())),
            TransferQueueItem.lease_owner == WORKER_ID,
            TransferQueueItem.state == TransferQueueState.LEASED,
        ).with_for_update().execution_options(populate_existing=True)))
        _return_unstarted_queue_items(session, owned, "Dispatcher setup failed before copy; retained for retry")
        at = utcnow()
        for batch_id in {item.dispatch_batch_id for item in initial if item.dispatch_batch_id}:
            batch = session.get(TransferDispatchBatch, batch_id)
            if batch and batch.state == "CLAIMED":
                batch.state, batch.completed_at = "FAILED", at
                batch.reason = "Dispatcher setup failed: " + safe_worker_error_summary(error)
        task.available_at = at if auth_blocked else at + timedelta(seconds=TRANSFER_SETUP_BACKOFF_SECONDS)
        event(session, "CONTINUOUS_TRANSFER_SETUP_FAILED",
              ("Transfer setup failed before object I/O; reservations released, AWS authentication blocked: " if auth_blocked else
               "Transfer setup failed before object I/O; reservations released, source retry deferred: ")
              + safe_worker_error_summary(error), source_id=source.id, wave_id=anchor.id)
        session.commit()
        raise

    # Authentication can outlive a lease. Never launch under a replacement token.
    if setup_reservations:
        owned = set(session.scalars(select(TransferQueueItem.id).where(
            tuple_(TransferQueueItem.id, TransferQueueItem.lease_token).in_(list(setup_reservations.items())),
            TransferQueueItem.lease_owner == WORKER_ID,
            TransferQueueItem.lease_expires_at > utcnow(),
            TransferQueueItem.state == TransferQueueState.LEASED).with_for_update()))
        active = [item for item in active if item.id in owned]
    # Future metadata carries the rate allocated when it was dispatched.
    # This permits adaptive Raiju expansion at the next free slot while
    # keeping the aggregate stream rate at or below the configured link.
    futures: dict[object, tuple[int, int, int, float]] = {}
    segments: dict[int, TransferLaneSegment] = {}
    settled_ids: list[int] = []
    engine = session.get_bind()
    async_enabled = isinstance(engine, Engine) and engine.dialect.name == "postgresql"
    reservations = {}
    deliveries = {}
    object_rate = ObjectRate()
    active_sizes = {}
    active_wave_counts: dict[int, int] = {}
    # One physical executor and bandwidth plan. A second durable task may
    # borrow idle slots only while the original source still has active I/O.
    guest_task = guest_client = guest_timing = guest_cache = None
    guest_items = set()
    guest_started_at = 0.0
    guest_admissions = 0
    guest_retry_after = 0.0
    watchdog = DispatchWatchdog()
    guest_yield = False
    # target item id -> (reserved critical item id, Raiju slot).  The
    # successor is leased durably but is not submitted to the executor
    # until the selected normal Raiju reaches its safe object boundary.
    pending_handoffs: dict[int, tuple[int, int]] = {}
    handoff_tokens = {}
    express_task = express_client = express_key = None
    express_watch = DispatchWatchdog()
    next_capacity_request = 0.0
    opportunity_until = 0.0
    opportunity = ExpressOpportunity()
    next_express_probe = time.monotonic() + ORDINARY_SOURCE_QUANTUM_SECONDS
    yielding_to_other_source = False
    region_held = False
    cycle_started_at = time.monotonic()

    def should_yield_cohort(worker_target: int) -> bool:
        nonlocal yielding_to_other_source, region_held
        if region_held or not persisted_source_region_ready(session, source.id):
            region_held = True
            for successor_id, _slot in pending_handoffs.values():
                item = session.get(TransferQueueItem, successor_id)
                if item is not None:
                    release_transfer_at_checkpoint(item, session.get(ObjectRecord, item.object_id))
                    item.decision_reason = 'Regional alignment lost before reserved handoff'
            pending_handoffs.clear()
            return True
        if aws_auth_blocker.is_blocked(session, source):
            _return_unstarted_queue_items(session,
                [item for successor_id, _slot in pending_handoffs.values()
                 if (item := session.get(TransferQueueItem, successor_id)) is not None],
                'Unstarted reservation returned: AWS authentication context blocked')
            pending_handoffs.clear()
            return True
        # Re-enter the existing guarded refill, not a second claim of the
        # running task. An owner retry may have cleared the previous yield.
        if guest_task is not None and guest_items and len(futures) < worker_target:
            # Include our live guest in the global comparison in refill_other_source.
            # Never claim another worker's RUNNING task.
            yielding_to_other_source = True
        elif shared_refill_due(guest_task, guest_items, guest_retry_after, time.monotonic()):
            yielding_to_other_source = True
        urgent_before_fill = (not yielding_to_other_source and cycle_dispatched_items < worker_target
                              and len(futures) < worker_target and global_lane_has_competing_ready_item(
                                  session, source.id, restored_only=True, urgent_only=True,
                                  risk_bounds_cache=risk_bounds_cache))
        if urgent_before_fill or (not yielding_to_other_source and global_lane_should_yield_after_fill(
                session, source.id, cycle_dispatched_items, worker_target,
                elapsed_seconds=max(0.0, time.monotonic() - cycle_started_at),
                small_run=small_run, risk_bounds_cache=risk_bounds_cache)):
            yielding_to_other_source = True
            _return_unstarted_queue_items(
                session,
                [item for successor_id, _slot in pending_handoffs.values()
                 if (item := session.get(TransferQueueItem, successor_id)) is not None],
                "Unstarted reservation returned for global source handoff",
            )
            pending_handoffs.clear()
            event(session, "CONTINUOUS_TRANSFER_SOURCE_YIELD",
                  "Competing source gets first access to spare slots; "
                  "restored work takes precedence over ordinary refill.",
                  source_id=source.id, wave_id=anchor.id)
        return yielding_to_other_source
    total_rate = float(settings.max_throughput_mbps) * 125000
    bandwidth_plan = ContinuousBandwidthPlan(
        total_rate, int(settings.continuous_transfer_critical_priority)
    )
    last_critical_objects: set[int] = set()

    def apply_critical_concurrency(allocation: dict, ready: int) -> dict:
        """Apply one source-wide autoscale policy in normal or critical mode."""
        critical = _continuous_critical_work_exists(
            session, source.id, int(settings.continuous_transfer_critical_priority)
        )
        active_ids = [entry[0] for entry in futures.values()]
        sample_now = utcnow()
        before_sample = autoscale_state.sample_at
        observed_mbps, sample_is_new = _continuous_aggregate_rate_sample(
            session, autoscale_state, active_ids, now=sample_now,
            completed_bytes=sum(completed_window_bytes.values()),
        )
        if autoscale_state.sample_at != before_sample:
            completed_window_bytes.clear()
        global_active_workers = _continuous_global_leased_count(session, finalizer.keys)
        available_objects = global_active_workers + _continuous_global_ready_item_count(session, utcnow())
        # Refresh capacity on every admission decision; unlike the former
        # implementation, the guard is an actual ceiling here.
        capacity = _raiju_host_capacity(int(settings.multipart_part_size_mib) * 1024 * 1024)
        autoscale_state.host_worker_cap = capacity.effective_cap
        effective_cap = min(available_objects, capacity.effective_cap)
        operational_ceiling, ceiling_samples = _continuous_operational_ceiling_mbps(
            session, float(settings.max_throughput_mbps), now=sample_now
        )
        # This trial is local to one uninterrupted small-object cohort.
        # Never publish an objects/min measurement in an Mbps field.
        fresh_mbps = (observed_mbps if sample_is_new or (
            autoscale_state.observed_at and
            (sample_now - _utc_timestamp(autoscale_state.observed_at)).total_seconds()
            <= 2 * LANE_RATE_SAMPLE_WINDOW_SECONDS) else 0)
        target, reason = object_rate.decide(
            time.monotonic(), normal_concurrency.target,
            min(effective_cap, len(futures) + ready, RAIJU_MAX_WORKERS),
            eligible=(ready > 0 and capacity.factor >= 1 and not pending_handoffs
                      and global_active_workers == len(futures)
                      and not normal_concurrency._growth_blocked
                      and normal_concurrency._growth_baseline_mbps is None
                      and (not normal_concurrency._cooldown_until or
                           sample_now >= normal_concurrency._cooldown_until)
                      and (not operational_ceiling or
                           fresh_mbps < operational_ceiling * LANE_CONCURRENCY_SCALE_UP_UTILIZATION)
                      and all(size is not None and 0 <= size <= ObjectRate.MAX_BYTES
                              for size in active_sizes.values())),
        )
        object_mode = target is not None
        if not object_mode:
            target, reason = normal_concurrency.desired_workers(
                available_objects, active_workers=global_active_workers, observed_mbps=observed_mbps,
                sample_is_new=sample_is_new, effective_cap=effective_cap,
                operational_ceiling_mbps=operational_ceiling, now=sample_now,
            )
        else:
            normal_concurrency._samples.clear()
        policy_reason = reason or (
            f"small objects: {object_rate.last_rate:.1f} objects/min" if object_mode else
            "awaiting an independent aggregate-byte sample"
            if not sample_is_new else "measured aggregate lane utilization is stable"
        )
        if critical:
            policy_reason = express_priority.CRITICAL_MODE_PREFIX + policy_reason
        result = {
            **allocation,
            "target": target,
            "active_workers": global_active_workers,
            "observed_lane_mbps": observed_mbps,
            "observed_per_raiju_mbps": observed_mbps / max(1, len(futures)),
            "sample_is_new": sample_is_new,
            "observed_at": sample_now if sample_is_new else None,
            "marginal_gain_mbps": float(normal_concurrency.last_marginal_gain_mbps),
            "host_capacity_factor": capacity.factor,
            "host_capacity_reason": capacity.reason,
            "effective_worker_cap": effective_cap,
            "decision_ceiling_mbps": operational_ceiling,
            "decision_ceiling_samples": ceiling_samples,
            "reason": policy_reason,
        }
        if reason:
            event(
                session, "CONTINUOUS_TRANSFER_LANE_CONCURRENCY_CHANGED",
                f"Raikou {policy_reason}; observed aggregate lane rate {observed_mbps:.2f} Mbps.",
                source_id=source.id,
                wave_id=anchor.id,
            )
        # The local dispatcher uses only capacity not already leased by a
        # competing source. The persisted target remains the global lane
        # target so the next fair source inherits the same controller.
        result["local_target"] = max(0, target - max(0, global_active_workers - len(futures)))
        normal_concurrency.persist(
            autoscale_state, active_workers=global_active_workers, effective_cap=effective_cap,
            observed_mbps=observed_mbps, sample_is_new=sample_is_new,
            capacity_reason=capacity.reason,
            reason=policy_reason,
        )
        if object_mode:
            autoscale_state.target_workers = target
            autoscale_state.approved_workers = object_rate.approved
        return result

    def active_critical_count() -> int:
        item_ids = [entry[0] for entry in futures.values()]
        if not item_ids:
            return 0
        return int(session.scalar(select(func.count(TransferQueueItem.id)).where(
            TransferQueueItem.id.in_(item_ids),
            TransferQueueItem.priority_score >= int(settings.continuous_transfer_critical_priority),
        )) or 0)

    def refresh_active_bandwidth_priorities() -> None:
        """Promote in-flight objects when their remaining slack collapses."""
        nonlocal last_critical_objects
        current_critical: set[int] = set()
        priority_rate = (total_rate if total_rate > 0 else
                         planning_mbps(0, float(autoscale_state.observed_lane_mbps or 0)) * 125000)
        fair_rate = max(1.0, priority_rate / max(1, len(futures)))
        for item_id, _wave_id, _slot, _initial_rate in futures.values():
            item = session.get(TransferQueueItem, item_id)
            obj = session.get(ObjectRecord, item.object_id) if item else None
            if not item or not obj:
                continue
            remaining_bytes = max(0, int(obj.size_bytes) - int(obj.transfer_progress_bytes or 0))
            # Classify every active item against the same fair-share
            # baseline. Using the allocation being calculated here made
            # criticality oscillate every heartbeat.
            predicted = remaining_bytes / fair_rate
            owner = session.get(Source, item.source_id)
            previous_details = copy_retry.details(item)
            score, band, reason, details = transfer_priority(
                item.restore_expires_at, predicted, settings,
                now=_continuous_source_now(owner), size_bytes=remaining_bytes,
                source_business_priority=express_priority.scoring_priority(previous_details, owner.business_priority),
            )
            item.priority_score, item.priority_band = score, band
            item.predicted_transfer_seconds = predicted
            for durable_key in ("last_transfer_error", "copy_retry", "effective_priority", "priority_origin"):
                if durable_key in previous_details:
                    details[durable_key] = previous_details[durable_key]
            item.priority_details_json = json.dumps(details, separators=(",", ":"))
            item.decision_reason = reason
            bandwidth_plan.update(obj.id, score)
            if score >= bandwidth_plan.critical_priority:
                current_critical.add(obj.id)
        if bool(current_critical) != bool(last_critical_objects):
            if current_critical and not last_critical_objects:
                event(
                    session,
                    "CONTINUOUS_TRANSFER_BANDWIDTH_PRIORITIZED",
                    f"Raikou assigned maximum viable lane priority to {len(current_critical)} expiring object(s); ordinary streams retain only the liveness floor.",
                    source_id=source.id,
                )
            elif last_critical_objects and not current_critical:
                event(
                    session,
                    "CONTINUOUS_TRANSFER_BANDWIDTH_NORMALIZED",
                    "Raikou returned the lane to fair sharing after critical expiry risk cleared.",
                    source_id=source.id,
                )
        last_critical_objects = current_critical

    def mark_wave_worker(wave_id: int, delta: int) -> None:
        active_wave_counts[wave_id] = max(0, active_wave_counts.get(wave_id, 0) + delta)
        wave = session.get(Wave, wave_id)
        if wave:
            wave.active_transfer_workers = active_wave_counts[wave_id]

    def _submit(executor, item: TransferQueueItem, slot: int, rate: float, active_workers: int) -> bool:
        nonlocal cycle_dispatched_items, small_run, region_held
        borrowed = item.source_id != anchor.source_id
        source = session.get(Source, item.source_id)
        dedicated = borrowed and express_task is not None and item.wave_id == express_task.wave_id
        sponsor = express_task if dedicated else guest_task
        meter = guest_timing if borrowed and not dedicated else timing
        if borrowed and (not sponsor or sponsor.wave.source_id != source.id
                         or worker_pause_requested() or continuous_transfer_drain_requested(session, source.id)):
            release_transfer_at_checkpoint(item, session.get(ObjectRecord, item.object_id))
            return False
        from app.express_window_reservation import WindowUnavailable
        try:
            dispatch_options = express_dispatch_options(session, item, source)
        except WindowUnavailable as error:
            release_express_window_at_checkpoint(item, session.get(ObjectRecord, item.object_id), str(error))
            item.decision_reason = str(error)
            return False
        checked_at = _continuous_source_now(source)
        if item.restore_expires_at and _utc_timestamp(item.restore_expires_at) <= _utc_timestamp(checked_at):
            mark_restore_reapproval_required(session, item, 'Temporary restored copy expired before transfer',
                                             detected_at=checked_at)
            if dispatch_options and item.state == TransferQueueState.LEASED:
                release_express_window_at_checkpoint(item, session.get(ObjectRecord, item.object_id))
            return False
        if region_held or not persisted_source_region_ready(session, source.id):
            if not borrowed:
                region_held = True
            release_transfer_at_checkpoint(item, session.get(ObjectRecord, item.object_id))
            item.decision_reason = 'Regional alignment lost before object admission'
            return False
        if aws_auth_blocker.is_blocked(session, source):
            release_transfer_at_checkpoint(item, session.get(ObjectRecord, item.object_id))
            item.decision_reason = 'AWS authentication context blocked before object admission'
            return False
        item.last_dispatched_at = utcnow()
        segment_started_at = _continuous_source_now(source)
        segment = TransferLaneSegment(
            source_id=source.id, wave_id=item.wave_id, queue_item_id=item.id,
            worker_slot=slot, started_at=segment_started_at,
            entry_reason=item.decision_reason or "continuous lane dispatch",
            nearest_expiry_at=item.restore_expires_at,
        )
        session.add(segment)
        segments[item.id] = segment
        # The pilot can be switched off while the request is in flight.
        reservations[item.id] = (item.lease_token, item.object_id, segment_started_at, 'express_window' in dispatch_options)
        mark_wave_worker(item.wave_id, 1)
        bandwidth_plan.register(item.object_id, item.priority_score)
        transfer_fn = transfer_object
        if meter.enabled:
            try:
                submitted_at = meter.clock()
            except Exception:
                submitted_at = None
            if submitted_at is not None:
                def measured_transfer(*args, **kwargs):
                    return meter.execute(submitted_at, transfer_object, *args, **kwargs)
                transfer_fn = measured_transfer
        client = express_client if dedicated else guest_client if borrowed else s3
        transfer_args = (client, namespace, source.s3_bucket, source.destination_bucket,
            item.object_id, rate, settings.preserve_s3_tags, multipart_part_size,
            bandwidth_plan.rate_for,
            direct_clients)
        if dispatch_options or independent:
            # The gate's own session must see the lease, and never wait on
            # this dispatcher for its first checkpoint.
            session.commit()
        claim = heartbeat.track(item, sponsor if borrowed else task)
        transfer_fn = heartbeat.bind(claim, transfer_fn)
        future = executor.submit(transfer_fn, *transfer_args, **dispatch_options)
        watchdog.since.pop(item.source_id, None)
        if borrowed and not dedicated:
            guest_items.add(item.id)
        if meter.enabled:
            future._raijin_size_bytes = item.size_bytes
            meter.attach(future)
            meter.submitted(slot)
        futures[future] = (item.id, item.wave_id, slot, rate)
        active_sizes[item.id] = item.size_bytes
        object_rate.submitted(item.size_bytes, len(futures))
        if not borrowed:
            cycle_dispatched_items += 1
            small_run = small_run + 1 if item.size_bytes is not None and 0 <= item.size_bytes <= ObjectRate.MAX_BYTES else 0
        return True

    def submit(executor, item, slot, rate, active_workers, *, shared=False):
        started = timing.call('submit', _submit, executor, item, slot, rate, active_workers)
        if started and shared:
            timing.started_in_shared_slot()
        return started

    def account_delivery(delivery: Delivery, started_at: datetime) -> None:
        completed_window_bytes.setdefault(delivery.object_id, _completed_bytes_in_sample(
            autoscale_state, delivery.object_id, delivery.size, started_at,
            reused_bytes=delivery.reused_bytes))

    def _settle(item_id: int, error: Exception | None, token, object_id, express: bool,
                delivery: Delivery | None) -> None:
        session.expire_all()
        unconfirmed = isinstance(error, ExpressReceiptUnconfirmed)
        source_mismatch = isinstance(error, IncrementalSourceMismatch) or (
            express and restored_object_is_unavailable(error))
        fenced = bool(token) or express or unconfirmed or source_mismatch
        item = session.get(TransferQueueItem, item_id, with_for_update=fenced)
        if fenced:
            # Neither a lost receipt nor a late S3 error belongs to a replacement lease.
            if (not item or not token or item.state != TransferQueueState.LEASED
                    or item.lease_token != token or item.object_id != object_id
                    or item.lease_owner != WORKER_ID):
                bandwidth_plan.unregister(object_id)
                return
        if unconfirmed:
            current = session.get(ObjectRecord, object_id, with_for_update=True)
            if error.matches(current):
                delivery = error.receipt
                error = None
            elif not current or not current.multipart_upload_marker:
                # Conflicting evidence: leave the lease for reconciliation.
                bandwidth_plan.unregister(object_id)
                return
        if not item:
            return
        source = session.get(Source, item.source_id)
        obj = session.get(ObjectRecord, item.object_id)
        if error is not None and obj and obj.multipart_upload_marker:
            from app.express_window_reservation import reservation
            if not obj.multipart_upload_id:
                error = ExpressMultipartWindowClosed("EXPRESS_CREATE_UNCONFIRMED")
            elif session.scalar(select(reservation.c.id).where(
                    reservation.c.item_id == item.id, reservation.c.lease_token == item.lease_token)):
                # Provider errors are not proof that an issued Express batch
                # stopped. Keep this item in a recoverable parked state.
                error = ExpressMultipartWindowClosed("EXPRESS_OUTCOME_UNCONFIRMED")
        bandwidth_plan.unregister(item.object_id)
        item.lease_token = item.lease_owner = None
        item.lease_expires_at = None
        segment = segments.get(item_id)
        if segment:
            segment.completed_at = _continuous_source_now(source)
            segment.bytes_transferred = int(obj.size_bytes if error is None and obj else 0)
        if error is None and obj and obj.state == ObjectState.TRANSFERRED:
            item.state, item.transferred_at = TransferQueueState.TRANSFERRED, utcnow()
            item.decision_reason = "OCI delivery accepted with cryptographic evidence"
            retry_policy = copy_retry.policy(item)
            if retry_policy:
                retry_policy["oci_401_failures"] = 0
                copy_retry.save_policy(item, retry_policy)
            if segment:
                segment.exit_reason = "OCI delivery accepted with cryptographic evidence"
                if (isinstance(delivery, Delivery) and delivery.object_id == obj.id
                        and delivery.size == obj.size_bytes):
                    account_delivery(delivery, segment.started_at)
        elif isinstance(error, ExpressMultipartWindowClosed):
            release_express_window_at_checkpoint(item, obj, str(error))
            from app import express_decisions
            reason = str(error)
            express_decisions.record(session, item.wave_id, item.id,
                reason if re.fullmatch(r"[A-Z_]{1,48}", reason) else "WINDOW_CLOSED", utcnow())
            if segment:
                segment.exit_reason = item.decision_reason
        elif isinstance(error, (GracefulWorkerShutdown, LostLease)):
            release_transfer_at_checkpoint(item, obj)
            if segment:
                segment.exit_reason = "Cooperative hold at a durable object/part checkpoint"
        elif error and aws_auth_blocker.record_failure(session, source, error):
            release_transfer_at_checkpoint(item, obj)
            item.decision_reason = 'AWS authentication context blocked; operator validation required; no new restore'
            if segment:
                segment.exit_reason = item.decision_reason
        elif source_mismatch:
            from app import express_decisions
            evidence = aws_transfer_error_evidence(error, source, obj) if isinstance(error, ClientError) else None
            mark_transfer_item_failed(session, item, obj, "STANDARD_SOURCE_MISMATCH", evidence=evidence)
            express_decisions.record(session, item.wave_id, item.id, item.decision_reason, utcnow())
            if segment:
                segment.exit_reason = item.decision_reason
        elif error and restored_object_is_unavailable(error):
            wave = session.get(Wave, item.wave_id)
            reason = f"restored copy unavailable: {safe_worker_error_summary(error)}"
            mark_restore_reapproval_required(session, item, reason)
            _remember_transfer_error(item, item.decision_reason)
            if segment:
                segment.exit_reason = "restored copy unavailable; explicit new restore approval required"
        else:
            disposition, summary = classify_task_error(error or RuntimeError("transfer did not complete"))
            if schedule_oci_auth_copy_retry(session, item, obj, error):
                if segment:
                    segment.exit_reason = item.decision_reason
                disposition = "handled"
            if disposition == "handled":
                pass
            elif disposition == "failed":
                reason = permanent_transfer_error_message(error or RuntimeError("transfer did not complete"), summary)
                evidence = (aws_transfer_error_evidence(error, source, obj) if isinstance(error, ClientError)
                            else oci_transfer_error_evidence(error))
                mark_transfer_item_failed(session, item, obj, reason, evidence=evidence)
                wave = session.get(Wave, item.wave_id)
                if wave and not session.scalar(select(Event.id).where(
                    Event.wave_id == wave.id,
                    Event.kind == "CONTINUOUS_TRANSFER_PERMISSION_REQUIRED",
                ).limit(1)):
                    event(
                        session, "CONTINUOUS_TRANSFER_PERMISSION_REQUIRED", reason,
                        source_id=wave.source_id, wave_id=wave.id,
                    )
                print(json.dumps({"event": "continuous_transfer_permanent_failure", "queue_item_id": item.id,
                                  "wave_id": item.wave_id, "source_id": item.source_id,
                                  "multipart_site": _multipart_failure_site(error),
                                  "reason": reason,
                                  "aws": evidence if isinstance(error, ClientError) else None,
                                  "oci": evidence if isinstance(error, oci.exceptions.ServiceError) else None},
                                 sort_keys=True), flush=True)
                if segment:
                    segment.exit_reason = "permanent transfer error; operator action required"
            else:
                item.state = TransferQueueState.RETRY_WAIT
                item.retry_at = utcnow() + timedelta(seconds=min(1800, 60 * max(1, int(item.attempts))))
                item.decision_reason = f"retry after transfer error: {summary}"[:8000]
                _remember_transfer_error(item, item.decision_reason)
                if obj and obj.state == ObjectState.TRANSFERRING:
                    obj.state = ObjectState.RESTORED
                if segment:
                    segment.exit_reason = "transient transfer error; returned to retry queue"
        if item.dispatch_batch_id:
            batch = session.get(TransferDispatchBatch, item.dispatch_batch_id)
            if batch:
                remaining = session.scalar(select(func.count(TransferQueueItem.id)).where(
                    TransferQueueItem.dispatch_batch_id == batch.id,
                    TransferQueueItem.state == TransferQueueState.LEASED,
                )) or 0
                if not remaining:
                    batch.state, batch.completed_at = "COMPLETED", utcnow()

    def settle(item_id, future):
        try:
            delivery = future.result()
            error = None
        except Exception as caught:
            delivery, error = None, caught
        token, object_id, started, express = reservations.pop(item_id)
        heartbeat.forget(item_id)
        size = active_sizes.pop(item_id)
        object_rate.completed(size if isinstance(delivery, Delivery) and delivery.size == size else None)
        if isinstance(delivery, Delivery) and delivery.object_id != object_id:
            raise RuntimeError("Mismatched Raiju delivery")
        if (async_enabled and not express and isinstance(delivery, Delivery) and token
                and item_id not in pending_handoffs):
            bandwidth_plan.unregister(object_id)
            account_delivery(delivery, started)
            deliveries[item_id] = (token, delivery, utcnow())
        else:
            # An Express batch always has one item. Do not wait for an
            # unrelated ordinary finalizer while holding its completed lease.
            if not express:
                finalizer.drain()
            session.flush()
            timing.call('settle', _settle, item_id, error, token, object_id, express, delivery)
            if express:
                timing.call('settle_commit', session.commit)
        settled_ids.append(item_id)

    def commit_settlements():
        # Strong references keep even expired segments in the ORM identity
        # map. Retain in-flight copies and uncommitted outcomes only.
        timing.call('settle_commit', session.commit)
        # Only immutable identifiers cross threads, after the segments are visible.
        finalizer.submit([Completion(key, token, inspect(segments[key]).identity[0], delivery, observed)
                          for key, (token, delivery, observed) in deliveries.items()])
        deliveries.clear()
        for item_id in settled_ids:
            segments.pop(item_id, None)
        settled_ids.clear()
        if timing.enabled:
            timing.sample_dispatch_session(len(segments), session)

    def renew_lane_leases() -> None:
        """Keep active and reserved handoff items recoverable, not stale."""
        if independent:
            maintenance.worker_pulse(session)
            return
        expiry = utcnow() + timedelta(seconds=int(settings.task_lease_seconds))
        protected = [(key, reservations[key][0]) for key, _, _, _ in futures.values()]
        protected.extend((key, handoff_tokens[key]) for key, _slot in pending_handoffs.values())
        if protected:
            session.execute(
                update(TransferQueueItem)
                .where(
                    tuple_(TransferQueueItem.id, TransferQueueItem.lease_token).in_(protected),
                    TransferQueueItem.lease_owner == WORKER_ID,
                    TransferQueueItem.lease_expires_at > utcnow(),
                    TransferQueueItem.state == TransferQueueState.LEASED,
                )
                .values(lease_expires_at=expiry).execution_options(synchronize_session=False)
            )
        task.lease_expires_at = expiry
        if guest_task is not None and guest_task.state == TaskState.RUNNING and guest_task.worker_id == WORKER_ID:
            guest_task.lease_expires_at = expiry
        if express_task is not None and express_task.state == TaskState.RUNNING and express_task.worker_id == WORKER_ID:
            express_task.lease_expires_at = expiry
        maintenance.worker_pulse(session)

    def defer_empty_offer(lane):
        # No file started. Keep the source dispatcher and failure budget;
        # do not manufacture a success and another immediate claim.
        lane.state = TaskState.READY
        lane.worker_id = lane.lease_expires_at = None
        lane.available_at = utcnow() + timedelta(seconds=5)
        session.commit()

    def finish_guest():
        nonlocal guest_task, guest_client, guest_cache, guest_timing, guest_yield
        if guest_task is None or guest_items:
            return
        finalizer.drain()
        owner = guest_task.wave.source
        watchdog.since.pop(owner.id, None)
        reconcile_continuous_source_waves(session, owner)
        session.refresh(guest_task)
        if guest_task.state == TaskState.RUNNING and guest_task.worker_id == WORKER_ID:
            if worker_pause_requested() or continuous_transfer_drain_requested(session, owner.id):
                guest_task.state = TaskState.READY if worker_pause_requested() else TaskState.PAUSED
                guest_task.worker_id = guest_task.lease_expires_at = None
                session.commit()
            elif not guest_admissions and guest_task.wave.planner_mode == 'P0_IMPORT':
                defer_empty_offer(guest_task)
            else:
                succeed(session, guest_task)
                ensure_transfer_task(session, guest_task.wave, settings)
                session.commit()
        guest_timing.flush(final=True)
        guest_task = guest_client = guest_cache = guest_timing = None
        guest_yield = False

    setup_held = object()

    # One short-lived S3 client per dispatcher, never a cached lease or grant.
    small_express_cache = {}

    def open_borrower(candidate, now, *, small_express=False):
        owner = candidate.wave.source
        if maintenance.locked_control(session.connection(), shared=True)['active']:
            return setup_held
        candidate.state, candidate.worker_id = TaskState.RUNNING, WORKER_ID
        candidate.attempts += 1
        candidate.lease_expires_at = now + timedelta(seconds=settings.task_lease_seconds)
        event(session, 'TASK_CLAIMED', f'Task {candidate.id} sharing free Raiju slots with task {task.id}',
              wave_id=candidate.wave_id, source_id=owner.id)
        renew_lane_leases()
        session.commit()
        try:
            if small_express:
                client, _, _ = timing.call('guest_setup', lambda: lane_client(
                    session, settings, owner, express_cache=small_express_cache, wave_id=candidate.wave_id))
            else:
                client, _, _ = timing.call('guest_setup', lane_client, session, settings, owner)
            return client
        except Exception as error:
            aws_auth_blocker.record_failure(session, owner, error)
            candidate.state, candidate.worker_id, candidate.lease_expires_at = TaskState.READY, None, None
            candidate.available_at = utcnow() + timedelta(seconds=TRANSFER_SETUP_BACKOFF_SECONDS)
            candidate.error = safe_worker_error_summary(error)
            event(session, 'CONTINUOUS_TRANSFER_SETUP_FAILED', candidate.error,
                  source_id=owner.id, wave_id=candidate.wave_id)
            session.commit()
            return setup_held

    def finish_express(*, empty=False):
        nonlocal express_task, express_client, express_key
        if (express_task is None or express_key in reservations
                or any(entry[1] == express_task.wave_id for entry in futures.values())):
            return
        finalizer.drain()
        lane = express_task
        express_task = express_client = express_key = None
        session.refresh(lane)
        if lane.state != TaskState.RUNNING or lane.worker_id != WORKER_ID:
            return
        owner = lane.wave.source
        reconcile_continuous_source_waves(session, owner)
        session.refresh(lane)
        if lane.state != TaskState.RUNNING or lane.worker_id != WORKER_ID:
            return
        if worker_pause_requested() or continuous_transfer_drain_requested(session, owner.id):
            lane.state = TaskState.READY if worker_pause_requested() else TaskState.PAUSED
            lane.worker_id = lane.lease_expires_at = None
        elif empty:
            return defer_empty_offer(lane)
        else:
            succeed(session, lane)
            ensure_transfer_task(session, lane.wave, settings)
        session.commit()

    def offer_express(executor, allocation, target, slots, *, released=False, reserved=()):
        """One protected offer, even with a long-running owner and guest."""
        from app.express_admission_trace import trace
        nonlocal next_capacity_request
        nonlocal opportunity_until
        details = {}
        nonlocal express_task, express_client, express_key
        from app import express_import as p, express_import_authority as auth
        if not slots or not express_priority.ui_build():
            return
        active = session.execute(select(Wave.id, Wave.source_id).join(
            p.active, p.active.c.wave_id == Wave.id).where(p.active.c.slot == 1,
                Wave.status.in_(auth.COPY_STATES))).first()
        if not active:
            return
        sid = active.source_id
        due = False

        def audit(reason, item_id=None, slot=None, offered=None, refresh=False):
            session.add(Event(kind='P0_SLOT_DECISION', wave_id=active.id, source_id=sid,
                message=json.dumps(dict(refresh=refresh, reason=reason, item_id=item_id, slot=slot,
                    free=slots if offered is None else offered, target=target, owner=source.id, recheck=due,
                    **details), separators=(',', ':'))))

        if reserved:
            audit('CRITICAL_HANDOFF', offered=sorted(reserved))
            slots = [slot for slot in slots if slot not in reserved]
            if not slots:
                return
        running = sum(entry[1] == active.id for entry in futures.values())
        if (running >= (2 if target >= 4 else 1)
                or express_task is not None and express_task.wave_id != active.id):
            if released:
                audit('P0_ALREADY_RUNNING')
            return
        if pending_handoffs or region_held or worker_pause_requested():
            if released:
                audit('CRITICAL_HANDOFF' if pending_handoffs else 'DISPATCH_PAUSED')
            return
        if len(futures) + len(reserved) >= min(target, allocation['effective_worker_cap']):
            if released:
                audit('NO_CAPACITY')
            return
        # Capacity counts committed leases. A finished async copy may still
        # own the very slot we are about to offer. Never ignore a live token.
        if finalizer.keys:
            finalizer.drain()
        now = utcnow()
        lane = express_task or (task if source.id == sid else (
            guest_task if guest_task is not None and guest_task.wave.source_id == sid else None))
        due = express_watch.due(sid, time.monotonic(), busy=False)
        if due:
            risk_bounds_cache.entries.clear()
            risk_bounds_cache.exact_entries.clear()
            timing.decision('express_dispatch_recheck')
        eligible = select(Task).join(Wave).where(Task.kind == 'TRANSFER_CONTINUOUS',
            Task.state == TaskState.READY, Task.available_at <= now,
            Wave.source_id == sid, Wave.status != 'PAUSED')
        if lane is None and not session.scalar(eligible.with_only_columns(Task.id).limit(1)):
            from app.raiju_ownership import recover_orphan
            if running or not recover_orphan(session, active.id, now):
                audit('NO_READY_TASK')
                return
            audit('ORPHAN_TASK_RECOVERED')
            recover_expired_continuous_item_leases(session, session.get(Source, sid), check_history=False)
            session.commit()

        def urgent_restore():
            competing = set(session.scalars(select(Wave.source_id).join(Task, Task.wave_id == Wave.id)
                .where(Task.kind == 'TRANSFER_CONTINUOUS', Wave.status != 'PAUSED',
                       or_(Task.state == TaskState.RUNNING,
                           and_(Task.state == TaskState.READY, Task.available_at <= now))).distinct()))
            return select_global_transfer_lane_candidate(session, competing | {sid, source.id}, now,
                record_decision=False, restored_only=True, urgent_only=True) is not None

        holds = []
        # candidate includes the global restore risk veto (including leases).
        with trace(details):
            item = auth.candidate(session, {sid}, now, claim=False, holds=holds)
        if item is None:
            reason = holds[0][2] if holds else 'NOT_ELIGIBLE'
            stamp = time.monotonic()
            refresh = bool(slots and stamp >= next_capacity_request and reason in (
                'UNAVAILABLE', 'RECOVERING', 'RESTORE_CAPTURE_PENDING', 'STALE_BUDGET', 'STALE_SAMPLES'))
            if refresh:
                next_capacity_request = stamp + 10
            # Leave one opportunity unclaimed across a short refresh. Never
            # sleep in a transaction or withhold a critical handoff.
            if (holds and len(slots) == 1 and futures and not reserved and not running
                    and len(futures) + 1 == target and not continuous_transfer_drain_requested(session, source.id)
                    and (released or stamp < opportunity.until)):
                steady = stamp - cycle_started_at >= ORDINARY_SOURCE_QUANTUM_SECONDS
                delay = opportunity.retry((active.id, holds[0][1]), stamp,
                    released=released and (steady or refresh), steady=steady, reason=reason,
                    measurement=details.get('measurement'))
                if delay and not urgent_restore():
                    opportunity_until = opportunity.until
                    details['opportunity_ms'] = int(delay * 1000)
            audit(reason, holds[0][1] if holds else None, refresh=refresh)
            return
        item_id = item.id
        # The window veto and the lane scheduler use different bounds.
        # Respect either veto, including sources already sharing this lane.
        if urgent_restore():
            audit('RESTORE_RISK', item_id)
            return
        if continuous_transfer_drain_requested(session, source.id):
            audit('DRAINING', item_id)
            return
        if lane is None:
            lane = session.scalar(eligible.order_by(Task.available_at, Task.id).limit(1)
                .with_for_update(of=Task, skip_locked=True).execution_options(populate_existing=True))
            if not lane:
                audit('TASK_BUSY', item_id)
                return
            client = open_borrower(lane, now, small_express=(
                lane.wave_id == active.id and 0 <= item.size_bytes <= 64 * 1024**2))
            if client is setup_held:
                audit('SETUP_HELD', item_id)
                return
            express_task, express_client, express_key = lane, client, item_id
        key = (active.id, item_id)
        delays = opportunity.claim_delays(key)
        retry_until = None
        for attempt in range(len(delays) + 1):
            session.refresh(lane)
            if (worker_pause_requested() or lane.state != TaskState.RUNNING or lane.worker_id != WORKER_ID
                    or not lane.lease_expires_at or _utc_timestamp(lane.lease_expires_at) <= utcnow()
                    or lane.wave.status == 'PAUSED' or lane.wave.source_id != sid):
                audit('DISPATCH_PAUSED', item_id)
                finish_express(empty=True)
                return
            if attempt:
                details = dict(claim_retry=attempt)
                now = utcnow()
                if urgent_restore():
                    audit('RESTORE_RISK', item_id)
                    finish_express(empty=True)
                    return
                if (time.monotonic() >= retry_until or continuous_transfer_drain_requested(session, source.id)
                        or pending_handoffs or region_held):
                    audit('CLAIM_RETRY_STOPPED', item_id)
                    finish_express(empty=True)
                    return
            try:
                with trace(details):
                    claimed = guest_claim.bounded(session, lambda: claim_continuous_transfer_batch(
                        session, lane.wave.source, settings, lane, max_items=1, express_item_id=item_id))
            except guest_claim.GuestClaimTimeout:
                audit('CLAIM_TIMEOUT', item_id)
                finish_express(empty=True)
                return
            if claimed:
                opportunity.last_rejected = None
                break
            transient = opportunity.retryable_claim(details)
            if transient:
                opportunity.last_rejected = key
            stamp = time.monotonic()
            if retry_until is None:
                retry_until = stamp + (5 if len(delays) > 3 else 3)
            now = utcnow()
            if (not transient or attempt == len(delays) or stamp + delays[attempt] >= retry_until
                    or reserved or worker_pause_requested() or pending_handoffs
                    or continuous_transfer_drain_requested(session, source.id) or urgent_restore()):
                audit('CLAIM_REJECTED', item_id)
                finish_express(empty=True)
                return
            delay = delays[attempt]
            details['opportunity_ms'] = round(delay * 1000)
            audit('CLAIM_RETRY', item_id, slots[0], slots[:1])
            # Keep the borrower, never locks or a provisional object grant.
            session.commit()
            if _worker_shutdown_requested.wait(delay):
                finish_express(empty=True)
                return
        protected = claimed[0]
        record_allocation(session.get(TransferDispatchBatch, protected.dispatch_batch_id), allocation)
        rate = _continuous_new_stream_rate(total_rate, target, [v[3] for v in futures.values()])
        if not _submit(executor, protected, slots[0], rate, target):
            audit('SUBMIT_REJECTED', item_id)
            finish_express(empty=True)
            return
        express_watch.since.pop(sid, None)
        audit('RESERVED', item_id, slots[0], slots[:1])
        if len(slots) > 1:
            audit('P0_ALREADY_RUNNING', item_id, offered=slots[1:])
        session.commit()

    def refill_other_source(executor, allocation, target, *, owner_ready=False):
        """Fill spare slots while either source has an active copy."""
        nonlocal guest_task, guest_client, guest_cache, guest_timing
        nonlocal guest_started_at, guest_admissions, guest_yield, yielding_to_other_source
        nonlocal guest_retry_after
        if time.monotonic() < guest_retry_after:
            return
        if not futures or worker_pause_requested():
            return
        space = min(target, allocation['effective_worker_cap'], RAIJU_MAX_WORKERS) - len(futures)
        if space <= 0 or pending_handoffs or region_held or continuous_transfer_drain_requested(session, source.id):
            return
        if guest_yield:
            finish_guest()
            if guest_task is not None:
                return
        now = utcnow()
        eligible = select(Task).join(Wave).where(
            Task.kind == 'TRANSFER_CONTINUOUS', Task.state == TaskState.READY,
            Task.available_at <= now, Wave.source_id != source.id,
            Wave.status != 'PAUSED')
        ids = set(session.scalars(eligible.with_only_columns(Wave.source_id).distinct()))
        if express_task is not None:
            ids.discard(express_task.wave.source_id)
        if guest_task is not None:
            ids.add(guest_task.wave.source_id)
        if not ids:
            return
        # Recheck protected work even while retaining a guest. Never cache a
        # permission, a queue row, or the result of a P0 admission check.
        urgent = select_global_transfer_lane_candidate(session, ids | {source.id}, now,
            record_decision=False, restored_only=True, urgent_only=True, risk_bounds_cache=risk_bounds_cache)
        if urgent is None:
            holds = []
            urgent = express_priority.candidate(session, ids | {source.id}, now, holds=holds)
            if holds:
                from app import express_decisions
                express_decisions.record(session, *holds[0])
        stable = (guest_task is not None and guest_admissions < SAFE_RESTORE_TURN[0]
                  and time.monotonic() - guest_started_at < SAFE_RESTORE_TURN[1])
        if urgent is not None or not stable:
            preferred = urgent
            if preferred is None:
                preferred = select_global_transfer_lane_candidate(session, ids | {source.id}, now,
                    record_decision=False, resume_only=True, risk_bounds_cache=risk_bounds_cache)
            if preferred is not None and preferred.source_id == source.id:
                yielding_to_other_source = False
                return
            if preferred is None and guest_task is None and not guest_admissions:
                # First access for restored work, excluding the owner that
                # just yielded. On renewal use normal rotation across guests
                # so a third, ordinary source can also receive a turn.
                preferred = select_global_transfer_lane_candidate(session, ids, now,
                    record_decision=False, restored_only=True, risk_bounds_cache=risk_bounds_cache)
            if preferred is not None:
                ids = {preferred.source_id}
            selected = select_global_transfer_lane_candidate(session, ids, now,
                record_decision=guest_task is None, risk_bounds_cache=risk_bounds_cache)
            if guest_task is not None and (not selected or selected.source_id != guest_task.wave.source_id):
                guest_yield = True
                finish_guest()
                if guest_task is not None or selected is None:
                    return
                # Finishing the old guest commits. Recheck the new winner
                # and record its turn before the next executor wait.
                now = utcnow()
                selected = select_global_transfer_lane_candidate(session, ids, now,
                    record_decision=True, risk_bounds_cache=risk_bounds_cache)
            if selected is None:
                return
            guest_started_at, guest_admissions = time.monotonic(), 0
        space = shared_guest_limit(min(target, allocation['effective_worker_cap']), len(guest_items), space,
                                   owner_ready=owner_ready, protected=urgent is not None)
        if not space:
            return
        if guest_task is None:
            candidate = session.scalar(eligible.where(Wave.source_id == selected.source_id)
                .order_by(Task.available_at, Task.id).limit(1).with_for_update(skip_locked=True, of=Task)
                .execution_options(populate_existing=True))
            if not candidate:
                return
            client = open_borrower(candidate, now)
            if client is setup_held:
                return
            guest_task, guest_client = candidate, client
            guest_cache = DispatchPriorityWindow()
            guest_timing = TransferTiming(candidate.wave.source_id, enabled=timing.enabled)
        owner = guest_task.wave.source
        valid = session.scalar(select(Task.id).join(Wave).join(Source).outerjoin(
            MigrationProject, Source.migration_project_id == MigrationProject.id).where(
            Task.id == guest_task.id, Task.state == TaskState.RUNNING, Task.worker_id == WORKER_ID,
            Task.lease_expires_at > utcnow(), Wave.source_id == owner.id,
            Wave.status != 'PAUSED', Source.archived_at.is_(None),
            or_(MigrationProject.id.is_(None), MigrationProject.status != 'PAUSED')))
        if not valid or worker_pause_requested():
            finish_guest()
            return
        occupied = {entry[2] for entry in futures.values()}
        slots = [s for s in range(1, RAIJU_MAX_WORKERS + 1) if s not in occupied][:space]
        guest_timing.set_enabled(timing.enabled)
        guest_timing.flush()
        try:
            items = guest_claim.bounded(session, lambda: guest_timing.call(
                'claim', claim_continuous_transfer_batch, session, owner, settings, guest_task,
                max_items=len(slots), availability_cache=guest_cache, risk_bounds_cache=risk_bounds_cache))
        except guest_claim.GuestClaimTimeout:
            # Discard all in-memory hints from the rolled-back guest claim.
            # Do not mark the task successful, release live copies or bypass
            # the priority checks in share_spare_slots.
            guest_cache = DispatchPriorityWindow()
            risk_bounds_cache.entries.clear()
            risk_bounds_cache.exact_entries.clear()
            guest_retry_after = time.monotonic() + 15
            guest_timing.decision('guest_sql_timeout')
            return
        if not items:
            finish_guest()
            return
        record_allocation(session.get(TransferDispatchBatch, items[0].dispatch_batch_id), allocation)
        for index, (slot, item) in enumerate(zip(slots, items)):
            rate = _continuous_new_stream_rate(total_rate, target, [v[3] for v in futures.values()])
            if not guest_timing.call('submit', _submit, executor, item, slot, rate, target):
                _return_unstarted_queue_items(session, items[index+1:], 'Cross-source admission changed')
                break
            guest_admissions += 1

    def share_spare_slots(executor, allocation, target, owner_ready):
        """Return True only when the owner may claim remaining capacity.

        Keep a drained task finite: the outer dispatcher rotates ownership.
        While copies remain, offer slots to the guest first, then recheck
        the durable priority boundary before using any surplus locally.
        """
        nonlocal yielding_to_other_source
        if (not yielding_to_other_source or not futures or region_held
                or worker_pause_requested() or aws_auth_blocker.is_blocked(session, source)
                or continuous_transfer_drain_requested(session, source.id)):
            return False
        refill_other_source(executor, allocation, target, owner_ready=owner_ready)
        if (not futures or len(futures) >= target or worker_pause_requested()
                or continuous_transfer_drain_requested(session, source.id)
                or not persisted_source_region_ready(session, source.id)
                or aws_auth_blocker.is_blocked(session, source)):
            return False
        timing.checked_shared_slot_refill()
        if guest_task is not None and running_guest_needs_spare_slots(
                session, source.id, guest_task.wave.source_id, utcnow(),
                guest_has_active_copy=bool(guest_items), risk_bounds_cache=risk_bounds_cache):
            return False
        if global_lane_has_competing_ready_item(session, source.id, restored_only=True,
                                                urgent_only=bool(guest_items),
                                                risk_bounds_cache=risk_bounds_cache):
            return False
        if guest_task is None and not global_lane_has_competing_ready_item(
                session, source.id, risk_bounds_cache=risk_bounds_cache):
            yielding_to_other_source = False
        return True

    def reserve_critical_handoff() -> bool:
        """Reserve a critical item for the shortest safe running Raiju.

        This is invoked while every active slot is occupied.  It is the
        durable part of cooperative preemption: the normal object is not
        interrupted, but its next slot is committed to the critical item.
        """
        if pending_handoffs or not futures or guest_items:
            return False
        critical_priority = int(settings.continuous_transfer_critical_priority)
        reserved = claim_continuous_transfer_batch(
            session, source, settings, task, max_items=1,
            minimum_priority=critical_priority, availability_cache=availability_cache, risk_bounds_cache=risk_bounds_cache,
        )
        if not reserved:
            return False
        critical_item = reserved[0]
        target = choose_cooperative_preemption_target(
            session,
            source.id,
            [item_id for item_id, _, _, _ in futures.values()],
            critical_item,
            critical_priority,
        )
        if target is None:
            _return_unstarted_queue_items(
                session, reserved,
                "critical item remains ready; no safe Raiju handoff target is available",
            )
            return False
        slot = next(
            entry[2] for entry in futures.values() if entry[0] == target.id
        )
        # Claiming deliberately marks the object TRANSFERRING. It is not
        # streaming yet, so return its inventory state to RESTORED while
        # retaining the queue lease as the durable reservation fence.
        critical_object = session.get(ObjectRecord, critical_item.object_id)
        if critical_object and critical_object.state == ObjectState.TRANSFERRING:
            critical_object.state = ObjectState.RESTORED
        critical_item.decision_reason = (
            f"critical cooperative handoff reserved for Raiju slot {slot} "
            f"after normal item {target.id} reaches an object boundary"
        )
        pending_handoffs[target.id] = (critical_item.id, slot)
        handoff_tokens.clear()
        handoff_tokens[critical_item.id] = critical_item.lease_token
        heartbeat.track(critical_item, task)
        batch = session.get(TransferDispatchBatch, critical_item.dispatch_batch_id)
        if batch:
            batch.preempted_batch_id = target.dispatch_batch_id
        event(
            session,
            "CONTINUOUS_TRANSFER_COOPERATIVE_PREEMPTION_RESERVED",
            (
                f"Raikou reserved critical item {critical_item.id} for Raiju slot {slot}; "
                f"normal item {target.id} will finish without interruption before handoff."
            ),
            source_id=source.id,
            wave_id=critical_item.wave_id,
        )
        return True

    def settle_ready_before_refill(remaining_slots, original_futures, target) -> bool:
        """Settle finished copies before the next bounded claim.

        A reserved handoff must go through the normal completion path, which
        owns its successor and slot. Other completed copies can be settled
        here. Reuse each pre-existing slot at most once; never chase fast
        completions of replacements indefinitely within a single turn.
        """
        done = [future for future in futures if future.done()]
        if any(futures[future][0] in pending_handoffs for future in done):
            return False
        if done and express_priority.ui_build():
            from app import express_import as p
            # A completion racing ordinary refill must pass through the same
            # global handoff and Express election as FIRST_COMPLETED.
            if session.scalar(select(p.active.c.wave_id).where(p.active.c.slot == 1)):
                return False
        for future in done:
            item_id, wave_id, _slot, _rate = futures.pop(future)
            (guest_timing if item_id in guest_items else timing).completed(future, _slot)
            guest_items.discard(item_id)
            settle(item_id, future)
            mark_wave_worker(wave_id, -1)
        if done:
            commit_settlements()
            finish_express()
            for future in done:
                slot = original_futures.pop(future, None)
                if slot is not None and len(futures) + len(remaining_slots) < target:
                    remaining_slots.append(slot)
        return True

    # These are derived housekeeping operations, not the admission fence.
    # Individual claims still refresh priority and validate expiry, route,
    # maintenance, drain and authentication before leasing/submitting.
    housekeeping = DeferredLaneHousekeeping(clock=time.monotonic)

    def deferred_housekeeping():
        # Let already-finished copies reach settlement/refill first, but do
        # not indefinitely starve expiry-sensitive bandwidth re-evaluation.
        if not housekeeping.due(any(future.done() for future in futures)):
            return
        finalizer.drain()
        observed_at = time.monotonic()
        if availability_cache.due(observed_at):
            timing.call('priority_refresh', refresh_transfer_queue_priorities, session, source.id,
                        now=_continuous_source_now(source), availability_cache=availability_cache)
            availability_cache.page_at = observed_at
        timing.call('bandwidth_refresh', refresh_active_bandwidth_priorities)
        timing.call('wave_reconcile', reconcile_continuous_source_waves, session, source)
        session.commit()
        housekeeping.completed()

    @contextmanager
    def settle_on_error():
        # On a dispatcher exception the inner boundary rolls back first,
        # then settle Express as each copy stops, before joining unrelated
        # ordinary work. The durable token is checked again by _settle.
        try:
            yield
        except Exception:
            heartbeat.interrupted.set()
            protected = [future for future, (key, _, _, _) in futures.items()
                         if key in reservations and reservations[key][3]]
            for future in as_completed(protected):
                key, wave_id, _, _ = futures[future]
                try:
                    settle(key, future)
                    mark_wave_worker(wave_id, -1)
                    session.commit()
                except Exception:
                    session.rollback()
                    print('RAIJU_EXPRESS_SETTLEMENT_DEFERRED', key, flush=True)
            raise

    from app.raiju_ownership import Heartbeat, LostLease, retry_cycle
    from contextlib import nullcontext
    heartbeat = Heartbeat(SessionLocal, WORKER_ID, int(settings.task_lease_seconds))
    heartbeat.anchor = (task.id, task.attempts)
    independent = session.get_bind().dialect.name == 'postgresql'
    with (timing, heartbeat if independent else nullcontext(),
          LaneFinalizer(engine, timing) as finalizer, DirectCopyClients() as direct_clients,
          ThreadPoolExecutor(max_workers=RAIJU_MAX_WORKERS, thread_name_prefix="raiju-lane") as executor,
          settle_on_error(), dispatch_boundary(session)):
        if worker_pause_requested():
            _return_unstarted_queue_items(session, active, "Raiju graceful shutdown before object execution")
            task.state, task.worker_id, task.lease_expires_at = TaskState.READY, None, None
            task.attempts = max(0, int(task.attempts or 0) - 1)
            task.available_at = utcnow()
            task.error = "Raiju graceful shutdown before object execution"
            event(session, "CONTINUOUS_TRANSFER_GRACEFUL_SHUTDOWN",
                  "Raiju stopped before starting a new object; claimed work returned to the queue.",
                  source_id=source.id, wave_id=anchor.id)
            session.commit()
            return
        else:
            for slot, item in enumerate(active, start=1):
                if any(future.done() for future in futures):
                    for unstarted in active[slot - 1:]:
                        release_transfer_at_checkpoint(unstarted, session.get(ObjectRecord, unstarted.object_id))
                        unstarted.decision_reason = "returned before execution to settle completed copies"
                    break
                rate = _continuous_new_stream_rate(total_rate, worker_ceiling)
                submit(executor, item, slot, rate, worker_ceiling)
        session.commit()
        failures = 0
        while futures:
            # Only replay a scheduling pass with its in-memory claims intact.
            # Never replay a provider call, a handoff or partial settlement.
            before = (tuple(futures), tuple(reservations), tuple(pending_handoffs), guest_task, express_task)
            previous_failures, failures = failures, 0
            try:
                timing.set_enabled(_transfer_timing_settings.enabled)
                timing.flush()
                tick = time.monotonic()
                if not worker_pause_requested() and not region_held:
                    if tick >= next_express_probe and express_priority.ui_build():
                        from app import express_import as p
                        next_express_probe = tick + ORDINARY_SOURCE_QUANTUM_SECONDS
                        waiting = session.execute(select(Wave.id, Wave.source_id).join(
                            p.active, p.active.c.wave_id == Wave.id).where(p.active.c.slot == 1)).first()
                        if (waiting and not any(entry[1] == waiting.id for entry in futures.values())
                                and session.scalar(select(TransferQueueItem.id).where(
                                    TransferQueueItem.wave_id == waiting.id,
                                    TransferQueueItem.state.in_(('READY', 'MULTIPART_RESUME', 'RETRY_WAIT')),
                                    express_priority.release_time(TransferQueueItem) <= utcnow()
                                        - timedelta(seconds=ORDINARY_SOURCE_QUANTUM_SECONDS)).limit(1))):
                            express_watch.since[waiting.source_id] = tick - ORDINARY_SOURCE_QUANTUM_SECONDS
                            risk_bounds_cache.entries.clear()
                            risk_bounds_cache.exact_entries.clear()
                            yielding_to_other_source = True
                            timing.decision('express_dispatch_recheck')
                    for lane, busy in ((task, len(futures) > len(guest_items)),
                                       (guest_task, bool(guest_items))):
                        if lane is None or (lane is guest_task and tick < guest_retry_after):
                            continue
                        sid = lane.wave.source_id
                        if not watchdog.due(sid, tick, busy=busy):
                            continue
                        if not _continuous_ready_item_count(session, sid, utcnow()):
                            continue
                        # Re-run the normal global election, never force a claim,
                        # change a task lease or interrupt a running object.
                        risk_bounds_cache.entries.clear()
                        risk_bounds_cache.exact_entries.clear()
                        availability_cache = DispatchPriorityWindow()
                        if guest_task is not None:
                            guest_cache = DispatchPriorityWindow()
                            guest_started_at = tick - SAFE_RESTORE_TURN[1]
                        yielding_to_other_source = True
                        timing.decision('idle_dispatch_recheck')
                # Do not wait indefinitely for a large object: newly restored
                # critical work must be able to reserve a safe future slot and
                # spare Raiju capacity must be filled without waiting for an
                # unrelated transfer to finish.
                if session.in_transaction():
                    session.commit()
                remaining_wait = max(0, opportunity_until - time.monotonic()) if opportunity_until else 5
                done, _ = wait(tuple(futures), timeout=min(5, remaining_wait),
                               return_when=FIRST_COMPLETED)
                opportunity_until = 0.0
                if not done:
                    if worker_pause_requested():
                        renew_lane_leases()
                        session.commit()
                        continue
                    stalled_item_ids = stalled_transfer_future_item_ids(
                        session, [entry[0] for entry in futures.values()]
                    )
                    if stalled_item_ids:
                        event(
                            session,
                            "CONTINUOUS_TRANSFER_PROCESS_RECYCLE_REQUIRED",
                            (
                                "Raiju detected executor-owned transfer(s) without a durable "
                                f"checkpoint for {format_duration(TRANSFER_FUTURE_STALL_SECONDS)}: "
                                + ", ".join(str(item_id) for item_id in stalled_item_ids)
                                + ". The process will restart and recover their multipart checkpoints."
                            ),
                            source_id=source.id,
                            wave_id=anchor.id,
                        )
                        session.commit()
                        # ThreadPoolExecutor cannot interrupt a blocked SDK
                        # call and its context manager would wait forever.
                        # Exit the worker process; the container restart policy
                        # provides the safe cancellation boundary.
                        os._exit(70)
                    ready_count = timing.call('ready_count', _continuous_ready_item_count, session, source.id, utcnow())
                    timing.decision(None, ready_count)
                    allocation = timing.call('capacity', _continuous_raiju_worker_count,
                        session, source, len(futures) + ready_count, int(settings.max_throughput_mbps), settings=settings
                        , details=True
                    )
                    allocation = timing.call('capacity_policy', apply_critical_concurrency, allocation, ready_count)
                    desired_workers = allocation.get("local_target", allocation["target"])
                    timing.sample_occupancy(len(futures), desired_workers)
                    occupied_slots = {entry[2] for entry in futures.values()}
                    free_slots = [slot for slot in range(1, desired_workers + 1)
                                  if slot not in occupied_slots][:max(0, desired_workers - len(futures))]
                    offer_express(executor, allocation, desired_workers, free_slots)
                    if opportunity_until:
                        renew_lane_leases()
                        session.commit()
                        continue
                    occupied_slots = {entry[2] for entry in futures.values()}
                    free_slots = [slot for slot in free_slots if slot not in occupied_slots]
                    # Finish already admitted work at safe boundaries. A
                    # competing source never blocks the initial cohort, and
                    # ordinary work uses the bounded source quantum above.
                    held = timing.call('yield_check', should_yield_cohort, desired_workers)
                    shared = held and share_spare_slots(executor, allocation, desired_workers, ready_count > 0)
                    if shared:
                        held = False
                        occupied = {entry[2] for entry in futures.values()}
                        free_slots = [slot for slot in free_slots if slot not in occupied][
                            :max(0, desired_workers - len(futures))]
                    if held:
                        timing.decision('region_hold' if region_held else 'source_yield' if yielding_to_other_source else 'auth_hold')
                        free_slots = []
                    # Prefer ordinary immediate admission when capacity exists.
                    # Complete the current durable cohort in one bounded claim;
                    # a copy finishing while its siblings start is settled on the
                    # next loop, not used to abort this finite refill.
                    remaining_slots = list(free_slots)
                    original_futures = {future: entry[2] for future, entry in futures.items()}
                    if not free_slots and not held:
                        timing.decision('no_capacity')
                    while remaining_slots:
                        if not settle_ready_before_refill(remaining_slots, original_futures, desired_workers):
                            break
                        replacements = timing.call('claim', claim_continuous_transfer_batch,
                            session, source, settings, task, max_items=len(remaining_slots),
                            availability_cache=availability_cache, risk_bounds_cache=risk_bounds_cache)
                        if not replacements:
                            timing.decision('claim_empty')
                            break
                        rejected = False
                        for index, (slot, item) in enumerate(zip(remaining_slots, replacements)):
                            record_allocation(session.get(TransferDispatchBatch, item.dispatch_batch_id), allocation)
                            occupied_rates = [entry[3] for entry in futures.values()]
                            rate = _continuous_new_stream_rate(total_rate, desired_workers, occupied_rates)
                            if not submit(executor, item, slot, rate, max(desired_workers, len(futures) + 1), shared=shared):
                                timing.decision('submit_rejected')
                                for unstarted in replacements[index + 1:]:
                                    release_transfer_at_checkpoint(unstarted, session.get(ObjectRecord, unstarted.object_id))
                                    unstarted.decision_reason = 'returned because admission changed while filling the bounded cohort'
                                rejected = True
                                break
                        if rejected:
                            break
                        remaining_slots = remaining_slots[len(replacements):]
                    if not held and not shared and not ready_count:
                        refill_other_source(executor, allocation, desired_workers)
                    if not held and not free_slots and active_critical_count() == 0:
                        timing.call('critical_handoff', reserve_critical_handoff)
                    timing.call('lease_renewal', renew_lane_leases)
                    timing.call('refill_commit', session.commit)
                    deferred_housekeeping()
                    continue
                released_slots: list[int] = []
                handoff_starts: list[tuple[int, int]] = []
                for future in done:
                    item_id, wave_id, slot, _rate = futures.pop(future)
                    (guest_timing if item_id in guest_items else timing).completed(future, slot)
                    guest_items.discard(item_id)
                    settle(item_id, future)
                    mark_wave_worker(wave_id, -1)
                    released_slots.append(slot)
                    successor = pending_handoffs.pop(item_id, None)
                    if successor is not None:
                        handoff_starts.append(successor)
                timing.call('lease_renewal', renew_lane_leases)
                commit_settlements()
                finish_express()

                if guest_task is not None and not guest_items and (
                        not futures or worker_pause_requested() or continuous_transfer_drain_requested(session, source.id)
                        or not _continuous_ready_item_count(session, guest_task.wave.source_id, utcnow())):
                    finish_guest()

                # A handoff has already been reserved, but drain mode promises
                # that no new object starts. Return it before its slot is reused.
                if continuous_transfer_drain_requested(session, source.id):
                    finalizer.drain()
                    timing.decision('drain')
                    _return_unstarted_queue_items(
                        session,
                        [session.get(TransferQueueItem, successor_id)
                         for successor_id, _slot in handoff_starts
                         if session.get(TransferQueueItem, successor_id)],
                        "returned because the operator requested a transfer drain",
                    )
                    if futures:
                        session.commit()
                        continue
                    task.state, task.worker_id, task.lease_expires_at = TaskState.PAUSED, None, None
                    task.error = "Paused: continuous transfer drain completed"
                    event(session, "CONTINUOUS_TRANSFER_DRAIN_COMPLETED",
                          "Raiju drained active transfers at safe object boundaries; no new object was admitted.",
                          source_id=source.id, wave_id=anchor.id)
                    complete_project_transfer_drain_if_idle(session, source.migration_project_id)
                    session.commit()
                    return

                # All active transfer functions observe SIGTERM only at a
                # safe object/part checkpoint.  Until they settle, retain
                # their leases; afterwards return this dispatch task to the
                # durable queue without admitting replacement work.
                if worker_pause_requested():
                    finalizer.drain()
                    timing.decision('shutdown')
                    _return_unstarted_queue_items(
                        session,
                        [session.get(TransferQueueItem, successor_id)
                         for successor_id, _slot in handoff_starts + list(pending_handoffs.values())
                         if session.get(TransferQueueItem, successor_id)],
                        "Raiju graceful shutdown before reserved handoff",
                    )
                    pending_handoffs.clear()
                    session.commit()
                    if futures:
                        continue
                    task.state, task.worker_id, task.lease_expires_at = TaskState.READY, None, None
                    task.attempts = max(0, int(task.attempts or 0) - 1)
                    task.available_at = utcnow()
                    task.error = "Raiju graceful shutdown; durable checkpoints preserved"
                    event(
                        session,
                        "CONTINUOUS_TRANSFER_GRACEFUL_SHUTDOWN",
                        "Raiju stopped after durable object/part boundaries; no new transfer was admitted.",
                        source_id=source.id,
                        wave_id=anchor.id,
                    )
                    session.commit()
                    return

                # Re-evaluate Raiju capacity after every completed object.
                # Existing streams retain their budget; only the remainder of
                # the configured link is allocated to newly admitted slots.
                # That makes expansion safe without interrupting an object or
                # a multipart part already in progress.
                ready_count = timing.call('ready_count', _continuous_ready_item_count, session, source.id, utcnow())
                timing.decision(None, ready_count)
                allocation = timing.call('capacity', _continuous_raiju_worker_count,
                    session, source, len(futures) + ready_count, int(settings.max_throughput_mbps), settings=settings
                    , details=True
                )
                allocation = timing.call('capacity_policy', apply_critical_concurrency, allocation, ready_count)
                desired_workers = allocation.get("local_target", allocation["target"])
                timing.sample_occupancy(len(futures), desired_workers)
                shared = False
                offer_express(executor, allocation, desired_workers, released_slots, released=True,
                              reserved={slot for _, slot in handoff_starts})
                if opportunity_until and not handoff_starts:
                    session.commit()
                    continue
                occupied = {entry[2] for entry in futures.values()}
                released_slots = [slot for slot in released_slots if slot not in occupied]
                if timing.call('yield_check', should_yield_cohort, desired_workers):
                    unstarted = [item for successor_id, _slot in handoff_starts
                                 if (item := session.get(TransferQueueItem, successor_id)) is not None]
                    if region_held:
                        for item in unstarted:
                            release_transfer_at_checkpoint(item, session.get(ObjectRecord, item.object_id))
                            item.decision_reason = 'Regional alignment lost before reserved handoff'
                    else:
                        _return_unstarted_queue_items(session, unstarted,
                            "Unstarted reservation returned for global source handoff")
                    handoff_starts.clear()
                    shared = share_spare_slots(executor, allocation, desired_workers, ready_count > 0)
                    if not shared:
                        timing.decision('region_hold' if region_held else 'source_yield' if yielding_to_other_source else 'auth_hold')
                        session.commit()
                        continue
                    occupied = {entry[2] for entry in futures.values()}
                    released_slots = [slot for slot in released_slots if slot not in occupied]
                # A reserved critical successor owns the selected normal
                # Raiju's newly released slot. Start it first; this is the
                # actual handoff rather than an advisory preemption event.
                occupied_handoff_slots: set[int] = set()
                for successor_id, slot in handoff_starts:
                    successor = session.get(TransferQueueItem, successor_id)
                    if successor is None or successor.state != TransferQueueState.LEASED:
                        continue
                    batch = session.get(TransferDispatchBatch, successor.dispatch_batch_id)
                    record_allocation(batch, {**allocation, "target": max(desired_workers, len(futures) + 1)})
                    occupied_rates = [entry[3] for entry in futures.values()]
                    rate = _continuous_new_stream_rate(total_rate, desired_workers, occupied_rates)
                    if not submit(executor, successor, slot, rate, max(desired_workers, len(futures) + 1)):
                        continue
                    occupied_handoff_slots.add(slot)
                    event(
                        session,
                        "CONTINUOUS_TRANSFER_COOPERATIVE_PREEMPTION_EXECUTED",
                        f"Raiju slot {slot} accepted reserved critical item {successor.id} after safe object boundary.",
                        source_id=source.id,
                        wave_id=successor.wave_id,
                    )
                free_slots = [slot for slot in released_slots if slot not in occupied_handoff_slots] + [
                    slot for slot in range(1, RAIJU_MAX_WORKERS + 1)
                    if slot not in {entry[2] for entry in futures.values()} and slot not in released_slots
                ]
                starts = min(len(free_slots), max(0, desired_workers - len(futures)), ready_count)
                if not starts:
                    timing.decision('no_ready' if not ready_count else 'no_capacity')
                # Settle existing completions before claiming a bounded cohort,
                # then fill that cohort even if one fast copy finishes while its
                # siblings are starting. Otherwise a small object can finish before
                # every subsequent claim and keep the lane at one occupied slot.
                remaining_slots = free_slots[:starts]
                original_futures = {future: entry[2] for future, entry in futures.items()}
                while remaining_slots:
                    if not settle_ready_before_refill(remaining_slots, original_futures, desired_workers):
                        break
                    replacements = timing.call('claim', claim_continuous_transfer_batch,
                        session, source, settings, task, max_items=len(remaining_slots),
                        availability_cache=availability_cache, risk_bounds_cache=risk_bounds_cache)
                    if not replacements:
                        timing.decision('claim_empty')
                        break
                    rejected = False
                    for index, (slot, item) in enumerate(zip(remaining_slots, replacements)):
                        batch = session.get(TransferDispatchBatch, item.dispatch_batch_id)
                        record_allocation(batch, allocation)
                        remaining_starts = max(1, len(remaining_slots) - index)
                        occupied_rates = [entry[3] for entry in futures.values()]
                        rate = _continuous_new_stream_rate(
                            total_rate, desired_workers, occupied_rates, remaining_starts
                        )
                        if not submit(executor, item, slot, rate, desired_workers, shared=shared):
                            timing.decision('submit_rejected')
                            for unstarted in replacements[index + 1:]:
                                release_transfer_at_checkpoint(unstarted, session.get(ObjectRecord, unstarted.object_id))
                                unstarted.decision_reason = 'returned because admission changed while filling the bounded cohort'
                            rejected = True
                            break
                    if rejected:
                        break
                    remaining_slots = remaining_slots[len(replacements):]
                if not ready_count and not yielding_to_other_source:
                    refill_other_source(executor, allocation, desired_workers)
                timing.call('refill_commit', session.commit)
                deferred_housekeeping()
            except Exception as exc:
                if not retry_cycle(exc, previous_failures) or before != (
                        tuple(futures), tuple(reservations), tuple(pending_handoffs), guest_task, express_task):
                    raise
                session.rollback()
                failures = previous_failures + 1
                risk_bounds_cache.entries.clear()
                risk_bounds_cache.exact_entries.clear()
                availability_cache = DispatchPriorityWindow()
                guest_cache = DispatchPriorityWindow() if guest_task is not None else None
                print('RAIJU_DISPATCH_RETRY', failures, flush=True)
                _worker_shutdown_requested.wait(.1 * 2 ** (failures - 1))
        finish_guest()
    for wave_id in list(active_wave_counts):
        wave = session.get(Wave, wave_id)
        if wave:
            wave.active_transfer_workers = 0
    if region_held:
        task.state, task.worker_id, task.lease_expires_at = TaskState.READY, None, None
        task.attempts = max(0, int(task.attempts or 0) - 1)
        task.error = 'Região do bucket e perfil da conexão não estão alinhados.'
        event(session, 'CONTINUOUS_TRANSFER_REGION_HELD',
              'Transferências iniciadas concluídas; reservas não iniciadas devolvidas por desalinhamento regional.',
              source_id=source.id, wave_id=anchor.id)
        session.commit()
        return
    reconcile_continuous_source_waves(session, source)
    refresh_transfer_queue_priorities(session, source.id, now=_continuous_source_now(source), availability_cache=availability_cache)
    session.commit()
    # Mark this dispatch cycle complete *before* asking Raikou for the next
    # one; a new durable task is then immediately eligible if backlog exists.
    succeed(session, task)
    queued = ensure_transfer_task(session, anchor, settings)
    # A short source may drain completely before its turn expires.
    # A guest may have drained the competitor during this cycle. A past
    # yield is not evidence that another dispatcher still has work.
    handoff = cycle_dispatched_items > 0 and (
        queued or global_lane_has_competing_ready_item(session, source.id)
    )
    session.commit()
    if handoff:
        timing.mark_handoff()
    # Re-enter through the maintenance guard and the normal global selector.
    # If the competitor disappeared or a retry is not due, an empty claim
    # restores the idle delay rather than polling continuously.
    return handoff


def deep_audit_pause_requested(task_id: int) -> bool:
    """Read the operator control in a fresh transaction at an audit boundary."""
    with SessionLocal() as control_session:
        settings = runtime_settings(control_session)
        state = control_session.scalar(select(Task.state).where(Task.id == task_id))
        return bool(settings.deep_audit_queue_paused) or state != TaskState.RUNNING


def verify_wave(session, task: Task) -> None:
    """Read OCI objects and compare them to the SHA-256 evidence from S3."""
    wave = session.get(Wave, task.wave_id)
    source = wave.source
    runtime = read_oci_runtime_config()
    signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
    oci_client = object_storage_client(signer)
    namespace, _ = resolve_object_storage_namespace(signer, runtime, client=oci_client)
    objects = list(session.scalars(select(ObjectRecord).where(
        ObjectRecord.wave_id == wave.id, ObjectRecord.state == ObjectState.TRANSFERRED
    ).order_by(ObjectRecord.id)))
    failed = 0
    for obj in objects:
        if deep_audit_pause_requested(task.id):
            raise DeepAuditQueuePaused("Deep audit queue paused by operator")
        if worker_pause_requested():
            raise GracefulWorkerShutdown(
                "Raikou shutdown requested before the next Deep Audit object"
            )
        multipart_evidence = json.loads(obj.multipart_parts_json or "{}")
        has_multipart_evidence = obj.checksum_algorithm == "SHA256_MULTIPART_PARTS" and bool(multipart_evidence)
        if not obj.source_checksum and not has_multipart_evidence:
            obj.integrity_error, obj.state = "SHA-256 source evidence is missing after transfer", ObjectState.FAILED
            obj.audit_progress_at, obj.audit_rate_mbps = utcnow(), 0
            session.commit()
            failed += 1
            continue
        try:
            destination_body = oci_client.get_object(
                namespace, source.destination_bucket, object_destination_key(obj)
            ).data.raw
            destination_digest = hashlib.sha256()
            obj.audit_started_at, obj.audit_progress_bytes = utcnow(), 0
            obj.audit_progress_at, obj.audit_rate_mbps = utcnow(), 0
            session.commit()
            progress, baseline, baseline_at, last_persist, persisted_once = 0, 0, time.monotonic(), time.monotonic(), False
            part_digests: list[bytes] = []
            part_size = int(obj.multipart_part_size or DEFAULT_MULTIPART_PART_SIZE)
            parts_total = (obj.size_bytes + part_size - 1) // part_size if has_multipart_evidence else 1
            for part_number in range(1, parts_total + 1):
                digest = hashlib.sha256()
                remaining = expected_part_size(obj.size_bytes, part_number, part_size) if has_multipart_evidence else obj.size_bytes
                while remaining:
                    if deep_audit_pause_requested(task.id):
                        raise DeepAuditQueuePaused("Deep audit queue paused by operator")
                    if worker_pause_requested():
                        raise GracefulWorkerShutdown(
                            "Raikou shutdown requested at a Deep Audit read boundary"
                        )
                    chunk = destination_body.read(min(COPY_CHUNK_SIZE, remaining))
                    if not chunk:
                        raise RuntimeError("OCI object ended early during audit")
                    destination_digest.update(chunk)
                    digest.update(chunk)
                    remaining -= len(chunk)
                    progress += len(chunk)
                    now = time.monotonic()
                    if not persisted_once or now - last_persist >= 2:
                        obj.audit_progress_bytes, obj.audit_progress_at = progress, utcnow()
                        if persisted_once:
                            elapsed = max(now - baseline_at, 0.001)
                            obj.audit_rate_mbps = round(((progress - baseline) * 8) / elapsed / 1_000_000, 2)
                        session.commit()
                        baseline, baseline_at, last_persist, persisted_once = progress, now, now, True
                if has_multipart_evidence:
                    part_digests.append(digest.digest())
            obj.destination_checksum = destination_digest.hexdigest() if obj.source_checksum else base64.b64encode(hashlib.sha256(b"".join(part_digests)).digest()).decode("ascii")
        except GracefulWorkerShutdown:
            # The object remains TRANSFERRED and is safely reread from its
            # beginning after restart; completed objects stay VERIFIED.
            obj.audit_progress_at, obj.audit_rate_mbps = utcnow(), 0
            session.commit()
            raise
        except Exception as error:
            obj.integrity_error, obj.state = f"Unable to read OCI destination: {safe_worker_error_summary(error)}", ObjectState.FAILED
            obj.audit_progress_at, obj.audit_rate_mbps = utcnow(), 0
            session.commit()
            failed += 1
            continue
        if (has_multipart_evidence and not multipart_audit_matches(multipart_evidence, part_digests)) or (obj.source_checksum and obj.source_checksum != obj.destination_checksum):
            obj.integrity_error, obj.state = "SHA-256 source/destination mismatch", ObjectState.FAILED
            failed += 1
        else:
            obj.integrity_error, obj.integrity_verified_at, obj.state = None, utcnow(), ObjectState.VERIFIED
        obj.audit_progress_bytes, obj.audit_progress_at, obj.audit_rate_mbps = obj.size_bytes, utcnow(), 0
        session.commit()
    remaining = session.scalar(select(func.count(ObjectRecord.id)).where(
        ObjectRecord.wave_id == wave.id, ObjectRecord.state != ObjectState.VERIFIED
    )) or 0
    wave.status = "VERIFIED" if not remaining else "VERIFICATION_FAILED"
    event(session, "INTEGRITY_VERIFICATION_COMPLETED", f"Operator-requested integrity verification completed; {remaining} object(s) failed or remain pending", source_id=source.id, wave_id=wave.id)
    succeed(session, task)


def task_kinds_for_role(role: str) -> frozenset[str] | None:
    if role == "raikou-shin":
        # The controller plans and releases durable work but never owns a
        # long-running task. This prevents a deep audit from blocking restore
        # submissions or polling.
        return frozenset()
    if role == "raikou-sei":
        return RAIKOU_RESTORE_TASK_KINDS
    if role == "raikou-kai":
        return RAIKOU_AUDIT_TASK_KINDS
    if role == "raikou-ko":
        return frozenset()
    if role in {"transfer", "raiju"}:
        return TRANSFER_TASK_KINDS
    if role == "all":
        return None
    raise RuntimeError(
        "RAIJIN_WORKER_ROLE must be raikou-shin, raikou-sei, "
        "raikou-ko, raikou-kai, raiju/transfer, or all"
    )


def release_dynamic_restore_horizon(session,settings,*,maintenance_checkpoint=None):
    """Controller-only commits per source, never inside a caller's mutation.

    Global capacity is revalidated in every source transaction. The original
    project grants remain a ceiling for this pass; same-source configurations
    still share their projection and slots. No provider call is made here.
    """
    from app import main as domain
    if session.new or session.dirty or session.deleted:
        raise RuntimeError('Restore release requires a clean controller boundary')
    def serialize():
        if session.get_bind().dialect.name=='postgresql':
            # Distinct two-int advisory namespace, unrelated to Root/source
            # fences. A competing pass donates this opportunity, never waits
            # indefinitely while retaining its maintenance operation.
            return bool(session.scalar(text('SELECT pg_try_advisory_xact_lock(824119, 1)')))
        return True
    try:
        if not serialize():
            session.rollback()
            return 0
        identities=list(session.scalars(select(DynamicPipelineRun.source_id).where(
            DynamicPipelineRun.scheduled_restores.is_(True),
            DynamicPipelineRun.status.not_in(('COMPLETED','HISTORICAL')))
            .distinct().order_by(DynamicPipelineRun.source_id)))
        limits={identity:int(item['grant']) for identity,item in
            domain.project_restore_admission_allocations(session,settings).items()}
        session.commit()
        released=0
        for identity in identities:
            if maintenance_checkpoint:maintenance_checkpoint()
            # Re-read settings, source/run status and global occupancy after
            # the previous source is durable. No source fence crosses units.
            session.expire_all()
            if not serialize():
                session.rollback()
                return released
            settings=domain.runtime_settings(session)
            released+=_release_dynamic_restore_horizon(session,settings,
                _source_id=identity,_project_limits=limits)
            session.commit()
        return released
    except Exception:
        session.rollback()
        raise


def _controller_source(session, identity):
    """Revalidate an enumerated identity; no source fence is removed here."""
    return session.scalar(select(Source).outerjoin(
        MigrationProject, Source.migration_project_id == MigrationProject.id
    ).where(Source.id == identity, Source.archived_at.is_(None),
        or_(MigrationProject.id.is_(None), MigrationProject.status != 'PAUSED'))
        .execution_options(populate_existing=True))


def reconcile_controller_sources(session, *, maintenance_checkpoint=None):
    """Commit each source's lifecycle before another source can inherit locks.

    This is controller orchestration only. Domain helpers retain their caller's
    transaction; a failing source rolls back, while prior committed sources
    remain durable. Enumeration and no-op paths also end their transactions.
    """
    try:
        identities = list(session.scalars(select(Source.id).outerjoin(
            MigrationProject, Source.migration_project_id == MigrationProject.id
        ).where(Source.archived_at.is_(None),
            or_(MigrationProject.id.is_(None), MigrationProject.status != 'PAUSED'))
            .order_by(Source.id)))
        session.commit()
        for identity in identities:
            if maintenance_checkpoint:maintenance_checkpoint()
            session.expire_all()
            source = _controller_source(session, identity)
            if source is not None:
                reconcile_continuous_source_waves(session, source)
                refresh_pipeline_lifecycles(session, source)
            session.commit()
    except Exception:
        session.rollback()
        raise


def _replan_sample(records, finished):
    if not records:
        return {}
    first = records[0]
    return {
        'evidence_at': first['captured_at'].isoformat(),
        'snapshot_ms': round((first['publication_started'] - first.get('read_started', first['started'])) * 1000, 3),
        'history_age_ms': round((finished - first['started']) * 1000, 3),
        'reused_profiles': first.get('reused_profiles', False),
        'reused_waves': first.get('reused_waves', 0),
        'publication_ms': round((finished - first['publication_started']) * 1000, 3),
        'calendar_only': first.get('calendar_only', False),
    }


def replan_controller_sources(session, *, maintenance_checkpoint=None):
    """Source-local forecast transactions; settings/admission are reread.

    Global restore admission remains in its separately serialized release
    stage. This changes no submitted AWS work and adds no domain commits.
    """
    try:
        identities = list(session.scalars(select(DynamicPipelineRun.source_id).where(
            DynamicPipelineRun.scheduled_restores.is_(True),
            DynamicPipelineRun.status.not_in(('COMPLETED', 'HISTORICAL')),
            select(Wave.id).where(Wave.pipeline_run_id == DynamicPipelineRun.id,
                Wave.status.in_(REPLAN_ACTIVE_WAVE_STATES)).exists())
            .distinct().order_by(DynamicPipelineRun.source_id)))
        session.commit()
        changed = 0
        for identity in identities:
            if maintenance_checkpoint:maintenance_checkpoint()
            unit_started = time.monotonic()
            session.info.pop('replan_evidence', None)
            session.expire_all()
            timing_enabled = False
            source_changed = 0
            if _controller_source(session, identity) is not None:
                settings = runtime_settings(session)
                timing_enabled = bool(getattr(settings, 'raiju_transfer_timing_enabled', False))
                planning_started = time.monotonic() if timing_enabled else None
                try:
                    source_changed = replan_dynamic_pipeline(session, settings, _source_id=identity)
                    session.flush()
                    for evidence in session.info.get('replan_evidence', ()):
                        _ensure_replan_evidence_fresh(evidence)
                except (DynamicReplanEvidenceChanged, DBAPIError) as error:
                    if isinstance(error, DBAPIError) and not (
                            session.info.get('replan_evidence')
                            and getattr(error.orig, 'sqlstate', None) == '57014'
                            and 'statement timeout' in str(error.orig).lower()):
                        raise
                    # A later controller cycle reads fresh evidence. Never
                    # publish a partial forecast for this source.
                    rollback_started = time.monotonic() if timing_enabled else None
                    session.rollback()
                    records = session.info.pop('replan_evidence', ())
                    if timing_enabled:
                        finished = time.monotonic()
                        emit_replan_timing({'protocol': 1, 'source_id': identity,
                            'outcome': 'deferred',
                            'reason': ('publication_timeout' if isinstance(error, DBAPIError)
                                       else getattr(error, 'reason', 'evidence_changed')),
                            **_replan_sample(records, finished),
                            'unit_ms': round((finished - unit_started) * 1000, 3),
                            'planning_ms': round((rollback_started - planning_started) * 1000, 3),
                            'rollback_ms': round((finished - rollback_started) * 1000, 3)})
                    continue
            commit_started = time.monotonic() if timing_enabled else None
            session.commit()
            evidence_records = session.info.pop('replan_evidence', ())
            changed += source_changed
            if timing_enabled:
                finished = time.monotonic()
                emit_replan_timing({'protocol': 1, 'source_id': identity, 'outcome': 'committed',
                    'unit_ms': round((finished - unit_started) * 1000, 3),
                    'planning_ms': round((commit_started - planning_started) * 1000, 3),
                    'commit_ms': round((finished - commit_started) * 1000, 3),
                    'changed': source_changed,
                    **_replan_sample(evidence_records, finished)})
        return changed
    except Exception:
        session.rollback()
        session.info.pop('replan_evidence', None)
        raise


def worker_loop_sleep_seconds(role: str = WORKER_ROLE) -> float:
    """Use a stable idle cadence for the production workers."""
    return 5.0


@maintenance.guarded_worker
def run_once(role: str = WORKER_ROLE) -> bool | None:
    with SessionLocal() as session:
        if role in {'controller', 'raikou-shin', 'all'}:
            session.info['forecast_cache'] = forecast_cache.history
        database_activity.mark(session,role,'reconcile')
        settings = runtime_settings(session)
        allowed_task_kinds = task_kinds_for_role(role)
        if settings.deep_audit_queue_paused and allowed_task_kinds is not None:
            allowed_task_kinds = frozenset(kind for kind in allowed_task_kinds if kind != "VERIFY_WAVE")
        if role in {"transfer", "raiju", "all"}:
            reconciled = sum(
                reconcile_completed_continuous_item_leases(session, source)
                for source in session.scalars(select(Source).outerjoin(
                    MigrationProject, Source.migration_project_id == MigrationProject.id
                ).where(Source.archived_at.is_(None), or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED")))
            )
            if reconciled:
                session.commit()
        if role in RAIKOU_CONTROLLER_ROLES:
            def controller_checkpoint():
                if maintenance.checkpoint_requested(session):
                    raise maintenance.WorkerCheckpoint('Controlador retido após unidade confirmada.')
            controller_checkpoint()
            # Sources archived by an earlier release can still have READY
            # polling tasks. Reconcile them before any planner/claim action.
            if reconcile_archived_source_work(session):
                session.commit()
            recover_maintenance_restore_polls(session)
            session.commit()
            recover_aws_auth_restore_polls(session)
            session.commit()
            from app import restore_recovery
            restore_recovery.recover(session)
            session.commit()
            recover_legacy_namespace_configuration_failures(session)
            if quarantine_legacy_permanent_transfer_failures(session):
                session.commit()
            # A source can have no queued dispatcher precisely because its
            # final remaining object is an expired lease. Sweep that durable
            # state before the planner so it cannot keep the lane blocked.
            if recover_expired_continuous_lane_leases(session, settings):
                session.commit()
            # Reconcile all non-archived sources even when their continuous
            # lane has become idle.  Besides keeping wave state derived from
            # object truth, this backfills the durable recovered-failure
            # evidence for a completed wave whose last transfer task failed
            # before a later task delivered every object successfully.
            reconcile_controller_sources(session,maintenance_checkpoint=controller_checkpoint)
            controller_checkpoint()
            refresh_due_global_aws_pricing(session)
            session.commit()
            controller_checkpoint()
            database_activity.mark(session,role,'replan')
            replan_controller_sources(session,maintenance_checkpoint=controller_checkpoint)
            controller_checkpoint()
            from app import express_discovery
            try:
                with session.begin_nested():
                    express_discovery.tick(session, utcnow())
                session.commit()
            except Exception as exc:
                session.rollback()
                print(f'P0 discovery scheduling: {safe_worker_error_summary(exc)}', flush=True)
            controller_checkpoint()
            database_activity.mark(session,role,'materialize')
            from app import express_import, express_import_sequence, materialization_guard
            run_ids = list(session.scalars(select(DynamicPipelineRun.id).join(Source).outerjoin(
                MigrationProject, Source.migration_project_id == MigrationProject.id
            ).where(
                DynamicPipelineRun.scheduled_restores.is_(True),
                DynamicPipelineRun.status.not_in(["COMPLETED", "HISTORICAL", "NEEDS_ATTENTION"]),
                or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED"),
            ).order_by(DynamicPipelineRun.source_id,
                wave_configurations.ordering.rank(DynamicPipelineRun.__table__),DynamicPipelineRun.id)))
            session.commit()
            for run_id in run_ids:
                def pack():
                    session.expire_all()
                    run = session.get(DynamicPipelineRun, run_id)
                    if not run or not run.scheduled_restores:
                        return False
                    current = runtime_settings(session)
                    if run.planner_version == express_import.PLANNER:
                        express_import_sequence.advance(session, run, current)
                        return False
                    if not wave_configurations.admit_run(session, run) or not run.scheduled_restores:
                        return False
                    if not import_pipeline_run(run):
                        if not session.scalar(select(Wave.id).where(
                            Wave.pipeline_run_id == run.id
                        ).limit(1)):
                            start_message = f"Dynamic pipeline run {run.id} started materializing its initial horizon."
                            if not session.scalar(select(Event.id).where(
                                Event.source_id == run.source_id,
                                Event.kind == "DYNAMIC_PIPELINE_MATERIALIZATION_STARTED",
                                Event.message == start_message,
                            ).limit(1)):
                                record_event(session, "DYNAMIC_PIPELINE_MATERIALIZATION_STARTED",
                                             start_message,
                                             source_id=run.source_id)
                    return bool(materialize_dynamic_pipeline_horizon(
                        session, current, run, max_new_waves=1))

                for _ in range(CONTINUOUS_PIPELINE_MAX_WAVE_HORIZON):
                    controller_checkpoint()
                    if not materialization_guard.run_unit(session, run_id, controller_checkpoint, pack):
                        break
            database_activity.mark(session,role,'restore-release')
            controller_checkpoint()
            release_dynamic_restore_horizon(session, settings,maintenance_checkpoint=controller_checkpoint)
            # A completed restore may have been held behind an earlier
            # transfer at the exact moment its polling task finished.
            # Revisit durable RESTORED waves on every governance cycle so
            # the next one advances as soon as the lane is free.
            database_activity.mark(session,role,'transfer-release')
            controller_checkpoint()
            full_pages = []
            reconcile_restored_transfer_lane(session, settings, full_pages=full_pages)
            session.commit()
            refill_transfer_pages(session, full_pages, controller_checkpoint)
        if role in RAIKOU_DISCOVERY_ROLES:
            from app import aws_permission_worker
            if aws_permission_worker.run_one(session):
                return
        database_activity.mark(session,role,'discovery')
        # Discovery has its own consumer in the split topology. If it was
        # interrupted while a page was running, its durable checkpoint is
        # already committed. Make the source eligible again instead of leaving
        # it permanently stuck in DISCOVERING. The unfinished active slice is
        # intentionally not added to elapsed time because a power loss makes
        # its exact end unknowable.
        interrupted = list(session.scalars(select(Source).outerjoin(
            MigrationProject, Source.migration_project_id == MigrationProject.id
        ).where(Source.status == "DISCOVERING", or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED")))) if role in RAIKOU_DISCOVERY_ROLES else []
        for pending_source in interrupted:
            pending_source.status = "DISCOVERY_QUEUED"
            pending_source.discovery_started_at = None
            pending_job = session.scalar(select(DiscoveryJob).where(
                DiscoveryJob.source_id == pending_source.id,
                DiscoveryJob.state == TaskState.RUNNING,
            ).order_by(DiscoveryJob.id.desc()).limit(1))
            if pending_job:
                pending_job.state, pending_job.worker_id, pending_job.lease_expires_at = TaskState.READY, None, None
                pending_job.available_at = utcnow()
            else:
                session.add(DiscoveryJob(source_id=pending_source.id))
            event(session, "DISCOVERY_RECOVERED", "Discovery worker interruption recovered from durable page checkpoint", source_id=pending_source.id)
        if interrupted:
            session.commit()
        # Upgrade compatibility: sources queued by releases before the
        # discovery queue existed become visible jobs on the next worker loop.
        legacy_queued = list(session.scalars(select(Source).outerjoin(
            MigrationProject, Source.migration_project_id == MigrationProject.id
        ).where(Source.status == "DISCOVERY_QUEUED", or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED")))) if role in RAIKOU_DISCOVERY_ROLES else []
        for queued_source in legacy_queued:
            exists = session.scalar(select(DiscoveryJob.id).where(
                DiscoveryJob.source_id == queued_source.id,
                DiscoveryJob.state.in_([TaskState.READY, TaskState.RUNNING]),
            ).limit(1))
            if not exists:
                session.add(DiscoveryJob(source_id=queued_source.id))
        if legacy_queued:
            session.commit()
        discovery_job = claim_discovery_job(session, settings.task_lease_seconds) if role in RAIKOU_DISCOVERY_ROLES else None
        if discovery_job:
            source = session.get(Source, discovery_job.source_id)
            from app import discovery_dispatch
            if discovery_dispatch.run_scoped(session, settings, source, discovery_job):
                return
            is_tiering_enrichment = discovery_job.mode == "INTELLIGENT_TIERING_ARCHIVE_PROBE"
            if source and aws_auth_blocker.is_blocked(session, source):
                try:
                    ensure_discovery_job_active(session, discovery_job, lock=True)
                    hold_discovery_for_aws_auth(session, source, discovery_job, is_tiering_enrichment)
                except DiscoveryJobCancelled:
                    session.rollback()
                return
            if not source or (not is_tiering_enrichment and source.status != "DISCOVERY_QUEUED"):
                try:
                    ensure_discovery_job_active(session, discovery_job, lock=True)
                except DiscoveryJobCancelled:
                    return
                discovery_job.state, discovery_job.error, discovery_job.lease_expires_at, discovery_job.completed_at = TaskState.FAILED, discovery_dispatch.INELIGIBLE, None, utcnow()
                session.commit()
                return
            try:
                discovery_dispatch.run_inventory(session, source, settings, discovery_job,
                    listing=discover, manifest=import_s3_inventory_manifest,
                    tiering=enrich_intelligent_tiering_archive_status)
            except DiscoveryMaintenancePause:
                session.rollback()
                return
            except DiscoveryJobCancelled:
                # The API owns the durable CANCELLED state; never overwrite it
                # with a stale RUNNING ORM object or a false FAILED result.
                session.rollback()
                return
            except Exception as error:
                try:
                    ensure_discovery_job_active(session, discovery_job, lock=True)
                except DiscoveryJobCancelled:
                    return
                if aws_auth_blocker.record_failure(session, source, error) or (
                        isinstance(error, aws_auth_blocker.AwsAuthBlocked) and aws_auth_blocker.is_blocked(session, source)):
                    hold_discovery_for_aws_auth(session, source, discovery_job, is_tiering_enrichment)
                    return
                if is_tiering_enrichment:
                    discovery_job.state, discovery_job.error = TaskState.FAILED, actionable_aws_error_summary(error)
                    discovery_job.lease_expires_at, discovery_job.completed_at = None, utcnow()
                    event(
                        session, "INTELLIGENT_TIERING_ARCHIVE_PROBE_FAILED",
                        discovery_job.error,
                        source_id=source.id,
                    )
                    session.commit()
                    return
                finished_at = utcnow()
                if source.discovery_started_at:
                    source.discovery_elapsed_seconds = float(source.discovery_elapsed_seconds or 0) + max(0, (finished_at - source.discovery_started_at).total_seconds())
                source.discovery_started_at = None
                source.status, source.discovery_error = "DISCOVERY_FAILED", safe_worker_error_summary(error)
                discovery_job.state, discovery_job.error, discovery_job.lease_expires_at, discovery_job.completed_at = TaskState.FAILED, source.discovery_error, None, finished_at
                event(session, "DISCOVERY_FAILED", source.discovery_error, source_id=source.id); session.commit()
            return
        database_activity.mark(session,role,'task')
        if role == 'raikou-shin':
            controller_checkpoint()
            return
        task = claim_task(session, settings.task_lease_seconds, allowed_task_kinds)
        if not task:
            return
        try:
            if task.kind in PREPARATION_KINDS: submit_restore(session, task, settings)
            elif task.kind == "POLL_RESTORE": poll_restore(session, task, settings)
            elif task.kind == "TRANSFER_CONTINUOUS": return transfer_continuous(session, task, settings)
            elif task.kind == "VERIFY_WAVE":
                # A full destination reread can run for many hours. Keep its
                # durable ownership current just as restore polling does, so a
                # healthy Raikou never looks abandoned or becomes eligible for
                # a duplicate operator recovery while it is still auditing.
                with task_lease_heartbeat(task.id, settings.task_lease_seconds):
                    verify_wave(session, task)
            else: raise RuntimeError(f"Unsupported real worker task {task.kind}")
        except RestorePollMaintenancePause:
            # Claim ownership can change while the worker is yielding. Never
            # overwrite an operator pause, cancellation, or a different owner.
            release_poll_for_maintenance(session,task.id,task.wave_id)
        except SubmissionHeld as error:
            import sys
            release_submission_held(session, task, sys.modules[__name__], error)
        except DeepAuditQueuePaused:
            # The API transaction already made this task PAUSED. Roll back the
            # worker's stale object/session state instead of retrying it.
            session.rollback()
        except GracefulWorkerShutdown as error:
            if task.kind in RAIKOU_RESTORE_TASK_KINDS:
                session.rollback()
            release_task_for_graceful_shutdown(session, task, str(error))
        except Exception as error:
            # A failed SQL statement must not poison the retry transaction or
            # roll back any previously committed restore preparation checkpoint.
            if task.kind in RAIKOU_RESTORE_TASK_KINDS:
                session.rollback()
            disposition, summary = classify_task_error(error)
            if task.kind != 'TRANSFER_CONTINUOUS':
                aws_auth_blocker.record_failure(session, task.wave.source, error)
            if (isinstance(error, aws_auth_blocker.AwsAuthBlocked) or aws_auth_blocker.fatal_error(error)) and aws_auth_blocker.is_blocked(session, task.wave.source):
                hold_task_for_aws_auth(session, task)
                return
            if disposition == "retry":
                retry(session, task, summary)
            else:
                fail_permanently(session, task, summary)


def hold_discovery_for_aws_auth(session, source, job, is_tiering_enrichment):
    # Both callers already locked/validated the job in this transaction.
    # Do not open another engine transaction after recording the block: with
    # SQLite's shared in-memory connection its close could roll that back.
    if not is_tiering_enrichment and job.mode != 'INCREMENTAL_PREFIX':
        if source.discovery_started_at:
            source.discovery_elapsed_seconds = float(source.discovery_elapsed_seconds or 0)+max(
                0, (utcnow()-_utc_timestamp(source.discovery_started_at)).total_seconds())
        source.discovery_started_at = None
        source.status = 'DISCOVERY_QUEUED'
    job.state, job.worker_id, job.lease_expires_at = TaskState.READY, None, None
    job.attempts = max(0, int(job.attempts or 0)-1)
    job.error = 'AWS authentication context blocked; operator validation/unlock required'
    event(session, 'AWS_AUTH_WORK_HELD', 'Discovery held at its durable checkpoint; authentication validation required.', source_id=source.id)
    session.commit()


def hold_task_for_aws_auth(session, task):
    """Keep the existing task/schedule, not an operator pause or a new restore."""
    task.state, task.worker_id, task.lease_expires_at = TaskState.READY, None, None
    task.attempts = max(0, int(task.attempts or 0)-1)
    task.error = 'AWS authentication context blocked; operator validation/unlock required'
    event(session, 'AWS_AUTH_WORK_HELD', f'Task #{task.id} held at its durable checkpoint; authentication validation required.',
          wave_id=task.wave_id)
    session.commit()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, request_worker_shutdown)
    signal.signal(signal.SIGINT, request_worker_shutdown)
    failure_delay = 5
    while not worker_shutdown_requested():
        try:
            handoff = run_once()
            failure_delay = 5
        except Exception as error:
            # A transient database/network failure must not kill the durable
            # service. Task-level errors are persisted by run_once; this is a
            # last-resort guard for failures before a task can be claimed.
            clear_handoff()
            print(f"real worker loop error: {safe_worker_error_summary(error)}", flush=True)
            _worker_shutdown_requested.wait(failure_delay)
            failure_delay = min(60, failure_delay * 2)
            continue
        if handoff is not True:
            clear_handoff()
            _worker_shutdown_requested.wait(worker_loop_sleep_seconds())
    print("real worker stopped gracefully after durable work boundary", flush=True)
