from __future__ import annotations

"""Local control plane for a durable S3-to-OCI migration.

AWS and OCI transfer adapters are deliberately not invoked by API requests.
They are scheduled workers; this keeps configuration, inventory, waves and
leases durable even if a VM is restarted during a long restore.
"""

from datetime import datetime, timedelta, timezone
from enum import Enum
try:  # Keep local validation possible on Oracle Linux Python 3.10 too.
    from enum import StrEnum
except ImportError:  # pragma: no cover - exercised only on Python < 3.11
    class StrEnum(str, Enum):
        pass
from typing import Generator
from collections import deque
from queue import Empty, Full, Queue
from threading import Event as ThreadEvent, Lock, Thread
import asyncio
import os
import csv
import hmac
import io
import json
import base64
import gzip
import hashlib
import math
import re
import shutil
import uuid
import zipfile
import base64
import struct
import time
import secrets
import tempfile
import qrcode
from qrcode.image.svg import SvgPathImage
from pathlib import Path
from cryptography.fernet import Fernet, InvalidToken
from urllib.request import Request, urlopen
from urllib.parse import quote, unquote, urlparse
from urllib.error import HTTPError, URLError

from fastapi import Depends, FastAPI, File, Form, HTTPException, Query, UploadFile, Request as FastAPIRequest
from fastapi.encoders import jsonable_encoder
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import BigInteger, Boolean, DateTime, Float, ForeignKey, Index, Integer, LargeBinary, String, Text, UniqueConstraint, and_, case, create_engine, delete, func, inspect, or_, select, text, update
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, aliased, mapped_column, relationship, sessionmaker

from app.cloud_backends import backend_for
from app.closure_report import build_artifacts, canonical_json, safe_filename, sha256
from app.duration_format import format_duration
from app.oci_iam_preflight import build_iam_preflight
from app.oci_runtime import (
    object_storage_client as build_oci_object_storage_client,
    resolve_object_storage_namespace,
)
from app.runtime_context import RAIJIN_BUILD_REVISION, RAIJIN_SERVICE_VERSION, load_runtime_context
from app.production_migrations import migrate as migrate_production_schema
from app.web_auth import ConsoleRole, PasswordHasher, generate_csrf_token, generate_session_token, hash_opaque_token, load_web_auth_settings, normalize_username, read_password_file, validate_password

RAIJU_MIN_WORKERS = 5
# The continuous lane must stay bounded even when a source contains millions
# of restored objects.  These are intentionally internal implementation
# pages, not operator-facing batch limits: Raikou still dispatches only the
# configured 100/20-object batches.
TRANSFER_LANE_ADMISSION_PAGE_SIZE = 1_000
TRANSFER_LANE_PRIORITY_REFRESH_PAGE_SIZE = 1_000
TRANSFER_LANE_CLAIM_CANDIDATE_PAGE_SIZE = 256
# The wave report is rendered directly in the browser.  Keep its embedded
# lane history bounded: a long-running wave can produce thousands of immutable
# segments, which must not turn a simple operator action into a multi-megabyte
# JSON response.  The aggregate remains complete and the returned records are
# the most recent operational evidence.
WAVE_REPORT_LANE_HISTORY_PAGE_SIZE = 100
# Changing lane accounting changes only mutable forecasts.  Submitted restore
# requests and observed transfer evidence remain immutable.
CONTINUOUS_LANE_FORECAST_VERSION = "v8-lane-capacity"
# Repacking a mutable wave is intentionally slower than transfer telemetry.
# A completed object is evidence, but rebuilding the remaining wave for every
# object makes the durable plan chase short-lived throughput noise.
DYNAMIC_REPACK_MIN_NEW_SAMPLES = 100
DYNAMIC_REPACK_MIN_INTERVAL_SECONDS = 3600
DYNAMIC_FORECAST_MIN_ABSOLUTE_SHIFT_SECONDS = 900
DYNAMIC_FORECAST_MIN_RELATIVE_SHIFT = 0.05
DYNAMIC_SCHEDULE_MIN_SHIFT_SECONDS = 15 * 60
DYNAMIC_SCHEDULE_MIN_RELATIVE_SHIFT = 0.05
# A short host-pressure interval can lower active lane samples without being
# a new capacity contract. Forecasts therefore need two independent ten-minute
# observations before a degraded rate can move mutable future waves.
DYNAMIC_FORECAST_DEGRADED_WINDOW_SECONDS = 10 * 60
DYNAMIC_FORECAST_DEGRADED_MIN_SAMPLES_PER_WINDOW = 3
# Keep durable forecast placement responsive, while preventing the activity
# feed from repeating the same rolling estimate every governance cycle.
DYNAMIC_REFORECAST_EVENT_MIN_INTERVAL_SECONDS = 60 * 60
PLATFORM_STATUS_MAX_AGE_SECONDS = 3 * 60
CONSOLE_PRESENCE_WINDOW_SECONDS = 120
CONSOLE_SESSION_COOKIE = "raijin_session"
CONSOLE_CSRF_COOKIE = "raijin_csrf"
CONSOLE_LOGIN_WINDOW_SECONDS = 15 * 60
CONSOLE_LOGIN_MAX_FAILURES = 10
CONSOLE_LOGIN_SOFT_FAILURES = 5
CONSOLE_LOGIN_SOFT_WINDOW_SECONDS = 60
CONSOLE_AUTH_ALERT_WINDOW_SECONDS = 15 * 60
CONSOLE_AUTH_DENIED_ALERT_THRESHOLD = 5
CONSOLE_AUTH_EVENT_RETENTION_DAYS = 90
CONSOLE_LOGIN_ATTEMPT_RETENTION_DAYS = 30


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def utc_timestamp(value: datetime) -> datetime:
    """Normalize SQLite's naive UTC timestamps and PostgreSQL aware values."""
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def materially_changed_duration(previous: float | int | None,
                                current: float | int | None) -> bool:
    """Ignore forecast noise while retaining meaningful model corrections."""
    prior = max(0.0, float(previous or 0))
    candidate = max(0.0, float(current or 0))
    if prior <= 0 or candidate <= 0:
        return prior != candidate
    threshold = max(
        float(DYNAMIC_FORECAST_MIN_ABSOLUTE_SHIFT_SECONDS),
        prior * DYNAMIC_FORECAST_MIN_RELATIVE_SHIFT,
    )
    return abs(candidate - prior) >= threshold


def materially_changed_schedule(previous: datetime | None, current: datetime | None,
                                duration_seconds: float | int | None = None) -> bool:
    """Publish only a meaningful calendar move for a mutable forecast."""
    if previous is None or current is None:
        return previous != current
    prior = utc_timestamp(previous)
    candidate = utc_timestamp(current)
    threshold = max(
        float(DYNAMIC_SCHEDULE_MIN_SHIFT_SECONDS),
        max(0.0, float(duration_seconds or 0)) * DYNAMIC_SCHEDULE_MIN_RELATIVE_SHIFT,
    )
    return abs((candidate - prior).total_seconds()) >= threshold


def source_scheduler_clock(source: "Source"):
    """Return the source clock used only by migration planning.

    Durable queue leases, retry delays and task availability deliberately keep
    using the real system clock.  Uses the real system clock.
    """
    return cloud_backend.clock()


def restore_availability_poll_delay_seconds(accepted_at: datetime | None, now: datetime,
                                            restore_tier: str, partial_availability: bool = False,
                                            transfer_strategy: str = "AFTER_ALL_RESTORED",
                                            pending_objects: int = 0,
                                            predicted_first_seconds: float | None = None) -> int:
    """Choose a low-cost polling cadence after AWS accepted a restore request.

    Batch execution is polled closely only until its per-object acceptance
    report exists.  Availability then starts at two hours and becomes more
    frequent only near the service window. Once some objects are available,
    an early-transfer source checks every five minutes so it can release the
    next objects promptly. The conservative strategy still waits thirty
    minutes because it cannot transfer before the whole wave is ready.
    """
    if partial_availability:
        if transfer_strategy != "AS_OBJECTS_AVAILABLE":
            return 30 * 60
        # Early release should be responsive without turning a large wave into
        # an expensive HEAD storm. The next interval grows with the remaining
        # set, and falls naturally as objects become available.
        if pending_objects <= 5_000:
            return 5 * 60
        if pending_objects <= 50_000:
            return 10 * 60
        return 30 * 60
    expected_window = {
        "BULK": 48 * 60 * 60,
        "STANDARD": 12 * 60 * 60,
        "EXPEDITED": 30 * 60,
    }.get(str(restore_tier).upper(), 48 * 60 * 60)
    elapsed = max(0, (now - accepted_at).total_seconds()) if accepted_at else 0
    # A learned first-availability forecast belongs to Raijin itself.  It is
    # derived from prior public AWS observations and never from a local test backend
    # test execution profile.  Stay inexpensive early, then enter a six-hour (or
    # 25% of the tier window) safety guard before the predicted first object.
    if predicted_first_seconds and float(predicted_first_seconds) > 0:
        predicted = min(expected_window, max(0.0, float(predicted_first_seconds)))
        guard_seconds = min(6 * 60 * 60, expected_window * 0.25)
        guard_start = max(0.0, predicted - guard_seconds)
        if elapsed < guard_start:
            # Before the safety guard, availability is not expected yet. A
            # twelve-hour checkpoint retains conservative early detection for
            # unexpectedly fast restores without repeatedly HEADing every
            # pending object four times per day. The final pre-guard interval
            # lands exactly at the guard boundary.
            return int(min(12 * 60 * 60, max(30 * 60, guard_start - elapsed)))
        if elapsed < predicted * 0.9:
            return 60 * 60
        return 30 * 60
    if elapsed < expected_window * 0.5:
        return 2 * 60 * 60
    if elapsed < expected_window * 0.75:
        return 60 * 60
    return 30 * 60


def read_secret(path: str) -> str:
    with open(path, "r", encoding="utf-8") as secret_file:
        return secret_file.read().strip()


database_url = os.environ["DATABASE_URL"]
runtime_context = load_runtime_context()
web_auth_settings = load_web_auth_settings()
cloud_backend = backend_for(runtime_context)
password = read_secret(os.environ["POSTGRES_PASSWORD_FILE"])
_mfa_cipher = Fernet(base64.urlsafe_b64encode(hashlib.sha256(
    ("raijin-console-mfa-v1:" + password).encode("utf-8")
).digest()))
_diagnostic_par_cipher = Fernet(base64.urlsafe_b64encode(hashlib.sha256(
    ("raijin-diagnostic-par-v1:" + password).encode("utf-8")
).digest()))
parsed_database_url = make_url(database_url)
if parsed_database_url.drivername.startswith("postgres"):
    database_url = parsed_database_url.set(password=password).render_as_string(
        hide_password=False
    )
platform_status_file = os.environ.get("PLATFORM_STATUS_FILE", "/run/platform-status/status.json")
oci_runtime_config_file = os.environ.get("OCI_RUNTIME_CONFIG_FILE", "/run/oci-runtime/oci-runtime.json")
DYNAMIC_PLATFORM_MAX_BYTES = 10 * 1024**4
DYNAMIC_PLATFORM_MAX_OBJECTS = 500_000
# Raijus checkpoint independently.  Keep a bounded pool sized for the safe
# lane ceiling rather than relying on SQLAlchemy's small default (5 + 10
# overflow), which can turn an autoscaling mistake into QueuePool timeouts.
# SQLite does not accept the QueuePool arguments used by PostgreSQL.
_engine_options = {"pool_pre_ping": True}
if parsed_database_url.drivername.startswith("postgres"):
    _engine_options.update(
        pool_size=max(5, int(os.getenv("RAIJU_DB_POOL_SIZE", "20"))),
        max_overflow=max(0, int(os.getenv("RAIJU_DB_POOL_MAX_OVERFLOW", "4"))),
        pool_timeout=max(1, int(os.getenv("RAIJU_DB_POOL_TIMEOUT_SECONDS", "30"))),
    )
engine = create_engine(database_url, **_engine_options)
SessionLocal = sessionmaker(bind=engine)


# The browser receives only compact invalidation hints through SSE.  Commands
# and snapshots remain regular authenticated HTTP requests; workers continue
# to communicate exclusively through PostgreSQL.
CONSOLE_CHANGE_NOTIFY_CHANNEL = "raijin_console_change"
CONSOLE_SSE_HEARTBEAT_SECONDS = 15
CONSOLE_FULL_REFRESH_TOPICS = ["operations", "sources", "waves", "queue", "tasks", "events", "discovery"]


class ConsoleChangeBroadcaster:
    """Fan out committed PostgreSQL change hints without querying per browser."""

    def __init__(self) -> None:
        self._subscribers: dict[str, Queue] = {}
        self._lock = Lock()

    def subscribe(self) -> tuple[str, Queue]:
        token, subscriber = str(uuid.uuid4()), Queue(maxsize=64)
        with self._lock:
            self._subscribers[token] = subscriber
        return token, subscriber

    def unsubscribe(self, token: str) -> None:
        with self._lock:
            self._subscribers.pop(token, None)

    def publish(self, change: dict) -> None:
        with self._lock:
            for subscriber in self._subscribers.values():
                try:
                    subscriber.put_nowait(change)
                except Full:
                    # Individual hints may name different sources/topics. If
                    # any are dropped, one broad invalidation is required to
                    # recover a correct snapshot for the active view.
                    while True:
                        try:
                            subscriber.get_nowait()
                        except Empty:
                            break
                    subscriber.put_nowait({
                        "kind": "RESYNC", "source_id": None, "wave_id": None,
                        "migration_project_id": None,
                        "topics": CONSOLE_FULL_REFRESH_TOPICS,
                    })


console_change_broadcaster = ConsoleChangeBroadcaster()
_console_change_listener_stop = ThreadEvent()
_console_change_listener_thread: Thread | None = None
_console_change_listener_connection = None


class Base(DeclarativeBase):
    pass


class ObjectState(StrEnum):
    DISCOVERED = "DISCOVERED"
    # The OCI destination already contained this discovered source key.  It
    # was adopted through destination reconciliation, not copied by Raijin.
    PRESENT_IN_DESTINATION = "PRESENT_IN_DESTINATION"
    WAVE_ASSIGNED = "WAVE_ASSIGNED"
    RESTORE_REQUESTED = "RESTORE_REQUESTED"
    RESTORE_REQUEST_ACCEPTED = "RESTORE_REQUEST_ACCEPTED"
    RESTORING = "RESTORING"
    RESTORED = "RESTORED"
    TRANSFERRING = "TRANSFERRING"
    TRANSFERRED = "TRANSFERRED"
    VERIFIED = "VERIFIED"
    FAILED = "FAILED"


class TaskState(StrEnum):
    READY = "READY"
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class TransferQueueState(StrEnum):
    """Lifecycle of one object in Raikou's durable continuous lane."""
    AVAILABLE = "AVAILABLE"
    READY = "READY"
    LEASED = "LEASED"
    MULTIPART_RESUME = "MULTIPART_RESUME"
    TRANSFERRED = "TRANSFERRED"
    RETRY_WAIT = "RETRY_WAIT"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"
    REAPPROVAL_REQUIRED = "REAPPROVAL_REQUIRED"
    CANCELLED = "CANCELLED"


ARCHIVE_STORAGE_CLASSES = {
    "GLACIER", "DEEP_ARCHIVE", "INTELLIGENT_TIERING_ARCHIVE_ACCESS",
    "INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS",
}
# ``ListObjectsV2`` deliberately reports only ``INTELLIGENT_TIERING``.  It
# does not expose whether an object is currently in an archive access tier.
# ``HeadObject.ArchiveStatus`` is the authoritative, per-object observation.
INTELLIGENT_TIERING_ARCHIVE_STATUSES = {"ARCHIVE_ACCESS", "DEEP_ARCHIVE_ACCESS"}


def normalized_archive_status(value: str | None) -> str | None:
    status = str(value or "").strip().upper().replace("-", "_").replace(" ", "_")
    return status or None


def object_requires_restore(obj) -> bool:
    """Return whether the observed S3 object needs a restore before GetObject.

    Legacy pseudo storage classes remain readable so historical inventory is
    not reinterpreted unsafely. New Intelligent-Tiering observations use the
    actual ArchiveStatus returned by HeadObject instead.
    """
    storage_class = str(getattr(obj, "storage_class", "") or "").upper()
    if storage_class in ARCHIVE_STORAGE_CLASSES:
        return True
    return (
        storage_class == "INTELLIGENT_TIERING"
        and normalized_archive_status(getattr(obj, "archive_status", None))
        in INTELLIGENT_TIERING_ARCHIVE_STATUSES
    )


def archive_object_filter():
    """SQL predicate matching :func:`object_requires_restore`."""
    return or_(
        ObjectRecord.storage_class.in_(ARCHIVE_STORAGE_CLASSES),
        and_(
            ObjectRecord.storage_class == "INTELLIGENT_TIERING",
            ObjectRecord.archive_status.in_(INTELLIGENT_TIERING_ARCHIVE_STATUSES),
        ),
    )

# OCI Resource Search uses this resource type for OCI Vault Secret metadata.
# It deliberately retrieves only Secret identifiers and metadata; values are
# read later, one at a time, only to validate the registered JSON schema.
OCI_VAULT_SECRET_SEARCH_QUERY = "query vaultsecret resources"


class MigrationProject(Base):
    """Future operational aggregate for independent migration sources.

    The foundation intentionally owns no scheduler behaviour yet.  It keeps
    future operational project ownership separate from source configuration.
    """
    __tablename__ = "migration_projects"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    name: Mapped[str] = mapped_column(String(128), unique=True)
    status: Mapped[str] = mapped_column(String(32), default="CONFIGURED", index=True)
    selection_policy: Mapped[str] = mapped_column(String(32), default="DEADLINE_FIRST")
    # Stops only admission to the shared transfer lane for this project's
    # sources.  It deliberately does not cancel restores or delete waves.
    continuous_transfer_drain_requested: Mapped[bool] = mapped_column(Boolean, default=False)
    continuous_transfer_drain_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    continuous_transfer_drain_completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)
    sources: Mapped[list["Source"]] = relationship(back_populates="migration_project")


class ProjectClosureReport(Base):
    """Immutable customer-delivery revision for one migration project."""
    __tablename__ = "project_closure_reports"
    __table_args__ = (
        UniqueConstraint("project_id", "revision", name="uq_project_closure_revision"),
        UniqueConstraint("report_id", name="uq_project_closure_public_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    project_id: Mapped[int] = mapped_column(ForeignKey("migration_projects.id"), index=True)
    report_id: Mapped[str] = mapped_column(String(64), index=True)
    revision: Mapped[int] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(64))
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    supersedes_report_id: Mapped[int | None] = mapped_column(
        ForeignKey("project_closure_reports.id"), nullable=True, index=True
    )
    snapshot_json: Mapped[str] = mapped_column(Text)
    manifest_json: Mapped[str] = mapped_column(Text)
    manifest_sha256: Mapped[str] = mapped_column(String(64))
    pdf_sha256: Mapped[str] = mapped_column(String(64))
    package_sha256: Mapped[str] = mapped_column(String(64))
    pdf_bytes: Mapped[bytes] = mapped_column(LargeBinary)
    package_bytes: Mapped[bytes] = mapped_column(LargeBinary)
    generated_by: Mapped[str] = mapped_column(String(128), default="operator")
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class ProjectAwsPermissionReport(Base):
    """Latest durable, sanitized AWS permission evidence for one project."""
    __tablename__ = "project_aws_permission_reports"

    project_id: Mapped[int] = mapped_column(ForeignKey("migration_projects.id"), primary_key=True)
    report_json: Mapped[str] = mapped_column(Text)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class ProjectSchedulerState(Base):
    """Durable, small fairness memory for the shared physical lane.

    It deliberately contains no task checkpoint or AWS state.  Those remain
    attached to their source/wave.  The row only breaks otherwise equivalent
    cross-project choices after a restart.
    """
    __tablename__ = "project_scheduler_states"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    project_id: Mapped[int] = mapped_column(
        ForeignKey("migration_projects.id"), unique=True, index=True
    )
    selection_count: Mapped[int] = mapped_column(BigInteger, default=0)
    last_selected_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )


class Source(Base):
    __tablename__ = "sources"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(128), unique=True)
    s3_bucket: Mapped[str] = mapped_column(String(255))
    # Kept as the canonical first prefix for compatibility with prior reports.
    # New sources use the normalized ``source_prefixes`` table below.
    s3_prefix: Mapped[str] = mapped_column(String(1024), default="")
    aws_region: Mapped[str] = mapped_column(String(64))
    aws_bucket_region: Mapped[str | None] = mapped_column(String(64), nullable=True)
    aws_connection_id: Mapped[int | None] = mapped_column(ForeignKey("aws_connections.id"), nullable=True, index=True)
    # Phase 1 of the multi-region connection model.  Existing operational
    # routing continues to use the frozen legacy fields until phase 2 switches
    # workers to this explicit regional profile.
    aws_connection_region_id: Mapped[int | None] = mapped_column(
        ForeignKey("aws_connection_regions.id"), nullable=True, index=True
    )
    # The connection remains reusable, but data endpoints are frozen before
    # discovery so an administrative edit cannot redirect an executing source.
    aws_endpoint_snapshot_json: Mapped[str] = mapped_column(Text, default="{}")
    # Nullable until a later explicit project-adoption flow. Existing sources
    # keep their exact independent operational behaviour.
    migration_project_id: Mapped[int | None] = mapped_column(
        ForeignKey("migration_projects.id"), nullable=True, index=True
    )
    destination_bucket: Mapped[str] = mapped_column(String(255))
    # Normalized without leading/trailing slash. The empty default preserves
    # legacy identity routing until a project route is explicitly configured.
    destination_prefix: Mapped[str] = mapped_column(String(1024), default="")
    # An explicit identity route preserves every S3 object key in a dedicated
    # OCI bucket.  It is never inferred from an empty prefix: legacy sources
    # may have an empty route without having reserved their destination bucket.
    destination_identity_copy: Mapped[bool] = mapped_column(Boolean, default=False)
    # Compatibility only.  Transfer strategy now belongs to each wave or to
    # the continuous pipeline, but older PostgreSQL deployments retain this
    # non-null source column.  Keep it populated without exposing it again in
    # the source UI or allowing it to influence scheduling.
    legacy_transfer_strategy: Mapped[str] = mapped_column(
        "transfer_strategy", String(32), default="AFTER_ALL_RESTORED"
    )
    status: Mapped[str] = mapped_column(String(32), default="CONFIGURED")
    # A business ordering is intentionally only a tie-breaker.  Deadline risk
    # always wins, but an operator can make one source preferred when several
    # equally safe queues later share a project-level lane.
    business_priority: Mapped[int] = mapped_column(Integer, default=999, index=True)
    # Admission to the continuous transfer lane can be stopped independently
    # for one source without cancelling restores or discarding durable work.
    continuous_transfer_drain_requested: Mapped[bool] = mapped_column(Boolean, default=False)
    continuous_transfer_drain_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    continuous_transfer_drain_completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    discovery_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # ``discovery_elapsed_seconds`` is durable work time, rather than wall-clock
    # time since an operator pressed the button.  This keeps the UI useful when
    # a discovery is resumed after a worker or VM restart.
    discovery_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    discovery_elapsed_seconds: Mapped[float] = mapped_column(Float, default=0)
    discovery_completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    discovery_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Checkpoint after each successfully committed ListObjectsV2 page.  This
    # is deliberately an AWS continuation token, not a key, so S3 remains the
    # authority on the exact next page after an interrupted discovery.
    discovery_continuation_token: Mapped[str | None] = mapped_column(Text, nullable=True)
    # A multi-prefix scan resumes both its S3 token and the prefix being read.
    discovery_prefix_index: Mapped[int] = mapped_column(Integer, default=0)
    discovery_pages_completed: Mapped[int] = mapped_column(Integer, default=0)
    discovery_objects_inserted: Mapped[int] = mapped_column(BigInteger, default=0)
    # Cached only when an inventory generation completes.  The source picker
    # must never aggregate millions of object rows just to render its labels.
    # ``None`` means an older inventory has not been backfilled yet; zero is a
    # valid completed empty inventory.
    discovery_size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    # The data origin is operational evidence, not presentation-only state.
    # A later controlled rediscovery advances the generation without erasing
    # the prior inventory or the migration history attached to it.
    last_discovery_mode: Mapped[str | None] = mapped_column(String(64), nullable=True)
    discovery_generation: Mapped[int] = mapped_column(Integer, default=0)
    # Legacy database name retained for a zero-downtime schema transition.
    # For sources this timestamp now means "deactivated at": deactivation
    # preserves evidence and keeps the source visible, while excluding it
    # from every scheduler/worker query.
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    destination_validation_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    destination_validation_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    destination_missing_count: Mapped[int] = mapped_column(Integer, default=0)
    destination_size_mismatch_count: Mapped[int] = mapped_column(Integer, default=0)
    destination_metadata_mismatch_count: Mapped[int] = mapped_column(Integer, default=0)
    destination_extra_count: Mapped[int] = mapped_column(Integer, default=0)
    # Snapshot of the OCI listing from the latest destination validation. It
    # supports an AWS-versus-OCI comparison without re-listing OCI in the UI.
    destination_found_count: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    destination_found_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    destination_missing_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    destination_size_mismatch_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    # The transfer forecast is frozen when the first restore is submitted.
    # It preserves what the operator was told at the beginning even when the
    # adaptive scheduler later changes worker allocation or wave timing.
    completion_estimate_created_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completion_estimated_transfer_seconds: Mapped[float | None] = mapped_column(Float, nullable=True)
    completion_estimate_json: Mapped[str] = mapped_column(Text, default="{}")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    objects: Mapped[list[ObjectRecord]] = relationship(back_populates="source")
    waves: Mapped[list[Wave]] = relationship(back_populates="source")
    aws_connection: Mapped["AwsConnection | None"] = relationship(back_populates="sources")
    aws_connection_region: Mapped["AwsConnectionRegion | None"] = relationship(back_populates="sources")
    migration_project: Mapped["MigrationProject | None"] = relationship(back_populates="sources")
    prefixes: Mapped[list["SourcePrefix"]] = relationship(back_populates="source", cascade="all, delete-orphan")


class AwsConnection(Base):
    """Immutable local identity for one customer-managed AWS credential Secret."""
    __tablename__ = "aws_connections"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    label: Mapped[str] = mapped_column(String(255), unique=True)
    secret_ocid: Mapped[str] = mapped_column(String(255), unique=True)
    aws_account_id: Mapped[str] = mapped_column(String(12), index=True)
    default_region: Mapped[str] = mapped_column(String(64))
    control_bucket: Mapped[str] = mapped_column(String(255))
    # IAM roles are account-wide configuration, not credential material.  The
    # legacy Secret remains the authority for existing connections until the
    # phase-2 worker cutover.
    migration_role_arn: Mapped[str] = mapped_column(String(2048), default="")
    batch_operations_role_arn: Mapped[str] = mapped_column(String(2048), default="")
    # Per-account ceilings keep one aggressive source from surprising a
    # customer with request bursts.  They affect future API calls only.
    discovery_requests_per_second: Mapped[int] = mapped_column(Integer, default=10)
    restore_poll_requests_per_second: Mapped[int] = mapped_column(Integer, default=10)
    restore_poll_concurrency: Mapped[int] = mapped_column(Integer, default=10)
    # Provider endpoints are connection configuration, never Secret content.
    # Empty values retain the public AWS SDK defaults and keep all existing
    # REAL connections backward compatible.  LOCAL merely supplies ordinary
    # private URLs through these generic fields.
    sts_endpoint_url: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    s3_endpoint_url: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    s3control_endpoint_url: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    s3_addressing_style: Mapped[str] = mapped_column(String(16), default="auto")
    tls_ca_bundle_path: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    archived_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    sources: Mapped[list["Source"]] = relationship(back_populates="aws_connection")
    regions: Mapped[list["AwsConnectionRegion"]] = relationship(
        back_populates="aws_connection", cascade="all, delete-orphan"
    )


class AwsConnectionRegion(Base):
    """One operational AWS profile per connection and AWS region.

    This is deliberately additive.  It holds no credentials and is seeded
    from each legacy connection before any worker starts consuming it.
    """
    __tablename__ = "aws_connection_regions"
    __table_args__ = (UniqueConstraint("aws_connection_id", "aws_region", name="uq_aws_connection_region"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    aws_connection_id: Mapped[int] = mapped_column(ForeignKey("aws_connections.id"), index=True)
    aws_region: Mapped[str] = mapped_column(String(64), index=True)
    control_bucket: Mapped[str] = mapped_column(String(255), default="")
    sts_endpoint_url: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    s3_endpoint_url: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    s3control_endpoint_url: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    s3_addressing_style: Mapped[str] = mapped_column(String(16), default="auto")
    tls_ca_bundle_path: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)
    aws_connection: Mapped["AwsConnection"] = relationship(back_populates="regions")
    sources: Mapped[list["Source"]] = relationship(back_populates="aws_connection_region")


class CostPricing(Base):
    """Customer-maintained unit prices for one AWS connection/region.

    Public AWS and OCI prices are regional and contractual discounts are common,
    so the control plane never hard-codes a price as if it were an invoice.
    ``None`` means the operator has not supplied that unit price yet.
    """
    __tablename__ = "cost_pricing"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    aws_connection_id: Mapped[int] = mapped_column(ForeignKey("aws_connections.id"), unique=True, index=True)
    currency: Mapped[str] = mapped_column(String(8), default="USD")
    reference: Mapped[str] = mapped_column(String(1024), default="")
    expected_restore_poll_cycles: Mapped[int] = mapped_column(Integer, default=24)
    include_aws_transfer_out: Mapped[bool] = mapped_column(default=True)
    include_oci_costs: Mapped[bool] = mapped_column(default=True)
    aws_batch_job_usd: Mapped[float | None] = mapped_column(Float, nullable=True)
    aws_batch_object_usd_per_1000: Mapped[float | None] = mapped_column(Float, nullable=True)
    aws_s3_put_list_usd_per_1000: Mapped[float | None] = mapped_column(Float, nullable=True)
    aws_s3_get_usd_per_1000: Mapped[float | None] = mapped_column(Float, nullable=True)
    aws_glacier_bulk_retrieval_usd_per_gib: Mapped[float | None] = mapped_column(Float, nullable=True)
    aws_glacier_standard_retrieval_usd_per_gib: Mapped[float | None] = mapped_column(Float, nullable=True)
    aws_deep_archive_bulk_retrieval_usd_per_gib: Mapped[float | None] = mapped_column(Float, nullable=True)
    aws_deep_archive_standard_retrieval_usd_per_gib: Mapped[float | None] = mapped_column(Float, nullable=True)
    aws_transfer_out_usd_per_gib: Mapped[float | None] = mapped_column(Float, nullable=True)
    aws_restore_temp_standard_usd_per_gib_month: Mapped[float | None] = mapped_column(Float, nullable=True)
    oci_put_usd_per_10000: Mapped[float | None] = mapped_column(Float, nullable=True)
    oci_get_usd_per_10000: Mapped[float | None] = mapped_column(Float, nullable=True)
    oci_storage_usd_per_gib_month: Mapped[float | None] = mapped_column(Float, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class GlobalAwsPricing(Base):
    """Cached public AWS Price List values, one row per source region/currency."""
    __tablename__ = "global_aws_pricing"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    aws_region: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    currency: Mapped[str] = mapped_column(String(8), default="USD")
    rates_json: Mapped[str] = mapped_column(Text, default="{}")
    source_url: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    fetched_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)


class AwsSecretCache(Base):
    """Non-sensitive cache of Secrets checked during an explicit refresh."""
    __tablename__ = "aws_secret_cache"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    secret_ocid: Mapped[str] = mapped_column(String(255), unique=True)
    name: Mapped[str] = mapped_column(String(255))
    compartment_id: Mapped[str] = mapped_column(String(255))
    schema_version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    connection_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    aws_account_id: Mapped[str | None] = mapped_column(String(12), nullable=True)
    default_region: Mapped[str | None] = mapped_column(String(64), nullable=True)
    valid: Mapped[bool] = mapped_column(default=False, index=True)
    validation_error: Mapped[str | None] = mapped_column(String(512), nullable=True)
    refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class ObjectRecord(Base):
    __tablename__ = "objects"
    # Fresh installations receive the indexes required by the high-volume
    # inventory path. Existing production databases receive them through the
    # explicit online migration script, never implicitly at application boot.
    __table_args__ = (
        Index("ix_objects_source_key_id", "source_id", "object_key", "id"),
        Index("ix_objects_source_state_key_id", "source_id", "state", "object_key", "id"),
        Index("ix_objects_source_class_key_id", "source_id", "storage_class", "object_key", "id"),
        Index("ix_objects_it_archive_key_id", "source_id", "archive_status", "object_key", "id",
              postgresql_where=text("is_current_revision = true AND storage_class = 'INTELLIGENT_TIERING'")),
        Index("ix_objects_source_destination_key_id", "source_id", "destination_object_key", "id"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    # A rediscovery can find a new revision of a key that was already
    # migrated.  Keep the old record immutable as evidence and make the new
    # revision the only one eligible for subsequent planning.
    is_current_revision: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    previous_object_id: Mapped[int | None] = mapped_column(ForeignKey("objects.id"), nullable=True, index=True)
    superseded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    object_key: Mapped[str] = mapped_column(String(2048))
    # Frozen at discovery. The worker must never derive a destination again
    # from mutable source configuration, otherwise a route edit could move an
    # already planned/retrying object to a second OCI key.
    destination_object_key: Mapped[str] = mapped_column(String(2048), default="")
    version_id: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    size_bytes: Mapped[int] = mapped_column(BigInteger)
    etag: Mapped[str | None] = mapped_column(String(128), nullable=True)
    storage_class: Mapped[str | None] = mapped_column(String(64), nullable=True)
    # Present only after a targeted HeadObject observation for an
    # Intelligent-Tiering object. NULL is never treated as archived.
    archive_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    last_modified: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    metadata_json: Mapped[str] = mapped_column(Text, default="{}")
    tags_json: Mapped[str] = mapped_column(Text, default="{}")
    source_checksum: Mapped[str | None] = mapped_column(String(256), nullable=True)
    destination_checksum: Mapped[str | None] = mapped_column(String(256), nullable=True)
    checksum_algorithm: Mapped[str | None] = mapped_column(String(32), nullable=True)
    restore_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    restore_attempt_id: Mapped[int | None] = mapped_column(ForeignKey("restore_attempts.id"), nullable=True, index=True)
    restored_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    # S3 exposes this timestamp in the Restore / RestoreStatus response.  It
    # is the expiry of the temporary Standard copy, not the archived object.
    restore_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    transferred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    transfer_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    transfer_elapsed_seconds: Mapped[float] = mapped_column(Float, default=0)
    # The planner stores its estimate separately from measured elapsed work.
    # It is advisory only and never drives a worker without an explicit queue.
    planned_transfer_seconds: Mapped[float] = mapped_column(Float, default=0)
    transfer_progress_bytes: Mapped[int] = mapped_column(BigInteger, default=0)
    transfer_progress_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    transfer_rate_mbps: Mapped[float] = mapped_column(Float, default=0)
    delivery_integrity_algorithm: Mapped[str | None] = mapped_column(String(32), nullable=True)
    delivery_integrity_checksum: Mapped[str | None] = mapped_column(String(256), nullable=True)
    delivery_integrity_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    delivery_integrity_verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # OCI multipart checkpoints are intentionally durable.  They make a VM
    # restart resume only the missing parts instead of discarding a large file.
    multipart_upload_id: Mapped[str | None] = mapped_column(String(255), nullable=True, index=True)
    multipart_part_size: Mapped[int | None] = mapped_column(Integer, nullable=True)
    multipart_parts_json: Mapped[str] = mapped_column(Text, default="{}")
    multipart_updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    audit_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    audit_progress_bytes: Mapped[int] = mapped_column(BigInteger, default=0)
    audit_progress_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    audit_rate_mbps: Mapped[float] = mapped_column(Float, default=0)
    integrity_verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    integrity_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    state: Mapped[str] = mapped_column(String(32), default=ObjectState.DISCOVERED)
    wave_id: Mapped[int | None] = mapped_column(ForeignKey("waves.id"), nullable=True, index=True)
    source: Mapped[Source] = relationship(back_populates="objects")
    wave: Mapped[Wave | None] = relationship(back_populates="objects")


class OciBucketCache(Base):
    __tablename__ = "oci_bucket_cache"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    bucket_ocid: Mapped[str] = mapped_column(String(255), unique=True)
    name: Mapped[str] = mapped_column(String(255), index=True)
    compartment_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    compartment_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    lifecycle_state: Mapped[str | None] = mapped_column(String(64), nullable=True)
    refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class MultipartCheckpointPart(Base):
    """Normalized in-progress OCI multipart evidence.

    The final compact JSON remains on ObjectRecord for historical/deep-audit
    compatibility. During transfer, one row changes per accepted part so a
    100 GB object no longer rewrites an ever-growing JSON document hundreds
    of times into PostgreSQL WAL.
    """
    __tablename__ = "multipart_checkpoint_parts"

    object_id: Mapped[int] = mapped_column(
        ForeignKey("objects.id", ondelete="CASCADE"), primary_key=True
    )
    part_number: Mapped[int] = mapped_column(Integer, primary_key=True)
    etag: Mapped[str] = mapped_column(String(255))
    size_bytes: Mapped[int] = mapped_column(BigInteger)
    checksum_sha256: Mapped[str] = mapped_column(String(256))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Wave(Base):
    __tablename__ = "waves"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    name: Mapped[str] = mapped_column(String(128))
    max_bytes: Mapped[int] = mapped_column(BigInteger)
    restore_days: Mapped[int] = mapped_column(Integer)
    restore_tier: Mapped[str] = mapped_column(String(16))
    # The policy is immutable after the wave enters restore processing. Dynamic
    # pipelines always use AS_OBJECTS_AVAILABLE; manual waves may opt into the
    # conservative all-available policy at creation time.
    transfer_release_policy: Mapped[str] = mapped_column(
        String(32), default="AS_OBJECTS_AVAILABLE"
    )
    status: Mapped[str] = mapped_column(String(32), default="DRAFT")
    batch_job_id: Mapped[str | None] = mapped_column(String(128), nullable=True, unique=True)
    batch_job_status: Mapped[str | None] = mapped_column(String(64), nullable=True)
    manifest_key: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    manifest_etag: Mapped[str | None] = mapped_column(String(128), nullable=True)
    last_poll_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    poll_count: Mapped[int] = mapped_column(Integer, default=0)
    pipeline_run_id: Mapped[int | None] = mapped_column(ForeignKey("dynamic_pipeline_runs.id"), nullable=True, index=True)
    availability_head_requests: Mapped[int] = mapped_column(BigInteger, default=0)
    availability_poll_elapsed_seconds: Mapped[float] = mapped_column(Float, default=0)
    availability_throttle_retries: Mapped[int] = mapped_column(Integer, default=0)
    last_availability_poll_objects: Mapped[int] = mapped_column(Integer, default=0)
    last_availability_poll_seconds: Mapped[float] = mapped_column(Float, default=0)
    planner_mode: Mapped[str] = mapped_column(String(32), default="MANUAL")
    predicted_transfer_seconds: Mapped[float] = mapped_column(Float, default=0)
    prediction_samples: Mapped[int] = mapped_column(Integer, default=0)
    # Forecasts retain both useful restore milestones.  The first one warms
    # the continuous lane; the complete one governs slot release and safety.
    predicted_restore_first_seconds: Mapped[float] = mapped_column(Float, default=0)
    predicted_restore_complete_seconds: Mapped[float] = mapped_column(Float, default=0)
    predicted_restore_confidence_seconds: Mapped[float] = mapped_column(Float, default=0)
    # Raiju decides this value batch by batch.  Persisting the current
    # allocation makes the Status view report the actual dynamic concurrency
    # instead of presenting a fixed, misleading worker count.
    active_transfer_workers: Mapped[int] = mapped_column(Integer, default=0)
    planned_restore_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    # The latest instant at which an unsubmitted restore must be handed to
    # AWS to protect the forecasted continuous lane.  Unlike the mutable
    # visual calendar, this deadline may only move earlier as new evidence
    # shows the lane will drain sooner.
    restore_submission_deadline_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    planned_transfer_start_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    # Historical timing columns remain mapped while the reporting migration is
    # simplified; production execution writes only the provider timestamps on
    # ObjectRecord and TransferLaneSegment.
    restore_observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    first_restore_available_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_restore_available_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    transfer_observed_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    transfer_observed_completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    transfer_clock_held: Mapped[bool] = mapped_column(Boolean, default=False)
    restore_reapproval_required: Mapped[bool] = mapped_column(Boolean, default=False)
    restore_reapproval_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    restore_reapproval_detected_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    source: Mapped[Source] = relationship(back_populates="waves")
    objects: Mapped[list[ObjectRecord]] = relationship(back_populates="wave")
    tasks: Mapped[list[Task]] = relationship(back_populates="wave")


class DynamicPipelineRun(Base):
    """Durable, adaptive pipeline control record for dynamic waves."""
    __tablename__ = "dynamic_pipeline_runs"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    planner_version: Mapped[str] = mapped_column(String(32), default="v1")
    status: Mapped[str] = mapped_column(String(32), default="PLANNED", index=True)
    target_max_bytes: Mapped[int] = mapped_column(BigInteger, default=0)
    target_transfer_seconds: Mapped[int] = mapped_column(Integer, default=0)
    max_objects: Mapped[int] = mapped_column(Integer, default=0)
    restore_safety_seconds: Mapped[int] = mapped_column(Integer, default=0)
    restore_horizon_waves: Mapped[int] = mapped_column(Integer, default=3)
    restore_days: Mapped[int] = mapped_column(Integer, default=0)
    restore_tier: Mapped[str] = mapped_column(String(16), default="BULK")
    transfer_strategy: Mapped[str] = mapped_column(String(32), default="AFTER_ALL_RESTORED")
    scheduled_restores: Mapped[bool] = mapped_column(default=False)
    selection_prefix: Mapped[str] = mapped_column(String(1024), default="")
    # Empty means every class discovered in this source.  A non-empty value is
    # captured with the run so subsequent adaptive materialization cannot
    # accidentally consume another storage class.
    selection_storage_class: Mapped[str] = mapped_column(String(64), default="")
    # The dynamic pipeline consumes exactly one inventory generation. A later
    # rediscovery is the explicit operator-approved trigger for a new run.
    discovery_generation: Mapped[int] = mapped_column(Integer, default=0)
    next_sequence: Mapped[int] = mapped_column(Integer, default=1)
    historical_samples: Mapped[int] = mapped_column(Integer, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    source: Mapped[Source] = relationship()


class ImportPipelineItem(Base):
    """One discovery object admitted to an import-driven continuous pipeline."""
    __tablename__ = "import_pipeline_items"
    __table_args__ = (
        UniqueConstraint("pipeline_run_id", "object_id", name="uq_import_pipeline_item_object"),
        Index("ix_import_pipeline_items_run_sequence", "pipeline_run_id", "sequence"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    pipeline_run_id: Mapped[int] = mapped_column(ForeignKey("dynamic_pipeline_runs.id"), index=True)
    object_id: Mapped[int] = mapped_column(ForeignKey("objects.id"), index=True)
    sequence: Mapped[int] = mapped_column(Integer)
    wave_id: Mapped[int | None] = mapped_column(ForeignKey("waves.id"), nullable=True, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class RestoreAttempt(Base):
    """Immutable evidence for one S3 Batch Operations restore submission."""
    __tablename__ = "restore_attempts"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    wave_id: Mapped[int] = mapped_column(ForeignKey("waves.id"), index=True)
    aws_region: Mapped[str] = mapped_column(String(64))
    job_id: Mapped[str | None] = mapped_column(String(128), nullable=True, unique=True)
    job_status: Mapped[str | None] = mapped_column(String(64), nullable=True)
    manifest_key: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    manifest_etag: Mapped[str | None] = mapped_column(String(128), nullable=True)
    expected_objects: Mapped[int] = mapped_column(Integer, default=0)
    succeeded_objects: Mapped[int] = mapped_column(Integer, default=0)
    failed_objects: Mapped[int] = mapped_column(Integer, default=0)
    report_manifest_key: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    report_manifest_etag: Mapped[str | None] = mapped_column(String(128), nullable=True)
    failure_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Exact request accounting for Batch confirmation/report evidence.  This
    # lets an operator distinguish charged control-plane calls from targeted
    # per-object availability HeadObject calls.
    batch_describe_requests: Mapped[int] = mapped_column(Integer, default=0)
    completion_report_list_requests: Mapped[int] = mapped_column(Integer, default=0)
    completion_report_get_requests: Mapped[int] = mapped_column(Integer, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class RestoreObjectResult(Base):
    """Per-object outcome imported from the S3 Batch completion report."""
    __tablename__ = "restore_object_results"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    attempt_id: Mapped[int] = mapped_column(ForeignKey("restore_attempts.id"), index=True)
    object_id: Mapped[int] = mapped_column(ForeignKey("objects.id"), index=True)
    task_status: Mapped[str] = mapped_column(String(32), default="PENDING")
    http_status: Mapped[int | None] = mapped_column(Integer, nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(128), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    report_key: Mapped[str | None] = mapped_column(String(2048), nullable=True)
    report_etag: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


# AWS records RestoreAlreadyInProgress as a failed S3 Batch task even though
# the desired operational state already exists: a restore request is active
# for that object. Preserve the raw AWS result, but treat this code as
# accepted-equivalent when deciding whether availability polling may proceed.
RESTORE_ACCEPTED_EQUIVALENT_ERROR_CODES = frozenset({"RestoreAlreadyInProgress"})


def restore_result_diagnostics(session: Session, attempt_id: int) -> dict:
    """Aggregate immutable per-object Batch evidence into an operator diagnosis."""
    rows = session.execute(
        select(RestoreObjectResult, ObjectRecord.object_key)
        .join(ObjectRecord, ObjectRecord.id == RestoreObjectResult.object_id)
        .where(RestoreObjectResult.attempt_id == attempt_id)
        .order_by(RestoreObjectResult.id)
    ).all()
    raw_succeeded = accepted_equivalent = unexpected_failed = pending = 0
    grouped: dict[tuple[str, int | None, str], dict] = {}
    for result, object_key in rows:
        status = (result.task_status or "PENDING").upper()
        code = result.error_code or ("PENDING_EVIDENCE" if status == "PENDING" else "UNKNOWN")
        if status == "SUCCEEDED":
            raw_succeeded += 1
            continue
        if status == "PENDING":
            pending += 1
        elif code in RESTORE_ACCEPTED_EQUIVALENT_ERROR_CODES:
            accepted_equivalent += 1
        else:
            unexpected_failed += 1
        message = (result.error_message or "No detail returned by AWS").split(" (Service:", 1)[0][:500]
        key = (code, result.http_status, message)
        reason = grouped.setdefault(key, {"code": code, "http_status": result.http_status,
                                          "message": message, "count": 0, "sample_keys": []})
        reason["count"] += 1
        if len(reason["sample_keys"]) < 3:
            reason["sample_keys"].append(object_key)
    reasons = sorted(grouped.values(), key=lambda item: (-item["count"], item["code"]))
    effective_accepted = raw_succeeded + accepted_equivalent
    action_required = bool(unexpected_failed or pending)
    if action_required:
        leading = reasons[0] if reasons else {"code": "UNKNOWN", "count": unexpected_failed + pending}
        summary = f"{leading['count']} object(s) reported {leading['code']}"
        recommendation = "Review the AWS reason below, correct the cause, then reprocess only this wave."
    elif accepted_equivalent:
        summary = (f"{accepted_equivalent} object(s) were already being restored; AWS returned "
                   "RestoreAlreadyInProgress and no duplicate restore is required")
        recommendation = "Continue availability polling; do not submit another restore job."
    else:
        summary = "All object restore requests were accepted by AWS"
        recommendation = "Continue availability polling."
    return {"raw_succeeded": raw_succeeded, "accepted_equivalent": accepted_equivalent,
            "effective_accepted": effective_accepted, "unexpected_failed": unexpected_failed,
            "pending_evidence": pending, "action_required": action_required,
            "summary": summary, "recommended_action": recommendation, "reasons": reasons}


class Task(Base):
    __tablename__ = "tasks"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    wave_id: Mapped[int] = mapped_column(ForeignKey("waves.id"), index=True)
    kind: Mapped[str] = mapped_column(String(32))
    state: Mapped[str] = mapped_column(String(16), default=TaskState.READY, index=True)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    worker_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    wave: Mapped[Wave] = relationship(back_populates="tasks")


class TransferQueueItem(Base):
    """Durable object-level work owned by the continuous transfer lane.

    Waves own restore and cost evidence; this record owns only the right to
    copy an already available object. The uniqueness constraint is the core
    idempotency boundary across polling, restart and retry.
    """
    __tablename__ = "transfer_queue_items"
    __table_args__ = (
        UniqueConstraint("wave_id", "object_id", name="uq_transfer_queue_wave_object"),
        Index("ix_transfer_queue_dispatch", "source_id", "state", "priority_score", "restore_expires_at", "id"),
        Index("ix_transfer_queue_wave_state", "wave_id", "state", "id"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    # Nullable for legacy sources; new project-owned lane work receives the
    # durable aggregate identity at enqueue time.
    project_id: Mapped[int | None] = mapped_column(
        ForeignKey("migration_projects.id"), nullable=True, index=True
    )
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    wave_id: Mapped[int] = mapped_column(ForeignKey("waves.id"), index=True)
    object_id: Mapped[int] = mapped_column(ForeignKey("objects.id"), index=True)
    size_bytes: Mapped[int] = mapped_column(BigInteger)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    restore_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    predicted_transfer_seconds: Mapped[float] = mapped_column(Float, default=0)
    priority_score: Mapped[int] = mapped_column(Integer, default=0, index=True)
    priority_band: Mapped[str] = mapped_column(String(16), default="NORMAL", index=True)
    state: Mapped[str] = mapped_column(String(32), default=TransferQueueState.AVAILABLE, index=True)
    lease_token: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    lease_owner: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    dispatch_batch_id: Mapped[int | None] = mapped_column(ForeignKey("transfer_dispatch_batches.id"), nullable=True, index=True)
    preemption_cooldown_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    # A critical item can be reserved for the Raiju that is closest to a safe
    # object boundary.  Both sides are durable so a process restart cannot
    # turn a cooperative handoff into an invisible best-effort decision.
    preemption_successor_item_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True, index=True)
    preemption_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    decision_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    priority_details_json: Mapped[str] = mapped_column(Text, default="{}")
    last_dispatched_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    preemption_count: Mapped[int] = mapped_column(Integer, default=0)
    transferred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class TransferLaneDecision(Base):
    """Immutable explanation of one cross-source physical-lane selection."""
    __tablename__ = "transfer_lane_decisions"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    project_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True, index=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    queue_item_id: Mapped[int] = mapped_column(ForeignKey("transfer_queue_items.id"), index=True)
    priority_score: Mapped[int] = mapped_column(Integer, default=0)
    reason: Mapped[str] = mapped_column(Text)
    candidates_json: Mapped[str] = mapped_column(Text, default="[]")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class TransferDispatchBatch(Base):
    """Durable Raikou decision for one continuous-lane dispatch cycle.

    Queue items retain their individual lease and retry ownership.  This
    aggregate only records the decision that grouped them, which makes
    priority, preemption and worker-capacity behaviour explainable without
    treating a batch as an atomic transfer unit.
    """
    __tablename__ = "transfer_dispatch_batches"
    __table_args__ = (
        Index("ix_transfer_dispatch_batches_source_started", "source_id", "started_at"),
        Index("ix_transfer_dispatch_batches_wave_started", "wave_id", "started_at"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    wave_id: Mapped[int | None] = mapped_column(ForeignKey("waves.id"), nullable=True, index=True)
    task_id: Mapped[int | None] = mapped_column(ForeignKey("tasks.id"), nullable=True, index=True)
    priority_band: Mapped[str] = mapped_column(String(16), default="NORMAL", index=True)
    priority_score: Mapped[int] = mapped_column(Integer, default=0)
    object_limit: Mapped[int] = mapped_column(Integer, default=100)
    byte_limit: Mapped[int] = mapped_column(BigInteger, default=1024**3)
    object_count: Mapped[int] = mapped_column(Integer, default=0)
    bytes_planned: Mapped[int] = mapped_column(BigInteger, default=0)
    worker_target: Mapped[int] = mapped_column(Integer, default=0)
    active_workers: Mapped[int] = mapped_column(Integer, default=0)
    effective_worker_cap: Mapped[int] = mapped_column(Integer, default=0)
    # One compact sample per Raikou dispatch makes the autoscaling curve and
    # its guardrails auditable without emitting an event per object.
    observed_lane_mbps: Mapped[float] = mapped_column(Float, default=0)
    observed_per_raiju_mbps: Mapped[float] = mapped_column(Float, default=0)
    # A displayed value may be carried forward while a batch is admitted, but
    # only this timestamp marks an independent aggregate-byte sample.  The
    # reforecast must never mistake a repeated controller value for new lane
    # evidence.
    observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    host_capacity_factor: Mapped[float] = mapped_column(Float, default=1)
    host_capacity_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    marginal_gain_mbps: Mapped[float] = mapped_column(Float, default=0)
    autoscale_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    state: Mapped[str] = mapped_column(String(24), default="CLAIMED", index=True)
    reason: Mapped[str] = mapped_column(Text, default="continuous lane dispatch")
    preempted_batch_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True, index=True)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)


class TransferAutoscaleState(Base):
    """Durable feedback state for one source's Raiju lane.

    Transfer batches are immutable dispatch evidence.  This row is the
    controller memory: it survives a Raiju process recycle so a restart never
    forgets a rejected experiment and grows blindly again.
    """
    __tablename__ = "transfer_autoscale_states"
    __table_args__ = (UniqueConstraint("source_id", name="uq_transfer_autoscale_source"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    approved_workers: Mapped[int] = mapped_column(Integer, default=0)
    target_workers: Mapped[int] = mapped_column(Integer, default=0)
    active_workers: Mapped[int] = mapped_column(Integer, default=0)
    effective_worker_cap: Mapped[int] = mapped_column(Integer, default=0)
    observed_lane_mbps: Mapped[float] = mapped_column(Float, default=0)
    observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # JSON is deliberately compact and bounded by the controller. It stores
    # only measurement state, never object payload or credentials.
    sample_history_json: Mapped[str] = mapped_column(Text, default="[]")
    sample_progress_json: Mapped[str] = mapped_column(Text, default="{}")
    sample_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    baseline_mbps: Mapped[float] = mapped_column(Float, default=0)
    baseline_noise_mbps: Mapped[float] = mapped_column(Float, default=0)
    decision_ceiling_mbps: Mapped[float] = mapped_column(Float, default=0)
    experiment_target: Mapped[int | None] = mapped_column(Integer, nullable=True)
    experiment_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    experiment_samples_json: Mapped[str] = mapped_column(Text, default="[]")
    cooldown_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    growth_blocked: Mapped[bool] = mapped_column(Boolean, default=False)
    marginal_gain_mbps: Mapped[float] = mapped_column(Float, default=0)
    capacity_reason: Mapped[str] = mapped_column(Text, default="")
    decision_reason: Mapped[str] = mapped_column(Text, default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class TransferLaneMeasurement(Base):
    """Independent aggregate-byte observation used by control and forecast.

    Dispatch batches document claims.  They are not measurement intervals:
    one batch can remain active for hours and its displayed rate may be
    repeated between checkpoints.  This compact append-only series records
    only completed, source-wide 20-second progress windows.
    """
    __tablename__ = "transfer_lane_measurements"
    __table_args__ = (
        Index("ix_transfer_lane_measurements_source_observed", "source_id", "observed_at"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    aggregate_mbps: Mapped[float] = mapped_column(Float, default=0)
    active_workers: Mapped[int] = mapped_column(Integer, default=0)


class RuntimeLaneControlState(Base):
    """Singleton durable controller memory for the physical Raiju lane.

    Sources own their external endpoints and queues; the VM, network link and
    Raiju pool are shared.  Keeping the feedback loop here prevents each
    source in a project from independently growing the same physical lane.
    ``id=1`` is intentional: there is one runtime per Raijin deployment.
    """
    __tablename__ = "runtime_lane_control_states"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, default=1)
    approved_workers: Mapped[int] = mapped_column(Integer, default=0)
    target_workers: Mapped[int] = mapped_column(Integer, default=0)
    active_workers: Mapped[int] = mapped_column(Integer, default=0)
    effective_worker_cap: Mapped[int] = mapped_column(Integer, default=0)
    observed_lane_mbps: Mapped[float] = mapped_column(Float, default=0)
    observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    sample_history_json: Mapped[str] = mapped_column(Text, default="[]")
    sample_progress_json: Mapped[str] = mapped_column(Text, default="{}")
    sample_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    baseline_mbps: Mapped[float] = mapped_column(Float, default=0)
    baseline_noise_mbps: Mapped[float] = mapped_column(Float, default=0)
    decision_ceiling_mbps: Mapped[float] = mapped_column(Float, default=0)
    experiment_target: Mapped[int | None] = mapped_column(Integer, nullable=True)
    experiment_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    experiment_samples_json: Mapped[str] = mapped_column(Text, default="[]")
    cooldown_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    growth_blocked: Mapped[bool] = mapped_column(Boolean, default=False)
    marginal_gain_mbps: Mapped[float] = mapped_column(Float, default=0)
    capacity_reason: Mapped[str] = mapped_column(Text, default="")
    decision_reason: Mapped[str] = mapped_column(Text, default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class RuntimeLaneMeasurement(Base):
    """Append-only independent samples for the shared physical lane."""
    __tablename__ = "runtime_lane_measurements"
    __table_args__ = (Index("ix_runtime_lane_measurements_observed", "observed_at"),)

    # Integer keeps SQLite's native autoincrement semantics in the contract
    # runtime; PostgreSQL still stores the value as a normal integer sequence.
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    aggregate_mbps: Mapped[float] = mapped_column(Float, default=0)
    active_workers: Mapped[int] = mapped_column(Integer, default=0)


class ProjectRestoreAdmissionState(Base):
    """Durable, explainable restore-share allocation for one project."""
    __tablename__ = "project_restore_admission_states"
    __table_args__ = (UniqueConstraint("migration_project_id", name="uq_project_restore_admission_project"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    migration_project_id: Mapped[int] = mapped_column(ForeignKey("migration_projects.id"), index=True)
    active_slots: Mapped[int] = mapped_column(Integer, default=0)
    admitted_slots: Mapped[int] = mapped_column(Integer, default=0)
    queued_demand: Mapped[int] = mapped_column(Integer, default=0)
    decision_reason: Mapped[str] = mapped_column(Text, default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class TransferLaneSegment(Base):
    """An immutable observed interval of object work in the continuous lane.

    A wave may produce many of these intervals.  They are deliberately kept
    below the wave aggregate so the flight board can show true interleaving,
    not one invented blue bar per wave.
    """
    __tablename__ = "transfer_lane_segments"
    __table_args__ = (
        Index("ix_transfer_lane_segments_wave_started", "wave_id", "started_at"),
        Index("ix_transfer_lane_segments_source_started", "source_id", "started_at"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    wave_id: Mapped[int] = mapped_column(ForeignKey("waves.id"), index=True)
    queue_item_id: Mapped[int] = mapped_column(ForeignKey("transfer_queue_items.id"), index=True)
    worker_slot: Mapped[int | None] = mapped_column(Integer, nullable=True)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    bytes_transferred: Mapped[int] = mapped_column(BigInteger, default=0)
    object_count: Mapped[int] = mapped_column(Integer, default=1)
    entry_reason: Mapped[str] = mapped_column(Text, default="lane dispatch")
    exit_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    nearest_expiry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class DiscoveryJob(Base):
    """Durable, observable queue record for one remote S3 discovery run."""
    __tablename__ = "discovery_jobs"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    mode: Mapped[str] = mapped_column(String(64), default="REMOTE_LIST")
    inventory_manifest_uri: Mapped[str | None] = mapped_column(String(4096), nullable=True)
    inventory_file_index: Mapped[int] = mapped_column(Integer, default=0)
    inventory_rows_completed: Mapped[int] = mapped_column(BigInteger, default=0)
    # Checkpoints belong to this execution, not to the source.  A rediscovery
    # may observe every object while inserting zero new inventory rows.
    checkpoint_pages_completed: Mapped[int] = mapped_column(Integer, default=0)
    checkpoint_objects_observed: Mapped[int] = mapped_column(BigInteger, default=0)
    checkpoint_bytes_observed: Mapped[int] = mapped_column(BigInteger, default=0)
    # Snapshot of known candidates when the targeted HeadObject probe starts.
    # NULL means no defensible total is available (for example remote listing).
    checkpoint_target_objects: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    processing_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    checkpoint_prefix: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    checkpoint_recorded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    is_rediscovery: Mapped[bool] = mapped_column(default=False)
    justification: Mapped[str | None] = mapped_column(Text, nullable=True)
    objects_new: Mapped[int] = mapped_column(BigInteger, default=0)
    objects_updated: Mapped[int] = mapped_column(BigInteger, default=0)
    objects_changed: Mapped[int] = mapped_column(BigInteger, default=0)
    state: Mapped[str] = mapped_column(String(16), default=TaskState.READY, index=True)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    worker_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    source: Mapped[Source] = relationship()


class ConsolePresence(Base):
    """Anonymous browser-presence heartbeat; intentionally contains no PII."""
    __tablename__ = "console_presence"

    session_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class ConsoleUser(Base):
    """One local console identity; password hashes are Argon2id only."""
    __tablename__ = "console_users"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    username: Mapped[str] = mapped_column(String(320), unique=True, index=True)
    password_hash: Mapped[str] = mapped_column(String(512))
    role: Mapped[str] = mapped_column(String(16), default=ConsoleRole.VIEWER, index=True)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    must_change_password: Mapped[bool] = mapped_column(Boolean, default=False)
    display_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    email: Mapped[str | None] = mapped_column(String(320), nullable=True)
    mfa_secret_encrypted: Mapped[str | None] = mapped_column(String(512), nullable=True)
    mfa_pending_secret_encrypted: Mapped[str | None] = mapped_column(String(512), nullable=True)
    mfa_pending_label: Mapped[str | None] = mapped_column(String(64), nullable=True)
    mfa_enabled: Mapped[bool] = mapped_column(Boolean, default=False, index=True)
    last_login_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class ConsoleSession(Base):
    """Opaque browser session; the raw token and CSRF value never persist."""
    __tablename__ = "console_sessions"
    __table_args__ = (Index("ix_console_sessions_active_user", "user_id", "revoked_at", "expires_at"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("console_users.id"), index=True)
    token_hash: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    csrf_hash: Mapped[str] = mapped_column(String(64))
    issued_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    idle_expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    revoke_reason: Mapped[str | None] = mapped_column(String(128), nullable=True)
    user: Mapped[ConsoleUser] = relationship()


class ConsoleLoginAttempt(Base):
    __tablename__ = "console_login_attempts"
    __table_args__ = (Index("ix_console_login_attempts_identity_time", "identity_hash", "created_at"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    identity_hash: Mapped[str] = mapped_column(String(64), index=True)
    succeeded: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class ConsoleMfaChallenge(Base):
    __tablename__ = "console_mfa_challenges"
    __table_args__ = (Index("ix_console_mfa_challenge_expiry", "expires_at"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("console_users.id"), index=True)
    token_hash: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    origin_hash: Mapped[str] = mapped_column(String(64))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class ConsoleMfaRecoveryCode(Base):
    __tablename__ = "console_mfa_recovery_codes"
    __table_args__ = (Index("ix_console_mfa_recovery_user", "user_id", "used_at"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("console_users.id"), index=True)
    code_hash: Mapped[str] = mapped_column(String(64), unique=True)
    used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class ConsoleMfaAuthenticator(Base):
    """One named TOTP authenticator. A console account may hold at most two."""
    __tablename__ = "console_mfa_authenticators"
    __table_args__ = (Index("ix_console_mfa_authenticator_user", "user_id", "created_at"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("console_users.id"), index=True)
    label: Mapped[str] = mapped_column(String(64))
    secret_encrypted: Mapped[str] = mapped_column(String(512))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class ConsoleAuthAuditEvent(Base):
    __tablename__ = "console_auth_audit_events"
    __table_args__ = (Index("ix_console_auth_audit_actor_time", "actor_user_id", "created_at"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    actor_user_id: Mapped[int | None] = mapped_column(ForeignKey("console_users.id"), nullable=True, index=True)
    # Keep the human-readable actor in immutable evidence even when a local
    # console identity is later removed by an administrator.
    actor_username: Mapped[str | None] = mapped_column(String(320), nullable=True)
    event_type: Mapped[str] = mapped_column(String(64), index=True)
    target: Mapped[str | None] = mapped_column(String(256), nullable=True)
    result: Mapped[str] = mapped_column(String(32), default="SUCCEEDED")
    origin_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    correlation_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    detail_json: Mapped[str] = mapped_column(Text, default="{}")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class ConsoleAuthSettings(Base):
    __tablename__ = "console_auth_settings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, default=1)
    policy_version: Mapped[str] = mapped_column(String(32), default="v1")
    # Number of *previous* passwords that cannot be reused.  The current
    # password is always checked separately, including when this is zero.
    password_history_count: Mapped[int] = mapped_column(Integer, default=3)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class ConsolePasswordHistory(Base):
    """Prior Argon2id hashes only; plaintext passwords never enter the database."""
    __tablename__ = "console_password_history"
    __table_args__ = (Index("ix_console_password_history_user_changed", "user_id", "changed_at"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("console_users.id"), index=True)
    password_hash: Mapped[str] = mapped_column(String(512))
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class Event(Base):
    __tablename__ = "events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int | None] = mapped_column(ForeignKey("sources.id"), nullable=True, index=True)
    wave_id: Mapped[int | None] = mapped_column(ForeignKey("waves.id"), nullable=True, index=True)
    # Project context complements (and never replaces) the source and wave
    # audit references.  It makes future project-level operations traceable
    # without changing the existing source-local evidence model.
    migration_project_id: Mapped[int | None] = mapped_column(
        ForeignKey("migration_projects.id"), nullable=True, index=True
    )
    kind: Mapped[str] = mapped_column(String(64), index=True)
    message: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


class DiscoveryChange(Base):
    """A durable observation that must not rewrite a migrated object record."""
    __tablename__ = "discovery_changes"
    __table_args__ = (Index("ix_discovery_changes_source_detected", "source_id", "detected_at"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    discovery_job_id: Mapped[int | None] = mapped_column(ForeignKey("discovery_jobs.id"), nullable=True, index=True)
    object_key: Mapped[str] = mapped_column(String(2048), index=True)
    change_type: Mapped[str] = mapped_column(String(32), default="MODIFIED")
    previous_size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    current_size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    previous_etag: Mapped[str | None] = mapped_column(String(128), nullable=True)
    current_etag: Mapped[str | None] = mapped_column(String(128), nullable=True)
    previous_version_id: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    current_version_id: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    previous_last_modified: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    current_last_modified: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    reprocessed_object_id: Mapped[int | None] = mapped_column(ForeignKey("objects.id"), nullable=True, index=True)
    reprocessed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    detected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)


def discovery_row_changed(existing: ObjectRecord, row: dict) -> bool:
    """Compare only evidence supplied by both discovery methods.

    Inventory exports can omit ETag/LastModified fields; an absent field is not
    proof that an already tracked object changed.
    """
    if int(existing.size_bytes) != int(row["size_bytes"]):
        return True
    for field in ("etag", "version_id", "last_modified"):
        current, incoming = getattr(existing, field), row.get(field)
        if current is not None and incoming is not None and current != incoming:
            return True
    return False


def merge_discovery_rows(session: Session, source: Source, rows: list[dict], job: DiscoveryJob | None = None) -> tuple[int, int, int]:
    """Merge a rediscovery without mutating records already assigned to waves.

    New keys become eligible for subsequent waves. Changed historical keys are
    recorded separately so the operator can decide how to migrate the new S3
    revision while the evidence for the previous migration remains intact.
    """
    if not rows:
        return 0, 0, 0
    keys = [row["object_key"] for row in rows]
    existing = {obj.object_key: obj for obj in session.scalars(
        select(ObjectRecord).where(ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True), ObjectRecord.object_key.in_(keys))
    )}
    fresh: list[dict] = []
    new = updated = changed = 0
    for row in rows:
        prior = existing.get(row["object_key"])
        if prior is None:
            # Route resolution is part of the inventory evidence. It happens
            # once for this revision and is never recomputed on rediscovery,
            # retry, multipart resume or deep audit.
            fresh.append({**row, "destination_object_key": resolve_destination_object_key(source, row["object_key"])})
            new += 1
            continue
        if not discovery_row_changed(prior, row):
            continue
        # Any wave assignment is audit evidence. Do not silently repoint an
        # already planned/restored/transferred object to a newer S3 revision.
        if prior.wave_id is not None or prior.state != ObjectState.DISCOVERED:
            duplicate = session.scalar(select(DiscoveryChange.id).where(
                DiscoveryChange.source_id == source.id,
                DiscoveryChange.object_key == row["object_key"],
                DiscoveryChange.change_type == "MODIFIED",
                DiscoveryChange.current_size_bytes == row["size_bytes"],
                DiscoveryChange.current_etag == row.get("etag"),
            ).limit(1))
            if not duplicate:
                session.add(DiscoveryChange(source_id=source.id, discovery_job_id=job.id if job else None,
                                            object_key=row["object_key"], previous_size_bytes=prior.size_bytes,
                                            current_size_bytes=row["size_bytes"], previous_etag=prior.etag,
                                            current_etag=row.get("etag"), previous_version_id=prior.version_id,
                                            current_version_id=row.get("version_id"), previous_last_modified=prior.last_modified,
                                            current_last_modified=row.get("last_modified")))
                changed += 1
            continue
        # Even when it is still unassigned, retain a concise observation for
        # the operator. The row itself can safely be refreshed because no wave
        # evidence references it yet.
        session.add(DiscoveryChange(source_id=source.id, discovery_job_id=job.id if job else None,
                                    object_key=row["object_key"], change_type="UPDATED",
                                    previous_size_bytes=prior.size_bytes, current_size_bytes=row["size_bytes"],
                                    previous_etag=prior.etag, current_etag=row.get("etag"),
                                    previous_version_id=prior.version_id, current_version_id=row.get("version_id"),
                                    previous_last_modified=prior.last_modified, current_last_modified=row.get("last_modified")))
        for field in ("size_bytes", "version_id", "etag", "storage_class", "archive_status", "last_modified", "source_checksum", "checksum_algorithm"):
            if field in row and row[field] is not None:
                setattr(prior, field, row[field])
        updated += 1
        changed += 1
    if fresh:
        session.bulk_insert_mappings(ObjectRecord, fresh)
    if job:
        job.objects_new += new
        job.objects_updated += updated
        job.objects_changed += changed
    return new, updated, changed


class RuntimeSettings(Base):
    __tablename__ = "runtime_settings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, default=1)
    max_throughput_mbps: Mapped[int] = mapped_column(Integer, default=1100)
    multipart_part_size_mib: Mapped[int] = mapped_column(Integer, default=64)
    default_wave_size_bytes: Mapped[int] = mapped_column(BigInteger, default=10 * 1024**4)
    default_restore_days: Mapped[int] = mapped_column(Integer, default=7)
    default_restore_tier: Mapped[str] = mapped_column(String(16), default="BULK")
    task_lease_seconds: Mapped[int] = mapped_column(Integer, default=300)
    aws_migration_role_arn: Mapped[str] = mapped_column(String(2048), default="")
    aws_batch_role_arn: Mapped[str] = mapped_column(String(2048), default="")
    aws_control_bucket: Mapped[str] = mapped_column(String(255), default="")
    aws_control_prefix: Mapped[str] = mapped_column(String(1024), default="raijin-control/")
    preserve_s3_tags: Mapped[bool] = mapped_column(default=True)
    cost_estimation_enabled: Mapped[bool] = mapped_column(default=False)
    cost_include_aws_transfer_out: Mapped[bool] = mapped_column(default=True)
    cost_pricing_auto_refresh_enabled: Mapped[bool] = mapped_column(default=True)
    cost_pricing_refresh_days: Mapped[int] = mapped_column(Integer, default=7)
    activity_auto_refresh_enabled: Mapped[bool] = mapped_column(default=True)
    # This is intentionally independent of a migration-project pause. A deep
    # audit rereads OCI content and can be suspended without delaying restores
    # or the continuous transfer lane.
    deep_audit_queue_paused: Mapped[bool] = mapped_column(default=False)
    continuous_transfer_drain_requested: Mapped[bool] = mapped_column(default=False)
    continuous_transfer_drain_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    continuous_transfer_drain_completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    # The queue view refreshes several operational tables. Thirty seconds is
    # responsive enough for an operator while avoiding overlapping full-page
    # renders in browsers under load.
    activity_refresh_seconds: Mapped[int] = mapped_column(Integer, default=30)
    dynamic_wave_target_seconds: Mapped[int] = mapped_column(Integer, default=12 * 3600)
    dynamic_wave_max_objects: Mapped[int] = mapped_column(Integer, default=50000)
    dynamic_restore_safety_seconds: Mapped[int] = mapped_column(Integer, default=6 * 3600)
    dynamic_restore_horizon_waves: Mapped[int] = mapped_column(Integer, default=3)
    # Raikou starts with two restore slots and may grow only up to this
    # operator-defined ceiling after it has timing evidence.
    dynamic_restore_max_slots: Mapped[int] = mapped_column(Integer, default=4)
    continuous_transfer_min_buffer_seconds: Mapped[int] = mapped_column(Integer, default=3 * 3600)
    continuous_transfer_target_buffer_seconds: Mapped[int] = mapped_column(Integer, default=6 * 3600)
    continuous_transfer_max_buffer_seconds: Mapped[int] = mapped_column(Integer, default=24 * 3600)
    continuous_transfer_batch_max_objects: Mapped[int] = mapped_column(Integer, default=100)
    continuous_transfer_batch_max_bytes: Mapped[int] = mapped_column(BigInteger, default=1024**3)
    continuous_transfer_critical_batch_max_objects: Mapped[int] = mapped_column(Integer, default=20)
    continuous_transfer_critical_batch_max_bytes: Mapped[int] = mapped_column(BigInteger, default=256 * 1024**2)
    continuous_transfer_critical_priority: Mapped[int] = mapped_column(Integer, default=90)
    # When expiry risk exists, fewer simultaneous files receive larger shares
    # of the same aggregate link. Raikou starts here and expands only when
    # measured utilization proves that more streams are required.
    continuous_transfer_critical_initial_workers: Mapped[int] = mapped_column(Integer, default=8)
    continuous_transfer_min_marginal_gain_mbps: Mapped[float] = mapped_column(Float, default=5)
    # Legacy compatibility only. New planning uses the documented immutable
    # service windows in restore_forecast_seconds(); these columns remain so
    # historical deployments and already-persisted wave evidence are readable.
    restore_forecast_bulk_first_seconds: Mapped[int] = mapped_column(Integer, default=30 * 3600)
    restore_forecast_bulk_complete_seconds: Mapped[int] = mapped_column(Integer, default=48 * 3600)
    restore_forecast_standard_first_seconds: Mapped[int] = mapped_column(Integer, default=4 * 3600)
    restore_forecast_standard_complete_seconds: Mapped[int] = mapped_column(Integer, default=18 * 3600)
    # A PAR is a bearer capability. Only its encrypted form is persisted and
    # it is never included in API responses, diagnostics or application logs.
    diagnostic_par_encrypted: Mapped[str | None] = mapped_column(Text, nullable=True)
    # OCI returns a prefix PAR URL at /o/ without the prefix itself. Preserve
    # the non-secret configured prefix so every probe and bundle stays scoped.
    diagnostic_par_prefix: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class SourcePrefix(Base):
    """One durable S3 prefix belonging to a source migration scope."""
    __tablename__ = "source_prefixes"
    __table_args__ = (UniqueConstraint("source_id", "prefix", name="uq_source_prefixes_source_prefix"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id"), index=True)
    prefix: Mapped[str] = mapped_column(String(1024), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    source: Mapped[Source] = relationship(back_populates="prefixes")


def normalize_source_prefixes(prefixes: list[str] | None, legacy_prefix: str = "") -> list[str]:
    """Return a stable, non-overlapping source scope.

    Multiple prefixes are a union, never an instruction to repeatedly scan the
    same key.  Reject overlapping values inside one source because that would
    duplicate discovery, restore and transfer work.  Different test sources
    may intentionally overlap; the UI makes that operational risk explicit.
    """
    values = prefixes if prefixes else [legacy_prefix]
    normalized = sorted({str(value or "").strip().lstrip("/") for value in values})
    if not normalized:
        return [""]
    if "" in normalized and len(normalized) > 1:
        raise HTTPException(status_code=422, detail="A whole-bucket scope cannot be combined with other S3 prefixes")
    for index, prefix in enumerate(normalized):
        for other in normalized[index + 1:]:
            if other.startswith(prefix):
                raise HTTPException(status_code=422, detail=f"Overlapping S3 prefixes are not allowed in the same source: '{prefix}' and '{other}'")
    return normalized


def source_prefix_values(source: Source) -> list[str]:
    values = [row.prefix for row in source.prefixes]
    return normalize_source_prefixes(values, source.s3_prefix)


def source_key_in_scope(source: Source, object_key: str) -> bool:
    return any(not prefix or object_key.startswith(prefix) for prefix in source_prefix_values(source))


def normalize_destination_prefix(prefix: str | None) -> str:
    """Normalize the OCI route prefix without changing object-key semantics."""
    normalized = str(prefix or "").strip().strip("/")
    if "\x00" in normalized:
        raise ValueError("Destination prefix cannot contain a NUL byte")
    return normalized


def resolve_destination_object_key(source: Source, object_key: str) -> str:
    """Resolve the immutable OCI key to persist at discovery time."""
    key = str(object_key or "").lstrip("/")
    prefix = normalize_destination_prefix(source.destination_prefix)
    destination = f"{prefix}/{key}" if prefix else key
    if not destination or len(destination) > 2048:
        raise ValueError("Destination object key must contain 1–2048 characters")
    return destination


def object_destination_key(obj: ObjectRecord) -> str:
    """Read legacy records safely while online backfill is being adopted."""
    return obj.destination_object_key or obj.object_key


def destination_listing_prefix(source: Source) -> str:
    """Smallest OCI prefix that contains this source's routed objects."""
    prefix = normalize_destination_prefix(source.destination_prefix)
    return f"{prefix}/" if prefix else ""


def destination_prefixes_overlap(left: str | None, right: str | None) -> bool:
    """Whether two configured OCI routes can produce one equal object key.

    Routes are directory-like prefixes because resolution always inserts one
    slash before the original S3 key.  Literal string-prefix matching would
    incorrectly treat ``finance`` and ``financial`` as overlapping; only a
    shared directory boundary can collide.
    """
    left_normalized, right_normalized = (
        normalize_destination_prefix(left), normalize_destination_prefix(right)
    )
    return (
        not left_normalized or not right_normalized
        or left_normalized == right_normalized
        or left_normalized.startswith(f"{right_normalized}/")
        or right_normalized.startswith(f"{left_normalized}/")
    )


def project_destination_route_conflicts(session: Session, project_id: int,
                                        destination_bucket: str,
                                        destination_prefix: str,
                                        *, exclude_source_id: int | None = None) -> list[dict]:
    """Return active sources whose immutable OCI route can collide.

    ``project_id`` is retained in the API because the caller is adopting a
    project source.  OCI keys, however, do not contain that ID: routes must be
    globally unique among active sources sharing a destination bucket,
    including legacy sources with identity routing.
    """
    query = select(Source).where(
        Source.destination_bucket == destination_bucket,
        Source.archived_at.is_(None),
    )
    if exclude_source_id is not None:
        query = query.where(Source.id != exclude_source_id)
    requested = normalize_destination_prefix(destination_prefix)
    return [
        {"source_id": source.id, "source_name": source.name,
         "destination_bucket": source.destination_bucket,
         "requested_prefix": requested,
         "existing_prefix": normalize_destination_prefix(source.destination_prefix)}
        for source in session.scalars(query)
        if destination_prefixes_overlap(requested, source.destination_prefix)
    ]


def identity_destination_bucket_conflicts(session: Session, destination_bucket: str,
                                          *, identity_copy: bool,
                                          exclude_source_id: int | None = None) -> list[Source]:
    """Return durable source records that make an OCI destination unsafe.

    An identity copy owns an entire OCI bucket, including after it is archived:
    its historical objects retain the original S3 keys and a later source could
    otherwise overwrite them.  Ordinary prefixed routes remain governed by
    their existing active-route collision policy.
    """
    query = select(Source).where(Source.destination_bucket == destination_bucket)
    if exclude_source_id is not None:
        query = query.where(Source.id != exclude_source_id)
    rows = list(session.scalars(query))
    if identity_copy:
        return rows
    return [source for source in rows if source.destination_identity_copy]


def source_route_is_locked(session: Session, source_id: int) -> bool:
    """A project route is immutable once inventory or any wave exists."""
    return bool(
        session.scalar(select(ObjectRecord.id).where(ObjectRecord.source_id == source_id).limit(1))
        or session.scalar(select(Wave.id).where(Wave.source_id == source_id).limit(1))
    )


def source_project_move_eligibility(session: Session, source: Source) -> tuple[bool, str]:
    """Allow ownership reassignment through discovery and before execution.

    Project ownership is a reporting and admission boundary.  It can safely
    move before discovery, after a failed discovery, or after a completed
    discovery, as long as the source has not entered any wave, transfer queue
    or pipeline lifecycle.  This deliberately preserves an expensive (and
    possibly partial) discovery instead of forcing the operator to repeat it.
    """
    if source.migration_project_id is None:
        return False, "A source sem projeto deve ser associada pelo fluxo de adoção"
    if session.scalar(select(DiscoveryJob.id).where(
        DiscoveryJob.source_id == source.id,
        DiscoveryJob.state.in_([TaskState.READY, TaskState.RUNNING]),
    ).limit(1)):
        return False, "Há discovery ativo ou aguardando na fila"
    if session.scalar(select(Wave.id).where(Wave.source_id == source.id).limit(1)):
        return False, "A source já possui waves; a associação ao projeto é somente leitura"
    if session.scalar(select(TransferQueueItem.id).where(
        TransferQueueItem.source_id == source.id
    ).limit(1)):
        return False, "A source já possui itens na fila de transferência"
    if session.scalar(select(DynamicPipelineRun.id).where(
        DynamicPipelineRun.source_id == source.id
    ).limit(1)):
        return False, "A source já possui execução de pipeline"
    if source.status == "DISCOVERED":
        return True, "Discovery preservado; ainda não há waves, transfers ou pipeline"
    if source.status == "DISCOVERY_FAILED":
        return True, "Discovery com falha preservado; ainda não há waves, transfers ou pipeline"
    return True, "Ainda não há waves, transfers ou pipeline; a source pode trocar de projeto"


def migration_project_or_404(session: Session, project_id: int) -> MigrationProject:
    project = session.get(MigrationProject, project_id)
    if project is None:
        raise HTTPException(status_code=404, detail="Migration project not found")
    return project


def active_migration_project_or_409(session: Session, project_id: int) -> MigrationProject:
    project = migration_project_or_404(session, project_id)
    if project.archived_at is not None:
        raise HTTPException(status_code=409, detail="Archived migration projects cannot receive sources")
    return project


def normalized_project_destination_route(session: Session, migration_project_id: int | None,
                                         destination_bucket: str, destination_prefix: str,
                                         *, identity_copy: bool = False,
                                         exclude_source_id: int | None = None) -> tuple[MigrationProject | None, str]:
    """Validate a source's project-owned destination route.

    A legacy source has no project and must retain identity routing.  A
    project source must instead own an explicit, non-empty directory prefix;
    this makes its OCI address unambiguous before discovery freezes it.
    """
    try:
        normalized_prefix = normalize_destination_prefix(destination_prefix)
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    if migration_project_id is None:
        if identity_copy:
            raise HTTPException(
                status_code=422,
                detail="Identity destination copy requires an explicit migration project",
            )
        if normalized_prefix:
            raise HTTPException(
                status_code=422,
                detail="Destination prefix requires an explicit migration project",
            )
        return None, ""
    project = active_migration_project_or_409(session, migration_project_id)
    if identity_copy and normalized_prefix:
        raise HTTPException(
            status_code=422,
            detail="Identity destination copy must use the OCI bucket root",
        )
    if not identity_copy and not normalized_prefix:
        raise HTTPException(
            status_code=422,
            detail="Project sources require a non-empty destination prefix",
        )
    bucket_conflicts = identity_destination_bucket_conflicts(
        session, destination_bucket, identity_copy=identity_copy,
        exclude_source_id=exclude_source_id,
    )
    if bucket_conflicts:
        names = ", ".join(sorted({source.name for source in bucket_conflicts}))
        detail = (
            f"OCI destination bucket is reserved by identity copy source(s): {names}. "
            "Choose another bucket."
            if not identity_copy else
            f"Identity destination copy requires an exclusive OCI bucket; it is already used by source(s): {names}."
        )
        raise HTTPException(status_code=409, detail=detail)
    conflicts = project_destination_route_conflicts(
        session,
        project.id,
        destination_bucket,
        normalized_prefix,
        exclude_source_id=exclude_source_id,
    )
    if conflicts:
        names = ", ".join(sorted({item["source_name"] for item in conflicts}))
        raise HTTPException(
            status_code=409,
            detail=(
                f"OCI destination route overlaps source(s): {names}. "
                "Use a distinct directory prefix in this migration project."
            ),
        )
    return project, normalized_prefix


def s3_prefixes_overlap(left: str, right: str) -> bool:
    """Whether two normalized S3 prefix scopes can address the same key."""
    return not left or not right or left.startswith(right) or right.startswith(left)


def active_source_scope_conflicts(session: Session, bucket: str, prefixes: list[str],
                                  exclude_source_id: int | None = None) -> list[dict]:
    """Find active sources whose S3 scope intersects the requested scope.

    S3 has no folder boundary: ``app`` also includes ``app-images``.  The
    comparison intentionally follows S3's literal prefix semantics instead of
    inventing path semantics, so no object can be discovered twice unnoticed.
    """
    query = select(Source).where(Source.s3_bucket == bucket, Source.archived_at.is_(None))
    if exclude_source_id is not None:
        query = query.where(Source.id != exclude_source_id)
    conflicts: list[dict] = []
    for source in session.scalars(query):
        for requested in prefixes:
            for existing in source_prefix_values(source):
                if s3_prefixes_overlap(requested, existing):
                    conflicts.append({"source_id": source.id, "source_name": source.name,
                                      "requested_prefix": requested, "existing_prefix": existing})
    return conflicts


def require_non_overlapping_source_scope(session: Session, source: Source) -> None:
    """Block new operational work for an ambiguous active source scope."""
    # Scenario catalogs are isolated by execution. Equal effective bucket and
    # prefix labels in different scenarios cannot address the same object.
    conflicts = active_source_scope_conflicts(session, source.s3_bucket, source_prefix_values(source), source.id)
    if conflicts:
        names = ", ".join(sorted({item["source_name"] for item in conflicts}))
        raise HTTPException(
            status_code=409,
            detail=(f"S3 scope overlaps active source(s): {names}. Deactivate the conflicting source or remove the overlapping prefix."),
        )


class SourceCreate(BaseModel):
    name: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{1,127}$")
    s3_bucket: str
    # ``s3_prefix`` remains accepted for API compatibility; new callers use
    # the normalized list and may provide as many independent prefixes as
    # needed for one source scope.
    s3_prefix: str = ""
    s3_prefixes: list[str] = Field(default_factory=list, max_length=1000)
    aws_region: str
    aws_connection_id: int | None = None
    aws_connection_region_id: int | None = Field(default=None, gt=0)
    destination_bucket: str
    # Project adoption is explicit.  A source outside a project keeps the
    # legacy identity route and cannot accidentally acquire a destination
    # prefix through an ordinary source edit.
    migration_project_id: int | None = Field(default=None, ge=1)
    migration_project_name: str | None = Field(
        default=None, pattern=r"^[A-Za-z0-9][A-Za-z0-9 _-]{1,127}$"
    )
    destination_prefix: str = Field(default="", max_length=1024)
    destination_identity_copy: bool = False
    # Lower values are preferred only when deadline risk is equivalent.  The
    # default deliberately means "no business preference".
    business_priority: int = Field(default=999, ge=1, le=999)


class SourceUpdate(SourceCreate):
    pass


class MigrationProjectCreate(BaseModel):
    name: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9 _-]{1,127}$")
    selection_policy: str = Field(default="DEADLINE_FIRST", pattern="^(DEADLINE_FIRST)$")


class MigrationProjectUpdate(BaseModel):
    name: str | None = Field(default=None, pattern=r"^[A-Za-z0-9][A-Za-z0-9 _-]{1,127}$")
    selection_policy: str | None = Field(default=None, pattern="^(DEADLINE_FIRST)$")


class ProjectClosureIssueRequest(BaseModel):
    reason: str | None = Field(default=None, max_length=2000)
    generated_by: str = Field(default="operator", min_length=1, max_length=128)


class SourceProjectAdoption(BaseModel):
    migration_project_id: int = Field(ge=1)
    destination_prefix: str = Field(min_length=1, max_length=1024)


class HistoricalSourceProjectAssociation(BaseModel):
    """Attach existing evidence to a project without changing its OCI route."""
    migration_project_id: int = Field(ge=1)


class SourceProjectMove(BaseModel):
    """Move discovery-only source ownership without rewriting its inventory."""
    migration_project_id: int = Field(ge=1)


class LegacySourceConnectionMigration(BaseModel):
    """One-way adoption of a pre-connection source without changing audit data."""
    aws_connection_id: int = Field(gt=0)


class AwsConnectionCreate(BaseModel):
    secret_ocid: str = Field(min_length=20, max_length=255)
    # The OCI Vault Secret display name is the immutable connection identity.
    # ``label`` remains accepted temporarily for older API clients, but is not
    # used when registering a new connection.
    label: str = Field(default="", max_length=255)
    sts_endpoint_url: str | None = Field(default=None, max_length=2048)
    s3_endpoint_url: str | None = Field(default=None, max_length=2048)
    s3control_endpoint_url: str | None = Field(default=None, max_length=2048)
    s3_addressing_style: str = Field(default="auto", pattern="^(auto|virtual|path)$")
    tls_ca_bundle_path: str | None = Field(default=None, max_length=2048)


class InventoryManifestImport(BaseModel):
    manifest_uri: str = Field(min_length=10, max_length=4096)


class RediscoveryRequest(BaseModel):
    justification: str = Field(min_length=11, max_length=4000)


class RediscoveryManifestImport(InventoryManifestImport, RediscoveryRequest):
    pass


class CostPricingUpdate(BaseModel):
    currency: str = Field(default="USD", min_length=3, max_length=8, pattern=r"^[A-Za-z]{3,8}$")
    reference: str = Field(default="", max_length=1024)
    expected_restore_poll_cycles: int = Field(default=24, ge=1, le=1000)
    include_aws_transfer_out: bool = True
    include_oci_costs: bool = True
    aws_batch_job_usd: float | None = Field(default=None, ge=0)
    aws_batch_object_usd_per_1000: float | None = Field(default=None, ge=0)
    aws_s3_put_list_usd_per_1000: float | None = Field(default=None, ge=0)
    aws_s3_get_usd_per_1000: float | None = Field(default=None, ge=0)
    aws_glacier_bulk_retrieval_usd_per_gib: float | None = Field(default=None, ge=0)
    aws_glacier_standard_retrieval_usd_per_gib: float | None = Field(default=None, ge=0)
    aws_deep_archive_bulk_retrieval_usd_per_gib: float | None = Field(default=None, ge=0)
    aws_deep_archive_standard_retrieval_usd_per_gib: float | None = Field(default=None, ge=0)
    aws_transfer_out_usd_per_gib: float | None = Field(default=None, ge=0)
    aws_restore_temp_standard_usd_per_gib_month: float | None = Field(default=None, ge=0)
    oci_put_usd_per_10000: float | None = Field(default=None, ge=0)
    oci_get_usd_per_10000: float | None = Field(default=None, ge=0)
    oci_storage_usd_per_gib_month: float | None = Field(default=None, ge=0)


class AwsConnectionOperationalLimitsUpdate(BaseModel):
    discovery_requests_per_second: int = Field(default=10, ge=1, le=100)
    restore_poll_requests_per_second: int = Field(default=10, ge=1, le=100)
    restore_poll_concurrency: int = Field(default=10, ge=1, le=64)


class AwsConnectionRolesUpdate(BaseModel):
    migration_role_arn: str = Field(min_length=20, max_length=2048)
    batch_operations_role_arn: str = Field(min_length=20, max_length=2048)


class AwsConnectionRegionCreate(BaseModel):
    aws_region: str = Field(min_length=3, max_length=64)
    control_bucket: str = Field(min_length=3, max_length=255)
    sts_endpoint_url: str | None = Field(default=None, max_length=2048)
    s3_endpoint_url: str | None = Field(default=None, max_length=2048)
    s3control_endpoint_url: str | None = Field(default=None, max_length=2048)
    s3_addressing_style: str = Field(default="auto", pattern="^(auto|virtual|path)$")
    tls_ca_bundle_path: str | None = Field(default=None, max_length=2048)


class AwsConnectionRegionUpdate(AwsConnectionRegionCreate):
    active: bool = True


class InventoryItem(BaseModel):
    object_key: str
    size_bytes: int = Field(ge=0)
    version_id: str | None = None
    etag: str | None = None
    storage_class: str | None = None
    archive_status: str | None = None
    last_modified: datetime | None = None
    metadata_json: str = "{}"
    tags_json: str = "{}"
    source_checksum: str | None = None
    checksum_algorithm: str | None = None


class InventoryImport(BaseModel):
    items: list[InventoryItem] = Field(min_length=1, max_length=10000)


class WaveCreate(BaseModel):
    name: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{1,127}$")
    max_bytes: int = Field(gt=0, le=10 * 1024**4)
    restore_days: int = Field(ge=1, le=30)
    restore_tier: str = Field(pattern="^(BULK|STANDARD)$")
    storage_class: str = Field(default="", max_length=64)
    transfer_release_policy: str = Field(
        default="AFTER_ALL_RESTORED",
        pattern="^(AFTER_ALL_RESTORED|AS_OBJECTS_AVAILABLE)$",
    )


class WaveReprocessRequest(BaseModel):
    """Explicit approval is mandatory only when another paid restore is needed."""
    approve_new_restore: bool = False


class RestorePermissionTestRequest(BaseModel):
    """Explicit authorization for the one-object, billable restore preflight."""
    confirmed: bool = False
    restore_days: int = Field(ge=1, le=30)
    restore_tier: str = Field(pattern="^(BULK|STANDARD)$")


class AwsPermissionReportRetryRequest(BaseModel):
    """Retry the connection or source group owning an unsuccessful check."""
    scope: str = Field(pattern="^(CONNECTION|SOURCE)$")
    scope_id: int = Field(ge=1)


class AutomaticWaveCreate(BaseModel):
    max_bytes: int = Field(gt=0, le=10 * 1024**4)
    restore_days: int = Field(ge=1, le=30)
    restore_tier: str = Field(pattern="^(BULK|STANDARD)$")
    prefix: str = Field(default="", max_length=1024)
    storage_class: str = Field(default="", max_length=64)
    transfer_release_policy: str = Field(
        default="AFTER_ALL_RESTORED",
        pattern="^(AFTER_ALL_RESTORED|AS_OBJECTS_AVAILABLE)$",
    )


class PrioritizedWaveImport(BaseModel):
    """A plain-text, ordered list of S3 URIs selected for priority waves."""
    content: str = Field(min_length=1, max_length=8 * 1024 * 1024)
    max_bytes: int = Field(gt=0, le=10 * 1024**4)
    restore_days: int = Field(ge=1, le=30)
    restore_tier: str = Field(pattern="^(BULK|STANDARD)$")
    storage_class: str = Field(default="", max_length=64)
    transfer_release_policy: str = Field(
        default="AFTER_ALL_RESTORED",
        pattern="^(AFTER_ALL_RESTORED|AS_OBJECTS_AVAILABLE)$",
    )


class DynamicWaveCreate(BaseModel):
    """Start an adaptive dynamic pipeline; restore scheduling is mandatory."""
    restore_days: int = Field(ge=1, le=30)
    restore_tier: str = Field(pattern="^(BULK|STANDARD)$")
    prefix: str = Field(default="", max_length=1024)
    storage_class: str = Field(default="", max_length=64)


class ClaimRequest(BaseModel):
    worker_id: str = Field(min_length=1, max_length=128)
    lease_seconds: int = Field(default=300, ge=30, le=3600)


class TaskUpdate(BaseModel):
    worker_id: str = Field(min_length=1, max_length=128)
    error: str | None = Field(default=None, max_length=8000)
    retry_after_seconds: int = Field(default=300, ge=30, le=86400)


class RuntimeSettingsUpdate(BaseModel):
    # Reject retired controls explicitly.  Operational concurrency, the
    # dynamic pipeline and the real worker are no longer operator switches.
    model_config = ConfigDict(extra="forbid")

    max_throughput_mbps: int = Field(ge=1, le=1200)
    multipart_part_size_mib: int = Field(ge=16, le=512)
    default_wave_size_bytes: int = Field(gt=0, le=10 * 1024**4)
    default_restore_days: int = Field(ge=1, le=30)
    default_restore_tier: str = Field(pattern="^(BULK|STANDARD)$")
    task_lease_seconds: int = Field(ge=30, le=3600)
    preserve_s3_tags: bool = True
    cost_estimation_enabled: bool = False
    cost_include_aws_transfer_out: bool | None = None
    cost_pricing_auto_refresh_enabled: bool = True
    cost_pricing_refresh_days: int = Field(default=7, ge=1, le=90)
    dynamic_restore_safety_seconds: int = Field(default=6 * 3600, ge=0, le=7 * 24 * 3600)
    dynamic_restore_horizon_waves: int = Field(default=3, ge=1, le=20)
    dynamic_restore_max_slots: int = Field(default=4, ge=2, le=4)
    continuous_transfer_min_buffer_seconds: int = Field(default=3 * 3600, ge=0, le=7 * 24 * 3600)
    continuous_transfer_target_buffer_seconds: int = Field(default=6 * 3600, ge=0, le=7 * 24 * 3600)
    continuous_transfer_max_buffer_seconds: int = Field(default=24 * 3600, ge=0, le=14 * 24 * 3600)
    continuous_transfer_batch_max_objects: int = Field(default=100, ge=1, le=10_000)
    continuous_transfer_batch_max_bytes: int = Field(default=1024**3, ge=1024**2, le=10 * 1024**3)
    continuous_transfer_critical_batch_max_objects: int = Field(default=20, ge=1, le=1_000)
    continuous_transfer_critical_batch_max_bytes: int = Field(default=256 * 1024**2, ge=1024**2, le=10 * 1024**3)
    continuous_transfer_critical_priority: int = Field(default=90, ge=1, le=100)
    continuous_transfer_critical_initial_workers: int = Field(default=8, ge=1, le=64)
    continuous_transfer_min_marginal_gain_mbps: int = Field(default=5, ge=0, le=1200)


class GlobalOutboundCostUpdate(BaseModel):
    include_aws_transfer_out: bool


class ActivityRefreshSettingsUpdate(BaseModel):
    enabled: bool
    seconds: int = Field(ge=30, le=300)


class ConsolePresenceHeartbeat(BaseModel):
    session_id: str = Field(min_length=36, max_length=36)


class DeepAuditStart(BaseModel):
    confirmed: bool = False


class IntelligentTieringArchiveProbeRequest(BaseModel):
    """Explicit approval for a targeted HeadObject enrichment pass."""

    confirmed: bool = False


class ConsoleLoginRequest(BaseModel):
    username: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=1, max_length=1024)


class ConsoleMfaVerifyRequest(BaseModel):
    challenge_token: str = Field(min_length=32, max_length=256)
    code: str = Field(min_length=6, max_length=32)


class ConsoleMfaEnrollConfirm(BaseModel):
    code: str = Field(min_length=6, max_length=12)


class ConsoleMfaEnrollStart(BaseModel):
    label: str | None = Field(default=None, max_length=64)


class ConsolePasswordChange(BaseModel):
    current_password: str = Field(default="", max_length=1024)
    new_password: str = Field(min_length=14, max_length=1024)


class ConsoleProfileUpdate(BaseModel):
    first_name: str | None = Field(default=None, min_length=1, max_length=64)
    last_name: str | None = Field(default=None, min_length=1, max_length=64)


class ConsoleUserCreate(BaseModel):
    first_name: str = Field(min_length=1, max_length=64)
    last_name: str = Field(min_length=1, max_length=64)
    username: str = Field(min_length=3, max_length=320)
    password: str | None = Field(default=None, min_length=14, max_length=1024)
    role: ConsoleRole = ConsoleRole.VIEWER
    must_change_password: bool = True


class ConsoleUserUpdate(BaseModel):
    role: ConsoleRole | None = None
    enabled: bool | None = None
    password: str | None = Field(default=None, min_length=14, max_length=1024)
    must_change_password: bool | None = None
    first_name: str | None = Field(default=None, min_length=1, max_length=64)
    last_name: str | None = Field(default=None, min_length=1, max_length=64)


class ConsoleApplicationLogRequest(BaseModel):
    start_at: datetime
    end_at: datetime
    component: str = Field(default="all", max_length=48)
    level: str = Field(default="all", max_length=16)
    full_export: bool = False


class DiagnosticParUpdate(BaseModel):
    par_url: str = Field(min_length=32, max_length=3500)
    prefix: str = Field(min_length=1, max_length=1024)


class DiagnosticBundleRequest(BaseModel):
    start_at: datetime
    end_at: datetime


class ConsoleAuthSettingsUpdate(BaseModel):
    password_history_count: int = Field(ge=0, le=12)


class ConsoleWebBindUpdate(BaseModel):
    host: str = Field(min_length=1, max_length=64)
    port: int = Field(ge=1, le=65535)
    transport: str = Field(pattern="^(http|https)$")
    trusted_upstream_ips: list[str] = Field(default_factory=list, max_length=16)
    # A published-port change is not a hot reload: Podman's network is
    # deliberately recreated so stale port forwarding cannot survive it.
    confirm_network_recreation: bool = False
    confirmation_phrase: str = Field(default="", max_length=64)


class ConsoleUpdateApply(BaseModel):
    revision: str = Field(pattern=r"^[0-9a-f]{40}$")


class IntegrityEvidence(BaseModel):
    source_checksum: str | None = Field(default=None, max_length=256)
    destination_checksum: str | None = Field(default=None, max_length=256)
    checksum_algorithm: str = Field(pattern="^(SHA256|MD5)$")
    verified: bool
    error: str | None = Field(default=None, max_length=4000)


app = FastAPI(title="S3 to OCI Migration", version=RAIJIN_SERVICE_VERSION)
app.mount("/static", StaticFiles(directory="app/static"), name="static")

# Bounded in-memory request timing is intentionally separate from the audit
# trail. It captures whether a perceived console stall was API/database-side
# without retaining request bodies, query strings, client addresses or tokens.
API_TIMING_SAMPLES: deque[dict] = deque(maxlen=2_000)
API_TIMING_LOCK = Lock()


def diagnostic_api_path(path: str) -> str:
    """Normalize only numeric identifiers; never retain a query string."""
    return re.sub(r"(?<=/)[0-9]+(?=/|$)", ":id", path)


def api_latency_snapshot(limit: int = 1_000) -> dict:
    with API_TIMING_LOCK:
        samples = list(API_TIMING_SAMPLES)[-limit:]
    grouped: dict[tuple[str, str], list[float]] = {}
    for sample in samples:
        grouped.setdefault((sample["method"], sample["path"]), []).append(float(sample["elapsed_ms"]))
    endpoints = []
    for (method, path), elapsed in grouped.items():
        ordered = sorted(elapsed)
        percentile = lambda ratio: ordered[min(len(ordered) - 1, max(0, math.ceil(len(ordered) * ratio) - 1))]
        endpoints.append({
            "method": method, "path": path, "requests": len(elapsed),
            "mean_ms": round(sum(elapsed) / len(elapsed), 2),
            "p50_ms": round(percentile(.50), 2), "p95_ms": round(percentile(.95), 2),
            "max_ms": round(max(elapsed), 2),
        })
    return {
        "captured_at": utcnow(), "sample_capacity": API_TIMING_SAMPLES.maxlen,
        "samples": samples,
        "endpoints": sorted(endpoints, key=lambda row: row["max_ms"], reverse=True),
        "redaction": "Request bodies, query strings, client addresses, cookies and tokens are excluded.",
    }


@app.middleware("http")
async def api_timing_capture(request: FastAPIRequest, call_next):
    started = time.perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = int(response.status_code)
        return response
    finally:
        if request.url.path.startswith("/api/"):
            sample = {
                "at": utcnow().isoformat(), "method": request.method.upper(),
                "path": diagnostic_api_path(request.url.path), "status_code": status_code,
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
            }
            with API_TIMING_LOCK:
                API_TIMING_SAMPLES.append(sample)


@app.middleware("http")
async def console_cache_guard(request: FastAPIRequest, call_next):
    response = await call_next(request)
    # Sources, waves and tasks are operational state.  A browser must never
    # reuse an earlier /api/sources response after a scenario/source is
    # created, archived or otherwise changed.
    if request.url.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-store"
    return response


def auth_client_origin(request: FastAPIRequest) -> str:
    """Return a privacy-preserving origin fingerprint, trusting proxies explicitly."""
    peer = request.client.host if request.client else "unknown"
    candidate = peer
    for cidr in web_auth_settings.trusted_proxy_networks:
        import ipaddress
        try:
            trusted_peer = ipaddress.ip_address(peer) in ipaddress.ip_network(cidr, strict=False)
        except ValueError:
            trusted_peer = False
        if trusted_peer:
            candidate = (request.headers.get("x-forwarded-for", "").split(",", 1)[0].strip() or peer)
            break
    return hashlib.sha256(candidate.encode("utf-8")).hexdigest()


def auth_audit(session: Session, event_type: str, *, actor_user_id: int | None = None,
               target: str | None = None, result: str = "SUCCEEDED",
               request: FastAPIRequest | None = None, detail: dict | None = None) -> None:
    """Append only allowlisted operational evidence; never accept secret payloads."""
    actor_username = None
    if actor_user_id is not None:
        actor = session.get(ConsoleUser, actor_user_id)
        actor_username = actor.username if actor else None
    session.add(ConsoleAuthAuditEvent(
        actor_user_id=actor_user_id, event_type=event_type, target=target,
        actor_username=actor_username,
        result=result, origin_hash=auth_client_origin(request) if request else None,
        correlation_id=request.headers.get("x-request-id", "")[:64] or None if request else None,
        detail_json=json.dumps(detail or {}, sort_keys=True, separators=(",", ":")),
    ))


def auth_role_permits(role: str, required: ConsoleRole) -> bool:
    order = {ConsoleRole.VIEWER: 1, ConsoleRole.OPERATOR: 2, ConsoleRole.ADMIN: 3}
    try:
        return order[ConsoleRole(role)] >= order[required]
    except ValueError:
        return False


def login_throttled(failures_in_window: int, failures_in_short_window: int) -> bool:
    """Apply a short brake first, then a longer lockout without global state."""
    return (failures_in_window >= CONSOLE_LOGIN_MAX_FAILURES or
            failures_in_short_window >= CONSOLE_LOGIN_SOFT_FAILURES)


def auth_route_requirement(path: str, method: str) -> ConsoleRole | str | None:
    """Central deny-by-default route policy; keep worker APIs out of human RBAC."""
    # The login document has exactly one external script. Keep that minimal
    # asset public; every other console static asset remains session-protected.
    if path in {"/healthz", "/metrics", "/login", "/api/auth/login", "/api/auth/mfa/verify", "/static/login.js"}:
        return None
    if path in {"/api/auth/me", "/api/auth/logout", "/api/auth/password", "/api/auth/profile",
                "/api/auth/mfa/enrollment", "/api/auth/mfa/enrollment/confirm",
                "/api/auth/mfa/enrollment/qr"}:
        return ConsoleRole.VIEWER
    # Presence is a low-volume, anonymous console metric. It is emitted by
    # every authenticated browser and must not turn a VIEWER heartbeat into a
    # recurring authorization-denied audit event.
    if path == "/api/console-presence/heartbeat":
        return ConsoleRole.VIEWER
    if method == "POST" and re.fullmatch(r"/api/tasks/\d+/recover", path):
        return ConsoleRole.OPERATOR
    if path.startswith("/api/tasks/") and method != "GET" and path != "/api/tasks/recover":
        return "INTERNAL"
    if path.startswith("/api/admin/"):
        return ConsoleRole.ADMIN
    # These values are already rendered by the operational dashboard during
    # its initial refresh.  They contain no credential material, so read-only
    # access is appropriate for a VIEWER; mutations remain ADMIN-only.
    if path in {"/api/runtime", "/api/runtime/clock"}:
        return ConsoleRole.VIEWER
    if path in {"/api/settings", "/api/activity-refresh-settings"}:
        return ConsoleRole.VIEWER if method in {"GET", "HEAD", "OPTIONS"} else ConsoleRole.ADMIN
    if path.startswith("/api/global-aws-pricing") and method in {"GET", "HEAD", "OPTIONS"}:
        return ConsoleRole.VIEWER
    if path.startswith(("/api/oci/", "/api/aws-secrets", "/api/aws-connections", "/api/global-aws-pricing", "/api/legacy-aws/")):
        return ConsoleRole.ADMIN
    if path.startswith("/api/migration-projects") and method not in {"GET", "HEAD", "OPTIONS"}:
        return ConsoleRole.ADMIN
    if path.startswith("/api/"):
        return ConsoleRole.VIEWER if method in {"GET", "HEAD", "OPTIONS"} else ConsoleRole.OPERATOR
    if path == "/" or path.startswith("/static/"):
        return ConsoleRole.VIEWER
    return "DENY"


def auth_response(status_code: int, detail: str, *, redirect: bool = False) -> Response:
    if redirect:
        return RedirectResponse("/login", status_code=303)
    return JSONResponse(status_code=status_code, content={"detail": detail, "code": "AUTH_REQUIRED"})


def apply_console_security_headers(response: Response, path: str) -> Response:
    """Apply the same browser boundary to public and authenticated responses."""
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Content-Security-Policy"] = "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'"
    if path.startswith("/api/") or path in {"/", "/login"}:
        # An SSE stream must remain unbuffered by an intermediary; ordinary
        # API responses continue to be strictly non-cacheable.
        response.headers["Cache-Control"] = (
            "no-cache, no-transform" if response.media_type == "text/event-stream" else "no-store"
        )
    return response


@app.middleware("http")
async def console_authentication_guard(request: FastAPIRequest, call_next):
    """Enforce local browser sessions only after explicit opt-in configuration."""
    if not web_auth_settings.enabled:
        return await call_next(request)
    import ipaddress
    if web_auth_settings.transport == "http" and not ipaddress.ip_address(web_auth_settings.bind_host).is_loopback:
        peer = request.client.host if request.client else ""
        try:
            allowed = any(ipaddress.ip_address(peer) in ipaddress.ip_network(entry, strict=False)
                          for entry in web_auth_settings.trusted_upstream_networks)
        except ValueError:
            allowed = False
        if not allowed:
            return JSONResponse(status_code=403, content={"detail": "Console peer is not a configured TLS terminator"})
    path, method = request.url.path, request.method.upper()
    required = auth_route_requirement(path, method)
    if required is None:
        response = await call_next(request)
        return apply_console_security_headers(response, path)
    if required in {"INTERNAL", "DENY"}:
        return auth_response(404, "Endpoint is not available through the web console")

    token = request.cookies.get(CONSOLE_SESSION_COOKIE, "")
    now = utcnow()
    principal: dict | None = None
    session_id: int | None = None
    csrf_hash: str | None = None
    if token:
        with SessionLocal() as session:
            browser_session = session.scalar(select(ConsoleSession).where(
                ConsoleSession.token_hash == hash_opaque_token(token)
            ))
            if browser_session and browser_session.user and browser_session.user.enabled and \
                    browser_session.revoked_at is None and \
                    utc_timestamp(browser_session.idle_expires_at) > now and \
                    utc_timestamp(browser_session.expires_at) > now:
                user = browser_session.user
                principal = {"id": user.id, "username": user.username, "role": user.role,
                             "must_change_password": user.must_change_password, "mfa_enabled": user.mfa_enabled}
                session_id, csrf_hash = browser_session.id, browser_session.csrf_hash
                if (now - utc_timestamp(browser_session.last_seen_at)).total_seconds() >= 60:
                    browser_session.last_seen_at = now
                    browser_session.idle_expires_at = now + timedelta(minutes=web_auth_settings.session_idle_minutes)
                    session.commit()
            elif browser_session and browser_session.revoked_at is None:
                browser_session.revoked_at = now
                browser_session.revoke_reason = "expired_or_disabled"
        session.commit()
    if principal is None:
        response = auth_response(401, "Authentication required", redirect=not path.startswith("/api/"))
        response.delete_cookie(CONSOLE_SESSION_COOKIE, path="/")
        response.delete_cookie(CONSOLE_CSRF_COOKIE, path="/")
        return response
    request.state.console_principal = principal
    request.state.console_session_id = session_id
    if principal["must_change_password"] and path not in {"/", "/login", "/api/auth/me", "/api/auth/password", "/api/auth/logout"}:
        return JSONResponse(status_code=403, content={
            "detail": "Password change is required before using the console",
            "code": "PASSWORD_CHANGE_REQUIRED",
        })
    if not auth_role_permits(principal["role"], required):
        with SessionLocal() as session:
            auth_audit(session, "AUTHORIZATION_DENIED", actor_user_id=principal["id"], target=path,
                       result="DENIED", request=request, detail={"required_role": required.value})
            session.commit()
        return JSONResponse(status_code=403, content={"detail": "Insufficient console role", "code": "AUTH_FORBIDDEN"})
    if method not in {"GET", "HEAD", "OPTIONS"}:
        csrf = request.headers.get("x-raijin-csrf-token", "")
        if not csrf_hash or not csrf or not hmac.compare_digest(hash_opaque_token(csrf), csrf_hash):
            with SessionLocal() as session:
                auth_audit(session, "CSRF_REJECTED", actor_user_id=principal["id"], target=path,
                           result="DENIED", request=request)
                session.commit()
            return JSONResponse(status_code=403, content={"detail": "Invalid CSRF token", "code": "CSRF_REJECTED"})
    response = await call_next(request)
    return apply_console_security_headers(response, path)


def ensure_console_auth_bootstrap() -> None:
    """Create exactly one initial ADMIN when local authentication is enabled."""
    if not web_auth_settings.enabled:
        return
    with SessionLocal() as session:
        settings = session.get(ConsoleAuthSettings, 1)
        if settings is None:
            session.add(ConsoleAuthSettings(id=1))
        existing = session.scalar(select(ConsoleUser.id).limit(1))
        if existing is None:
            if not web_auth_settings.bootstrap_required:
                raise RuntimeError(
                    "Local web authentication has no console user; bootstrap must be re-enabled on loopback"
                )
            password = read_password_file(str(web_auth_settings.bootstrap_password_file))
            user = ConsoleUser(
                username=str(web_auth_settings.bootstrap_username),
                password_hash=PasswordHasher().hash(password),
                role=ConsoleRole.ADMIN,
                must_change_password=True,
            )
            session.add(user)
            session.flush()
            auth_audit(session, "BOOTSTRAP_ADMIN_CREATED", actor_user_id=user.id,
                       target=user.username, detail={"role": ConsoleRole.ADMIN.value})
        # Session tokens deliberately do not survive a service restart or a
        # database restore. This avoids reviving a browser credential from an
        # earlier operational epoch without introducing a second secret.
        session.execute(update(ConsoleSession).where(ConsoleSession.revoked_at.is_(None)).values(
            revoked_at=utcnow(), revoke_reason="service_restart"))
        session.commit()


@app.on_event("startup")
def create_schema() -> None:
    # A test execution process must prove it is talking to the expected external
    # backend before touching its isolated schema. Operations may still be
    # disabled while the following provider emulator phases are being implemented.
    cloud_backend.readiness(require_operations=False)
    # Production schema changes are versioned and serialized by the explicit
    # migrator. The startup call is intentionally idempotent for development
    # and direct execution; managed runtime invokes the same migrator before
    # starting this API container.
    migrate_production_schema(engine, Base.metadata)
    # Compatibility bridge for the homologation schema created before the
    # revision table existed. It is idempotent and remains only until that
    # environment has completed this first versioned release.
    # ``create_all`` does not alter the singleton on an upgraded deployment.
    # Add this auth-policy column before bootstrap reads the mapped row.
    existing_auth_columns = {
        column["name"] for column in inspect(engine).get_columns("console_auth_settings")
    }
    if "password_history_count" not in existing_auth_columns:
        with engine.begin() as connection:
            connection.execute(text(
                "ALTER TABLE console_auth_settings "
                "ADD COLUMN password_history_count INTEGER NOT NULL DEFAULT 3"
            ))
    existing_console_user_columns = {
        column["name"] for column in inspect(engine).get_columns("console_users")
    }
    with engine.begin() as connection:
        for column, sql_type in {
            "display_name": "VARCHAR(128)",
            "email": "VARCHAR(320)",
            "mfa_secret_encrypted": "VARCHAR(512)",
            "mfa_pending_secret_encrypted": "VARCHAR(512)",
            "mfa_pending_label": "VARCHAR(64)",
            "mfa_enabled": "BOOLEAN NOT NULL DEFAULT FALSE",
        }.items():
            if column not in existing_console_user_columns:
                connection.execute(text(f"ALTER TABLE console_users ADD COLUMN {column} {sql_type}"))
        # Console usernames originally fit only short aliases. Widening this
        # column is safe and allows a full corporate e-mail login without
        # changing existing identities or the unique index.
        username_column = next(
            # Keep the inspection on this transaction's connection.  An
            # additive ALTER above holds an ACCESS EXCLUSIVE lock; reflecting
            # through ``engine`` would check out a second connection and wait
            # on our own uncommitted lock until the runtime health timeout.
            (column for column in inspect(connection).get_columns("console_users") if column["name"] == "username"),
            None,
        )
        if engine.dialect.name == "postgresql" and username_column and getattr(username_column["type"], "length", None) != 320:
            connection.execute(text("ALTER TABLE console_users ALTER COLUMN username TYPE VARCHAR(320)"))
    existing_audit_columns = {
        column["name"] for column in inspect(engine).get_columns("console_auth_audit_events")
    }
    if "actor_username" not in existing_audit_columns:
        with engine.begin() as connection:
            connection.execute(text(
                "ALTER TABLE console_auth_audit_events ADD COLUMN actor_username VARCHAR(320)"
            ))
            # Backfill is safe and preserves the visible actor for all
            # evidence that predates the additive column.
            connection.execute(text(
                "UPDATE console_auth_audit_events "
                "SET actor_username = (SELECT username FROM console_users "
                "WHERE console_users.id = console_auth_audit_events.actor_user_id) "
                "WHERE actor_user_id IS NOT NULL AND actor_username IS NULL"
            ))
    ensure_console_auth_bootstrap()
    migrate_legacy_mfa_authenticators()
    # Lightweight additive migrations keep the single-VM deployment upgradeable. No
    # destructive schema operation is performed automatically.
    expected_columns = {
        "is_current_revision": "BOOLEAN NOT NULL DEFAULT TRUE",
        "previous_object_id": "BIGINT",
        "superseded_at": "TIMESTAMP WITH TIME ZONE",
        "destination_object_key": "VARCHAR(2048) NOT NULL DEFAULT ''",
        "source_checksum": "VARCHAR(256)",
        "destination_checksum": "VARCHAR(256)",
        "checksum_algorithm": "VARCHAR(32)",
        "archive_status": "VARCHAR(32)",
        "restore_requested_at": "TIMESTAMP WITH TIME ZONE",
        "restore_attempt_id": "BIGINT",
        "restored_at": "TIMESTAMP WITH TIME ZONE",
        "restore_expires_at": "TIMESTAMP WITH TIME ZONE",
        "transferred_at": "TIMESTAMP WITH TIME ZONE",
        "transfer_started_at": "TIMESTAMP WITH TIME ZONE",
        "transfer_elapsed_seconds": "DOUBLE PRECISION NOT NULL DEFAULT 0",
        "planned_transfer_seconds": "DOUBLE PRECISION NOT NULL DEFAULT 0",
        "transfer_progress_bytes": "BIGINT NOT NULL DEFAULT 0",
        "transfer_progress_at": "TIMESTAMP WITH TIME ZONE",
        "transfer_rate_mbps": "DOUBLE PRECISION NOT NULL DEFAULT 0",
        "delivery_integrity_algorithm": "VARCHAR(32)",
        "delivery_integrity_checksum": "VARCHAR(256)",
        "delivery_integrity_status": "VARCHAR(32)",
        "delivery_integrity_verified_at": "TIMESTAMP WITH TIME ZONE",
        "multipart_upload_id": "VARCHAR(255)",
        "multipart_part_size": "INTEGER",
        "multipart_parts_json": "TEXT NOT NULL DEFAULT '{}'",
        "multipart_updated_at": "TIMESTAMP WITH TIME ZONE",
        "audit_started_at": "TIMESTAMP WITH TIME ZONE",
        "audit_progress_bytes": "BIGINT NOT NULL DEFAULT 0",
        "audit_progress_at": "TIMESTAMP WITH TIME ZONE",
        "audit_rate_mbps": "DOUBLE PRECISION NOT NULL DEFAULT 0",
        "integrity_verified_at": "TIMESTAMP WITH TIME ZONE",
        "integrity_error": "TEXT",
    }
    existing_columns = {column["name"] for column in inspect(engine).get_columns("objects")}
    runtime_columns = {
        "aws_migration_role_arn": "VARCHAR(2048) NOT NULL DEFAULT ''",
        "aws_batch_role_arn": "VARCHAR(2048) NOT NULL DEFAULT ''",
        "aws_control_bucket": "VARCHAR(255) NOT NULL DEFAULT ''",
        "aws_control_prefix": "VARCHAR(1024) NOT NULL DEFAULT 'raijin-control/'",
        "preserve_s3_tags": "BOOLEAN NOT NULL DEFAULT TRUE",
        "cost_estimation_enabled": "BOOLEAN NOT NULL DEFAULT FALSE",
        "cost_include_aws_transfer_out": "BOOLEAN NOT NULL DEFAULT TRUE",
        "cost_pricing_auto_refresh_enabled": "BOOLEAN NOT NULL DEFAULT TRUE",
        "cost_pricing_refresh_days": "INTEGER NOT NULL DEFAULT 7",
        "multipart_part_size_mib": "INTEGER NOT NULL DEFAULT 64",
        "activity_auto_refresh_enabled": "BOOLEAN NOT NULL DEFAULT TRUE",
        "deep_audit_queue_paused": "BOOLEAN NOT NULL DEFAULT FALSE",
        "continuous_transfer_drain_requested": "BOOLEAN NOT NULL DEFAULT FALSE",
        "continuous_transfer_drain_requested_at": "TIMESTAMP WITH TIME ZONE",
        "continuous_transfer_drain_completed_at": "TIMESTAMP WITH TIME ZONE",
        "activity_refresh_seconds": "INTEGER NOT NULL DEFAULT 30",
        "dynamic_wave_target_seconds": "INTEGER NOT NULL DEFAULT 43200",
        "dynamic_wave_max_objects": "INTEGER NOT NULL DEFAULT 50000",
        "dynamic_restore_safety_seconds": "INTEGER NOT NULL DEFAULT 21600",
        "dynamic_restore_horizon_waves": "INTEGER NOT NULL DEFAULT 3",
        "dynamic_restore_max_slots": "INTEGER NOT NULL DEFAULT 4",
        "continuous_transfer_min_buffer_seconds": "INTEGER NOT NULL DEFAULT 10800",
        "continuous_transfer_target_buffer_seconds": "INTEGER NOT NULL DEFAULT 21600",
        "continuous_transfer_max_buffer_seconds": "INTEGER NOT NULL DEFAULT 86400",
        "continuous_transfer_batch_max_objects": "INTEGER NOT NULL DEFAULT 100",
        "continuous_transfer_batch_max_bytes": "BIGINT NOT NULL DEFAULT 1073741824",
        "continuous_transfer_critical_batch_max_objects": "INTEGER NOT NULL DEFAULT 20",
        "continuous_transfer_critical_batch_max_bytes": "BIGINT NOT NULL DEFAULT 268435456",
        "continuous_transfer_critical_priority": "INTEGER NOT NULL DEFAULT 90",
        "continuous_transfer_critical_initial_workers": "INTEGER NOT NULL DEFAULT 8",
        "continuous_transfer_min_marginal_gain_mbps": "DOUBLE PRECISION NOT NULL DEFAULT 5",
        "restore_forecast_bulk_first_seconds": "INTEGER NOT NULL DEFAULT 108000",
        "restore_forecast_bulk_complete_seconds": "INTEGER NOT NULL DEFAULT 172800",
        "restore_forecast_standard_first_seconds": "INTEGER NOT NULL DEFAULT 14400",
        "restore_forecast_standard_complete_seconds": "INTEGER NOT NULL DEFAULT 64800",
    }
    source_columns = {"discovery_requested_at": "TIMESTAMP WITH TIME ZONE", "discovery_started_at": "TIMESTAMP WITH TIME ZONE", "discovery_elapsed_seconds": "DOUBLE PRECISION NOT NULL DEFAULT 0", "discovery_completed_at": "TIMESTAMP WITH TIME ZONE", "discovery_error": "TEXT", "discovery_continuation_token": "TEXT", "discovery_prefix_index": "INTEGER NOT NULL DEFAULT 0", "discovery_pages_completed": "INTEGER NOT NULL DEFAULT 0", "discovery_size_bytes": "BIGINT", "last_discovery_mode": "VARCHAR(32)", "discovery_generation": "INTEGER NOT NULL DEFAULT 0", "aws_connection_id": "INTEGER", "aws_connection_region_id": "INTEGER", "aws_endpoint_snapshot_json": "TEXT NOT NULL DEFAULT '{}'", "aws_bucket_region": "VARCHAR(64)", "migration_project_id": "BIGINT", "destination_prefix": "VARCHAR(1024) NOT NULL DEFAULT ''", "destination_identity_copy": "BOOLEAN NOT NULL DEFAULT FALSE", "business_priority": "INTEGER NOT NULL DEFAULT 999", "continuous_transfer_drain_requested": "BOOLEAN NOT NULL DEFAULT FALSE", "continuous_transfer_drain_requested_at": "TIMESTAMP WITH TIME ZONE", "continuous_transfer_drain_completed_at": "TIMESTAMP WITH TIME ZONE"}
    source_columns["archived_at"] = "TIMESTAMP WITH TIME ZONE"
    source_columns.update({"destination_validation_at": "TIMESTAMP WITH TIME ZONE", "destination_validation_status": "VARCHAR(32)", "destination_missing_count": "INTEGER NOT NULL DEFAULT 0", "destination_size_mismatch_count": "INTEGER NOT NULL DEFAULT 0", "destination_metadata_mismatch_count": "INTEGER NOT NULL DEFAULT 0", "destination_extra_count": "INTEGER NOT NULL DEFAULT 0", "destination_found_count": "BIGINT", "destination_found_bytes": "BIGINT", "destination_missing_bytes": "BIGINT", "destination_size_mismatch_bytes": "BIGINT", "completion_estimate_created_at": "TIMESTAMP WITH TIME ZONE", "completion_estimated_transfer_seconds": "DOUBLE PRECISION", "completion_estimate_json": "TEXT NOT NULL DEFAULT '{}'"})
    wave_columns = {"batch_job_id": "VARCHAR(128)", "batch_job_status": "VARCHAR(64)", "manifest_key": "VARCHAR(2048)", "manifest_etag": "VARCHAR(128)", "last_poll_at": "TIMESTAMP WITH TIME ZONE", "poll_count": "INTEGER NOT NULL DEFAULT 0", "pipeline_run_id": "BIGINT", "availability_head_requests": "BIGINT NOT NULL DEFAULT 0", "availability_poll_elapsed_seconds": "DOUBLE PRECISION NOT NULL DEFAULT 0", "availability_throttle_retries": "INTEGER NOT NULL DEFAULT 0", "last_availability_poll_objects": "INTEGER NOT NULL DEFAULT 0", "last_availability_poll_seconds": "DOUBLE PRECISION NOT NULL DEFAULT 0", "planner_mode": "VARCHAR(32) NOT NULL DEFAULT 'MANUAL'", "predicted_transfer_seconds": "DOUBLE PRECISION NOT NULL DEFAULT 0", "prediction_samples": "INTEGER NOT NULL DEFAULT 0", "predicted_restore_first_seconds": "DOUBLE PRECISION NOT NULL DEFAULT 0", "predicted_restore_complete_seconds": "DOUBLE PRECISION NOT NULL DEFAULT 0", "predicted_restore_confidence_seconds": "DOUBLE PRECISION NOT NULL DEFAULT 0", "active_transfer_workers": "INTEGER NOT NULL DEFAULT 0", "planned_restore_at": "TIMESTAMP WITH TIME ZONE", "restore_submission_deadline_at": "TIMESTAMP WITH TIME ZONE", "planned_transfer_start_at": "TIMESTAMP WITH TIME ZONE", "restore_observed_at": "TIMESTAMP WITH TIME ZONE", "first_restore_available_at": "TIMESTAMP WITH TIME ZONE", "last_restore_available_at": "TIMESTAMP WITH TIME ZONE", "transfer_observed_started_at": "TIMESTAMP WITH TIME ZONE", "transfer_observed_completed_at": "TIMESTAMP WITH TIME ZONE", "transfer_clock_held": "BOOLEAN NOT NULL DEFAULT FALSE", "restore_reapproval_required": "BOOLEAN NOT NULL DEFAULT FALSE", "restore_reapproval_reason": "TEXT", "restore_reapproval_detected_at": "TIMESTAMP WITH TIME ZONE", "transfer_release_policy": "VARCHAR(32) NOT NULL DEFAULT 'AS_OBJECTS_AVAILABLE'"}
    existing_runtime_columns = {column["name"] for column in inspect(engine).get_columns("runtime_settings")}
    existing_source_columns = {column["name"] for column in inspect(engine).get_columns("sources")}
    existing_project_columns = {column["name"] for column in inspect(engine).get_columns("migration_projects")}
    existing_wave_columns = {column["name"] for column in inspect(engine).get_columns("waves")}
    existing_bucket_columns = {column["name"] for column in inspect(engine).get_columns("oci_bucket_cache")}
    existing_cost_pricing_columns = {column["name"] for column in inspect(engine).get_columns("cost_pricing")}
    existing_discovery_job_columns = {column["name"] for column in inspect(engine).get_columns("discovery_jobs")}
    existing_connection_columns = {column["name"] for column in inspect(engine).get_columns("aws_connections")}
    existing_run_columns = {column["name"] for column in inspect(engine).get_columns("dynamic_pipeline_runs")}
    existing_restore_attempt_columns = {column["name"] for column in inspect(engine).get_columns("restore_attempts")}
    existing_lane_columns = {column["name"] for column in inspect(engine).get_columns("transfer_queue_items")}
    existing_lane_foreign_keys = {
        foreign_key.get("name") for foreign_key in inspect(engine).get_foreign_keys("transfer_queue_items")
    }
    existing_dispatch_columns = {column["name"] for column in inspect(engine).get_columns("transfer_dispatch_batches")}
    existing_autoscale_columns = {column["name"] for column in inspect(engine).get_columns("transfer_autoscale_states")}
    existing_discovery_change_columns = {column["name"] for column in inspect(engine).get_columns("discovery_changes")}
    existing_event_columns = {column["name"] for column in inspect(engine).get_columns("events")}
    with engine.begin() as connection:
        if engine.dialect.name == "postgresql" and "test execution_enabled" in existing_runtime_columns:
            connection.execute(text("ALTER TABLE runtime_settings DROP COLUMN test execution_enabled"))
        for column, sql_type in expected_columns.items():
            if column not in existing_columns:
                connection.execute(text(f"ALTER TABLE objects ADD COLUMN {column} {sql_type}"))
        # Existing records were transferred under identity routing. Persist
        # that exact historical destination before any future route exists.
        connection.execute(text("""
            UPDATE objects
            SET destination_object_key = object_key
            WHERE destination_object_key IS NULL OR destination_object_key = ''
        """))
        for column, sql_type in runtime_columns.items():
            if column not in existing_runtime_columns:
                connection.execute(text(f"ALTER TABLE runtime_settings ADD COLUMN {column} {sql_type}"))
        for column, sql_type in {
            "baseline_noise_mbps": "DOUBLE PRECISION NOT NULL DEFAULT 0",
            "decision_ceiling_mbps": "DOUBLE PRECISION NOT NULL DEFAULT 0",
        }.items():
            if column not in existing_autoscale_columns:
                connection.execute(text(
                    f"ALTER TABLE transfer_autoscale_states ADD COLUMN {column} {sql_type}"
                ))
        # A legacy ``sources`` table exists before Base.metadata.create_all()
        # learns about project ownership. Add its new columns before any lane
        # backfill reads them. PostgreSQL validates column names when the
        # UPDATE is planned, even when no historical row belongs to a project.
        for column, sql_type in source_columns.items():
            if column not in existing_source_columns:
                connection.execute(text(f"ALTER TABLE sources ADD COLUMN {column} {sql_type}"))
        for column, sql_type in {
            "continuous_transfer_drain_requested": "BOOLEAN NOT NULL DEFAULT FALSE",
            "continuous_transfer_drain_requested_at": "TIMESTAMP WITH TIME ZONE",
            "continuous_transfer_drain_completed_at": "TIMESTAMP WITH TIME ZONE",
        }.items():
            if column not in existing_project_columns:
                connection.execute(text(f"ALTER TABLE migration_projects ADD COLUMN {column} {sql_type}"))
        lane_columns = {
            "project_id": "BIGINT",
            "dispatch_batch_id": "BIGINT",
            "preemption_cooldown_until": "TIMESTAMP WITH TIME ZONE",
            "preemption_successor_item_id": "BIGINT",
            "preemption_requested_at": "TIMESTAMP WITH TIME ZONE",
        }
        for column, sql_type in lane_columns.items():
            if column not in existing_lane_columns:
                connection.execute(text(f"ALTER TABLE transfer_queue_items ADD COLUMN {column} {sql_type}"))
        # Project adoption is prohibited once inventory or a wave exists, so
        # this is both a safe historical backfill and a guard for databases
        # upgraded between the routing and global-lane releases.
        connection.execute(text("""
            UPDATE transfer_queue_items
            SET project_id = (
                SELECT migration_project_id FROM sources
                WHERE sources.id = transfer_queue_items.source_id
            )
            WHERE project_id IS NULL
              AND EXISTS (
                  SELECT 1 FROM sources
                  WHERE sources.id = transfer_queue_items.source_id
                    AND sources.migration_project_id IS NOT NULL
              )
        """))
        for column, sql_type in {
            "observed_lane_mbps": "DOUBLE PRECISION NOT NULL DEFAULT 0",
            "observed_per_raiju_mbps": "DOUBLE PRECISION NOT NULL DEFAULT 0",
            "observed_at": "TIMESTAMP WITH TIME ZONE",
            "active_workers": "INTEGER NOT NULL DEFAULT 0",
            "effective_worker_cap": "INTEGER NOT NULL DEFAULT 0",
            "host_capacity_factor": "DOUBLE PRECISION NOT NULL DEFAULT 1",
            "host_capacity_reason": "TEXT",
            "marginal_gain_mbps": "DOUBLE PRECISION NOT NULL DEFAULT 0",
            "autoscale_reason": "TEXT",
        }.items():
            if column not in existing_dispatch_columns:
                connection.execute(text(f"ALTER TABLE transfer_dispatch_batches ADD COLUMN {column} {sql_type}"))
        for column, sql_type in {"migration_project_id": "BIGINT"}.items():
            if column not in existing_event_columns:
                connection.execute(text(f"ALTER TABLE events ADD COLUMN {column} {sql_type}"))
        connection.execute(text(
            "CREATE INDEX IF NOT EXISTS ix_objects_source_destination_key_id "
            "ON objects (source_id, destination_object_key, id)"
        ))
        for column, sql_type in {
            "priority_details_json": "TEXT NOT NULL DEFAULT '{}'",
            "last_dispatched_at": "TIMESTAMP WITH TIME ZONE",
            "preemption_count": "INTEGER NOT NULL DEFAULT 0",
        }.items():
            if column not in existing_lane_columns:
                connection.execute(text(f"ALTER TABLE transfer_queue_items ADD COLUMN {column} {sql_type}"))
        # New PostgreSQL writes gain referential protection without making a
        # legacy upgrade fail because of historical rows that predate projects.
        # The normal backfill above repairs the known project-owned rows.
        if (engine.dialect.name == "postgresql"
                and "fk_transfer_queue_items_project" not in existing_lane_foreign_keys):
            connection.execute(text(
                "ALTER TABLE transfer_queue_items "
                "ADD CONSTRAINT fk_transfer_queue_items_project "
                "FOREIGN KEY (project_id) REFERENCES migration_projects(id) NOT VALID"
            ))
        # Preserve visibility for discoveries completed before elapsed-time was
        # introduced.  New/retried discoveries use precise accumulated work
        # time; this one-time backfill is the best durable historical value.
        if engine.dialect.name == "postgresql":
            connection.execute(text("""
                UPDATE sources
                SET discovery_elapsed_seconds = EXTRACT(EPOCH FROM (discovery_completed_at - discovery_requested_at))
                WHERE discovery_elapsed_seconds = 0
                  AND discovery_completed_at IS NOT NULL
                  AND discovery_requested_at IS NOT NULL
            """))
        elif engine.dialect.name == "sqlite":
            connection.execute(text("""
                UPDATE sources
                SET discovery_elapsed_seconds = (julianday(discovery_completed_at) - julianday(discovery_requested_at)) * 86400.0
                WHERE discovery_elapsed_seconds = 0
                  AND discovery_completed_at IS NOT NULL
                  AND discovery_requested_at IS NOT NULL
            """))
        for column, sql_type in wave_columns.items():
            if column not in existing_wave_columns:
                connection.execute(text(f"ALTER TABLE waves ADD COLUMN {column} {sql_type}"))
        for column, sql_type in {
            "discovery_requests_per_second": "INTEGER NOT NULL DEFAULT 10",
            "restore_poll_requests_per_second": "INTEGER NOT NULL DEFAULT 10",
            "restore_poll_concurrency": "INTEGER NOT NULL DEFAULT 10",
            "sts_endpoint_url": "VARCHAR(2048)",
            "s3_endpoint_url": "VARCHAR(2048)",
            "s3control_endpoint_url": "VARCHAR(2048)",
            "s3_addressing_style": "VARCHAR(16) NOT NULL DEFAULT 'auto'",
            "tls_ca_bundle_path": "VARCHAR(2048)",
            "migration_role_arn": "VARCHAR(2048) NOT NULL DEFAULT ''",
            "batch_operations_role_arn": "VARCHAR(2048) NOT NULL DEFAULT ''",
        }.items():
            if column not in existing_connection_columns:
                connection.execute(text(f"ALTER TABLE aws_connections ADD COLUMN {column} {sql_type}"))
        # Seed the new regional profiles from the configuration that has
        # already been used in production.  The worker does not consume these
        # rows until phase 2, so this is an additive, reversible migration.
        connection.execute(text("""
            INSERT INTO aws_connection_regions
                (aws_connection_id, aws_region, control_bucket, sts_endpoint_url,
                 s3_endpoint_url, s3control_endpoint_url, s3_addressing_style,
                 tls_ca_bundle_path, active, created_at, updated_at)
            SELECT id, default_region, control_bucket, sts_endpoint_url,
                   s3_endpoint_url, s3control_endpoint_url, s3_addressing_style,
                   tls_ca_bundle_path, TRUE, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            FROM aws_connections
            WHERE default_region <> ''
              AND NOT EXISTS (
                  SELECT 1 FROM aws_connection_regions region
                  WHERE region.aws_connection_id = aws_connections.id
                    AND region.aws_region = aws_connections.default_region
              )
        """))
        connection.execute(text("""
            UPDATE sources
            SET aws_connection_region_id = (
                SELECT region.id FROM aws_connection_regions region
                WHERE region.aws_connection_id = sources.aws_connection_id
                  AND region.aws_region = sources.aws_region
            )
            WHERE aws_connection_region_id IS NULL
              AND aws_connection_id IS NOT NULL
        """))
        for column, sql_type in {
            "restore_horizon_waves": "INTEGER NOT NULL DEFAULT 3",
            "selection_prefix": "VARCHAR(1024) NOT NULL DEFAULT ''",
            "selection_storage_class": "VARCHAR(64) NOT NULL DEFAULT ''",
            "discovery_generation": "INTEGER NOT NULL DEFAULT 0",
            "next_sequence": "INTEGER NOT NULL DEFAULT 1",
        }.items():
            if column not in existing_run_columns:
                connection.execute(text(f"ALTER TABLE dynamic_pipeline_runs ADD COLUMN {column} {sql_type}"))
        for column, sql_type in {
            "batch_describe_requests": "INTEGER NOT NULL DEFAULT 0",
            "completion_report_list_requests": "INTEGER NOT NULL DEFAULT 0",
            "completion_report_get_requests": "INTEGER NOT NULL DEFAULT 0",
        }.items():
            if column not in existing_restore_attempt_columns:
                connection.execute(text(f"ALTER TABLE restore_attempts ADD COLUMN {column} {sql_type}"))
        if "include_aws_transfer_out" not in existing_cost_pricing_columns:
            connection.execute(text("ALTER TABLE cost_pricing ADD COLUMN include_aws_transfer_out BOOLEAN NOT NULL DEFAULT TRUE"))
        if "include_oci_costs" not in existing_cost_pricing_columns:
            connection.execute(text("ALTER TABLE cost_pricing ADD COLUMN include_oci_costs BOOLEAN NOT NULL DEFAULT TRUE"))
        if "compartment_name" not in existing_bucket_columns:
            connection.execute(text("ALTER TABLE oci_bucket_cache ADD COLUMN compartment_name VARCHAR(255)"))
        for column, sql_type in {
            "mode": "VARCHAR(32) NOT NULL DEFAULT 'REMOTE_LIST'",
            "inventory_manifest_uri": "VARCHAR(4096)",
            "inventory_file_index": "INTEGER NOT NULL DEFAULT 0",
            "inventory_rows_completed": "BIGINT NOT NULL DEFAULT 0",
            "checkpoint_pages_completed": "INTEGER NOT NULL DEFAULT 0",
            "checkpoint_objects_observed": "BIGINT NOT NULL DEFAULT 0",
            "checkpoint_bytes_observed": "BIGINT NOT NULL DEFAULT 0",
            "checkpoint_target_objects": "BIGINT",
            "processing_started_at": "TIMESTAMP WITH TIME ZONE",
            "checkpoint_prefix": "VARCHAR(1024)",
            "checkpoint_recorded_at": "TIMESTAMP WITH TIME ZONE",
            "is_rediscovery": "BOOLEAN NOT NULL DEFAULT FALSE",
            "justification": "TEXT",
            "objects_new": "BIGINT NOT NULL DEFAULT 0",
            "objects_updated": "BIGINT NOT NULL DEFAULT 0",
            "objects_changed": "BIGINT NOT NULL DEFAULT 0",
        }.items():
            if column not in existing_discovery_job_columns:
                connection.execute(text(f"ALTER TABLE discovery_jobs ADD COLUMN {column} {sql_type}"))
        for column, sql_type in {
            "previous_version_id": "VARCHAR(1024)", "current_version_id": "VARCHAR(1024)",
            "previous_last_modified": "TIMESTAMP WITH TIME ZONE", "current_last_modified": "TIMESTAMP WITH TIME ZONE",
            "reprocessed_object_id": "BIGINT", "reprocessed_at": "TIMESTAMP WITH TIME ZONE",
        }.items():
            if column not in existing_discovery_change_columns:
                connection.execute(text(f"ALTER TABLE discovery_changes ADD COLUMN {column} {sql_type}"))
    # Preserve prior dynamic waves as a single, clearly labelled historical
    # run per source. Their existing plans, object timestamps and task/event
    # history remain authoritative; this only creates the missing grouping.
    with SessionLocal() as session:
        # Existing single-prefix sources are adopted as a one-row normalized
        # scope without changing their source identity or audit records.
        for source in session.scalars(select(Source)):
            if not source.prefixes:
                session.add(SourcePrefix(source_id=source.id, prefix=source.s3_prefix or ""))
        legacy_source_ids = list(session.scalars(select(Wave.source_id).where(
            Wave.planner_mode == "DYNAMIC", Wave.pipeline_run_id.is_(None)
        ).distinct()))
        for source_id in legacy_source_ids:
            run = DynamicPipelineRun(source_id=source_id, planner_version="v1-legacy-import",
                                     status="HISTORICAL")
            session.add(run); session.flush()
            for wave in session.scalars(select(Wave).where(
                Wave.source_id == source_id, Wave.planner_mode == "DYNAMIC", Wave.pipeline_run_id.is_(None)
            )):
                wave.pipeline_run_id = run.id
        # Backfill the visual/audit origin tag for inventories completed by
        # releases before discovery provenance was stored on the source.
        for source in session.scalars(select(Source).where(
            Source.last_discovery_mode.is_(None), Source.discovery_completed_at.is_not(None)
        )):
            latest = session.scalar(select(DiscoveryJob).where(DiscoveryJob.source_id == source.id)
                                    .order_by(DiscoveryJob.id.desc()).limit(1))
            source.last_discovery_mode = latest.mode if latest else "LEGACY"
            source.discovery_generation = max(1, int(source.discovery_generation or 0))
        # 72 hours was an implementation default, not an operator-selected
        # policy.  Promote deployments that still carry that legacy default
        # to the agreed conservative BULK ceiling of 48 hours.  Any value
        # other than the legacy default remains an explicit operator choice.
        runtime = session.get(RuntimeSettings, 1)
        if runtime and int(runtime.restore_forecast_bulk_complete_seconds or 0) == 72 * 3600:
            runtime.restore_forecast_bulk_complete_seconds = 48 * 3600
        # Releases before v0.8.5 let the continuous-lane reconciler overwrite
        # VERIFIED with COMPLETED after a successful deep audit. Restore only
        # waves backed by both a succeeded VERIFY_WAVE task and per-object
        # verification evidence; ordinary delivery-integrity completion must
        # remain COMPLETED.
        repair_completed_deep_audit_statuses(session)
        repair_active_deep_audit_statuses(session)
        # Planner v1/v2 added the operational safety allowance to the first
        # AWS service window. Correct active forecasts once: the first handoff
        # is SLA-only, while safety continues to advance only future restore
        # submissions. Observed restore/task evidence is never rewritten.
        active_legacy_runs = list(session.scalars(select(DynamicPipelineRun).where(
            DynamicPipelineRun.scheduled_restores.is_(True),
            DynamicPipelineRun.planner_version.in_(["v1", "v2-adaptive"]),
            DynamicPipelineRun.status.not_in(["COMPLETED", "HISTORICAL"]),
        )))
        migration_now = utcnow()
        for run in active_legacy_runs:
            waves = list(session.scalars(select(Wave).where(
                Wave.pipeline_run_id == run.id
            ).order_by(Wave.planned_transfer_start_at.nulls_last(), Wave.id)))
            if not waves:
                run.planner_version = "v3-service-window"
                continue
            first_request_at = session.scalar(select(func.min(ObjectRecord.restore_requested_at)).join(
                Wave, ObjectRecord.wave_id == Wave.id
            ).where(Wave.pipeline_run_id == run.id))
            anchor = first_request_at or waves[0].planned_restore_at or run.created_at or migration_now
            cursor = anchor + timedelta(seconds=int(
                waves[0].predicted_restore_complete_seconds
                or (runtime.restore_forecast_bulk_complete_seconds if waves[0].restore_tier == "BULK"
                    else runtime.restore_forecast_standard_complete_seconds)
            ))
            for wave in waves:
                wave.planned_transfer_start_at = cursor
                has_submission = session.scalar(select(Task.id).where(
                    Task.wave_id == wave.id, Task.kind == "SUBMIT_BATCH_RESTORE",
                    Task.state.in_([TaskState.READY, TaskState.RUNNING]),
                ).limit(1)) is not None
                if wave.status == "RESTORE_SCHEDULED" and not has_submission:
                    restore_lead = int(
                        wave.predicted_restore_complete_seconds
                        or (runtime.restore_forecast_bulk_complete_seconds if wave.restore_tier == "BULK"
                            else runtime.restore_forecast_standard_complete_seconds)
                    ) + int(run.restore_safety_seconds or 0)
                    wave.planned_restore_at = max(migration_now, cursor - timedelta(seconds=restore_lead))
                cursor += timedelta(seconds=max(1, int(wave.predicted_transfer_seconds or 1)))
            run.planner_version = "v3-service-window"
            record_event(session, "DYNAMIC_SCHEDULE_SEMANTICS_UPGRADED",
                         f"Pipeline run {run.id} now separates the AWS service window from operational safety",
                         source_id=run.source_id)
            session.commit()
    start_console_change_listener()


@app.on_event("shutdown")
def stop_console_change_listener_on_shutdown() -> None:
    stop_console_change_listener()


def get_session() -> Generator[Session, None, None]:
    with SessionLocal() as session:
        yield session


def source_or_404(session: Session, source_id: int) -> Source:
    source = session.get(Source, source_id)
    if not source:
        raise HTTPException(status_code=404, detail="Source not found")
    return source


def wave_or_404(session: Session, wave_id: int) -> Wave:
    wave = session.get(Wave, wave_id)
    if not wave:
        raise HTTPException(status_code=404, detail="Wave not found")
    return wave


IMPORT_PIPELINE_PLANNER_VERSION = "v5-import-list"


def import_pipeline_run(run: DynamicPipelineRun) -> bool:
    return run.planner_version == IMPORT_PIPELINE_PLANNER_VERSION


def pipeline_remaining_object_count(session: Session, run: DynamicPipelineRun) -> int:
    if import_pipeline_run(run):
        return int(session.scalar(select(func.count(ImportPipelineItem.id)).where(
            ImportPipelineItem.pipeline_run_id == run.id,
            ImportPipelineItem.wave_id.is_(None),
        )) or 0)
    return int(session.scalar(select(func.count(ObjectRecord.id)).where(
        *discovered_object_filters(run.source_id, run.selection_prefix)
    )) or 0)


def refresh_dynamic_pipeline_run(session: Session, run: DynamicPipelineRun) -> str:
    """Derive and persist the durable lifecycle of one dynamic pipeline run."""
    statuses = list(session.scalars(select(Wave.status).where(Wave.pipeline_run_id == run.id)))
    succeeded = {"COMPLETED", "VERIFIED", "TRANSFERRED"}
    if statuses and all(status in succeeded for status in statuses):
        remaining = pipeline_remaining_object_count(session, run)
        # With a bounded horizon, completed waves do not mean the pipeline is
        # complete while undispatched inventory still exists.
        if remaining:
            run.status = "SCHEDULED"
            run.completed_at = None
        elif run.status != "COMPLETED":
            completed_at = session.scalar(select(func.max(ObjectRecord.transferred_at)).where(
                ObjectRecord.wave_id.in_(select(Wave.id).where(Wave.pipeline_run_id == run.id))
            ))
            run.status, run.completed_at = "COMPLETED", completed_at or utcnow()
    elif any(status in {"FAILED", "TRANSFERRED_WITH_ERRORS", "RESTORE_REQUEST_FAILED", "VERIFICATION_FAILED"} for status in statuses):
        if run.status != "COMPLETED":
            run.status = "NEEDS_ATTENTION"
    elif any(status in {"RESTORING", "RESTORED", "TRANSFERRING"} for status in statuses):
        if run.status not in {"COMPLETED", "HISTORICAL"}:
            run.status = "IN_PROGRESS"
    elif run.status not in {"COMPLETED", "HISTORICAL"}:
        run.status = "SCHEDULED" if run.scheduled_restores else "PLANNED"
    return run.status


def task_or_404(session: Session, task_id: int) -> Task:
    task = session.get(Task, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    return task


def record_event(session: Session, kind: str, message: str, source_id: int | None = None,
                 wave_id: int | None = None, migration_project_id: int | None = None) -> None:
    # Source and wave remain the immutable operational boundary, but events
    # must be queryable from the project workspace without every caller
    # remembering to duplicate this derived context.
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
    session.add(Event(
        kind=kind,
        message=message,
        source_id=source_id,
        wave_id=wave_id,
        migration_project_id=migration_project_id,
    ))
    publish_console_change_hint(session, kind=kind, source_id=source_id, wave_id=wave_id,
                                migration_project_id=migration_project_id)


def console_change_topics(kind: str, source_id: int | None = None,
                          wave_id: int | None = None) -> list[str]:
    """Classify a durable event without exposing its evidence text to SSE."""
    normalized = str(kind or "").upper()
    # Sampled checkpoint hints have no Event row. Refreshing the event log for
    # every progress sample would add reads without any visible change.
    topics = {"operations"} if normalized.endswith("_PROGRESS") else {"events", "operations"}
    if source_id is not None:
        topics.add("sources")
    if wave_id is not None:
        topics.update({"waves", "queue"})
    if "DISCOVERY" in normalized or "INVENTORY" in normalized:
        topics.update({"discovery", "sources"})
    if normalized.startswith("TASK_"):
        topics.update({"tasks", "queue"})
    if any(token in normalized for token in ("TRANSFER", "RESTORE", "RAIJU", "LANE")):
        topics.add("queue")
    return sorted(topics)


def console_change_payload(*, kind: str, source_id: int | None = None,
                           wave_id: int | None = None,
                           migration_project_id: int | None = None) -> dict:
    """Small, non-sensitive event delivered after the surrounding transaction commits."""
    return {
        "kind": str(kind or "CHANGE")[:64],
        "source_id": source_id,
        "wave_id": wave_id,
        "migration_project_id": migration_project_id,
        "topics": console_change_topics(kind, source_id, wave_id),
    }


def publish_console_change_hint(session: Session, *, kind: str, source_id: int | None = None,
                                wave_id: int | None = None,
                                migration_project_id: int | None = None) -> None:
    """Schedule an SSE hint in the same transaction as its durable event.

    PostgreSQL delivers ``pg_notify`` only after commit, so a browser can
    never be prompted to read state that later rolls back. SQLite contract
    tests and non-PostgreSQL development stores intentionally skip it.
    """
    bind = session.get_bind()
    if bind.dialect.name != "postgresql":
        return
    # Worker checkpoints call this helper directly, without going through
    # record_event(). Preserve their project boundary so another project's
    # console does not redraw on every transfer or discovery heartbeat.
    if migration_project_id is None:
        if source_id is not None:
            migration_project_id = session.scalar(select(Source.migration_project_id).where(
                Source.id == source_id
            ))
        elif wave_id is not None:
            migration_project_id = session.scalar(
                select(Source.migration_project_id)
                .join(Wave, Wave.source_id == Source.id)
                .where(Wave.id == wave_id)
            )
    payload = json.dumps(console_change_payload(
        kind=kind, source_id=source_id, wave_id=wave_id,
        migration_project_id=migration_project_id,
    ), separators=(",", ":"), sort_keys=True)
    session.execute(text("SELECT pg_notify(:channel, :payload)"), {
        "channel": CONSOLE_CHANGE_NOTIFY_CHANNEL, "payload": payload,
    })


def _console_listener_dsn() -> str:
    return make_url(database_url).set(drivername="postgresql").render_as_string(hide_password=False)


def _run_console_change_listener() -> None:
    """Receive committed database notifications and fan them out in-process."""
    global _console_change_listener_connection
    if not parsed_database_url.drivername.startswith("postgres"):
        return
    while not _console_change_listener_stop.is_set():
        try:
            import psycopg
            with psycopg.connect(_console_listener_dsn(), autocommit=True) as connection:
                _console_change_listener_connection = connection
                connection.execute(f"LISTEN {CONSOLE_CHANGE_NOTIFY_CHANNEL}")
                for notification in connection.notifies():
                    if _console_change_listener_stop.is_set():
                        break
                    try:
                        payload = json.loads(notification.payload)
                    except (TypeError, ValueError):
                        payload = {"kind": "CHANGE", "topics": ["operations"]}
                    if isinstance(payload, dict):
                        console_change_broadcaster.publish(payload)
        except Exception:
            # The browser's slow polling fallback remains active while the
            # listener reconnects (for example during a PostgreSQL restart).
            _console_change_listener_stop.wait(2)
        finally:
            _console_change_listener_connection = None


def start_console_change_listener() -> None:
    global _console_change_listener_thread
    if not parsed_database_url.drivername.startswith("postgres"):
        return
    if _console_change_listener_thread and _console_change_listener_thread.is_alive():
        return
    _console_change_listener_stop.clear()
    _console_change_listener_thread = Thread(
        target=_run_console_change_listener, name="raijin-console-sse-listener", daemon=True,
    )
    _console_change_listener_thread.start()


def stop_console_change_listener() -> None:
    _console_change_listener_stop.set()
    connection = _console_change_listener_connection
    if connection is not None:
        try:
            connection.close()
        except Exception:
            pass


def dynamic_reforecast_event_due(session: Session, wave_id: int, reference: datetime,
                                 kind: str = "DYNAMIC_WAVE_REPLANNED") -> bool:
    """Rate-limit repeated narration of one forecast event kind, never the forecast."""
    prior = session.scalar(select(Event.created_at).where(
        Event.wave_id == wave_id,
        Event.kind == kind,
    ).order_by(Event.created_at.desc()).limit(1))
    if prior is None:
        return True
    if prior.tzinfo is None and reference.tzinfo is not None:
        prior = prior.replace(tzinfo=timezone.utc)
    if reference.tzinfo is None and prior.tzinfo is not None:
        reference = reference.replace(tzinfo=timezone.utc)
    return (reference - prior).total_seconds() >= DYNAMIC_REFORECAST_EVENT_MIN_INTERVAL_SECONDS


def dynamic_pipeline_replan_event_due(session: Session, source_id: int,
                                      reference: datetime) -> bool:
    """Coalesce the source-level replan summary without suppressing wave evidence."""
    prior = session.scalar(select(Event.created_at).where(
        Event.source_id == source_id,
        Event.kind == "DYNAMIC_PIPELINE_REPLANNED",
    ).order_by(Event.created_at.desc()).limit(1))
    if prior is None:
        return True
    if prior.tzinfo is None and reference.tzinfo is not None:
        prior = prior.replace(tzinfo=timezone.utc)
    if reference.tzinfo is None and prior.tzinfo is not None:
        reference = reference.replace(tzinfo=timezone.utc)
    return (reference - prior).total_seconds() >= DYNAMIC_REFORECAST_EVENT_MIN_INTERVAL_SECONDS


def runtime_settings(session: Session) -> RuntimeSettings:
    settings = session.get(RuntimeSettings, 1)
    if not settings:
        settings = RuntimeSettings(id=1)
        session.add(settings)
        session.commit()
    # Existing pre-production rows may contain the former 5–15 second values.
    # Normalize them in place so every console gets the same safe lower bound.
    if settings.activity_refresh_seconds < 30:
        settings.activity_refresh_seconds = 30
        session.commit()
    return settings


def transfer_priority(score_deadline: datetime | None, predicted_seconds: float,
                      settings: RuntimeSettings, now: datetime | None = None,
                      *, wave_available_ratio: float = 0, age_seconds: float = 0,
                      source_business_priority: int = 999, size_bytes: int = 0) -> tuple[int, str, str, dict]:
    """Return an explainable 0–100 urgency score from remaining restore slack.

    Missing expiry is normal for non-archived objects. Such work stays normal
    priority; an archived copy with the least remaining viable slack always
    wins over it.
    """
    now = now or utcnow()
    # PostgreSQL preserves timezone metadata, while SQLite contract tests do
    # not.  Normalize both sides at this boundary so the same priority and
    # expiry semantics apply to production control database.
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    if score_deadline is not None and score_deadline.tzinfo is None:
        score_deadline = score_deadline.replace(tzinfo=timezone.utc)
    # Deadline owns the dominant part of the score.  Availability, age and
    # business order can only break ties among viable work; none can postpone
    # an expiring restored copy.
    fairness = min(12, int(max(0, age_seconds) // 3600))
    wave_bonus = min(8, int(max(0, min(1, wave_available_ratio)) * 8))
    business_bonus = max(0, min(5, 6 - int(source_business_priority or 999)))
    small_object_bonus = 2 if 0 < size_bytes <= 16 * 1024**2 else 0
    details = {"deadline": 0, "wave_availability": wave_bonus, "fairness": fairness,
               "business_priority": business_bonus, "small_object": small_object_bonus}
    if score_deadline is None:
        score = min(59, 10 + fairness + wave_bonus + business_bonus + small_object_bonus)
        details["total"] = score
        return score, "NORMAL", "FIFO work elevated only by age, availability and source order", details
    remaining = max(0.0, (score_deadline - now).total_seconds())
    retry_budget = max(60.0, float(predicted_seconds) * .20)
    reserve = float(settings.continuous_transfer_min_buffer_seconds or 0)
    slack = remaining - max(1.0, predicted_seconds) - retry_budget - reserve
    if slack <= 0: base, band, reason = 100, "CRITICAL", "Deadline is inside transfer, retry and operational reserve"
    elif slack <= 30 * 60: base, band, reason = 95, "CRITICAL", "Less than 30 minutes of viable transfer slack"
    elif slack <= 2 * 3600: base, band, reason = 85, "URGENT", "Less than two hours of viable transfer slack"
    elif slack <= 6 * 3600: base, band, reason = 70, "ELEVATED", "Less than six hours of viable transfer slack"
    else: base, band, reason = 40, "NORMAL", "Viable transfer slack remains"
    # Criticality is never diluted or inflated past its deterministic bound.
    score = base if base >= 90 else min(89, base + fairness + wave_bonus + business_bonus + small_object_bonus)
    details.update({"deadline": base, "slack_seconds": int(slack), "total": score})
    return score, ("CRITICAL" if score >= 90 else "URGENT" if score >= 80 else "ELEVATED" if score >= 60 else "NORMAL"), reason, details


def enqueue_available_transfer_objects(session: Session, wave: Wave,
                                       observed_at: datetime | None = None) -> int:
    """Idempotently expose newly restored objects to the continuous lane.

    Polling is the sole source of this evidence, so this adds no AWS API call.
    A later state reconciliation can safely invoke it repeatedly because the
    unique `(wave_id, object_id)` boundary is checked before insertion.
    """
    settings = runtime_settings(session)
    observed_at = observed_at or utcnow()
    # Never materialize an entire restored wave in Python. A large Deep
    # Archive wave can release millions of objects over time; each Raikou pass
    # admits one bounded page and the next pass continues idempotently.
    queued_object = aliased(TransferQueueItem)
    restored = list(session.execute(
        select(ObjectRecord, queued_object)
        .outerjoin(
            queued_object,
            and_(queued_object.wave_id == ObjectRecord.wave_id,
                 queued_object.object_id == ObjectRecord.id),
        )
        .where(
            ObjectRecord.wave_id == wave.id,
            ObjectRecord.state == ObjectState.RESTORED,
            or_(queued_object.id.is_(None), queued_object.state == TransferQueueState.CANCELLED),
        )
        .order_by(ObjectRecord.id)
        .limit(TRANSFER_LANE_ADMISSION_PAGE_SIZE)
    ))
    if not restored:
        return 0
    created = 0
    # The page size must not distort the availability signal.  Calculate the
    # whole-wave ratio inside PostgreSQL rather than treating this 1,000-row
    # admission page as the complete observed availability of a large wave.
    total_wave_objects, available_wave_objects = session.execute(
        select(
            func.count(ObjectRecord.id),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([
                ObjectState.RESTORED, ObjectState.TRANSFERRING,
                ObjectState.TRANSFERRED, ObjectState.VERIFIED,
            ]), 1), else_=0)), 0),
        ).where(ObjectRecord.wave_id == wave.id)
    ).one()
    restored_ratio = int(available_wave_objects or 0) / max(1, int(total_wave_objects or 0))
    for obj, prior_item in restored:
        score, band, reason, details = transfer_priority(
            obj.restore_expires_at, float(obj.planned_transfer_seconds or 0), settings, observed_at,
            wave_available_ratio=restored_ratio, source_business_priority=wave.source.business_priority,
            size_bytes=int(obj.size_bytes or 0),
        )
        has_multipart_checkpoint = bool(
            obj.multipart_upload_id
            and (
                int(obj.transfer_progress_bytes or 0) > 0
                or session.scalar(select(MultipartCheckpointPart.part_number).where(
                    MultipartCheckpointPart.object_id == obj.id
                ).limit(1)) is not None
            )
        )
        values = {
            "size_bytes": obj.size_bytes,
            "available_at": obj.restored_at or observed_at,
            "restore_expires_at": obj.restore_expires_at,
            "predicted_transfer_seconds": float(obj.planned_transfer_seconds or 0),
            "priority_score": score,
            "priority_band": band,
            "state": (
                TransferQueueState.MULTIPART_RESUME
                if has_multipart_checkpoint else TransferQueueState.READY
            ),
            "lease_token": None, "lease_owner": None, "lease_expires_at": None,
            "retry_at": None, "dispatch_batch_id": None,
            "preemption_cooldown_until": None, "preemption_successor_item_id": None,
            "preemption_requested_at": None, "transferred_at": None,
            "decision_reason": (
                "Durable OCI multipart checkpoint ready to resume"
                if has_multipart_checkpoint else reason
            ),
            "priority_details_json": json.dumps(details, sort_keys=True),
        }
        if prior_item is not None:
            # A reapproved restore must retain its prior lane segments as
            # immutable evidence.  Reuse the cancelled queue identity for a
            # fresh attempt instead of deleting it and breaking that history.
            for field, value in values.items():
                setattr(prior_item, field, value)
            created += 1
        else:
            identity = {
                "project_id": wave.source.migration_project_id,
                "source_id": wave.source_id, "wave_id": wave.id, "object_id": obj.id,
                **values,
            }
            # The eligibility query is intentionally optimistic so two
            # Raikou heartbeats can inspect the same restored page.  Let the
            # database arbitrate the unique boundary instead of allowing an
            # expected race to poison the entire worker Session with an
            # IntegrityError/PendingRollbackError.
            if session.bind and session.bind.dialect.name == "postgresql":
                from sqlalchemy.dialects.postgresql import insert as pg_insert
                result = session.execute(
                    pg_insert(TransferQueueItem).values(**identity).on_conflict_do_nothing(
                        index_elements=["wave_id", "object_id"]
                    )
                )
                created += int(result.rowcount or 0)
            else:
                # SQLite is used only by the deterministic local provider emulator;
                # its writer lock serializes this boundary. Production always
                # uses PostgreSQL's atomic ON CONFLICT path above.
                session.add(TransferQueueItem(**identity))
                created += 1
    if created:
        record_event(
            session, "CONTINUOUS_TRANSFER_ITEMS_READY",
            f"Raikou released {created} restored object(s) to the continuous transfer lane",
            source_id=wave.source_id, wave_id=wave.id,
        )
    return created


def mark_restore_reapproval_required(
    session: Session,
    item: TransferQueueItem,
    reason: str,
    *,
    detected_at: datetime | None = None,
) -> bool:
    """Atomically gate one unavailable object and its wave for approval.

    The per-object HEAD evidence and multipart checkpoint remain immutable.
    Only unfinished objects may cross this boundary.  Keeping this transition
    in the shared control-plane module prevents Raikou's priority refresh and
    Raiju's transfer-error path from producing contradictory durable states.
    """
    obj = session.get(ObjectRecord, item.object_id)
    wave = session.get(Wave, item.wave_id)
    if not obj or not wave:
        return False
    if item.state == TransferQueueState.TRANSFERRED or obj.state in {
        ObjectState.TRANSFERRED,
        ObjectState.VERIFIED,
    }:
        return False

    detected_at = detected_at or utcnow()
    reason = reason[:8000]
    was_required = (
        item.state == TransferQueueState.REAPPROVAL_REQUIRED
        and wave.restore_reapproval_required
        and wave.status == "RESTORE_REAPPROVAL_REQUIRED"
    )
    item.state = TransferQueueState.REAPPROVAL_REQUIRED
    item.decision_reason = reason
    item.lease_token = item.lease_owner = None
    item.lease_expires_at = item.retry_at = None
    item.dispatch_batch_id = None
    obj.state = ObjectState.RESTORE_REQUESTED
    wave.status = "RESTORE_REAPPROVAL_REQUIRED"
    wave.restore_reapproval_required = True
    wave.restore_reapproval_reason = reason
    wave.restore_reapproval_detected_at = wave.restore_reapproval_detected_at or detected_at
    if not was_required:
        record_event(
            session,
            "RESTORE_REAPPROVAL_REQUIRED",
            f"Object {obj.id} is no longer available for transfer; explicit approval is required before another restore: {reason}",
            source_id=wave.source_id,
            wave_id=wave.id,
        )
    return not was_required


def refresh_transfer_queue_priorities(session: Session, source_id: int | None = None,
                                      now: datetime | None = None) -> int:
    """Refresh urgency before every dispatch without scanning inventory rows."""
    settings = runtime_settings(session)
    query = select(TransferQueueItem).where(TransferQueueItem.state.in_([
        TransferQueueState.AVAILABLE, TransferQueueState.READY,
        TransferQueueState.RETRY_WAIT, TransferQueueState.MULTIPART_RESUME,
    ]))
    if source_id is not None:
        query = query.where(TransferQueueItem.source_id == source_id)
    changed = 0
    reference_now = now or utcnow()
    if reference_now.tzinfo is None:
        reference_now = reference_now.replace(tzinfo=timezone.utc)
    # A priority refresh happens before every free Raiju slot. Refreshing all
    # source rows would eventually turn a 100-object dispatch into a full
    # queue scan. The order gives expiry precedence even if an old score has
    # not been refreshed in this pass; the bounded page then recalculates the
    # candidates that can actually be claimed next.
    items = list(session.scalars(
        query.order_by(
            TransferQueueItem.restore_expires_at.is_(None),
            TransferQueueItem.restore_expires_at,
            TransferQueueItem.priority_score.desc(),
            TransferQueueItem.available_at,
            TransferQueueItem.id,
        ).limit(TRANSFER_LANE_PRIORITY_REFRESH_PAGE_SIZE)
    ))
    if not items:
        return 0
    wave_ids = {item.wave_id for item in items}
    source_ids = {item.source_id for item in items}
    # This runs before each dispatch.  Aggregate once per wave instead of
    # issuing two inventory counts for every queued object.
    wave_counts = {
        int(wave_id): (int(total or 0), int(available or 0))
        for wave_id, total, available in session.execute(
            select(
                ObjectRecord.wave_id,
                func.count(ObjectRecord.id),
                func.coalesce(func.sum(case((ObjectRecord.state.in_([
                    ObjectState.RESTORED, ObjectState.TRANSFERRING,
                    ObjectState.TRANSFERRED, ObjectState.VERIFIED,
                ]), 1), else_=0)), 0),
            ).where(ObjectRecord.wave_id.in_(wave_ids)).group_by(ObjectRecord.wave_id)
        )
    }
    source_priorities = {
        int(id_): int(priority or 999)
        for id_, priority in session.execute(
            select(Source.id, Source.business_priority).where(Source.id.in_(source_ids))
        )
    }
    for item in items:
        total, available = wave_counts.get(item.wave_id, (1, 0))
        total = max(1, total)
        score, band, reason, details = transfer_priority(
            item.restore_expires_at, item.predicted_transfer_seconds, settings, reference_now,
            wave_available_ratio=available / total,
            age_seconds=(reference_now - (item.available_at.replace(tzinfo=timezone.utc) if item.available_at and item.available_at.tzinfo is None else item.available_at or reference_now)).total_seconds(),
            source_business_priority=source_priorities.get(item.source_id, 999),
            size_bytes=int(item.size_bytes or 0),
        )
        # Scheduling rationale is mutable; the last transfer failure is not.
        # Keep both in the existing structured details so a priority refresh
        # cannot erase the evidence operators need to explain retries.
        try:
            previous_details = json.loads(item.priority_details_json or "{}")
        except (TypeError, ValueError):
            previous_details = {}
        if isinstance(previous_details, dict) and "last_transfer_error" in previous_details:
            details["last_transfer_error"] = previous_details["last_transfer_error"]
        if (item.priority_score, item.priority_band, item.decision_reason, item.priority_details_json) != (score, band, reason, json.dumps(details, sort_keys=True)):
            item.priority_score, item.priority_band, item.decision_reason = score, band, reason
            item.priority_details_json = json.dumps(details, sort_keys=True)
            changed += 1
        expiry_at = item.restore_expires_at
        if expiry_at is not None and expiry_at.tzinfo is None:
            expiry_at = expiry_at.replace(tzinfo=timezone.utc)
        if expiry_at and expiry_at <= reference_now and item.state != TransferQueueState.TRANSFERRED:
            if mark_restore_reapproval_required(
                session,
                item,
                "Temporary restored copy expired before transfer",
                detected_at=reference_now,
            ):
                changed += 1
    return changed


def select_global_transfer_lane_candidate(session: Session, source_ids: set[int],
                                          now: datetime | None = None) -> TransferQueueItem | None:
    """Choose the next source-owned lane task under one physical link budget.

    The selected item is still executed through its source's durable task and
    credentials. This coordinator only owns cross-source admission and its
    explanation; it never merges manifests, restore jobs or checkpoints.
    """
    if not source_ids:
        return None
    reference = now or utcnow()
    # Retrieve the leading eligible item for *each* source. A former global
    # ``LIMIT 8`` could contain eight rows from one busy source, so sources
    # with an identical priority/weight never reached the fairness decision.
    # The lane remains singular; this only makes every source in the chosen
    # project eligible to win according to its durable priority.
    candidates: list[TransferQueueItem] = []
    for source_id in sorted(source_ids):
        candidate = session.scalar(select(TransferQueueItem).join(Wave).join(Source).outerjoin(
            MigrationProject, Source.migration_project_id == MigrationProject.id
        ).where(
            TransferQueueItem.source_id == source_id,
            TransferQueueItem.state.in_([
                TransferQueueState.READY, TransferQueueState.RETRY_WAIT,
                TransferQueueState.MULTIPART_RESUME,
            ]),
            or_(TransferQueueItem.retry_at.is_(None), TransferQueueItem.retry_at <= reference),
            Wave.status != "PAUSED", Source.archived_at.is_(None),
            or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED"),
        ).order_by(
            TransferQueueItem.priority_score.desc(),
            TransferQueueItem.restore_expires_at.is_(None), TransferQueueItem.restore_expires_at,
            TransferQueueItem.last_dispatched_at, TransferQueueItem.available_at, TransferQueueItem.id,
        ).limit(1))
        if candidate is not None:
            candidates.append(candidate)
    if not candidates:
        return None
    project_ids = {item.project_id for item in candidates if item.project_id is not None}
    fairness = {
        state.project_id: state for state in session.scalars(select(ProjectSchedulerState).where(
            ProjectSchedulerState.project_id.in_(project_ids)
        ))
    } if project_ids else {}
    source_last_selected = {
        int(source_id): selected_at
        for source_id, selected_at in session.execute(
            select(TransferLaneDecision.source_id, func.max(TransferLaneDecision.created_at))
            .where(TransferLaneDecision.source_id.in_(source_ids))
            .group_by(TransferLaneDecision.source_id)
        )
    }
    # Priority and expiry remain inviolable.  When their urgency is equal,
    # prefer the project that received the lane least recently.  This makes
    # fairness durable across Raikou restarts without introducing a second
    # physical lane or changing work already leased to a Raiju.
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    def candidate_order(item: TransferQueueItem) -> tuple:
        state = fairness.get(item.project_id)
        last_project = state.last_selected_at if state and state.last_selected_at else epoch
        if last_project.tzinfo is None:
            last_project = last_project.replace(tzinfo=timezone.utc)
        expiry = item.restore_expires_at
        if expiry and expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=timezone.utc)
        dispatched = item.last_dispatched_at or epoch
        if dispatched.tzinfo is None:
            dispatched = dispatched.replace(tzinfo=timezone.utc)
        available = item.available_at
        if available.tzinfo is None:
            available = available.replace(tzinfo=timezone.utc)
        last_source = source_last_selected.get(int(item.source_id)) or epoch
        if last_source.tzinfo is None:
            last_source = last_source.replace(tzinfo=timezone.utc)
        return (-int(item.priority_score or 0), expiry is None, expiry or datetime.max.replace(tzinfo=timezone.utc),
                last_project, last_source, dispatched, available, item.id)
    selected = min(candidates, key=candidate_order)
    source = session.get(Source, selected.source_id)
    candidate_summary = [{
        "item_id": item.id, "source_id": item.source_id, "project_id": item.project_id,
        "priority": int(item.priority_score or 0), "expiry": item.restore_expires_at.isoformat()
        if item.restore_expires_at else None,
    } for item in candidates]
    reason = selected.decision_reason or "global lane priority ordering"
    session.add(TransferLaneDecision(
        project_id=selected.project_id, source_id=selected.source_id,
        queue_item_id=selected.id, priority_score=int(selected.priority_score or 0),
        reason=reason, candidates_json=json.dumps(candidate_summary, sort_keys=True),
    ))
    record_event(
        session, "GLOBAL_TRANSFER_LANE_DECISION",
        (f"Global physical lane selected source '{source.name if source else selected.source_id}' "
         f"item {selected.id}; priority {selected.priority_score}/100 ({selected.priority_band}); {reason}"),
        source_id=selected.source_id, wave_id=selected.wave_id,
        migration_project_id=selected.project_id,
    )
    if selected.project_id is not None:
        state = fairness.get(selected.project_id)
        if state is None:
            state = ProjectSchedulerState(project_id=selected.project_id)
            session.add(state)
        state.selection_count = int(state.selection_count or 0) + 1
        state.last_selected_at = reference
    return selected


def continuous_lane_backlog_seconds(session: Session, source_id: int) -> float:
    """Return predicted copy time currently consumable by Raiju for a source.

    This deliberately counts only object-level entries already released by
    availability polling.  It is therefore a local, free measurement of the
    real transfer stock and never triggers an AWS request.
    """
    size_bytes, checkpoint_bytes = session.execute(select(
        func.coalesce(func.sum(TransferQueueItem.size_bytes), 0),
        func.coalesce(func.sum(ObjectRecord.transfer_progress_bytes), 0),
    ).join(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id).where(
        TransferQueueItem.source_id == source_id,
        TransferQueueItem.state.in_([
            TransferQueueState.AVAILABLE, TransferQueueState.READY,
            TransferQueueState.LEASED, TransferQueueState.MULTIPART_RESUME,
            TransferQueueState.RETRY_WAIT,
        ]),
    )).one()
    remaining_bytes = max(0, int(size_bytes or 0) - int(checkpoint_bytes or 0))
    if not remaining_bytes:
        return 0.0
    settings = runtime_settings(session)
    rate_mbps = max(1.0, float(hierarchical_lane_capacity_profile(
        session, source_id, int(settings.max_throughput_mbps)
    )["effective_mbps"]))
    return remaining_bytes * 8 / (rate_mbps * 1_000_000)


def global_continuous_lane_forecast(session: Session, *, now: datetime | None = None) -> dict:
    """Project unfinished restored work against the one physical Raiju lane.

    ``planned_transfer_seconds`` is deliberately an object service-time
    estimate: it is useful to rank one object, but summing it across a wave
    incorrectly treats a concurrent Raiju cohort as serial.  Expiry and
    restore-admission decisions instead use remaining bytes divided by the
    aggregate lane rate, ordered by the same expiry-first policy that governs
    dispatch.  This is intentionally a read-only forecast; it never changes
    object priority or immutable transfer evidence.
    """
    reference = now or utcnow()
    settings = runtime_settings(session)
    live_cutoff = reference - timedelta(minutes=2)
    live_rate = float(session.scalar(select(func.coalesce(func.sum(ObjectRecord.transfer_rate_mbps), 0)).join(
        Source, Source.id == ObjectRecord.source_id
    ).where(
        Source.archived_at.is_(None),
        ObjectRecord.state == ObjectState.TRANSFERRING,
        ObjectRecord.transfer_progress_at.is_not(None),
        ObjectRecord.transfer_progress_at >= live_cutoff,
    )) or 0)
    # A completed segment is a durable physical-lane observation.  Its rate
    # already includes parallel workers, so no per-source multiplication is
    # allowed here.  Prefer the current aggregate checkpoint when present;
    # otherwise use the configured link limit as the cold-start estimate.
    rate_mbps = min(float(settings.max_throughput_mbps), live_rate) if live_rate > 0 else float(settings.max_throughput_mbps)
    basis = "ACTIVE_AGGREGATE_SNAPSHOT" if live_rate > 0 else "CONFIGURED_LINK_LIMIT"
    rows = list(session.execute(
        select(
            Wave, Source.name, func.min(ObjectRecord.restore_expires_at),
            func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
            func.coalesce(func.sum(ObjectRecord.transfer_progress_bytes), 0),
        )
        .join(Source, Source.id == Wave.source_id)
        .join(ObjectRecord, ObjectRecord.wave_id == Wave.id)
        .where(
            Source.archived_at.is_(None),
            # Only a temporary restored copy has an expiry obligation.  A
            # planned WAVE_ASSIGNED object must not make the current lane ETA
            # look congested before AWS has accepted its restore.
            ObjectRecord.restore_expires_at.is_not(None),
            ObjectRecord.state.not_in([ObjectState.TRANSFERRED, ObjectState.VERIFIED]),
        )
        .group_by(Wave.id, Source.name)
    ))
    # Expiring restored objects must win globally.  Work without expiry is
    # still represented after it so the total backlog is truthful.
    ordered = sorted(rows, key=lambda row: (
        row[2] is None,
        utc_timestamp(row[2]) if row[2] else datetime.max.replace(tzinfo=timezone.utc),
        row[0].id,
    ))
    cumulative_bytes = 0
    waves: list[dict] = []
    for wave, source_name, expiry, total_bytes, checkpoint_bytes in ordered:
        remaining = max(0, int(total_bytes or 0) - int(checkpoint_bytes or 0))
        if not remaining:
            continue
        cumulative_bytes += remaining
        completion_seconds = max(0, int(cumulative_bytes * 8 / max(1.0, rate_mbps * 1_000_000)))
        waves.append({
            "wave_id": wave.id,
            "wave_name": wave.name,
            "source_name": source_name,
            "expires_at": utc_timestamp(expiry) if expiry else None,
            "remaining_bytes": remaining,
            "predicted_remaining_seconds": completion_seconds,
            "projected_complete_at": reference + timedelta(seconds=completion_seconds),
        })
    return {
        "rate_mbps": rate_mbps,
        "basis": basis,
        "waves": waves,
        "total_remaining_bytes": cumulative_bytes,
    }


def global_restore_expiry_preflight(session: Session, wave: Wave, *,
                                    restore_lead_seconds: float,
                                    now: datetime | None = None) -> dict:
    """Assess a planned restore against all currently expiring work.

    This is deliberately evaluated immediately before creating the AWS task.
    It scopes capacity to the project-wide physical lane, rather than to the
    source that happened to materialize the wave.
    """
    reference = now or utcnow()
    forecast = global_continuous_lane_forecast(session, now=reference)
    candidate_bytes = int(session.scalar(select(func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(
        ObjectRecord.wave_id == wave.id,
        ObjectRecord.state.not_in([ObjectState.TRANSFERRED, ObjectState.VERIFIED]),
    )) or 0)
    candidate_seconds = candidate_bytes * 8 / max(1.0, forecast["rate_mbps"] * 1_000_000)
    retention_seconds = max(1, int(wave.restore_days or 1)) * 24 * 3600
    expiry_at = reference + timedelta(seconds=max(0.0, restore_lead_seconds) + retention_seconds)
    projected_complete_at = reference + timedelta(
        seconds=(int(forecast["total_remaining_bytes"]) + candidate_bytes) * 8 /
        max(1.0, forecast["rate_mbps"] * 1_000_000)
    )
    reserve_seconds = 3600
    return {
        "safe": projected_complete_at + timedelta(seconds=reserve_seconds) < expiry_at,
        "basis": forecast["basis"],
        "rate_mbps": forecast["rate_mbps"],
        "candidate_bytes": candidate_bytes,
        "candidate_seconds": int(candidate_seconds),
        "projected_complete_at": projected_complete_at,
        "expiry_at": expiry_at,
    }


def settings_dict(settings: RuntimeSettings) -> dict:
    return {"max_throughput_mbps": settings.max_throughput_mbps,
            "multipart_part_size_mib": settings.multipart_part_size_mib,
            "default_wave_size_bytes": settings.default_wave_size_bytes, "default_restore_days": settings.default_restore_days,
            "default_restore_tier": settings.default_restore_tier, "task_lease_seconds": settings.task_lease_seconds,
            "preserve_s3_tags": settings.preserve_s3_tags, "cost_estimation_enabled": settings.cost_estimation_enabled,
            "cost_include_aws_transfer_out": settings.cost_include_aws_transfer_out,
            "cost_pricing_auto_refresh_enabled": settings.cost_pricing_auto_refresh_enabled,
            "cost_pricing_refresh_days": settings.cost_pricing_refresh_days,
            "activity_auto_refresh_enabled": settings.activity_auto_refresh_enabled,
            "deep_audit_queue_paused": settings.deep_audit_queue_paused,
            "activity_refresh_seconds": settings.activity_refresh_seconds,
            "dynamic_restore_safety_seconds": settings.dynamic_restore_safety_seconds,
            "dynamic_restore_horizon_waves": settings.dynamic_restore_horizon_waves,
            "dynamic_restore_max_slots": settings.dynamic_restore_max_slots,
            "continuous_transfer_min_buffer_seconds": settings.continuous_transfer_min_buffer_seconds,
            "continuous_transfer_target_buffer_seconds": settings.continuous_transfer_target_buffer_seconds,
            "continuous_transfer_max_buffer_seconds": settings.continuous_transfer_max_buffer_seconds,
            "continuous_transfer_batch_max_objects": settings.continuous_transfer_batch_max_objects,
            "continuous_transfer_batch_max_bytes": settings.continuous_transfer_batch_max_bytes,
            "continuous_transfer_critical_batch_max_objects": settings.continuous_transfer_critical_batch_max_objects,
            "continuous_transfer_critical_batch_max_bytes": settings.continuous_transfer_critical_batch_max_bytes,
            "continuous_transfer_critical_priority": settings.continuous_transfer_critical_priority,
            "continuous_transfer_critical_initial_workers": settings.continuous_transfer_critical_initial_workers,
            "continuous_transfer_min_marginal_gain_mbps": settings.continuous_transfer_min_marginal_gain_mbps,
            "updated_at": settings.updated_at}


def safe_aws_error_summary(error: Exception) -> str:
    """Return diagnostic context without exposing credentials or request data."""
    response = getattr(error, "response", {}) or {}
    metadata = response.get("ResponseMetadata", {}) if isinstance(response, dict) else {}
    detail = response.get("Error", {}) if isinstance(response, dict) else {}
    status = metadata.get("HTTPStatusCode")
    code = detail.get("Code")
    context = " ".join(str(value) for value in (status, code) if value)
    return f"{type(error).__name__}{f' ({context})' if context else ''}"


def aws_permission_error_evidence(error: Exception) -> dict:
    """Keep the actionable AWS denial in an operator report without secrets.

    AWS includes the denied action, principal and resource in its service
    message.  That evidence is exactly what an operator needs to correct a
    bucket or role policy.  Credentials are never part of an SDK error body.
    """
    response = getattr(error, "response", {}) or {}
    metadata = response.get("ResponseMetadata", {}) if isinstance(response, dict) else {}
    detail = response.get("Error", {}) if isinstance(response, dict) else {}
    return {
        "exception": type(error).__name__,
        "http_status": metadata.get("HTTPStatusCode") or getattr(error, "status_code", None),
        "aws_code": detail.get("Code"),
        "message": str(detail.get("Message") or str(error) or type(error).__name__)[:4000],
        "request_id": metadata.get("RequestId") or metadata.get("RequestID"),
    }


def aws_permission_check(permission: str, resource: str, capability: str, probe) -> dict:
    """Execute one read-only AWS permission probe and preserve its evidence."""
    validated_at = utcnow()
    try:
        probe()
        return {"capability": capability, "permission": permission, "resource": resource,
                "method": "DIRECT_SAFE_PROBE", "status": "PASSED", "evidence": None,
                "validated_at": validated_at}
    except Exception as error:
        return {"capability": capability, "permission": permission, "resource": resource,
                "method": "DIRECT_SAFE_PROBE", "status": "FAILED",
                "evidence": aws_permission_error_evidence(error), "validated_at": validated_at}


def permission_restore_candidate(session: Session, source: Source) -> ObjectRecord | None:
    """Return the smallest unassigned discovered object known to need restore."""
    return session.scalar(select(ObjectRecord).where(
        ObjectRecord.source_id == source.id,
        ObjectRecord.is_current_revision.is_(True),
        ObjectRecord.state == ObjectState.DISCOVERED,
        archive_object_filter(),
    ).order_by(ObjectRecord.size_bytes, ObjectRecord.object_key, ObjectRecord.id).limit(1))


def permission_restore_candidate_summary(session: Session, source: Source) -> dict | None:
    candidate = permission_restore_candidate(session, source)
    if not candidate:
        return None
    intelligent = str(candidate.storage_class or "").upper() == "INTELLIGENT_TIERING"
    return {
        "object_id": candidate.id,
        "object_key": candidate.object_key,
        "size_bytes": int(candidate.size_bytes or 0),
        "storage_class": candidate.storage_class or "UNKNOWN",
        "archive_status": candidate.archive_status,
        "retention_applies": not intelligent,
        "message": ("Intelligent-Tiering Archive Access does not use a temporary-copy retention period."
                    if intelligent else "AWS will create a temporary restored copy for the selected retention period."),
    }


def intelligent_tiering_probe_request_cost(session: Session, scope: list, connection_id: int) -> dict:
    """Estimate one HeadObject pass over remaining candidates, never an invoice."""
    region_rows = session.execute(
        select(Source.aws_region, func.count(ObjectRecord.id))
        .join(Source).where(*scope).group_by(Source.aws_region)
    )
    pricing = session.scalar(select(CostPricing).where(CostPricing.aws_connection_id == connection_id))
    custom_rate = pricing.aws_s3_get_usd_per_1000 if pricing else None
    regions = []
    for region, count in region_rows:
        public_rate = global_pricing_summary(session, region)["rates"].get("aws_s3_get_usd_per_1000")
        rate = custom_rate if custom_rate is not None else public_rate
        regions.append({
            "aws_region": region, "requests": int(count),
            "rate_usd_per_1000": rate,
            "rate_source": "connection" if custom_rate is not None else
                           ("aws_public" if rate is not None else "missing"),
            "estimated_usd": round(int(count) * float(rate) / 1000, 9) if rate is not None else None,
        })
    complete = all(item["estimated_usd"] is not None for item in regions)
    return {
        "requests_remaining": sum(item["requests"] for item in regions),
        "full_scan_estimate_usd": round(sum(item["estimated_usd"] or 0 for item in regions), 9) if complete else None,
        "regions": regions,
        "assumption": "One HeadObject per remaining candidate, without retries; the search may stop earlier.",
    }


def intelligent_tiering_archive_probe_summary(session: Session, project: MigrationProject,
                                              connection_id: int | None) -> dict:
    """Describe the targeted HeadObject discovery enrichment for one connection.

    ``ListObjectsV2`` intentionally omits the current Intelligent-Tiering
    access tier. A NULL archive status is not yet observed; ``DIRECT_ACCESS``
    is a persisted negative observation, so an operator-initiated search can
    resume without repeatedly probing the same readable object.
    """
    if connection_id is None:
        return {"available": False, "reason": "A conexão AWS não está configurada para esta source."}
    scope = [
        Source.migration_project_id == project.id,
        Source.aws_connection_id == connection_id,
        Source.archived_at.is_(None),
        ObjectRecord.is_current_revision.is_(True),
        ObjectRecord.state == ObjectState.DISCOVERED,
        ObjectRecord.storage_class == "INTELLIGENT_TIERING",
        ObjectRecord.archive_status.is_(None),
    ]
    request_cost = intelligent_tiering_probe_request_cost(session, scope, connection_id)
    count = request_cost["requests_remaining"]
    candidate = session.execute(
        select(ObjectRecord, Source).join(Source).where(*scope).order_by(
            ObjectRecord.size_bytes, ObjectRecord.object_key, ObjectRecord.id
        ).limit(1)
    ).first()
    latest = session.scalar(
        select(DiscoveryJob).join(Source).where(
            Source.migration_project_id == project.id,
            Source.aws_connection_id == connection_id,
            DiscoveryJob.mode == "INTELLIGENT_TIERING_ARCHIVE_PROBE",
        ).order_by(DiscoveryJob.id.desc()).limit(1)
    )
    active = bool(latest and latest.state in (TaskState.READY, TaskState.RUNNING))
    if candidate:
        obj, source = candidate
        return {
            "available": True, "active": active, "job_id": latest.id if latest else None,
            "state": latest.state if latest else None, "objects_remaining": count,
            "objects_examined": int(latest.checkpoint_objects_observed or 0) if latest else 0,
            "request_cost": request_cost,
            "error": latest.error if latest and latest.state == TaskState.FAILED else None,
            "source_id": source.id, "source_name": source.name,
            "object_key": obj.object_key, "size_bytes": int(obj.size_bytes or 0),
            "reason": ("Pesquisa HeadObject em execução." if active else
                       "Há objetos Intelligent-Tiering ainda sem subtier observado."),
        }
    return {
        "available": False, "active": active, "job_id": latest.id if latest else None,
        "state": latest.state if latest else None, "objects_remaining": 0,
        "objects_examined": int(latest.checkpoint_objects_observed or 0) if latest else 0,
        "request_cost": request_cost,
        "reason": ("A pesquisa HeadObject está sendo finalizada." if active else
                   "Não há objeto Intelligent-Tiering pendente de observação nesta conexão."),
        "error": latest.error if latest and latest.state == TaskState.FAILED else None,
    }


def project_source_aws_permission_report(session: Session, source: Source, *, s3=None,
                                         payload: dict | None = None,
                                         connection_preflight_failed: bool = False) -> dict:
    """Produce the checks that actually depend on one source bucket/prefix.

    Authentication, control-bucket, PassRole and CreateJob checks deliberately
    live at the AWS-connection level. Repeating them for every source both
    wastes API calls and obscures which configuration is shared.
    """
    report = {
        "source_id": source.id, "source_name": source.name, "bucket": source.s3_bucket,
        "region": source.aws_region, "connection_id": source.aws_connection_id, "checks": [],
        "restore_candidate": permission_restore_candidate_summary(session, source),
    }
    connection = source.aws_connection
    if not connection:
        report["checks"].append({"capability": "Identidade AWS", "permission": "sts:AssumeRole",
                                 "resource": "—", "method": "CONFIGURATION", "status": "FAILED",
                                 "evidence": {"message": "A source não possui conexão AWS."}})
        return report
    if connection_preflight_failed:
        report["checks"].append({"capability": "Testes do bucket da source", "permission": "—",
                                 "resource": f"arn:aws:s3:::{source.s3_bucket}", "method": "DEPENDENCY",
                                 "status": "FAILED",
                                 "evidence": {"message": "A sessão compartilhada da conexão AWS não pôde ser criada; consulte a seção da conexão."}})
        return report
    if s3 is None or payload is None:
        try:
            payload = aws_secret_payload(connection.secret_ocid)
            import boto3
            from botocore.config import Config
            config = Config(connect_timeout=10, read_timeout=30, retries={"max_attempts": 2, "mode": "standard"})
            bootstrap = boto3.client(
                "sts", region_name=source.aws_region,
                aws_access_key_id=payload["bootstrap_access_key_id"],
                aws_secret_access_key=payload["bootstrap_secret_access_key"],
                **aws_client_options(connection, "sts", config),
            )
            assumed = bootstrap.assume_role(
                RoleArn=connection_role_arn(connection, payload, "MIGRATION"), RoleSessionName="raijin-project-permission-preflight",
                DurationSeconds=900,
            )["Credentials"]
            role_session = boto3.Session(
                aws_access_key_id=assumed["AccessKeyId"], aws_secret_access_key=assumed["SecretAccessKey"],
                aws_session_token=assumed["SessionToken"], region_name=source.aws_region,
            )
            endpoints = source_endpoint_configuration(source)
            s3 = role_session.client("s3", **aws_client_options_from_endpoint_configuration(endpoints, "s3", config))
        except Exception as error:
            report["checks"].append({"capability": "Sessão da conexão AWS", "permission": "sts:AssumeRole",
                                     "resource": "—", "method": "DIRECT_SAFE_PROBE", "status": "FAILED",
                                     "evidence": aws_permission_error_evidence(error)})
            return report

    bucket_arn = f"arn:aws:s3:::{source.s3_bucket}"
    prefixes = source_prefix_values(source) or [""]
    report["checks"].append(aws_permission_check("s3:GetBucketLocation", bucket_arn,
        "Região e topologia do bucket", lambda: s3.get_bucket_location(Bucket=source.s3_bucket)))
    for prefix in prefixes:
        scope = prefix or "/"
        report["checks"].append(aws_permission_check("s3:ListBucket", bucket_arn,
            f"Discovery remoto (prefixo {scope})",
            lambda prefix=prefix: s3.list_objects_v2(Bucket=source.s3_bucket, Prefix=prefix, MaxKeys=1)))
    readable_objects = ~or_(
        func.coalesce(ObjectRecord.storage_class, "").in_(ARCHIVE_STORAGE_CLASSES),
        and_(ObjectRecord.storage_class == "INTELLIGENT_TIERING",
             func.coalesce(ObjectRecord.archive_status, "").in_(INTELLIGENT_TIERING_ARCHIVE_STATUSES)),
    )
    preferred_sample_order = (case((ObjectRecord.size_bytes > 0, 0), else_=1), ObjectRecord.object_key)
    versioned = session.scalar(select(ObjectRecord).where(
        ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True),
        ObjectRecord.version_id.is_not(None), ObjectRecord.version_id != "", readable_objects,
    ).order_by(*preferred_sample_order).limit(1))
    def get_one(item: ObjectRecord, *, versioned_read: bool = False):
        arguments = {"Bucket": source.s3_bucket, "Key": item.object_key}
        # A zero-byte object has no byte 0: Range=bytes=0-0 returns HTTP 416,
        # which is not evidence of a missing s3:GetObject permission.
        if item.size_bytes > 0:
            arguments["Range"] = "bytes=0-0"
        if versioned_read:
            arguments["VersionId"] = item.version_id
        response = s3.get_object(**arguments)
        response["Body"].read(1)
        response["Body"].close()
    for prefix in prefixes:
        sample_query = select(ObjectRecord).where(
            ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True),
            readable_objects,
        )
        if prefix:
            sample_query = sample_query.where(ObjectRecord.object_key.startswith(prefix))
        sample = session.scalar(sample_query.order_by(*preferred_sample_order).limit(1))
        if sample:
            report["checks"].append(aws_permission_check("s3:GetObject", f"{bucket_arn}/{sample.object_key}",
                f"Leitura para transferência (prefixo {prefix or '/'})", lambda sample=sample: get_one(sample)))
        else:
            object_scope = f"{bucket_arn}/{prefix}*" if prefix else f"{bucket_arn}/*"
            any_object_query = select(ObjectRecord.id).where(
                ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True)
            )
            if prefix:
                any_object_query = any_object_query.where(ObjectRecord.object_key.startswith(prefix))
            only_archived_objects = session.scalar(any_object_query.limit(1)) is not None
            report["checks"].append({
                "capability": f"Leitura para transferência (prefixo {prefix or '/'})",
                "permission": "s3:GetObject", "resource": object_scope,
                "method": "NO_SAFE_OBJECT_SAMPLE", "status": "UNKNOWN", "validated_at": None,
                "evidence": {"message": (
                    "Os objetos descobertos neste escopo exigem restore antes da leitura; não há amostra "
                    "segura para testar GetObject agora. Isso não indica falha de permissão."
                    if only_archived_objects else
                    "Nenhum objeto foi encontrado no discovery deste escopo. A permissão é necessária para "
                    "a source, mas o Raijin não inventa uma chave para testar GetObject; execute novo discovery "
                    "quando houver um objeto para obter uma evidência real."
                )},
            })
    if versioned:
        report["checks"].append(aws_permission_check("s3:GetObjectVersion", f"{bucket_arn}/{versioned.object_key}",
            "Leitura de objetos versionados", lambda: get_one(versioned, versioned_read=True)))
    return report


def project_connection_aws_permission_report(connection: AwsConnection, sources: list[Source]) -> tuple[dict, object | None, object | None, dict | None]:
    """Validate connection-scoped AWS capabilities exactly once per connection."""
    report = {"connection_id": connection.id, "connection_label": connection.label,
              "control_bucket": connection.control_bucket, "checks": []}
    reference_source = sources[0] if sources else None
    if not reference_source:
        return report, None, None, None
    try:
        payload = aws_secret_payload(connection.secret_ocid)
        import boto3
        from botocore.config import Config
        config = Config(connect_timeout=10, read_timeout=30, retries={"max_attempts": 2, "mode": "standard"})
        bootstrap = boto3.client(
            "sts", region_name=connection.default_region,
            aws_access_key_id=payload["bootstrap_access_key_id"],
            aws_secret_access_key=payload["bootstrap_secret_access_key"],
            **aws_client_options(connection, "sts", config),
        )
        assumed = bootstrap.assume_role(
            RoleArn=connection_role_arn(connection, payload, "MIGRATION"), RoleSessionName="raijin-project-permission-preflight",
            DurationSeconds=900,
        )["Credentials"]
        role_session = boto3.Session(
            aws_access_key_id=assumed["AccessKeyId"], aws_secret_access_key=assumed["SecretAccessKey"],
            aws_session_token=assumed["SessionToken"], region_name=connection.default_region,
        )
        endpoints = source_endpoint_configuration(reference_source)
        s3 = role_session.client("s3", **aws_client_options_from_endpoint_configuration(endpoints, "s3", config))
        sts = role_session.client("sts", **aws_client_options(connection, "sts", config))
        identity = sts.get_caller_identity()
        report["assumed_role_arn"] = identity.get("Arn")
        report["checks"].append({"capability": "Assumir role de migração", "permission": "sts:AssumeRole",
                                 "resource": connection_role_arn(connection, payload, "MIGRATION"), "method": "DIRECT_SAFE_PROBE",
                                 "status": "PASSED", "evidence": {"account": identity.get("Account")}})
    except Exception as error:
        report["checks"].append({"capability": "Assumir role de migração", "permission": "sts:AssumeRole",
                                 "resource": "—",
                                 "method": "DIRECT_SAFE_PROBE", "status": "FAILED",
                                 "evidence": aws_permission_error_evidence(error)})
        return report, None, None, None
    control_bucket = source_control_bucket(reference_source, payload)
    control_arn = f"arn:aws:s3:::{control_bucket}"
    report["checks"].append(aws_permission_check("s3:GetBucketLocation", control_arn,
        "Região do bucket de controle", lambda: s3.get_bucket_location(Bucket=control_bucket)))
    report["checks"].append(aws_permission_check("s3:ListBucket", control_arn,
        "Listar manifestos e relatórios do Batch", lambda: s3.list_objects_v2(Bucket=control_bucket, Prefix="raijin/", MaxKeys=1)))
    return report, s3, None, payload


def safe_oci_error_summary(error: Exception) -> str:
    """Return OCI status/code only, never request identifiers or service text."""
    status = getattr(error, "status", None)
    code = getattr(error, "code", None)
    context = " ".join(str(value) for value in (status, code) if value)
    return f"{type(error).__name__}{f' ({context})' if context else ''}"


def safe_aws_secret_validation_summary(error: Exception) -> str:
    """Return an actionable, non-sensitive reason why an AWS Secret was rejected.

    The cached diagnostic is shown to console administrators.  It must help
    them correct the JSON schema while never persisting credential values,
    arbitrary JSON content, OCI request identifiers, or service messages.
    """
    if isinstance(error, UnicodeDecodeError):
        return "Secret content must be UTF-8 encoded JSON"
    if not isinstance(error, ValueError):
        return safe_oci_error_summary(error)

    detail = str(error)
    safe_exact = {
        "Secret content is not valid JSON",
        f"Expected schema_version {AWS_CONNECTION_SCHEMA_VERSION}",
        "aws_account_id must contain 12 digits",
        "control_bucket is not a valid S3 bucket name",
        "private_endpoint must be an object",
        "private_endpoint.s3_addressing_style must be auto, virtual or path",
        "private_endpoint.tls_ca_bundle_path must be a non-empty absolute path",
        "private_endpoint.tls_ca_bundle_path must be an absolute infrastructure path",
    }
    if detail in safe_exact:
        return detail
    for prefix in (
        "Missing or empty field(s): ",
        "Placeholder value(s) must be replaced: ",
        "migration_role_arn must be a role ARN for aws_account_id",
        "batch_operations_role_arn must be a role ARN for aws_account_id",
        "private_endpoint.sts_endpoint_url must be an HTTPS origin or blank",
        "private_endpoint.s3_endpoint_url must be an HTTPS origin or blank",
        "private_endpoint.s3control_endpoint_url must be an HTTPS origin or blank",
        "private_endpoint.sts_endpoint_url must be an HTTPS origin without credentials, path, query or fragment",
        "private_endpoint.s3_endpoint_url must be an HTTPS origin without credentials, path, query or fragment",
        "private_endpoint.s3control_endpoint_url must be an HTTPS origin without credentials, path, query or fragment",
    ):
        if detail.startswith(prefix):
            return detail
    if detail.startswith("Unknown private_endpoint field(s): "):
        return "private_endpoint contains unsupported field names"
    return "Secret content does not match the supported AWS connection schema"


def read_oci_runtime_config() -> dict:
    with open(oci_runtime_config_file, encoding="utf-8") as config_file:
        return json.load(config_file)


def oci_object_storage_client(signer, runtime: dict | None = None):
    """Create OCI SDK client using optional, generic deployment endpoint."""
    values = runtime if runtime is not None else read_oci_runtime_config()
    return build_oci_object_storage_client(signer, values)


AWS_CONNECTION_SCHEMA_VERSION = 2
AWS_CONNECTION_LEGACY_SCHEMA_VERSION = 1


def parse_secret_private_endpoint(value) -> dict | None:
    """Validate optional per-service SDK endpoint overrides in a Secret.

    Every omitted (or blank) service URL intentionally retains the normal
    regional AWS SDK endpoint.  A deployment may therefore use PrivateLink for
    S3 while it reaches STS and S3 Control through permitted public endpoints,
    or it may provide private URLs for any combination of the three services.
    """
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ValueError("private_endpoint must be an object")
    allowed = {"sts_endpoint_url", "s3_endpoint_url", "s3control_endpoint_url",
               "s3_addressing_style", "tls_ca_bundle_path"}
    unknown = sorted(set(value) - allowed)
    if unknown:
        raise ValueError(f"Unknown private_endpoint field(s): {', '.join(unknown)}")
    endpoints = {}
    for field in ("sts_endpoint_url", "s3_endpoint_url", "s3control_endpoint_url"):
        endpoint = value.get(field)
        if endpoint is None:
            endpoints[field] = None
            continue
        if not isinstance(endpoint, str):
            raise ValueError(f"private_endpoint.{field} must be an HTTPS origin or blank")
        endpoint = endpoint.strip()
        if not endpoint:
            endpoints[field] = None
            continue
        parsed = urlparse(endpoint)
        if (parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password
                or parsed.query or parsed.fragment or parsed.path not in {"", "/"}):
            raise ValueError(f"private_endpoint.{field} must be an HTTPS origin without credentials, path, query or fragment")
        endpoints[field] = endpoint.rstrip("/")
    addressing_style = value.get("s3_addressing_style", "auto")
    if addressing_style not in {"auto", "virtual", "path"}:
        raise ValueError("private_endpoint.s3_addressing_style must be auto, virtual or path")
    ca_bundle = value.get("tls_ca_bundle_path")
    if ca_bundle is not None and (not isinstance(ca_bundle, str) or not ca_bundle.strip()):
        raise ValueError("private_endpoint.tls_ca_bundle_path must be a non-empty absolute path")
    ca_bundle = ca_bundle.strip() if isinstance(ca_bundle, str) else None
    if ca_bundle and not os.path.isabs(ca_bundle):
        raise ValueError("private_endpoint.tls_ca_bundle_path must be an absolute infrastructure path")
    return {**endpoints, "s3_addressing_style": addressing_style, "tls_ca_bundle_path": ca_bundle}


def parse_aws_connection_payload(content: str) -> dict:
    """Validate a Secret payload without ever returning its credential values."""
    try:
        payload = json.loads(content)
    except json.JSONDecodeError as error:
        raise ValueError("Secret content is not valid JSON") from error
    if not isinstance(payload, dict) or payload.get("schema_version") not in {
        AWS_CONNECTION_LEGACY_SCHEMA_VERSION, AWS_CONNECTION_SCHEMA_VERSION,
    }:
        raise ValueError(f"Expected schema_version {AWS_CONNECTION_LEGACY_SCHEMA_VERSION} or {AWS_CONNECTION_SCHEMA_VERSION}")
    # Accept the former payload shape even if an operator updated only the
    # version marker first.  This makes Secret conversion non-disruptive; the
    # v2 template remains the canonical new shape.
    legacy = payload["schema_version"] == AWS_CONNECTION_LEGACY_SCHEMA_VERSION or {
        "default_region", "bootstrap_access_key_id", "bootstrap_secret_access_key",
        "migration_role_arn", "batch_operations_role_arn", "control_bucket",
    }.issubset(payload)
    required = (("connection_name", "aws_account_id", "default_region", "bootstrap_access_key_id",
                 "bootstrap_secret_access_key", "migration_role_arn", "batch_operations_role_arn", "control_bucket")
                if legacy else ("aws_account_id", "access_key_id", "secret_access_key"))
    missing = [name for name in required if not isinstance(payload.get(name), str) or not payload[name].strip()]
    if missing:
        raise ValueError(f"Missing or empty field(s): {', '.join(missing)}")
    placeholders = [name for name in required if payload[name].strip().startswith("REPLACE_") or "..." in payload[name]]
    if placeholders:
        raise ValueError(f"Placeholder value(s) must be replaced: {', '.join(placeholders)}")
    account_id = payload["aws_account_id"].strip()
    if not re.fullmatch(r"[0-9]{12}", account_id):
        raise ValueError("aws_account_id must contain 12 digits")
    if legacy:
        for field in ("migration_role_arn", "batch_operations_role_arn"):
            if not re.fullmatch(rf"arn:(aws|aws-us-gov|aws-cn):iam::{account_id}:role/.+", payload[field].strip()):
                raise ValueError(f"{field} must be a role ARN for aws_account_id")
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", payload["control_bucket"].strip()):
            raise ValueError("control_bucket is not a valid S3 bucket name")
    normalized = {name: value.strip() if isinstance(value, str) else value for name, value in payload.items()}
    # Callers keep the existing internal credential names during the staged
    # rollout.  Schema v2 never needs to carry roles or topology in OCI Vault.
    normalized["bootstrap_access_key_id"] = normalized.get("bootstrap_access_key_id") or normalized["access_key_id"]
    normalized["bootstrap_secret_access_key"] = normalized.get("bootstrap_secret_access_key") or normalized["secret_access_key"]
    normalized["private_endpoint"] = parse_secret_private_endpoint(payload.get("private_endpoint")) if legacy else None
    normalized["legacy_operational_profile"] = legacy
    return normalized


def aws_secret_payload(secret_ocid: str) -> dict:
    """Read one OCI Secret only in the backend and return validated data."""
    import oci
    signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
    bundle = oci.secrets.SecretsClient({}, signer=signer).get_secret_bundle(secret_ocid).data
    return parse_aws_connection_payload(base64.b64decode(bundle.secret_bundle_content.content).decode("utf-8").strip())


def connection_or_404(session: Session, connection_id: int) -> AwsConnection:
    connection = session.get(AwsConnection, connection_id)
    if not connection:
        raise HTTPException(status_code=404, detail="AWS connection not found")
    return connection


def connection_summary(session: Session, connection: AwsConnection) -> dict:
    sources = session.scalar(select(func.count(Source.id)).where(Source.aws_connection_id == connection.id)) or 0
    return {"id": connection.id, "label": connection.label, "secret_ocid": connection.secret_ocid,
            "aws_account_id": connection.aws_account_id, "default_region": connection.default_region,
            "control_bucket": connection.control_bucket, "archived_at": connection.archived_at,
            "migration_role_configured": bool(connection.migration_role_arn),
            "batch_operations_role_configured": bool(connection.batch_operations_role_arn),
            "regions": [{"id": region.id, "aws_region": region.aws_region,
                         "control_bucket": region.control_bucket, "active": region.active}
                        for region in sorted(connection.regions, key=lambda item: (item.aws_region, item.id))],
            "operational_limits": {"discovery_requests_per_second": connection.discovery_requests_per_second,
                                   "restore_poll_requests_per_second": connection.restore_poll_requests_per_second,
                                   "restore_poll_concurrency": connection.restore_poll_concurrency},
            "endpoint_configuration": connection_endpoint_configuration(connection),
            "created_at": connection.created_at, "sources": int(sources)}


def retired_secret_reference(connection: AwsConnection) -> str:
    """Release a reused OCI Secret while keeping the archived connection row stable."""
    digest = hashlib.sha256(connection.secret_ocid.encode("utf-8")).hexdigest()[:20]
    return f"retired-secret://aws-connection/{connection.id}/{digest}"


def is_retired_secret_reference(value: str) -> bool:
    return value.startswith("retired-secret://aws-connection/")


def normalized_private_endpoint(value: str | None, field: str) -> str | None:
    """Validate an optional SDK endpoint without treating it as a local test backend mode.

    HTTPS is mandatory for custom endpoints.  The normal public SDK endpoint
    remains represented by ``None``; no caller can accidentally turn a label
    or arbitrary path into a cloud endpoint.
    """
    if value is None or not value.strip():
        return None
    parsed = urlparse(value.strip())
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise HTTPException(status_code=422, detail=f"{field} must be an HTTPS origin without credentials, query or fragment")
    if parsed.path not in {"", "/"}:
        raise HTTPException(status_code=422, detail=f"{field} must not contain a path")
    return value.strip().rstrip("/")


AWS_S3_INTERFACE_BUCKET_ENDPOINT = re.compile(
    r"^bucket\.(?P<suffix>vpce-[a-z0-9-]+\.s3(?:-fips)?\.[a-z0-9-]+\.vpce\.amazonaws\.com(?:\.cn)?)$"
)


def derived_s3control_endpoint(s3_endpoint_url: str | None) -> str | None:
    """Return the AWS S3 Control variant of a canonical S3 VPCE URL.

    Only AWS's documented ``bucket.vpce-...`` hostname shape is eligible.
    Arbitrary private DNS names are never rewritten: an absent S3 Control URL
    for those names means the normal public regional SDK endpoint.
    """
    if not s3_endpoint_url:
        return None
    parsed = urlparse(s3_endpoint_url)
    try:
        port = parsed.port
    except ValueError:
        return None
    if parsed.scheme != "https" or port is not None or not parsed.hostname:
        return None
    match = AWS_S3_INTERFACE_BUCKET_ENDPOINT.fullmatch(parsed.hostname)
    if not match:
        return None
    return f"https://control.{match.group('suffix')}"


def connection_endpoint_configuration(connection: AwsConnection) -> dict:
    return {
        "sts_endpoint_url": connection.sts_endpoint_url,
        "s3_endpoint_url": connection.s3_endpoint_url,
        "s3control_endpoint_url": connection.s3control_endpoint_url,
        "s3_addressing_style": connection.s3_addressing_style,
        "tls_ca_bundle_path": connection.tls_ca_bundle_path,
    }


def connection_role_arn(connection: AwsConnection, secret: dict, role: str) -> str:
    """Resolve a role during the v1→v2 Secret transition."""
    field = "migration_role_arn" if role == "MIGRATION" else "batch_operations_role_arn"
    value = getattr(connection, field) or secret.get(field, "")
    if not value:
        raise RuntimeError(f"AWS connection {connection.label!r} has no configured {role} role")
    return value


def source_control_bucket(source: Source, secret: dict | None = None) -> str:
    """Return the regional control bucket, with legacy fallback only."""
    value = ((source.aws_connection_region.control_bucket if source.aws_connection_region else "") or
             (source.aws_connection.control_bucket if source.aws_connection else "") or
             ((secret or {}).get("control_bucket", "")))
    if not value:
        raise RuntimeError("AWS source has no configured regional control bucket")
    return value


def secret_endpoint_configuration(secret: dict) -> dict:
    """Build the safe endpoint profile represented by a validated AWS Secret."""
    private_endpoint = secret.get("private_endpoint") or {}
    endpoints = {
        field: normalized_private_endpoint(private_endpoint.get(field), field)
        for field in ("sts_endpoint_url", "s3_endpoint_url", "s3control_endpoint_url")
    }
    if not endpoints["s3control_endpoint_url"]:
        endpoints["s3control_endpoint_url"] = derived_s3control_endpoint(endpoints["s3_endpoint_url"])
    return {
        **endpoints,
        "s3_addressing_style": private_endpoint.get("s3_addressing_style", "auto"),
        "tls_ca_bundle_path": private_endpoint.get("tls_ca_bundle_path"),
    }


def regional_endpoint_configuration(region: AwsConnectionRegion) -> dict:
    return {field: getattr(region, field) for field in (
        "sts_endpoint_url", "s3_endpoint_url", "s3control_endpoint_url",
        "s3_addressing_style", "tls_ca_bundle_path",
    )}


def freeze_source_endpoint_configuration(source: Source, connection: AwsConnection) -> None:
    """Persist the non-secret SDK endpoint profile selected for a source."""
    profile = (regional_endpoint_configuration(source.aws_connection_region)
               if source.aws_connection_region else connection_endpoint_configuration(connection))
    source.aws_endpoint_snapshot_json = json.dumps(profile, sort_keys=True)


AWS_S3_ENDPOINT_REGION = re.compile(
    r"(?:^|\.)s3(?:-fips)?\.(?P<region>[a-z]{2}(?:-gov)?-[a-z0-9-]+-\d)\.(?:vpce\.)?amazonaws\.com(?:\.cn)?$"
)


def source_endpoint_configuration(source: Source) -> dict:
    """Return the frozen endpoint profile effective for a source.

    A source must keep using the endpoint profile chosen at registration.
    Falling back field-by-field supports legacy sources created before the
    immutable snapshot was introduced.
    """
    connection = source.aws_connection
    if connection is None:
        raise RuntimeError("Source has no AWS connection")
    try:
        snapshot = json.loads(source.aws_endpoint_snapshot_json or "{}")
    except (TypeError, ValueError):
        snapshot = {}
    current = connection_endpoint_configuration(connection)
    return {
        field: snapshot[field] if field in snapshot else current[field]
        for field in ("sts_endpoint_url", "s3_endpoint_url", "s3control_endpoint_url",
                      "s3_addressing_style", "tls_ca_bundle_path")
    }


def aws_s3_endpoint_region(endpoint_url: str | None) -> str | None:
    """Extract the AWS region from a standard S3 endpoint hostname, if known."""
    if not endpoint_url:
        return None
    try:
        hostname = urlparse(endpoint_url).hostname
    except ValueError:
        return None
    match = AWS_S3_ENDPOINT_REGION.search((hostname or "").lower())
    return match.group("region") if match else None


def source_s3_transfer_endpoint_mode(source: Source) -> str:
    """Classify the S3 data-plane route effective for one source.

    The snapshot is authoritative whenever it includes the field. Older
    sources without a snapshot retain the connection value used by the worker.
    """
    endpoint = source_endpoint_configuration(source)["s3_endpoint_url"]
    return "PRIVATE" if isinstance(endpoint, str) and endpoint.strip() else "PUBLIC"


def aws_client_options_from_endpoint_configuration(endpoint_configuration: dict, service: str, config):
    """Build SDK options from a source's frozen endpoint profile."""
    from botocore.config import Config
    merged = config.merge(Config(s3={"addressing_style": endpoint_configuration["s3_addressing_style"]}))
    return {
        "config": merged,
        "endpoint_url": endpoint_configuration[f"{service}_endpoint_url"],
        "verify": endpoint_configuration["tls_ca_bundle_path"] or True,
    }


def aws_client_options(connection: AwsConnection, service: str, config):
    """Return neutral boto3 kwargs for public or explicitly configured endpoints."""
    return aws_client_options_from_endpoint_configuration(
        connection_endpoint_configuration(connection), service, config,
    )


def reported_s3_bucket_region(client, bucket: str) -> str:
    """Read HeadBucket's region header, including a wrong-endpoint redirect."""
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


def precheck_source_aws_topology(source: Source) -> dict:
    """Validate one source against its role and frozen S3 endpoint profile.

    ``HeadBucket`` is deliberately used instead of listing data.  It obtains
    the authoritative bucket region and exposes a wrong regional endpoint via
    its redirect header, without starting discovery or changing inventory.
    """
    connection = source.aws_connection
    if connection is None:
        raise RuntimeError("Source has no AWS connection")
    try:
        payload = aws_secret_payload(connection.secret_ocid)
        import boto3
        from botocore.config import Config

        endpoints = source_endpoint_configuration(source)
        config = Config(connect_timeout=10, read_timeout=30, retries={"max_attempts": 3, "mode": "standard"})
        bootstrap = boto3.Session(
            aws_access_key_id=payload["bootstrap_access_key_id"],
            aws_secret_access_key=payload["bootstrap_secret_access_key"],
            region_name=source.aws_region,
        )
        assumed = bootstrap.client(
            "sts", **aws_client_options_from_endpoint_configuration(endpoints, "sts", config)
        ).assume_role(
            RoleArn=connection_role_arn(connection, payload, "MIGRATION"), RoleSessionName="raijin-source-precheck", DurationSeconds=900,
        )["Credentials"]
        role = boto3.Session(
            aws_access_key_id=assumed["AccessKeyId"], aws_secret_access_key=assumed["SecretAccessKey"],
            aws_session_token=assumed["SessionToken"], region_name=source.aws_region,
        )
        account_id = role.client(
            "sts", **aws_client_options_from_endpoint_configuration(endpoints, "sts", config)
        ).get_caller_identity()["Account"]
        if account_id != connection.aws_account_id or account_id != payload["aws_account_id"]:
            raise RuntimeError("Assumed account does not match the registered AWS connection")
        bucket_region = reported_s3_bucket_region(role.client(
            "s3", **aws_client_options_from_endpoint_configuration(endpoints, "s3", config)
        ), source.s3_bucket)
    except RuntimeError:
        raise
    except Exception as error:
        raise RuntimeError(f"AWS source pre-check failed: {safe_aws_error_summary(error)}") from error

    # Keep the observed AWS fact even when a following topology comparison
    # fails.  The explicit source pre-check then leaves the operator the real
    # bucket region needed to select the correct connection.
    source.aws_bucket_region = bucket_region
    endpoint_region = aws_s3_endpoint_region(endpoints["s3_endpoint_url"])
    if bucket_region != source.aws_region:
        raise RuntimeError(
            f"Source AWS region mismatch: connection is {source.aws_region}, bucket '{source.s3_bucket}' is {bucket_region}"
        )
    if endpoints["s3_endpoint_url"] and endpoint_region and endpoint_region != bucket_region:
        raise RuntimeError(
            f"S3 private endpoint region mismatch: endpoint is {endpoint_region}, bucket '{source.s3_bucket}' is {bucket_region}"
        )
    return {
        "bucket_region": bucket_region,
        "connection_region": source.aws_region,
        "s3_endpoint_url": endpoints["s3_endpoint_url"],
        "s3_endpoint_region": endpoint_region,
        "endpoint_mode": "PRIVATE" if endpoints["s3_endpoint_url"] else "PUBLIC",
    }


PRICING_RATE_FIELDS = (
    "aws_batch_job_usd", "aws_batch_object_usd_per_1000", "aws_s3_put_list_usd_per_1000",
    "aws_s3_get_usd_per_1000", "aws_glacier_bulk_retrieval_usd_per_gib",
    "aws_glacier_standard_retrieval_usd_per_gib", "aws_deep_archive_bulk_retrieval_usd_per_gib",
    "aws_deep_archive_standard_retrieval_usd_per_gib", "aws_transfer_out_usd_per_gib",
    "aws_restore_temp_standard_usd_per_gib_month", "oci_put_usd_per_10000",
    "oci_get_usd_per_10000", "oci_storage_usd_per_gib_month",
)

# The database retains the original calculation units (GiB and, for Batch
# objects, per 1,000) so existing connection overrides remain correct.  The
# operator-facing contract deliberately mirrors the AWS Price List: decimal
# GB and one million Batch objects.  Conversion happens exactly at the API
# boundary and is never hidden inside a displayed price.
DECIMAL_GB_PER_GIB = 1024**3 / 1_000_000_000
PUBLIC_GB_RATE_FIELDS = {
    "aws_glacier_bulk_retrieval_usd_per_gib",
    "aws_glacier_standard_retrieval_usd_per_gib",
    "aws_deep_archive_bulk_retrieval_usd_per_gib",
    "aws_deep_archive_standard_retrieval_usd_per_gib",
    "aws_transfer_out_usd_per_gib",
    "aws_restore_temp_standard_usd_per_gib_month",
}
PUBLIC_BATCH_MILLION_OBJECT_FIELD = "aws_batch_object_usd_per_1000"


def public_rate_value(field: str, value: float | None) -> float | None:
    """Convert an internal calculation rate to its AWS Price List unit."""
    if value is None:
        return None
    if field in PUBLIC_GB_RATE_FIELDS:
        return float(value) / DECIMAL_GB_PER_GIB
    if field == PUBLIC_BATCH_MILLION_OBJECT_FIELD:
        return float(value) * 1000
    return float(value)


def internal_rate_value(field: str, value: float | None) -> float | None:
    """Convert an operator supplied Price List value to calculation units."""
    if value is None:
        return None
    if field in PUBLIC_GB_RATE_FIELDS:
        return float(value) * DECIMAL_GB_PER_GIB
    if field == PUBLIC_BATCH_MILLION_OBJECT_FIELD:
        return float(value) / 1000
    return float(value)


def public_rate_unit(field: str) -> str:
    if field == "aws_batch_job_usd":
        return "USD/job"
    if field == PUBLIC_BATCH_MILLION_OBJECT_FIELD:
        return "USD/1,000,000 objects"
    if field in {"aws_s3_put_list_usd_per_1000", "aws_s3_get_usd_per_1000"}:
        return "USD/1,000 requests"
    if field == "aws_restore_temp_standard_usd_per_gib_month":
        return "USD/GB-month"
    if field in PUBLIC_GB_RATE_FIELDS:
        return "USD/GB"
    return "USD/unit"


def pricing_or_create(session: Session, connection_id: int) -> CostPricing:
    pricing = session.scalar(select(CostPricing).where(CostPricing.aws_connection_id == connection_id))
    if not pricing:
        pricing = CostPricing(aws_connection_id=connection_id)
        session.add(pricing)
        session.flush()
    return pricing


def pricing_dict(pricing: CostPricing) -> dict:
    return {"aws_connection_id": pricing.aws_connection_id, "currency": pricing.currency,
            "reference": pricing.reference, "expected_restore_poll_cycles": pricing.expected_restore_poll_cycles,
            "include_aws_transfer_out": pricing.include_aws_transfer_out,
            "include_oci_costs": pricing.include_oci_costs,
            **{field: public_rate_value(field, getattr(pricing, field)) for field in PRICING_RATE_FIELDS},
            "rate_units": {field: public_rate_unit(field) for field in PRICING_RATE_FIELDS},
            "updated_at": pricing.updated_at}


AWS_PUBLIC_S3_REGION_URL = "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/{region}/index.json"
AWS_PUBLIC_TRANSFER_REGION_URL = "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSDataTransfer/current/{region}/index.json"


def first_on_demand_usd(terms: dict) -> float | None:
    def visit(value) -> float | None:
        if not isinstance(value, dict):
            return None
        price = (value.get("pricePerUnit") or {}).get("USD")
        if price is not None:
            try:
                return float(price)
            except (TypeError, ValueError):
                return None
        for child in value.values():
            found = visit(child)
            if found is not None:
                return found
        return None
    found = visit(terms.get("OnDemand") or {})
    if found is not None:
        return found
    return None


def public_s3_rates_from_catalog(catalog: dict) -> dict[str, float]:
    """Map stable S3 Price List attributes to Raijin's narrow cost model.

    AWS changes SKUs over time, so matching intentionally uses multiple public
    attributes rather than any SKU. Unmapped entries remain absent and are
    displayed as not estimated instead of silently using an unrelated rate.
    """
    rates: dict[str, float] = {}
    for product in (catalog.get("products") or {}).values():
        attributes = product.get("attributes") or {}
        blob = " ".join(str(attributes.get(key, "")).lower() for key in (
            "group", "groupDescription", "feeCode", "feeDescription", "usagetype", "operation",
            "storageClass", "volumeType", "productFamily"
        )).replace("-", " ").replace("_", " ").replace("/", " ")
        sku = product.get("sku")
        price = first_on_demand_usd({"OnDemand": (catalog.get("terms") or {}).get("OnDemand", {}).get(sku, {})}) if sku else None
        if price is None:
            continue
        # AWS publishes byte/GB prices in decimal GB. Keep calculation rates
        # normalized to GiB; ``global_pricing_summary`` exposes the original
        # AWS units separately for the operator-facing catalog.
        data_price = price * (1024**3 / 1_000_000_000)
        batch_fee = str(attributes.get("feeDescription") or "").lower()
        usage_type = str(attributes.get("usagetype") or "")
        is_standard_storage = attributes.get("storageClass") == "General Purpose" and (
            usage_type == "TimedStorage-ByteHrs" or re.fullmatch(r"[A-Z]+\d+-TimedStorage-ByteHrs", usage_type) is not None
        )
        if "batch" in blob and "job" in blob:
            rates.setdefault("aws_batch_job_usd", price)
        elif "per object fee for object operations performed by batch operations" in batch_fee:
            rates.setdefault("aws_batch_object_usd_per_1000", price * 1000)
        elif "tier1" in blob or "put/copy/post/list" in blob:
            rates.setdefault("aws_s3_put_list_usd_per_1000", price * 1000)
        elif "tier2" in blob or "get and all other" in blob:
            rates.setdefault("aws_s3_get_usd_per_1000", price * 1000)
        elif "deep" in blob and "retrieval" in blob and "bulk" in blob:
            rates.setdefault("aws_deep_archive_bulk_retrieval_usd_per_gib", data_price)
        elif "deep" in blob and "retrieval" in blob and "standard" in blob:
            rates.setdefault("aws_deep_archive_standard_retrieval_usd_per_gib", data_price)
        elif "glacier" in blob and "retrieval" in blob and "bulk" in blob and "deep" not in blob:
            rates.setdefault("aws_glacier_bulk_retrieval_usd_per_gib", data_price)
        elif "glacier" in blob and "retrieval" in blob and "standard" in blob and "deep" not in blob:
            rates.setdefault("aws_glacier_standard_retrieval_usd_per_gib", data_price)
        elif is_standard_storage:
            rates.setdefault("aws_restore_temp_standard_usd_per_gib_month", data_price)
    return rates


def public_transfer_rates_from_catalog(catalog: dict) -> dict[str, float]:
    """Return the regional AWS-to-external transfer price only.

    S3's own catalog includes MRAP and intra-AWS transfer entries that look
    similar but are not the Internet/OCI egress charge.  AWSDataTransfer has a
    precise regional product: ``AWS Outbound`` to ``External``.
    """
    terms = (catalog.get("terms") or {}).get("OnDemand") or {}
    for product in (catalog.get("products") or {}).values():
        attributes = product.get("attributes") or {}
        if (attributes.get("toLocation") != "External" or attributes.get("transferType") != "AWS Outbound"
                or attributes.get("fromLocation") in {None, "", "Global"}):
            continue
        price = first_on_demand_usd({"OnDemand": terms.get(product.get("sku"), {})})
        if price is not None:
            return {"aws_transfer_out_usd_per_gib": price * (1024**3 / 1_000_000_000)}
    return {}


def refresh_global_aws_pricing(session: Session, aws_region: str) -> GlobalAwsPricing:
    """Fetch the public regional Amazon S3 catalog with bounded network IO."""
    row = session.scalar(select(GlobalAwsPricing).where(GlobalAwsPricing.aws_region == aws_region))
    if not row:
        row = GlobalAwsPricing(aws_region=aws_region)
        session.add(row)
        session.flush()
    s3_url = AWS_PUBLIC_S3_REGION_URL.format(region=aws_region)
    transfer_url = AWS_PUBLIC_TRANSFER_REGION_URL.format(region=aws_region)
    try:
        def read_catalog(url: str) -> dict:
            request = Request(url, headers={"User-Agent": "raijin-data-migration/0.4"})
            with urlopen(request, timeout=60) as response:
                payload = response.read(64 * 1024 * 1024 + 1)
            if len(payload) > 64 * 1024 * 1024:
                raise RuntimeError("Public AWS Price List regional catalog exceeds 64 MiB safety limit")
            return json.loads(payload.decode("utf-8"))

        rates = public_s3_rates_from_catalog(read_catalog(s3_url))
        rates.update(public_transfer_rates_from_catalog(read_catalog(transfer_url)))
        if not rates:
            raise RuntimeError("No supported AWS rates were found in the public regional catalogs")
        row.rates_json, row.source_url, row.fetched_at, row.error = json.dumps(rates, sort_keys=True), f"{s3_url}; {transfer_url}", utcnow(), None
        record_event(session, "GLOBAL_AWS_PRICING_REFRESHED", f"Public AWS S3 pricing refreshed for {aws_region}; {len(rates)} rate(s) mapped")
    except Exception as error:
        row.error = f"{type(error).__name__}: {error}"[:8000]
        record_event(session, "GLOBAL_AWS_PRICING_REFRESH_FAILED", f"Public AWS S3 pricing refresh failed for {aws_region}: {type(error).__name__}")
        raise
    return row


def global_pricing_summary(session: Session, aws_region: str) -> dict:
    row = session.scalar(select(GlobalAwsPricing).where(GlobalAwsPricing.aws_region == aws_region))
    rates = json.loads(row.rates_json or "{}") if row else {}
    return {"aws_region": aws_region, "currency": row.currency if row else "USD", "rates": rates,
            "display_rates": {field: public_rate_value(field, value) for field, value in rates.items()},
            "rate_units": {field: public_rate_unit(field) for field in rates},
            "source_url": row.source_url if row else None, "fetched_at": row.fetched_at if row else None,
            "error": row.error if row else None}


def active_pricing_regions(session: Session) -> list[str]:
    """Include legacy source regions as well as current connection defaults.

    New sources inherit their connection region, but existing migration history
    can legitimately retain an older source region. Its wave must use the same
    public price list as the S3 operations it records.
    """
    connection_regions = session.scalars(select(AwsConnection.default_region).where(AwsConnection.archived_at.is_(None)))
    source_regions = session.scalars(select(Source.aws_region).where(Source.archived_at.is_(None)))
    return sorted({region for region in [*connection_regions, *source_regions] if region})


def refresh_due_global_aws_pricing(session: Session) -> None:
    """Best-effort periodic public catalog refresh; never blocks migration work."""
    settings = runtime_settings(session)
    if not settings.cost_estimation_enabled or not settings.cost_pricing_auto_refresh_enabled:
        return
    cutoff = utcnow() - timedelta(days=settings.cost_pricing_refresh_days)
    regions = active_pricing_regions(session)
    for region in regions:
        cached = session.scalar(select(GlobalAwsPricing).where(GlobalAwsPricing.aws_region == region))
        if cached and cached.fetched_at and cached.fetched_at >= cutoff:
            continue
        try:
            refresh_global_aws_pricing(session, region)
            session.commit()
        except Exception:
            session.commit()


def wave_cost_estimate(session: Session, wave: Wave) -> dict:
    """Build a transparent, deliberately conservative cost estimate.

    It is an estimate of billable units generated by Raijin, never a promise of
    the customer's AWS/OCI invoice. Rates remain blank until the customer
    supplies their regional/contractual prices for the connection.
    """
    source = wave.source
    # Observed timeline sources intentionally have no Secret-backed AWS connection.
    # They still use the same public catalog and billable-unit model, but do
    # not offer per-account contractual overrides or OCI price overrides.
    pricing = pricing_or_create(session, source.aws_connection_id) if source.aws_connection_id else None
    public = global_pricing_summary(session, source.aws_region)
    public_rates = public["rates"]
    settings = runtime_settings(session)
    objects = list(session.scalars(select(ObjectRecord).where(ObjectRecord.wave_id == wave.id)))
    source_objects = session.scalar(select(func.count(ObjectRecord.id)).where(ObjectRecord.source_id == source.id)) or 0
    total_bytes = sum(int(obj.size_bytes or 0) for obj in objects)
    total_gib = total_bytes / 1024**3
    archived = [obj for obj in objects if object_requires_restore(obj)]
    glacier_gib = sum(obj.size_bytes for obj in archived if (obj.storage_class or "").upper() == "GLACIER") / 1024**3
    deep_gib = sum(obj.size_bytes for obj in archived if (obj.storage_class or "").upper() == "DEEP_ARCHIVE") / 1024**3
    unpriced_archive_gib = sum(obj.size_bytes for obj in archived if (obj.storage_class or "").upper() not in {"GLACIER", "DEEP_ARCHIVE"}) / 1024**3
    part_bytes = max(16 * 1024**2, int(settings.multipart_part_size_mib) * 1024**2)
    oci_put_operations = 0
    for obj in objects:
        effective_part = max(part_bytes, math.ceil(int(obj.size_bytes or 0) / 10000))
        oci_put_operations += 1 if obj.size_bytes <= 16 * 1024**2 else math.ceil(obj.size_bytes / effective_part) + 2
    wave_pages = math.ceil(len(objects) / 1000) if objects else 0
    components: list[dict] = []
    missing: list[str] = []
    missing_by_category: dict[str, list[str]] = {"one_time": [], "recurring": [], "optional": []}

    def add(key: str, label: str, quantity: float, unit: str, rate_field: str, divisor: float = 1, category: str = "one_time") -> None:
        if not quantity:
            return
        custom_rate = getattr(pricing, rate_field) if pricing is not None else None
        rate = custom_rate if custom_rate is not None else public_rates.get(rate_field)
        display_quantity = quantity * DECIMAL_GB_PER_GIB if rate_field in PUBLIC_GB_RATE_FIELDS else quantity
        display_unit = unit.replace("GiB", "GB") if rate_field in PUBLIC_GB_RATE_FIELDS else unit
        entry = {"key": key, "label": label, "quantity": quantity, "unit": unit,
                 "display_quantity": display_quantity, "display_unit": display_unit,
                 "rate_field": rate_field, "rate": rate, "category": category,
                 "rate_display": public_rate_value(rate_field, rate), "rate_unit": public_rate_unit(rate_field),
                 "rate_source": "connection" if custom_rate is not None else ("aws_public" if rate is not None else "missing")}
        if rate is None:
            entry["cost"] = None
            missing.append(rate_field)
            missing_by_category[category].append(rate_field)
        else:
            entry["cost"] = round((quantity / divisor) * float(rate), 6)
        components.append(entry)

    if archived:
        add("batch_job", "S3 Batch Operations job", 1, "job", "aws_batch_job_usd")
        add("batch_objects", "S3 Batch Operations object tasks", len(archived), "objects", "aws_batch_object_usd_per_1000", 1000)
        add("manifest_put", "S3 manifest write", 1, "requests", "aws_s3_put_list_usd_per_1000", 1000)
        poll_cycles = pricing.expected_restore_poll_cycles if pricing is not None else 24
        add("restore_polling", "S3 restore availability checks (HeadObject)", len(archived) * poll_cycles, "requests", "aws_s3_get_usd_per_1000", 1000)
        add("restore_temp", "Temporary S3 Standard restored copy", (glacier_gib + deep_gib) * wave.restore_days / 30, "GiB-month", "aws_restore_temp_standard_usd_per_gib_month")
        retrieval_field = "aws_glacier_bulk_retrieval_usd_per_gib" if wave.restore_tier == "BULK" else "aws_glacier_standard_retrieval_usd_per_gib"
        add("glacier_retrieval", f"S3 Glacier {wave.restore_tier} retrieval", glacier_gib, "GiB", retrieval_field)
        retrieval_field = "aws_deep_archive_bulk_retrieval_usd_per_gib" if wave.restore_tier == "BULK" else "aws_deep_archive_standard_retrieval_usd_per_gib"
        add("deep_archive_retrieval", f"S3 Deep Archive {wave.restore_tier} retrieval", deep_gib, "GiB", retrieval_field)
    add("discovery", "Allocated S3 discovery ListObjectsV2 pages", wave_pages, "requests", "aws_s3_put_list_usd_per_1000", 1000)
    add("source_reads", "S3 object reads during transfer", len(objects), "requests", "aws_s3_get_usd_per_1000", 1000)
    if settings.preserve_s3_tags:
        add("tag_reads", "S3 object-tag reads", len(objects), "requests", "aws_s3_get_usd_per_1000", 1000)
    connection_allows_aws_transfer_out = pricing.include_aws_transfer_out if pricing is not None else True
    include_aws_transfer_out = settings.cost_include_aws_transfer_out and connection_allows_aws_transfer_out
    include_oci_costs = pricing.include_oci_costs if pricing is not None else False
    if include_aws_transfer_out:
        add("aws_transfer_out", "AWS data transfer out to OCI", total_gib, "GiB", "aws_transfer_out_usd_per_gib")
    if include_oci_costs:
        add("oci_writes", "OCI Object Storage write operations", oci_put_operations, "operations", "oci_put_usd_per_10000", 10000)
        add("oci_storage", "OCI destination storage (one month)", total_gib, "GiB-month", "oci_storage_usd_per_gib_month", category="recurring")
        add("deep_audit", "Optional deep SHA-256 audit OCI reads", len(objects), "operations", "oci_get_usd_per_10000", 10000, category="optional")
    one_time = [item["cost"] for item in components if item["category"] == "one_time"]
    recurring = [item["cost"] for item in components if item["category"] == "recurring"]
    optional = [item["cost"] for item in components if item["category"] == "optional"]
    def estimated(values: list[float | None]) -> float:
        return round(sum(value for value in values if value is not None), 6)

    # Keep the requested-retention estimate intact, but expose a separate
    # observed figure once the copy has actually run.  S3 bills the temporary
    # Standard copy for the time it remains restored; using transfer timestamps
    # here makes the operational report auditable without pretending it is an
    # invoice (AWS billing granularity and account agreements still apply).
    observed_temp_gib_months = 0.0
    observed_temp_objects = 0
    observed_temp_in_progress = 0
    now = utcnow()
    for obj in archived:
        restored_at = obj.restored_at
        if restored_at is None:
            continue
        if restored_at.tzinfo is None:
            restored_at = restored_at.replace(tzinfo=timezone.utc)
        end_at = obj.transferred_at or obj.restore_expires_at or now
        if end_at.tzinfo is None:
            end_at = end_at.replace(tzinfo=timezone.utc)
        if obj.transferred_at is None and obj.restore_expires_at is None:
            observed_temp_in_progress += 1
        observed_temp_objects += 1
        elapsed_seconds = max(0.0, (end_at - restored_at).total_seconds())
        observed_temp_gib_months += (int(obj.size_bytes or 0) / 1024**3) * elapsed_seconds / (30 * 24 * 3600)
    observed_temp_rate = (
        getattr(pricing, "aws_restore_temp_standard_usd_per_gib_month")
        if pricing is not None else None
    )
    if observed_temp_rate is None:
        observed_temp_rate = public_rates.get("aws_restore_temp_standard_usd_per_gib_month")
    observed_temp_cost = (
        round(observed_temp_gib_months * float(observed_temp_rate), 6)
        if observed_temp_rate is not None else None
    )
    return {"wave_id": wave.id, "connection_id": source.aws_connection_id,
            "connection_label": source.aws_connection.label if source.aws_connection else "AWS public Price List (test execution)",
            "currency": pricing.currency.upper() if pricing is not None else public["currency"].upper(),
            "pricing_reference": pricing.reference if pricing is not None else "Public AWS Price List; no contractual overrides in test execution mode",
            "pricing_updated_at": pricing.updated_at if pricing is not None else public.get("fetched_at"),
            "global_pricing": public,
            "complete": not missing_by_category["one_time"] and not unpriced_archive_gib,
            "missing_rates": sorted(set(missing)), "unpriced_archive_gib": round(unpriced_archive_gib, 6),
            "totals": {"one_time": estimated(one_time), "recurring_monthly": estimated(recurring), "optional_deep_audit": estimated(optional)},
            "total_completeness": {"one_time": not missing_by_category["one_time"] and not unpriced_archive_gib,
                                   "recurring_monthly": not missing_by_category["recurring"],
                                   "optional_deep_audit": not missing_by_category["optional"]},
            "quantities": {"objects": len(objects), "archive_objects": len(archived), "bytes": total_bytes,
                           "source_inventory_objects": int(source_objects), "multipart_part_mib": settings.multipart_part_size_mib,
                           "estimated_poll_cycles": pricing.expected_restore_poll_cycles if pricing is not None else 24,
                           "oci_write_operations": oci_put_operations},
            "observed_temporary_restore": {
                "objects": observed_temp_objects,
                "in_progress_objects": observed_temp_in_progress,
                "gib_months": round(observed_temp_gib_months, 9),
                "rate": observed_temp_rate,
                "cost": observed_temp_cost,
                "complete": observed_temp_objects == len(archived) and not observed_temp_in_progress,
                "note": "Valor observado até a transferência, expiração conhecida ou o instante atual; não substitui a estimativa de retenção solicitada.",
            },
            "components": components}


def aws_connection_configuration(connection: AwsConnection, secret: dict) -> dict:
    """Non-sensitive Secret fields safe to display to an authenticated local operator."""
    return {
        "id": connection.id,
        "label": connection.label,
        "secret_ocid": connection.secret_ocid,
        "schema_version": secret["schema_version"],
        "connection_name": connection.label,
        "aws_account_id": secret["aws_account_id"],
        "default_region": connection.default_region,
        "migration_role_arn": connection.migration_role_arn or secret.get("migration_role_arn", ""),
        "batch_operations_role_arn": connection.batch_operations_role_arn or secret.get("batch_operations_role_arn", ""),
        "control_bucket": connection.control_bucket,
        "regions": [aws_connection_region_dict(region) for region in sorted(
            connection.regions, key=lambda item: (item.aws_region, item.id)
        )],
        "secret_profile": "LEGACY" if secret.get("legacy_operational_profile") else "CREDENTIALS_ONLY",
        "private_endpoint": connection_endpoint_configuration(connection),
        "redacted_fields": ["bootstrap_access_key_id", "bootstrap_secret_access_key"],
    }


def console_principal(request: FastAPIRequest) -> dict:
    principal = getattr(request.state, "console_principal", None)
    if not principal:
        raise HTTPException(status_code=401, detail="Authentication required")
    return principal


def sse_frame(event: str | None, payload: dict | None = None) -> str:
    """Build a minimal Server-Sent Event frame without arbitrary text fields."""
    lines = []
    if event:
        lines.append(f"event: {event}")
    if payload is not None:
        lines.append("data: " + json.dumps(payload, separators=(",", ":"), sort_keys=True))
    return "\n".join(lines) + "\n\n"


@app.get("/api/stream/operations")
async def stream_operational_changes(request: FastAPIRequest) -> StreamingResponse:
    """Authenticated, compact server-to-console invalidation stream.

    The stream deliberately carries no event message, object key, credential,
    or operational snapshot.  The browser receives only IDs/topics and then
    refreshes the relevant existing API panel.
    """
    console_principal(request)
    token, subscriber = console_change_broadcaster.subscribe()

    async def stream() -> Generator[str, None, None]:
        try:
            yield sse_frame("ready", {"protocol": 1, "heartbeat_seconds": CONSOLE_SSE_HEARTBEAT_SECONDS})
            while True:
                if await request.is_disconnected():
                    break
                try:
                    change = await asyncio.to_thread(
                        subscriber.get, True, CONSOLE_SSE_HEARTBEAT_SECONDS,
                    )
                    yield sse_frame("change", change)
                except Empty:
                    # Comment frames keep proxies/NATs from silently closing
                    # an otherwise idle operational console stream.
                    yield ": keepalive\n\n"
        finally:
            console_change_broadcaster.unsubscribe(token)

    return StreamingResponse(stream(), media_type="text/event-stream", headers={
        "Cache-Control": "no-cache, no-transform",
        "Connection": "keep-alive",
        "X-Accel-Buffering": "no",
    })


def create_console_session(session: Session, user: ConsoleUser) -> tuple[str, str]:
    token, csrf = generate_session_token(), generate_csrf_token()
    now = utcnow()
    session.add(ConsoleSession(
        user_id=user.id, token_hash=hash_opaque_token(token), csrf_hash=hash_opaque_token(csrf),
        issued_at=now, last_seen_at=now,
        idle_expires_at=now + timedelta(minutes=web_auth_settings.session_idle_minutes),
        expires_at=now + timedelta(minutes=web_auth_settings.session_absolute_minutes),
    ))
    return token, csrf


def set_console_cookies(response: Response, token: str, csrf: str) -> None:
    cookie_lifetime = web_auth_settings.session_absolute_minutes * 60
    response.set_cookie(CONSOLE_SESSION_COOKIE, token, max_age=cookie_lifetime, httponly=True,
                        secure=web_auth_settings.external_https, samesite="lax", path="/")
    # The CSRF value is not a credential. It is intentionally readable by the
    # same-origin JS client so it can be sent in a custom header.
    response.set_cookie(CONSOLE_CSRF_COOKIE, csrf, max_age=cookie_lifetime, httponly=False,
                        secure=web_auth_settings.external_https, samesite="lax", path="/")


def console_user_view(user: ConsoleUser) -> dict:
    return {"id": user.id, "username": user.username, "role": user.role,
            "enabled": user.enabled, "must_change_password": user.must_change_password, "mfa_enabled": user.mfa_enabled,
            "display_name": user.display_name, "email": user.email,
            "last_login_at": user.last_login_at, "created_at": user.created_at}


def admin_mfa_enrollment_recommended(user: ConsoleUser) -> bool:
    """MFA stays optional at this stage, but is continuously prompted for ADMIN."""
    return user.role == ConsoleRole.ADMIN and not user.mfa_enabled


CONSOLE_EMAIL_PATTERN = re.compile(r"^[^\s@]+@[^\s@]+\.[^\s@]+$")


def normalize_console_profile(display_name: str | None, email: str | None) -> tuple[str | None, str | None]:
    name = str(display_name or "").strip() or None
    address = str(email or "").strip().lower() or None
    if name and (len(name) > 128 or any(ord(character) < 32 for character in name)):
        raise ValueError("Display name contains invalid characters")
    if address and not CONSOLE_EMAIL_PATTERN.fullmatch(address):
        raise ValueError("Email address is invalid")
    return name, address


def console_profile_view(user: ConsoleUser, session: Session | None = None) -> dict:
    authenticators = console_mfa_authenticators(session, user.id) if session else []
    name_parts = str(user.display_name or "").split(maxsplit=1)
    return {"username": user.username, "role": user.role, "display_name": user.display_name,
            "email": user.email, "first_name": name_parts[0] if name_parts else "",
            "last_name": name_parts[1] if len(name_parts) > 1 else "",
            "last_login_at": user.last_login_at, "mfa_enabled": user.mfa_enabled,
            "mfa_authenticators": [{"id": item.id, "label": item.label, "created_at": item.created_at,
                                    "last_used_at": item.last_used_at} for item in authenticators]}


MAX_CONSOLE_PASSWORD_HISTORY = 12


def console_auth_settings_view(settings: ConsoleAuthSettings) -> dict:
    return {"password_history_count": int(settings.password_history_count or 0)}


def console_auth_security_summary(session: Session, *, now: datetime | None = None) -> dict:
    """Return aggregate console-security signals without exposing identities.

    This is deliberately an ADMIN-only read model.  It reports counts and
    thresholds only: usernames, origin fingerprints, credentials and session
    tokens never leave the audit tables through this endpoint.
    """
    now = now or utcnow()
    alert_cutoff = now - timedelta(seconds=CONSOLE_AUTH_ALERT_WINDOW_SECONDS)
    soft_cutoff = now - timedelta(seconds=CONSOLE_LOGIN_SOFT_WINDOW_SECONDS)
    failed_login_events = int(session.scalar(select(func.count(ConsoleAuthAuditEvent.id)).where(
        ConsoleAuthAuditEvent.event_type.in_(["LOGIN_FAILED", "LOGIN_RATE_LIMITED"]),
        ConsoleAuthAuditEvent.created_at >= alert_cutoff,
    )) or 0)
    rate_limited_events = int(session.scalar(select(func.count(ConsoleAuthAuditEvent.id)).where(
        ConsoleAuthAuditEvent.event_type == "LOGIN_RATE_LIMITED",
        ConsoleAuthAuditEvent.created_at >= alert_cutoff,
    )) or 0)
    denied_events = int(session.scalar(select(func.count(ConsoleAuthAuditEvent.id)).where(
        ConsoleAuthAuditEvent.event_type.in_(["AUTHORIZATION_DENIED", "CSRF_REJECTED"]),
        ConsoleAuthAuditEvent.created_at >= alert_cutoff,
    )) or 0)

    def throttled_identity_count(cutoff: datetime, threshold: int) -> int:
        rows = session.execute(select(ConsoleLoginAttempt.identity_hash).where(
            ConsoleLoginAttempt.succeeded.is_(False),
            ConsoleLoginAttempt.created_at >= cutoff,
        ).group_by(ConsoleLoginAttempt.identity_hash).having(
            func.count(ConsoleLoginAttempt.id) >= threshold
        )).all()
        return len(rows)

    hard_lockouts = throttled_identity_count(alert_cutoff, CONSOLE_LOGIN_MAX_FAILURES)
    soft_lockouts = throttled_identity_count(soft_cutoff, CONSOLE_LOGIN_SOFT_FAILURES)
    ready_admins = int(session.scalar(select(func.count(ConsoleUser.id)).where(
        ConsoleUser.role == ConsoleRole.ADMIN,
        ConsoleUser.enabled.is_(True),
        ConsoleUser.must_change_password.is_(False),
    )) or 0)
    bootstrap_required = bool(web_auth_settings.enabled and (
        web_auth_settings.bootstrap_required or ready_admins == 0
    ))
    return {
        "generated_at": now,
        "window_seconds": CONSOLE_AUTH_ALERT_WINDOW_SECONDS,
        "bootstrap_required": bootstrap_required,
        "ready_admins": ready_admins,
        "failed_logins": failed_login_events,
        "rate_limited": rate_limited_events,
        "active_lockouts": max(hard_lockouts, soft_lockouts),
        "authorization_denied": denied_events,
        "denied_alert_threshold": CONSOLE_AUTH_DENIED_ALERT_THRESHOLD,
    }


def console_password_reused(session: Session, user: ConsoleUser, candidate: str,
                            history_count: int) -> bool:
    """Check current plus the configured number of prior Argon2id hashes."""
    hasher = PasswordHasher()
    if hasher.verify(user.password_hash, candidate):
        return True
    if history_count <= 0:
        return False
    previous = session.scalars(select(ConsolePasswordHistory).where(
        ConsolePasswordHistory.user_id == user.id
    ).order_by(ConsolePasswordHistory.changed_at.desc(), ConsolePasswordHistory.id.desc()).limit(history_count))
    return any(hasher.verify(item.password_hash, candidate) for item in previous)


def replace_console_password(session: Session, user: ConsoleUser, password: str,
                             *, history_count: int) -> None:
    """Persist the outgoing hash then replace it after reuse-policy validation."""
    candidate = validate_password(password)
    if console_password_reused(session, user, candidate, history_count):
        raise ValueError(
            "New password must differ from the current password and the last "
            f"{history_count} password(s)"
        )
    session.add(ConsolePasswordHistory(user_id=user.id, password_hash=user.password_hash))
    user.password_hash = PasswordHasher().hash(candidate)
    # Retain enough hashes for a future increase without retaining an
    # unbounded authentication artifact.
    history = list(session.scalars(select(ConsolePasswordHistory).where(
        ConsolePasswordHistory.user_id == user.id
    ).order_by(ConsolePasswordHistory.changed_at.desc(), ConsolePasswordHistory.id.desc())))
    for item in history[MAX_CONSOLE_PASSWORD_HISTORY:]:
        session.delete(item)


def mfa_encrypt(secret: str) -> str:
    return _mfa_cipher.encrypt(secret.encode("ascii")).decode("ascii")


def mfa_decrypt(value: str | None) -> str:
    if not value:
        raise ValueError("MFA secret is unavailable")
    try:
        return _mfa_cipher.decrypt(value.encode("ascii")).decode("ascii")
    except (InvalidToken, UnicodeDecodeError) as error:
        raise ValueError("MFA secret cannot be read") from error


def generate_totp_secret() -> str:
    return base64.b32encode(secrets.token_bytes(20)).decode("ascii").rstrip("=")


def verify_totp(secret: str, code: str, *, now: int | None = None) -> bool:
    normalized = re.sub(r"[\s-]", "", str(code))
    if not re.fullmatch(r"\d{6}", normalized):
        return False
    timestamp = int(time.time()) if now is None else now
    key = base64.b32decode(secret + "=" * (-len(secret) % 8), casefold=True)
    for offset in (-1, 0, 1):
        counter = (timestamp // 30) + offset
        digest = hmac.new(key, struct.pack(">Q", counter), hashlib.sha1).digest()
        start = digest[-1] & 0x0F
        expected = str(((struct.unpack(">I", digest[start:start + 4])[0] & 0x7fffffff) % 1_000_000)).zfill(6)
        if hmac.compare_digest(expected, normalized):
            return True
    return False


def generate_recovery_codes(session: Session, user: ConsoleUser) -> list[str]:
    session.execute(delete(ConsoleMfaRecoveryCode).where(ConsoleMfaRecoveryCode.user_id == user.id))
    codes = [secrets.token_hex(5).upper() for _ in range(10)]
    session.add_all(ConsoleMfaRecoveryCode(user_id=user.id, code_hash=hash_opaque_token(code)) for code in codes)
    return codes


def migrate_legacy_mfa_authenticators() -> None:
    """Move the pre-multiple-authenticator secret into the additive table."""
    with SessionLocal() as session:
        users = session.scalars(select(ConsoleUser).where(
            ConsoleUser.mfa_secret_encrypted.is_not(None)
        )).all()
        changed = False
        for user in users:
            exists = session.scalar(select(ConsoleMfaAuthenticator.id).where(
                ConsoleMfaAuthenticator.user_id == user.id
            ).limit(1))
            if not exists:
                session.add(ConsoleMfaAuthenticator(user_id=user.id, label="Authenticator 1",
                                                    secret_encrypted=user.mfa_secret_encrypted))
                user.mfa_enabled = True
                changed = True
        if changed:
            session.commit()


def console_mfa_authenticators(session: Session, user_id: int) -> list[ConsoleMfaAuthenticator]:
    return list(session.scalars(select(ConsoleMfaAuthenticator).where(
        ConsoleMfaAuthenticator.user_id == user_id
    ).order_by(ConsoleMfaAuthenticator.created_at, ConsoleMfaAuthenticator.id)))


def totp_enrollment_uri(user: ConsoleUser, secret: str) -> str:
    """Build the standard URI consumed by authenticator applications."""
    from urllib.parse import quote
    issuer = "RAIJIN"
    label = f"{issuer}:{user.username}"
    return (f"otpauth://totp/{quote(label)}?secret={secret}&issuer={quote(issuer)}"
            "&algorithm=SHA1&digits=6&period=30")


def mfa_verified_or_recovery(session: Session, user: ConsoleUser, code: str) -> bool:
    authenticators = console_mfa_authenticators(session, user.id)
    if not authenticators and user.mfa_secret_encrypted:
        # Compatibility for an in-flight upgraded process before its startup
        # migration has materialized the legacy secret.
        authenticators = [ConsoleMfaAuthenticator(secret_encrypted=user.mfa_secret_encrypted,
                                                   user_id=user.id, label="Authenticator 1")]
    for authenticator in authenticators:
        try:
            if verify_totp(mfa_decrypt(authenticator.secret_encrypted), code):
                if authenticator.id is not None:
                    authenticator.last_used_at = utcnow()
                return True
        except ValueError:
            continue
    candidate = hash_opaque_token(re.sub(r"[\s-]", "", str(code)).upper())
    recovery = session.scalar(select(ConsoleMfaRecoveryCode).where(
        ConsoleMfaRecoveryCode.user_id == user.id, ConsoleMfaRecoveryCode.code_hash == candidate,
        ConsoleMfaRecoveryCode.used_at.is_(None)
    ))
    if recovery:
        recovery.used_at = utcnow()
        return True
    return False


@app.get("/login", response_class=HTMLResponse)
def login_page() -> HTMLResponse:
    if not web_auth_settings.enabled:
        return RedirectResponse("/", status_code=303)
    with open("app/static/login.html", encoding="utf-8") as page:
        # The document is no-store, but a browser may retain a static script.
        # Version the login controller as well so newly added authentication UI
        # controls never render without their matching behavior after a rollout.
        content = page.read().replace("</body>", f'<script src="/static/login.js?v={RAIJIN_BUILD_REVISION}"></script></body>')
        return HTMLResponse(content, headers={"Cache-Control": "no-store", "Referrer-Policy": "no-referrer"})


@app.post("/api/auth/login")
def console_login(payload: ConsoleLoginRequest, request: FastAPIRequest,
                  session: Session = Depends(get_session)) -> Response:
    if not web_auth_settings.enabled:
        raise HTTPException(status_code=404, detail="Local web authentication is disabled")
    origin_hash = auth_client_origin(request)
    identity_hash = hashlib.sha256((payload.username.strip().lower() + ":" + origin_hash).encode("utf-8")).hexdigest()
    now = utcnow()
    failures = session.scalar(select(func.count(ConsoleLoginAttempt.id)).where(
        ConsoleLoginAttempt.identity_hash == identity_hash,
        ConsoleLoginAttempt.succeeded.is_(False),
        ConsoleLoginAttempt.created_at >= now - timedelta(seconds=CONSOLE_LOGIN_WINDOW_SECONDS),
    )) or 0
    short_failures = session.scalar(select(func.count(ConsoleLoginAttempt.id)).where(
        ConsoleLoginAttempt.identity_hash == identity_hash,
        ConsoleLoginAttempt.succeeded.is_(False),
        ConsoleLoginAttempt.created_at >= now - timedelta(seconds=CONSOLE_LOGIN_SOFT_WINDOW_SECONDS),
    )) or 0
    if login_throttled(int(failures), int(short_failures)):
        auth_audit(session, "LOGIN_RATE_LIMITED", target="redacted", result="DENIED", request=request)
        session.commit()
        raise HTTPException(status_code=429, detail="Authentication temporarily unavailable")
    try:
        username = normalize_username(payload.username)
    except ValueError:
        username = "invalid"
    user = session.scalar(select(ConsoleUser).where(ConsoleUser.username == username))
    valid = bool(user and user.enabled and PasswordHasher().verify(user.password_hash, payload.password))
    session.add(ConsoleLoginAttempt(identity_hash=identity_hash, succeeded=valid))
    if not valid:
        auth_audit(session, "LOGIN_FAILED", target="redacted", result="DENIED", request=request)
        session.commit()
        raise HTTPException(status_code=401, detail="Invalid username or password")
    if PasswordHasher().needs_rehash(user.password_hash):
        user.password_hash = PasswordHasher().hash(payload.password)
    if user.mfa_enabled:
        challenge_token = generate_session_token()
        session.add(ConsoleMfaChallenge(
            user_id=user.id, token_hash=hash_opaque_token(challenge_token), origin_hash=origin_hash,
            expires_at=now + timedelta(minutes=5),
        ))
        auth_audit(session, "PASSWORD_VERIFIED_MFA_REQUIRED", actor_user_id=user.id,
                   target=user.username, request=request)
        session.commit()
        return JSONResponse({"mfa_required": True, "challenge_token": challenge_token})
    user.last_login_at = now
    token, csrf = create_console_session(session, user)
    auth_audit(session, "LOGIN_SUCCEEDED", actor_user_id=user.id, target=user.username, request=request)
    session.execute(delete(ConsoleLoginAttempt).where(
        ConsoleLoginAttempt.created_at < now - timedelta(days=CONSOLE_LOGIN_ATTEMPT_RETENTION_DAYS)))
    session.execute(delete(ConsoleAuthAuditEvent).where(
        ConsoleAuthAuditEvent.created_at < now - timedelta(days=CONSOLE_AUTH_EVENT_RETENTION_DAYS)))
    session.commit()
    response = JSONResponse(jsonable_encoder({"user": console_user_view(user), "csrf_token": csrf,
                                              "must_change_password": user.must_change_password,
                                              "mfa_enrollment_recommended": admin_mfa_enrollment_recommended(user)}))
    set_console_cookies(response, token, csrf)
    return response


@app.post("/api/auth/mfa/verify")
def console_verify_mfa(payload: ConsoleMfaVerifyRequest, request: FastAPIRequest,
                       session: Session = Depends(get_session)) -> Response:
    now = utcnow()
    challenge = session.scalar(select(ConsoleMfaChallenge).where(
        ConsoleMfaChallenge.token_hash == hash_opaque_token(payload.challenge_token),
        ConsoleMfaChallenge.completed_at.is_(None), ConsoleMfaChallenge.expires_at > now,
    ))
    origin_hash = auth_client_origin(request)
    if not challenge or not hmac.compare_digest(challenge.origin_hash, origin_hash) or challenge.attempts >= 5:
        raise HTTPException(status_code=401, detail="MFA challenge is invalid or expired")
    user = session.get(ConsoleUser, challenge.user_id)
    if not user or not user.enabled or not user.mfa_enabled:
        raise HTTPException(status_code=401, detail="MFA challenge is invalid or expired")
    if not mfa_verified_or_recovery(session, user, payload.code):
        challenge.attempts += 1
        auth_audit(session, "MFA_FAILED", actor_user_id=user.id, target=user.username,
                   result="DENIED", request=request)
        session.commit()
        raise HTTPException(status_code=401, detail="Invalid authentication code")
    challenge.completed_at = now
    user.last_login_at = now
    token, csrf = create_console_session(session, user)
    auth_audit(session, "MFA_VERIFIED", actor_user_id=user.id, target=user.username, request=request)
    auth_audit(session, "LOGIN_SUCCEEDED", actor_user_id=user.id, target=user.username, request=request,
               detail={"mfa": True})
    session.commit()
    response = JSONResponse(jsonable_encoder({"user": console_user_view(user), "csrf_token": csrf,
                                              "must_change_password": user.must_change_password,
                                              "mfa_enrollment_recommended": admin_mfa_enrollment_recommended(user)}))
    set_console_cookies(response, token, csrf)
    return response


@app.get("/api/auth/me")
def console_auth_me(request: FastAPIRequest) -> dict:
    if not web_auth_settings.enabled:
        return {"enabled": False}
    principal = console_principal(request)
    csrf = request.cookies.get(CONSOLE_CSRF_COOKIE, "")
    return {"enabled": True, "user": principal, "csrf_token": csrf,
            "mfa_enrollment_recommended": principal["role"] == ConsoleRole.ADMIN and not principal["mfa_enabled"]}


@app.get("/api/auth/profile")
def console_get_profile(request: FastAPIRequest, session: Session = Depends(get_session)) -> dict:
    user = session.get(ConsoleUser, console_principal(request)["id"])
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    return console_profile_view(user, session)


@app.patch("/api/auth/profile")
def console_update_profile(payload: ConsoleProfileUpdate, request: FastAPIRequest,
                           session: Session = Depends(get_session)) -> dict:
    user = session.get(ConsoleUser, console_principal(request)["id"])
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    if payload.first_name is None or payload.last_name is None:
        raise HTTPException(status_code=422, detail="First name and last name are required")
    try:
        display_name, _ = normalize_console_profile(
            f"{payload.first_name.strip()} {payload.last_name.strip()}", None)
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    user.display_name = display_name
    auth_audit(session, "PROFILE_UPDATED", actor_user_id=user.id, target=user.username,
               request=request, detail={"fields": ["display_name"]})
    session.commit()
    return console_profile_view(user, session)


@app.post("/api/auth/mfa/enrollment")
def console_start_mfa_enrollment(request: FastAPIRequest,
                                 payload: ConsoleMfaEnrollStart = ConsoleMfaEnrollStart(),
                                 session: Session = Depends(get_session)) -> dict:
    user = session.get(ConsoleUser, console_principal(request)["id"])
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    existing = console_mfa_authenticators(session, user.id)
    if len(existing) >= 2:
        raise HTTPException(status_code=409, detail="A maximum of two authenticators is allowed")
    label = str(payload.label or "").strip() or f"Authenticator {len(existing) + 1}"
    if any(ord(character) < 32 for character in label):
        raise HTTPException(status_code=422, detail="Authenticator label contains invalid characters")
    secret = generate_totp_secret()
    user.mfa_pending_secret_encrypted = mfa_encrypt(secret)
    user.mfa_pending_label = label
    auth_audit(session, "MFA_ENROLLMENT_STARTED", actor_user_id=user.id, target=user.username, request=request,
               detail={"label": label})
    session.commit()
    return {"secret": secret, "otpauth_uri": totp_enrollment_uri(user, secret), "issuer": "RAIJIN",
            "username": user.username, "qr_code_url": "/api/auth/mfa/enrollment/qr"}


@app.get("/api/auth/mfa/enrollment/qr", response_class=Response)
def console_mfa_enrollment_qr(request: FastAPIRequest, session: Session = Depends(get_session)) -> Response:
    """Render a pending enrollment as SVG without disclosing its secret in a URL."""
    user = session.get(ConsoleUser, console_principal(request)["id"])
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    try:
        secret = mfa_decrypt(user.mfa_pending_secret_encrypted)
    except ValueError as error:
        raise HTTPException(status_code=409, detail="Start MFA enrollment before requesting its QR code") from error
    image = qrcode.make(totp_enrollment_uri(user, secret), image_factory=SvgPathImage,
                        border=3, box_size=8)
    return Response(image.to_string(encoding="unicode"), media_type="image/svg+xml",
                    headers={"Cache-Control": "no-store"})


@app.post("/api/auth/mfa/enrollment/confirm")
def console_confirm_mfa_enrollment(payload: ConsoleMfaEnrollConfirm, request: FastAPIRequest,
                                   session: Session = Depends(get_session)) -> dict:
    user = session.get(ConsoleUser, console_principal(request)["id"])
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    try:
        secret = mfa_decrypt(user.mfa_pending_secret_encrypted)
    except ValueError as error:
        raise HTTPException(status_code=409, detail="Start MFA enrollment before confirming it") from error
    if not verify_totp(secret, payload.code):
        auth_audit(session, "MFA_ENROLLMENT_FAILED", actor_user_id=user.id, target=user.username,
                   result="DENIED", request=request)
        session.commit()
        raise HTTPException(status_code=422, detail="Invalid authentication code")
    authenticators = console_mfa_authenticators(session, user.id)
    if len(authenticators) >= 2:
        raise HTTPException(status_code=409, detail="A maximum of two authenticators is allowed")
    label = user.mfa_pending_label or f"Authenticator {len(authenticators) + 1}"
    session.add(ConsoleMfaAuthenticator(user_id=user.id, label=label, secret_encrypted=mfa_encrypt(secret)))
    user.mfa_pending_secret_encrypted, user.mfa_pending_label, user.mfa_enabled = None, None, True
    recovery_codes = generate_recovery_codes(session, user)
    auth_audit(session, "MFA_ENABLED", actor_user_id=user.id, target=user.username, request=request)
    session.commit()
    return {"enabled": True, "recovery_codes": recovery_codes, "authenticator_label": label}


@app.delete("/api/auth/mfa/authenticators/{authenticator_id}")
def console_remove_mfa_authenticator(authenticator_id: int, request: FastAPIRequest,
                                     session: Session = Depends(get_session)) -> dict:
    user = session.get(ConsoleUser, console_principal(request)["id"])
    authenticator = session.get(ConsoleMfaAuthenticator, authenticator_id)
    if not user or not authenticator or authenticator.user_id != user.id:
        raise HTTPException(status_code=404, detail="Authenticator not found")
    label = authenticator.label
    remaining = len(console_mfa_authenticators(session, user.id)) - 1
    session.delete(authenticator)
    user.mfa_enabled = remaining > 0
    if remaining == 0:
        user.mfa_secret_encrypted = None
        session.execute(delete(ConsoleMfaRecoveryCode).where(ConsoleMfaRecoveryCode.user_id == user.id))
    session.execute(delete(ConsoleMfaChallenge).where(ConsoleMfaChallenge.user_id == user.id))
    session.execute(update(ConsoleSession).where(ConsoleSession.user_id == user.id,
        ConsoleSession.id != request.state.console_session_id,
        ConsoleSession.revoked_at.is_(None)).values(revoked_at=utcnow(), revoke_reason="mfa_authenticator_removed"))
    auth_audit(session, "MFA_AUTHENTICATOR_REMOVED", actor_user_id=user.id, target=user.username,
               request=request, detail={"label": label, "remaining": remaining})
    session.commit()
    return console_profile_view(user, session)


@app.post("/api/auth/logout")
def console_logout(request: FastAPIRequest, session: Session = Depends(get_session)) -> Response:
    principal = console_principal(request)
    browser_session = session.get(ConsoleSession, request.state.console_session_id)
    if browser_session and browser_session.revoked_at is None:
        browser_session.revoked_at, browser_session.revoke_reason = utcnow(), "logout"
    auth_audit(session, "LOGOUT", actor_user_id=principal["id"], target=principal["username"], request=request)
    session.commit()
    response = JSONResponse({"ok": True})
    response.delete_cookie(CONSOLE_SESSION_COOKIE, path="/")
    response.delete_cookie(CONSOLE_CSRF_COOKIE, path="/")
    return response


@app.post("/api/auth/password")
def console_change_password(payload: ConsolePasswordChange, request: FastAPIRequest,
                            session: Session = Depends(get_session)) -> Response:
    principal = console_principal(request)
    user = session.get(ConsoleUser, principal["id"])
    completing_bootstrap = bool(user and user.must_change_password and web_auth_settings.bootstrap_required)
    # A newly bootstrapped/administratively reset user already proved control
    # of this short-lived session at login. Requiring the old temporary secret
    # again would force the browser to retain it. Normal password changes keep
    # the usual current-password verification.
    if not user or (not user.must_change_password and
                    not PasswordHasher().verify(user.password_hash, payload.current_password)):
        raise HTTPException(status_code=400, detail="Current password is invalid")
    settings = session.get(ConsoleAuthSettings, 1)
    history_count = int(settings.password_history_count if settings else 3)
    try:
        replace_console_password(session, user, payload.new_password, history_count=history_count)
    except ValueError as error:
        auth_audit(session, "PASSWORD_REUSE_REJECTED", actor_user_id=user.id,
                   target=user.username, result="DENIED", request=request,
                   detail={"history_count": history_count})
        session.commit()
        raise HTTPException(status_code=422, detail=str(error)) from error
    user.must_change_password = False
    session.execute(update(ConsoleSession).where(ConsoleSession.user_id == user.id,
        ConsoleSession.revoked_at.is_(None)).values(revoked_at=utcnow(), revoke_reason="password_changed"))
    token, csrf = create_console_session(session, user)
    auth_audit(session, "PASSWORD_CHANGED", actor_user_id=user.id, target=user.username, request=request)
    session.commit()
    if completing_bootstrap:
        # The app cannot remove the root-owned bootstrap file.  Request its
        # retirement through the same constrained host channel; the resulting
        # restart revokes this temporary session by design.
        try:
            Path(os.environ.get("RAIJIN_WEB_BIND_REQUEST_FILE", "/run/web-bind-control/request.json")).parent.joinpath(
                "retire-bootstrap"
            ).touch(exist_ok=True)
        except OSError:
            pass
    response = JSONResponse(jsonable_encoder({"user": console_user_view(user), "csrf_token": csrf,
                                              "mfa_enrollment_recommended": admin_mfa_enrollment_recommended(user)}))
    set_console_cookies(response, token, csrf)
    return response


@app.get("/api/admin/users")
def console_list_users(session: Session = Depends(get_session)) -> list[dict]:
    return [console_user_view(user) for user in session.scalars(select(ConsoleUser).order_by(ConsoleUser.username))]


@app.get("/api/admin/auth-settings")
def console_get_auth_settings(session: Session = Depends(get_session)) -> dict:
    settings = session.get(ConsoleAuthSettings, 1)
    if settings is None:
        settings = ConsoleAuthSettings(id=1)
        session.add(settings)
        session.commit()
    return console_auth_settings_view(settings)


@app.put("/api/admin/auth-settings")
def console_update_auth_settings(payload: ConsoleAuthSettingsUpdate, request: FastAPIRequest,
                                 session: Session = Depends(get_session)) -> dict:
    settings = session.get(ConsoleAuthSettings, 1)
    if settings is None:
        settings = ConsoleAuthSettings(id=1)
        session.add(settings)
    settings.password_history_count = payload.password_history_count
    auth_audit(session, "AUTH_SETTINGS_UPDATED", actor_user_id=console_principal(request)["id"],
               target="password_history_count", request=request,
               detail={"password_history_count": payload.password_history_count})
    session.commit()
    return console_auth_settings_view(settings)


WEB_BIND_ACTIVE_WORK_CONFIRMATION = "RECREATE_NETWORK"


def console_web_bind_impact(session: Session | None = None) -> dict:
    """Return durable work that will be paused by an endpoint maintenance run."""
    if session is None:
        return {"active_transfers": 0, "running_tasks": 0, "running_discoveries": 0, "total": 0}
    active_transfers = int(session.scalar(select(func.count(TransferQueueItem.id)).where(
        TransferQueueItem.state.in_((TransferQueueState.LEASED, TransferQueueState.MULTIPART_RESUME))
    )) or 0)
    running_tasks = int(session.scalar(select(func.count(Task.id)).where(Task.state == TaskState.RUNNING)) or 0)
    running_discoveries = int(session.scalar(select(func.count(DiscoveryJob.id)).where(
        DiscoveryJob.state == TaskState.RUNNING
    )) or 0)
    return {
        "active_transfers": active_transfers,
        "running_tasks": running_tasks,
        "running_discoveries": running_discoveries,
        "total": active_transfers + running_tasks + running_discoveries,
    }


def console_web_bind_state(session: Session | None = None) -> dict:
    """Expose only non-secret endpoint state; host remains the authority."""
    request_file = Path(os.environ.get("RAIJIN_WEB_BIND_REQUEST_FILE", "/run/web-bind-control/request.json"))
    result_file = Path(os.environ.get("RAIJIN_WEB_BIND_RESULT_FILE", "/run/web-bind-control/result.json"))
    result: dict = {}
    try:
        result = json.loads(result_file.read_text(encoding="utf-8")) if result_file.is_file() else {}
    except (OSError, json.JSONDecodeError):
        result = {"status": "UNKNOWN", "message": "The host result is unreadable."}
    return {
        "host": web_auth_settings.bind_host,
        "port": int(os.environ.get("RAIJIN_WEB_BIND_PORT", "1604")),
        "transport": web_auth_settings.transport,
        "trusted_upstream_ips": list(web_auth_settings.trusted_upstream_networks),
        "locked": bool(web_auth_settings.bootstrap_required),
        "lock_reason": "Bootstrap is incomplete; endpoint settings remain loopback-only." if web_auth_settings.bootstrap_required else "",
        "pending": request_file.exists() or request_file.with_name(f"{request_file.name}.processing").exists(),
        "result": result,
        "impact": console_web_bind_impact(session),
        "confirmation_phrase": WEB_BIND_ACTIVE_WORK_CONFIRMATION,
    }


def console_update_control_state() -> dict:
    """Expose a sanitized, host-authored source-update state to ADMIN only."""
    request_file = Path(os.environ.get("RAIJIN_UPDATE_REQUEST_FILE", "/run/update-control/request.json"))
    result_file = Path(os.environ.get("RAIJIN_UPDATE_RESULT_FILE", "/run/update-control/result.json"))
    fallback = {
        "state": "UNAVAILABLE",
        "message": "Host update control is unavailable.",
        "current_revision": RAIJIN_BUILD_REVISION,
        "available_revision": None,
        "previous_revision": None,
        "progress": 0,
        "impact": {},
        "database_schema_revision": None,
        "updated_at": None,
        "request_id": None,
    }
    try:
        state = json.loads(result_file.read_text(encoding="utf-8")) if result_file.is_file() else fallback
        if not isinstance(state, dict):
            raise ValueError("Invalid update status")
    except (OSError, ValueError, json.JSONDecodeError):
        state = {**fallback, "state": "UNKNOWN", "message": "Host update status is unreadable."}
    state = {**fallback, **{key: state.get(key) for key in fallback if key in state}}
    if not re.fullmatch(r"[0-9a-f]{32}", str(state.get("request_id") or "")):
        state["request_id"] = None
    try:
        state["progress"] = min(100, max(0, int(state.get("progress") or 0)))
    except (TypeError, ValueError):
        state["progress"] = 0
    raw_impact = state.get("impact")
    if not isinstance(raw_impact, dict):
        raw_impact = {}
    try:
        commit_count = min(100000, max(0, int(raw_impact.get("commit_count") or 0)))
    except (TypeError, ValueError):
        commit_count = 0
    state["impact"] = {
        "classification": str(raw_impact.get("classification") or "UNKNOWN")[:64],
        "components": [str(value)[:64] for value in raw_impact.get("components", []) if isinstance(value, str)][:12],
        "transfer_impact": str(raw_impact.get("transfer_impact") or "UNKNOWN")[:64],
        "installation_strategy": str(raw_impact.get("installation_strategy") or "FULL_CONTROLLED_RESTART")[:64],
        "rollout_eligible": bool(raw_impact.get("rollout_eligible")),
        "rollout_eligibility_reason": str(raw_impact.get("rollout_eligibility_reason") or "")[:128],
        "changed_files": [str(value)[:512] for value in raw_impact.get("changed_files", []) if isinstance(value, str)][:100],
        "commits": [
            {
                "revision": str(value.get("revision") or "")[:40],
                "subject": str(value.get("subject") or "")[:512],
            }
            for value in raw_impact.get("commits", [])[:100]
            if isinstance(value, dict)
        ],
        "commit_count": commit_count,
        "commits_truncated": bool(raw_impact.get("commits_truncated")),
    }
    # The root agent atomically claims ``request.json`` by renaming it to
    # ``request.json.processing``. Keep that exact filename visible to the
    # console while the check is running; ``with_suffix`` would incorrectly
    # look for ``request.processing`` and make the UI stop polling too early.
    processing_file = request_file.with_name(f"{request_file.name}.processing")
    state["pending"] = request_file.exists() or processing_file.exists()
    return state


def request_console_update(action: str, *, revision: str | None = None) -> dict:
    request_file = Path(os.environ.get("RAIJIN_UPDATE_REQUEST_FILE", "/run/update-control/request.json"))
    request_id = uuid.uuid4().hex
    try:
        request_file.parent.mkdir(parents=True, exist_ok=True)
        if request_file.with_name(f"{request_file.name}.processing").exists():
            raise FileExistsError("An update request is already being processed")
        with request_file.open("x", encoding="utf-8") as destination:
            json.dump({"action": action, "revision": revision or "", "request_id": request_id}, destination,
                      sort_keys=True, separators=(",", ":"))
    except FileExistsError as error:
        raise HTTPException(status_code=409, detail="An update request is already being processed") from error
    except OSError as error:
        raise HTTPException(status_code=503, detail="Host update control channel is unavailable") from error
    return {"accepted": True, **console_update_control_state(), "request_id": request_id}


APPLICATION_LOG_COMPONENTS = {"all", "app", "controller", "restore", "discovery", "audit", "transfer", "runtime"}
APPLICATION_LOG_LEVELS = {"all", "debug", "info", "warning", "error", "critical"}


def console_application_log_state(*, include_content: bool = False, bundle: bool = False) -> dict:
    request_file = Path(os.environ.get("RAIJIN_APPLICATION_LOG_REQUEST_FILE", "/run/application-log-control/request.json"))
    result_file = Path(os.environ.get("RAIJIN_APPLICATION_LOG_RESULT_FILE", "/run/application-log-control/result.json"))
    if bundle:
        result_file = result_file.parent / "bundle-result.json"
    log_file = result_file.parent / ("bundle.log" if bundle else "application.log")
    try:
        result = json.loads(result_file.read_text(encoding="utf-8")) if result_file.is_file() else {}
        if not isinstance(result, dict): raise ValueError("Invalid host log result")
    except (OSError, ValueError, json.JSONDecodeError):
        result = {"status": "UNKNOWN", "message": "The host log result is unreadable."}
    processing = request_file.with_name(f"{request_file.name}.processing")
    collected_at = result.get("collected_at")
    if not collected_at and result.get("status") == "SUCCEEDED":
        # Older host collectors did not include collected_at in result.json.
        # The result file's mtime still proves when that exact request finished.
        try:
            collected_at = datetime.fromtimestamp(result_file.stat().st_mtime, timezone.utc).isoformat()
        except OSError:
            pass
    state = {"pending": request_file.exists() or processing.exists(), "status": str(result.get("status") or "IDLE"),
             "message": str(result.get("message") or "No log collection has been requested."),
             "from": result.get("from"), "until": result.get("until"), "component": str(result.get("component") or "all"),
             "level": str(result.get("level") or "all"), "collected_at": collected_at,
             "full_export": bool(result.get("full_export")),
             "truncated": bool(result.get("truncated")),
             "available": log_file.is_file()}
    if include_content and log_file.is_file():
        try:
            with log_file.open("r", encoding="utf-8", errors="replace") as source:
                state["content"] = source.read(4 * 1024 * 1024)
        except OSError: state["content"] = ""
    return state


@app.get("/api/admin/application-logs")
def console_get_application_logs(include_content: bool = Query(default=True),
                                 bundle: bool = Query(default=False)) -> dict:
    return console_application_log_state(include_content=include_content, bundle=bundle)


@app.post("/api/admin/application-logs", status_code=202)
def console_collect_application_logs(payload: ConsoleApplicationLogRequest, request: FastAPIRequest,
                                     session: Session = Depends(get_session)) -> dict:
    start_at, end_at = payload.start_at, payload.end_at
    component = payload.component.strip().lower()
    level = payload.level.strip().lower()
    if component not in APPLICATION_LOG_COMPONENTS:
        raise HTTPException(status_code=422, detail="Unknown log component")
    if level not in APPLICATION_LOG_LEVELS:
        raise HTTPException(status_code=422, detail="Unknown log level")
    if payload.full_export and (component != "all" or level != "all"):
        raise HTTPException(status_code=422, detail="O bundle exige logs de todos os componentes e níveis")
    if start_at.tzinfo is None or end_at.tzinfo is None:
        raise HTTPException(status_code=422, detail="Log interval must include a time zone")
    start_at, end_at = start_at.astimezone(timezone.utc), end_at.astimezone(timezone.utc)
    if start_at >= end_at or end_at > utcnow() + timedelta(minutes=1) or end_at - start_at > timedelta(days=7):
        raise HTTPException(status_code=422, detail="Log interval must be ordered and no longer than seven days")
    request_file = Path(os.environ.get("RAIJIN_APPLICATION_LOG_REQUEST_FILE", "/run/application-log-control/request.json"))
    try:
        request_file.parent.mkdir(parents=True, exist_ok=True)
        with request_file.open("x", encoding="utf-8") as destination:
            json.dump({"from": start_at.isoformat(), "until": end_at.isoformat(), "component": component,
                       "level": level, "full_export": payload.full_export}, destination, separators=(",", ":"))
    except FileExistsError as error:
        raise HTTPException(status_code=409, detail="A log collection is already being processed") from error
    except OSError as error:
        raise HTTPException(status_code=503, detail="Host log collection channel is unavailable") from error
    auth_audit(session, "APPLICATION_LOGS_REQUESTED", actor_user_id=console_principal(request)["id"],
               target=f"{component}/{level}:{start_at.isoformat()}..{end_at.isoformat()}", request=request)
    session.commit()
    return {"accepted": True, **console_application_log_state(bundle=payload.full_export)}


@app.get("/api/admin/application-logs/download")
def console_download_application_logs() -> Response:
    result_file = Path(os.environ.get("RAIJIN_APPLICATION_LOG_RESULT_FILE", "/run/application-log-control/result.json"))
    log_file = result_file.parent / "application.log"
    if not log_file.is_file(): raise HTTPException(status_code=404, detail="No application log export is available")
    try: content = log_file.read_bytes()
    except OSError as error: raise HTTPException(status_code=503, detail="Application log export is unavailable") from error
    state = console_application_log_state()
    component, level = str(state.get("component") or "all"), str(state.get("level") or "all")
    return Response(content=content, media_type="text/plain; charset=utf-8", headers={"Content-Disposition": f"attachment; filename=raijin-{component}-{level}-logs.txt"})


def diagnostic_par_encrypt(value: str) -> str:
    return _diagnostic_par_cipher.encrypt(value.encode("utf-8")).decode("ascii")


def diagnostic_par_decrypt(value: str | None) -> str:
    if not value:
        raise ValueError("No diagnostic PAR is configured")
    try:
        return _diagnostic_par_cipher.decrypt(value.encode("ascii")).decode("utf-8")
    except (InvalidToken, UnicodeDecodeError) as error:
        raise ValueError("The stored diagnostic PAR cannot be read") from error


def normalize_diagnostic_par_url(value: str) -> str:
    """Validate only the public shape of an OCI Object Storage prefix PAR.

    The token stays in the path, so this function must never return it in an
    error, event, or response. A prefix-scoped PAR ends at the object route
    (``/o/``); object names are appended only by the backend.
    """
    value = value.strip()
    parsed = urlparse(value)
    host = (parsed.hostname or "").lower()
    if (parsed.scheme != "https" or not host or "objectstorage" not in host
            or not parsed.path.startswith("/p/") or "/o/" not in parsed.path):
        raise ValueError("Informe uma URL HTTPS de PAR do OCI Object Storage para um prefixo")
    if parsed.query or parsed.fragment or parsed.username or parsed.password:
        raise ValueError("A URL PAR não pode conter query string, fragmento ou credenciais adicionais")
    return value.rstrip("/") + "/"


def normalize_diagnostic_par_prefix(value: str) -> str:
    prefix = value.strip().lstrip("/")
    if not prefix or "\x00" in prefix or prefix.startswith("../") or "/../" in prefix:
        raise ValueError("Informe o prefixo OCI da PAR, sem caminho relativo")
    return prefix.rstrip("/") + "/"


def diagnostic_par_object_url(par_url: str, prefix: str, object_name: str) -> str:
    # quote preserves the controlled pseudo-directory separators while keeping
    # arbitrary input out of URL syntax. Object names are generated locally.
    return par_url + quote(normalize_diagnostic_par_prefix(prefix) + object_name.lstrip("/"), safe="/")


def diagnostic_par_preflight(par_url: str, prefix: str) -> None:
    """Prove the configured PAR can overwrite and read its controlled probe."""
    probe_name = "_raijin-validation/probe.json"
    probe_url = diagnostic_par_object_url(par_url, prefix, probe_name)
    payload = json.dumps({"service": "raijin", "purpose": "diagnostic-par-preflight",
                          "checked_at": utcnow().isoformat()}, separators=(",", ":")).encode("utf-8")
    try:
        put = Request(probe_url, data=payload, method="PUT", headers={
            "Content-Type": "application/json", "Content-Length": str(len(payload)),
            "User-Agent": "raijin-diagnostic-bundle/1",
        })
        with urlopen(put, timeout=20) as response:
            if not 200 <= int(response.getcode() or 0) < 300:
                raise RuntimeError(f"HTTP {response.getcode()}")
        with urlopen(Request(probe_url, method="GET", headers={"User-Agent": "raijin-diagnostic-bundle/1"}), timeout=20) as response:
            if not 200 <= int(response.getcode() or 0) < 300:
                raise RuntimeError(f"HTTP {response.getcode()}")
            if b'"purpose":"diagnostic-par-preflight"' not in response.read(4096):
                raise RuntimeError("probe content was not returned")
    except HTTPError as error:
        raise ValueError(f"A PAR não está válida para leitura e sobrescrita (HTTP {error.code})") from error
    except (URLError, TimeoutError, OSError, RuntimeError) as error:
        raise ValueError("Não foi possível validar leitura e sobrescrita da PAR") from error


def redact_diagnostic_text(value: str) -> str:
    """Remove bearer PAR URLs while retaining actionable failure context."""
    return re.sub(r"https://[^\s\"']*/p/[^\s\"']+", "[OCI PAR REDACTED]", value)


def diagnostic_rows(session: Session, model, fields: tuple[str, ...], limit: int = 1000) -> list[dict]:
    # A diagnostic export must remain available even when a later model change
    # removes a non-essential observability field.  Keep only mapped fields;
    # the bundle is evidence collection, not a reason to turn an operational
    # incident into a 500 response.
    mapped_fields = set(model.__mapper__.attrs.keys())
    fields = tuple(field for field in fields if field in mapped_fields)
    rows = session.scalars(select(model).order_by(model.id.desc()).limit(limit)).all()
    return [
        {field: redact_diagnostic_text(value) if isinstance(value := getattr(row, field), str) else value
         for field in fields}
        for row in rows
    ]


def diagnostic_transfer_failures(session: Session, limit: int = 1000) -> list[dict]:
    """Export durable, sanitized provider evidence for failed copy items."""
    rows = session.execute(
        select(TransferQueueItem, Source, Wave)
        .join(Source, Source.id == TransferQueueItem.source_id)
        .join(Wave, Wave.id == TransferQueueItem.wave_id)
        .where(TransferQueueItem.state == TransferQueueState.FAILED)
        .order_by(TransferQueueItem.id.desc()).limit(limit)
    ).all()
    evidence_rows = []
    for item, source, wave in rows:
        try:
            details = json.loads(item.priority_details_json or "{}")
        except (TypeError, ValueError):
            details = {}
        last_error = details.get("last_transfer_error") if isinstance(details, dict) else None
        evidence_rows.append({
            "queue_item_id": item.id, "source_id": source.id, "source_name": source.name,
            "source_bucket": source.s3_bucket, "wave_id": wave.id, "wave_name": wave.name,
            "state": item.state, "attempts": int(item.attempts or 0),
            "decision_reason": redact_diagnostic_text(item.decision_reason or ""),
            "last_transfer_error": last_error,
        })
    return evidence_rows


def postgres_diagnostic_snapshot(session: Session) -> dict:
    """Return bounded PostgreSQL pressure evidence without exposing SQL text.

    A bundle is often collected after the visible symptom.  Cumulative database
    counters, wait categories, locks and table bloat estimates remain useful
    then, while query text, client addresses and user names would be needless
    operational data exposure.  Each query is isolated in a savepoint so an
    optional PostgreSQL view never turns bundle creation into an incident.
    """
    captured_at = utcnow()
    snapshot: dict = {
        "captured_at": captured_at,
        "dialect": session.bind.dialect.name if session.bind else "unknown",
        "available": False,
        "queries": {},
        "errors": {},
        "redaction": "SQL text, client addresses, usernames and application names are excluded.",
    }
    if snapshot["dialect"] != "postgresql":
        snapshot["reason"] = "PostgreSQL diagnostic views are unavailable for this database dialect."
        return snapshot

    def collect(name: str, statement: str) -> None:
        try:
            with session.begin_nested():
                rows = [dict(row) for row in session.execute(text(statement)).mappings()]
            snapshot["queries"][name] = rows
        except Exception as error:  # optional views/columns vary by PostgreSQL deployment
            snapshot["errors"][name] = type(error).__name__

    collect("database", """
        SELECT pg_database_size(current_database()) AS database_size_bytes,
               numbackends, xact_commit, xact_rollback, blks_read, blks_hit,
               tup_returned, tup_fetched, tup_inserted, tup_updated, tup_deleted,
               temp_files, temp_bytes, deadlocks, conflicts, stats_reset
        FROM pg_stat_database WHERE datname = current_database()
    """)
    collect("sessions_by_state_and_wait", """
        SELECT COALESCE(state, 'unknown') AS state,
               COALESCE(wait_event_type, 'CPU') AS wait_event_type,
               COALESCE(wait_event, '') AS wait_event,
               count(*)::bigint AS sessions
        FROM pg_stat_activity
        WHERE datname = current_database()
        GROUP BY 1, 2, 3 ORDER BY sessions DESC, state, wait_event_type
    """)
    collect("locks", """
        SELECT mode, granted, count(*)::bigint AS locks
        FROM pg_locks WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database())
        GROUP BY mode, granted ORDER BY granted, locks DESC, mode
    """)
    collect("largest_tables", """
        SELECT relname AS table_name, n_live_tup, n_dead_tup,
               seq_scan, idx_scan, n_mod_since_analyze,
               pg_total_relation_size(relid) AS total_size_bytes
        FROM pg_stat_user_tables
        ORDER BY pg_total_relation_size(relid) DESC NULLS LAST, relname
        LIMIT 25
    """)
    collect("settings", """
        SELECT current_setting('server_version') AS server_version,
               current_setting('max_connections') AS max_connections,
               current_setting('shared_buffers') AS shared_buffers,
               current_setting('work_mem') AS work_mem,
               current_setting('effective_cache_size') AS effective_cache_size,
               current_setting('track_io_timing', true) AS track_io_timing
    """)
    # pg_stat_statements is optional.  Query fingerprints quantify expensive
    # work without disclosing user data embedded in application SQL.
    collect("statement_fingerprints", """
        SELECT queryid::text AS query_id, calls, total_exec_time, mean_exec_time,
               max_exec_time, rows
        FROM pg_stat_statements
        WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
        ORDER BY total_exec_time DESC NULLS LAST
        LIMIT 20
    """)
    snapshot["available"] = bool(snapshot["queries"])
    return snapshot


def platform_status_history(limit: int = 120) -> dict:
    """Read the host's bounded resource history when its read-only mount exists."""
    history_file = Path(platform_status_file).with_name("status-history.json")
    try:
        values = json.loads(history_file.read_text(encoding="utf-8"))
        if not isinstance(values, list):
            raise ValueError("history is not a list")
        # Host samples contain only CPU/memory/service state. Keep their shape
        # explicit instead of forwarding accidental future host fields.
        samples = [{
            "generated_at": value.get("generated_at"),
            "available": bool(value.get("available")),
            "resources": value.get("resources") or {},
            "services": value.get("services") or {},
        } for value in values[-limit:] if isinstance(value, dict)]
        return {"available": True, "samples": samples}
    except (OSError, ValueError, json.JSONDecodeError):
        return {"available": False, "samples": []}


def build_diagnostic_bundle(session: Session, *, app_logs: dict, log_path: Path,
                            archive_path: Path) -> tuple[str, dict]:
    """Write a complete-log ZIP without loading the log or archive into memory."""
    generated_at = utcnow()
    settings = runtime_settings(session)
    entries = {
        "runtime.json": {
            "generated_at": generated_at,
            "service_version": RAIJIN_SERVICE_VERSION,
            "build_revision": RAIJIN_BUILD_REVISION,
            "host": {"platform": os.uname().sysname, "release": os.uname().release},
            "settings": settings_dict(settings),
        },
        "host-status.json": platform_status(),
        "host-resource-history.json": platform_status_history(),
        "postgres-diagnostics.json": postgres_diagnostic_snapshot(session),
        "api-latency.json": api_latency_snapshot(),
        # Never make a diagnostic collection aggregate every inventory row.
        # The compact source view carries the persisted discovery-size cache.
        "sources.json": list_sources(session, compact=True),
        "projects.json": diagnostic_rows(session, MigrationProject,
            ("id", "name", "status", "continuous_transfer_drain_requested", "created_at", "updated_at")),
        "waves.json": diagnostic_rows(session, Wave,
            ("id", "source_id", "name", "status", "restore_tier", "restore_days", "created_at", "last_poll_at")),
        "tasks.json": diagnostic_rows(session, Task,
            ("id", "wave_id", "kind", "state", "attempts", "error", "available_at", "lease_expires_at", "created_at")),
        "discovery-jobs.json": diagnostic_rows(session, DiscoveryJob,
            ("id", "source_id", "mode", "state", "attempts", "checkpoint_pages_completed", "checkpoint_objects_observed", "checkpoint_bytes_observed", "checkpoint_prefix", "error", "created_at", "completed_at")),
        "transfer-queue.json": diagnostic_rows(session, TransferQueueItem,
            ("id", "project_id", "source_id", "wave_id", "object_id", "size_bytes", "state", "attempts", "priority_score", "priority_band", "retry_at", "lease_expires_at", "decision_reason", "priority_details_json", "created_at", "updated_at")),
        "transfer-failures.json": diagnostic_transfer_failures(session),
        "events.json": diagnostic_rows(session, Event,
            ("id", "source_id", "wave_id", "migration_project_id", "kind", "message", "created_at")),
        "application-log-collection.json": {key: app_logs.get(key) for key in ("status", "from", "until", "component", "level", "collected_at", "truncated", "full_export")},
    }
    manifest = {
        "format": "raijin-diagnostic-bundle/v1",
        "generated_at": generated_at,
        "contains": sorted([*entries, "application-log.txt"]),
        "limits": {"operational_rows_per_dataset": 1000},
        "application_log_bytes": log_path.stat().st_size,
        "secrets_included": False,
        "par_included": False,
    }
    with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED,
                         allowZip64=True) as bundle:
        for name, content in entries.items():
            if name.endswith(".json"):
                content = json.dumps(jsonable_encoder(content), sort_keys=True, indent=2, ensure_ascii=False)
            bundle.writestr(name, content)
        bundle.write(log_path, arcname="application-log.txt")
        bundle.writestr("manifest.json", json.dumps(jsonable_encoder(manifest), sort_keys=True, indent=2, ensure_ascii=False))
    checksum = hashlib.sha256()
    with archive_path.open("rb") as archive:
        for block in iter(lambda: archive.read(1024 * 1024), b""):
            checksum.update(block)
    digest = checksum.hexdigest()
    filename = f"bundles/raijin-diagnostic-{generated_at.strftime('%Y%m%dT%H%M%SZ')}-{digest[:12]}.zip"
    return filename, {"sha256": digest, "size_bytes": archive_path.stat().st_size,
                      "generated_at": generated_at, "application_log_bytes": log_path.stat().st_size}


@app.get("/api/admin/diagnostic-bundle")
def diagnostic_bundle_status(session: Session = Depends(get_session)) -> dict:
    settings = runtime_settings(session)
    return {"configured": bool(settings.diagnostic_par_encrypted and settings.diagnostic_par_prefix)}


@app.put("/api/admin/diagnostic-bundle/par")
def configure_diagnostic_bundle_par(payload: DiagnosticParUpdate, request: FastAPIRequest,
                                    session: Session = Depends(get_session)) -> dict:
    try:
        par_url = normalize_diagnostic_par_url(payload.par_url)
        prefix = normalize_diagnostic_par_prefix(payload.prefix)
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    settings = runtime_settings(session)
    settings.diagnostic_par_encrypted = diagnostic_par_encrypt(par_url)
    settings.diagnostic_par_prefix = prefix
    auth_audit(session, "DIAGNOSTIC_PAR_CONFIGURED", actor_user_id=console_principal(request)["id"],
               target="configured", request=request)
    session.commit()
    return {"configured": True}


@app.post("/api/admin/diagnostic-bundle")
def upload_diagnostic_bundle(payload: DiagnosticBundleRequest, request: FastAPIRequest,
                             session: Session = Depends(get_session)) -> dict:
    start_at, end_at = payload.start_at, payload.end_at
    now = utcnow()
    if (start_at.tzinfo is None or end_at.tzinfo is None or
            end_at <= start_at or end_at - start_at < timedelta(minutes=59) or
            end_at - start_at > timedelta(days=7) or
            end_at > now + timedelta(minutes=1)):
        raise HTTPException(status_code=422, detail="Selecione uma coleta recente de logs entre 1 hora e 7 dias")
    app_logs = console_application_log_state(bundle=True)
    try:
        collected_from = datetime.fromisoformat(str(app_logs.get("from")).replace("Z", "+00:00"))
        collected_until = datetime.fromisoformat(str(app_logs.get("until")).replace("Z", "+00:00"))
        collected_at = datetime.fromisoformat(str(app_logs.get("collected_at")).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=409, detail="Colete novamente os logs antes de enviar o bundle") from None
    if (app_logs.get("pending") or app_logs.get("status") != "SUCCEEDED" or
            app_logs.get("component") != "all" or app_logs.get("level") != "all" or
            not app_logs.get("full_export") or app_logs.get("truncated") or
            not app_logs.get("available") or
            collected_from != start_at or collected_until != end_at or
            collected_at < end_at or collected_at > now + timedelta(minutes=1) or
            now - collected_at > timedelta(minutes=15)):
        raise HTTPException(status_code=409, detail="A coleta completa de logs não terminou ou não corresponde ao período solicitado")
    settings = runtime_settings(session)
    if not settings.diagnostic_par_encrypted:
        raise HTTPException(status_code=428, detail="Configure uma PAR OCI com leitura e escrita antes de gerar o bundle")
    try:
        par_url = normalize_diagnostic_par_url(diagnostic_par_decrypt(settings.diagnostic_par_encrypted))
        prefix = normalize_diagnostic_par_prefix(settings.diagnostic_par_prefix or "")
        diagnostic_par_preflight(par_url, prefix)
    except ValueError as error:
        auth_audit(session, "DIAGNOSTIC_BUNDLE_PAR_INVALID", actor_user_id=console_principal(request)["id"],
                   target="validation_failed", result="FAILED", request=request)
        session.commit()
        raise HTTPException(status_code=422, detail=str(error)) from error
    result_file = Path(os.environ.get("RAIJIN_APPLICATION_LOG_RESULT_FILE", "/run/application-log-control/result.json"))
    log_file = result_file.parent / "bundle.log"
    snapshot_inode = None
    upload_succeeded = False
    try:
        with tempfile.TemporaryDirectory(prefix="raijin-bundle-", dir=log_file.parent) as temporary:
            snapshot = Path(temporary) / "application-log.txt"
            archive_path = Path(temporary) / "bundle.zip"
            try:
                os.link(log_file, snapshot)
                snapshot_inode = snapshot.stat().st_ino
                filename, metadata = build_diagnostic_bundle(
                    session, app_logs=app_logs, log_path=snapshot, archive_path=archive_path)
            except OSError as error:
                raise HTTPException(status_code=507, detail=(
                    "Não foi possível montar o bundle completo. Verifique o espaço livre da VM."
                )) from error
            try:
                target = diagnostic_par_object_url(par_url, prefix, filename)
                with archive_path.open("rb") as archive:
                    upload = Request(target, data=archive, method="PUT", headers={
                        "Content-Type": "application/zip", "Content-Length": str(metadata["size_bytes"]),
                        "User-Agent": "raijin-diagnostic-bundle/1",
                    })
                    with urlopen(upload, timeout=90) as response:
                        if not 200 <= int(response.getcode() or 0) < 300:
                            raise RuntimeError(f"HTTP {response.getcode()}")
                    upload_succeeded = True
            except HTTPError as error:
                auth_audit(session, "DIAGNOSTIC_BUNDLE_UPLOAD_FAILED", actor_user_id=console_principal(request)["id"],
                           target="upload_failed", result="FAILED", request=request, detail={"http_status": error.code})
                session.commit()
                raise HTTPException(status_code=502, detail=f"Upload do bundle recusado pela PAR (HTTP {error.code})") from error
            except (URLError, TimeoutError, OSError, RuntimeError) as error:
                auth_audit(session, "DIAGNOSTIC_BUNDLE_UPLOAD_FAILED", actor_user_id=console_principal(request)["id"],
                           target="upload_failed", result="FAILED", request=request)
                session.commit()
                raise HTTPException(status_code=502, detail="Não foi possível enviar o bundle de diagnóstico") from error
    except OSError as error:
        raise HTTPException(status_code=507, detail=(
            "Não foi possível criar os arquivos temporários do bundle. Verifique o espaço livre da VM."
        )) from error
    finally:
        # Delete the collected log only after OCI confirms the upload. Never delete a newer run.
        try:
            if upload_succeeded and snapshot_inode is not None and log_file.stat().st_ino == snapshot_inode:
                log_file.unlink()
        except OSError:
            pass
    auth_audit(session, "DIAGNOSTIC_BUNDLE_UPLOADED", actor_user_id=console_principal(request)["id"],
               target=filename, request=request, detail={"sha256": metadata["sha256"], "size_bytes": metadata["size_bytes"]})
    session.commit()
    return {"uploaded": True, "object_name": filename, **metadata}


@app.get("/api/admin/web-bind/addresses")
def console_get_web_bind_addresses() -> dict:
    address_file = Path(os.environ.get("RAIJIN_WEB_BIND_REQUEST_FILE", "/run/web-bind-control/request.json")).parent / "interfaces.json"
    fallback = [
        {"value": "127.0.0.1", "label": "127.0.0.1 — Loopback only"},
        {"value": "0.0.0.0", "label": "0.0.0.0 — All IPv4 interfaces"},
    ]
    try:
        addresses = json.loads(address_file.read_text(encoding="utf-8"))
        if not isinstance(addresses, list) or not all(isinstance(item, dict) for item in addresses):
            raise ValueError("Invalid host address inventory")
    except (OSError, ValueError, json.JSONDecodeError):
        addresses = fallback
    return {"addresses": addresses}


@app.get("/api/admin/updates")
def console_get_update_state() -> dict:
    return console_update_control_state()


@app.get("/api/admin/updates/stream")
async def console_stream_update_state(request: FastAPIRequest) -> StreamingResponse:
    """Send host-persisted update transitions without a browser polling loop.

    The host writes result.json atomically; the API only observes it. Each
    connection starts with the current snapshot so reconnects cannot miss a
    transition. No credentials or raw host files enter the stream.
    """
    console_principal(request)

    async def stream() -> Generator[str, None, None]:
        previous = None
        elapsed = 0
        while not await request.is_disconnected():
            state = console_update_control_state()
            marker = json.dumps(state, separators=(",", ":"), sort_keys=True)
            if marker != previous:
                yield sse_frame("update", state)
                previous = marker
                elapsed = 0
            elif elapsed >= CONSOLE_SSE_HEARTBEAT_SECONDS:
                yield ": keepalive\n\n"
                elapsed = 0
            await asyncio.sleep(1)
            elapsed += 1

    return StreamingResponse(stream(), media_type="text/event-stream", headers={
        "Cache-Control": "no-cache, no-transform",
        "Connection": "keep-alive",
        "X-Accel-Buffering": "no",
    })


@app.post("/api/admin/updates/check", status_code=202)
def console_check_updates(request: FastAPIRequest, session: Session = Depends(get_session)) -> dict:
    response = request_console_update("check")
    auth_audit(session, "UPDATE_CHECK_REQUESTED", actor_user_id=console_principal(request)["id"],
               target="configured-source-channel", request=request)
    session.commit()
    return response


@app.post("/api/admin/updates/apply", status_code=202)
def console_apply_update(payload: ConsoleUpdateApply, request: FastAPIRequest,
                         session: Session = Depends(get_session)) -> dict:
    state = console_update_control_state()
    if state.get("pending"):
        raise HTTPException(status_code=409, detail="An update request is already being processed")
    if state.get("state") != "AVAILABLE" or payload.revision != state.get("available_revision"):
        raise HTTPException(status_code=409, detail="Check for updates and select the currently available revision")
    response = request_console_update("apply", revision=payload.revision)
    auth_audit(session, "UPDATE_REQUESTED", actor_user_id=console_principal(request)["id"],
               target=payload.revision, request=request)
    session.commit()
    return response


@app.get("/api/admin/web-bind")
def console_get_web_bind(session: Session = Depends(get_session)) -> dict:
    return console_web_bind_state(session)


@app.put("/api/admin/web-bind", status_code=202)
def console_update_web_bind(payload: ConsoleWebBindUpdate, request: FastAPIRequest,
                            session: Session = Depends(get_session)) -> dict:
    if web_auth_settings.bootstrap_required:
        raise HTTPException(status_code=409, detail="Console endpoint is locked until bootstrap is completed")
    if not payload.confirm_network_recreation:
        raise HTTPException(status_code=409, detail="Confirm network recreation before changing the console endpoint")
    impact = console_web_bind_impact(session)
    if impact["total"] and payload.confirmation_phrase != WEB_BIND_ACTIVE_WORK_CONFIRMATION:
        raise HTTPException(status_code=409, detail="Active work requires the network recreation confirmation phrase")
    try:
        import ipaddress
        host = str(ipaddress.ip_address(payload.host.strip()))
        upstreams = []
        for value in payload.trusted_upstream_ips:
            network = ipaddress.ip_network(value.strip(), strict=True)
            if network.version != 4 or network.prefixlen != 32:
                raise ValueError("Trusted upstream addresses must be IPv4 /32")
            upstreams.append(str(network))
        if payload.transport == "http" and not ipaddress.ip_address(host).is_loopback and not upstreams:
            raise ValueError("Non-loopback HTTP requires at least one trusted TLS terminator IPv4 /32")
        if payload.transport == "https" and upstreams:
            raise ValueError("Trusted upstream addresses apply only to HTTP behind a TLS terminator")
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    request_file = Path(os.environ.get("RAIJIN_WEB_BIND_REQUEST_FILE", "/run/web-bind-control/request.json"))
    try:
        request_file.parent.mkdir(parents=True, exist_ok=True)
        temporary = request_file.with_suffix(".tmp")
        temporary.write_text(json.dumps({"host": host, "port": payload.port, "transport": payload.transport,
                                         "trusted_upstream_ips": upstreams,
                                         "confirm_network_recreation": True}), encoding="utf-8")
        temporary.replace(request_file)
    except OSError as error:
        raise HTTPException(status_code=503, detail="Host console endpoint control channel is unavailable") from error
    auth_audit(session, "WEB_BIND_CHANGE_REQUESTED", actor_user_id=console_principal(request)["id"],
               target=f"{payload.transport}:{host}:{payload.port}", request=request,
               detail={"trusted_upstream_ips": upstreams, "impact": impact,
                       "network_recreation_confirmed": True})
    session.commit()
    return {"accepted": True, **console_web_bind_state(session)}


@app.post("/api/admin/users", status_code=201)
def console_create_user(payload: ConsoleUserCreate, request: FastAPIRequest,
                        session: Session = Depends(get_session)) -> dict:
    try:
        username = normalize_username(payload.username)
        first_name, last_name = payload.first_name.strip(), payload.last_name.strip()
        if not first_name or not last_name:
            raise ValueError("First and last name are required")
        display_name, email = normalize_console_profile(
            f"{first_name} {last_name}",
            username if "@" in username else None,
        )
        generated_password = payload.password is None
        password = validate_password(payload.password or secrets.token_urlsafe(24))
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    if session.scalar(select(ConsoleUser.id).where(ConsoleUser.username == username)):
        raise HTTPException(status_code=409, detail="Username already exists")
    user = ConsoleUser(username=username, password_hash=PasswordHasher().hash(password), role=payload.role,
                       display_name=display_name, email=email,
                       must_change_password=payload.must_change_password)
    session.add(user); session.flush()
    auth_audit(session, "USER_CREATED", actor_user_id=console_principal(request)["id"], target=username,
               request=request, detail={"role": payload.role.value})
    session.commit()
    response = console_user_view(user)
    if generated_password:
        # This credential is returned exactly once to the authenticated
        # administrator and is never stored in an audit record or browser cache.
        response["temporary_password"] = password
    return response


@app.patch("/api/admin/users/{user_id}")
def console_update_user(user_id: int, payload: ConsoleUserUpdate, request: FastAPIRequest,
                        session: Session = Depends(get_session)) -> dict:
    user = session.get(ConsoleUser, user_id)
    if not user:
        raise HTTPException(status_code=404, detail="Console user not found")
    actor = console_principal(request)
    if user.id == actor["id"] and payload.enabled is False:
        raise HTTPException(status_code=422, detail="An administrator cannot disable their current account")
    resulting_role = payload.role if payload.role is not None else user.role
    resulting_enabled = payload.enabled if payload.enabled is not None else user.enabled
    if user.role == ConsoleRole.ADMIN and user.enabled and \
            (resulting_role != ConsoleRole.ADMIN or not resulting_enabled):
        other_admins = session.scalar(select(func.count(ConsoleUser.id)).where(
            ConsoleUser.id != user.id, ConsoleUser.role == ConsoleRole.ADMIN,
            ConsoleUser.enabled.is_(True),
        )) or 0
        if other_admins == 0:
            raise HTTPException(status_code=422, detail="At least one enabled administrator must remain")
    changed: list[str] = []
    if payload.role is not None:
        user.role = payload.role; changed.append("role")
    if payload.enabled is not None:
        user.enabled = payload.enabled; changed.append("enabled")
    if payload.must_change_password is not None:
        user.must_change_password = payload.must_change_password; changed.append("must_change_password")
    if payload.first_name is not None or payload.last_name is not None:
        if payload.first_name is None or payload.last_name is None:
            raise HTTPException(status_code=422, detail="First and last name must be provided together")
        try:
            display_name, _ = normalize_console_profile(
                f"{payload.first_name.strip()} {payload.last_name.strip()}", None)
        except ValueError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
        user.display_name = display_name
        changed.append("display_name")
    if payload.password is not None:
        settings = session.get(ConsoleAuthSettings, 1)
        history_count = int(settings.password_history_count if settings else 3)
        try:
            replace_console_password(session, user, payload.password, history_count=history_count)
        except ValueError as error:
            auth_audit(session, "PASSWORD_REUSE_REJECTED", actor_user_id=actor["id"],
                       target=user.username, result="DENIED", request=request,
                       detail={"history_count": history_count, "via": "admin_reset"})
            session.commit()
            raise HTTPException(status_code=422, detail=str(error)) from error
        user.must_change_password = True
        changed.append("password")
    if changed:
        if any(field in changed for field in ("role", "enabled", "password", "must_change_password")):
            session.execute(update(ConsoleSession).where(ConsoleSession.user_id == user.id,
                ConsoleSession.revoked_at.is_(None)).values(revoked_at=utcnow(), revoke_reason="admin_update"))
        auth_audit(session, "USER_UPDATED", actor_user_id=actor["id"], target=user.username,
                   request=request, detail={"changed": sorted(changed)})
    session.commit()
    return console_user_view(user)


@app.delete("/api/admin/users/{user_id}")
def console_delete_user(user_id: int, request: FastAPIRequest,
                        session: Session = Depends(get_session)) -> Response:
    """Permanently remove a local identity without losing auth evidence."""
    user = session.get(ConsoleUser, user_id)
    if not user:
        raise HTTPException(status_code=404, detail="Console user not found")
    actor = console_principal(request)
    if user.id == actor["id"]:
        raise HTTPException(status_code=422, detail="An administrator cannot delete their own account")
    if user.role == ConsoleRole.ADMIN:
        other_admins = session.scalar(select(func.count(ConsoleUser.id)).where(
            ConsoleUser.id != user.id, ConsoleUser.role == ConsoleRole.ADMIN,
            ConsoleUser.enabled.is_(True),
        )) or 0
        if other_admins == 0:
            raise HTTPException(status_code=422, detail="At least one enabled administrator must remain")

    username = user.username
    # The foreign key is deliberately detached rather than cascading audit
    # evidence away. ``actor_username`` makes its historical attribution
    # survive the identity deletion.
    session.execute(update(ConsoleAuthAuditEvent).where(
        ConsoleAuthAuditEvent.actor_user_id == user.id,
    ).values(actor_user_id=None, actor_username=username))
    session.execute(delete(ConsoleSession).where(ConsoleSession.user_id == user.id))
    session.execute(delete(ConsoleMfaChallenge).where(ConsoleMfaChallenge.user_id == user.id))
    session.execute(delete(ConsoleMfaRecoveryCode).where(ConsoleMfaRecoveryCode.user_id == user.id))
    session.execute(delete(ConsoleMfaAuthenticator).where(ConsoleMfaAuthenticator.user_id == user.id))
    session.execute(delete(ConsolePasswordHistory).where(ConsolePasswordHistory.user_id == user.id))
    session.delete(user)
    auth_audit(session, "USER_DELETED", actor_user_id=actor["id"], target=username,
               request=request, detail={"deleted_user_id": user_id})
    session.commit()
    return Response(status_code=204)


@app.post("/api/admin/users/{user_id}/mfa/reset")
def console_reset_user_mfa(user_id: int, request: FastAPIRequest,
                           session: Session = Depends(get_session)) -> dict:
    user = session.get(ConsoleUser, user_id)
    if not user:
        raise HTTPException(status_code=404, detail="Console user not found")
    actor = console_principal(request)
    if user.id == actor["id"]:
        raise HTTPException(status_code=422, detail="Use a new enrollment from your profile to change your own MFA")
    user.mfa_secret_encrypted = None
    user.mfa_pending_secret_encrypted = None
    user.mfa_pending_label = None
    user.mfa_enabled = False
    session.execute(delete(ConsoleMfaAuthenticator).where(ConsoleMfaAuthenticator.user_id == user.id))
    session.execute(delete(ConsoleMfaRecoveryCode).where(ConsoleMfaRecoveryCode.user_id == user.id))
    session.execute(update(ConsoleSession).where(ConsoleSession.user_id == user.id,
        ConsoleSession.revoked_at.is_(None)).values(revoked_at=utcnow(), revoke_reason="mfa_reset"))
    auth_audit(session, "MFA_RESET", actor_user_id=actor["id"], target=user.username, request=request)
    session.commit()
    return console_user_view(user)


@app.get("/api/admin/sessions")
def console_list_sessions(request: FastAPIRequest,
                          session: Session = Depends(get_session),
                          active_only: bool = Query(default=False)) -> list[dict]:
    current_user_id = console_principal(request)["id"]
    current_session_id = request.state.console_session_id
    statement = select(ConsoleSession, ConsoleUser.username).join(ConsoleUser)
    if active_only:
        now = utcnow()
        statement = statement.where(ConsoleSession.revoked_at.is_(None),
                                    ConsoleSession.idle_expires_at > now,
                                    ConsoleSession.expires_at > now)
    rows = session.execute(statement.order_by(ConsoleSession.issued_at.desc())).all()
    return [{"id": item.id, "user_id": item.user_id, "is_current_user": item.user_id == current_user_id,
             "is_current": item.id == current_session_id,
             "username": username, "issued_at": item.issued_at,
             "last_seen_at": item.last_seen_at, "expires_at": item.expires_at,
             "revoked_at": item.revoked_at, "revoke_reason": item.revoke_reason}
            for item, username in rows]


@app.get("/api/admin/sessions/history")
def console_session_history(request: FastAPIRequest,
                            page: int = Query(default=1, ge=1, le=10),
                            page_size: int = Query(default=5, ge=1, le=5),
                            session: Session = Depends(get_session)) -> dict:
    console_principal(request)
    now = utcnow()
    historical = or_(ConsoleSession.revoked_at.is_not(None),
                     ConsoleSession.idle_expires_at <= now,
                     ConsoleSession.expires_at <= now)
    total = session.scalar(select(func.count(ConsoleSession.id)).where(historical)) or 0
    total_pages = min(10, max(1, math.ceil(total / page_size)))
    page = min(page, total_pages)
    rows = session.execute(select(ConsoleSession, ConsoleUser.username).join(ConsoleUser).where(
        historical).order_by(ConsoleSession.issued_at.desc()).offset((page - 1) * page_size).limit(page_size)).all()
    return {"items": [{"id": item.id, "username": username, "issued_at": item.issued_at,
                       "last_seen_at": item.last_seen_at, "expires_at": item.expires_at,
                       "revoked_at": item.revoked_at, "revoke_reason": item.revoke_reason}
                      for item, username in rows],
            "page": page, "page_size": page_size, "total": total,
            "total_pages": total_pages, "truncated": total > page_size * 10}


@app.post("/api/admin/sessions/{session_id}/revoke")
def console_revoke_session(session_id: int, request: FastAPIRequest,
                           session: Session = Depends(get_session)) -> dict:
    target = session.get(ConsoleSession, session_id)
    if not target:
        raise HTTPException(status_code=404, detail="Console session not found")
    if target.id == request.state.console_session_id:
        raise HTTPException(status_code=422, detail="An administrator cannot revoke their current session")
    if target.revoked_at is None:
        target.revoked_at, target.revoke_reason = utcnow(), "admin_revoked"
        auth_audit(session, "SESSION_REVOKED", actor_user_id=console_principal(request)["id"],
                   target=str(session_id), request=request)
        session.commit()
    return {"id": target.id, "revoked_at": target.revoked_at}


@app.get("/api/admin/auth-audit")
def console_auth_audit(limit: int = Query(default=100, ge=1, le=500),
                       actor: str | None = Query(default=None, max_length=320),
                       event_type: str | None = Query(default=None, max_length=64),
                       result: str | None = Query(default=None, max_length=32),
                       session: Session = Depends(get_session)) -> list[dict]:
    actor_name = func.coalesce(ConsoleUser.username, ConsoleAuthAuditEvent.actor_username)
    statement = select(ConsoleAuthAuditEvent, actor_name).outerjoin(
        ConsoleUser, ConsoleAuthAuditEvent.actor_user_id == ConsoleUser.id)
    if actor:
        try:
            statement = statement.where(actor_name == normalize_username(actor))
        except ValueError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
    if event_type:
        statement = statement.where(ConsoleAuthAuditEvent.event_type == event_type.strip().upper())
    if result:
        statement = statement.where(ConsoleAuthAuditEvent.result == result.strip().upper())
    rows = session.execute(statement.order_by(ConsoleAuthAuditEvent.created_at.desc()).limit(limit)).all()
    return [{"id": event.id, "actor": username, "event_type": event.event_type,
             "target": event.target, "result": event.result, "created_at": event.created_at,
             "detail": json.loads(event.detail_json)} for event, username in rows]


@app.get("/api/admin/auth-security-summary")
def console_auth_security_summary_view(session: Session = Depends(get_session)) -> dict:
    """Expose only aggregate authentication hardening signals to ADMIN users."""
    return console_auth_security_summary(session)


@app.get("/api/admin/active-sessions")
def console_active_sessions(request: FastAPIRequest,
                            session: Session = Depends(get_session)) -> list[dict]:
    """List current authenticated console sessions for ADMIN observability only."""
    now = utcnow()
    current_user_id = console_principal(request)["id"]
    rows = session.execute(select(ConsoleSession, ConsoleUser).join(
        ConsoleUser, ConsoleSession.user_id == ConsoleUser.id
    ).where(
        ConsoleSession.revoked_at.is_(None),
        ConsoleSession.idle_expires_at > now,
        ConsoleSession.expires_at > now,
    ).order_by(ConsoleSession.last_seen_at.desc(), ConsoleSession.id.desc())).all()
    return [{
        "id": browser_session.id,
        "user_id": user.id,
        "is_current": browser_session.id == request.state.console_session_id,
        "is_current_user": user.id == current_user_id,
        "username": user.username,
        "role": user.role,
        "last_seen_at": browser_session.last_seen_at,
        "expires_at": min(browser_session.idle_expires_at, browser_session.expires_at),
    } for browser_session, user in rows]


@app.get("/", response_class=HTMLResponse)
def dashboard() -> HTMLResponse:
    with open("app/static/index.html", encoding="utf-8") as page:
        content = (page.read()
                   .replace("{{RAIJIN_VERSION}}", RAIJIN_SERVICE_VERSION)
                   .replace("{{RAIJIN_BUILD_REVISION}}", RAIJIN_BUILD_REVISION)
                   # This asset is injected after the static page is read.
                   # Give it the deployed revision so a browser cannot retain
                   # an older auth/profile UI after a rolling update.
                   .replace("</body>", f'<script src="/static/console-auth-ui.js?v={RAIJIN_BUILD_REVISION}"></script></body>'))
    # The console carries its CSS and JavaScript inline.  A cached document
    # would otherwise mix an old UI with fresh API data after a rollout.
    return HTMLResponse(content=content, headers={"Cache-Control": "no-store"})


@app.get("/api/platform/status")
def platform_status() -> dict:
    """Read host service state from an unprivileged, read-only status file."""
    try:
        with open(platform_status_file, encoding="utf-8") as status_file:
            status = json.load(status_file)
        generated_at_raw = status.get("generated_at")
        try:
            generated_at = datetime.fromisoformat(
                str(generated_at_raw).replace("Z", "+00:00")
            )
            age_seconds = max(0, int((utcnow() - utc_timestamp(generated_at)).total_seconds()))
        except (TypeError, ValueError):
            age_seconds = PLATFORM_STATUS_MAX_AGE_SECONDS + 1
        if age_seconds > PLATFORM_STATUS_MAX_AGE_SECONDS:
            return {
                "generated_at": generated_at_raw,
                "available": False,
                "stale": True,
                "age_seconds": age_seconds,
                "message": (
                    "Host status is stale; the collector has not produced a fresh "
                    f"snapshot within {PLATFORM_STATUS_MAX_AGE_SECONDS} seconds"
                ),
                "resources": {},
                "services": {},
                "last_postgres_backup": None,
            }
        services = status.get("services") or {}
        common_service_names = (
            "postgres_container",
            "app_container",
            "raikou_shin_worker",
            "raikou_sei_worker",
            "raikou_ko_worker",
            "raikou_kai_worker",
            "transfer_worker",
            "postgres_backup_timer",
            "platform_status_timer",
        )
        status["services"] = {
            name: services[name] for name in common_service_names if name in services
        }

        backups = status.get("last_postgres_backups") or {}
        selected_backup = backups.get("REAL")
        if selected_backup is None and (legacy_backup := status.get("last_postgres_backup")):
            selected_backup = legacy_backup
        status["stale"] = False
        status["age_seconds"] = age_seconds
        status["last_postgres_backup"] = selected_backup
        status.pop("last_postgres_backups", None)
        return status
    except (FileNotFoundError, json.JSONDecodeError, OSError) as error:
        return {
            "generated_at": None,
            "available": False,
            "stale": False,
            "message": f"Host status unavailable: {error}",
            "resources": {},
            "services": {},
            "last_postgres_backup": None,
        }


@app.get("/api/observability")
def observability(session: Session = Depends(get_session)) -> dict:
    """Local, non-sensitive operational signals for operators and monitors."""
    now = utcnow()
    stale_cutoff = now - timedelta(minutes=10)
    active_task = select(func.count(Task.id)).join(Wave, Task.wave_id == Wave.id).join(Source, Wave.source_id == Source.id).where(Source.archived_at.is_(None))
    # A recovered attempt remains immutable evidence, but is no longer an
    # actionable failure once a newer task exists for the same wave. Keep this
    # definition aligned with /api/operations and the operator banner.
    latest_task = aliased(Task)
    latest_task_id = (
        select(func.max(latest_task.id))
        .where(latest_task.wave_id == Wave.id)
        .correlate(Wave)
        .scalar_subquery()
    )
    failed_tasks = session.scalar(active_task.where(
        Task.state == TaskState.FAILED,
        Task.id == latest_task_id,
        Wave.status != "COMPLETED",
    )) or 0
    # POLL_RESTORE deliberately reuses one durable task for every availability
    # check. Its attempt counter is a polling-cycle counter, not a retry caused
    # by failure, and must not raise a transient-failure indicator.
    retrying_tasks = session.scalar(active_task.where(
        Task.state == TaskState.READY,
        Task.attempts > 1,
        Task.kind != "POLL_RESTORE",
        Task.error.is_not(None),
        Task.error != "",
    )) or 0
    stale_leases = session.scalar(active_task.where(Task.state == TaskState.RUNNING, Task.lease_expires_at < now)) or 0
    recent_failure_events = list(session.scalars(select(Event).where(
        Event.kind.like("%FAILED%"), Event.created_at >= now - timedelta(hours=24)
    )))
    # Historical failures remain evidence, but the indicator represents work
    # that needs action now. A later non-failed task for the same wave is a
    # durable recovery signal.
    recent_failures = 0
    for failure in recent_failure_events:
        latest = session.scalar(select(Task).where(Task.wave_id == failure.wave_id).order_by(Task.id.desc()).limit(1)) if failure.wave_id else None
        recovered = bool(latest and latest.state != TaskState.FAILED and latest.created_at > failure.created_at)
        recent_failures += 0 if recovered else 1
    active_object = select(func.count(ObjectRecord.id)).join(Source, ObjectRecord.source_id == Source.id).where(Source.archived_at.is_(None))
    active_multipart = session.scalar(active_object.where(ObjectRecord.multipart_upload_id.is_not(None))) or 0
    stalled_transfers = session.scalar(active_object.where(
        ObjectRecord.state == ObjectState.TRANSFERRING,
        ObjectRecord.transfer_progress_at.is_not(None), ObjectRecord.transfer_progress_at < stale_cutoff,
    )) or 0
    missed_deadline_predicates = (
        Source.archived_at.is_(None),
        Wave.status == "RESTORE_SCHEDULED",
        Wave.restore_submission_deadline_at.is_not(None),
        Wave.restore_submission_deadline_at < now,
        ~Wave.id.in_(select(Task.wave_id).where(
            Task.kind == "SUBMIT_BATCH_RESTORE",
            Task.state.in_([TaskState.READY, TaskState.RUNNING]),
        )),
    )
    missed_restore_deadline_count = int(session.scalar(
        select(func.count(Wave.id)).join(Source, Wave.source_id == Source.id).where(
            *missed_deadline_predicates
        )
    ) or 0)
    missed_restore_deadlines = list(session.execute(
        select(Wave, Source.name).join(Source, Wave.source_id == Source.id).where(
            *missed_deadline_predicates
        ).order_by(Wave.restore_submission_deadline_at, Wave.id).limit(20)
    ))
    def restore_deadline_delay(deadline: datetime) -> int:
        return max(0, int((now - utc_timestamp(deadline)).total_seconds()))
    lane_forecast = global_continuous_lane_forecast(session, now=now)
    expiry_risks = []
    for forecast in lane_forecast["waves"]:
        expiry = forecast["expires_at"]
        if expiry is None:
            continue
        # Keep one hour for a retry/verification handoff.  Unlike the former
        # source-local estimate, this is the global queue makespan on the
        # physical lane shared by every project and source.
        if expiry <= forecast["projected_complete_at"] + timedelta(hours=1):
            expiry_risks.append({
                **{key: forecast[key] for key in (
                    "wave_id", "wave_name", "source_name", "expires_at",
                    "predicted_remaining_seconds", "projected_complete_at",
                )},
                "severity": "EXPIRED" if expiry <= now else "AT_RISK",
            })
    volume = shutil.disk_usage("/")
    return {
        "generated_at": now, "tasks": {"failed": int(failed_tasks), "retrying": int(retrying_tasks), "stale_leases": int(stale_leases)},
        "transfers": {"active_multipart_checkpoints": int(active_multipart), "stalled": int(stalled_transfers)},
        "events": {
            "failures_last_24h": int(recent_failures),
            "retry_categories_last_24h": {
                category: int(session.scalar(select(func.count(Event.id)).where(
                    Event.kind == "TASK_RETRY_QUEUED",
                    Event.created_at >= now - timedelta(hours=24),
                    Event.message.startswith(f"{category}:"),
                )) or 0)
                for category in (
                    "RESTORE_AVAILABILITY", "TRANSFER_TRANSIENT",
                    "CONTROL_PLANE_TRANSIENT", "UNCLASSIFIED_TRANSIENT",
                )
            },
        },
        "planning": {
            "global_lane_forecast": {
                "rate_mbps": round(float(lane_forecast["rate_mbps"]), 2),
                "basis": lane_forecast["basis"],
                "total_remaining_bytes": lane_forecast["total_remaining_bytes"],
            },
            "restore_submission_deadline_missed": missed_restore_deadline_count,
            "waves": [{
                "wave_id": wave.id,
                "wave_name": wave.name,
                "source_name": source_name,
                "deadline_at": wave.restore_submission_deadline_at,
                "delay_seconds": restore_deadline_delay(wave.restore_submission_deadline_at),
            } for wave, source_name in missed_restore_deadlines[:20]],
        },
        "restore_expiry": {"at_risk": len(expiry_risks), "waves": expiry_risks[:20]},
        "disk": {"free_bytes": volume.free, "used_percent": round(volume.used * 100 / volume.total, 2)},
    }


@app.get("/api/observability/details/{indicator}")
def observability_details(indicator: str, limit: int = 100,
                          session: Session = Depends(get_session)) -> dict:
    """Load evidence for one dashboard indicator only when the operator asks for it."""
    now = utcnow()
    stale_cutoff = now - timedelta(minutes=10)
    allowed = {
        "failed_tasks", "retrying_tasks", "restore_expiry", "multipart_checkpoints",
        "stalled_transfers", "failures_24h", "restore_deadlines", "disk_space",
    }
    if indicator not in allowed:
        raise HTTPException(status_code=404, detail="Unknown observability indicator")

    limit = max(1, min(500, int(limit)))
    rows: list[dict] = []
    if indicator in {"failed_tasks", "retrying_tasks"}:
        latest_task = aliased(Task)
        latest_task_id = select(func.max(latest_task.id)).where(
            latest_task.wave_id == Wave.id
        ).correlate(Wave).scalar_subquery()
        statement = select(Task, Wave.name, Source.name).select_from(Task).join(
            Wave, Task.wave_id == Wave.id
        ).join(
            Source, Wave.source_id == Source.id
        ).where(
            Source.archived_at.is_(None), Task.id == latest_task_id,
        )
        if indicator == "failed_tasks":
            statement = statement.where(Task.state == TaskState.FAILED, Wave.status != "COMPLETED")
        else:
            statement = statement.where(
                Task.state == TaskState.READY, Task.attempts > 1,
                Task.kind != "POLL_RESTORE", Task.error.is_not(None), Task.error != "",
            )
        for task, wave_name, source_name in session.execute(
            statement.order_by(Task.created_at.desc()).limit(limit)
        ):
            rows.append({"occurred_at": task.created_at, "source": source_name,
                         "wave": wave_name, "type": task.kind, "state": task.state,
                         "message": task.error or "Sem mensagem adicional.", "task_id": task.id})
    elif indicator == "failures_24h":
        statement = select(Event, Source.name, Wave.name).outerjoin(
            Source, Source.id == Event.source_id
        ).outerjoin(Wave, Wave.id == Event.wave_id).where(
            Event.kind.like("%FAILED%"), Event.created_at >= now - timedelta(hours=24)
        ).order_by(Event.created_at.desc()).limit(limit)
        for event, source_name, wave_name in session.execute(statement):
            latest = session.scalar(select(Task).where(
                Task.wave_id == event.wave_id
            ).order_by(Task.id.desc()).limit(1)) if event.wave_id else None
            recovered = bool(
                wave_name and session.scalar(select(Wave.status).where(Wave.id == event.wave_id)) == "COMPLETED"
            ) or bool(
                latest and latest.created_at and latest.created_at > event.created_at
                and latest.state != TaskState.FAILED
            )
            rows.append({"occurred_at": event.created_at, "source": source_name,
                         "wave": wave_name, "type": event.kind, "state": "FAILED",
                         "message": event.message, "event_id": event.id,
                         "status": "RECOVERED" if recovered else "ACTION_REQUIRED",
                         "recovered_at": latest.created_at if recovered else None})
    elif indicator in {"multipart_checkpoints", "stalled_transfers"}:
        statement = select(ObjectRecord, Source.name, Wave.name).select_from(ObjectRecord).join(
            Source, ObjectRecord.source_id == Source.id
        ).outerjoin(
            Wave, ObjectRecord.wave_id == Wave.id
        ).where(
            Source.archived_at.is_(None)
        )
        if indicator == "multipart_checkpoints":
            statement = statement.where(ObjectRecord.multipart_upload_id.is_not(None))
        else:
            statement = statement.where(
                ObjectRecord.state == ObjectState.TRANSFERRING,
                ObjectRecord.transfer_progress_at.is_not(None),
                ObjectRecord.transfer_progress_at < stale_cutoff,
            )
        for item, source_name, wave_name in session.execute(
            statement.order_by(ObjectRecord.transfer_progress_at.desc().nullslast()).limit(limit)
        ):
            rows.append({"occurred_at": item.transfer_progress_at or item.transfer_started_at,
                         "source": source_name, "wave": wave_name, "type": "OBJECT",
                         "state": item.state, "message": item.object_key,
                         "object_id": item.id, "progress_bytes": item.transfer_progress_bytes,
                         "size_bytes": item.size_bytes})
    elif indicator == "restore_deadlines":
        for missed in observability(session)["planning"]["waves"][:limit]:
            rows.append({"occurred_at": missed["deadline_at"], "source": missed["source_name"],
                         "wave": missed["wave_name"], "type": "RESTORE_SUBMISSION_DEADLINE_MISSED",
                         "state": "ACTION_REQUIRED",
                         "message": f"A submissão do restore está atrasada em {format_duration(missed['delay_seconds'])}.",
                         "wave_id": missed["wave_id"], "delay_seconds": missed["delay_seconds"]})
    elif indicator == "restore_expiry":
        for risk in observability(session)["restore_expiry"]["waves"][:limit]:
            rows.append({"occurred_at": risk["expires_at"], "source": risk["source_name"],
                         "wave": risk["wave_name"], "type": "RESTORE_EXPIRY",
                         "state": risk["severity"],
                         "message": "A previsão da lane alcança ou ultrapassa a expiração do restore.",
                         "predicted_remaining_seconds": risk["predicted_remaining_seconds"]})
    else:
        volume = shutil.disk_usage("/")
        rows.append({"occurred_at": now, "type": "DISK_SPACE", "state": "CURRENT",
                     "message": "Capacidade atual do volume persistente.",
                     "free_bytes": volume.free, "used_bytes": volume.used,
                     "total_bytes": volume.total})
    return {"indicator": indicator, "generated_at": now, "rows": rows,
            "truncated": len(rows) >= limit}


@app.get("/healthz", include_in_schema=False)
def healthz() -> dict[str, str]:
    """Unauthenticated liveness probe used by the host runtime launcher."""
    return {
        "status": "ok",
        "service": "raijin-data-migration",
        "revision": RAIJIN_BUILD_REVISION,
    }


@app.get("/metrics", include_in_schema=False)
def prometheus_metrics(session: Session = Depends(get_session)) -> Response:
    """Prometheus text exposition, loopback-only with the rest of the API."""
    data = observability(session)
    now = utcnow()
    if hasattr(session, "scalar"):
        active_console_sessions = session.scalar(select(func.count(ConsoleSession.id)).where(
            ConsoleSession.revoked_at.is_(None), ConsoleSession.idle_expires_at > now,
            ConsoleSession.expires_at > now,
        )) or 0
        denied_console_events = session.scalar(select(func.count(ConsoleAuthAuditEvent.id)).where(
            ConsoleAuthAuditEvent.result == "DENIED",
            ConsoleAuthAuditEvent.created_at >= now - timedelta(minutes=15),
        )) or 0
        csrf_rejections = session.scalar(select(func.count(ConsoleAuthAuditEvent.id)).where(
            ConsoleAuthAuditEvent.event_type == "CSRF_REJECTED",
            ConsoleAuthAuditEvent.created_at >= now - timedelta(minutes=15),
        )) or 0
    else:  # Lightweight contract probes do not provide an authentication store.
        active_console_sessions = denied_console_events = csrf_rejections = 0
    lines = [
        "# HELP raijin_failed_tasks Number of failed durable tasks.",
        "# TYPE raijin_failed_tasks gauge",
        f"raijin_failed_tasks {data['tasks']['failed']}",
        "# HELP raijin_retrying_tasks Number of tasks waiting for a retry.",
        "# TYPE raijin_retrying_tasks gauge",
        f"raijin_retrying_tasks {data['tasks']['retrying']}",
        "# HELP raijin_stale_task_leases Number of running tasks whose lease expired.",
        "# TYPE raijin_stale_task_leases gauge",
        f"raijin_stale_task_leases {data['tasks']['stale_leases']}",
        "# HELP raijin_active_multipart_checkpoints Incomplete resumable OCI multipart uploads.",
        "# TYPE raijin_active_multipart_checkpoints gauge",
        f"raijin_active_multipart_checkpoints {data['transfers']['active_multipart_checkpoints']}",
        "# HELP raijin_stalled_transfers Transfers with no persisted progress for more than ten minutes.",
        "# TYPE raijin_stalled_transfers gauge",
        f"raijin_stalled_transfers {data['transfers']['stalled']}",
        "# HELP raijin_failures_last_24h Persisted migration failures during the previous 24 hours.",
        "# TYPE raijin_failures_last_24h gauge",
        f"raijin_failures_last_24h {data['events']['failures_last_24h']}",
        "# HELP raijin_restore_expiry_risk_waves Waves predicted not to finish before a temporary restore copy expires.",
        "# TYPE raijin_restore_expiry_risk_waves gauge",
        f"raijin_restore_expiry_risk_waves {data['restore_expiry']['at_risk']}",
        "# HELP raijin_restore_submission_deadline_missed_waves Planned waves past their safe restore submission deadline.",
        "# TYPE raijin_restore_submission_deadline_missed_waves gauge",
        f"raijin_restore_submission_deadline_missed_waves {data['planning']['restore_submission_deadline_missed']}",
        "# HELP raijin_disk_free_bytes Free bytes on the persistent VM volume.",
        "# TYPE raijin_disk_free_bytes gauge",
        f"raijin_disk_free_bytes {data['disk']['free_bytes']}",
        "# HELP raijin_console_active_sessions Active non-revoked web-console sessions.",
        "# TYPE raijin_console_active_sessions gauge",
        f"raijin_console_active_sessions {active_console_sessions}",
        "# HELP raijin_console_denied_events_15m Authentication or authorization denials in the previous 15 minutes.",
        "# TYPE raijin_console_denied_events_15m gauge",
        f"raijin_console_denied_events_15m {denied_console_events}",
        "# HELP raijin_console_csrf_rejections_15m CSRF rejections in the previous 15 minutes.",
        "# TYPE raijin_console_csrf_rejections_15m gauge",
        f"raijin_console_csrf_rejections_15m {csrf_rejections}",
    ]
    return Response("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")


def destination_provenance_matches(obj: ObjectRecord, headers: dict) -> bool:
    """Validate the immutable S3 provenance stored by the upload worker.

    This deliberately uses OCI headers only: it catches a destination object
    replaced under the same key and size without charging AWS requests or
    rereading object data.
    """
    if obj.etag and headers.get("opc-meta-raijin-source-etag", "") != obj.etag:
        return False
    if obj.last_modified and headers.get("opc-meta-raijin-source-last-modified", "") != obj.last_modified.isoformat():
        return False
    return True


def destination_requires_raijin_provenance(obj: ObjectRecord) -> bool:
    """Whether OCI metadata must prove that Raijin performed this copy.

    Fresh discovery rows have no Raijin upload history.  A matching OCI key
    and size may therefore be adopted as an externally completed copy (for
    example, rclone) without pretending that the source ETag metadata exists.
    Once Raijin has assigned, transferred, or integrity-accepted an object,
    its immutable provenance remains mandatory on every later reconciliation.
    """
    return bool(
        obj.wave_id is not None
        or obj.transferred_at is not None
        or obj.delivery_integrity_status == "OCI_ACCEPTED"
        or obj.state in {
            ObjectState.WAVE_ASSIGNED, ObjectState.RESTORE_REQUESTED,
            ObjectState.RESTORE_REQUEST_ACCEPTED, ObjectState.RESTORING,
            ObjectState.RESTORED, ObjectState.TRANSFERRING,
            ObjectState.TRANSFERRED, ObjectState.VERIFIED, ObjectState.FAILED,
        }
    )


def destination_is_adoptable_external_copy(obj: ObjectRecord) -> bool:
    """Only unplanned discovery rows may be adopted from an external copy."""
    return (
        obj.wave_id is None
        and obj.state in {ObjectState.DISCOVERED, ObjectState.PRESENT_IN_DESTINATION}
        and not destination_requires_raijin_provenance(obj)
    )


def normalized_etag(value: str | None) -> str:
    """Compare ETags across providers without confusing presentation quotes.

    S3 inventory commonly returns an unquoted ETag whereas the local test backend cloud
    contract, like OCI's HTTP APIs, presents it with RFC-style quotes.  The
    immutable value is the token inside those quotes, not the display form.
    """
    return (value or "").strip().strip('"')


@app.get("/api/readiness")
def oci_readiness(project_id: int | None = None,
                  session: Session = Depends(get_session)) -> dict:
    """Check only the active cloud resources in the requested project.

    A legacy/global check remains available when no project is selected, but
    deactivated sources are never allowed to make an active project look
    unhealthy.  The response contains readiness states, never secret values.
    """
    checks: list[dict] = []
    project = migration_project_or_404(session, project_id) if project_id else None
    source_scope = [Source.archived_at.is_(None)]
    if project:
        source_scope.append(Source.migration_project_id == project.id)
    try:
        runtime_config = read_oci_runtime_config()
        secret_ocids = runtime_config.get("secret_ocids", {})
    except (FileNotFoundError, json.JSONDecodeError, OSError) as error:
        return {"ready": False, "checks": [{"name": "Configuração OCI", "status": "NOT_CONFIGURED", "detail": type(error).__name__}]}
    try:
        import oci
        signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
        secrets_client = oci.secrets.SecretsClient({}, signer=signer)
        object_storage_client = oci_object_storage_client(signer, runtime_config)
        object_storage_namespace, namespace_source = resolve_object_storage_namespace(
            signer, runtime_config, client=object_storage_client
        )
    except Exception as error:  # SDK exposes several auth-specific exception types.
        return {"ready": False, "checks": [{"name": "Identidade dinâmica OCI", "status": "FAILED", "detail": type(error).__name__}]}

    for secret_name in ["postgres_password"]:
        secret_ocid = secret_ocids.get(secret_name)
        if not secret_ocid:
            checks.append({"name": f"Secret {secret_name}", "status": "NOT_CONFIGURED", "detail": "OCID ausente"})
            continue
        try:
            bundle = secrets_client.get_secret_bundle(secret_ocid).data
            encoded_content = bundle.secret_bundle_content.content
            content = base64.b64decode(encoded_content).decode("utf-8").strip()
            status = "PLACEHOLDER" if content.startswith("REPLACE_THIS_PLACEHOLDER") else "CONFIGURED"
            detail = "valor preenchido; a validação funcional é exibida nos cartões AWS" if status == "CONFIGURED" else "placeholder ainda não substituído"
            if secret_name == "postgres_password" and status == "CONFIGURED":
                probe_engine = create_engine(URL.create("postgresql+psycopg", username="migration", password=content, host="postgres", port=5432, database="migration"), pool_pre_ping=True)
                try:
                    with probe_engine.connect() as connection:
                        connection.execute(text("SELECT 1"))
                    status = "VALIDATED"
                    detail = "senha do Vault autenticada no PostgreSQL local"
                except Exception as error:
                    detail = f"valor preenchido, mas autenticação PostgreSQL falhou: {type(error).__name__}"
                finally:
                    probe_engine.dispose()
            checks.append({"name": f"Secret {secret_name}", "status": status, "detail": detail})
        except Exception as error:
            checks.append({"name": f"Secret {secret_name}", "status": "FAILED", "detail": type(error).__name__})

    connections = list(session.scalars(
        select(AwsConnection)
        .join(Source, Source.aws_connection_id == AwsConnection.id)
        .where(AwsConnection.archived_at.is_(None), *source_scope)
        .distinct()
        .order_by(AwsConnection.id)
    ))
    if not connections:
        checks.append({"name": "AWS connections", "status": "NOT_CONFIGURED", "detail": "register an AWS connection before operating sources"})
    for connection in connections:
        try:
            payload = aws_secret_payload(connection.secret_ocid)
            import boto3
            from botocore.config import Config
            check_config = Config(connect_timeout=10, read_timeout=30, retries={"max_attempts": 3, "mode": "standard"})
            sts = boto3.client("sts", region_name=payload["default_region"], aws_access_key_id=payload["bootstrap_access_key_id"], aws_secret_access_key=payload["bootstrap_secret_access_key"], **aws_client_options(connection, "sts", check_config))
            assumed = sts.assume_role(RoleArn=connection_role_arn(connection, payload, "MIGRATION"), RoleSessionName="raijin-readiness", DurationSeconds=900)["Credentials"]
            role = boto3.Session(aws_access_key_id=assumed["AccessKeyId"], aws_secret_access_key=assumed["SecretAccessKey"], aws_session_token=assumed["SessionToken"], region_name=payload["default_region"])
            account_id = role.client("sts", **aws_client_options(connection, "sts", check_config)).get_caller_identity()["Account"]
            if account_id != connection.aws_account_id:
                raise RuntimeError("Assumed account differs from registered connection")
            role.client("s3", **aws_client_options(connection, "s3", check_config)).head_bucket(Bucket=connection.control_bucket)
            checks.append({"name": f"AWS connection {connection.label}", "status": "VALIDATED", "detail": f"account {account_id}; control bucket validated"})
        except Exception as error:
            checks.append({"name": f"AWS connection {connection.label}", "status": "FAILED", "detail": safe_aws_error_summary(error)})

    try:
        namespace_detail = object_storage_namespace
        if namespace_source == "AUTO_DISCOVERED":
            namespace_detail += " (descoberto automaticamente pela identidade da instância)"
        checks.append({"name": "Namespace OCI Object Storage", "status": "READY", "detail": namespace_detail})
        destination_buckets = session.scalars(
            select(Source.destination_bucket).where(*source_scope).distinct()
        )
        for bucket_name in sorted({name for name in destination_buckets if name}):
            try:
                object_storage_client.list_objects(object_storage_namespace, bucket_name, limit=1)
                checks.append({"name": f"Bucket OCI {bucket_name}", "status": "READY", "detail": "leitura autorizada"})
            except Exception as error:
                checks.append({"name": f"Bucket OCI {bucket_name}", "status": "FAILED", "detail": type(error).__name__})
    except Exception as error:
        checks.append({"name": "OCI Object Storage", "status": "FAILED", "detail": type(error).__name__})
    ready = all(check["status"] in ["READY", "VALIDATED", "CONFIGURED"] for check in checks)
    return {"ready": ready, "checks": checks}


@app.get("/api/oci/iam-preflight")
def oci_iam_preflight() -> dict:
    """Return secret-free OCI IAM requirements and non-mutating probes."""
    try:
        runtime_config = read_oci_runtime_config()
    except (FileNotFoundError, json.JSONDecodeError, OSError) as error:
        raise HTTPException(status_code=503, detail=f"OCI runtime configuration unavailable: {type(error).__name__}") from error
    return build_iam_preflight(runtime_config)


@app.post("/api/console-presence/heartbeat")
def console_presence_heartbeat(payload: ConsolePresenceHeartbeat,
                              session: Session = Depends(get_session)) -> dict:
    """Refresh one anonymous browser session and discard expired heartbeats."""
    try:
        session_id = str(uuid.UUID(payload.session_id))
    except (ValueError, AttributeError) as error:
        raise HTTPException(status_code=422, detail="Invalid anonymous console session") from error
    now = utcnow()
    cutoff = now - timedelta(seconds=CONSOLE_PRESENCE_WINDOW_SECONDS)
    session.execute(delete(ConsolePresence).where(ConsolePresence.last_seen_at < cutoff))
    presence = session.get(ConsolePresence, session_id)
    if presence is None:
        session.add(ConsolePresence(session_id=session_id, first_seen_at=now, last_seen_at=now))
    else:
        presence.last_seen_at = now
    session.flush()
    active_consoles = int(session.scalar(select(func.count(ConsolePresence.session_id)).where(
        ConsolePresence.last_seen_at >= cutoff
    )) or 0)
    session.commit()
    return {"active_consoles": active_consoles, "window_seconds": CONSOLE_PRESENCE_WINDOW_SECONDS}


@app.get("/api/operations")
def operations_overview(session: Session = Depends(get_session),
                        project_id: int | None = None) -> dict:
    """Local operational status; deliberately does not contact AWS or OCI."""
    session.execute(select(1))
    settings = runtime_settings(session)
    project = migration_project_or_404(session, project_id) if project_id is not None else None
    source_scope = Source.migration_project_id == project.id if project else True
    source_ids = select(Source.id).where(source_scope)
    wave_scope = Wave.source_id.in_(source_ids)
    object_scope = ObjectRecord.source_id.in_(source_ids)
    source_count = session.scalar(select(func.count(Source.id)).where(source_scope)) or 0
    object_count, bytes_total = session.execute(
        select(func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0))
        .where(object_scope)
    ).one()
    task_counts = dict(session.execute(
        select(Task.state, func.count(Task.id)).join(Wave).where(wave_scope).group_by(Task.state)
    ).all())
    # A durable failure remains in the audit trail forever.  The banner must
    # instead represent the latest task of each wave: once an operator starts
    # a newer task (for example, Reprocess), the old failure is historical and
    # no longer requires action unless the newest task fails as well.
    latest_task = aliased(Task)
    latest_task_id = (
        select(func.max(latest_task.id))
        .where(latest_task.wave_id == Wave.id)
        .correlate(Wave)
        .scalar_subquery()
    )
    actionable_failed_tasks = session.scalar(
        select(func.count(Task.id)).join(Wave).join(Source, Source.id == Wave.source_id).where(
            Task.state == TaskState.FAILED,
            Task.id == latest_task_id,
            Source.archived_at.is_(None),
            Wave.status != "COMPLETED",
            source_scope,
        )
    ) or 0
    task_counts["ACTIONABLE_FAILED"] = int(actionable_failed_tasks)
    task_counts["HISTORICAL_FAILED"] = max(
        0, int(task_counts.get(TaskState.FAILED, 0)) - int(actionable_failed_tasks)
    )
    window_seconds = 300
    since = utcnow() - timedelta(seconds=window_seconds)
    transferred_bytes, transferred_files, first_transfer = session.execute(
        select(func.coalesce(func.sum(ObjectRecord.size_bytes), 0), func.count(ObjectRecord.id), func.min(ObjectRecord.transferred_at)).where(
            ObjectRecord.transferred_at >= since, object_scope,
        )
    ).one()
    restored_files, first_restore = session.execute(
        select(func.count(ObjectRecord.id), func.min(ObjectRecord.restored_at)).where(
            ObjectRecord.restored_at >= since,
            archive_object_filter(),
            object_scope,
        )
    ).one()
    restore_requested_total, restore_available_total = session.execute(
        select(
            func.count(ObjectRecord.id).filter(ObjectRecord.restore_requested_at.is_not(None)),
            func.count(ObjectRecord.id).filter(ObjectRecord.restore_requested_at.is_not(None), ObjectRecord.restored_at.is_not(None)),
        ).where(object_scope)
    ).one()
    transferred_bytes, transferred_files, restored_files = int(transferred_bytes or 0), int(transferred_files or 0), int(restored_files or 0)
    # These are fixed-window rates. Dividing by the age of the first event in
    # the window turns a recently completed large object into an impossible
    # burst and makes the value jump on every refresh.
    transfer_seconds = window_seconds
    restore_seconds = window_seconds
    live_transfer_mbps = float(session.scalar(select(func.coalesce(func.sum(ObjectRecord.transfer_rate_mbps), 0)).where(
        ObjectRecord.state == ObjectState.TRANSFERRING,
        ObjectRecord.wave_id.in_(select(TransferQueueItem.wave_id).where(TransferQueueItem.state == TransferQueueState.LEASED)),
        ObjectRecord.transfer_progress_at.is_not(None),
        ObjectRecord.transfer_progress_at >= utcnow() - timedelta(minutes=2),
        object_scope,
    )) or 0)
    control_logical_recent = False
    control_logical_active = False
    # Tiny objects can finish before a two-second in-flight sample exists. Add
    # their completion throughput from a short fixed window so current activity
    # remains meaningful for workloads with many small files.
    live_window_seconds = 15
    live_since = utcnow() - timedelta(seconds=live_window_seconds)
    recently_completed_bytes = int(session.scalar(select(func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(
        ObjectRecord.transferred_at >= live_since,
        ObjectRecord.size_bytes <= 16 * 1024 * 1024,
        object_scope,
    )) or 0)
    if not (control_logical_active or control_logical_recent):
        live_transfer_mbps += (recently_completed_bytes * 8) / live_window_seconds / 1_000_000
    # The configured source link is a physical contract for both REAL and
    # CONTROL. Sampling and object-boundary accounting may never report more.
    live_transfer_mbps = min(float(settings.max_throughput_mbps), live_transfer_mbps)
    active_transfer_rows = session.execute(
        select(
            Wave.id, Wave.name, Source.name,
            func.count(ObjectRecord.id),
            func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]), 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]), ObjectRecord.size_bytes), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state == ObjectState.TRANSFERRING, 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state == ObjectState.TRANSFERRING, ObjectRecord.transfer_progress_bytes), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state == ObjectState.TRANSFERRING, ObjectRecord.transfer_rate_mbps), else_=0)), 0),
        ).join(Source, Source.id == Wave.source_id).join(ObjectRecord, ObjectRecord.wave_id == Wave.id)
        .where(Wave.id.in_(select(TransferQueueItem.wave_id).where(TransferQueueItem.state == TransferQueueState.LEASED)),
               source_scope)
        # PostgreSQL does not infer Wave.name from the grouped primary key once
        # the query joins aggregate rows; keep every selected label explicit.
        .group_by(Wave.id, Wave.name, Source.name).order_by(Wave.id)
    ).all()
    active_transfers = [
        {"wave_id": wave_id, "wave_name": wave_name, "source_name": source_name,
         "total_files": int(total_files), "total_bytes": int(total_bytes),
         "transferred_files": int(done_files), "transferred_bytes": int(done_bytes),
         "in_flight_files": int(in_flight_files), "in_flight_bytes": int(in_flight_bytes), "live_mbps": round(float(live_mbps), 2)}
        for wave_id, wave_name, source_name, total_files, total_bytes, done_files, done_bytes, in_flight_files, in_flight_bytes, live_mbps in active_transfer_rows
    ]
    # Raiju concurrency is selected dynamically by the transfer worker and
    # persisted on the running wave. Raikou roles are intentionally separate:
    # long-running audit/discovery work must never conceal a ready restore
    # submission or poll. Service liveness is combined with this durable
    # snapshot by the browser, because only the host status collector sees
    # containers.
    # A persisted per-wave counter can outlive a killed worker. The durable
    # queue lease paired with an object in TRANSFERRING is the authoritative
    # live Raiju count after recovery.
    raiju_active = int(session.scalar(
        select(func.count(TransferQueueItem.id))
        .join(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
        .where(
            TransferQueueItem.state == TransferQueueState.LEASED,
            ObjectRecord.state == ObjectState.TRANSFERRING,
            TransferQueueItem.wave_id.in_(select(Wave.id).where(wave_scope)),
        )
    ) or 0)
    raiju_busy = raiju_active
    raikou_restore_busy = int(session.scalar(select(func.count(Task.id)).join(Wave).where(
        Task.kind.in_(("SUBMIT_BATCH_RESTORE", "POLL_RESTORE")), Task.state == TaskState.RUNNING, wave_scope,
    )) or 0)
    raikou_audit_busy = int(session.scalar(select(func.count(Task.id)).join(Wave).where(
        Task.kind == "VERIFY_WAVE", Task.state == TaskState.RUNNING, wave_scope,
    )) or 0)
    raikou_discovery_busy = int(session.scalar(select(func.count(DiscoveryJob.id)).where(
        DiscoveryJob.state == TaskState.RUNNING,
        DiscoveryJob.source_id.in_(source_ids),
    )) or 0)
    raikou_busy = raikou_restore_busy + raikou_audit_busy + raikou_discovery_busy
    transfer_mbps = (transferred_bytes * 8) / transfer_seconds / 1_000_000
    # A rolling completion counter is observational and can still land on a
    # boundary; keep it within the same physical link contract.
    transfer_mbps = min(float(settings.max_throughput_mbps), transfer_mbps)
    volume = shutil.disk_usage("/")
    presence_cutoff = utcnow() - timedelta(seconds=CONSOLE_PRESENCE_WINDOW_SECONDS)
    active_consoles = int(session.scalar(select(func.count(ConsolePresence.session_id)).where(
        ConsolePresence.last_seen_at >= presence_cutoff
    )) or 0)
    return {
        "status": "ok",
        "time": utcnow(),
        "sources": source_count,
        "objects": object_count,
        "bytes": bytes_total,
        "console_presence": {
            "active_consoles": active_consoles,
            "window_seconds": CONSOLE_PRESENCE_WINDOW_SECONDS,
        },
        "tasks": task_counts,
        "activity": {
            "window_seconds": window_seconds,
            "transfer_bytes": transferred_bytes,
            "transfer_files": transferred_files,
            "transferred_per_minute": round(transferred_files / (transfer_seconds / 60), 2),
            "transferred_per_hour": round(transferred_files / (transfer_seconds / 3600), 2),
            "transfer_mbps": round(transfer_mbps, 2),
            "transfer_live_mbps": round(live_transfer_mbps, 2),
            "transfer_limit_mbps": int(settings.max_throughput_mbps),
            "test execution_logical_metrics": bool(control_logical_recent or control_logical_active),
            "transfer_live_window_seconds": live_window_seconds,
            "restored_files": restored_files,
            "restore_requested_total": int(restore_requested_total or 0),
            "restore_available_total": int(restore_available_total or 0),
            "restored_per_minute": round(restored_files / (restore_seconds / 60), 2),
            "restored_per_hour": round(restored_files / (restore_seconds / 3600), 2),
            "active_transfers": active_transfers,
        },
        "workers": {
            "raiju": {"active": raiju_active, "busy": raiju_busy, "idle": max(0, raiju_active - raiju_busy)},
            "raikou": {
                "busy": raikou_busy,
                "roles": {
                    "restore": {"busy": raikou_restore_busy},
                    "discovery": {"busy": raikou_discovery_busy},
                    "audit": {"busy": raikou_audit_busy},
                },
            },
        },
        "disk": {"total": volume.total, "used": volume.used, "free": volume.free},
    }


@app.get("/api/active-operations")
def active_operations(session: Session = Depends(get_session),
                      project_id: int | None = None) -> dict:
    """Bounded, local snapshot of work in progress for the operator panel."""
    project = migration_project_or_404(session, project_id) if project_id is not None else None
    source_scope = Source.migration_project_id == project.id if project else True
    now = utcnow()
    discoveries = session.execute(
        select(DiscoveryJob, Source)
        .join(Source, Source.id == DiscoveryJob.source_id)
        .where(DiscoveryJob.state == TaskState.RUNNING, Source.archived_at.is_(None), source_scope)
        .order_by(DiscoveryJob.id.desc()).limit(20)
    ).all()
    tasks = session.execute(
        select(Task, Wave, Source)
        .join(Wave, Wave.id == Task.wave_id)
        .join(Source, Source.id == Wave.source_id)
        .where(Task.state == TaskState.RUNNING, Source.archived_at.is_(None), source_scope)
        .order_by(Task.id.desc()).limit(20)
    ).all()

    def elapsed(start: datetime | None) -> int:
        return max(0, int((now - utc_timestamp(start)).total_seconds())) if start else 0

    items = []
    for job, source in discoveries:
        target = int(job.checkpoint_target_objects or 0)
        examined = int(job.checkpoint_objects_observed or 0)
        probe = job.mode == "INTELLIGENT_TIERING_ARCHIVE_PROBE"
        items.append({
            "kind": "DISCOVERY", "id": job.id, "source_id": source.id,
            "source_name": source.name, "wave_id": None, "wave_name": None,
            "stage": "Pesquisa de subtier" if probe else "Discovery",
            "owner": "Raikō::Kō", "started_at": job.processing_started_at or job.created_at,
            "elapsed_seconds": elapsed(job.processing_started_at or job.created_at),
            "progress_current": examined, "progress_total": target if target > 0 else None,
            "progress_unit": "objetos", "checkpoint_at": job.checkpoint_recorded_at,
            "next_action": "Aguardar análise dos objetos" if probe else "Aguardar próximo checkpoint",
            "worker_id": job.worker_id,
        })
    task_stages = {
        "SUBMIT_BATCH_RESTORE": ("Envio do Batch", "Raikō::Sei", "Aguardar confirmação da AWS"),
        "POLL_RESTORE": ("Restore e disponibilidade", "Raikō::Sei", "Aguardar próximo polling"),
        "VERIFY_WAVE": ("Validação da wave", "Raikō::Kai", "Aguardar conclusão da auditoria"),
        "TRANSFER_CONTINUOUS": ("Transferência", "Raiju", "Acompanhar fila contínua"),
    }
    for task, wave, source in tasks:
        stage, owner, next_action = task_stages.get(
            task.kind, (task.kind.replace("_", " ").title(), "Raikō::Shin", "Acompanhar tarefa")
        )
        items.append({
            "kind": "TASK", "id": task.id, "source_id": source.id,
            "source_name": source.name, "wave_id": wave.id, "wave_name": wave.name,
            "stage": stage, "owner": owner, "started_at": task.created_at,
            "elapsed_seconds": elapsed(task.created_at),
            "progress_current": None, "progress_total": None, "progress_unit": None,
            "checkpoint_at": wave.last_poll_at if task.kind == "POLL_RESTORE" else None,
            "next_action": next_action, "worker_id": task.worker_id,
        })
    wave_ids = {int(item["wave_id"]) for item in items if item["wave_id"] is not None}
    source_ids = {int(item["source_id"]) for item in items if item["kind"] == "DISCOVERY"}
    latest_wave_event_ids = (
        select(func.max(Event.id)).where(Event.wave_id.in_(wave_ids)).group_by(Event.wave_id)
    )
    latest_source_event_ids = (
        select(func.max(Event.id)).where(
            Event.source_id.in_(source_ids), Event.wave_id.is_(None)
        ).group_by(Event.source_id)
    )
    event_ids = []
    if wave_ids:
        event_ids.extend(session.scalars(latest_wave_event_ids).all())
    if source_ids:
        event_ids.extend(session.scalars(latest_source_event_ids).all())
    events_by_wave = {}
    events_by_source = {}
    if event_ids:
        for event in session.scalars(select(Event).where(Event.id.in_(event_ids))):
            if event.wave_id is not None:
                events_by_wave[int(event.wave_id)] = event
            elif event.source_id is not None:
                events_by_source[int(event.source_id)] = event
    for item in items:
        event = (events_by_wave.get(int(item["wave_id"])) if item["wave_id"] is not None
                 else events_by_source.get(int(item["source_id"])))
        if event and utc_timestamp(event.created_at) >= utc_timestamp(item["started_at"]):
            item["last_event_kind"] = event.kind
            item["last_event_at"] = event.created_at
        else:
            item["last_event_kind"] = None
            item["last_event_at"] = None
    items.sort(key=lambda item: utc_timestamp(item["started_at"] or now), reverse=True)
    return {"items": items, "shown": len(items), "limit_per_kind": 20, "generated_at": now}


@app.get("/api/operational-alerts")
def operational_alerts(session: Session = Depends(get_session)) -> dict:
    """Cheap global ticker data; safe to poll while a huge discovery writes.

    The detailed operations and observability views intentionally aggregate
    object inventory.  The persistent header ticker needs only actionable
    work, so it must never force repeated scans of millions of discovered
    rows while Raikou is committing a discovery batch.
    """
    now = utcnow()
    latest_task = aliased(Task)
    latest_task_id = (
        select(func.max(latest_task.id))
        .where(latest_task.wave_id == Wave.id)
        .correlate(Wave)
        .scalar_subquery()
    )
    failed = int(session.scalar(
        select(func.count(Task.id)).join(Wave).join(Source, Source.id == Wave.source_id).where(
            Task.state == TaskState.FAILED,
            Task.id == latest_task_id,
            Source.archived_at.is_(None),
            Wave.status != "COMPLETED",
        )
    ) or 0)
    stale_leases = int(session.scalar(
        select(func.count(Task.id)).join(Wave).join(Source, Source.id == Wave.source_id).where(
            Task.state == TaskState.RUNNING,
            Task.lease_expires_at < now,
            Source.archived_at.is_(None),
        )
    ) or 0)
    stalled_transfers = int(session.scalar(
        select(func.count(TransferQueueItem.id))
        .join(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
        .join(Source, Source.id == ObjectRecord.source_id)
        .where(
            TransferQueueItem.state == TransferQueueState.LEASED,
            ObjectRecord.state == ObjectState.TRANSFERRING,
            ObjectRecord.transfer_progress_at.is_not(None),
            ObjectRecord.transfer_progress_at < now - timedelta(minutes=10),
            Source.archived_at.is_(None),
        )
    ) or 0)
    return {"tasks": {"failed": failed, "stale_leases": stale_leases},
            "transfers": {"stalled": stalled_transfers}}


def restore_timing(session: Session, wave_id: int) -> dict:
    """Summarize durable per-object S3 restore timestamps and availability."""
    (requested_at, first_available_at, last_available_at, earliest_expiry_at,
     latest_expiry_at, expired_objects, requested_objects, available_objects) = session.execute(
        select(
            func.min(ObjectRecord.restore_requested_at),
            func.min(ObjectRecord.restored_at),
            func.max(ObjectRecord.restored_at),
            func.min(ObjectRecord.restore_expires_at),
            func.max(ObjectRecord.restore_expires_at),
            func.count(ObjectRecord.id).filter(
                ObjectRecord.restore_expires_at <= utcnow(),
                ObjectRecord.state.notin_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]),
            ),
            func.count(ObjectRecord.id),
            func.count(ObjectRecord.id).filter(ObjectRecord.restored_at.is_not(None)),
        ).where(ObjectRecord.wave_id == wave_id, ObjectRecord.restore_requested_at.is_not(None))
    ).one()
    requested_objects, available_objects = int(requested_objects or 0), int(available_objects or 0)
    availability_span_seconds = max(0, int((last_available_at - first_available_at).total_seconds())) if first_available_at and last_available_at else None
    return {
        "requested_at": requested_at,
        "first_available_at": first_available_at,
        "last_available_at": last_available_at,
        "earliest_expiry_at": earliest_expiry_at,
        "latest_expiry_at": latest_expiry_at,
        "expired_objects": int(expired_objects or 0),
        "requested_objects": requested_objects,
        "available_objects": available_objects,
        "pending_objects": max(0, requested_objects - available_objects),
        "restore_elapsed_seconds": max(0, int((last_available_at - requested_at).total_seconds())) if requested_at and last_available_at else None,
        # This is the average interval between consecutive availability events,
        # not the Batch job duration. It becomes meaningful after at least two
        # objects are visible as restored.
        "average_availability_interval_seconds": round(availability_span_seconds / (available_objects - 1), 2)
        if availability_span_seconds is not None and available_objects > 1 else None,
    }


def restore_queue_details(wave: Wave, task: Task, now: datetime, session: Session | None = None) -> dict:
    """Safe, local-only restore diagnostics used by the dashboard queue API."""
    task_created_at = task.created_at
    if task_created_at and task_created_at.tzinfo is None:
        # SQLite test/local runtimes can return a naive value for a timezone
        # column. The durable timestamp is UTC, so normalize before deriving
        # the display-only wait duration.
        task_created_at = task_created_at.replace(tzinfo=timezone.utc)
    # Reprocessing preserves older attempts as evidence. Count only attempts
    # currently referenced by this wave's objects, or the queue would display
    # duplicate work and inflated Batch progress after a retry.
    attempts = list(session.scalars(select(RestoreAttempt).where(
        RestoreAttempt.wave_id == wave.id,
        select(ObjectRecord.id).where(
            ObjectRecord.restore_attempt_id == RestoreAttempt.id,
            ObjectRecord.wave_id == wave.id,
        ).limit(1).correlate(RestoreAttempt).exists(),
    ).order_by(RestoreAttempt.id))) if session is not None else []
    attempt = attempts[-1] if attempts else None
    timing = restore_timing(session, wave.id) if session is not None else {
        "requested_at": None, "first_available_at": None, "last_available_at": None,
        "earliest_expiry_at": None, "latest_expiry_at": None, "expired_objects": 0,
        "requested_objects": 0, "available_objects": 0,
        "pending_objects": 0, "restore_elapsed_seconds": None,
    }
    return {
        "batch_job_id": wave.batch_job_id,
        "batch_status": wave.batch_job_status,
        "last_poll_at": wave.last_poll_at,
        "poll_count": int(wave.poll_count or 0),
        "next_attempt_at": task.available_at if task.state == TaskState.READY else None,
        "waiting_seconds": max(0, int((now - task_created_at).total_seconds())) if task_created_at and task.kind in {"SUBMIT_BATCH_RESTORE", "POLL_RESTORE"} else 0,
        "last_error": task.error,
        "batch_progress": {
            "jobs": sum(1 for item in attempts if item.job_id),
            "expected": sum(int(item.expected_objects or 0) for item in attempts),
            "succeeded": sum(int(item.succeeded_objects or 0) for item in attempts),
            "failed": sum(int(item.failed_objects or 0) for item in attempts),
            "reports": sum(1 for item in attempts if item.report_manifest_key),
        },
        "availability_poll_interval_seconds": restore_availability_poll_delay_seconds(
            attempt.completed_at if attempt else None, now, wave.restore_tier,
            partial_availability=bool(timing["available_objects"] and timing["pending_objects"]),
            transfer_strategy=wave.transfer_release_policy,
            pending_objects=int(timing["pending_objects"] or 0),
            predicted_first_seconds=getattr(wave, "predicted_restore_first_seconds", 0),
        ) if task.kind == "POLL_RESTORE" and attempt and attempt.completed_at else None,
        "availability_polling": {
            "method": "HeadObject (pending wave objects)",
            "head_requests": int(getattr(wave, "availability_head_requests", 0) or 0),
            "elapsed_seconds": round(float(getattr(wave, "availability_poll_elapsed_seconds", 0) or 0), 2),
            "throttle_retries": int(getattr(wave, "availability_throttle_retries", 0) or 0),
            "last_checked_objects": int(getattr(wave, "last_availability_poll_objects", 0) or 0),
            "last_elapsed_seconds": round(float(getattr(wave, "last_availability_poll_seconds", 0) or 0), 2),
        },
        "batch_evidence_polling": {
            "describe_requests": sum(int(item.batch_describe_requests or 0) for item in attempts),
            "completion_report_list_requests": sum(int(item.completion_report_list_requests or 0) for item in attempts),
            "completion_report_get_requests": sum(int(item.completion_report_get_requests or 0) for item in attempts),
        },
        **timing,
    }


def wave_state_history(events: list[Event], current_state: str, state_since: datetime | None, now: datetime) -> list[dict]:
    """Build a compact, durable lifecycle timeline for one wave.

    Event evidence is retained indefinitely and is cheaper and more reliable for
    the dashboard than replaying tasks or loading every object in a wave. The
    final entry is the current operational state, whose duration is refreshed
    on every queue snapshot.
    """
    event_states = {
        "WAVE_CREATED": "RESTORE SCHEDULED",
        "DYNAMIC_RESTORE_RELEASED": "RESTORE SCHEDULED",
        "BATCH_RESTORE_SUBMITTED": "RESTORE REQUESTED",
        "RESTORE_REQUEST_ACCEPTED": "RESTORE ACCEPTED",
        "PERMISSION_PREFLIGHT_RESTORE_VALIDATED": "RESTORE PERMISSION VALIDATED",
        "RESTORE_OBJECTS_RELEASED": "RESTORE + TRANSFER",
        "RESTORE_AVAILABLE": "RESTORE COMPLETED",
        "CONTINUOUS_WAVE_COMPLETED": "COMPLETED",
        "RESTORE_REQUEST_FAILED": "RESTORE REQUEST FAILED",
        "WAVE_PAUSED": "PAUSED",
    }
    transitions: list[tuple[str, datetime]] = []
    for event in events:
        state = event_states.get(event.kind)
        if not state:
            continue
        at = event.created_at
        if at.tzinfo is None:
            at = at.replace(tzinfo=timezone.utc)
        if not transitions or transitions[-1][0] != state:
            transitions.append((state, at))
    if not transitions:
        transitions.append(("RESTORE SCHEDULED", state_since or now))
    current_started = state_since or transitions[-1][1]
    if current_started.tzinfo is None:
        current_started = current_started.replace(tzinfo=timezone.utc)
    if transitions[-1][0] != current_state:
        transitions.append((current_state, max(current_started, transitions[-1][1])))
    result: list[dict] = []
    for index, (state, started_at) in enumerate(transitions):
        ended_at = transitions[index + 1][1] if index + 1 < len(transitions) else now
        result.append({
            "state": state,
            "started_at": started_at,
            "ended_at": None if index + 1 == len(transitions) else ended_at,
            "duration_seconds": max(0, int((ended_at - started_at).total_seconds())),
            "current": index + 1 == len(transitions),
        })
    return result


@app.get("/api/transfer-queue")
def transfer_queue(session: Session = Depends(get_session), project_id: int | None = None) -> dict:
    """Queue view for the dashboard; it only reads the local control database."""
    project = migration_project_or_404(session, project_id) if project_id is not None else None
    # The queue still has one physical lane.  A project filter is an
    # observability lens only: it never changes admission, autoscaling or the
    # shared network ceiling.
    source_scope = Source.migration_project_id == project.id if project else True
    now = utcnow()
    transfer_kinds = ("SUBMIT_BATCH_RESTORE", "POLL_RESTORE", "TRANSFER_CONTINUOUS")
    tasks = list(session.scalars(
        select(Task).join(Wave).join(Source).where(
            Task.kind.in_(transfer_kinds), Task.state.in_([TaskState.READY, TaskState.RUNNING]),
            Wave.status.notin_(["PAUSED", "COMPLETED"]),
            Source.archived_at.is_(None), source_scope,
        ).order_by(Task.available_at, Task.id)
    ))
    # At most one current task represents each wave.  Prefer a running Raiju
    # transfer over an availability poll: an early-release wave can be both
    # RESTORING and actively TRANSFERRING at the same time.
    by_wave: dict[int, Task] = {}
    for task in tasks:
        previous = by_wave.get(task.wave_id)
        score = (2 if task.kind == "TRANSFER_CONTINUOUS" and task.state == TaskState.RUNNING else
                 1 if task.state == TaskState.RUNNING else 0)
        previous_score = (-1 if previous is None else
                          2 if previous.kind == "TRANSFER_CONTINUOUS" and previous.state == TaskState.RUNNING else
                          1 if previous.state == TaskState.RUNNING else 0)
        if previous is None or score > previous_score:
            by_wave[task.wave_id] = task

    # A continuous dispatcher is source-scoped, while queue ownership remains
    # object/wave-scoped.  Include every wave that has durable lane work even
    # when the current dispatcher happens to be anchored to another wave.
    lane_rows = list(session.execute(
        select(TransferQueueItem.wave_id, TransferQueueItem.state,
               func.count(TransferQueueItem.id), func.coalesce(func.sum(TransferQueueItem.size_bytes), 0),
               func.min(TransferQueueItem.available_at), func.min(TransferQueueItem.restore_expires_at))
        .join(Wave, Wave.id == TransferQueueItem.wave_id)
        .join(Source, Source.id == TransferQueueItem.source_id)
        .where(
            TransferQueueItem.state.in_([
                TransferQueueState.AVAILABLE, TransferQueueState.READY,
                TransferQueueState.LEASED, TransferQueueState.MULTIPART_RESUME,
                TransferQueueState.RETRY_WAIT, TransferQueueState.FAILED,
            ]),
            Wave.status != "PAUSED", Source.archived_at.is_(None), source_scope,
        )
        .group_by(TransferQueueItem.wave_id, TransferQueueItem.state)
    ))
    lane_by_wave: dict[int, dict] = {}
    for wave_id, state, count, size_bytes, available_at, expires_at in lane_rows:
        lane = lane_by_wave.setdefault(int(wave_id), {
            "states": {}, "state_bytes": {}, "items": 0, "bytes": 0, "available_at": available_at,
            "earliest_expiry_at": expires_at,
        })
        state_name = state.value if hasattr(state, "value") else str(state)
        lane["states"][state_name] = int(count or 0)
        lane["state_bytes"][state_name] = int(size_bytes or 0)
        lane["items"] += int(count or 0)
        lane["bytes"] += int(size_bytes or 0)
        if available_at and (lane["available_at"] is None or available_at < lane["available_at"]):
            lane["available_at"] = available_at
        if expires_at and (lane["earliest_expiry_at"] is None or expires_at < lane["earliest_expiry_at"]):
            lane["earliest_expiry_at"] = expires_at

    wave_ids = set(by_wave) | set(lane_by_wave)
    wave_models = {
        wave.id: wave for wave in session.scalars(select(Wave).where(Wave.id.in_(wave_ids)))
    } if wave_ids else {}
    # The queue dashboard is a read model. Do not load every object in every
    # active wave merely to render a handful of totals; a 10 TB wave may have
    # millions of rows. In-flight object detail is bounded by the Raiju pool.
    object_totals = {
        int(wave_id): {
            "total_files": int(total_files or 0),
            "restored_files": int(restored_files or 0),
            "transferred_files": int(transferred_files or 0),
            "total_bytes": int(total_bytes or 0),
            "restored_bytes": int(restored_bytes or 0),
            "transferred_bytes": int(transferred_bytes or 0),
            "elapsed_seconds": int(elapsed or 0),
            "transfer_started_at": transfer_started_at,
        }
        for wave_id, total_files, restored_files, transferred_files, total_bytes, restored_bytes, transferred_bytes, elapsed, transfer_started_at in session.execute(
            select(
                ObjectRecord.wave_id,
                func.count(ObjectRecord.id),
                func.coalesce(func.sum(case((ObjectRecord.state.in_([
                    ObjectState.RESTORED, ObjectState.TRANSFERRING,
                    ObjectState.TRANSFERRED, ObjectState.VERIFIED,
                ]), 1), else_=0)), 0),
                func.coalesce(func.sum(case((ObjectRecord.state.in_([
                    ObjectState.TRANSFERRED, ObjectState.VERIFIED,
                ]), 1), else_=0)), 0),
                func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
                func.coalesce(func.sum(case((ObjectRecord.state.in_([
                    ObjectState.RESTORED, ObjectState.TRANSFERRING,
                    ObjectState.TRANSFERRED, ObjectState.VERIFIED,
                ]), ObjectRecord.size_bytes), else_=0)), 0),
                func.coalesce(func.sum(case((ObjectRecord.state.in_([
                    ObjectState.TRANSFERRED, ObjectState.VERIFIED,
                ]), ObjectRecord.size_bytes), else_=0)), 0),
                func.coalesce(func.sum(ObjectRecord.transfer_elapsed_seconds), 0),
                func.min(ObjectRecord.transfer_started_at).filter(
                    ObjectRecord.state == ObjectState.TRANSFERRING
                ),
            ).where(ObjectRecord.wave_id.in_(wave_ids)).group_by(ObjectRecord.wave_id)
        )
    } if wave_ids else {}
    in_flight_by_wave: dict[int, list[ObjectRecord]] = {}
    if wave_ids:
        for obj in session.scalars(
            select(ObjectRecord).where(
                ObjectRecord.wave_id.in_(wave_ids),
                ObjectRecord.state == ObjectState.TRANSFERRING,
            ).order_by(ObjectRecord.wave_id, ObjectRecord.id)
        ):
            in_flight_by_wave.setdefault(int(obj.wave_id), []).append(obj)
    events_by_wave: dict[int, list[Event]] = {}
    if wave_ids:
        for event in session.scalars(select(Event).where(
            Event.wave_id.in_(wave_ids)
        ).order_by(Event.wave_id, Event.created_at, Event.id)):
            events_by_wave.setdefault(int(event.wave_id), []).append(event)
    waves = []
    for wave_id in wave_ids:
        task = by_wave.get(wave_id)
        wave = wave_models.get(wave_id) or (task.wave if task else None)
        if wave is None:
            continue
        lane = lane_by_wave.get(wave_id, {})
        totals = object_totals.get(wave.id, {})
        in_flight = in_flight_by_wave.get(wave.id, [])
        active = bool(lane.get("states", {}).get(TransferQueueState.LEASED))
        restore = restore_queue_details(wave, task, now, session=session) if task else {
            **restore_timing(session, wave.id),
            "batch_job_id": wave.batch_job_id, "batch_status": wave.batch_job_status,
            "last_poll_at": wave.last_poll_at, "poll_count": int(wave.poll_count or 0),
            "next_attempt_at": None, "waiting_seconds": 0, "last_error": None,
            "earliest_expiry_at": lane.get("earliest_expiry_at"),
        }
        # Task state describes the worker lease (READY/RUNNING); it is not the
        # lifecycle state of the wave.  Keep both in the API so a queued poll
        # cannot visually downgrade a submitted restore from RESTORING to
        # READY in the operator console.
        if active:
            operational_state = "RESTORE + TRANSFER" if wave.status == "RESTORING" else "TRANSFER DRAINING"
        elif wave.status == "RESTORE_REQUESTED":
            operational_state = "RESTORE REQUESTED"
        elif wave.status == "RESTORE_REQUEST_ACCEPTED":
            operational_state = "RESTORE ACCEPTED"
        elif wave.status == "RESTORE_PERMISSION_VALIDATED":
            operational_state = "RESTORE PERMISSION VALIDATED"
        elif wave.status == "RESTORING":
            operational_state = "RESTORING"
        elif wave.status == "RESTORE_SCHEDULED":
            operational_state = "RESTORE SCHEDULED"
        elif wave.status == "RESTORED":
            operational_state = "TRANSFER DRAINING"
        elif wave.status == "RESTORE_REAPPROVAL_REQUIRED":
            operational_state = "RESTORE REAPPROVAL REQUIRED"
        elif wave.status == "FAILED":
            operational_state = "RESTORE REQUEST FAILED"
        else:
            operational_state = wave.status
        if operational_state in {"RESTORE + TRANSFER", "TRANSFER DRAINING"}:
            state_since = totals.get("transfer_started_at") or lane.get("available_at") or restore.get("first_available_at")
        elif operational_state in {"RESTORE REQUESTED", "RESTORE ACCEPTED", "RESTORING"}:
            state_since = restore.get("requested_at") or wave.restore_observed_at or (task.created_at if task else None)
        elif operational_state == "RESTORE SCHEDULED":
            state_since = wave.created_at
        elif operational_state == "RESTORE REAPPROVAL REQUIRED":
            state_since = wave.restore_reapproval_detected_at or restore.get("requested_at")
        else:
            state_since = (task.created_at if task else None) or wave.created_at
        if state_since and state_since.tzinfo is None:
            state_since = state_since.replace(tzinfo=timezone.utc)
        state_elapsed_seconds = max(0, int((now - state_since).total_seconds())) if state_since else None
        workers = []
        capacity = RAIJU_MIN_WORKERS
        for slot in range(capacity):
            obj = in_flight[slot] if slot < len(in_flight) else None
            workers.append({
                "slot": slot + 1,
                "state": "TRANSFERRING" if obj else "IDLE",
                "object_key": obj.object_key if obj else None,
                "progress_bytes": int(obj.transfer_progress_bytes or 0) if obj else 0,
                "total_bytes": int(obj.size_bytes) if obj else 0,
                "rate_mbps": round(float(obj.transfer_rate_mbps or 0), 2) if obj else 0,
                "elapsed_seconds": int(float(obj.transfer_elapsed_seconds or 0)) if obj else 0,
            })
        waves.append({
            "wave_id": wave.id, "wave_name": wave.name, "source_id": wave.source_id, "source_name": wave.source.name,
            "status": wave.status,
            "operational_state": operational_state,
            "operational_state_since": state_since,
            "operational_state_elapsed_seconds": state_elapsed_seconds,
            "task_kind": "TRANSFER_CONTINUOUS" if lane and active else (task.kind if task else "TRANSFER_CONTINUOUS"),
            "task_state": (TaskState.RUNNING if active else (task.state if task else TaskState.READY)),
            "available_at": lane.get("available_at") or (task.available_at if task else wave.planned_transfer_start_at) or now,
            "active": active,
            # Batch data comes from durable local records only.  It makes the
            # wait explainable without turning dashboard refreshes into AWS API
            # calls (and therefore without adding request cost).
            "restore": restore,
            "restored_files": totals.get("restored_files", 0),
            "transferred_files": totals.get("transferred_files", 0), "total_files": totals.get("total_files", 0),
            "restored_bytes": totals.get("restored_bytes", 0),
            "transferred_bytes": totals.get("transferred_bytes", 0),
            "total_bytes": totals.get("total_bytes", 0),
            "state_history": wave_state_history(
                events_by_wave.get(int(wave.id), []), operational_state, state_since, now
            ),
            "elapsed_seconds": totals.get("elapsed_seconds", 0), "workers": workers if active else [],
            "continuous_lane": lane,
        })
    waves.sort(key=lambda item: (not item["active"], item["available_at"], item["wave_id"]))
    # A dynamic horizon deliberately keeps one locally mutable look-ahead
    # wave without a durable AWS task. Show it explicitly so operators do not
    # mistake it for a missing queue entry.
    queued_ids = set(by_wave) | set(lane_by_wave)
    planned = []
    for wave, source in session.execute(
        select(Wave, Source).join(Source).where(
            Wave.planner_mode.in_(["DYNAMIC", "IMPORT_PIPELINE"]),
            Wave.status == "RESTORE_SCHEDULED",
            Source.archived_at.is_(None), source_scope,
        ).order_by(Wave.pipeline_run_id, Wave.id)
    ):
        if wave.id in queued_ids:
            continue
        planned_state_since = wave.created_at
        if planned_state_since.tzinfo is None:
            planned_state_since = planned_state_since.replace(tzinfo=timezone.utc)
        planned.append({
            "wave_id": wave.id, "wave_name": wave.name, "source_id": source.id,
            "source_name": source.name, "planned_restore_at": wave.planned_restore_at,
            "planned_transfer_start_at": wave.planned_transfer_start_at,
            "operational_state": "RESTORE SCHEDULED",
            "operational_state_since": planned_state_since,
            "operational_state_elapsed_seconds": max(0, int((now - planned_state_since).total_seconds())),
        })
    lane_totals = {
        "items": 0,
        "bytes": 0,
        "available_items": 0,
        "available_bytes": 0,
        "leased_items": 0,
        "leased_bytes": 0,
        "retry_items": 0,
        "retry_bytes": 0,
        "failed_items": 0,
        "failed_bytes": 0,
        "earliest_expiry_at": None,
    }
    for lane in lane_by_wave.values():
        lane_totals["items"] += int(lane.get("items") or 0)
        lane_totals["bytes"] += int(lane.get("bytes") or 0)
        states = lane.get("states") or {}
        state_bytes = lane.get("state_bytes") or {}
        lane_totals["available_items"] += int(states.get(TransferQueueState.AVAILABLE.value, 0)) + int(states.get(TransferQueueState.READY.value, 0))
        lane_totals["available_bytes"] += int(state_bytes.get(TransferQueueState.AVAILABLE.value, 0)) + int(state_bytes.get(TransferQueueState.READY.value, 0))
        lane_totals["leased_items"] += int(states.get(TransferQueueState.LEASED.value, 0))
        lane_totals["leased_bytes"] += int(state_bytes.get(TransferQueueState.LEASED.value, 0))
        lane_totals["retry_items"] += int(states.get(TransferQueueState.RETRY_WAIT.value, 0)) + int(states.get(TransferQueueState.MULTIPART_RESUME.value, 0))
        lane_totals["retry_bytes"] += int(state_bytes.get(TransferQueueState.RETRY_WAIT.value, 0)) + int(state_bytes.get(TransferQueueState.MULTIPART_RESUME.value, 0))
        lane_totals["failed_items"] += int(states.get(TransferQueueState.FAILED.value, 0))
        lane_totals["failed_bytes"] += int(state_bytes.get(TransferQueueState.FAILED.value, 0))
        expiry = lane.get("earliest_expiry_at")
        if expiry and (lane_totals["earliest_expiry_at"] is None or expiry < lane_totals["earliest_expiry_at"]):
            lane_totals["earliest_expiry_at"] = expiry
    priority_rows = list(session.execute(
        select(TransferQueueItem.priority_band, func.count(TransferQueueItem.id)).join(
            Source, Source.id == TransferQueueItem.source_id
        ).where(
            TransferQueueItem.state.in_([
                TransferQueueState.AVAILABLE, TransferQueueState.READY,
                TransferQueueState.LEASED, TransferQueueState.RETRY_WAIT,
                TransferQueueState.MULTIPART_RESUME,
            ]), source_scope
        ).group_by(TransferQueueItem.priority_band)
    ))
    lane_totals["priority_bands"] = {str(band): int(count or 0) for band, count in priority_rows}
    # A handoff is a durable reservation, not merely a transient event. Show
    # it in the read model so operators can distinguish "critical work is
    # waiting" from "critical work already owns the next safe Raiju slot".
    lane_totals["handoff_reservations"] = int(session.scalar(
        select(func.count(TransferQueueItem.id)).join(
            Source, Source.id == TransferQueueItem.source_id
        ).where(
            TransferQueueItem.state == TransferQueueState.LEASED,
            TransferQueueItem.preemption_successor_item_id.is_not(None),
            source_scope,
        )
    ) or 0)
    # The continuous lane is independent from a wave.  Its live operators
    # therefore need one source/wave-neutral view of the objects currently
    # occupying Raiju capacity, rather than the old "active wave owns the
    # workers" presentation.  Queue items are the durable ownership record;
    # ObjectRecord provides the bounded progress snapshot for the browser.
    active_raiju_rows = list(session.execute(
        select(TransferQueueItem, ObjectRecord, Wave, Source)
        .join(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
        .join(Wave, Wave.id == TransferQueueItem.wave_id)
        .join(Source, Source.id == TransferQueueItem.source_id)
        .where(
            TransferQueueItem.state == TransferQueueState.LEASED,
            ObjectRecord.state == ObjectState.TRANSFERRING,
            Wave.status != "PAUSED",
            Source.archived_at.is_(None), source_scope,
        )
        .order_by(Source.id, TransferQueueItem.last_dispatched_at, TransferQueueItem.id)
    ))
    stalled_cutoff = now - timedelta(minutes=10)
    stalled_rows = list(session.execute(
        select(TransferQueueItem, ObjectRecord, Wave, Source)
        .join(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
        .join(Wave, Wave.id == TransferQueueItem.wave_id)
        .join(Source, Source.id == TransferQueueItem.source_id)
        .where(
            TransferQueueItem.state == TransferQueueState.LEASED,
            ObjectRecord.state == ObjectState.TRANSFERRING,
            ObjectRecord.transfer_progress_at.is_not(None),
            ObjectRecord.transfer_progress_at < stalled_cutoff,
            Wave.status != "PAUSED",
            Source.archived_at.is_(None), source_scope,
        )
        .order_by(ObjectRecord.transfer_progress_at, TransferQueueItem.id)
        .limit(20)
    ))
    stalled_ids = {item.id for item, *_ in stalled_rows}
    def stalled_seconds(obj: ObjectRecord) -> int:
        progress_at = obj.transfer_progress_at
        if not progress_at:
            return 0
        if progress_at.tzinfo is None:
            progress_at = progress_at.replace(tzinfo=timezone.utc)
        return max(0, int((now - progress_at).total_seconds()))
    lane_totals["stalled_items"] = len(stalled_rows)
    lane_totals["stalled"] = [{
        "item_id": item.id, "source_id": source.id, "source_name": source.name,
        "wave_id": wave.id, "wave_name": wave.name, "object_key": obj.object_key,
        "progress_bytes": int(obj.transfer_progress_bytes or 0),
        "total_bytes": int(obj.size_bytes or item.size_bytes or 0),
        "stalled_seconds": stalled_seconds(obj),
        "lease_expires_at": item.lease_expires_at,
    } for item, obj, wave, source in stalled_rows]
    lane_totals["workers"] = [{
        # Slot assignment is ephemeral while a transfer executor is alive.
        # Expose a stable display order for this snapshot without claiming it
        # is a durable worker identity; completed segments retain the true
        # historical worker_slot for the flight board and reports.
        "slot": index,
        "state": "TRANSFERRING",
        "source_id": source.id,
        "source_name": source.name,
        "wave_id": wave.id,
        "wave_name": wave.name,
        "object_key": obj.object_key,
        "progress_bytes": int(obj.transfer_progress_bytes or 0),
        "total_bytes": int(obj.size_bytes or item.size_bytes or 0),
        "rate_mbps": round(float(obj.transfer_rate_mbps or 0), 2),
        "elapsed_seconds": int(float(obj.transfer_elapsed_seconds or 0)),
        "priority_band": item.priority_band,
        "restore_expires_at": item.restore_expires_at,
        "stalled": item.id in stalled_ids,
    } for index, (item, obj, wave, source) in enumerate(active_raiju_rows, start=1)]
    lane_totals["activity_basis"] = "WALL_CLOCK"
    # local test backend CONTROL finishes the physical database operation in milliseconds
    # while the durable segment carries the effective lane interval.  A normal
    # browser refresh can therefore miss every wall-clock thread. For a
    # use_observed_timeline source, render the Raijus whose persisted segments contain
    # the source's current effective instant; that is the truthful operational
    # view of an accelerated execution.
    # A lease is a crash-safe ownership fence, not proof that bytes are being
    # copied at this exact instant.  Keep those concepts distinct in the UI:
    # only TRANSFERRING objects occupy a displayed Raiju.  A lease paired with
    # a delivered object is shown as reconciliation work until the next Raiju
    # loop finalizes it after an interruption.
    lane_totals["active_items"] = len(lane_totals["workers"])
    reconciliation_items, reconciliation_bytes = session.execute(
        select(
            func.count(TransferQueueItem.id),
            func.coalesce(func.sum(TransferQueueItem.size_bytes), 0),
        )
        .join(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
        .join(Source, Source.id == TransferQueueItem.source_id)
        .where(
            TransferQueueItem.state == TransferQueueState.LEASED,
            ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]),
            source_scope,
        )
    ).one()
    lane_totals["reconciliation_items"] = int(reconciliation_items or 0)
    lane_totals["reconciliation_bytes"] = int(reconciliation_bytes or 0)
    lane_totals["active_bytes"] = sum(
        int(worker.get("total_bytes") or 0) for worker in lane_totals["workers"]
    )
    lane_totals["reserved_items"] = max(
        0, int(lane_totals["leased_items"]) - lane_totals["active_items"] - lane_totals["reconciliation_items"]
    )
    lane_totals["reserved_bytes"] = max(
        0,
        int(lane_totals["leased_bytes"])
        - lane_totals["active_bytes"]
        - lane_totals["reconciliation_bytes"],
    )
    lane_totals["worker_capacity"] = max(
        RAIJU_MIN_WORKERS,
        len(lane_totals["workers"]),
    )
    # The queue screen must explain what Raikou will do next without causing
    # another AWS call.  This is a read of the durable lane after the most
    # recent priority refresh performed by governance/dispatch.
    next_item = session.scalar(
        select(TransferQueueItem)
        .join(Wave, Wave.id == TransferQueueItem.wave_id)
        .join(Source, Source.id == TransferQueueItem.source_id)
        .where(
            TransferQueueItem.state.in_([
                TransferQueueState.READY,
                TransferQueueState.RETRY_WAIT,
                TransferQueueState.MULTIPART_RESUME,
            ]),
            or_(TransferQueueItem.retry_at.is_(None), TransferQueueItem.retry_at <= now),
            Wave.status != "PAUSED",
            Source.archived_at.is_(None), source_scope,
        )
        .order_by(
            TransferQueueItem.priority_score.desc(),
            TransferQueueItem.restore_expires_at.is_(None),
            TransferQueueItem.restore_expires_at,
            TransferQueueItem.available_at,
            TransferQueueItem.id,
        )
        .limit(1)
    )
    if next_item:
        next_wave = session.get(Wave, next_item.wave_id)
        next_source = session.get(Source, next_item.source_id)
        lane_totals["next_decision"] = {
            "state": "READY_FOR_DISPATCH",
            "item_id": next_item.id,
            "source_id": next_item.source_id,
            "source_name": next_source.name if next_source else None,
            "wave_id": next_item.wave_id,
            "wave_name": next_wave.name if next_wave else None,
            "priority_score": int(next_item.priority_score or 0),
            "priority_band": next_item.priority_band,
            "reason": next_item.decision_reason,
            "size_bytes": int(next_item.size_bytes or 0),
            "restore_expires_at": next_item.restore_expires_at,
            "predicted_transfer_seconds": round(float(next_item.predicted_transfer_seconds or 0), 2),
        }
        try:
            next_details = json.loads(next_item.priority_details_json or "{}")
        except (TypeError, ValueError):
            next_details = {}
        lane_totals["next_decision"]["last_transfer_error"] = (
            next_details.get("last_transfer_error")
            if isinstance(next_details, dict) else None
        )
    else:
        lane_totals["next_decision"] = {"state": "NO_ELIGIBLE_ITEM"}
    oldest_available_at = session.scalar(select(func.min(TransferQueueItem.available_at)).join(
        Source, Source.id == TransferQueueItem.source_id
    ).where(
        TransferQueueItem.state.in_([
        TransferQueueState.AVAILABLE, TransferQueueState.READY,
        TransferQueueState.RETRY_WAIT, TransferQueueState.MULTIPART_RESUME,
    ]), source_scope))
    if oldest_available_at and oldest_available_at.tzinfo is None:
        oldest_available_at = oldest_available_at.replace(tzinfo=timezone.utc)
    lane_totals["oldest_wait_seconds"] = max(0, int((now - oldest_available_at).total_seconds())) if oldest_available_at else 0
    restore_schedule = {
        "planned": len(planned),
        "submitted_or_polling": sum(1 for task in tasks if task.kind in {"SUBMIT_BATCH_RESTORE", "POLL_RESTORE"}),
        "restore_slots_active": sum(1 for wave in waves if wave["status"] in {"RESTORING", "RESTORE_DRAINING"}),
    }
    # A zero transfer rate is not enough context for an operator.  Keep the
    # diagnosis local and deterministic: dashboard reads must never trigger an
    # AWS request merely to explain an idle lane.
    if lane_totals["leased_items"]:
        idle_reason = {"state": "BUSY", "message": "Raiju is processing leased objects in the continuous lane."}
    elif lane_totals["available_items"]:
        idle_reason = {
            "state": "DISPATCH_PENDING",
            "message": "Restored objects are eligible; Raikou will dispatch the next durable batch.",
        }
    elif lane_totals["retry_items"]:
        idle_reason = {
            "state": "RETRY_WAIT",
            "message": "No immediately eligible object; transfer items are waiting for their retry time or multipart resume.",
        }
    elif restore_schedule["submitted_or_polling"]:
        idle_reason = {
            "state": "AWAITING_RESTORE",
            "message": "No restored object is currently eligible; active waves are still awaiting restore availability.",
        }
    elif restore_schedule["planned"]:
        idle_reason = {
            "state": "PLANNED_RESTORE",
            "message": "No transfer backlog yet; Raikou is retaining a planned restore horizon.",
        }
    else:
        idle_reason = {"state": "EMPTY", "message": "The continuous lane has no eligible object or planned restore work."}
    lane_totals["idle_diagnosis"] = idle_reason
    # Compact, durable evidence for the lane-drain view.  These are recent
    # Raikou decisions, not a misleading per-browser-refresh approximation of
    # an instantaneous Raiju thread.
    recent_batches = list(session.scalars(select(TransferDispatchBatch)
        .join(Source, Source.id == TransferDispatchBatch.source_id)
        .where(Source.archived_at.is_(None), source_scope)
        .order_by(TransferDispatchBatch.started_at.desc()).limit(8)))
    lane_totals["recent_dispatches"] = [{
        "at": batch.started_at, "source_id": batch.source_id, "wave_id": batch.wave_id,
        "priority_band": batch.priority_band, "priority_score": int(batch.priority_score or 0),
        "items": int(batch.object_count or 0), "bytes": int(batch.bytes_planned or 0),
        "worker_target": int(batch.worker_target or 0), "state": batch.state,
        "reason": batch.reason,
    } for batch in recent_batches]
    autoscale_states = list(session.scalars(select(TransferAutoscaleState)
        .join(Source, Source.id == TransferAutoscaleState.source_id)
        .where(Source.archived_at.is_(None), source_scope)
        .order_by(TransferAutoscaleState.updated_at.desc())))
    configured_mbps = float(runtime_settings(session).max_throughput_mbps or 0)
    def autoscale_sample_count(raw: str | None) -> int:
        try:
            values = json.loads(raw or "[]")
        except (TypeError, ValueError):
            return 0
        return len(values) if isinstance(values, list) else 0

    effective_ceiling_by_source: dict[int, float] = {}
    for state in autoscale_states:
        recent_samples = list(session.scalars(
            select(TransferLaneMeasurement.aggregate_mbps).where(
                TransferLaneMeasurement.source_id == state.source_id,
                TransferLaneMeasurement.observed_at >= now - timedelta(hours=6),
                TransferLaneMeasurement.aggregate_mbps > 0,
            # At the 20-second controller cadence, 1,080 samples span the
            # complete six-hour observation window.
            ).order_by(TransferLaneMeasurement.observed_at.desc()).limit(1080)
        ))
        if recent_samples:
            ordered = sorted(float(value) for value in recent_samples)
            effective_ceiling_by_source[state.source_id] = ordered[
                min(len(ordered) - 1, math.ceil(len(ordered) * .95) - 1)
            ]
    lane_totals["autoscale"] = [{
        "source_id": state.source_id,
        "approved_workers": int(state.approved_workers or 0),
        "target_workers": int(state.target_workers or 0),
        "active_workers": int(state.active_workers or 0),
        "effective_worker_cap": int(state.effective_worker_cap or 0),
        "observed_lane_mbps": round(float(state.observed_lane_mbps or 0), 2),
        "effective_observed_ceiling_mbps": round(
            effective_ceiling_by_source.get(state.source_id, 0.0), 2
        ),
        "decision_ceiling_mbps": round(float(state.decision_ceiling_mbps or configured_mbps), 2),
        "baseline_noise_mbps": round(float(state.baseline_noise_mbps or 0), 2),
        "baseline_samples": autoscale_sample_count(state.sample_history_json),
        "experiment_samples": autoscale_sample_count(state.experiment_samples_json),
        "configured_limit_mbps": round(configured_mbps, 2),
        "configured_utilization_percent": round(
            100 * float(state.observed_lane_mbps or 0) / configured_mbps, 2
        ) if configured_mbps > 0 else None,
        "marginal_gain_mbps": round(float(state.marginal_gain_mbps or 0), 2),
        "growth_blocked": bool(state.growth_blocked),
        "capacity_reason": state.capacity_reason,
        "decision_reason": state.decision_reason,
        "observed_at": state.observed_at,
        "sample_at": state.sample_at,
        "updated_at": state.updated_at,
        "sample_age_seconds": (
            max(0, int((now - utc_timestamp(state.observed_at)).total_seconds()))
            if state.observed_at else None
        ),
    } for state in autoscale_states]
    runtime_control = session.get(RuntimeLaneControlState, 1)
    lane_totals["runtime_control"] = ({
        "scope": "RUNTIME",
        "approved_workers": int(runtime_control.approved_workers or 0),
        "target_workers": int(runtime_control.target_workers or 0),
        "active_workers": int(runtime_control.active_workers or 0),
        "effective_worker_cap": int(runtime_control.effective_worker_cap or 0),
        "observed_lane_mbps": round(float(runtime_control.observed_lane_mbps or 0), 2),
        "decision_ceiling_mbps": round(float(runtime_control.decision_ceiling_mbps or configured_mbps), 2),
        "baseline_samples": autoscale_sample_count(runtime_control.sample_history_json),
        "experiment_samples": autoscale_sample_count(runtime_control.experiment_samples_json),
        "growth_blocked": bool(runtime_control.growth_blocked),
        "capacity_reason": runtime_control.capacity_reason,
        "decision_reason": runtime_control.decision_reason,
        "observed_at": runtime_control.observed_at,
        "updated_at": runtime_control.updated_at,
    } if runtime_control else None)
    lane_totals["restore_admission"] = [{
        "project_id": state.migration_project_id, "active_slots": int(state.active_slots or 0),
        "admitted_slots": int(state.admitted_slots or 0), "queued_demand": int(state.queued_demand or 0),
        "reason": state.decision_reason, "updated_at": state.updated_at,
    } for state in session.scalars(select(ProjectRestoreAdmissionState).order_by(
        ProjectRestoreAdmissionState.migration_project_id))]
    observed_rates = [float(batch.observed_lane_mbps or 0) for batch in recent_batches
                      if float(batch.observed_lane_mbps or 0) > 0]
    active_snapshot_mbps = sum(float(worker.get("rate_mbps") or 0) for worker in lane_totals["workers"])
    if active_snapshot_mbps > 0:
        lane_totals["reference_mbps"] = round(
            min(active_snapshot_mbps, configured_mbps) if configured_mbps > 0 else active_snapshot_mbps,
            2,
        )
        lane_totals["reference_mbps_basis"] = "ACTIVE_SNAPSHOT"
    elif observed_rates:
        lane_totals["reference_mbps"] = round(sum(observed_rates) / len(observed_rates), 2)
        lane_totals["reference_mbps_basis"] = "RECENT_DISPATCH_AVERAGE"
    else:
        lane_totals["reference_mbps"] = configured_mbps
        lane_totals["reference_mbps_basis"] = "CONFIGURED_LIMIT"
    reference_bytes_per_second = lane_totals["reference_mbps"] * 125_000
    lane_totals["backlog_eta_seconds"] = round(
        lane_totals["bytes"] / reference_bytes_per_second, 2
    ) if reference_bytes_per_second > 0 else None
    settings = runtime_settings(session)
    global_active = int(lane_totals["active_items"] or 0)
    global_state = "RUNNING"
    if settings.continuous_transfer_drain_requested:
        global_state = "DRAINING" if global_active else "DRAINED"
    project_controls = {}
    project_ids = set(session.scalars(select(Source.migration_project_id).where(
        source_scope, Source.migration_project_id.is_not(None)
    )))
    for scoped_project_id in project_ids:
        scoped_project = session.get(MigrationProject, scoped_project_id)
        if scoped_project is None:
            continue
        active = int(session.scalar(select(func.count(TransferQueueItem.id)).where(
            TransferQueueItem.project_id == scoped_project_id,
            TransferQueueItem.state == TransferQueueState.LEASED,
        )) or 0)
        state = "DRAINING" if scoped_project.continuous_transfer_drain_requested and active else (
            "DRAINED" if scoped_project.continuous_transfer_drain_requested else "RUNNING"
        )
        project_controls[str(scoped_project_id)] = {
            "state": state, "active_items": active,
            "requested_at": scoped_project.continuous_transfer_drain_requested_at,
            "completed_at": scoped_project.continuous_transfer_drain_completed_at,
            "blocked_by_global": bool(settings.continuous_transfer_drain_requested),
        }
    source_controls = {}
    for source_id, source in session.execute(select(Source.id, Source).where(source_scope)):
        active = int(session.scalar(select(func.count(TransferQueueItem.id)).where(
            TransferQueueItem.source_id == source_id,
            TransferQueueItem.state == TransferQueueState.LEASED,
        )) or 0)
        failed = int(session.scalar(select(func.count(TransferQueueItem.id)).where(
            TransferQueueItem.source_id == source_id,
            TransferQueueItem.state == TransferQueueState.FAILED,
        )) or 0)
        state = "RUNNING"
        if source.continuous_transfer_drain_requested:
            state = "DRAINING" if active else "DRAINED"
        source_controls[str(source_id)] = {
            "state": state, "active_items": active, "failed_items": failed,
            "requested_at": source.continuous_transfer_drain_requested_at,
            "completed_at": source.continuous_transfer_drain_completed_at,
            "blocked_by_global": bool(settings.continuous_transfer_drain_requested),
            "blocked_by_project": bool(source.migration_project_id and session.get(
                MigrationProject, source.migration_project_id
            ).continuous_transfer_drain_requested),
        }
    return {
        "project_id": project.id if project else None,
        "project_name": project.name if project else None,
        "waves": waves,
        "planned_lookahead": planned,
        "restore_schedule": restore_schedule,
        "continuous_lane": lane_totals,
        "transfer_controls": {"global": {
            "state": global_state, "active_items": global_active,
            "failed_items": int(lane_totals["failed_items"] or 0),
            "requested_at": settings.continuous_transfer_drain_requested_at,
            "completed_at": settings.continuous_transfer_drain_completed_at,
        }, "projects": project_controls, "sources": source_controls},
        "generated_at": now,
    }


@app.get("/api/flight-board/availability")
def flight_board_availability(source_id: int | None = Query(default=None, ge=1),
                              session: Session = Depends(get_session)) -> dict:
    """Cheap indicator for the queued source's dynamic flight board only."""
    filters = [Wave.planner_mode.in_(["DYNAMIC", "IMPORT_PIPELINE"])]
    if source_id is not None:
        filters.append(Wave.source_id == source_id)
    dynamic_waves = session.scalar(select(func.count(Wave.id)).where(*filters)) or 0
    return {"available": bool(dynamic_waves), "waves": int(dynamic_waves), "source_id": source_id}


@app.get("/api/flight-board")
def flight_board(source_id: int | None = Query(default=None, ge=1),
                 run_id: int | None = Query(default=None, ge=1),
                 # Keep a plain None default here.  Besides FastAPI requests,
                 # the read model is invoked directly by operational tests and
                 # internal callers; a Query(...) default would otherwise leak
                 # into those calls as a truthy pseudo project id.
                 project_id: int | None = None,
                 session: Session = Depends(get_session)) -> dict:
    """Return local-only phases for one source, run, or migration project."""
    now = utcnow()
    if project_id is not None and (source_id is not None or run_id is not None):
        raise HTTPException(status_code=422, detail="Project timeline cannot be combined with source_id or run_id")
    filters = [Wave.planner_mode.in_(["DYNAMIC", "IMPORT_PIPELINE"])]
    source_name = None
    if source_id is not None:
        source_name = source_or_404(session, source_id).name
        filters.append(Wave.source_id == source_id)
    if run_id is not None:
        filters.append(Wave.pipeline_run_id == run_id)
    if project_id is not None:
        project = migration_project_or_404(session, project_id)
        source_name = project.name
        filters.append(Source.migration_project_id == project.id)
    rows = list(session.execute(
        select(Wave, Source).join(Source).where(*filters)
        .order_by(Wave.planned_transfer_start_at.nulls_last(), Wave.id).limit(500)
    ))
    wave_ids = [wave.id for wave, _source in rows]
    if not wave_ids:
        return {"waves": [], "generated_at": now, "truncated": False, "source_id": source_id,
                "project_id": project_id, "source_name": source_name}
    # The board is an observability read model.  Replanning a pipeline here
    # used to make opening the modal compete with the workers and could turn
    # a simple visualization into a slow, mutating operation.  Raikou owns
    # lifecycle refreshes; the persisted waves below remain the authoritative
    # snapshot for this request.
    object_times = {
        wave_id: {"restore_requested_at": requested, "first_available_at": first_available,
                  "total_objects": int(total_objects or 0),
                  "restored_objects": int(restored_objects or 0),
                  "transferred_objects": int(transferred_objects or 0),
                  # max(restored_at) is only the latest object observed so far.
                  # It becomes the wave's completion milestone exclusively
                  # when every object has restore evidence.
                  "last_available_at": (
                      last_observed_available
                      if int(restored_objects or 0) == int(total_objects or 0) and int(total_objects or 0) > 0
                      else None
                  ),
                  "transfer_started_at": transfer_started,
                  # max(transferred_at) is only the latest completed object.
                  # It is the wave milestone only when every object completed.
                  "transfer_completed_at": (
                      transfer_completed
                      if int(transferred_objects or 0) == int(total_objects or 0) and int(total_objects or 0) > 0
                      else None
                  ),
                  # Only a temporary copy that still needs a transfer belongs
                  # in the wave-level expiry warning.
                  "nearest_pending_expiry_at": nearest_pending_expiry}
        for (wave_id, requested, first_available, last_observed_available,
             restored_objects, total_objects, transfer_started, transfer_completed,
             transferred_objects, nearest_pending_expiry) in session.execute(
            select(ObjectRecord.wave_id, func.min(ObjectRecord.restore_requested_at),
                   func.min(ObjectRecord.restored_at), func.max(ObjectRecord.restored_at),
                   func.count(ObjectRecord.restored_at), func.count(ObjectRecord.id),
                   func.min(ObjectRecord.transfer_started_at), func.max(ObjectRecord.transferred_at),
                   func.count(ObjectRecord.transferred_at),
                   func.min(case(
                       (ObjectRecord.transferred_at.is_(None), ObjectRecord.restore_expires_at),
                       else_=None,
                   )))
            .where(ObjectRecord.wave_id.in_(wave_ids)).group_by(ObjectRecord.wave_id)
        )
    }
    latest_tasks: dict[int, Task] = {}
    for task in session.scalars(select(Task).where(Task.wave_id.in_(wave_ids)).order_by(Task.wave_id, Task.id.desc())):
        latest_tasks.setdefault(task.wave_id, task)
    # A reapproval retains historical evidence from the previous paid
    # restore.  The latest RestoreAttempt marks the boundary of the retry
    # generation rendered by this operational board.
    latest_restore_attempts: dict[int, RestoreAttempt] = {}
    restore_attempt_counts: dict[int, int] = {}
    for attempt in session.scalars(select(RestoreAttempt).where(
        RestoreAttempt.wave_id.in_(wave_ids)
    ).order_by(RestoreAttempt.wave_id, RestoreAttempt.created_at.desc(), RestoreAttempt.id.desc())):
        restore_attempt_counts[attempt.wave_id] = restore_attempt_counts.get(attempt.wave_id, 0) + 1
        latest_restore_attempts.setdefault(attempt.wave_id, attempt)
    # A segment is the durable transfer-lane evidence.  CONTROL test executions
    # created before the lane recorded the logical elapsed duration can have a
    # zero-width segment; the linked object still retains its measured logical
    # duration, which lets this read model faithfully recover the interval.
    segments_by_wave: dict[int, list[tuple[TransferLaneSegment, float]]] = {}
    for segment, elapsed_seconds in session.execute(
        select(TransferLaneSegment, ObjectRecord.transfer_elapsed_seconds)
        .join(TransferQueueItem, TransferQueueItem.id == TransferLaneSegment.queue_item_id)
        .outerjoin(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
        .where(TransferLaneSegment.wave_id.in_(wave_ids))
        .order_by(TransferLaneSegment.started_at, TransferLaneSegment.id)
    ):
        segments_by_wave.setdefault(segment.wave_id, []).append((segment, float(elapsed_seconds or 0)))
    # The board is an observability endpoint and must remain available while a
    # large test execution is busy.  In particular, do not perform one clock HTTP
    # call per wave: ``dict.setdefault`` evaluates its value argument before
    # deciding whether the key already exists.  One stalled provider emulator request
    # must not turn an otherwise local, durable timeline into a 500 response.
    def board_timestamp(value: datetime | None) -> datetime | None:
        """SQLite test rows are naive; API timestamps are always UTC-aware."""
        if value is not None and value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value

    def phase(kind: str, start: datetime | None, end: datetime | None, *, planned: bool = False,
              expected_seconds: int | None = None, elapsed_seconds: int | None = None,
              bytes_transferred: int = 0, object_count: int = 0,
              entry_reason: str | None = None, exit_reason: str | None = None,
              nearest_expiry_at: datetime | None = None) -> dict | None:
        start, end = board_timestamp(start), board_timestamp(end)
        if not start or not end or end <= start:
            return None
        return {
            "kind": kind, "start_at": start, "end_at": end, "planned": planned,
            "expected_seconds": expected_seconds,
            "bytes_transferred": bytes_transferred, "object_count": object_count,
            "entry_reason": entry_reason, "exit_reason": exit_reason,
            "nearest_expiry_at": nearest_expiry_at,
            "elapsed_seconds": max(0, int(elapsed_seconds)) if elapsed_seconds is not None
            else (0 if planned else max(0, int((end - start).total_seconds()))),
        }

    settings = runtime_settings(session)
    restore_hold_context: dict[int, dict] = {}
    run_ids = {int(wave.pipeline_run_id) for wave, _source in rows if wave.pipeline_run_id is not None}
    runs_by_id = {
        run.id: run for run in session.scalars(
            select(DynamicPipelineRun).where(DynamicPipelineRun.id.in_(run_ids))
        )
    } if run_ids else {}
    active_restore_statuses = {"RESTORE_REQUESTED", "RESTORE_REQUEST_ACCEPTED", "RESTORING"}
    maximum_buffer_seconds = max(
        float(settings.continuous_transfer_target_buffer_seconds or 0),
        float(settings.continuous_transfer_max_buffer_seconds or 0),
    )
    for run_id, run in runs_by_id.items():
        capacity = adaptive_restore_slot_limit(session, run, settings)
        occupied = int(session.scalar(select(func.count(Wave.id)).where(
            Wave.pipeline_run_id == run_id,
            Wave.status.in_(active_restore_statuses),
        )) or 0)
        # A scheduled wave with a durable submission task already owns a slot
        # even before its worker changes the wave status.
        submitted_scheduled = int(session.scalar(select(func.count(func.distinct(Wave.id))).join(
            Task, Task.wave_id == Wave.id
        ).where(
            Wave.pipeline_run_id == run_id,
            Wave.status == "RESTORE_SCHEDULED",
            Task.kind == "SUBMIT_BATCH_RESTORE",
            Task.state.in_([TaskState.READY, TaskState.RUNNING]),
        )) or 0)
        occupied += submitted_scheduled
        backlog_seconds = float(continuous_lane_backlog_seconds(session, run.source_id))
        restore_hold_context[run_id] = {
            "capacity": int(capacity),
            "occupied": occupied,
            "backlog_seconds": int(backlog_seconds),
            "maximum_buffer_seconds": int(maximum_buffer_seconds),
        }

    # Materialize every not-yet-submitted dynamic wave on the read-only board.
    # ``planned_restore_at`` remains the durable eligibility time owned by the
    # scheduler; it must not be overwritten merely to draw a chart.  For the
    # visualization, active restore windows form a small lane of projected
    # slot-release times.  Scheduled waves consume the earliest release in
    # creation order, so the gray queue is followed by an orange *forecast*
    # instead of disappearing when eligibility is already in the past.
    restore_projection_by_wave: dict[int, dict] = {}
    projection_groups: dict[tuple[str, int], list[tuple[Wave, Source]]] = {}
    for candidate_wave, candidate_source in rows:
        group_key = (
            ("run", int(candidate_wave.pipeline_run_id))
            if candidate_wave.pipeline_run_id is not None
            else ("source", int(candidate_source.id))
        )
        projection_groups.setdefault(group_key, []).append((candidate_wave, candidate_source))
    for group_rows in projection_groups.values():
        slot_releases: list[datetime] = []
        scheduled_rows: list[tuple[Wave, Source]] = []
        for candidate_wave, candidate_source in group_rows:
            candidate_times = object_times.get(candidate_wave.id, {})
            candidate_latest_attempt = latest_restore_attempts.get(candidate_wave.id)
            candidate_is_retry = restore_attempt_counts.get(candidate_wave.id, 0) > 1
            use_observed_timeline = False
            candidate_request = board_timestamp(
                candidate_wave.restore_observed_at
                if use_observed_timeline else candidate_times.get("restore_requested_at")
            )
            if candidate_wave.status == "RESTORE_SCHEDULED":
                # Reapproval is not a new AWS request.  Place it back in the
                # projected slot queue rather than drawing its old restore.
                candidate_request = None
            elif (candidate_is_retry and not use_observed_timeline
                  and candidate_wave.status in active_restore_statuses
                  and candidate_latest_attempt is not None):
                candidate_request = board_timestamp(candidate_latest_attempt.created_at)
            candidate_available = board_timestamp(
                candidate_wave.last_restore_available_at
                if use_observed_timeline else candidate_times.get("last_available_at")
            )
            candidate_now = board_timestamp(now)
            if candidate_request and not candidate_available and candidate_wave.status in active_restore_statuses:
                reference_end = candidate_request + timedelta(
                    seconds=restore_service_window_seconds(candidate_wave.restore_tier)
                )
                # An overdue real restore is still occupying its slot.  Its
                # exact release is unknown, therefore do not project a new
                # submission into the past.
                slot_releases.append(max(reference_end, candidate_now))
            elif candidate_request is None and candidate_wave.status == "RESTORE_SCHEDULED":
                scheduled_rows.append((candidate_wave, candidate_source))
        slot_releases.sort()
        scheduled_rows.sort(key=lambda item: (
            board_timestamp(item[0].created_at), item[0].id
        ))
        for candidate_wave, candidate_source in scheduled_rows:
            candidate_now = board_timestamp(now)
            eligible_at = board_timestamp(candidate_wave.planned_restore_at) or candidate_now
            materialized_at = board_timestamp(candidate_wave.created_at) or eligible_at
            if slot_releases:
                released_at = slot_releases.pop(0)
                projected_at = max(candidate_now, eligible_at, released_at)
                basis = "EARLIEST_ACTIVE_RESTORE_SLOT"
            else:
                projected_at = max(candidate_now, eligible_at)
                basis = "ELIGIBILITY"
            projected_end = projected_at + timedelta(
                seconds=restore_service_window_seconds(candidate_wave.restore_tier)
            )
            slot_releases.append(projected_end)
            slot_releases.sort()
            restore_projection_by_wave[candidate_wave.id] = {
                "materialized_at": materialized_at,
                "projected_at": projected_at,
                "basis": basis,
            }
    board_waves = []
    for wave, row_source in rows:
        row_source_name = row_source.name
        times = object_times.get(wave.id, {})
        total_objects = max(0, int(times.get("total_objects") or 0))
        restored_objects = min(total_objects, max(0, int(times.get("restored_objects") or 0)))
        transferred_objects = min(total_objects, max(0, int(times.get("transferred_objects") or 0)))
        # Each object has two durable units of work: availability after restore
        # and transfer completion. The board keeps their combined progress on
        # the observed orange restore bar as a compact, wave-level label.
        wave_progress = None
        if total_objects:
            percent = min(100, max(0, int(round(
                100 * (restored_objects + transferred_objects) / (2 * total_objects)
            ))))
            if transferred_objects >= total_objects:
                progress_phase = "Concluído"
            elif transferred_objects > 0 or restored_objects >= total_objects:
                progress_phase = "Transferindo"
            else:
                progress_phase = "Restaurando"
            wave_progress = {
                "percent": percent,
                "phase": progress_phase,
                "label": f"{percent}% {progress_phase}",
                "restored_objects": restored_objects,
                "transferred_objects": transferred_objects,
                "total_objects": total_objects,
            }
        use_observed_timeline = False
        latest_restore_attempt = latest_restore_attempts.get(wave.id)
        is_restore_retry = restore_attempt_counts.get(wave.id, 0) > 1
        request_at = board_timestamp(wave.restore_observed_at if use_observed_timeline else times.get("restore_requested_at"))
        first_available_at = board_timestamp(wave.first_restore_available_at if use_observed_timeline else times.get("first_available_at"))
        available_at = board_timestamp(wave.last_restore_available_at if use_observed_timeline else times.get("last_available_at"))
        transfer_started_at = board_timestamp(wave.transfer_observed_started_at if use_observed_timeline else times.get("transfer_started_at"))
        transfer_completed_at = board_timestamp(wave.transfer_observed_completed_at if use_observed_timeline else times.get("transfer_completed_at"))
        if wave.status == "RESTORE_SCHEDULED":
            # Old evidence remains in reports, but the current retry has not
            # yet reached AWS and must be shown only as scheduled work.
            request_at = first_available_at = available_at = None
            transfer_started_at = transfer_completed_at = None
        elif (is_restore_retry and not use_observed_timeline and wave.status in active_restore_statuses
              and latest_restore_attempt is not None):
            # Use the new Batch attempt, never the first historical request.
            request_at = board_timestamp(latest_restore_attempt.created_at)
            first_available_at = available_at = None
            transfer_started_at = transfer_completed_at = None
        if (is_restore_retry or wave.status == "RESTORE_SCHEDULED") and wave_progress and transferred_objects > 0:
            wave_progress = {**wave_progress, "phase": "Entrega preservada",
                             "label": f"{wave_progress['percent']}% Entrega preservada"}
        effective_now = board_timestamp(now)
        task = latest_tasks.get(wave.id)
        phases = []
        restore_waiting_for_capacity = bool(
            request_at is None
            and wave.status == "RESTORE_SCHEDULED"
            and wave.planned_restore_at
            and board_timestamp(wave.planned_restore_at) <= board_timestamp(effective_now)
        )
        restore_hold_reason = None
        restore_hold = restore_hold_context.get(int(wave.pipeline_run_id or 0), {})
        restore_lead_seconds = max(0, int(
            wave.predicted_restore_first_seconds
            or restore_forecast_seconds(wave.restore_tier)[0]
        ))
        backlog_at_first_file = max(
            0, int(restore_hold.get("backlog_seconds", 0)) - restore_lead_seconds
        )
        if restore_waiting_for_capacity:
            if int(restore_hold.get("occupied", 0)) >= int(restore_hold.get("capacity", 0)) > 0:
                restore_hold_reason = "RESTORE_SLOT_CAPACITY"
            elif backlog_at_first_file >= int(restore_hold.get("maximum_buffer_seconds", 0)) > 0:
                restore_hold_reason = "CONTINUOUS_LANE_MAX_BUFFER"
            else:
                restore_hold_reason = "GOVERNANCE_PENDING"
        restore_projection = restore_projection_by_wave.get(wave.id, {})
        projected_restore_at = board_timestamp(restore_projection.get("projected_at"))
        queue_end = request_at or projected_restore_at or wave.planned_restore_at
        # test execution timestamps live in a source-owned effective clock.  Do not
        # mix them with the database wall-clock creation timestamp, otherwise
        # a planned lane can appear to start days before its own scenario.
        queue_start = board_timestamp(wave.planned_restore_at if use_observed_timeline else wave.created_at)
        queue_end = board_timestamp(queue_end)
        if queue_start and queue_end and queue_start > queue_end:
            queue_start = queue_end
        if request_at:
            queued = phase(
                "QUEUE", queue_start, queue_end,
                entry_reason="wave materializada no horizonte dinâmico",
                exit_reason="submissão AWS observada",
            )
            if queued:
                phases.append(queued)
        else:
            # Waiting has two different truth domains.  Time between
            # materialization and the source clock is historical fact even
            # though no AWS request exists yet; only the remaining wait for a
            # projected slot is mutable.  Split the same gray lane at ``now``
            # so solid means elapsed and striped means forecast.
            historical_queue_end = min(queue_end, effective_now) if queue_end else None
            historical_queue = phase(
                "QUEUE", queue_start, historical_queue_end,
                entry_reason="wave materializada no horizonte dinâmico",
                exit_reason="tempo decorrido até a atualização do painel",
            )
            if historical_queue:
                phases.append(historical_queue)
            future_queue_start = max(queue_start, effective_now) if queue_start else effective_now
            future_queue = phase(
                "QUEUE", future_queue_start, queue_end, planned=True,
                entry_reason="projeção a partir do relógio atual",
                exit_reason="primeiro slot de restore projetado",
            )
            if future_queue:
                phases.append(future_queue)
        # Before submission this is explicitly a striped projection.  As soon
        # as object-level AWS request evidence exists, ``request_at`` replaces
        # the projection and the whole restore window is redrawn from that
        # immutable observed timestamp.
        restore_start = request_at or projected_restore_at or wave.planned_restore_at
        # The board intentionally uses the published tier reference, rather
        # than an object-count/local test backend precision estimate.  The tier is durable
        # on the wave, therefore this baseline survives later configuration.
        restore_complete_forecast_seconds = restore_service_window_seconds(wave.restore_tier)
        expected_first_available_at = (
            restore_start + timedelta(seconds=restore_complete_forecast_seconds)
            if restore_start else None
        )
        expected_available_at = (
            restore_start + timedelta(seconds=restore_complete_forecast_seconds)
            if restore_start else None
        )
        if request_at:
            # Transfers may start as soon as the first object becomes ready.
            # That must not freeze the observed restore duration while other
            # objects are still restoring.
            restore_end = available_at or effective_now
        else:
            restore_end = expected_available_at
        restore_progress_seconds = max(0, int((restore_end - restore_start).total_seconds())) if restore_start and restore_end else 0
        baseline_end = expected_available_at
        normal_restore_end = min(restore_end, baseline_end) if restore_end and baseline_end else restore_end
        restore = phase("RESTORE", restore_start, normal_restore_end, planned=not bool(request_at),
                        expected_seconds=restore_complete_forecast_seconds,
                        elapsed_seconds=restore_progress_seconds,
                        entry_reason=(
                            "submissão AWS observada" if request_at
                            else "janela calculada a partir do primeiro slot projetado"
                        ))
        if restore:
            restore["restore_tier"] = wave.restore_tier
            restore["reference_seconds"] = restore_complete_forecast_seconds
            restore["restore_window_started"] = bool(request_at)
            restore["restore_window_started_at"] = restore_start
            # Progress is exposed in the wave details, rather than drawn on
            # this time bar.  A reprocessed wave can retain delivered files;
            # placing that historic percentage over the current restore window
            # makes a 48-hour forecast look like transfer progress.
            phases.append(restore)
        # Once the documented reference has elapsed, render the known excess
        # in purple.  It is an extended forecast/observation, not an error.
        if request_at and baseline_end and restore_end and restore_end > baseline_end:
            extension = phase("RESTORE", baseline_end, restore_end, planned=True,
                              expected_seconds=restore_complete_forecast_seconds,
                              elapsed_seconds=restore_progress_seconds)
            if extension:
                extension.update({"forecast_extension": True, "restore_tier": wave.restore_tier,
                                  "reference_seconds": restore_complete_forecast_seconds,
                                  "restore_window_started": True,
                                  "restore_window_started_at": restore_start})
                phases.append(extension)
        # A completed restore that finishes before its documented tier window
        # preserves the unused part of that window as a positive outcome.  It
        # is not a work phase and must not be mistaken for a new forecast: the
        # green interval is emitted only after all objects are available.
        if request_at and available_at and baseline_end and available_at < baseline_end:
            saving = phase("RESTORE_SAVING", available_at, baseline_end,
                           expected_seconds=restore_complete_forecast_seconds,
                           elapsed_seconds=int((baseline_end - available_at).total_seconds()))
            if saving:
                # These are two colors of one contracted restore window.  The
                # renderer uses the adjacency flags to keep their shared edge
                # square, with no visual gap between orange and green.
                if restore:
                    restore["continues_to_time_saved"] = True
                saving["continues_from_restore"] = True
                saving.update({"time_saved": True, "planned": False,
                               "restore_tier": wave.restore_tier,
                               "reference_seconds": restore_complete_forecast_seconds})
                phases.append(saving)
        # The orange forecast ends at the tier service window. Safety and
        # transfer-lane serialization are not restore time. If they create a
        # gap, expose it separately as readiness/waiting time.
        if request_at and not available_at and expected_available_at:
            forecast_restore = phase("RESTORE", restore_end, expected_available_at, planned=True,
                                     expected_seconds=restore_complete_forecast_seconds,
                                     elapsed_seconds=restore_progress_seconds)
            if forecast_restore:
                forecast_restore.update({"restore_tier": wave.restore_tier,
                                         "reference_seconds": restore_complete_forecast_seconds,
                                         "restore_window_started": True,
                                         "restore_window_started_at": restore_start})
                phases.append(forecast_restore)
        # The continuous lane is event driven.  A future transfer window is
        # not a meaningful forecast: files are admitted as soon as they are
        # restored and the scheduler can reprioritize them at every free Raiju
        # slot.  Therefore this board never synthesizes a blue segment from a
        # wave plan.  Only the durable TransferLaneSegment records created at
        # actual dispatch time are allowed to draw transfer activity.
        planned_transfer_at = wave.planned_transfer_start_at
        status = wave.status
        if transfer_started_at and not transfer_completed_at:
            status = "TRANSFERRING"
        elif request_at and not available_at:
            status = "RESTORING"
        elif available_at and not transfer_started_at:
            status = "RESTORED"
        restore_percent = int(round(100 * restored_objects / total_objects)) if total_objects else 0
        transfer_percent = int(round(100 * transferred_objects / total_objects)) if total_objects else 0
        restore_completed = bool(total_objects and restored_objects >= total_objects and available_at)
        restore_reference_exceeded = bool(
            request_at and not restore_completed and baseline_end and effective_now > baseline_end
        )
        time_saved_seconds = max(0, int((baseline_end - available_at).total_seconds())) if (
            restore_completed and baseline_end and available_at and available_at < baseline_end
        ) else 0
        wave_tooltip = {
            "wave_id": wave.id,
            "wave_name": wave.name,
            "status": status,
            "restore": {
                "planned": not bool(request_at),
                "started": bool(request_at),
                "percent": restore_percent,
                "tier": wave.restore_tier,
                "reference_seconds": restore_complete_forecast_seconds,
                "elapsed_seconds": restore_progress_seconds if request_at else None,
                "available_objects": restored_objects,
                "total_objects": total_objects,
                "completed": restore_completed,
                "reference_exceeded": restore_reference_exceeded,
                "time_saved_seconds": time_saved_seconds,
            },
            "transfer": {
                "percent": transfer_percent,
                "transferred_objects": transferred_objects,
                "total_objects": total_objects,
                "started": bool(transfer_started_at),
                "completed": bool(total_objects and transferred_objects >= total_objects),
                "nearest_pending_expiry_at": board_timestamp(times.get("nearest_pending_expiry_at")),
            },
        }
        # Orange restore and green confirmed saving are visual portions of the
        # same wave window.  Both deliberately receive the same operational
        # context; only the final line identifies the hovered portion.
        for timeline_phase in phases:
            if timeline_phase["kind"] in {"RESTORE", "RESTORE_SAVING"}:
                timeline_phase["wave_tooltip"] = {
                    **wave_tooltip,
                    "highlight": (
                        "tempo economizado confirmado após o restore."
                        if timeline_phase.get("time_saved")
                        else (
                            "previsão estendida após a janela de referência."
                            if timeline_phase.get("forecast_extension")
                            else (
                                "previsão de conclusão do restore em andamento."
                                if timeline_phase.get("planned") and request_at
                                else (
                                    "previsão de restore; ainda não submetida à AWS."
                                    if timeline_phase.get("planned")
                                    else "período observado de restore."
                                )
                            )
                        )
                    ),
                }
        board_waves.append({
            "wave_id": wave.id, "wave_name": wave.name, "source_name": row_source_name,
            "pipeline_run_id": wave.pipeline_run_id,
            "status": status, "task_state": task.state if task else None,
            "started_at": request_at or transfer_started_at,
            "completed_at": transfer_completed_at if status in {"COMPLETED", "VERIFIED", "TRANSFERRED"} else None,
            "planned_restore_at": wave.planned_restore_at,
            "restore_eligible_at": wave.planned_restore_at,
            "restore_submission_deadline_at": wave.restore_submission_deadline_at,
            "restore_materialized_at": restore_projection.get("materialized_at"),
            "projected_restore_submission_at": projected_restore_at,
            "restore_projection_basis": restore_projection.get("basis"),
            "restore_waiting_for_capacity": restore_waiting_for_capacity,
            "restore_hold_reason": restore_hold_reason,
            "restore_slots_occupied": restore_hold.get("occupied"),
            "restore_slots_capacity": restore_hold.get("capacity"),
            "continuous_lane_backlog_seconds": restore_hold.get("backlog_seconds"),
            "continuous_lane_max_buffer_seconds": restore_hold.get("maximum_buffer_seconds"),
            "restore_requested_at": request_at,
            "first_restore_available_at": first_available_at,
            "expected_first_restore_available_at": expected_first_available_at,
            "restore_available_at": available_at,
            "restore_elapsed_seconds": restore_progress_seconds if request_at else None,
            "expected_restore_available_at": expected_available_at,
            "work_progress": wave_progress,
            # Retained only as a durable scheduler datum for APIs and reports;
            # it is deliberately not rendered as transfer work on this board.
            "planned_transfer_start_at": planned_transfer_at,
            "transfer_started_at": transfer_started_at,
            "transfer_completed_at": transfer_completed_at,
            "transfer_effective_start_at": transfer_started_at,
            "transfer_start_inferred": False,
            "transfer_elapsed_seconds": max(0, int((
                (transfer_completed_at or effective_now) - transfer_started_at
            ).total_seconds())) if transfer_started_at else None,
            "predicted_transfer_seconds": int(wave.predicted_transfer_seconds or 0),
            "predicted_transfer_service_seconds": int(wave.predicted_transfer_seconds or 0),
            "transfer_calendar_elapsed_seconds": max(0, int((
                (transfer_completed_at or effective_now) - transfer_started_at
            ).total_seconds())) if transfer_started_at else None,
            "transfer_forecast_basis": "EXCLUSIVE_LANE_SERVICE",
            "phases": phases,
        })
    # A continuous-transfer pipeline has one shared transfer lane.  Collapse
    # object records into the union of their durable intervals: rendering tens
    # of thousands of tiny object bars hides the period the lane was actually
    # busy and makes the browser unusable.  The union keeps exact persisted
    # boundaries, byte/object totals and all participating wave identities.
    wave_by_id = {wave.id: wave for wave, _source in rows}
    board_by_id = {wave["wave_id"]: wave for wave in board_waves}
    observed_intervals: list[dict] = []
    dispatched_intervals: list[dict] = []
    latest_positive_segment_id = {
        int(segment.queue_item_id): int(segment.id)
        for entries in segments_by_wave.values()
        for segment, _elapsed in entries
        if int(segment.bytes_transferred or 0) > 0
    }
    for wave_id, entries in segments_by_wave.items():
        board_wave = board_by_id[wave_id]
        terminal_at = board_timestamp(board_wave.get("transfer_completed_at"))
        effective_now = board_timestamp(now)
        has_prior_segment_before_terminal = bool(
            terminal_at and any(board_timestamp(segment.started_at) < terminal_at for segment, _elapsed in entries)
        )
        for segment, logical_elapsed in entries:
            start = board_timestamp(segment.started_at)
            completed = board_timestamp(segment.completed_at)
            if completed and completed > start:
                end = completed
            elif terminal_at is not None and (terminal_at > start or has_prior_segment_before_terminal):
                # Older CONTROL runs recorded a zero-width segment for every
                # object while preserving the wave's effective completion.
                end = max(start + timedelta(seconds=1), terminal_at)
            elif logical_elapsed > 0:
                end = start + timedelta(seconds=logical_elapsed)
            elif completed is None and effective_now > start:
                end = effective_now
            else:
                # Keep a durable instantaneous event visible without claiming
                # that it occupied an unrecorded interval.
                end = start + timedelta(seconds=1)
            interval = {
                "source_id": wave_by_id[wave_id].source_id,
                "start_at": start, "end_at": end, "wave_ids": {wave_id},
                "bytes_transferred": (
                    int(segment.bytes_transferred or 0)
                    if latest_positive_segment_id.get(int(segment.queue_item_id)) == int(segment.id)
                    else 0
                ),
                "object_count": (
                    1 if int(segment.bytes_transferred or 0) > 0
                    and latest_positive_segment_id.get(int(segment.queue_item_id)) == int(segment.id)
                    else 0
                ),
                "nearest_expiry_at": segment.nearest_expiry_at,
                "segment_count": 1,
            }
            observed_intervals.append(interval)

    def merge_lane_intervals(intervals: list[dict]) -> list[dict]:
        merged: list[dict] = []
        for interval in sorted(intervals, key=lambda item: (item["source_id"], item["start_at"], item["end_at"])):
            if (merged and interval["source_id"] == merged[-1]["source_id"]
                    and interval["start_at"] <= merged[-1]["end_at"]):
                current = merged[-1]
                current["end_at"] = max(current["end_at"], interval["end_at"])
                current["wave_ids"].update(interval["wave_ids"])
                current["bytes_transferred"] += interval["bytes_transferred"]
                current["object_count"] += interval["object_count"]
                current["segment_count"] += interval["segment_count"]
                expiry = interval["nearest_expiry_at"]
                if expiry and (current["nearest_expiry_at"] is None or expiry < current["nearest_expiry_at"]):
                    current["nearest_expiry_at"] = expiry
            else:
                merged.append(interval)
        return merged

    merged_observed = merge_lane_intervals(observed_intervals)
    merged_dispatched = merge_lane_intervals(dispatched_intervals)

    transfer_lane_phases: list[dict] = []
    for interval in merged_observed:
        involved = sorted(interval["wave_ids"])
        labels = [f"#{wave_id}: {board_by_id[wave_id]['wave_name']}" for wave_id in involved]
        transfer_lane_phases.append({
            "kind": "TRANSFER", "start_at": interval["start_at"], "end_at": interval["end_at"],
            "planned": False,
            "time_basis": "WINDOW_UNION",
            "expected_seconds": max(1, int((interval["end_at"] - interval["start_at"]).total_seconds())),
            "elapsed_seconds": max(1, int((interval["end_at"] - interval["start_at"]).total_seconds())),
            "bytes_transferred": interval["bytes_transferred"], "object_count": interval["object_count"],
            "wave_id": involved[0] if len(involved) == 1 else None,
            "wave_name": board_by_id[involved[0]]["wave_name"] if len(involved) == 1 else None,
            "entry_reason": f"{interval['segment_count']} segmento(s) observados na lane; " + ", ".join(labels),
                "exit_reason": "janela observada consolidada",
            "nearest_expiry_at": interval["nearest_expiry_at"],
        })
    dispatched_lane_end_by_source: dict[int, datetime] = {}
    for interval in merged_dispatched:
        involved = sorted(interval["wave_ids"])
        labels = [f"#{wave_id}: {board_by_id[wave_id]['wave_name']}" for wave_id in involved]
        dispatched_lane_end_by_source[interval["source_id"]] = max(
            dispatched_lane_end_by_source.get(interval["source_id"], interval["end_at"]), interval["end_at"]
        )
        transfer_lane_phases.append({
            "kind": "TRANSFER", "start_at": interval["start_at"], "end_at": interval["end_at"],
            "planned": True, "time_basis": "DISPATCHED_VIRTUAL_OCCUPANCY",
            "expected_seconds": max(1, int((interval["end_at"] - interval["start_at"]).total_seconds())),
            "elapsed_seconds": 0,
            "bytes_transferred": interval["bytes_transferred"], "object_count": interval["object_count"],
            "wave_id": involved[0] if len(involved) == 1 else None,
            "wave_name": board_by_id[involved[0]]["wave_name"] if len(involved) == 1 else None,
            "entry_reason": f"{interval['segment_count']} segmento(s) já despachados na lane; " + ", ".join(labels),
            "exit_reason": "ocupação effective já despachada",
            "nearest_expiry_at": interval["nearest_expiry_at"],
        })

    # Predictions on the lane are deliberately restricted to work already
    # available in the durable queue.  A restoring wave does not reserve a
    # blue window: only a ready object can form a queued-lane projection.
    eligible_states = [
        TransferQueueState.AVAILABLE, TransferQueueState.READY,
        TransferQueueState.MULTIPART_RESUME,
    ]
    queued_items = list(session.scalars(
        select(TransferQueueItem).where(
            TransferQueueItem.wave_id.in_(wave_ids),
            or_(
                TransferQueueItem.state.in_(eligible_states),
                and_(TransferQueueItem.state == TransferQueueState.RETRY_WAIT,
                     or_(TransferQueueItem.retry_at.is_(None), TransferQueueItem.retry_at <= now)),
            ),
        ).order_by(
            TransferQueueItem.priority_score.desc(),
            TransferQueueItem.restore_expires_at.is_(None),
            TransferQueueItem.restore_expires_at,
            TransferQueueItem.available_at, TransferQueueItem.id,
        )
    ))
    projection_runs: list[dict] = []
    settings = runtime_settings(session)
    if queued_items:
        cursors_by_source = {
            source_id: max(board_timestamp(now), lane_end)
            for source_id, lane_end in dispatched_lane_end_by_source.items()
        }
        # The configured link is the reference baseline.  A lower effective
        # capacity may lengthen the forecast, but that alone is not an
        # overrun: rates naturally settle as a lane warms up. Purple is
        # reserved for a reference deadline the source clock has actually
        # passed while durable ready backlog still remains.
        baseline_rate_bps = max(1.0, float(settings.max_throughput_mbps) * 1_000_000 / 8)
        rate_bps_by_source: dict[int, float] = {}
        for item in queued_items:
            item_source_id = wave_by_id[item.wave_id].source_id
            # ``dict.setdefault`` evaluates its default eagerly.  On a large
            # ready backlog that used to recalculate the expensive capacity
            # profile once per object, even though the rate is source-wide.
            # Keep the flight board a compact read model: one profile lookup
            # per source is enough for the whole projection.
            rate_bps = rate_bps_by_source.get(item_source_id)
            if rate_bps is None:
                rate_bps = max(1.0, hierarchical_lane_capacity_profile(
                    session, item_source_id, settings.max_throughput_mbps
                )["effective_mbps"] * 1_000_000 / 8)
                rate_bps_by_source[item_source_id] = rate_bps
            cursor = cursors_by_source.get(
                item_source_id, board_timestamp(now)
            )
            seconds = max(1, math.ceil(int(item.size_bytes or 0) / rate_bps))
            start, end = cursor, cursor + timedelta(seconds=seconds)
            cursors_by_source[item_source_id] = end
            # Preserve the actual queue order. Grouping every item of a wave
            # into one bounding interval made interleaved waves overlap on a
            # lane that is, by definition, serialized.
            prior = projection_runs[-1] if (
                projection_runs
                and projection_runs[-1]["wave_id"] == item.wave_id
                and projection_runs[-1]["end_at"] == start
            ) else None
            if prior is None:
                prior = {
                    "kind": "TRANSFER", "start_at": start, "end_at": end, "planned": True,
                    "time_basis": "READY_BACKLOG_PROJECTION",
                    "expected_seconds": seconds, "elapsed_seconds": 0,
                    "bytes_transferred": int(item.size_bytes or 0), "object_count": 1,
                    "wave_id": item.wave_id, "wave_name": board_by_id[item.wave_id]["wave_name"],
                    "entry_reason": "projeção da fila pronta aguardando Raiju",
                    "exit_reason": None, "nearest_expiry_at": item.restore_expires_at,
                }
                projection_runs.append(prior)
            else:
                prior["end_at"] = end
                prior["expected_seconds"] += seconds
                prior["bytes_transferred"] += int(item.size_bytes or 0)
                prior["object_count"] += 1
                if item.restore_expires_at and (prior["nearest_expiry_at"] is None or item.restore_expires_at < prior["nearest_expiry_at"]):
                    prior["nearest_expiry_at"] = item.restore_expires_at
            wave_board = board_by_id[item.wave_id]
            previous_start = wave_board.get("transfer_queue_projected_start_at")
            previous_end = wave_board.get("transfer_queue_projected_end_at")
            wave_board["transfer_queue_projected_start_at"] = min(previous_start, start) if previous_start else start
            wave_board["transfer_queue_projected_end_at"] = max(previous_end, end) if previous_end else end
        lane_extensions: list[dict] = []
        for projection in projection_runs:
            wave_id = int(projection["wave_id"])
            projected_end = projection["end_at"]
            baseline_seconds = max(1, math.ceil(
                int(projection["bytes_transferred"] or 0) / baseline_rate_bps
            ))
            baseline_end = projection["start_at"] + timedelta(seconds=baseline_seconds)
            source_now = board_timestamp(now)
            if baseline_end < projection["end_at"] and source_now >= baseline_end:
                extension = dict(projection)
                extension.update({"start_at": baseline_end, "forecast_extension": True,
                                  "entry_reason": "prazo de referência já ultrapassado; backlog ainda pendente"})
                lane_extensions.append(extension)
                projection["end_at"] = baseline_end
                projection["expected_seconds"] = baseline_seconds
            transfer_lane_phases.append(projection)
        transfer_lane_phases.extend(lane_extensions)
    transfer_lane_phases.sort(key=lambda item: (item["start_at"], item["end_at"], bool(item["planned"])))
    timeline_points = [point for wave in board_waves for phase_item in wave["phases"] for point in (phase_item["start_at"], phase_item["end_at"])]
    # The shared lane is rendered above the per-wave restore rows, but it is
    # still part of the same time axis. Omitting its endpoint clips a long
    # transfer against the right border and makes it look similar to a short
    # interval despite correct durable start/end timestamps.
    lane_timeline_points = [
        point for phase_item in transfer_lane_phases
        for point in (phase_item["start_at"], phase_item["end_at"])
    ]
    all_timeline_points = timeline_points + lane_timeline_points
    # Once processing starts, the time origin is immutable: it is the first
    # observed AWS restore submission for this source/run.  It must not drift
    # with ``now`` while the modal refreshes.  Sources without a submission
    # yet continue to use their earliest persisted planning point.
    submitted_points = [
        wave["started_at"] for wave in board_waves
        if wave["started_at"] is not None
    ]
    timeline_start = min(submitted_points) if submitted_points else (min(all_timeline_points) if all_timeline_points else now)
    lane_idle = None
    if source_id is not None:
        board_source = source_or_404(session, source_id)
        observed_windows = _completion_windows([
            (item["start_at"], item["end_at"]) for item in merged_observed
        ])
        lane_idle = _completion_lane_idle_breakdown(session, board_source, observed_windows)
    timeline_content_end = max(all_timeline_points) if all_timeline_points else now + timedelta(hours=1)
    # While a source is still running, reserve a small, explicit horizon after
    # the latest known work.  Without it a planned restore or lane forecast
    # lands on the right border and can be mistaken for the end of the whole
    # migration.  A completed pipeline intentionally has no such padding: its
    # final interval then ends at the end of the scale.
    active_pipeline = source_id is not None and session.scalar(select(DynamicPipelineRun.id).where(
        DynamicPipelineRun.source_id == source_id,
        DynamicPipelineRun.status.not_in(["COMPLETED", "HISTORICAL"]),
    ).limit(1)) is not None
    timeline_future_padding_seconds = 2 * 24 * 60 * 60 if active_pipeline else 0
    timeline_end = timeline_content_end + timedelta(seconds=timeline_future_padding_seconds)
    return {"waves": board_waves,
            "transfer_lane": {"enabled": True, "phases": transfer_lane_phases,
                              "idle_breakdown": lane_idle},
            "generated_at": now, "source_id": source_id, "project_id": project_id,
            "source_name": source_name,
            "timeline_start_at": timeline_start,
            "timeline_content_end_at": timeline_content_end,
            "timeline_future_padding_seconds": timeline_future_padding_seconds,
            "timeline_end_at": timeline_end,
            "truncated": len(rows) >= 500}


@app.get("/api/sources/{source_id}/pipeline-history")
def source_pipeline_history(source_id: int, session: Session = Depends(get_session)) -> list[dict]:
    """Durable dynamic-pipeline runs attached to a source, including completed ones."""
    source_or_404(session, source_id)
    runs = list(session.scalars(select(DynamicPipelineRun).where(
        DynamicPipelineRun.source_id == source_id
    ).order_by(DynamicPipelineRun.created_at.desc(), DynamicPipelineRun.id.desc())))
    if not runs:
        return []
    run_ids = [run.id for run in runs]
    counts = {
        run_id: (int(total), int(completed), started_at, completed_at)
        for run_id, total, completed, started_at, completed_at in session.execute(
            select(Wave.pipeline_run_id, func.count(func.distinct(Wave.id)),
                   func.count(func.distinct(case((Wave.status.in_(["COMPLETED", "VERIFIED", "TRANSFERRED"]), Wave.id), else_=None))),
                   func.min(ObjectRecord.restore_requested_at), func.max(ObjectRecord.transferred_at))
            .outerjoin(ObjectRecord, ObjectRecord.wave_id == Wave.id)
            .where(Wave.pipeline_run_id.in_(run_ids)).group_by(Wave.pipeline_run_id)
        )
    }
    for run in runs:
        refresh_dynamic_pipeline_run(session, run)
    session.commit()
    return [{"id": run.id, "status": run.status, "planner_version": run.planner_version,
             "created_at": run.created_at, "completed_at": run.completed_at,
             "target_max_bytes": run.target_max_bytes, "target_transfer_seconds": run.target_transfer_seconds,
             "max_objects": run.max_objects, "restore_safety_seconds": run.restore_safety_seconds,
             "restore_days": run.restore_days, "restore_tier": run.restore_tier,
             "transfer_strategy": run.transfer_strategy, "scheduled_restores": run.scheduled_restores,
             "historical_samples": run.historical_samples,
             "waves": counts.get(run.id, (0, 0, None, None))[0],
             "completed_waves": counts.get(run.id, (0, 0, None, None))[1],
             "started_at": counts.get(run.id, (0, 0, None, None))[2],
             "last_transfer_at": counts.get(run.id, (0, 0, None, None))[3]}
            for run in runs]


@app.get("/api/deep-audits")
def deep_audits(project_id: int | None = None,
                session: Session = Depends(get_session)) -> dict:
    """Active progress and the latest durable result for each audited wave."""
    project = migration_project_or_404(session, project_id) if project_id is not None else None
    source_scope = Source.migration_project_id == project.id if project else True
    latest_task_ids = (
        select(func.max(Task.id)).join(Wave).join(Source).where(
            Task.kind == "VERIFY_WAVE", source_scope,
        ).group_by(Task.wave_id)
    )
    tasks = list(session.scalars(
        select(Task).where(Task.id.in_(latest_task_ids)).order_by(
            case((Task.state == TaskState.RUNNING, 0),
                 (Task.state == TaskState.READY, 1),
                 (Task.state == TaskState.PAUSED, 2), else_=3),
            case((Task.state.in_([TaskState.READY, TaskState.PAUSED]), Task.id), else_=None),
            Task.id.desc(),
        ).limit(25)
    ))
    audits = []
    for task in tasks:
        wave = task.wave
        objects = list(session.scalars(select(ObjectRecord).where(ObjectRecord.wave_id == wave.id)))
        total_bytes = sum(obj.size_bytes for obj in objects)
        checked = [obj for obj in objects if obj.integrity_verified_at or obj.integrity_error]
        checked_bytes = sum(min(obj.size_bytes, int(obj.audit_progress_bytes or 0)) for obj in objects)
        live_rate = sum(float(obj.audit_rate_mbps or 0) for obj in objects if obj.audit_started_at and not obj.integrity_verified_at and not obj.integrity_error)
        started_at = min((obj.audit_started_at for obj in objects if obj.audit_started_at), default=None)
        completion_event = session.scalar(select(Event).where(
            Event.wave_id == wave.id,
            Event.created_at >= task.created_at,
            Event.kind.in_(["INTEGRITY_VERIFICATION_COMPLETED", ""]),
        ).order_by(Event.created_at.desc(), Event.id.desc()).limit(1))
        completed_at = completion_event.created_at if completion_event else None
        if completed_at is None and task.state == TaskState.SUCCEEDED:
            completed_at = max((obj.integrity_verified_at for obj in objects if obj.integrity_verified_at), default=None)
        elapsed_seconds = max(0, int((completed_at - started_at).total_seconds())) if started_at and completed_at else None
        audits.append({
            "task_id": task.id, "task_state": task.state, "wave_id": wave.id,
            "wave_name": wave.name, "source_name": wave.source.name,
            "project_name": (wave.source.migration_project.name
                             if wave.source.migration_project else wave.source.name),
            "objects_checked": len(checked), "objects_total": len(objects),
            "bytes_checked": checked_bytes, "bytes_total": total_bytes,
            "failed": sum(1 for obj in objects if obj.integrity_error),
            "rate_mbps": round(live_rate, 2), "started_at": started_at,
            "completed_at": completed_at, "elapsed_seconds": elapsed_seconds,
            "error": task.error,
        })
    def audit_order(item: dict) -> tuple:
        if item["task_state"] == TaskState.RUNNING:
            return (0, item["task_id"])
        if item["task_state"] == TaskState.READY:
            return (1, item["task_id"])
        if item["task_state"] == TaskState.PAUSED:
            return (2, item["task_id"])
        completed_at = item.get("completed_at")
        completed_order = utc_timestamp(completed_at).timestamp() if completed_at else 0
        # Terminal results follow the queue and are shown newest completion
        # first, which keeps the latest operational evidence closest to it.
        return (2, -completed_order, -item["task_id"])
    audits.sort(key=audit_order)
    return {
        "audits": audits,
        "active": sum(task.state in {TaskState.READY, TaskState.RUNNING} for task in tasks),
        "paused": sum(task.state == TaskState.PAUSED for task in tasks),
        "queue_paused": bool(runtime_settings(session).deep_audit_queue_paused),
        "completed": sum(task.state == TaskState.SUCCEEDED for task in tasks),
        "generated_at": utcnow(),
    }


def pause_deep_audit_queue(session: Session) -> dict:
    """Suspend every queued/running full OCI reread at a durable boundary."""
    settings = runtime_settings(session)
    if settings.deep_audit_queue_paused:
        return {"queue_paused": True, "paused": 0}
    settings.deep_audit_queue_paused = True
    tasks = list(session.scalars(select(Task).where(
        Task.kind == "VERIFY_WAVE", Task.state.in_([TaskState.READY, TaskState.RUNNING])
    ).with_for_update()))
    for task in tasks:
        task.state, task.worker_id, task.lease_expires_at = TaskState.PAUSED, None, None
        task.error = "Paused: deep audit queue paused by operator"
        wave = task.wave
        wave.status = "VERIFICATION_QUEUED"
        record_event(session, "DEEP_AUDIT_PAUSED",
                     f"Deep audit for wave '{wave.name}' paused by operator",
                     source_id=wave.source_id, wave_id=wave.id)
    session.commit()
    return {"queue_paused": True, "paused": len(tasks)}


def resume_deep_audit_queue(session: Session) -> dict:
    """Return only explicitly paused deep audits to their original FIFO queue."""
    settings = runtime_settings(session)
    if not settings.deep_audit_queue_paused:
        return {"queue_paused": False, "resumed": 0}
    settings.deep_audit_queue_paused = False
    tasks = list(session.scalars(select(Task).where(
        Task.kind == "VERIFY_WAVE", Task.state == TaskState.PAUSED
    ).with_for_update()))
    now = utcnow()
    for task in tasks:
        task.state, task.worker_id, task.lease_expires_at = TaskState.READY, None, None
        # Preserve the original durable FIFO timestamp. It may be naïve in
        # SQLite contract tests and timezone-aware in PostgreSQL, so do not
        # compare it directly with the current clock.
        task.available_at, task.error = task.available_at or now, None
        wave = task.wave
        wave.status = "VERIFICATION_QUEUED"
        record_event(session, "DEEP_AUDIT_RESUMED",
                     f"Deep audit for wave '{wave.name}' returned to the queue by operator",
                     source_id=wave.source_id, wave_id=wave.id)
    session.commit()
    return {"queue_paused": False, "resumed": len(tasks)}


@app.post("/api/deep-audits/pause")
def pause_deep_audits(session: Session = Depends(get_session)) -> dict:
    return pause_deep_audit_queue(session)


@app.post("/api/deep-audits/resume")
def resume_deep_audits(session: Session = Depends(get_session)) -> dict:
    return resume_deep_audit_queue(session)


def continuous_transfer_drain_requested(session: Session, source_id: int) -> bool:
    """Whether global, project, or source transfer admission is stopped."""
    global_stop = session.scalar(select(RuntimeSettings.continuous_transfer_drain_requested).limit(1))
    source = source_or_404(session, source_id)
    project_stop = False
    if source.migration_project_id is not None:
        project_stop = bool(session.scalar(select(MigrationProject.continuous_transfer_drain_requested).where(
            MigrationProject.id == source.migration_project_id
        )))
    return bool(global_stop or project_stop or source.continuous_transfer_drain_requested)


def _pause_ready_transfer_tasks(session: Session, source_id: int | None = None,
                                project_id: int | None = None) -> int:
    query = select(Task).join(Wave).where(
        Task.kind == "TRANSFER_CONTINUOUS", Task.state == TaskState.READY,
    )
    if source_id is not None:
        query = query.where(Wave.source_id == source_id)
    if project_id is not None:
        query = query.join(Source).where(Source.migration_project_id == project_id)
    tasks = list(session.scalars(query.with_for_update()))
    for task in tasks:
        task.state, task.worker_id, task.lease_expires_at = TaskState.PAUSED, None, None
        task.error = "Paused: continuous transfer drain requested by operator"
    return len(tasks)


def _transfer_drain_snapshot(session: Session, source_id: int | None = None,
                             project_id: int | None = None) -> dict:
    scope = [] if source_id is None else [TransferQueueItem.source_id == source_id]
    if project_id is not None:
        scope.append(TransferQueueItem.project_id == project_id)
    active = int(session.scalar(select(func.count(TransferQueueItem.id)).where(
        TransferQueueItem.state == TransferQueueState.LEASED, *scope
    )) or 0)
    failed = int(session.scalar(select(func.count(TransferQueueItem.id)).where(
        TransferQueueItem.state == TransferQueueState.FAILED, *scope
    )) or 0)
    return {"active_items": active, "failed_items": failed,
            "state": "DRAINING" if active else "DRAINED"}


def complete_project_transfer_drain_if_idle(session: Session, project_id: int | None) -> bool:
    """Persist one project-level completion event after its last lease settles."""
    if project_id is None:
        return False
    project = session.get(MigrationProject, project_id)
    if (project is None or not project.continuous_transfer_drain_requested
            or project.continuous_transfer_drain_completed_at is not None):
        return False
    if _transfer_drain_snapshot(session, project_id=project.id)["state"] != "DRAINED":
        return False
    project.continuous_transfer_drain_completed_at = utcnow()
    record_event(session, "CONTINUOUS_TRANSFER_DRAIN_COMPLETED",
                 f"Continuous transfer drain completed for project {project.id}.",
                 migration_project_id=project.id)
    return True


def request_continuous_transfer_drain(session: Session, source_id: int | None = None,
                                      project_id: int | None = None) -> dict:
    """Stop future transfer admission and let already leased objects settle."""
    if source_id is not None and project_id is not None:
        raise ValueError("A transfer drain may target a project or a source, not both")
    now = utcnow()
    label = ("global continuous transfer lane" if source_id is None and project_id is None
             else f"project {project_id}" if project_id is not None else f"source {source_id}")
    if source_id is None and project_id is None:
        settings = runtime_settings(session)
        settings.continuous_transfer_drain_requested = True
        settings.continuous_transfer_drain_requested_at = now
        settings.continuous_transfer_drain_completed_at = None
    elif project_id is not None:
        project = migration_project_or_404(session, project_id)
        project.continuous_transfer_drain_requested = True
        project.continuous_transfer_drain_requested_at = now
        project.continuous_transfer_drain_completed_at = None
    else:
        source = source_or_404(session, source_id)
        source.continuous_transfer_drain_requested = True
        source.continuous_transfer_drain_requested_at = now
        source.continuous_transfer_drain_completed_at = None
    paused = _pause_ready_transfer_tasks(session, source_id, project_id)
    snapshot = _transfer_drain_snapshot(session, source_id, project_id)
    if snapshot["state"] == "DRAINED":
        if source_id is None and project_id is None:
            runtime_settings(session).continuous_transfer_drain_completed_at = now
        elif project_id is not None:
            migration_project_or_404(session, project_id).continuous_transfer_drain_completed_at = now
        else:
            source_or_404(session, source_id).continuous_transfer_drain_completed_at = now
    record_event(session, "CONTINUOUS_TRANSFER_DRAIN_REQUESTED",
                 f"Operator stopped new admission for {label}; {snapshot['active_items']} leased transfer(s) will drain safely.",
                 source_id=source_id, migration_project_id=project_id)
    if snapshot["state"] == "DRAINED":
        record_event(session, "CONTINUOUS_TRANSFER_DRAIN_COMPLETED",
                     f"Continuous transfer drain completed for {label}.", source_id=source_id,
                     migration_project_id=project_id)
    session.commit()
    scope_name = "PROJECT" if project_id is not None else "GLOBAL" if source_id is None else "SOURCE"
    return {"scope": scope_name, "source_id": source_id, "project_id": project_id,
            "paused": paused, **snapshot}


def resume_continuous_transfer_drain(session: Session, source_id: int | None = None,
                                     project_id: int | None = None) -> dict:
    """Resume only work stopped by the selected scope, preserving FIFO order."""
    if source_id is not None and project_id is not None:
        raise ValueError("A transfer resume may target a project or a source, not both")
    if source_id is None and project_id is None:
        settings = runtime_settings(session)
        settings.continuous_transfer_drain_requested = False
        settings.continuous_transfer_drain_requested_at = None
        settings.continuous_transfer_drain_completed_at = None
        source_filter = Source.continuous_transfer_drain_requested.is_(False)
    elif project_id is not None:
        project = migration_project_or_404(session, project_id)
        project.continuous_transfer_drain_requested = False
        project.continuous_transfer_drain_requested_at = None
        project.continuous_transfer_drain_completed_at = None
        source_filter = Source.migration_project_id == project_id
    else:
        source = source_or_404(session, source_id)
        source.continuous_transfer_drain_requested = False
        source.continuous_transfer_drain_requested_at = None
        source.continuous_transfer_drain_completed_at = None
        source_filter = Wave.source_id == source_id
        project_is_draining = bool(source.migration_project_id and session.scalar(
            select(MigrationProject.continuous_transfer_drain_requested).where(
                MigrationProject.id == source.migration_project_id
            )
        ))
        if project_is_draining:
            session.commit()
            return {"scope": "SOURCE", "source_id": source_id, "project_id": source.migration_project_id,
                    "resumed": 0, "blocked_by_project": True}
    query = select(Task).join(Wave).join(Source).where(
        Task.kind == "TRANSFER_CONTINUOUS", Task.state == TaskState.PAUSED, source_filter,
    )
    if (source_id is not None or project_id is not None) and runtime_settings(session).continuous_transfer_drain_requested:
        session.commit()
        return {"scope": "PROJECT" if project_id is not None else "SOURCE", "source_id": source_id,
                "project_id": project_id, "resumed": 0, "blocked_by_global": True}
    tasks = list(session.scalars(query.with_for_update()))
    for task in tasks:
        task.state, task.worker_id, task.lease_expires_at, task.error = TaskState.READY, None, None, None
    record_event(session, "CONTINUOUS_TRANSFER_DRAIN_RESUMED",
                 f"Operator resumed continuous transfer admission for {'the global lane' if source_id is None and project_id is None else f'project {project_id}' if project_id is not None else f'source {source_id}' }.",
                 source_id=source_id, migration_project_id=project_id)
    session.commit()
    return {"scope": "PROJECT" if project_id is not None else "GLOBAL" if source_id is None else "SOURCE", "source_id": source_id, "project_id": project_id,
            "resumed": len(tasks), "blocked_by_global": False}


@app.post("/api/transfer-queue/drain")
def drain_continuous_transfer_queue(session: Session = Depends(get_session)) -> dict:
    return request_continuous_transfer_drain(session)


@app.post("/api/transfer-queue/resume")
def resume_continuous_transfer_queue(session: Session = Depends(get_session)) -> dict:
    return resume_continuous_transfer_drain(session)


@app.post("/api/sources/{source_id}/transfer/drain")
def drain_source_continuous_transfer(source_id: int, session: Session = Depends(get_session)) -> dict:
    return request_continuous_transfer_drain(session, source_id)


@app.post("/api/sources/{source_id}/transfer/resume")
def resume_source_continuous_transfer(source_id: int, session: Session = Depends(get_session)) -> dict:
    return resume_continuous_transfer_drain(session, source_id)


@app.post("/api/migration-projects/{project_id}/transfer/drain")
def drain_project_continuous_transfer(project_id: int, session: Session = Depends(get_session)) -> dict:
    return request_continuous_transfer_drain(session, project_id=project_id)


@app.post("/api/migration-projects/{project_id}/transfer/resume")
def resume_project_continuous_transfer(project_id: int, session: Session = Depends(get_session)) -> dict:
    return resume_continuous_transfer_drain(session, project_id=project_id)


def repair_completed_deep_audit_statuses(session: Session) -> int:
    """Restore VERIFIED only from immutable task and per-object evidence."""
    candidates = list(session.scalars(select(Wave).where(
        Wave.status == "COMPLETED",
        Wave.id.in_(select(Task.wave_id).where(
            Task.kind == "VERIFY_WAVE", Task.state == TaskState.SUCCEEDED,
        )),
    )))
    repaired = 0
    for wave in candidates:
        total, verified = session.execute(select(
            func.count(ObjectRecord.id),
            func.coalesce(func.sum(case((ObjectRecord.integrity_verified_at.is_not(None), 1), else_=0)), 0),
        ).where(ObjectRecord.wave_id == wave.id)).one()
        if not total or int(verified or 0) != int(total):
            continue
        wave.status = "VERIFIED"
        if not session.scalar(select(Event.id).where(
            Event.wave_id == wave.id,
            Event.kind == "DEEP_AUDIT_STATUS_RESTORED",
        ).limit(1)):
            record_event(
                session,
                "DEEP_AUDIT_STATUS_RESTORED",
                "VERIFIED status restored from succeeded deep-audit task and complete per-object evidence.",
                source_id=wave.source_id,
                wave_id=wave.id,
            )
        repaired += 1
    return repaired


def repair_active_deep_audit_statuses(session: Session) -> int:
    """Make persisted wave lifecycle agree with queued/running audit tasks."""
    waves = list(session.scalars(select(Wave).where(
        Wave.id.in_(select(Task.wave_id).where(
            Task.kind == "VERIFY_WAVE",
            Task.state.in_([TaskState.READY, TaskState.RUNNING, TaskState.PAUSED]),
        )),
        Wave.status != "VERIFICATION_QUEUED",
    )))
    for wave in waves:
        wave.status = "VERIFICATION_QUEUED"
    return len(waves)


@app.get("/api/settings")
def get_settings(session: Session = Depends(get_session)) -> dict:
    return settings_dict(runtime_settings(session))


@app.get("/api/activity-refresh-settings")
def get_activity_refresh_settings(session: Session = Depends(get_session)) -> dict:
    settings = runtime_settings(session)
    return {"enabled": settings.activity_auto_refresh_enabled, "seconds": settings.activity_refresh_seconds}


@app.put("/api/activity-refresh-settings")
def update_activity_refresh_settings(payload: ActivityRefreshSettingsUpdate, session: Session = Depends(get_session)) -> dict:
    settings = runtime_settings(session)
    settings.activity_auto_refresh_enabled, settings.activity_refresh_seconds = payload.enabled, payload.seconds
    record_event(session, "ACTIVITY_REFRESH_SETTINGS_UPDATED", f"Activity auto-refresh {'enabled' if payload.enabled else 'disabled'}; interval {format_duration(payload.seconds)}")
    session.commit()
    return {"enabled": settings.activity_auto_refresh_enabled, "seconds": settings.activity_refresh_seconds}


@app.put("/api/settings")
def update_settings(payload: RuntimeSettingsUpdate, session: Session = Depends(get_session)) -> dict:
    if not (payload.continuous_transfer_min_buffer_seconds <=
            payload.continuous_transfer_target_buffer_seconds <=
            payload.continuous_transfer_max_buffer_seconds):
        raise HTTPException(
            status_code=422,
            detail="Continuous-lane buffers must satisfy minimum ≤ target ≤ maximum.",
        )
    settings = runtime_settings(session)
    for field, value in payload.model_dump().items():
        if value is not None:
            setattr(settings, field, value)
    record_event(session, "SETTINGS_UPDATED", "Operational transfer settings updated")
    session.commit()
    return settings_dict(settings)


@app.get("/api/oci/buckets")
def list_oci_bucket_cache(session: Session = Depends(get_session)) -> dict:
    buckets = list(session.scalars(select(OciBucketCache).order_by(OciBucketCache.name, OciBucketCache.compartment_id)))
    refreshed_at = max((bucket.refreshed_at for bucket in buckets), default=None)
    return {"buckets": [{"name": bucket.name, "ocid": bucket.bucket_ocid,
                          "compartment_id": bucket.compartment_id, "compartment_name": bucket.compartment_name,
                          "lifecycle_state": bucket.lifecycle_state,
                          "refreshed_at": bucket.refreshed_at} for bucket in buckets],
            "refreshed_at": refreshed_at}


@app.post("/api/oci/buckets/refresh")
def refresh_oci_bucket_cache(session: Session = Depends(get_session)) -> dict:
    """Refresh destination buckets using public search or a configured OCI endpoint.

    A generic private Object Storage endpoint cannot participate in OCI
    Resource Search.  In that deployment shape, use the normal OCI SDK
    ``get_namespace``/``list_buckets`` contract instead.  This applies to any
    private endpoint, not just local test backend LOCAL.
    """
    try:
        import oci
        signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
        runtime = read_oci_runtime_config()
        endpoint = str(runtime.get("object_storage_endpoint_url") or "").strip()
        if endpoint:
            storage = oci_object_storage_client(signer, runtime)
            namespace, _ = resolve_object_storage_namespace(signer, runtime, client=storage)
            compartment_id = str(runtime.get("destination_compartment_id") or "local")
            listed = storage.list_buckets(namespace, compartment_id).data
            items = [{"identifier": getattr(item, "id", None) or f"private:{namespace}:{item.name}",
                      "display_name": item.name,
                      "compartment_id": getattr(item, "compartment_id", None) or compartment_id,
                      "compartment_name": None,
                      "lifecycle_state": "ACTIVE"} for item in listed]
        else:
            client = oci.resource_search.ResourceSearchClient({}, signer=signer)
            query = "query bucket resources"
            response = client.search_resources(oci.resource_search.models.StructuredSearchDetails(query=query))
            items = list(response.data.items)
            while response.next_page:
                response = client.search_resources(oci.resource_search.models.StructuredSearchDetails(query=query), page=response.next_page)
                items.extend(response.data.items)
    except Exception as error:
        operation = "private endpoint bucket discovery" if 'endpoint' in locals() and endpoint else "OCI Resource Search"
        raise HTTPException(status_code=502, detail=f"{operation} failed: {type(error).__name__}") from error

    try:
        configured_compartment_names = read_oci_runtime_config().get("destination_compartment_names", {})
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        configured_compartment_names = {}

    now, found = utcnow(), set()
    for item in items:
        bucket_ocid = item.get("identifier") if isinstance(item, dict) else getattr(item, "identifier", None)
        name = item.get("display_name") if isinstance(item, dict) else getattr(item, "display_name", None)
        if not bucket_ocid or not name:
            continue
        found.add(bucket_ocid)
        cached = session.scalar(select(OciBucketCache).where(OciBucketCache.bucket_ocid == bucket_ocid))
        if not cached:
            cached = OciBucketCache(bucket_ocid=bucket_ocid, name=name)
            session.add(cached)
        cached.name = name
        cached.compartment_id = item.get("compartment_id") if isinstance(item, dict) else getattr(item, "compartment_id", None)
        cached.compartment_name = (
            (item.get("compartment_name") if isinstance(item, dict) else getattr(item, "compartment_name", None))
            or configured_compartment_names.get(cached.compartment_id)
        )
        cached.lifecycle_state = item.get("lifecycle_state") if isinstance(item, dict) else getattr(item, "lifecycle_state", None)
        cached.refreshed_at = now
    if found:
        session.query(OciBucketCache).filter(OciBucketCache.bucket_ocid.not_in(found)).delete(synchronize_session=False)
    else:
        session.query(OciBucketCache).delete(synchronize_session=False)
    record_event(session, "OCI_BUCKET_CACHE_REFRESHED", f"OCI Resource Search cached {len(found)} bucket(s)")
    session.commit()
    return {"buckets": len(found), "refreshed_at": now}


@app.get("/api/aws-secrets")
def list_aws_secret_cache(session: Session = Depends(get_session)) -> dict:
    secrets = list(session.scalars(select(AwsSecretCache).order_by(AwsSecretCache.name, AwsSecretCache.secret_ocid)))
    return {"secrets": [{"ocid": item.secret_ocid, "name": item.name, "compartment_id": item.compartment_id,
                          "schema_version": item.schema_version, "connection_name": item.connection_name,
                          "aws_account_id": item.aws_account_id, "default_region": item.default_region,
                          "valid": item.valid, "validation_error": item.validation_error,
                          "refreshed_at": item.refreshed_at} for item in secrets],
            "compatible": sum(1 for item in secrets if item.valid),
            "refreshed_at": max((item.refreshed_at for item in secrets), default=None)}


@app.post("/api/aws-secrets/refresh")
def refresh_aws_secret_cache(session: Session = Depends(get_session)) -> dict:
    """Explicitly inspect readable Secrets and cache only compatibility metadata."""
    try:
        import oci
        signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
        search = oci.resource_search.ResourceSearchClient({}, signer=signer)
        secrets_client = oci.secrets.SecretsClient({}, signer=signer)
        query = OCI_VAULT_SECRET_SEARCH_QUERY
        response = search.search_resources(oci.resource_search.models.StructuredSearchDetails(query=query))
        listed = list(response.data.items)
        while response.next_page:
            response = search.search_resources(oci.resource_search.models.StructuredSearchDetails(query=query), page=response.next_page)
            listed.extend(response.data.items)
    except Exception as error:
        raise HTTPException(status_code=502, detail=f"OCI Secret discovery failed: {type(error).__name__}") from error

    now, seen, compatible = utcnow(), set(), 0
    for secret in listed:
        secret_ocid = getattr(secret, "identifier", None)
        if not secret_ocid:
            continue
        seen.add(secret_ocid)
        cached = session.scalar(select(AwsSecretCache).where(AwsSecretCache.secret_ocid == secret_ocid))
        if not cached:
            cached = AwsSecretCache(secret_ocid=secret_ocid, name=getattr(secret, "display_name", secret_ocid), compartment_id=getattr(secret, "compartment_id", ""))
            session.add(cached)
        cached.name, cached.compartment_id, cached.refreshed_at = getattr(secret, "display_name", secret_ocid), getattr(secret, "compartment_id", ""), now
        cached.valid, cached.validation_error = False, None
        cached.schema_version = cached.connection_name = cached.aws_account_id = cached.default_region = None
        try:
            bundle = secrets_client.get_secret_bundle(secret_ocid).data
            payload = parse_aws_connection_payload(base64.b64decode(bundle.secret_bundle_content.content).decode("utf-8").strip())
            cached.schema_version = payload["schema_version"]
            # v2 intentionally keeps no display name in its JSON.  OCI Vault
            # is the source of truth for the name shown at discovery and
            # registration; legacy payloads retain their historical field.
            cached.connection_name = payload.get("connection_name") or cached.name
            cached.aws_account_id = payload["aws_account_id"]
            cached.default_region = payload.get("default_region")
            cached.valid, compatible = True, compatible + 1
        except Exception as error:
            cached.validation_error = safe_aws_secret_validation_summary(error)
    if seen:
        session.query(AwsSecretCache).filter(AwsSecretCache.secret_ocid.not_in(seen)).delete(synchronize_session=False)
    else:
        session.query(AwsSecretCache).delete(synchronize_session=False)
    record_event(session, "AWS_SECRET_CACHE_REFRESHED", f"Checked {len(seen)} readable OCI Secret(s); {compatible} match AWS connection schema v{AWS_CONNECTION_SCHEMA_VERSION}")
    session.commit()
    return {"secrets": len(seen), "compatible": compatible, "refreshed_at": now}


@app.get("/api/aws-connections")
def list_aws_connections(session: Session = Depends(get_session)) -> list[dict]:
    return [connection_summary(session, item) for item in session.scalars(select(AwsConnection).order_by(AwsConnection.id))]


def aws_connection_region_dict(region: AwsConnectionRegion) -> dict:
    return {"id": region.id, "aws_connection_id": region.aws_connection_id,
            "aws_region": region.aws_region, "control_bucket": region.control_bucket,
            "sts_endpoint_url": region.sts_endpoint_url, "s3_endpoint_url": region.s3_endpoint_url,
            "s3control_endpoint_url": region.s3control_endpoint_url,
            "s3_addressing_style": region.s3_addressing_style,
            "tls_ca_bundle_path": region.tls_ca_bundle_path, "active": region.active,
            "created_at": region.created_at, "updated_at": region.updated_at}


def apply_aws_connection_region(region: AwsConnectionRegion, payload: AwsConnectionRegionCreate) -> None:
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", payload.control_bucket.strip()):
        raise HTTPException(status_code=422, detail="control_bucket is not a valid S3 bucket name")
    try:
        profile = parse_secret_private_endpoint({
            "sts_endpoint_url": payload.sts_endpoint_url, "s3_endpoint_url": payload.s3_endpoint_url,
            "s3control_endpoint_url": payload.s3control_endpoint_url,
            "s3_addressing_style": payload.s3_addressing_style,
            "tls_ca_bundle_path": payload.tls_ca_bundle_path,
        })
    except ValueError as error:
        raise HTTPException(status_code=422, detail=safe_aws_secret_validation_summary(error)) from error
    region.aws_region, region.control_bucket = payload.aws_region.strip(), payload.control_bucket.strip()
    for field, value in profile.items():
        setattr(region, field, value)


@app.get("/api/aws-connections/{connection_id}/regions")
def list_aws_connection_regions(connection_id: int, session: Session = Depends(get_session)) -> list[dict]:
    connection_or_404(session, connection_id)
    return [aws_connection_region_dict(item) for item in session.scalars(select(AwsConnectionRegion).where(
        AwsConnectionRegion.aws_connection_id == connection_id
    ).order_by(AwsConnectionRegion.aws_region, AwsConnectionRegion.id))]


@app.post("/api/aws-connections/{connection_id}/regions", status_code=201)
def create_aws_connection_region(connection_id: int, payload: AwsConnectionRegionCreate,
                                 session: Session = Depends(get_session)) -> dict:
    connection = connection_or_404(session, connection_id)
    region = AwsConnectionRegion(aws_connection_id=connection.id, aws_region=payload.aws_region.strip())
    apply_aws_connection_region(region, payload)
    session.add(region)
    try:
        session.flush()
    except IntegrityError as error:
        raise HTTPException(status_code=409, detail="This AWS region is already configured for the connection") from error
    record_event(session, "AWS_CONNECTION_REGION_CREATED",
                 f"AWS region '{region.aws_region}' configured for connection '{connection.label}'")
    session.commit()
    return aws_connection_region_dict(region)


@app.put("/api/aws-connections/{connection_id}/regions/{region_id}")
def update_aws_connection_region(connection_id: int, region_id: int, payload: AwsConnectionRegionUpdate,
                                 session: Session = Depends(get_session)) -> dict:
    connection = connection_or_404(session, connection_id)
    region = session.scalar(select(AwsConnectionRegion).where(
        AwsConnectionRegion.id == region_id, AwsConnectionRegion.aws_connection_id == connection.id
    ))
    if not region:
        raise HTTPException(status_code=404, detail="AWS connection region not found")
    if region.sources and region.aws_region != payload.aws_region.strip():
        raise HTTPException(status_code=409, detail="A region with sources cannot be renamed")
    apply_aws_connection_region(region, payload)
    region.active = payload.active
    record_event(session, "AWS_CONNECTION_REGION_UPDATED",
                 f"AWS region '{region.aws_region}' updated for connection '{connection.label}'")
    session.commit()
    return aws_connection_region_dict(region)


@app.get("/api/aws-connections/{connection_id}/roles")
def get_aws_connection_roles(connection_id: int, session: Session = Depends(get_session)) -> dict:
    connection = connection_or_404(session, connection_id)
    roles = {"migration_role_arn": connection.migration_role_arn,
             "batch_operations_role_arn": connection.batch_operations_role_arn}
    if (not all(roles.values()) and not is_retired_secret_reference(connection.secret_ocid)):
        try:
            secret = aws_secret_payload(connection.secret_ocid)
            for field in roles:
                roles[field] = roles[field] or secret.get(field, "")
        except Exception:
            # Roles saved on the connection remain readable even if OCI Vault
            # is temporarily unavailable or the legacy Secret was replaced.
            pass
    return roles


@app.put("/api/aws-connections/{connection_id}/roles")
def update_aws_connection_roles(connection_id: int, payload: AwsConnectionRolesUpdate,
                                session: Session = Depends(get_session)) -> dict:
    connection = connection_or_404(session, connection_id)
    for field, value in payload.model_dump().items():
        if not re.fullmatch(rf"arn:(aws|aws-us-gov|aws-cn):iam::{connection.aws_account_id}:role/.+", value.strip()):
            raise HTTPException(status_code=422, detail=f"{field} must be a role ARN for aws_account_id")
        setattr(connection, field, value.strip())
    record_event(session, "AWS_CONNECTION_ROLES_UPDATED",
                 f"AWS roles updated for connection '{connection.label}'")
    session.commit()
    return {"migration_role_arn": connection.migration_role_arn,
            "batch_operations_role_arn": connection.batch_operations_role_arn}


@app.get("/api/aws-connections/{connection_id}/permission-template")
def get_aws_connection_permission_template(connection_id: int,
                                           role: str = Query(pattern="^(MIGRATION|BATCH_OPERATION)$"),
                                           session: Session = Depends(get_session)) -> dict:
    """Return the IAM policy for all active sources using one AWS connection."""
    return aws_connection_permission_template(session, connection_or_404(session, connection_id), role)


@app.post("/api/aws-connections", status_code=201)
def create_aws_connection(payload: AwsConnectionCreate, session: Session = Depends(get_session)) -> dict:
    cached = session.scalar(select(AwsSecretCache).where(AwsSecretCache.secret_ocid == payload.secret_ocid, AwsSecretCache.valid.is_(True)))
    if not cached:
        raise HTTPException(status_code=422, detail="Refresh OCI Secrets and choose a compatible AWS connection Secret")
    previous = session.scalar(select(AwsConnection).where(AwsConnection.secret_ocid == payload.secret_ocid))
    if previous and previous.archived_at is None:
        raise HTTPException(status_code=409, detail="This Secret is already registered as an active AWS connection")
    connection_label = cached.name.strip()
    if session.scalar(select(AwsConnection.id).where(AwsConnection.label == connection_label)):
        raise HTTPException(status_code=409, detail="AWS connection label already exists")
    try:
        secret = aws_secret_payload(payload.secret_ocid)
    except Exception as error:
        raise HTTPException(status_code=422, detail=f"AWS connection Secret is no longer compatible: {type(error).__name__}") from error
    # Keep the registration path tolerant of callers that supplied a parsed
    # schema-v1 payload directly (some integrations do this during startup).
    legacy_profile = bool(secret.get("legacy_operational_profile") or
                          secret.get("schema_version") == AWS_CONNECTION_LEGACY_SCHEMA_VERSION)
    duplicate_bucket = legacy_profile and session.scalar(select(AwsConnection.id).where(
        AwsConnection.aws_account_id == secret["aws_account_id"], AwsConnection.control_bucket == secret["control_bucket"]
    ))
    if duplicate_bucket:
        raise HTTPException(status_code=409, detail="This AWS account/control bucket pair is already registered")
    requested_endpoint_values = (payload.sts_endpoint_url, payload.s3_endpoint_url, payload.s3control_endpoint_url)
    request_has_endpoint = any(value and value.strip() for value in requested_endpoint_values)
    secret_endpoint = secret.get("private_endpoint") or {}
    secret_profile = secret_endpoint_configuration(secret)
    endpoint_source = ({"sts_endpoint_url": payload.sts_endpoint_url,
                        "s3_endpoint_url": payload.s3_endpoint_url,
                        "s3control_endpoint_url": payload.s3control_endpoint_url}
                       if request_has_endpoint else secret_endpoint)
    endpoints = {field: normalized_private_endpoint(endpoint_source.get(field), field)
                 for field in ("sts_endpoint_url", "s3_endpoint_url", "s3control_endpoint_url")}
    # AWS S3 Interface Endpoints use the same VPCE suffix for their documented
    # bucket and S3 Control hostnames.  An explicit S3 Control endpoint always
    # wins; an unrecognised/custom S3 hostname deliberately retains the public
    # S3 Control SDK default instead of guessing an internal DNS convention.
    if not endpoints["s3control_endpoint_url"]:
        endpoints["s3control_endpoint_url"] = derived_s3control_endpoint(endpoints["s3_endpoint_url"])
    ca_bundle = ((payload.tls_ca_bundle_path or "").strip() or
                 (secret_endpoint.get("tls_ca_bundle_path") if not request_has_endpoint else None))
    if ca_bundle and not os.path.isabs(ca_bundle):
        raise HTTPException(status_code=422, detail="tls_ca_bundle_path must be an absolute infrastructure path")
    if previous:
        previous.secret_ocid = retired_secret_reference(previous)
        record_event(
            session,
            "AWS_CONNECTION_SECRET_RELEASED",
            f"Archived AWS connection '{previous.label}' retained as a frozen historical record; its OCI Secret was released for a new connection",
        )
        session.flush()
    connection = AwsConnection(label=connection_label, secret_ocid=payload.secret_ocid,
                               aws_account_id=secret["aws_account_id"],
                               default_region=secret.get("default_region", ""),
                               control_bucket=secret.get("control_bucket", ""),
                               migration_role_arn=secret.get("migration_role_arn", ""),
                               batch_operations_role_arn=secret.get("batch_operations_role_arn", ""),
                               s3_addressing_style=(payload.s3_addressing_style if request_has_endpoint
                                                    else secret_profile["s3_addressing_style"]),
                               tls_ca_bundle_path=ca_bundle, **endpoints)
    session.add(connection)
    session.flush()
    if legacy_profile:
        session.add(AwsConnectionRegion(
            aws_connection_id=connection.id, aws_region=connection.default_region,
            control_bucket=connection.control_bucket, **connection_endpoint_configuration(connection),
        ))
    record_event(session, "AWS_CONNECTION_CREATED", f"AWS connection '{connection.label}' registered for account {connection.aws_account_id}")
    session.commit()
    return connection_summary(session, connection)


@app.post("/api/aws-connections/{connection_id}/archive")
def archive_aws_connection(connection_id: int, session: Session = Depends(get_session)) -> dict:
    connection = connection_or_404(session, connection_id)
    if not session.scalar(select(Source.id).where(Source.aws_connection_id == connection.id)):
        raise HTTPException(status_code=409, detail="An unused AWS connection should be deleted, not archived")
    connection.archived_at = utcnow()
    record_event(session, "AWS_CONNECTION_ARCHIVED", f"AWS connection '{connection.label}' archived; historical sources retained")
    session.commit()
    return connection_summary(session, connection)


@app.post("/api/aws-connections/{connection_id}/precheck")
def precheck_aws_connection(connection_id: int, session: Session = Depends(get_session)) -> dict:
    """Validate one connection with STS and its control bucket, never listing source data."""
    connection = connection_or_404(session, connection_id)
    try:
        payload = aws_secret_payload(connection.secret_ocid)
        import boto3
        from botocore.config import Config
        config = Config(connect_timeout=10, read_timeout=30, retries={"max_attempts": 3, "mode": "standard"})
        bootstrap = boto3.Session(aws_access_key_id=payload["bootstrap_access_key_id"], aws_secret_access_key=payload["bootstrap_secret_access_key"], region_name=payload["default_region"])
        assumed = bootstrap.client("sts", **aws_client_options(connection, "sts", config)).assume_role(RoleArn=connection_role_arn(connection, payload, "MIGRATION"), RoleSessionName="raijin-connection-precheck", DurationSeconds=900)["Credentials"]
        role = boto3.Session(aws_access_key_id=assumed["AccessKeyId"], aws_secret_access_key=assumed["SecretAccessKey"], aws_session_token=assumed["SessionToken"], region_name=payload["default_region"])
        account_id = role.client("sts", **aws_client_options(connection, "sts", config)).get_caller_identity()["Account"]
        if account_id != connection.aws_account_id or account_id != payload["aws_account_id"]:
            raise RuntimeError("Assumed account does not match registered connection")
        role.client("s3", **aws_client_options(connection, "s3", config)).head_bucket(Bucket=connection.control_bucket)
    except Exception as error:
        record_event(session, "AWS_CONNECTION_PRECHECK_FAILED", f"AWS connection '{connection.label}' pre-check failed: {safe_aws_error_summary(error)}")
        session.commit()
        raise HTTPException(status_code=422, detail=f"AWS connection pre-check failed: {safe_aws_error_summary(error)}") from error
    record_event(session, "AWS_CONNECTION_PRECHECK_VALIDATED", f"AWS connection '{connection.label}' validated for account {account_id}")
    session.commit()
    return {"id": connection.id, "status": "VALIDATED", "aws_account_id": account_id, "control_bucket": connection.control_bucket}


@app.get("/api/aws-connections/{connection_id}/configuration")
def get_aws_connection_configuration(connection_id: int, session: Session = Depends(get_session)) -> dict:
    connection = connection_or_404(session, connection_id)
    if connection.archived_at and is_retired_secret_reference(connection.secret_ocid):
        return {
            "id": connection.id, "label": connection.label,
            "secret_ocid": None, "schema_version": None,
            "connection_name": connection.label,
            "aws_account_id": connection.aws_account_id,
            "default_region": connection.default_region,
            "migration_role_arn": "Unavailable in frozen metadata",
            "batch_operations_role_arn": "Unavailable in frozen metadata",
            "control_bucket": connection.control_bucket,
            "private_endpoint": connection_endpoint_configuration(connection),
            "redacted_fields": ["bootstrap_access_key_id", "bootstrap_secret_access_key"],
            "historical_snapshot": True,
        }
    try:
        return aws_connection_configuration(connection, aws_secret_payload(connection.secret_ocid))
    except Exception as error:
        raise HTTPException(status_code=422, detail=f"AWS connection Secret is no longer compatible: {type(error).__name__}") from error


@app.get("/api/aws-connections/{connection_id}/cost-pricing")
def get_cost_pricing(connection_id: int, session: Session = Depends(get_session)) -> dict:
    connection_or_404(session, connection_id)
    pricing = pricing_or_create(session, connection_id)
    session.commit()
    return pricing_dict(pricing)


@app.put("/api/aws-connections/{connection_id}/cost-pricing")
def update_cost_pricing(connection_id: int, payload: CostPricingUpdate, session: Session = Depends(get_session)) -> dict:
    connection = connection_or_404(session, connection_id)
    pricing = pricing_or_create(session, connection_id)
    for field, value in payload.model_dump().items():
        if field in PRICING_RATE_FIELDS:
            value = internal_rate_value(field, value)
        setattr(pricing, field, value)
    record_event(session, "COST_PRICING_UPDATED", f"Cost pricing updated for AWS connection '{connection.label}'", source_id=None)
    session.commit()
    return pricing_dict(pricing)


@app.get("/api/aws-connections/{connection_id}/operational-limits")
def get_aws_connection_operational_limits(connection_id: int, session: Session = Depends(get_session)) -> dict:
    connection = connection_or_404(session, connection_id)
    return connection_summary(session, connection)["operational_limits"]


@app.put("/api/aws-connections/{connection_id}/operational-limits")
def update_aws_connection_operational_limits(connection_id: int, payload: AwsConnectionOperationalLimitsUpdate,
                                             session: Session = Depends(get_session)) -> dict:
    connection = connection_or_404(session, connection_id)
    for field, value in payload.model_dump().items():
        setattr(connection, field, value)
    record_event(session, "AWS_CONNECTION_LIMITS_UPDATED",
                 f"API limits updated for AWS connection '{connection.label}': discovery {connection.discovery_requests_per_second}/s, restore polling {connection.restore_poll_requests_per_second}/s with concurrency {connection.restore_poll_concurrency}")
    session.commit()
    return connection_summary(session, connection)["operational_limits"]


@app.get("/api/global-aws-pricing")
def get_global_aws_pricing(session: Session = Depends(get_session)) -> list[dict]:
    regions = active_pricing_regions(session)
    return [global_pricing_summary(session, region) for region in regions]


@app.put("/api/global-aws-pricing/outbound")
def update_global_aws_pricing_outbound(payload: GlobalOutboundCostUpdate,
                                       session: Session = Depends(get_session)) -> dict:
    settings = runtime_settings(session)
    settings.cost_include_aws_transfer_out = payload.include_aws_transfer_out
    record_event(
        session,
        "GLOBAL_AWS_OUTBOUND_COST_UPDATED",
        f"Global AWS outbound cost estimation {'enabled' if payload.include_aws_transfer_out else 'disabled'}",
    )
    session.commit()
    return {"include_aws_transfer_out": settings.cost_include_aws_transfer_out}


@app.post("/api/global-aws-pricing/refresh")
def refresh_global_aws_pricing_now(session: Session = Depends(get_session)) -> dict:
    regions = active_pricing_regions(session)
    if not regions:
        raise HTTPException(status_code=409, detail="No active source region is available for public pricing refresh")
    updated = []
    for region in regions:
        try:
            updated.append(refresh_global_aws_pricing(session, region))
            session.commit()
        except Exception as error:
            session.commit()
            raise HTTPException(status_code=502, detail=f"Public AWS pricing refresh failed for {region}: {type(error).__name__}") from error
    return {"regions": [row.aws_region for row in updated], "refreshed": len(updated)}


@app.post("/api/aws-connections/{connection_id}/sync")
def sync_aws_connection(connection_id: int, session: Session = Depends(get_session)) -> dict:
    """Synchronize the safe Secret metadata and recover failed discovery routes.

    Sources that are already executing retain their frozen endpoint snapshot.
    A failed discovery has not produced a remote mutation, so it can safely be
    rebound to the current connection endpoint after an explicit sync.
    """
    connection = connection_or_404(session, connection_id)
    try:
        secret = aws_secret_payload(connection.secret_ocid)
    except Exception as error:
        raise HTTPException(status_code=422, detail=f"AWS connection Secret is no longer compatible: {type(error).__name__}") from error
    if secret["aws_account_id"] != connection.aws_account_id:
        raise HTTPException(status_code=409, detail="Secret AWS account ID differs from the immutable registered connection")
    if not secret.get("legacy_operational_profile") and secret.get("schema_version") != AWS_CONNECTION_LEGACY_SCHEMA_VERSION:
        raise HTTPException(status_code=409, detail="Secret schema v2 contains credentials only; configure roles and at least one AWS region in the connection")
    profile = secret_endpoint_configuration(secret)
    before = {
        "default_region": connection.default_region,
        "control_bucket": connection.control_bucket,
        **connection_endpoint_configuration(connection),
    }
    connection.default_region, connection.control_bucket = secret["default_region"], secret["control_bucket"]
    connection.migration_role_arn, connection.batch_operations_role_arn = (
        secret["migration_role_arn"], secret["batch_operations_role_arn"]
    )
    for field, value in profile.items():
        setattr(connection, field, value)
    region = session.scalar(select(AwsConnectionRegion).where(
        AwsConnectionRegion.aws_connection_id == connection.id,
        AwsConnectionRegion.aws_region == connection.default_region,
    ))
    if not region:
        region = AwsConnectionRegion(aws_connection_id=connection.id, aws_region=connection.default_region)
        session.add(region)
    region.control_bucket = connection.control_bucket
    for field, value in connection_endpoint_configuration(connection).items():
        setattr(region, field, value)
    cached = session.scalar(select(AwsSecretCache).where(AwsSecretCache.secret_ocid == connection.secret_ocid))
    if cached:
        cached.schema_version = secret["schema_version"]
        cached.connection_name = secret.get("connection_name") or cached.name
        cached.aws_account_id, cached.default_region, cached.valid, cached.validation_error = (
            secret["aws_account_id"], secret.get("default_region"), True, None
        )
        cached.refreshed_at = utcnow()
    changed = [field for field, old in before.items() if getattr(connection, field) != old]
    refreshed_sources = list(session.scalars(select(Source).where(
        Source.aws_connection_id == connection.id,
        Source.archived_at.is_(None),
        Source.status == "DISCOVERY_FAILED",
    )))
    for source in refreshed_sources:
        freeze_source_endpoint_configuration(source, connection)
        record_event(
            session,
            "SOURCE_AWS_ENDPOINT_SYNCED",
            f"Source '{source.name}' adopted the current AWS endpoint profile after failed discovery.",
            source_id=source.id,
        )
    record_event(
        session,
        "AWS_CONNECTION_SYNCED",
        f"AWS connection '{connection.label}' synchronized from its current Secret version; changed: {', '.join(changed) or 'none'}; failed-discovery source routes refreshed: {len(refreshed_sources)}",
    )
    session.commit()
    return {
        "connection": connection_summary(session, connection),
        "changed": changed,
        "failed_discovery_sources_refreshed": len(refreshed_sources),
        "configuration": aws_connection_configuration(connection, secret),
    }


@app.delete("/api/aws-connections/{connection_id}")
def delete_aws_connection(connection_id: int, session: Session = Depends(get_session)) -> dict:
    connection = connection_or_404(session, connection_id)
    if session.scalar(select(Source.id).where(Source.aws_connection_id == connection.id)):
        raise HTTPException(status_code=409, detail="An AWS connection with sources must be archived, not deleted")
    session.delete(connection)
    record_event(session, "AWS_CONNECTION_DELETED", f"Unused AWS connection '{connection.label}' deleted")
    session.commit()
    return {"id": connection_id, "deleted": True}


def source_inventory_is_observed(source: Source, object_count: int, *,
                                 successful_discovery_job: bool = False) -> bool:
    """Return whether a source has durable evidence of a completed inventory.

    A source can legitimately contain zero objects.  Newer discoveries persist
    ``discovery_completed_at`` for that case, while inventories completed by
    earlier releases may only retain the terminal ``DISCOVERED`` status.  A
    durable successful queue job or a completed discovery generation are also
    authoritative: a later UI/state reset must never turn an empty completed
    discovery into a false ``inventário ausente`` warning.
    """
    return bool(
        object_count
        or source.discovery_completed_at is not None
        or source.status == "DISCOVERED"
        or int(source.discovery_generation or 0) > 0
        or successful_discovery_job
    )


def migration_project_completion_evidence(session: Session, project: MigrationProject,
                                          sources: list[Source] | None = None) -> dict:
    """Derive project completion from the same durable evidence as a source.

    A terminal wave alone is not proof of delivery: a project is complete only
    after every current object is either deeply verified or accepted by the
    normal OCI delivery-integrity path.  This remains a read model: no source,
    wave, object or audit record is mutated while reporting it.
    """
    sources = sources if sources is not None else list(session.scalars(select(Source).where(
        Source.migration_project_id == project.id
    ).order_by(Source.id)))
    source_ids = [source.id for source in sources]
    totals: dict[int, tuple[int, int, int, int, int]] = {}
    successful_discovery_source_ids: set[int] = set()
    if source_ids:
        successful_discovery_source_ids = set(session.scalars(select(DiscoveryJob.source_id).where(
            DiscoveryJob.source_id.in_(source_ids),
            DiscoveryJob.state == TaskState.SUCCEEDED,
        ).distinct()))
        for source_id, count, transferred, verified, accepted, failed in session.execute(select(
            ObjectRecord.source_id,
            func.count(ObjectRecord.id),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]), 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state == ObjectState.VERIFIED, 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.delivery_integrity_status == "OCI_ACCEPTED", 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state == ObjectState.FAILED, 1), else_=0)), 0),
        ).where(
            ObjectRecord.source_id.in_(source_ids), ObjectRecord.is_current_revision.is_(True)
        ).group_by(ObjectRecord.source_id)):
            totals[int(source_id)] = tuple(int(value or 0) for value in (
                count, transferred, verified, accepted, failed
            ))
    pending_audits = set(session.scalars(select(Wave.source_id).join(Task).where(
        Wave.source_id.in_(source_ids) if source_ids else False,
        Task.kind == "VERIFY_INTEGRITY",
        Task.state.in_([TaskState.READY, TaskState.RUNNING]),
    ))) if source_ids else set()
    entries: list[dict] = []
    for source in sources:
        count, transferred, verified, accepted, failed = totals.get(source.id, (0, 0, 0, 0, 0))
        # An empty bucket is a valid discovery result.  Object rows prove an
        # inventory when they exist; completed discoveries retain either the
        # current completion timestamp or the legacy DISCOVERED terminal state.
        inventory_observed = source_inventory_is_observed(
            source, count, successful_discovery_job=source.id in successful_discovery_source_ids,
        )
        delivered = inventory_observed and (not count or verified == count or (
            transferred == count and accepted == count
        ))
        blockers: list[str] = []
        if not inventory_observed:
            blockers.append("inventário ausente")
        if failed:
            blockers.append(f"{failed} objeto(s) com falha")
        if source.destination_validation_status == "DIFFERENT":
            blockers.append("destino OCI divergente")
        if count and transferred == count and not delivered:
            blockers.append("integridade de entrega pendente")
        if source.id in pending_audits:
            blockers.append("auditoria profunda pendente")
        entries.append({
            "source_id": source.id, "source_name": source.name,
            "objects": count, "transferred": transferred, "verified": verified,
            "delivery_accepted": accepted, "failed": failed,
            "delivery_complete": delivered,
            "attention": bool(blockers), "blockers": blockers,
        })
    return {
        "sources": entries,
        "all_delivered": bool(entries) and all(entry["delivery_complete"] for entry in entries),
        "has_attention": any(entry["attention"] for entry in entries),
    }


def migration_project_summary(session: Session, project: MigrationProject) -> dict:
    """Return durable project metadata and a derived, non-authoritative state."""
    sources = list(session.scalars(select(Source).where(
        Source.migration_project_id == project.id
    ).order_by(Source.id)))
    source_ids = [source.id for source in sources]
    waves = list(session.scalars(select(Wave).where(Wave.source_id.in_(source_ids)))) if source_ids else []
    wave_statuses = {wave.status for wave in waves}
    completion = migration_project_completion_evidence(session, project, sources)
    scheduler = session.scalar(select(ProjectSchedulerState).where(
        ProjectSchedulerState.project_id == project.id
    ))
    if project.archived_at:
        derived_state = "ARCHIVED"
    elif project.status == "PAUSED":
        derived_state = "PAUSED"
    elif any(source.status == "DISCOVERING" for source in sources):
        derived_state = "DISCOVERING"
    elif wave_statuses.intersection({"RESTORING", "RESTORE_DRAINING", "TRANSFERRING", "TRANSFER_DRAINING"}):
        derived_state = "RUNNING"
    # Missing inventory is expected while a newly configured project is
    # waiting for its first discovery.  It is not a completion reservation
    # and must not make an untouched project look terminal.
    elif sources and not waves and any(source.status == "CONFIGURED" for source in sources):
        derived_state = "CONFIGURED"
    elif (completion["has_attention"] or wave_statuses.intersection(
            {"FAILED", "RESTORE_REAPPROVAL_REQUIRED", "TRANSFERRED_WITH_ERRORS", "VERIFICATION_FAILED"})):
        derived_state = "COMPLETED_WITH_ATTENTION"
    elif completion["all_delivered"]:
        derived_state = "COMPLETED"
    elif sources and all(source.status == "DISCOVERED" for source in sources):
        derived_state = "READY"
    else:
        derived_state = "CONFIGURED"
    return {
        "id": project.id,
        "name": project.name,
        "status": derived_state,
        "selection_policy": project.selection_policy,
        "archived_at": project.archived_at,
        "created_at": project.created_at,
        "updated_at": project.updated_at,
        "source_count": len(sources),
        "completion": completion,
        "scheduler": {
            "selection_count": int(scheduler.selection_count or 0) if scheduler else 0,
            "last_selected_at": scheduler.last_selected_at if scheduler else None,
            "fairness": "least-recently-selected when priority and expiry are equivalent",
        },
        "sources": [{
            "id": source.id,
            "name": source.name,
            "destination_bucket": source.destination_bucket,
            "destination_prefix": normalize_destination_prefix(source.destination_prefix),
            "destination_identity_copy": bool(source.destination_identity_copy),
            "route_locked": source_route_is_locked(session, source.id),
        } for source in sources],
    }


def migration_project_metrics(session: Session, project: MigrationProject,
                              *, include_costs: bool = False) -> dict:
    """Aggregate project evidence without changing source/wave ownership."""
    sources = list(session.scalars(select(Source).where(
        Source.migration_project_id == project.id
    ).order_by(Source.id)))
    source_ids = [source.id for source in sources]
    object_totals = {"objects": 0, "bytes": 0, "transferred_objects": 0,
                     "transferred_bytes": 0, "verified_objects": 0,
                     "failed_objects": 0}
    classes: dict[str, dict[str, int]] = {}
    if source_ids:
        rows = session.execute(select(
            ObjectRecord.storage_class,
            func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]), 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]), ObjectRecord.size_bytes), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state == ObjectState.VERIFIED, 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state == ObjectState.FAILED, 1), else_=0)), 0),
        ).where(
            ObjectRecord.source_id.in_(source_ids), ObjectRecord.is_current_revision.is_(True)
        ).group_by(ObjectRecord.storage_class)).all()
        for storage_class, count, size, transferred, transferred_bytes, verified, failed in rows:
            label = str(storage_class or "UNKNOWN")
            classes[label] = {"objects": int(count or 0), "bytes": int(size or 0)}
            object_totals["objects"] += int(count or 0)
            object_totals["bytes"] += int(size or 0)
            object_totals["transferred_objects"] += int(transferred or 0)
            object_totals["transferred_bytes"] += int(transferred_bytes or 0)
            object_totals["verified_objects"] += int(verified or 0)
            object_totals["failed_objects"] += int(failed or 0)
    waves = list(session.scalars(select(Wave).where(Wave.source_id.in_(source_ids)).order_by(Wave.id))) if source_ids else []
    metrics = {
        **migration_project_summary(session, project),
        "inventory": object_totals,
        "storage_classes": classes,
        "discovery_elapsed_seconds": int(sum(float(source.discovery_elapsed_seconds or 0) for source in sources)),
        "waves": {
            "total": len(waves),
            "by_status": {status: sum(wave.status == status for wave in waves) for status in sorted({wave.status for wave in waves})},
        },
        "sources_detail": [{
            "id": source.id, "name": source.name, "s3_bucket": source.s3_bucket,
            "aws_region": source.aws_region, "s3_prefixes": source_prefix_values(source),
            "destination_bucket": source.destination_bucket,
            "destination_prefix": normalize_destination_prefix(source.destination_prefix),
            "destination_identity_copy": bool(source.destination_identity_copy),
            "discovery_status": source.status,
            "destination_validation_status": source.destination_validation_status,
        } for source in sources],
    }
    if include_costs:
        estimates = [wave_cost_estimate(session, wave) for wave in waves]
        metrics["cost"] = {
            "currency": next((estimate["currency"] for estimate in estimates), "USD"),
            "waves": len(estimates),
            "one_time": round(sum(float(estimate["totals"]["one_time"] or 0) for estimate in estimates), 6),
            "recurring_monthly": round(sum(float(estimate["totals"]["recurring_monthly"] or 0) for estimate in estimates), 6),
            "optional_deep_audit": round(sum(float(estimate["totals"]["optional_deep_audit"] or 0) for estimate in estimates), 6),
            "complete": all(bool(estimate["complete"]) for estimate in estimates),
            "note": "Soma de estimativas por wave; custos não são rateados entre sources.",
        }
    return metrics


@app.get("/api/migration-projects")
def list_migration_projects(session: Session = Depends(get_session)) -> list[dict]:
    projects = list(session.scalars(select(MigrationProject).order_by(MigrationProject.id)))
    return [migration_project_summary(session, project) for project in projects]


@app.get("/api/migration-projects/{project_id}/summary")
def migration_project_report(project_id: int, include_costs: bool = False,
                             session: Session = Depends(get_session)) -> dict:
    return migration_project_metrics(session, migration_project_or_404(session, project_id),
                                     include_costs=include_costs)


def build_project_aws_permission_report(session: Session, project: MigrationProject) -> dict:
    """Run the non-writing AWS probes and return their sanitized evidence."""
    sources = list(session.scalars(select(Source).where(
        Source.migration_project_id == project.id, Source.archived_at.is_(None)
    ).order_by(Source.name, Source.id)))
    grouped: dict[int | None, list[Source]] = {}
    for source in sources:
        grouped.setdefault(source.aws_connection_id, []).append(source)
    connection_reports: list[dict] = []
    reports: list[dict] = []
    for connection_id, grouped_sources in grouped.items():
        connection = grouped_sources[0].aws_connection if connection_id is not None else None
        if connection is None:
            connection_report = {
                "connection_id": None, "connection_label": "Sem conexão AWS", "control_bucket": None,
                "checks": [{"capability": "Configuração da conexão AWS", "permission": "sts:AssumeRole",
                            "resource": "—", "method": "CONFIGURATION", "status": "FAILED",
                            "evidence": {"message": "Uma ou mais sources não possuem conexão AWS."}}],
            }
            s3 = iam = payload = None
        else:
            connection_report, s3, iam, payload = project_connection_aws_permission_report(connection, grouped_sources)
        for check in connection_report["checks"]:
            check["scope"], check["scope_id"] = "CONNECTION", connection_id
            capability = str(check.get("capability") or "")
            check["role"] = "BATCH_OPERATION" if capability in {
                "Ler manifesto pelo S3 Batch Operations", "Gravar relatório pelo S3 Batch Operations",
            } else "MIGRATION"
        existing_restore_test = session.scalar(select(Wave).join(Source).where(
            Source.aws_connection_id == connection_id,
            Source.migration_project_id == project.id,
            Wave.planner_mode.in_(("PERMISSION_PREFLIGHT", "PERMISSION_OPERATIONAL")),
        ).order_by(Wave.id.desc()).limit(1)) if connection_id is not None else None
        candidates = [(permission_restore_candidate(session, source), source) for source in grouped_sources]
        candidates = [(candidate, source) for candidate, source in candidates if candidate]
        selected_candidate = min(candidates, key=lambda item: (item[0].size_bytes, item[0].object_key)) if candidates else None
        connection_report["restore_test"] = (
            {"existing_wave_id": existing_restore_test.id, "wave_name": existing_restore_test.name,
             "source_id": existing_restore_test.source_id,
             "source_name": existing_restore_test.source.name,
             "eligible": True,
             "status": existing_restore_test.status}
            if existing_restore_test else (
                {**permission_restore_candidate_summary(session, selected_candidate[1]),
                 "source_id": selected_candidate[1].id, "source_name": selected_candidate[1].name,
                 "eligible": True}
                if selected_candidate else {
                    "source_id": None, "source_name": None, "eligible": False,
                    "reason": (
                        "Nenhum objeto descoberto, desatribuído e comprovadamente arquivado está disponível "
                        "nesta conexão para criar a certificação real de restore."
                    ),
                }
            )
        )
        connection_report["intelligent_tiering_archive_probe"] = intelligent_tiering_archive_probe_summary(
            session, project, connection_id
        )
        certified = session.scalar(select(Event).where(
            Event.wave_id == existing_restore_test.id,
            Event.kind == "BATCH_OPERATION_PERMISSION_CERTIFIED",
        ).order_by(Event.id.desc()).limit(1)) if existing_restore_test else None
        if certified:
            connection_report["checks"].extend([
                {
                    "capability": "Submeter job Batch e delegar role (certificação operacional)",
                    "permission": "iam:PassRole · s3control:CreateJob · s3:PutObject",
                    "resource": f"wave #{existing_restore_test.id}",
                    "method": "BATCH_COMPLETION_REPORT", "status": "PASSED",
                    "evidence": {"message": "Job Batch executado e aceito; o manifesto produtivo foi usado pela AWS."},
                    "validated_at": certified.created_at,
                    "scope": "CONNECTION", "scope_id": connection_id, "role": "MIGRATION",
                },
                {
                    "capability": "Executar restore Batch e processar manifesto/relatório",
                    "permission": "s3:GetObject · s3:PutObject · s3:RestoreObject",
                    "resource": f"wave #{existing_restore_test.id}",
                    "method": "BATCH_COMPLETION_REPORT", "status": "PASSED",
                    "evidence": {"message": "O relatório Batch confirmou o restore aceito por objeto; a wave produtiva continua para disponibilidade e cópia OCI."},
                    "validated_at": certified.created_at,
                    "scope": "CONNECTION", "scope_id": connection_id, "role": "BATCH_OPERATION",
                },
            ])
        connection_reports.append(connection_report)
        source_reports = [project_source_aws_permission_report(
            session, source, s3=s3, payload=payload,
            connection_preflight_failed=connection is not None and payload is None,
        ) for source in grouped_sources]
        for source_report in source_reports:
            for check in source_report["checks"]:
                check["scope"], check["scope_id"], check["role"] = "SOURCE", source_report["source_id"], "MIGRATION"
                if check.get("permission") == "s3:RestoreObject":
                    check["role"] = "BATCH_OPERATION"
        reports.extend(source_reports)
    checks = [check for report in connection_reports + reports for check in report["checks"]]
    report_generated_at = utcnow()
    for check in checks:
        check.setdefault("validated_at", report_generated_at)
    counts = {status: sum(check["status"] == status for check in checks)
              for status in ("PASSED", "FAILED", "UNKNOWN")}
    operational_certification_complete = bool(connection_reports) and all(any(
        check.get("method") == "BATCH_COMPLETION_REPORT" and check.get("role") == "BATCH_OPERATION"
        for check in connection_report["checks"]
    ) for connection_report in connection_reports)
    return {
        "project_id": project.id, "project_name": project.name, "generated_at": report_generated_at,
        "safe_no_write": True,
        "ready": bool(sources) and counts["FAILED"] == 0 and counts["UNKNOWN"] == 0 and operational_certification_complete,
        "operational_certification_complete": operational_certification_complete,
        "counts": counts, "connections": connection_reports, "sources": reports,
        "note": ("A role e o bucket de controle são avaliados uma vez por conexão AWS. Cada source testa seu bucket, "
                 "prefixos e uma leitura real de até 1 byte. A certificação operacional cria uma "
                 "wave produtiva aprovada pelo operador; quando o relatório Batch aceita o restore por objeto, a role "
                 "Batch é certificada e a wave continua até a cópia OCI."),
    }


def _policy_object_arns(bucket_arn: str, prefixes: list[str]) -> list[str]:
    """Return the least-broad object ARNs that cover the configured source prefixes."""
    return sorted({f"{bucket_arn}/{prefix}*" if prefix else f"{bucket_arn}/*" for prefix in prefixes})


def _policy_list_prefixes(prefixes: list[str]) -> list[str] | None:
    """Build an S3 ListBucket prefix condition, unless the source covers the whole bucket."""
    if any(not prefix for prefix in prefixes):
        return None
    return sorted({value for prefix in prefixes for value in (prefix, f"{prefix}*")})


def project_aws_permission_templates(session: Session, project: MigrationProject, role: str) -> dict:
    """Generate reviewable least-privilege IAM policies from the project's active sources.

    The result deliberately contains one policy per AWS connection: IAM roles,
    account IDs and control buckets are connection-scoped, even when a project
    happens to use several AWS accounts.
    """
    sources = list(session.scalars(select(Source).where(
        Source.migration_project_id == project.id, Source.archived_at.is_(None)
    ).order_by(Source.name, Source.id)))
    grouped: dict[int, list[Source]] = {}
    for source in sources:
        if source.aws_connection_id is not None:
            grouped.setdefault(source.aws_connection_id, []).append(source)
    if not grouped:
        raise HTTPException(status_code=422, detail="The project has no active source with an AWS connection")

    templates: list[dict] = []
    for connection_id, connection_sources in grouped.items():
        connection = connection_sources[0].aws_connection
        if connection is None:
            continue
        try:
            secret = aws_secret_payload(connection.secret_ocid)
        except Exception as error:
            raise HTTPException(
                status_code=422,
                detail=f"Unable to generate the {role} template for AWS connection '{connection.label}': "
                       f"{safe_aws_secret_validation_summary(error)}",
            ) from error

        source_scopes: dict[str, list[str]] = {}
        for source in connection_sources:
            source_scopes.setdefault(source.s3_bucket, []).extend(source_prefix_values(source))
        # Sources in one project can intentionally overlap.  A policy template
        # must represent their union, not reject that valid project topology.
        source_scopes = {
            bucket: sorted({str(prefix or "").strip().lstrip("/") for prefix in prefixes}) or [""]
            for bucket, prefixes in source_scopes.items()
        }
        source_bucket_arns = [f"arn:aws:s3:::{bucket}" for bucket in sorted(source_scopes)]
        source_object_arns = sorted({arn for bucket, prefixes in source_scopes.items()
                                     for arn in _policy_object_arns(f"arn:aws:s3:::{bucket}", prefixes)})
        control_bucket = source_control_bucket(connection_sources[0], secret)
        control_arn = f"arn:aws:s3:::{control_bucket}"
        # Control buckets are dedicated to Raijin. Keep the operational keys
        # segregated by connection/source, but do not require IAM edits whenever
        # a source is added, archived, or receives a new internal identifier.
        control_object_arns = [f"{control_arn}/*"]

        statements: list[dict] = []
        if role == "MIGRATION":
            statements.append({
                "Sid": "RaijinMigrationSourceBucketLocation",
                "Effect": "Allow", "Action": "s3:GetBucketLocation", "Resource": source_bucket_arns,
            })
            for bucket, prefixes in sorted(source_scopes.items()):
                statement = {
                    "Sid": f"RaijinMigrationList{len(statements) + 1}",
                    "Effect": "Allow", "Action": "s3:ListBucket", "Resource": f"arn:aws:s3:::{bucket}",
                }
                allowed_prefixes = _policy_list_prefixes(prefixes)
                if allowed_prefixes:
                    statement["Condition"] = {"StringLike": {"s3:prefix": allowed_prefixes}}
                statements.append(statement)
            statements.extend([
                {"Sid": "RaijinMigrationReadSourceObjects", "Effect": "Allow",
                 "Action": ["s3:GetObject", "s3:GetObjectVersion"], "Resource": source_object_arns},
                {"Sid": "RaijinMigrationControlBucketLocation", "Effect": "Allow",
                 "Action": "s3:GetBucketLocation", "Resource": control_arn},
                {"Sid": "RaijinMigrationListControlBucket", "Effect": "Allow",
                 "Action": "s3:ListBucket", "Resource": control_arn},
                {"Sid": "RaijinMigrationControlObjects", "Effect": "Allow",
                 "Action": ["s3:GetObject", "s3:PutObject"], "Resource": control_object_arns},
                {"Sid": "RaijinMigrationCreateBatchRestore", "Effect": "Allow",
                 "Action": "s3control:CreateJob", "Resource": "*"},
                {"Sid": "RaijinMigrationPassBatchRole", "Effect": "Allow", "Action": "iam:PassRole",
                 "Resource": connection_role_arn(connection, secret, "BATCH_OPERATION"),
                 "Condition": {"StringEquals": {"iam:PassedToService": "s3.amazonaws.com"}}},
            ])
            target_role_arn = connection_role_arn(connection, secret, "MIGRATION")
        else:
            statements.extend([
                {"Sid": "RaijinBatchRestoreSourceObjects", "Effect": "Allow",
                 "Action": "s3:RestoreObject", "Resource": source_object_arns},
                {"Sid": "RaijinBatchReadManifestsAndWriteReports", "Effect": "Allow",
                 "Action": ["s3:GetObject", "s3:PutObject"], "Resource": control_object_arns},
            ])
            target_role_arn = connection_role_arn(connection, secret, "BATCH_OPERATION")
        templates.append({
            "connection_id": connection.id,
            "connection_label": connection.label,
            "aws_account_id": connection.aws_account_id,
            "target_role_arn": target_role_arn,
            "control_bucket": control_bucket,
            "source_buckets": sorted(source_scopes),
            "policy": {"Version": "2012-10-17", "Statement": statements},
        })
    return {
        "format": "raijin-aws-permission-policy-templates-v1",
        "generated_at": utcnow(), "project_id": project.id, "project_name": project.name,
        "role": role, "templates": templates,
        "note": ("Apply each policy only to its listed target role. The policies are generated from the active "
                 "buckets and prefixes registered in this project; review organization SCPs, bucket policies and "
                 "KMS permissions separately when applicable."),
    }


def aws_connection_permission_template(session: Session, connection: AwsConnection, role: str) -> dict:
    """Generate one connection-scoped policy, using explicit dummy scopes if empty.

    A connection belongs to one AWS account and role pair, whereas its sources
    can belong to many projects.  The policy must therefore aggregate every
    active source attached to the connection rather than depend on a selected
    project.
    """
    sources = list(session.scalars(select(Source).where(
        Source.aws_connection_id == connection.id, Source.archived_at.is_(None)
    ).order_by(Source.name, Source.id)))
    using_dummy_sources = not sources
    if using_dummy_sources:
        source_scopes = {
            "DUMMY-REPLACE-WITH-SOURCE-BUCKET-01": ["DUMMY-REPLACE-WITH-PREFIX-01/"],
            "DUMMY-REPLACE-WITH-SOURCE-BUCKET-02": ["DUMMY-REPLACE-WITH-PREFIX-02/"],
            "DUMMY-REPLACE-WITH-SOURCE-BUCKET-03": [""],
        }
    else:
        source_scopes: dict[str, list[str]] = {}
        for source in sources:
            source_scopes.setdefault(source.s3_bucket, []).extend(source_prefix_values(source))
        source_scopes = {
            bucket: sorted({str(prefix or "").strip().lstrip("/") for prefix in prefixes}) or [""]
            for bucket, prefixes in source_scopes.items()
        }
    try:
        secret = aws_secret_payload(connection.secret_ocid)
    except Exception as error:
        raise HTTPException(
            status_code=422,
            detail=f"Unable to generate the {role} template for AWS connection '{connection.label}': "
                   f"{safe_aws_secret_validation_summary(error)}",
        ) from error
    source_bucket_arns = [f"arn:aws:s3:::{bucket}" for bucket in sorted(source_scopes)]
    source_object_arns = sorted({arn for bucket, prefixes in source_scopes.items()
                                 for arn in _policy_object_arns(f"arn:aws:s3:::{bucket}", prefixes)})
    control_bucket = source_control_bucket(sources[0], secret) if sources else connection.control_bucket
    control_arn = f"arn:aws:s3:::{control_bucket}"
    # The control bucket is exclusive to Raijin. Paths remain segregated in
    # storage, while this role policy deliberately covers the whole bucket.
    control_object_arns = [f"{control_arn}/*"]
    statements: list[dict] = []
    if role == "MIGRATION":
        statements.append({"Sid": "RaijinMigrationSourceBucketLocation", "Effect": "Allow",
                           "Action": "s3:GetBucketLocation", "Resource": source_bucket_arns})
        for bucket, prefixes in sorted(source_scopes.items()):
            statement = {"Sid": f"RaijinMigrationList{len(statements) + 1}", "Effect": "Allow",
                         "Action": "s3:ListBucket", "Resource": f"arn:aws:s3:::{bucket}"}
            allowed_prefixes = _policy_list_prefixes(prefixes)
            if allowed_prefixes:
                statement["Condition"] = {"StringLike": {"s3:prefix": allowed_prefixes}}
            statements.append(statement)
        statements.extend([
            {"Sid": "RaijinMigrationReadSourceObjects", "Effect": "Allow",
             "Action": ["s3:GetObject", "s3:GetObjectVersion"], "Resource": source_object_arns},
            {"Sid": "RaijinMigrationControlBucketLocation", "Effect": "Allow",
             "Action": "s3:GetBucketLocation", "Resource": control_arn},
            {"Sid": "RaijinMigrationListControlBucket", "Effect": "Allow", "Action": "s3:ListBucket",
             "Resource": control_arn},
            {"Sid": "RaijinMigrationControlObjects", "Effect": "Allow",
             "Action": ["s3:GetObject", "s3:PutObject"], "Resource": control_object_arns},
            {"Sid": "RaijinMigrationCreateBatchRestore", "Effect": "Allow",
             "Action": "s3control:CreateJob", "Resource": "*"},
            {"Sid": "RaijinMigrationPassBatchRole", "Effect": "Allow", "Action": "iam:PassRole",
             "Resource": connection_role_arn(connection, secret, "BATCH_OPERATION"),
             "Condition": {"StringEquals": {"iam:PassedToService": "s3.amazonaws.com"}}},
        ])
        target_role_arn = connection_role_arn(connection, secret, "MIGRATION")
    else:
        statements.extend([
            {"Sid": "RaijinBatchRestoreSourceObjects", "Effect": "Allow",
             "Action": "s3:RestoreObject", "Resource": source_object_arns},
            {"Sid": "RaijinBatchReadManifestsAndWriteReports", "Effect": "Allow",
             "Action": ["s3:GetObject", "s3:PutObject"], "Resource": control_object_arns},
        ])
        target_role_arn = connection_role_arn(connection, secret, "BATCH_OPERATION")
    return {
        "format": "raijin-aws-permission-policy-template-v1", "generated_at": utcnow(),
        "connection_id": connection.id, "connection_label": connection.label,
        "aws_account_id": connection.aws_account_id, "target_role_arn": target_role_arn,
        "control_bucket": control_bucket, "role": role, "source_count": len(sources),
        "using_dummy_sources": using_dummy_sources, "source_buckets": sorted(source_scopes),
        "policy": {"Version": "2012-10-17", "Statement": statements},
        "note": ("No active source is registered for this connection. Every DUMMY value must be replaced before "
                 "attaching this policy." if using_dummy_sources else
                 "Generated from all active sources registered with this AWS connection."),
    }


def persist_project_aws_permission_report(session: Session, report: dict) -> None:
    stored = session.get(ProjectAwsPermissionReport, report["project_id"])
    if stored is None:
        stored = ProjectAwsPermissionReport(project_id=report["project_id"], report_json="{}")
        session.add(stored)
    stored.report_json = json.dumps(jsonable_encoder(report), sort_keys=True, separators=(",", ":"))
    stored.generated_at = utcnow()


@app.get("/api/migration-projects/{project_id}/aws-permissions-report")
def get_migration_project_aws_permissions_report(project_id: int,
                                                 session: Session = Depends(get_session)) -> dict:
    project = migration_project_or_404(session, project_id)
    stored = session.get(ProjectAwsPermissionReport, project_id)
    if stored is None:
        raise HTTPException(status_code=404, detail="No AWS permission report has been generated for this project")
    try:
        report = json.loads(stored.report_json)
    except (TypeError, ValueError) as error:
        raise HTTPException(status_code=500, detail="Stored AWS permission report is unreadable") from error
    checks = [check for section in (report.get("connections") or []) + (report.get("sources") or [])
              for check in section.get("checks") or []]
    if any(check.get("status") not in {"PASSED", "FAILED", "UNKNOWN"} or
           (check.get("status") != "UNKNOWN" and not check.get("validated_at")) for check in checks):
        raise HTTPException(status_code=404, detail="The previous AWS permission report must be revalidated")
    # The direct probes are a durable snapshot, but a real Batch certification
    # keeps progressing after that snapshot was stored.  Refresh only this
    # lightweight operational reference so reopening the report always points
    # at the actual certification wave and never misleadingly says "not started".
    for connection_report in report.get("connections") or []:
        connection_id = connection_report.get("connection_id")
        if connection_id is None:
            continue
        wave = session.scalar(select(Wave).join(Source).where(
            Source.migration_project_id == project_id,
            Source.aws_connection_id == connection_id,
            Wave.planner_mode.in_(("PERMISSION_PREFLIGHT", "PERMISSION_OPERATIONAL")),
        ).order_by(Wave.id.desc()).limit(1))
        if wave is not None:
            connection_report["restore_test"] = {
                "existing_wave_id": wave.id, "wave_name": wave.name,
                "source_id": wave.source_id, "source_name": wave.source.name,
                "eligible": True, "status": wave.status,
            }
        connection_report["intelligent_tiering_archive_probe"] = intelligent_tiering_archive_probe_summary(
            session, project, connection_id
        )
    return report


@app.post("/api/migration-projects/{project_id}/aws-permissions-report")
def validate_migration_project_aws_permissions(project_id: int,
                                               session: Session = Depends(get_session)) -> dict:
    """Run and persist a safe AWS access preflight for a project."""
    project = migration_project_or_404(session, project_id)
    report = build_project_aws_permission_report(session, project)
    counts = report["counts"]
    sources = report["sources"]
    persist_project_aws_permission_report(session, report)
    record_event(
        session, "PROJECT_AWS_PERMISSION_PREFLIGHT",
        (f"AWS permission preflight completed for project '{project.name}': {len(sources)} source(s), "
         f"{counts['PASSED']} passed, {counts['FAILED']} failed."),
        migration_project_id=project.id,
    )
    session.commit()
    return report


@app.get("/api/migration-projects/{project_id}/aws-permissions-template")
def get_migration_project_aws_permission_template(project_id: int,
                                                   role: str = Query(pattern="^(MIGRATION|BATCH_OPERATION)$"),
                                                   session: Session = Depends(get_session)) -> dict:
    """Download-ready IAM policy templates for the roles used by this project."""
    project = migration_project_or_404(session, project_id)
    return project_aws_permission_templates(session, project, role)


@app.post("/api/migration-projects/{project_id}/aws-permissions-report/retry")
def retry_migration_project_aws_permission_scope(project_id: int, payload: AwsPermissionReportRetryRequest,
                                                 session: Session = Depends(get_session)) -> dict:
    """Refresh the scope owning a failed check and retain the new full snapshot.

    AWS role sessions and IAM simulation produce coherent connection evidence
    only when their sibling checks use the same short-lived session. Retrying a
    failed row therefore refreshes its owning connection or source scope; the
    modal highlights the requested scope after replacing the durable report.
    """
    project = migration_project_or_404(session, project_id)
    if payload.scope == "CONNECTION":
        exists = session.scalar(select(AwsConnection.id).join(Source).where(
            AwsConnection.id == payload.scope_id,
            Source.migration_project_id == project.id,
            Source.archived_at.is_(None),
        ).limit(1))
    else:
        exists = session.scalar(select(Source.id).where(
            Source.id == payload.scope_id, Source.migration_project_id == project.id,
            Source.archived_at.is_(None),
        ).limit(1))
    if exists is None:
        raise HTTPException(status_code=404, detail="Permission-report scope is not active in this project")
    report = build_project_aws_permission_report(session, project)
    report["retried_scope"] = {"scope": payload.scope, "scope_id": payload.scope_id}
    persist_project_aws_permission_report(session, report)
    record_event(session, "PROJECT_AWS_PERMISSION_SCOPE_RETRIED",
                 f"AWS permission report scope retried: {payload.scope} {payload.scope_id}",
                 migration_project_id=project.id)
    session.commit()
    return report


def permission_preflight_wave_name(source: Source) -> str:
    """Stable, recognizable name for the one Batch certification per AWS connection."""
    return f"aws-connection-{source.aws_connection_id}-batch-permission-certification"


@app.post("/api/migration-projects/{project_id}/sources/{source_id}/restore-permission-test", status_code=201)
def start_restore_permission_test(project_id: int, source_id: int, payload: RestorePermissionTestRequest,
                                  session: Session = Depends(get_session)) -> dict:
    """Queue one explicitly approved, useful restore as operational evidence.

    The selected object is the smallest currently unassigned discovered object
    known to require restore.  This is a production one-object wave: the
    manifest, Batch job, restore, availability polling and transfer are the
    same operations used by a normal migration.  The object remains part of
    the migration after certification, so a successful certification never
    causes a duplicate restore request.
    """
    if not payload.confirmed:
        raise HTTPException(status_code=422, detail="Explicit operator approval is required before requesting a real AWS restore")
    project = migration_project_or_404(session, project_id)
    source = session.get(Source, source_id)
    if not source or source.migration_project_id != project.id or source.archived_at is not None:
        raise HTTPException(status_code=404, detail="Active source not found in this project")
    if source.aws_connection_id is not None:
        # Serialize certification creation per connection.  This makes a
        # repeated click (or concurrent requests) reuse the same productive
        # wave instead of creating one restore per request.
        session.scalar(select(AwsConnection.id).where(
            AwsConnection.id == source.aws_connection_id
        ).with_for_update())
        existing = session.scalar(select(Wave).join(Source).where(
            Source.migration_project_id == project.id,
            Source.aws_connection_id == source.aws_connection_id,
            Wave.planner_mode.in_(("PERMISSION_PREFLIGHT", "PERMISSION_OPERATIONAL")),
        ).order_by(Wave.id.desc()).limit(1))
        if existing is not None:
            return {
                "project_id": project.id, "source_id": existing.source_id, "wave_id": existing.id,
                "source_name": existing.source.name, "wave_name": existing.name,
                "status": existing.status, "reused": True,
                "message": "The existing operational Batch certification wave was reused for this AWS connection.",
            }
    candidate = permission_restore_candidate(session, source)
    if not candidate:
        raise HTTPException(
            status_code=409,
            detail=(f"A source '{source.name}' não possui objeto descoberto, desatribuído e comprovadamente "
                    "arquivado para criar a certificação real de restore. Execute novo discovery e, para "
                    "Intelligent-Tiering, use a pesquisa HeadObject de subtier antes de tentar novamente."),
        )
    wave = assign_wave(
        session, source.id, permission_preflight_wave_name(source), max(1, int(candidate.size_bytes or 0)),
        payload.restore_days, payload.restore_tier, [candidate], oversized=False,
        planner_mode="PERMISSION_OPERATIONAL", transfer_release_policy="AS_OBJECTS_AVAILABLE",
    )
    wave.status = "READY_FOR_RESTORE"
    session.add(Task(wave_id=wave.id, kind="SUBMIT_BATCH_RESTORE"))
    record_event(
        session, "PERMISSION_PREFLIGHT_RESTORE_QUEUED",
        (f"Operator approved an operational permission certification restore for one object ({candidate.object_key}, "
         f"{candidate.size_bytes} bytes, {candidate.storage_class or 'UNKNOWN'}), tier {payload.restore_tier}, "
         f"retention {payload.restore_days} day(s)."),
        source_id=source.id, wave_id=wave.id, migration_project_id=project.id,
    )
    session.commit()
    return {
        "project_id": project.id, "source_id": source.id, "wave_id": wave.id, "wave_name": wave.name,
        "source_name": source.name,
        "object_id": candidate.id, "object_key": candidate.object_key, "size_bytes": int(candidate.size_bytes or 0),
        "storage_class": candidate.storage_class or "UNKNOWN", "restore_tier": payload.restore_tier,
        "restore_days": payload.restore_days,
        "retention_applies": str(candidate.storage_class or "").upper() != "INTELLIGENT_TIERING",
        "status": wave.status, "reused": False,
        "message": "Operational certification wave queued. Its Batch evidence, restore and later transfer will be reused by the normal migration.",
    }


def require_intelligent_tiering_probe_worker() -> None:
    """Do not enqueue a probe for a discovery worker that cannot execute it.

    The web/API container and Raikou::Ko can run different release images
    during a rolling update. Older workers misclassify an enrichment job as a
    normal rediscovery and reject an already DISCOVERED source before HeadObject.
    """
    if RAIJIN_BUILD_REVISION == "development":
        return
    heartbeat_file = Path(platform_status_file).with_name("raikou-ko.json")
    try:
        heartbeat = json.loads(heartbeat_file.read_text(encoding="utf-8"))
        if not isinstance(heartbeat, dict):
            raise ValueError("Invalid discovery worker heartbeat")
        updated_at = utc_timestamp(datetime.fromisoformat(
            str(heartbeat["updated_at"]).replace("Z", "+00:00")))
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
        raise HTTPException(status_code=503, detail=(
            "Não foi possível confirmar a versão do worker de discovery (Raikō::Kō). "
            "Verifique se ele está ativo e atualizado antes de iniciar a pesquisa."
        )) from None
    if (heartbeat.get("component") != "raikou-ko" or heartbeat.get("state") != "READY"
            or (utcnow() - updated_at).total_seconds() > PLATFORM_STATUS_MAX_AGE_SECONDS):
        raise HTTPException(status_code=503, detail=(
            "O worker de discovery (Raikō::Kō) não está pronto ou seu heartbeat está desatualizado. "
            "Aguarde a atualização do worker antes de tentar novamente."
        ))
    if "INTELLIGENT_TIERING_ARCHIVE_PROBE" not in (heartbeat.get("capabilities") or []):
        raise HTTPException(status_code=409, detail=(
            "O worker de discovery (Raikō::Kō) está em uma versão anterior e não suporta "
            "a pesquisa de subtier Intelligent-Tiering. Atualize a plataforma, incluindo o worker, "
            "antes de criar outro job."
        ))


@app.post("/api/migration-projects/{project_id}/aws-connections/{connection_id}/intelligent-tiering-archive-probe", status_code=202)
def start_intelligent_tiering_archive_probe(project_id: int, connection_id: int,
                                            payload: IntelligentTieringArchiveProbeRequest,
                                            session: Session = Depends(get_session)) -> dict:
    """Queue a durable, non-restoring HeadObject enrichment for one connection.

    The search deliberately changes only discovery metadata. It never assigns
    an object, creates a wave, requests a restore, or reads object content.
    """
    if not payload.confirmed:
        raise HTTPException(status_code=422, detail="Confirmação explícita é necessária para iniciar a pesquisa HeadObject")
    project = migration_project_or_404(session, project_id)
    sources = list(session.scalars(select(Source).where(
        Source.migration_project_id == project.id,
        Source.aws_connection_id == connection_id,
        Source.archived_at.is_(None),
    ).order_by(Source.id).with_for_update()))
    if not sources:
        raise HTTPException(status_code=404, detail="Nenhuma source ativa desta conexão AWS pertence ao projeto")
    existing = session.scalar(select(DiscoveryJob).join(Source).where(
        Source.migration_project_id == project.id,
        Source.aws_connection_id == connection_id,
        DiscoveryJob.mode == "INTELLIGENT_TIERING_ARCHIVE_PROBE",
        DiscoveryJob.state.in_([TaskState.READY, TaskState.RUNNING]),
    ).order_by(DiscoveryJob.id.desc()).limit(1))
    if existing:
        return {
            "project_id": project.id, "connection_id": connection_id, "job_id": existing.id,
            "state": existing.state, "reused": True,
            "message": "A pesquisa de subtier Intelligent-Tiering já está em execução para esta conexão.",
        }
    require_intelligent_tiering_probe_worker()
    summary = intelligent_tiering_archive_probe_summary(session, project, connection_id)
    if not summary.get("available"):
        raise HTTPException(status_code=409, detail=str(summary.get("reason") or "Não há objeto Intelligent-Tiering disponível para pesquisa"))
    source = session.get(Source, summary["source_id"])
    job = DiscoveryJob(
        source_id=source.id,
        mode="INTELLIGENT_TIERING_ARCHIVE_PROBE",
        checkpoint_target_objects=summary["objects_remaining"],
        justification="Operator approved targeted Intelligent-Tiering archive-tier HeadObject discovery enrichment",
    )
    session.add(job)
    session.flush()
    record_event(
        session, "INTELLIGENT_TIERING_ARCHIVE_PROBE_QUEUED",
        (f"Targeted HeadObject discovery enrichment queued for AWS connection {connection_id}; "
         f"starts with the smallest pending Intelligent-Tiering object in source '{source.name}'. "
         "No restore or wave is created by this operation."),
        source_id=source.id, migration_project_id=project.id,
    )
    session.commit()
    return {
        "project_id": project.id, "connection_id": connection_id, "job_id": job.id,
        "state": job.state, "source_id": source.id, "source_name": source.name,
        "objects_remaining": summary["objects_remaining"], "reused": False,
        "message": "Pesquisa HeadObject enfileirada; o discovery será enriquecido sem solicitar restore.",
    }


@app.get("/api/migration-projects/{project_id}/executive-summary")
def migration_project_executive_summary(project_id: int,
                                        session: Session = Depends(get_session)) -> dict:
    """Compact per-source migration evidence for an executive status view."""
    project = migration_project_or_404(session, project_id)
    sources = list(session.scalars(select(Source).where(
        Source.migration_project_id == project.id
    ).order_by(Source.name, Source.id)))
    source_ids = [source.id for source in sources]
    totals: dict[int, dict] = {}
    tiers: dict[int, set[str]] = {}
    if source_ids:
        rows = session.execute(select(
            ObjectRecord.source_id, ObjectRecord.storage_class,
            func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([
                ObjectState.TRANSFERRED, ObjectState.VERIFIED,
            ]), 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([
                ObjectState.TRANSFERRED, ObjectState.VERIFIED,
            ]), ObjectRecord.size_bytes), else_=0)), 0),
        ).where(
            ObjectRecord.source_id.in_(source_ids), ObjectRecord.is_current_revision.is_(True)
        ).group_by(ObjectRecord.source_id, ObjectRecord.storage_class)).all()
        for source_id, storage_class, objects, size_bytes, delivered, delivered_bytes in rows:
            entry = totals.setdefault(int(source_id), {
                "objects": 0, "bytes": 0, "delivered_objects": 0, "delivered_bytes": 0,
            })
            entry["objects"] += int(objects or 0)
            entry["bytes"] += int(size_bytes or 0)
            entry["delivered_objects"] += int(delivered or 0)
            entry["delivered_bytes"] += int(delivered_bytes or 0)
            tiers.setdefault(int(source_id), set()).add(str(storage_class or "UNKNOWN"))
    source_rows = []
    for source in sources:
        inventory = totals.get(source.id, {})
        source_rows.append({
            "source_id": source.id, "source_name": source.name,
            "aws": {"region": source.aws_region, "bucket_name": source.s3_bucket,
                    "bucket_tier": " / ".join(sorted(tiers.get(source.id, {"—"}))),
                    "bucket_files": int(inventory.get("objects", 0)),
                    "bucket_size_bytes": int(inventory.get("bytes", 0))},
            # The OCI SDK configuration is intentionally not exposed through
            # RuntimeContext.  Keep this field explicit rather than guessing
            # a region from the AWS source or a deployment-specific file.
            "oci": {"region": "—",
                    "bucket_name": source.destination_bucket, "bucket_tier": "STANDARD",
                    "bucket_files": int(inventory.get("delivered_objects", 0)),
                    "bucket_size_bytes": int(inventory.get("delivered_bytes", 0))},
            "percentage": {"files": (
                int(inventory.get("delivered_objects", 0)) / int(inventory.get("objects", 0)) * 100
                if inventory.get("objects", 0) else 0
            ), "size": (
                int(inventory.get("delivered_bytes", 0)) / int(inventory.get("bytes", 0)) * 100
                if inventory.get("bytes", 0) else 0
            )},
        })
    return {"project_id": project.id, "project_name": project.name,
            "source_count": len(sources),
            "total_files": sum(row["aws"]["bucket_files"] for row in source_rows),
            "total_size_bytes": sum(row["aws"]["bucket_size_bytes"] for row in source_rows),
            "sources": source_rows}


@app.get("/api/migration-projects/{project_id}/executive-summary.csv")
def export_migration_project_executive_summary(project_id: int,
                                               session: Session = Depends(get_session)) -> Response:
    """Export the evidence shown in the executive summary as a portable CSV."""
    data = migration_project_executive_summary(project_id, session=session)
    content = io.StringIO(newline="")
    # UTF-8 BOM makes the CSV open with Portuguese accents correctly in Excel
    # on Windows while remaining valid UTF-8 for other consumers.
    content.write("\ufeff")
    writer = csv.writer(content, lineterminator="\n")
    # Two header rows mirror the side-by-side AWS / OCI layout used by the
    # operational spreadsheet, so this can be pasted into Excel unchanged.
    writer.writerow(["AWS", "", "", "", "", "OCI", "", "", "", ""])
    writer.writerow([
        "Region", "Bucket Name", "Bucket Files", "Bucket Tier", "Bucket Size (GB)",
        "Region", "Bucket Name", "Bucket Files", "Bucket Tier", "Bucket Size (GB)",
    ])

    def gigabytes(value: int) -> str:
        return f"{max(0, int(value or 0)) / 1000 ** 3:.6f}".rstrip("0").rstrip(".") or "0"

    for source in data["sources"]:
        aws, oci = source["aws"], source["oci"]
        writer.writerow([
            aws["region"], aws["bucket_name"], aws["bucket_files"], aws["bucket_tier"],
            gigabytes(aws["bucket_size_bytes"]), oci["region"], oci["bucket_name"],
            oci["bucket_files"], oci["bucket_tier"], gigabytes(oci["bucket_size_bytes"]),
        ])
    filename = f'{safe_filename(data["project_name"])}-resumo-executivo.csv'
    return Response(content.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": f'attachment; filename="{filename}"',
                             "Cache-Control": "private, no-store"})


PROJECT_CLOSURE_TERMINAL_WAVE_STATUSES = {"COMPLETED"}
def _closure_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return utc_timestamp(value).astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def project_closure_readiness(session: Session, project: MigrationProject) -> dict:
    """Evaluate customer-delivery gates without mutating operational state."""
    sources = list(session.scalars(select(Source).where(
        Source.migration_project_id == project.id
    ).order_by(Source.id)))
    blockers: list[dict] = []
    warnings: list[dict] = []
    if not sources:
        blockers.append({"code": "NO_SOURCES", "description": "O projeto não possui sources."})
    source_ids = [source.id for source in sources]
    aggregates: dict[int, dict] = {}
    successful_discovery_source_ids: set[int] = set()
    if source_ids:
        successful_discovery_source_ids = set(session.scalars(select(DiscoveryJob.source_id).where(
            DiscoveryJob.source_id.in_(source_ids),
            DiscoveryJob.state == TaskState.SUCCEEDED,
        ).distinct()))
        for row in session.execute(select(
            ObjectRecord.source_id,
            func.count(ObjectRecord.id),
            func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([
                ObjectState.TRANSFERRED, ObjectState.VERIFIED
            ]), 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([
                ObjectState.TRANSFERRED, ObjectState.VERIFIED
            ]), ObjectRecord.size_bytes), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.delivery_integrity_status == "OCI_ACCEPTED", 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state == ObjectState.FAILED, 1), else_=0)), 0),
            func.max(ObjectRecord.transferred_at),
        ).where(
            ObjectRecord.source_id.in_(source_ids),
            ObjectRecord.is_current_revision.is_(True),
        ).group_by(ObjectRecord.source_id)):
            source_id, objects, size, delivered, delivered_bytes, accepted, failed, last_transfer = row
            aggregates[int(source_id)] = {
                "objects": int(objects or 0), "bytes": int(size or 0),
                "delivered": int(delivered or 0), "delivered_bytes": int(delivered_bytes or 0),
                "accepted": int(accepted or 0),
                "failed": int(failed or 0), "last_transfer": last_transfer,
            }
    for source in sources:
        data = aggregates.get(source.id, {"objects": 0, "bytes": 0, "delivered": 0,
            "delivered_bytes": 0, "accepted": 0, "failed": 0, "last_transfer": None})
        prefix = f"Source {source.name}: "
        # Do not confuse a completed empty inventory with an inventory that
        # was never produced.  Legacy discoveries can have DISCOVERED without
        # the timestamp introduced by newer releases.
        if not source_inventory_is_observed(
            source, data["objects"], successful_discovery_job=source.id in successful_discovery_source_ids,
        ):
            blockers.append({"code": "INVENTORY_MISSING", "source_id": source.id,
                             "description": prefix + "inventário final ausente."})
        if source.status != "DISCOVERED" or not source.discovery_completed_at:
            blockers.append({"code": "DISCOVERY_NOT_FINAL", "source_id": source.id,
                             "description": prefix + "discovery final não concluído."})
        if data["failed"]:
            blockers.append({"code": "FAILED_OBJECTS", "source_id": source.id,
                             "description": prefix + f"{data['failed']} objeto(s) permanecem com falha."})
        if data["delivered"] != data["objects"] or data["accepted"] != data["objects"]:
            blockers.append({"code": "DELIVERY_INCOMPLETE", "source_id": source.id,
                             "description": prefix + f"entrega/integridade incompleta ({data['delivered']}/{data['objects']})."})
        if source.destination_validation_status != "VALID":
            blockers.append({"code": "DESTINATION_NOT_VALID", "source_id": source.id,
                             "description": prefix + "destino OCI ainda não está reconciliado como VALID."})
        newest_evidence = max(
            [utc_timestamp(item) for item in (source.discovery_completed_at, data["last_transfer"]) if item],
            default=None,
        )
        validated = utc_timestamp(source.destination_validation_at) if source.destination_validation_at else None
        if newest_evidence and (validated is None or validated < newest_evidence):
            blockers.append({"code": "DESTINATION_VALIDATION_STALE", "source_id": source.id,
                             "description": prefix + "validação OCI é anterior ao último discovery ou à última entrega."})
    pending_tasks = int(session.scalar(select(func.count(Task.id)).join(Wave).where(
        Wave.source_id.in_(source_ids) if source_ids else False,
        Task.state.in_([TaskState.READY, TaskState.RUNNING]),
    )) or 0)
    pending_waves = int(session.scalar(select(func.count(Wave.id)).where(
        Wave.source_id.in_(source_ids) if source_ids else False,
        Wave.status.not_in(PROJECT_CLOSURE_TERMINAL_WAVE_STATUSES),
    )) or 0)
    pending_queue = int(session.scalar(select(func.count(TransferQueueItem.id)).where(
        TransferQueueItem.source_id.in_(source_ids) if source_ids else False,
        TransferQueueItem.state.not_in([
            TransferQueueState.TRANSFERRED, TransferQueueState.CANCELLED,
            TransferQueueState.FAILED,
        ]),
    )) or 0)
    if pending_tasks:
        blockers.append({"code": "PENDING_TASKS", "description": f"Há {pending_tasks} tarefa(s) operacional(is) pendente(s)."})
    if pending_waves:
        blockers.append({"code": "PENDING_WAVES", "description": f"Há {pending_waves} wave(s) ainda não concluída(s)."})
    if pending_queue:
        blockers.append({"code": "PENDING_TRANSFERS", "description": f"Há {pending_queue} item(ns) pendente(s) na lane contínua."})
    # Customer closure is evidence of migration, not a pricing surface. Cost
    # configuration and optional Deep Audit are intentionally absent here.
    metrics = migration_project_metrics(session, project, include_costs=False)
    next_revision = int(session.scalar(select(func.coalesce(func.max(ProjectClosureReport.revision), 0)).where(
        ProjectClosureReport.project_id == project.id
    )) or 0) + 1
    return {"ready": not blockers, "blockers": blockers, "warnings": warnings,
            "next_revision": next_revision, "project": metrics, "source_aggregates": aggregates}


def project_closure_snapshot(session: Session, project: MigrationProject, readiness: dict,
                             *, report_id: str, revision: int, generated_at: datetime,
                             reason: str | None = None) -> dict:
    metrics = readiness["project"]
    sources = list(session.scalars(select(Source).where(
        Source.migration_project_id == project.id
    ).order_by(Source.id)))
    source_ids = [source.id for source in sources]
    aggregates = readiness["source_aggregates"]
    source_rows: list[dict] = []
    restore_estimated = restore_actual = transfer_estimated = transfer_actual = 0
    throughput_weighted = throughput_weight = throughput_max = retries = recoveries = 0
    for source in sources:
        data = aggregates.get(source.id, {})
        completed = bool(data.get("objects") and data.get("delivered") == data.get("objects")
                         and data.get("accepted") == data.get("objects"))
        stats = source_completion_statistics(session, source, completed=completed)
        if stats.get("available"):
            link = stats["transfer"].get("observed_link_mbps") or {}
            samples = int(link.get("samples") or 0)
            throughput_weighted += float(link.get("average") or 0) * samples
            throughput_weight += samples
            throughput_max = max(throughput_max, float(link.get("maximum") or 0))
            retries += int(stats["telemetry"].get("items_with_retry") or 0)
            recoveries += int(stats["telemetry"].get("lease_recovery_events") or 0)
        differences = {"missing": int(source.destination_missing_count or 0),
                       "size_mismatches": int(source.destination_size_mismatch_count or 0),
                       "metadata_mismatches": int(source.destination_metadata_mismatch_count or 0),
                       "extras": int(source.destination_extra_count or 0)}
        source_rows.append({
            "id": source.id, "name": source.name, "deactivated": bool(source.archived_at),
            "deactivated_at": _closure_iso(source.archived_at), "s3_bucket": source.s3_bucket,
            "s3_prefixes": source_prefix_values(source), "aws_region": source.aws_region,
            "destination_bucket": source.destination_bucket,
            "destination_prefix": normalize_destination_prefix(source.destination_prefix),
            "destination_identity_copy": bool(source.destination_identity_copy),
            "discovery_generation": int(source.discovery_generation or 0),
            "discovery_completed_at": _closure_iso(source.discovery_completed_at),
            "objects": int(data.get("objects") or 0), "bytes": int(data.get("bytes") or 0),
            "delivered_objects": int(data.get("delivered") or 0),
            "delivered_bytes": int(data.get("delivered_bytes") or 0),
            "delivery_accepted_objects": int(data.get("accepted") or 0),
            "destination_validation_status": source.destination_validation_status or "NOT_RUN",
            "destination_validated_at": _closure_iso(source.destination_validation_at),
            "destination_differences": differences,
        })
    source_names = {source.id: source.name for source in sources}
    wave_rows: list[dict] = []
    waves = list(session.scalars(select(Wave).where(
        Wave.source_id.in_(source_ids) if source_ids else False
    ).order_by(Wave.id)))
    wave_ids = [wave.id for wave in waves]
    wave_objects = {int(row[0]): row[1:] for row in session.execute(select(
        ObjectRecord.wave_id, func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
        func.min(ObjectRecord.restore_requested_at), func.min(ObjectRecord.restored_at),
        func.max(ObjectRecord.restored_at), func.min(ObjectRecord.transfer_started_at),
        func.max(ObjectRecord.transferred_at),
    ).where(ObjectRecord.wave_id.in_(wave_ids) if wave_ids else False).group_by(ObjectRecord.wave_id))}
    for wave in waves:
        count, size, requested, first, restored, transfer_started, transferred = wave_objects.get(wave.id, (0, 0, None, None, None, None, None))
        wave_rows.append({"id": wave.id, "source_id": wave.source_id,
            "source_name": source_names.get(wave.source_id, ""), "name": wave.name,
            "status": wave.status, "restore_tier": wave.restore_tier,
            "restore_days": int(wave.restore_days or 0), "objects": int(count or 0),
            "bytes": int(size or 0), "restore_requested_at": _closure_iso(requested),
            "first_available_at": _closure_iso(first), "restore_completed_at": _closure_iso(restored),
            "transfer_started_at": _closure_iso(transfer_started),
            "transfer_completed_at": _closure_iso(transferred)})
    # Project time is shared calendar time.  Sources and Raijus can overlap;
    # summing their individual durations would overstate the elapsed work.
    expected_restore_intervals = []
    actual_restore_intervals = []
    for wave in waves:
        _, _, requested, _, restored, _, _ = wave_objects.get(
            wave.id, (0, 0, None, None, None, None, None)
        )
        planned = wave.planned_restore_at or requested
        if planned:
            expected_restore_intervals.append((planned, planned + timedelta(seconds=(
                wave.predicted_restore_complete_seconds
                or restore_service_window_seconds(wave.restore_tier)
            ))))
        if requested and restored:
            actual_restore_intervals.append((requested, restored))
    lane_intervals = []
    for segment, elapsed, terminal in session.execute(select(
        TransferLaneSegment, ObjectRecord.transfer_elapsed_seconds,
        Wave.transfer_observed_completed_at,
    ).join(TransferQueueItem, TransferQueueItem.id == TransferLaneSegment.queue_item_id)
     .outerjoin(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
     .join(Wave, Wave.id == TransferLaneSegment.wave_id)
     .where(TransferLaneSegment.source_id.in_(source_ids) if source_ids else False)):
        end = segment.completed_at
        if segment.started_at and (not end or end <= segment.started_at):
            recovered = float(elapsed or 0)
            end = (segment.started_at + timedelta(seconds=recovered)) if recovered > 0 else terminal
        lane_intervals.append((segment.started_at, end))
    restore_estimated = _completion_window_seconds(_completion_windows(expected_restore_intervals))
    restore_actual = _completion_window_seconds(_completion_windows(actual_restore_intervals))
    transfer_actual = _completion_window_seconds(_completion_windows(lane_intervals))
    settings = runtime_settings(session)
    transfer_estimated = int(int(metrics["inventory"].get("bytes") or 0) * 8 /
                             max(1, int(settings.max_throughput_mbps or 1)) / 1_000_000)
    inventory = [{"source_id": obj.source_id, "source_name": source_names.get(obj.source_id, ""),
        "object_key": obj.object_key, "destination_object_key": object_destination_key(obj),
        "version_id": obj.version_id, "size_bytes": int(obj.size_bytes or 0),
        "storage_class": obj.storage_class, "state": str(obj.state), "wave_id": obj.wave_id,
        "transferred_at": _closure_iso(obj.transferred_at),
        "delivery_integrity_status": obj.delivery_integrity_status,
        "checksum_algorithm": obj.delivery_integrity_algorithm or obj.checksum_algorithm,
        "delivery_checksum": obj.delivery_integrity_checksum or obj.destination_checksum}
        for obj in session.scalars(select(ObjectRecord).where(
            ObjectRecord.source_id.in_(source_ids) if source_ids else False,
            ObjectRecord.is_current_revision.is_(True),
        ).order_by(ObjectRecord.source_id, ObjectRecord.object_key, ObjectRecord.id))]
    totals = metrics["inventory"]
    destination_differences = sum(sum(source["destination_differences"].values()) for source in source_rows)
    return {
        "schema": "raijin.project-closure.snapshot.v2", "report_id": report_id,
        "revision": revision, "generated_at": _closure_iso(generated_at),
        "application": {"name": "Raijin", "version": RAIJIN_SERVICE_VERSION,
            "revision": RAIJIN_BUILD_REVISION},
        "project": {"id": project.id, "name": project.name, "created_at": _closure_iso(project.created_at)},
        "closure": {"status": "COMPLETED", "reason": reason, "reservations": [],
            "blockers": readiness["blockers"],
            "statement": "Inventário final, entrega durável e destino OCI reconciliados."},
        "totals": {"sources": len(source_rows), "waves": len(wave_rows),
            "objects": int(totals.get("objects") or 0), "bytes": int(totals.get("bytes") or 0),
            "delivered_objects": int(totals.get("transferred_objects") or 0),
            "delivered_bytes": int(totals.get("transferred_bytes") or 0),
            "object_percent": round(100 * int(totals.get("transferred_objects") or 0) / max(1, int(totals.get("objects") or 0)), 2),
            "byte_percent": round(100 * int(totals.get("transferred_bytes") or 0) / max(1, int(totals.get("bytes") or 0)), 2),
            "destination_differences": destination_differences},
        "sources": source_rows, "waves": wave_rows, "inventory": inventory,
        "execution": {"restore_estimated_seconds": restore_estimated,
            "restore_actual_seconds": restore_actual, "transfer_estimated_seconds": transfer_estimated,
            "transfer_actual_seconds": transfer_actual,
            "average_throughput_mbps": round(throughput_weighted / max(1, throughput_weight), 2),
            "maximum_throughput_mbps": round(throughput_max, 2),
            "items_with_retry": retries, "lease_recovery_events": recoveries,
            "calendar_note": "Janelas paralelas são consolidadas por source; valores não representam soma de workers."},
        "methodology": {"time_basis": "UTC", "normal_integrity": "OCI acceptance plus persisted checksum evidence",
            "provider_contract": "Raijin durable evidence and public AWS/OCI APIs only"},
    }


def project_closure_report_metadata(report: ProjectClosureReport) -> dict:
    return {"id": report.id, "project_id": report.project_id, "report_id": report.report_id,
            "revision": report.revision, "status": report.status, "reason": report.reason,
            "supersedes_report_id": report.supersedes_report_id,
            "manifest_sha256": report.manifest_sha256, "pdf_sha256": report.pdf_sha256,
            "package_sha256": report.package_sha256, "generated_by": report.generated_by,
            "generated_at": report.generated_at,
            "downloads": {"pdf": f"/api/migration-projects/{report.project_id}/closure-reports/{report.id}/pdf",
                          "package": f"/api/migration-projects/{report.project_id}/closure-reports/{report.id}/package"}}


@app.get("/api/migration-projects/{project_id}/closure-preview")
def migration_project_closure_preview(project_id: int, session: Session = Depends(get_session)) -> dict:
    project = migration_project_or_404(session, project_id)
    readiness = project_closure_readiness(session, project)
    return {key: value for key, value in readiness.items() if key != "source_aggregates"}


@app.get("/api/migration-projects/{project_id}/closure-preview.pdf")
def migration_project_closure_preview_pdf(project_id: int, session: Session = Depends(get_session)) -> Response:
    project = migration_project_or_404(session, project_id)
    readiness = project_closure_readiness(session, project)
    generated = utcnow()
    snapshot = project_closure_snapshot(session, project, readiness,
        report_id=f"PREVIEW-{project.id}-{generated:%Y%m%dT%H%M%SZ}",
        revision=readiness["next_revision"], generated_at=generated)
    artifact = build_artifacts(snapshot, preview=True)
    return Response(artifact["pdf"], media_type="application/pdf", headers={
        "Content-Disposition": f'attachment; filename="{safe_filename(project.name)}-previa.pdf"',
        "X-Content-SHA256": artifact["pdf_sha256"], "Cache-Control": "no-store"})


@app.get("/api/migration-projects/{project_id}/closure-reports")
def list_project_closure_reports(project_id: int, session: Session = Depends(get_session)) -> list[dict]:
    migration_project_or_404(session, project_id)
    return [project_closure_report_metadata(report) for report in session.scalars(select(
        ProjectClosureReport).where(ProjectClosureReport.project_id == project_id).order_by(
            ProjectClosureReport.revision.desc()))]


@app.post("/api/migration-projects/{project_id}/closure-reports", status_code=201)
def issue_project_closure_report(project_id: int, payload: ProjectClosureIssueRequest,
                                 session: Session = Depends(get_session)) -> dict:
    project = session.scalar(select(MigrationProject).where(
        MigrationProject.id == project_id).with_for_update())
    if not project:
        raise HTTPException(status_code=404, detail="Migration project not found")
    readiness = project_closure_readiness(session, project)
    if not readiness["ready"]:
        raise HTTPException(status_code=409, detail={"message": "O projeto ainda não atende aos gates de encerramento.",
                                                    "blockers": readiness["blockers"]})
    revision = readiness["next_revision"]
    previous = session.scalar(select(ProjectClosureReport).where(
        ProjectClosureReport.project_id == project.id).order_by(
            ProjectClosureReport.revision.desc()).limit(1))
    reason = (payload.reason or "").strip() or None
    if previous and not reason:
        raise HTTPException(status_code=422, detail="A reason is required when issuing a new revision")
    generated = utcnow()
    report_id = f"RJN-{project.id}-{generated:%Y%m%d}-{uuid.uuid4().hex[:12].upper()}"
    snapshot = project_closure_snapshot(session, project, readiness, report_id=report_id,
        revision=revision, generated_at=generated, reason=reason)
    artifact = build_artifacts(snapshot)
    report = ProjectClosureReport(project_id=project.id, report_id=report_id,
        revision=revision, status=snapshot["closure"]["status"], reason=reason,
        supersedes_report_id=previous.id if previous else None,
        snapshot_json=canonical_json(snapshot).decode("utf-8"),
        manifest_json=canonical_json(artifact["manifest"]).decode("utf-8"),
        manifest_sha256=artifact["manifest_sha256"], pdf_sha256=artifact["pdf_sha256"],
        package_sha256=artifact["package_sha256"], pdf_bytes=artifact["pdf"],
        package_bytes=artifact["package"], generated_by=payload.generated_by.strip(),
        generated_at=generated)
    session.add(report)
    try:
        session.flush()
    except IntegrityError as error:
        session.rollback()
        raise HTTPException(status_code=409, detail="Another closure revision was issued concurrently; refresh and retry") from error
    record_event(session, "PROJECT_CLOSURE_REPORT_ISSUED",
                 f"Closure report {report_id} revision R{revision} issued with immutable PDF and evidence package",
                 migration_project_id=project.id)
    session.commit(); session.refresh(report)
    return project_closure_report_metadata(report)


def project_closure_report_or_404(session: Session, project_id: int, report_id: int) -> tuple[MigrationProject, ProjectClosureReport]:
    project = migration_project_or_404(session, project_id)
    report = session.scalar(select(ProjectClosureReport).where(
        ProjectClosureReport.id == report_id, ProjectClosureReport.project_id == project.id))
    if not report:
        raise HTTPException(status_code=404, detail="Closure report not found")
    return project, report


@app.get("/api/migration-projects/{project_id}/closure-reports/{report_id}")
def get_project_closure_report(project_id: int, report_id: int,
                               session: Session = Depends(get_session)) -> dict:
    _, report = project_closure_report_or_404(session, project_id, report_id)
    return {**project_closure_report_metadata(report), "manifest": json.loads(report.manifest_json)}


@app.get("/api/migration-projects/{project_id}/closure-reports/{report_id}/pdf")
def download_project_closure_pdf(project_id: int, report_id: int,
                                 session: Session = Depends(get_session)) -> Response:
    project, report = project_closure_report_or_404(session, project_id, report_id)
    record_event(session, "PROJECT_CLOSURE_PDF_DOWNLOADED",
                 f"Closure report {report.report_id} revision R{report.revision} PDF downloaded",
                 migration_project_id=project.id); session.commit()
    return Response(report.pdf_bytes, media_type="application/pdf", headers={
        "Content-Disposition": f'attachment; filename="{safe_filename(project.name)}-R{report.revision}-final.pdf"',
        "X-Content-SHA256": report.pdf_sha256, "Cache-Control": "private, no-store"})


@app.get("/api/migration-projects/{project_id}/closure-reports/{report_id}/package")
def download_project_closure_package(project_id: int, report_id: int,
                                     session: Session = Depends(get_session)) -> Response:
    project, report = project_closure_report_or_404(session, project_id, report_id)
    record_event(session, "PROJECT_CLOSURE_PACKAGE_DOWNLOADED",
                 f"Closure report {report.report_id} revision R{report.revision} evidence package downloaded",
                 migration_project_id=project.id); session.commit()
    return Response(report.package_bytes, media_type="application/zip", headers={
        "Content-Disposition": f'attachment; filename="{safe_filename(project.name)}-R{report.revision}-evidencias.zip"',
        "X-Content-SHA256": report.package_sha256, "Cache-Control": "private, no-store"})


@app.get("/api/migration-projects/{project_id}/inventory.csv")
def export_migration_project_inventory(project_id: int,
                                       session: Session = Depends(get_session)) -> StreamingResponse:
    project = migration_project_or_404(session, project_id)
    content = io.StringIO()
    writer = csv.writer(content, lineterminator="\n")
    writer.writerow(["project", "source", "s3_bucket", "aws_region", "s3_prefixes", "destination_bucket", "destination_prefix", "object_key", "destination_object_key", "version_id", "size_bytes", "storage_class", "state", "wave_id"])
    rows = session.execute(select(ObjectRecord, Source).join(Source).where(
        Source.migration_project_id == project.id, ObjectRecord.is_current_revision.is_(True)
    ).order_by(Source.id, ObjectRecord.object_key))
    for obj, source in rows:
        writer.writerow([
            project.name, source.name, source.s3_bucket, source.aws_region,
            ";".join(source_prefix_values(source)), source.destination_bucket,
            normalize_destination_prefix(source.destination_prefix), obj.object_key,
            object_destination_key(obj), obj.version_id or "", obj.size_bytes,
            obj.storage_class or "", obj.state, obj.wave_id or "",
        ])
    return StreamingResponse(iter([content.getvalue()]), media_type="text/csv", headers={
        "Content-Disposition": f'attachment; filename="migration-project-{project.id}-inventory.csv"'
    })


@app.get("/api/migration-projects/{project_id}/lane-decisions")
def migration_project_lane_decisions(project_id: int, limit: int = Query(default=50, ge=1, le=500),
                                     session: Session = Depends(get_session)) -> list[dict]:
    migration_project_or_404(session, project_id)
    decisions = session.scalars(select(TransferLaneDecision).where(
        TransferLaneDecision.project_id == project_id
    ).order_by(TransferLaneDecision.id.desc()).limit(limit))
    return [{
        "id": decision.id, "source_id": decision.source_id,
        "queue_item_id": decision.queue_item_id, "priority_score": decision.priority_score,
        "reason": decision.reason, "candidates": json.loads(decision.candidates_json or "[]"),
        "created_at": decision.created_at,
    } for decision in decisions]


@app.get("/api/migration-projects/{project_id}/wave-groups")
def migration_project_wave_groups(project_id: int,
                                  max_wave_bytes: int = Query(default=1 * 1024**4, ge=1, le=10 * 1024**4),
                                  session: Session = Depends(get_session)) -> dict:
    """Logical small-wave groups for reading and selection, never AWS work."""
    project = migration_project_or_404(session, project_id)
    groups: list[dict] = []
    for source in session.scalars(select(Source).where(
        Source.migration_project_id == project.id
    ).order_by(Source.id)):
        waves = list(session.scalars(select(Wave).where(
            Wave.source_id == source.id, Wave.max_bytes <= max_wave_bytes
        ).order_by(Wave.id)))
        if not waves:
            continue
        wave_ids = [wave.id for wave in waves]
        task_by_wave: dict[int, Task] = {}
        for task in session.scalars(select(Task).where(
            Task.wave_id.in_(wave_ids)
        ).order_by(Task.wave_id, Task.id.desc())):
            task_by_wave.setdefault(task.wave_id, task)
        groups.append({
            "source_id": source.id, "source_name": source.name,
            "criterion_max_wave_bytes": max_wave_bytes,
            "waves": [{
                "wave_id": wave.id, "wave_name": wave.name, "status": wave.status,
                "max_bytes": wave.max_bytes, "restore_tier": wave.restore_tier,
                "restore_days": wave.restore_days, "batch_job_id": wave.batch_job_id,
                "task": ({"kind": task_by_wave[wave.id].kind,
                          "state": task_by_wave[wave.id].state,
                          "error": task_by_wave[wave.id].error}
                         if wave.id in task_by_wave else None),
                "cost": wave_cost_estimate(session, wave)["totals"],
                "actions": {
                    "report": f"/api/waves/{wave.id}/report",
                    "cost": f"/api/waves/{wave.id}/cost-estimate",
                    "manifest": f"/api/waves/{wave.id}/manifest.csv",
                },
            } for wave in waves],
            "objects": int(session.scalar(select(func.count(ObjectRecord.id)).where(
                ObjectRecord.wave_id.in_(wave_ids)
            )) or 0),
        })
    return {"project_id": project.id, "project_name": project.name,
            "groups": groups,
            "note": "Grupos são apenas uma visão lógica; cada wave mantém manifest, restore, custo e expiração próprios."}


@app.post("/api/migration-projects", status_code=201)
def create_migration_project(payload: MigrationProjectCreate,
                             session: Session = Depends(get_session)) -> dict:
    if session.scalar(select(MigrationProject.id).where(MigrationProject.name == payload.name)):
        raise HTTPException(status_code=409, detail="Migration project name already exists")
    project = MigrationProject(name=payload.name, selection_policy=payload.selection_policy)
    session.add(project)
    session.flush()
    record_event(
        session,
        "MIGRATION_PROJECT_CREATED",
        f"Migration project '{project.name}' configured",
        migration_project_id=project.id,
    )
    session.commit()
    return migration_project_summary(session, project)


@app.put("/api/migration-projects/{project_id}")
def update_migration_project(project_id: int, payload: MigrationProjectUpdate,
                             session: Session = Depends(get_session)) -> dict:
    project = active_migration_project_or_409(session, project_id)
    if payload.name is not None and payload.name != project.name:
        if session.scalar(select(MigrationProject.id).where(
            MigrationProject.name == payload.name, MigrationProject.id != project.id
        )):
            raise HTTPException(status_code=409, detail="Migration project name already exists")
        project.name = payload.name
    if payload.selection_policy is not None:
        project.selection_policy = payload.selection_policy
    record_event(
        session,
        "MIGRATION_PROJECT_UPDATED",
        f"Migration project '{project.name}' metadata updated",
        migration_project_id=project.id,
    )
    session.commit()
    return migration_project_summary(session, project)


@app.post("/api/migration-projects/{project_id}/archive")
def archive_migration_project(project_id: int, session: Session = Depends(get_session)) -> dict:
    project = migration_project_or_404(session, project_id)
    if project.archived_at is None:
        active_waves = project_active_waves(session, project.id)
        discovering = session.scalar(select(Source.id).where(
            Source.migration_project_id == project.id,
            Source.status.in_(["DISCOVERING", "DISCOVERY_QUEUED"]),
        ).limit(1))
        if active_waves or discovering:
            raise HTTPException(
                status_code=409,
                detail="Pause or complete all project sources before archiving; archive never abandons active work",
            )
        project.archived_at = utcnow()
        project.status = "ARCHIVED"
        record_event(
            session,
            "MIGRATION_PROJECT_ARCHIVED",
            (f"Migration project '{project.name}' archived; existing source operations "
             "remain source-local and unchanged"),
            migration_project_id=project.id,
        )
        session.commit()
    return migration_project_summary(session, project)


def project_active_waves(session: Session, project_id: int) -> list[Wave]:
    """Waves affected by a project lifecycle action, excluding history."""
    return list(session.scalars(select(Wave).join(Source).where(
        Source.migration_project_id == project_id,
        Wave.status.not_in(["COMPLETED", "VERIFIED", "TRANSFERRED_WITH_ERRORS", "FAILED", "VERIFICATION_FAILED"]),
    ).order_by(Wave.id)))


@app.post("/api/migration-projects/{project_id}/pause")
def pause_migration_project(project_id: int, session: Session = Depends(get_session)) -> dict:
    project = active_migration_project_or_409(session, project_id)
    if project.status == "PAUSED":
        return migration_project_summary(session, project)
    # A project is an admission boundary, not an object-work boundary.  Do
    # not mass-update every source queue while a Raiju owns leases: PostgreSQL
    # correctly treats that as a competing writer and may deadlock. Every
    # selector already excludes a PAUSED project, so setting this durable flag
    # stops new restores/discovery/transfer claims while active objects finish
    # their safe checkpoint or object boundary.
    project.status = "PAUSED"
    record_event(
        session, "MIGRATION_PROJECT_PAUSED",
        f"Migration project '{project.name}' paused at the admission boundary; active leases will drain safely",
        migration_project_id=project.id,
    )
    session.commit()
    return migration_project_summary(session, project)


@app.post("/api/migration-projects/{project_id}/resume")
def resume_migration_project(project_id: int, session: Session = Depends(get_session)) -> dict:
    project = active_migration_project_or_409(session, project_id)
    if project.status != "PAUSED":
        raise HTTPException(status_code=409, detail="Only a paused migration project can be resumed")
    # Retain support for waves paused explicitly before this project-level
    # admission model. New project pauses leave wave state untouched.
    paused_waves = list(session.scalars(select(Wave).join(Source).where(
        Source.migration_project_id == project.id, Wave.status == "PAUSED",
    ).order_by(Wave.id)))
    for wave in paused_waves:
        resume_wave(wave.id, session)
    project.status = "CONFIGURED"
    record_event(
        session, "MIGRATION_PROJECT_RESUMED",
        f"Migration project '{project.name}' resumed {len(paused_waves)} wave(s)",
        migration_project_id=project.id,
    )
    session.commit()
    return migration_project_summary(session, project)


@app.post("/api/migration-projects/{project_id}/sources/{source_id}")
def adopt_source_into_migration_project(project_id: int, source_id: int,
                                        payload: SourceProjectAdoption,
                                        session: Session = Depends(get_session)) -> dict:
    if payload.migration_project_id != project_id:
        raise HTTPException(status_code=422, detail="Project id must match the request path")
    project, destination_prefix = normalized_project_destination_route(
        session, project_id, active_source_or_409(session, source_id).destination_bucket,
        payload.destination_prefix, exclude_source_id=source_id,
    )
    source = active_source_or_409(session, source_id)
    if source_route_is_locked(session, source.id):
        raise HTTPException(
            status_code=409,
            detail="A source with inventory or waves cannot change migration project routing",
        )
    source.migration_project_id = project.id if project else None
    source.destination_prefix = destination_prefix
    record_event(
        session,
        "SOURCE_ADOPTED_INTO_MIGRATION_PROJECT",
        (f"Source '{source.name}' adopted into migration project '{project.name}' "
         f"with OCI prefix '{destination_prefix}'"),
        source_id=source.id,
        migration_project_id=project.id,
    )
    session.commit()
    return {"source_id": source.id, "migration_project_id": project.id,
            "destination_prefix": destination_prefix}


@app.get("/api/sources/{source_id}/project-move-eligibility")
def get_source_project_move_eligibility(source_id: int,
                                        session: Session = Depends(get_session)) -> dict:
    source = source_or_404(session, source_id)
    eligible, reason = source_project_move_eligibility(session, source)
    return {"source_id": source.id, "migration_project_id": source.migration_project_id,
            "eligible": eligible, "reason": reason}


@app.post("/api/sources/{source_id}/move-project")
def move_discovered_source_to_migration_project(source_id: int, payload: SourceProjectMove,
                                                 session: Session = Depends(get_session)) -> dict:
    """Move a pre-execution source without touching its inventory or OCI route."""
    source = active_source_or_409(session, source_id)
    eligible, reason = source_project_move_eligibility(session, source)
    if not eligible:
        raise HTTPException(status_code=409, detail=f"Project move is unavailable: {reason}")
    target = active_migration_project_or_409(session, payload.migration_project_id)
    previous = migration_project_or_404(session, int(source.migration_project_id))
    if target.id == previous.id:
        return {"source_id": source.id, "migration_project_id": target.id,
                "migration_project_name": target.name, "moved": False,
                "message": "A source já pertence ao projeto selecionado"}
    # Revalidate the existing immutable route under the destination project.
    # This only checks collisions; it must never rewrite destination keys from
    # the completed discovery.
    _, route = normalized_project_destination_route(
        session, target.id, source.destination_bucket, source.destination_prefix,
        identity_copy=bool(source.destination_identity_copy), exclude_source_id=source.id,
    )
    if route != normalize_destination_prefix(source.destination_prefix):
        raise HTTPException(status_code=409, detail="Existing OCI route cannot be preserved in the target project")
    source.migration_project_id = target.id
    record_event(
        session,
        "SOURCE_MOVED_BETWEEN_MIGRATION_PROJECTS",
        (f"Source '{source.name}' moved from migration project '{previous.name}' to '{target.name}'; "
         "discovery inventory and OCI route were preserved"),
        source_id=source.id,
        migration_project_id=target.id,
    )
    session.commit()
    return {"source_id": source.id, "migration_project_id": target.id,
            "migration_project_name": target.name, "moved": True,
            "destination_prefix": normalize_destination_prefix(source.destination_prefix)}


@app.post("/api/migration-projects/{project_id}/sources/{source_id}/associate-history")
def associate_historical_source_with_migration_project(
        project_id: int, source_id: int, payload: HistoricalSourceProjectAssociation,
        session: Session = Depends(get_session)) -> dict:
    """Associate a legacy source while preserving every established route.

    This is deliberately different from adoption before discovery: historical
    sources may already have inventory, waves, destination keys and active
    transfer rows.  Rewriting their destination prefix would invalidate that
    evidence, so only the aggregate ownership foreign keys are backfilled.
    """
    if payload.migration_project_id != project_id:
        raise HTTPException(status_code=422, detail="Project id must match the request path")
    project = active_migration_project_or_409(session, project_id)
    source = source_or_404(session, source_id)
    if source.migration_project_id not in (None, project.id):
        raise HTTPException(
            status_code=409,
            detail="Source already belongs to another migration project",
        )
    previous_prefix = source.destination_prefix
    source.migration_project_id = project.id
    queue_rows = session.execute(
        update(TransferQueueItem)
        .where(TransferQueueItem.source_id == source.id)
        .values(project_id=project.id)
    ).rowcount or 0
    record_event(
        session,
        "SOURCE_HISTORY_ASSOCIATED_WITH_MIGRATION_PROJECT",
        (f"Source '{source.name}' associated with migration project '{project.name}'; "
         f"OCI route preserved and {queue_rows} transfer queue item(s) backfilled"),
        source_id=source.id,
        migration_project_id=project.id,
    )
    session.commit()
    return {
        "source_id": source.id,
        "migration_project_id": project.id,
        "destination_prefix": previous_prefix,
        "route_preserved": source.destination_prefix == previous_prefix,
        "queue_items_backfilled": int(queue_rows),
    }


@app.delete("/api/migration-projects/{project_id}/sources/{source_id}")
def remove_source_from_migration_project(project_id: int, source_id: int,
                                         session: Session = Depends(get_session)) -> dict:
    project = migration_project_or_404(session, project_id)
    source = active_source_or_409(session, source_id)
    if source.migration_project_id != project.id:
        raise HTTPException(status_code=404, detail="Source is not associated with this migration project")
    if source_route_is_locked(session, source.id):
        raise HTTPException(
            status_code=409,
            detail="A source with inventory or waves cannot change migration project routing",
        )
    previous_prefix = source.destination_prefix
    source.migration_project_id = None
    source.destination_prefix = ""
    source.destination_identity_copy = False
    record_event(
        session,
        "SOURCE_REMOVED_FROM_MIGRATION_PROJECT",
        (f"Source '{source.name}' removed from migration project '{project.name}' "
         f"before discovery; OCI prefix '{previous_prefix}' released"),
        source_id=source.id,
        migration_project_id=project.id,
    )
    session.commit()
    return {"source_id": source.id, "migration_project_id": None, "destination_prefix": "",
            "destination_identity_copy": False}


@app.get("/api/sources")
def list_sources(session: Session = Depends(get_session),
                 compact: bool = Query(default=False)) -> list[dict]:
    # Deactivated sources remain selectable so their inventory, waves and
    # audit trail can still be consulted.  Execution paths continue to use
    # ``archived_at IS NULL`` as the backward-compatible active predicate.
    # FastAPI resolves ``Query(False)`` to a bool for HTTP requests.  Keeping
    # this explicit also makes direct callers (diagnostics and contract tests)
    # use the full, non-compact representation instead of treating the Query
    # metadata object as truthy.
    compact_mode = compact if isinstance(compact, bool) else False
    sources = list(session.scalars(select(Source).order_by(Source.id)))
    source_ids = [s.id for s in sources]
    wave_statuses: dict[int, set[str]] = {}
    if source_ids:
        for source_id, status in session.execute(
            select(Wave.source_id, Wave.status).where(Wave.source_id.in_(source_ids))
        ):
            wave_statuses.setdefault(source_id, set()).add(str(status))
    latest_pipeline_by_source: dict[int, DynamicPipelineRun] = {}
    if source_ids:
        for run in session.scalars(
            select(DynamicPipelineRun)
            .where(DynamicPipelineRun.source_id.in_(source_ids))
            .order_by(DynamicPipelineRun.source_id, DynamicPipelineRun.id.desc())
        ):
            latest_pipeline_by_source.setdefault(run.source_id, run)
    # The source combobox is refreshed often. On a multi-million-object
    # discovery, aggregating every ObjectRecord here can monopolize Postgres
    # and make navigation itself time out. The compact view relies on
    # source/wave state; the selected source still gets exact totals from
    # /summary.
    total_rows = [] if compact_mode else (session.execute(
        select(ObjectRecord.source_id, func.count(ObjectRecord.id),
               func.coalesce(func.sum(case((ObjectRecord.state == ObjectState.VERIFIED, 1), else_=0)), 0),
               func.coalesce(func.sum(case((ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]), 1), else_=0)), 0),
               func.coalesce(func.sum(case((ObjectRecord.delivery_integrity_status == "OCI_ACCEPTED", 1), else_=0)), 0),
               # Rediscovery retains historical revisions.  The selector must
               # show the same current-inventory size shown in the source
               # summary, without issuing one summary request per source.
               func.coalesce(func.sum(case((ObjectRecord.is_current_revision.is_(True), ObjectRecord.size_bytes), else_=0)), 0))
        .where(ObjectRecord.source_id.in_([s.id for s in sources])).group_by(ObjectRecord.source_id)
    ).all() if sources else [])
    totals = {source_id: (int(total), int(verified), int(transferred), int(delivery_verified), int(inventory_bytes))
              for source_id, total, verified, transferred, delivery_verified, inventory_bytes in total_rows}

    def completed_empty_inventory(source: Source) -> bool:
        """Whether discovery completed and found no objects at all.

        Zero is the durable cache value for an empty inventory.  ``None`` is
        also accepted for discoveries that predate that cache: their completed
        discovery counter is still authoritative.  Buckets containing
        zero-byte objects retain a positive object count, so they remain
        available for migration.
        """
        return (
            source.status == "DISCOVERED"
            and source.discovery_completed_at is not None
            and int(source.discovery_objects_inserted or 0) == 0
            and source.discovery_size_bytes in (None, 0)
        )

    def migration_status(source: Source) -> str:
        if completed_empty_inventory(source):
            return "COMPLETED"
        # A VALID reconciliation covers every current discovery row.  It is
        # a completed source even when some or all objects predate Raijin.
        if source.destination_validation_status == "VALID" and source.status == "DISCOVERED":
            return "COMPLETED"
        if compact_mode:
            statuses = wave_statuses.get(source.id, set())
            if statuses and statuses <= {"COMPLETED", "VERIFIED"}:
                return "COMPLETED"
            return "IN_PROGRESS" if source.status == "DISCOVERED" else "NOT_STARTED"
        total, verified, transferred, delivery_verified, _inventory_bytes = totals.get(source.id, (0, 0, 0, 0, 0))
        if source.destination_validation_status == "DIFFERENT":
            return "DESTINATION_DIVERGENT"
        if total and (verified == total or (transferred == total and delivery_verified == total)):
            return "COMPLETED"
        if total and transferred == total:
            return "AWAITING_INTEGRITY_VERIFICATION"
        return "IN_PROGRESS" if total else "NOT_STARTED"

    def operational_status(source: Source) -> str:
        """Return one stable, operator-facing state for the source selector."""
        if completed_empty_inventory(source):
            return "COMPLETED_EMPTY"
        completed = migration_status(source) == "COMPLETED"
        statuses = wave_statuses.get(source.id, set())
        if completed:
            return "COMPLETED"
        if "TRANSFERRING" in statuses:
            return "TRANSFERRING"
        if statuses.intersection({"RESTORING", "RESTORE_REQUESTED", "RESTORE_REQUEST_ACCEPTED"}):
            return "RESTORING"
        if statuses.intersection({"RESTORED", "TRANSFERRED", "VERIFICATION_QUEUED", "VERIFICATION_FAILED"}):
            return "READY_TO_TRANSFER"
        if statuses:
            return "QUEUED"
        if source.status == "DISCOVERING":
            return "DISCOVERING"
        # Reconciliation is a distinct, later lifecycle step than discovery.
        # Preserve active wave states above, but do not keep an evaluated,
        # divergent source visually indistinguishable from one that was merely
        # discovered and has never had its OCI destination checked.
        if source.status == "DISCOVERED" and source.destination_validation_status == "DIFFERENT":
            return "PARTIAL"
        if source.status == "DISCOVERED":
            return "DISCOVERED"
        return "CONFIGURED"
    return [{"id": s.id, "name": s.name, "s3_bucket": s.s3_bucket, "s3_prefix": s.s3_prefix,
             "s3_prefixes": source_prefix_values(s),
             "aws_region": s.aws_region, "destination_bucket": s.destination_bucket,
             "status": s.status,
             "migration_project_id": s.migration_project_id,
             "migration_project_name": (s.migration_project.name if s.migration_project else None),
             "destination_prefix": normalize_destination_prefix(s.destination_prefix),
             "destination_identity_copy": bool(s.destination_identity_copy),
             "destination_route_locked": source_route_is_locked(session, s.id),
             "aws_bucket_region": s.aws_bucket_region,
             "aws_connection_id": s.aws_connection_id,
             "aws_connection_region_id": s.aws_connection_region_id,
             "s3_transfer_endpoint_mode": source_s3_transfer_endpoint_mode(s),
             "business_priority": int(s.business_priority or 999),
             "aws_connection_label": (s.aws_connection.label if s.aws_connection else
                                      ("Observed timeline backend" if False else "Unassigned AWS connection")),
             "discovery_requested_at": s.discovery_requested_at, "discovery_completed_at": s.discovery_completed_at,
             "discovery_error": s.discovery_error, "discovery_pages_completed": s.discovery_pages_completed,
             "discovery_objects_inserted": s.discovery_objects_inserted,
             # Null means that a completed inventory is not available yet;
             # zero is a valid discovered inventory and is deliberately kept.
             "inventory_size_bytes": ((s.discovery_size_bytes if compact_mode else
                                         totals.get(s.id, (0, 0, 0, 0, 0))[4])
                                      if s.status == "DISCOVERED" else None),
             "last_discovery_mode": s.last_discovery_mode, "discovery_generation": s.discovery_generation,
             "discovery_can_resume": bool(s.discovery_continuation_token),
             "deactivated": s.archived_at is not None, "deactivated_at": s.archived_at,
             "lifecycle_status": ("DEACTIVATED" if s.archived_at is not None else "ACTIVE"),
             # Compatibility for older API clients; new clients must use
             # deactivated/deactivated_at.
             "archived_at": s.archived_at,
             # Inventory and migration are separate lifecycles.  In
             # particular, DISCOVERED means the inventory is ready; it must
             # not make an active continuous pipeline look idle.
             "inventory_status": s.status,
             "pipeline_status": (latest_pipeline_by_source[s.id].status
                                 if s.id in latest_pipeline_by_source else "NOT_STARTED"),
             # Keep source selection lightweight.  The UI uses these compact
             # pipeline attributes to render its controls without asking for
             # the complete source summary a second time.
             "pipeline_scheduled_restores": (bool(latest_pipeline_by_source[s.id].scheduled_restores)
                                             if s.id in latest_pipeline_by_source else False),
             "pipeline_restore_days": (int(latest_pipeline_by_source[s.id].restore_days or 0)
                                       if s.id in latest_pipeline_by_source else 0),
             "destination_validation": {"status": s.destination_validation_status, "at": s.destination_validation_at,
                                        "missing": s.destination_missing_count, "size_mismatches": s.destination_size_mismatch_count,
                                        "metadata_mismatches": s.destination_metadata_mismatch_count, "extras": s.destination_extra_count,
                                        "found_objects": s.destination_found_count, "found_bytes": s.destination_found_bytes,
                                        "missing_bytes": s.destination_missing_bytes,
                                        "size_mismatch_bytes": s.destination_size_mismatch_bytes},
             "migration_status": migration_status(s), "operational_status": operational_status(s),
             "can_delete": not source_has_executed_wave(session, s.id),
             "scope_conflicts": ([] if False else
                                 active_source_scope_conflicts(session, s.s3_bucket, source_prefix_values(s), s.id))}
            for s in sources]


@app.post("/api/sources", status_code=201)
def create_source(payload: SourceCreate, session: Session = Depends(get_session)) -> dict:
    if session.scalar(select(Source).where(Source.name == payload.name)):
        raise HTTPException(status_code=409, detail="Source name already exists")
    if payload.aws_connection_id is None:
        raise HTTPException(status_code=422, detail="Select an AWS connection before creating a source")
    if payload.migration_project_id is None:
        raise HTTPException(
            status_code=422,
            detail="Select an active migration project before creating a source",
        )
    if payload.migration_project_name is not None:
        raise HTTPException(
            status_code=422,
            detail="Create and select the migration project before creating its source",
        )
    if not session.scalar(select(OciBucketCache.id).where(OciBucketCache.name == payload.destination_bucket)):
        raise HTTPException(status_code=422, detail="Choose a destination bucket from the OCI cache; refresh it in Settings first")
    if payload.aws_connection_id is not None:
        connection = connection_or_404(session, payload.aws_connection_id)
        if connection.archived_at:
            raise HTTPException(status_code=409, detail="Archived AWS connections cannot be used by new sources")
        region = (session.get(AwsConnectionRegion, payload.aws_connection_region_id)
                  if payload.aws_connection_region_id else session.scalar(select(AwsConnectionRegion).where(
                      AwsConnectionRegion.aws_connection_id == connection.id,
                      AwsConnectionRegion.aws_region == payload.aws_region,
                  )))
        if not region or region.aws_connection_id != connection.id or not region.active:
            raise HTTPException(status_code=422, detail="Source AWS region is defined by the selected AWS connection; select an active regional profile")
        if payload.aws_region != region.aws_region:
            raise HTTPException(status_code=422, detail="Source AWS region must match the selected regional profile")
    prefixes = normalize_source_prefixes(payload.s3_prefixes, payload.s3_prefix)
    conflicts = active_source_scope_conflicts(session, payload.s3_bucket, prefixes)
    if conflicts:
        names = ", ".join(sorted({item["source_name"] for item in conflicts}))
        raise HTTPException(status_code=409, detail=(
            f"S3 prefix scope overlaps active source(s): {names}. Deactivate the conflicting source or remove the overlapping prefix."
        ))
    project, destination_prefix = normalized_project_destination_route(
        session, payload.migration_project_id, payload.destination_bucket, payload.destination_prefix,
        identity_copy=payload.destination_identity_copy,
    )
    source_data = payload.model_dump(exclude={"s3_prefixes", "migration_project_name"})
    source_data["migration_project_id"] = project.id if project else None
    source_data["destination_prefix"] = destination_prefix
    source_data["s3_prefix"] = prefixes[0]
    source = Source(**source_data)
    source.aws_connection_region = region
    freeze_source_endpoint_configuration(source, connection)
    session.add(source)
    session.flush()
    session.add_all(SourcePrefix(source_id=source.id, prefix=prefix) for prefix in prefixes)
    try:
        topology = precheck_source_aws_topology(source)
    except RuntimeError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    source.aws_bucket_region = topology["bucket_region"]
    record_event(
        session, "SOURCE_CREATED",
        (f"Source '{source.name}' configured; bucket region {topology['bucket_region']}; "
         f"S3 endpoint mode {topology['endpoint_mode']}"),
        source_id=source.id, migration_project_id=(project.id if project else None),
    )
    session.commit()
    return {"id": source.id, "name": source.name, "status": source.status,
            "migration_project_id": source.migration_project_id,
            "migration_project_name": project.name if project else None,
            "aws_bucket_region": source.aws_bucket_region}


@app.put("/api/sources/{source_id}")
def update_source(source_id: int, payload: SourceUpdate, session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    objects = session.scalar(select(func.count(ObjectRecord.id)).where(ObjectRecord.source_id == source_id)) or 0
    waves = session.scalar(select(func.count(Wave.id)).where(Wave.source_id == source_id)) or 0
    if objects or waves:
        raise HTTPException(status_code=409, detail="A source with inventory or waves is immutable to preserve auditability")
    duplicate = session.scalar(select(Source.id).where(Source.name == payload.name, Source.id != source_id))
    if duplicate:
        raise HTTPException(status_code=409, detail="Source name already exists")
    if not session.scalar(select(OciBucketCache.id).where(OciBucketCache.name == payload.destination_bucket)):
        raise HTTPException(status_code=422, detail="Choose a destination bucket from the OCI cache; refresh it in Settings first")
    if payload.aws_connection_id is not None:
        connection = connection_or_404(session, payload.aws_connection_id)
        if connection.archived_at:
            raise HTTPException(status_code=409, detail="Archived AWS connections cannot be used by sources")
        region = (session.get(AwsConnectionRegion, payload.aws_connection_region_id)
                  if payload.aws_connection_region_id else session.scalar(select(AwsConnectionRegion).where(
                      AwsConnectionRegion.aws_connection_id == connection.id,
                      AwsConnectionRegion.aws_region == payload.aws_region,
                  )))
        if not region or region.aws_connection_id != connection.id or not region.active:
            raise HTTPException(status_code=422, detail="Source AWS region is defined by the selected AWS connection; select an active regional profile")
        if payload.aws_region != region.aws_region:
            raise HTTPException(status_code=422, detail="Source AWS region must match the selected regional profile")
    prefixes = normalize_source_prefixes(payload.s3_prefixes, payload.s3_prefix)
    conflicts = active_source_scope_conflicts(session, payload.s3_bucket, prefixes, source_id)
    if conflicts:
        names = ", ".join(sorted({item["source_name"] for item in conflicts}))
        raise HTTPException(status_code=409, detail=(
            f"S3 prefix scope overlaps active source(s): {names}. Deactivate the conflicting source or remove the overlapping prefix."
        ))
    if payload.migration_project_name is not None:
        raise HTTPException(status_code=422, detail="Create a migration project before associating an existing source")
    # Older source editors do not know project fields.  Omitted fields must
    # preserve an unstarted project's route rather than silently detaching it.
    requested_project_id = (payload.migration_project_id
                            if "migration_project_id" in payload.model_fields_set
                            else source.migration_project_id)
    requested_destination_prefix = (payload.destination_prefix
                                    if "destination_prefix" in payload.model_fields_set
                                    else source.destination_prefix)
    requested_identity_copy = (payload.destination_identity_copy
                               if "destination_identity_copy" in payload.model_fields_set
                               else source.destination_identity_copy)
    project, destination_prefix = normalized_project_destination_route(
        session, requested_project_id, payload.destination_bucket,
        requested_destination_prefix, identity_copy=requested_identity_copy,
        exclude_source_id=source.id,
    )
    source_data = payload.model_dump(exclude={"s3_prefixes", "migration_project_name"})
    if "migration_project_id" in payload.model_fields_set:
        source_data["migration_project_id"] = project.id if project else None
    else:
        source_data.pop("migration_project_id", None)
    if "destination_prefix" in payload.model_fields_set:
        source_data["destination_prefix"] = destination_prefix
    else:
        source_data.pop("destination_prefix", None)
    if "destination_identity_copy" not in payload.model_fields_set:
        source_data.pop("destination_identity_copy", None)
    for field, value in source_data.items():
        setattr(source, field, value)
    if payload.aws_connection_id is not None:
        source.aws_connection_region = region
        freeze_source_endpoint_configuration(source, connection)
    source.s3_prefix = prefixes[0]
    session.query(SourcePrefix).filter(SourcePrefix.source_id == source.id).delete(synchronize_session=False)
    session.add_all(SourcePrefix(source_id=source.id, prefix=prefix) for prefix in prefixes)
    try:
        topology = precheck_source_aws_topology(source)
    except RuntimeError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    source.aws_bucket_region = topology["bucket_region"]
    record_event(
        session, "SOURCE_UPDATED",
        (f"Source '{source.name}' configuration updated; bucket region {topology['bucket_region']}; "
         f"S3 endpoint mode {topology['endpoint_mode']}"),
        source_id=source.id, migration_project_id=(project.id if project else None),
    )
    session.commit()
    return {"id": source.id, "name": source.name, "status": source.status,
            "aws_bucket_region": source.aws_bucket_region}


@app.post("/api/sources/{source_id}/aws-precheck")
def precheck_source_aws(source_id: int, session: Session = Depends(get_session)) -> dict:
    """Revalidate one selected source without listing or changing its inventory."""
    source = active_source_or_409(session, source_id)
    try:
        topology = precheck_source_aws_topology(source)
    except RuntimeError as error:
        record_event(session, "SOURCE_AWS_PRECHECK_FAILED", str(error), source_id=source.id)
        session.commit()
        raise HTTPException(status_code=422, detail=str(error)) from error
    source.aws_bucket_region = topology["bucket_region"]
    record_event(
        session, "SOURCE_AWS_PRECHECK_VALIDATED",
        (f"Source bucket '{source.s3_bucket}' confirmed in {topology['bucket_region']}; "
         f"connection region {topology['connection_region']}; S3 endpoint mode {topology['endpoint_mode']}"),
        source_id=source.id,
    )
    session.commit()
    return {"source_id": source.id, **topology}


@app.post("/api/sources/{source_id}/migrate-aws-connection")
def migrate_legacy_source_connection(source_id: int, payload: LegacySourceConnectionMigration, session: Session = Depends(get_session)) -> dict:
    """Adopt a legacy source into an equivalent immutable AWS connection."""
    source = active_source_or_409(session, source_id)
    if source.aws_connection_id is not None:
        raise HTTPException(status_code=409, detail="This source already uses an AWS connection")
    running = session.scalar(
        select(func.count(Task.id)).join(Wave).where(Wave.source_id == source.id, Task.state == TaskState.RUNNING)
    ) or 0
    if running:
        raise HTTPException(status_code=409, detail="Pause or wait for running tasks before migrating this source")
    connection = connection_or_404(session, payload.aws_connection_id)
    if connection.archived_at:
        raise HTTPException(status_code=409, detail="Archived AWS connections cannot be used by sources")
    if source.aws_region != connection.default_region:
        raise HTTPException(status_code=422, detail="Source AWS region must match the AWS connection")
    settings = runtime_settings(session)
    try:
        values = aws_secret_payload(connection.secret_ocid)
    except Exception as error:
        raise HTTPException(status_code=422, detail=f"AWS connection Secret is no longer compatible: {type(error).__name__}") from error
    if not (
        values["migration_role_arn"] == settings.aws_migration_role_arn.strip()
        and values["batch_operations_role_arn"] == settings.aws_batch_role_arn.strip()
        and values["control_bucket"] == settings.aws_control_bucket.strip()
    ):
        raise HTTPException(status_code=422, detail="AWS connection must match the legacy roles and control bucket for audited source migration")
    source.aws_connection_id = connection.id
    freeze_source_endpoint_configuration(source, connection)
    record_event(session, "SOURCE_AWS_CONNECTION_MIGRATED", f"Source '{source.name}' adopted AWS connection '{connection.label}' without changing inventory or waves", source_id=source.id)
    # Archived test/history sources never execute again and must not keep a
    # retired credential path alive for active operations.
    remaining_legacy = session.scalar(select(func.count(Source.id)).where(
        Source.id != source.id, Source.aws_connection_id.is_(None), Source.archived_at.is_(None)
    )) or 0
    legacy_cleared = False
    if not remaining_legacy:
        settings.aws_migration_role_arn = ""
        settings.aws_batch_role_arn = ""
        settings.aws_control_bucket = ""
        settings.aws_control_prefix = ""
        legacy_cleared = True
        record_event(session, "LEGACY_AWS_CONFIGURATION_CLEARED", "All sources use immutable AWS connections; legacy runtime AWS configuration cleared")
    session.commit()
    return {"id": source.id, "name": source.name, "aws_connection_id": connection.id, "aws_connection_label": connection.label, "legacy_configuration_cleared": legacy_cleared}


@app.post("/api/legacy-aws/retire")
def retire_legacy_aws_configuration(session: Session = Depends(get_session)) -> dict:
    """Erase retired global AWS settings after every active source is connected."""
    legacy_sources = session.scalar(select(func.count(Source.id)).where(
        Source.aws_connection_id.is_(None), Source.archived_at.is_(None)
    )) or 0
    if legacy_sources:
        raise HTTPException(status_code=409, detail="Migrate or deactivate every active legacy source before retiring global AWS configuration")
    running = session.scalar(select(func.count(Task.id)).where(Task.state == TaskState.RUNNING)) or 0
    if running:
        raise HTTPException(status_code=409, detail="Pause or wait for running tasks before retiring global AWS configuration")
    settings = runtime_settings(session)
    settings.aws_migration_role_arn = ""
    settings.aws_batch_role_arn = ""
    settings.aws_control_bucket = ""
    settings.aws_control_prefix = ""
    record_event(session, "LEGACY_AWS_CONFIGURATION_CLEARED", "Global AWS roles, control bucket and prefix cleared after connection migration")
    session.commit()
    return {"retired": True}


def source_has_executed_wave(session: Session, source_id: int) -> bool:
    """A queued or drafted wave is removable; a claimed wave is audit data."""
    task_was_claimed = session.scalar(
        select(func.count(Task.id)).join(Wave).where(Wave.source_id == source_id, Task.attempts > 0)
    ) or 0
    progressed_object = session.scalar(select(func.count(ObjectRecord.id)).where(
        ObjectRecord.source_id == source_id,
        ObjectRecord.state.not_in([
            ObjectState.DISCOVERED, ObjectState.PRESENT_IN_DESTINATION,
            ObjectState.WAVE_ASSIGNED,
        ]),
    )) or 0
    submitted_batch = session.scalar(select(func.count(Wave.id)).where(
        Wave.source_id == source_id, Wave.batch_job_id.is_not(None)
    )) or 0
    return bool(task_was_claimed or progressed_object or submitted_batch)


def active_source_or_409(session: Session, source_id: int) -> Source:
    source = source_or_404(session, source_id)
    if source.archived_at:
        raise HTTPException(status_code=409, detail="Deactivated sources are read-only")
    if source.migration_project and source.migration_project.archived_at:
        raise HTTPException(status_code=409, detail="Source belongs to an archived migration project and is read-only")
    return source


def delete_unexecuted_source_data(session: Session, source_id: int) -> dict[str, int]:
    """Delete an unexecuted source in foreign-key-safe dependency order.

    A source that has never executed a wave is a preview/plan, not audit
    evidence.  It is therefore removable together with its durable discovery
    queue entries, planned waves and local observations.  The explicit order
    also makes this safe for PostgreSQL installations that enforce every FK.
    """
    wave_ids = list(session.scalars(select(Wave.id).where(Wave.source_id == source_id)))
    attempt_ids = list(session.scalars(select(RestoreAttempt.id).where(RestoreAttempt.wave_id.in_(wave_ids)))) if wave_ids else []
    deleted: dict[str, int] = {}
    deleted["events"] = session.query(Event).filter(
        (Event.source_id == source_id) | (Event.wave_id.in_(wave_ids) if wave_ids else False)
    ).delete(synchronize_session=False)
    if attempt_ids:
        deleted["restore_results"] = session.query(RestoreObjectResult).filter(RestoreObjectResult.attempt_id.in_(attempt_ids)).delete(synchronize_session=False)
        deleted["restore_attempts"] = session.query(RestoreAttempt).filter(RestoreAttempt.id.in_(attempt_ids)).delete(synchronize_session=False)
    else:
        deleted["restore_results"], deleted["restore_attempts"] = 0, 0
    deleted["tasks"] = session.query(Task).filter(Task.wave_id.in_(wave_ids)).delete(synchronize_session=False) if wave_ids else 0
    # A decision is audit evidence only after work is actually executed.  A
    # pristine source may be deleted, so remove its unclaimed planning traces
    # before queue rows; this also keeps PostgreSQL FK enforcement explicit.
    deleted["transfer_lane_decisions"] = session.query(TransferLaneDecision).filter(
        TransferLaneDecision.source_id == source_id
    ).delete(synchronize_session=False)
    # Object-level transfer work is durable as well.  It must be removed
    # before inventory objects/waves, otherwise PostgreSQL correctly blocks
    # deletion through the queue-item foreign keys.
    deleted["transfer_queue_items"] = session.query(TransferQueueItem).filter(
        TransferQueueItem.source_id == source_id
    ).delete(synchronize_session=False)
    # Changes may point at a successor object revision, so they must be
    # removed before the inventory objects themselves.
    deleted["discovery_changes"] = session.query(DiscoveryChange).filter(DiscoveryChange.source_id == source_id).delete(synchronize_session=False)
    deleted["objects"] = session.query(ObjectRecord).filter(ObjectRecord.source_id == source_id).delete(synchronize_session=False)
    deleted["waves"] = session.query(Wave).filter(Wave.source_id == source_id).delete(synchronize_session=False)
    deleted["pipeline_runs"] = session.query(DynamicPipelineRun).filter(DynamicPipelineRun.source_id == source_id).delete(synchronize_session=False)
    deleted["discovery_jobs"] = session.query(DiscoveryJob).filter(DiscoveryJob.source_id == source_id).delete(synchronize_session=False)
    return deleted


def cancel_active_wave_tasks(session: Session, wave: Wave, reason: str) -> int:
    """Durably remove pending work for an operator-paused wave.

    A wave state alone is not enough: queued tasks survive restarts and used
    to remain executable after a source had been deactivated. Cancellation keeps
    the immutable task record while making it ineligible for every worker.
    """
    tasks = list(session.scalars(select(Task).where(
        Task.wave_id == wave.id,
        Task.state.in_([TaskState.READY, TaskState.RUNNING]),
    )))
    for task in tasks:
        task.state = TaskState.CANCELLED
        task.worker_id = None
        task.lease_expires_at = None
        task.error = f"Cancelled: {reason}"
    # The continuous lane is object-scoped.  Ready entries must be cancelled
    # with the wave or a later source dispatcher could still claim them after
    # the wave disappeared from the operator's queue.  A LEASED object is
    # allowed to reach its safe object boundary; the worker sees PAUSED before
    # claiming the next batch.
    items = list(session.scalars(select(TransferQueueItem).where(
        TransferQueueItem.wave_id == wave.id,
        TransferQueueItem.state.in_([
            TransferQueueState.AVAILABLE, TransferQueueState.READY,
            TransferQueueState.RETRY_WAIT, TransferQueueState.MULTIPART_RESUME,
        ]),
    )))
    for item in items:
        item.state = TransferQueueState.CANCELLED
        item.lease_token = item.lease_owner = None
        item.lease_expires_at = None
        item.decision_reason = f"Cancelled: {reason}"
    return len(tasks) + len(items)


def deactivate_source_work(session: Session, source: Source, reason: str) -> int:
    """Stop all executable control-plane work owned by a deactivated source."""
    cancelled = 0
    terminal = {"COMPLETED", "VERIFIED", "TRANSFERRED", "TRANSFERRED_WITH_ERRORS", "VERIFICATION_FAILED"}
    for wave in session.scalars(select(Wave).where(Wave.source_id == source.id)):
        cancelled += cancel_active_wave_tasks(session, wave, reason)
        if wave.status not in terminal:
            wave.status = "PAUSED"
    for job in session.scalars(select(DiscoveryJob).where(
        DiscoveryJob.source_id == source.id,
        DiscoveryJob.state.in_([TaskState.READY, TaskState.RUNNING]),
    )):
        job.state, job.worker_id, job.lease_expires_at = TaskState.CANCELLED, None, None
        job.error = f"Cancelled: {reason}"
        cancelled += 1
    for run in session.scalars(select(DynamicPipelineRun).where(
        DynamicPipelineRun.source_id == source.id,
        DynamicPipelineRun.status.not_in(["COMPLETED", "HISTORICAL"]),
    )):
        run.status = "HISTORICAL"
        run.scheduled_restores = False
        run.completed_at = run.completed_at or utcnow()
    return cancelled


def reconcile_deactivated_source_work(session: Session) -> int:
    """Backstop for deactivated sources, including legacy archived rows."""
    cancelled = 0
    for source in session.scalars(select(Source).where(Source.archived_at.is_not(None))):
        cancelled += deactivate_source_work(session, source, "source is deactivated")
    return cancelled


# Compatibility for workers imported from a release during a rolling deploy.
reconcile_archived_source_work = reconcile_deactivated_source_work


@app.delete("/api/sources/{source_id}")
def delete_source(source_id: int, session: Session = Depends(get_session)) -> dict:
    source = source_or_404(session, source_id)
    if source_has_executed_wave(session, source_id):
        raise HTTPException(status_code=409, detail="This source has an executed wave and must be deactivated, not deleted")
    try:
        deleted = delete_unexecuted_source_data(session, source_id)
        session.delete(source)
        session.commit()
    except IntegrityError as error:
        session.rollback()
        # Do not expose a raw database exception to the browser.  The source
        # remains untouched because the transaction was rolled back.
        raise HTTPException(status_code=409, detail="The source could not be deleted because it still has protected operational records. Refresh the source and deactivate it if a wave was executed.") from error
    return {"id": source_id, "deleted": True, "removed": deleted}


@app.post("/api/sources/{source_id}/deactivate")
def deactivate_source(source_id: int, session: Session = Depends(get_session)) -> dict:
    source = source_or_404(session, source_id)
    if not source_has_executed_wave(session, source_id):
        raise HTTPException(status_code=409, detail="A source without an executed wave must be deleted, not deactivated")
    if source.archived_at is not None:
        return {"id": source.id, "status": source.status, "lifecycle_status": "DEACTIVATED", "deactivated": True,
                "deactivated_at": source.archived_at}
    cancelled = deactivate_source_work(session, source, "source deactivated by operator")
    # Preserve inventory/migration status: lifecycle deactivation is an
    # independent dimension represented by archived_at for DB compatibility.
    source.archived_at = utcnow()
    record_event(session, "SOURCE_DEACTIVATED", f"Source '{source.name}' deactivated; {cancelled} pending task(s) cancelled and historical data retained", source_id=source.id)
    session.commit()
    return {"id": source.id, "status": source.status, "lifecycle_status": "DEACTIVATED", "deactivated": True,
            "deactivated_at": source.archived_at}


@app.post("/api/sources/{source_id}/archive", deprecated=True)
def archive_source_compatibility(source_id: int, session: Session = Depends(get_session)) -> dict:
    """Legacy route: old clients now perform source deactivation."""
    return deactivate_source(source_id, session)


@app.post("/api/sources/{source_id}/inventory/import", status_code=201)
def import_inventory(source_id: int, payload: InventoryImport, session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    require_non_overlapping_source_scope(session, source)
    inserted = skipped_out_of_scope = 0
    for item in payload.items:
        if not source_key_in_scope(source, item.object_key):
            skipped_out_of_scope += 1
            continue
        duplicate = session.scalar(select(ObjectRecord.id).where(
            ObjectRecord.source_id == source_id,
            ObjectRecord.object_key == item.object_key,
            ObjectRecord.version_id == item.version_id,
        ))
        if duplicate:
            continue
        session.add(ObjectRecord(
            source_id=source_id,
            destination_object_key=resolve_destination_object_key(source, item.object_key),
            **item.model_dump(),
        ))
        inserted += 1
    duplicates = len(payload.items) - inserted - skipped_out_of_scope
    record_event(session, "INVENTORY_IMPORTED", f"Imported {inserted} inventory record(s); skipped {duplicates} duplicate(s) and {skipped_out_of_scope} out-of-scope record(s)", source_id=source_id)
    session.commit()
    return {"inserted": inserted, "skipped_duplicates": duplicates, "skipped_out_of_scope": skipped_out_of_scope}


def inventory_file_value(row: dict[str, str], *names: str) -> str | None:
    """Read an inventory column case-insensitively, including S3 CSV names."""
    normalized = {str(key).strip().lower().replace("_", ""): value for key, value in row.items() if key}
    for name in names:
        value = normalized.get(name.lower().replace("_", ""))
        if value is not None and str(value).strip() != "":
            return str(value).strip()
    return None


@app.post("/api/sources/{source_id}/inventory/upload", status_code=201)
def upload_inventory_file(source_id: int, inventory_file: UploadFile = File(...), rediscovery: bool = Query(False),
                          justification: str | None = Form(None), session: Session = Depends(get_session)) -> dict:
    """Import a scalable CSV inventory without calling AWS.

    The source must still be pristine.  This avoids a potentially ambiguous
    merge between a supplied inventory and an AWS discovery, and lets a large
    file be parsed in bounded batches directly on the VM.
    """
    source = active_source_or_409(session, source_id)
    require_non_overlapping_source_scope(session, source)
    if not rediscovery and session.scalar(select(Wave.id).where(Wave.source_id == source_id)):
        raise HTTPException(status_code=409, detail="Inventory file import is immutable after waves are created")
    if not rediscovery and session.scalar(select(ObjectRecord.id).where(ObjectRecord.source_id == source_id).limit(1)):
        raise HTTPException(status_code=409, detail="This source already has inventory records; create a new source or delete the unexecuted discovery first")
    if rediscovery and len((justification or "").strip()) <= 10:
        raise HTTPException(status_code=422, detail="Rediscovery justification must contain more than 10 characters")
    filename = inventory_file.filename or "inventory.csv"
    if not filename.lower().endswith((".csv", ".csv.gz", ".gz")):
        raise HTTPException(status_code=422, detail="Inventory file must be CSV UTF-8 or CSV.GZ")
    started = utcnow()
    raw = inventory_file.file
    binary = gzip.GzipFile(fileobj=raw, mode="rb") if filename.lower().endswith((".csv.gz", ".gz")) else raw
    try:
        reader = csv.DictReader(io.TextIOWrapper(binary, encoding="utf-8-sig", newline=""))
        if not reader.fieldnames:
            raise HTTPException(status_code=422, detail="Inventory CSV must contain a header row")
        pending: list[dict] = []
        inserted = 0
        for line_number, row in enumerate(reader, start=2):
            key = inventory_file_value(row, "object_key", "key")
            size = inventory_file_value(row, "size_bytes", "size")
            if not key or size is None:
                raise HTTPException(status_code=422, detail=f"Inventory row {line_number} requires object_key/Key and size_bytes/Size")
            if not source_key_in_scope(source, key):
                continue
            try:
                size_bytes = int(size)
            except ValueError as error:
                raise HTTPException(status_code=422, detail=f"Inventory row {line_number} has invalid size") from error
            if size_bytes < 0:
                raise HTTPException(status_code=422, detail=f"Inventory row {line_number} has negative size")
            last_modified = inventory_file_value(row, "last_modified", "lastmodifieddate")
            try:
                parsed_last_modified = datetime.fromisoformat(last_modified.replace("Z", "+00:00")) if last_modified else None
            except ValueError as error:
                raise HTTPException(status_code=422, detail=f"Inventory row {line_number} has invalid last_modified") from error
            pending.append({
                "source_id": source_id, "object_key": key, "size_bytes": size_bytes,
                "destination_object_key": resolve_destination_object_key(source, key),
                "version_id": inventory_file_value(row, "version_id", "versionid"),
                "etag": inventory_file_value(row, "etag"),
                "storage_class": inventory_file_value(row, "storage_class", "storageclass"),
                "archive_status": inventory_file_value(row, "archive_status", "archivestatus", "intelligent_tiering_access_tier", "intelligenttieringaccesstier"),
                "last_modified": parsed_last_modified,
                "metadata_json": inventory_file_value(row, "metadata_json") or "{}",
                "tags_json": inventory_file_value(row, "tags_json") or "{}",
                "source_checksum": inventory_file_value(row, "source_checksum", "checksum"),
                "checksum_algorithm": inventory_file_value(row, "checksum_algorithm") or None,
                "state": ObjectState.DISCOVERED,
            })
            if len(pending) >= 5000:
                if rediscovery:
                    added, _updated, _changed = merge_discovery_rows(session, source, pending)
                    inserted += added
                else:
                    session.bulk_insert_mappings(ObjectRecord, pending)
                    inserted += len(pending)
                pending.clear()
        if pending:
            if rediscovery:
                added, _updated, _changed = merge_discovery_rows(session, source, pending)
                inserted += added
            else:
                session.bulk_insert_mappings(ObjectRecord, pending)
                inserted += len(pending)
        if not inserted and not rediscovery:
            raise HTTPException(status_code=422, detail="Inventory CSV has no object records")
        source.status = "DISCOVERED"
        source.discovery_requested_at = started
        source.discovery_started_at = None
        source.discovery_completed_at = utcnow()
        source.discovery_elapsed_seconds = max(0, (source.discovery_completed_at - started).total_seconds())
        source.discovery_error = None
        source.discovery_continuation_token = None
        source.discovery_pages_completed = 0
        source.discovery_objects_inserted = inserted
        refresh_source_inventory_size_cache(session, source)
        source.last_discovery_mode = "INVENTORY_FILE"
        source.discovery_generation = int(source.discovery_generation or 0) + 1
        operation = "Rediscovery merged" if rediscovery else "Imported"
        record_event(session, "INVENTORY_FILE_REDISCOVERED" if rediscovery else "INVENTORY_FILE_IMPORTED", f"{operation} {inserted} new record(s) from inventory file '{filename}' without AWS discovery" + (f"; justification: {(justification or '').strip()}" if rediscovery else ""), source_id=source_id)
        session.commit()
        return {"source_id": source.id, "status": source.status, "inserted": inserted, "filename": filename, "rediscovery": rediscovery}
    except HTTPException:
        session.rollback()
        raise
    except (OSError, UnicodeDecodeError, csv.Error) as error:
        session.rollback()
        raise HTTPException(status_code=422, detail=f"Could not read inventory CSV: {type(error).__name__}") from error
    finally:
        inventory_file.file.close()


def queue_discovery(source: Source, session: Session, *, mode: str = "REMOTE_LIST", manifest_uri: str | None = None,
                    rediscovery: bool = False, justification: str | None = None) -> DiscoveryJob:
    require_non_overlapping_source_scope(session, source)
    if source.status == "DISCOVERING":
        raise HTTPException(status_code=409, detail="Discovery already running for this source")
    if not rediscovery and session.scalar(select(func.count(Wave.id)).where(Wave.source_id == source.id)):
        raise HTTPException(status_code=409, detail="Discovery is immutable after waves are created")
    if rediscovery and len((justification or "").strip()) <= 10:
        raise HTTPException(status_code=422, detail="Rediscovery justification must contain more than 10 characters")
    # A multi-prefix scan can have completed a prefix cleanly before a later
    # prefix fails; in that case the S3 token is empty but the durable prefix
    # cursor still identifies an exact safe resume point.
    resume = (not rediscovery and mode == "REMOTE_LIST" and source.status == "DISCOVERY_FAILED"
              and bool(source.discovery_continuation_token or source.discovery_prefix_index))
    # A remote discovery has one exact S3 continuation cursor.  Mixing it with
    # a previous inventory-file import (or silently starting over on completed
    # rows) makes the origin non-auditable and forces expensive duplicate
    # checks.  A failed remote discovery is the only valid resume case.
    if not rediscovery and not resume and session.scalar(select(ObjectRecord.id).where(ObjectRecord.source_id == source.id).limit(1)):
        raise HTTPException(status_code=409, detail="Remote discovery cannot replace or merge an existing inventory; create a new source or resume the failed remote discovery")
    existing_job = session.scalar(select(DiscoveryJob).where(
        DiscoveryJob.source_id == source.id,
        DiscoveryJob.state.in_([TaskState.READY, TaskState.RUNNING]),
    ).order_by(DiscoveryJob.id.desc()).limit(1))
    if existing_job:
        raise HTTPException(status_code=409, detail=f"Discovery job {existing_job.id} is already queued or running for this source")
    source.status = "DISCOVERY_QUEUED"
    source.discovery_requested_at = utcnow()
    source.discovery_completed_at = None
    source.discovery_error = None
    if not resume:
        source.discovery_continuation_token = None
        source.discovery_prefix_index = 0
        source.discovery_pages_completed = 0
        source.discovery_objects_inserted = 0
        source.discovery_size_bytes = None
        source.discovery_started_at = None
        source.discovery_elapsed_seconds = 0
    job = DiscoveryJob(source_id=source.id, mode=mode, inventory_manifest_uri=manifest_uri,
                       is_rediscovery=rediscovery, justification=(justification or "").strip() or None)
    session.add(job)
    label = "Rediscovery" if rediscovery else "Discovery"
    record_event(session, "REDISCOVERY_QUEUED" if rediscovery else "DISCOVERY_QUEUED",
                 f"{label} job queued ({mode}) {'from its durable checkpoint' if resume else ''} for source '{source.name}'" + (f"; justification: {job.justification}" if rediscovery else ""), source_id=source.id)
    session.commit()
    return job


@app.post("/api/sources/{source_id}/discovery")
def request_discovery(source_id: int, session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    job = queue_discovery(source, session)
    return {"source_id": source.id, "status": source.status, "job_id": job.id, "mode": job.mode}


@app.post("/api/sources/{source_id}/rediscovery")
def request_rediscovery(source_id: int, payload: RediscoveryRequest, session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    job = queue_discovery(source, session, rediscovery=True, justification=payload.justification)
    return {"source_id": source.id, "status": source.status, "job_id": job.id, "mode": job.mode, "rediscovery": True}


@app.post("/api/sources/{source_id}/inventory/manifest")
def request_inventory_manifest_import(source_id: int, payload: InventoryManifestImport,
                                      session: Session = Depends(get_session)) -> dict:
    """Queue direct import of a S3 Inventory manifest and all of its shards."""
    source = active_source_or_409(session, source_id)
    parsed = urlparse(payload.manifest_uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.lstrip("/"):
        raise HTTPException(status_code=422, detail="Manifest URI must use s3://bucket/key")
    job = queue_discovery(source, session, mode="S3_INVENTORY_MANIFEST", manifest_uri=payload.manifest_uri)
    return {"source_id": source.id, "status": source.status, "job_id": job.id, "mode": job.mode}


@app.post("/api/sources/{source_id}/rediscovery/inventory/manifest")
def request_inventory_manifest_rediscovery(source_id: int, payload: RediscoveryManifestImport,
                                            session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    parsed = urlparse(payload.manifest_uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.lstrip("/"):
        raise HTTPException(status_code=422, detail="Manifest URI must use s3://bucket/key")
    job = queue_discovery(source, session, mode="S3_INVENTORY_MANIFEST", manifest_uri=payload.manifest_uri,
                          rediscovery=True, justification=payload.justification)
    return {"source_id": source.id, "status": source.status, "job_id": job.id, "mode": job.mode, "rediscovery": True}


def refresh_source_inventory_size_cache(session: Session, source: Source) -> int:
    """Persist one completed inventory total for compact source-list rendering."""
    total = session.scalar(select(func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(
        ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True),
    ))
    source.discovery_size_bytes = int(total or 0)
    return int(source.discovery_size_bytes)


def discovery_inventory_health(source: Source, *, now: datetime | None = None,
                               old_after_days: int = 7) -> dict:
    """Describe inventory freshness without confusing a previous complete scan with an active one."""
    last_completed = source.discovery_completed_at
    age_seconds = (max(0, int((utc_timestamp(now or utcnow()) - utc_timestamp(last_completed)).total_seconds()))
                   if last_completed else None)
    status = str(source.status or "CONFIGURED").upper()
    if status == "DISCOVERY_FAILED":
        state = "FAILED_REDISCOVERY" if last_completed else "INCOMPLETE"
    elif status in {"DISCOVERING", "DISCOVERY_QUEUED"}:
        state = "UPDATING" if last_completed else "IN_PROGRESS"
    elif not last_completed:
        state = "UNKNOWN" if status == "DISCOVERED" else "NOT_DISCOVERED"
    elif age_seconds is not None and age_seconds >= old_after_days * 86400:
        state = "OLD"
    else:
        state = "CURRENT"
    return {"state": state, "last_completed_at": last_completed,
            "age_seconds": age_seconds, "old_after_days": old_after_days,
            "has_partial_run": bool(source.discovery_continuation_token)}


@app.get("/api/sources/{source_id}/summary")
def source_summary(source_id: int, session: Session = Depends(get_session)) -> dict:
    source_or_404(session, source_id)
    current = ObjectRecord.is_current_revision.is_(True)
    count, bytes_total = session.execute(select(func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(ObjectRecord.source_id == source_id, current)).one()
    # This replaces the former distinct-only query with the same scoped scan,
    # retaining the class names while also supplying the compact tier badges
    # with their actual inventory volume.  It is deliberately restricted to
    # the selected source and its current discovery revision.
    storage_class_sizes = [
        {
            "storage_class": str(storage_class or "UNKNOWN").upper(),
            "objects": int(objects or 0),
            "bytes": int(class_bytes or 0),
        }
        for storage_class, objects, class_bytes in session.execute(
            select(
                ObjectRecord.storage_class,
                func.count(ObjectRecord.id),
                func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
            )
            .where(ObjectRecord.source_id == source_id, current)
            .group_by(ObjectRecord.storage_class)
            .order_by(ObjectRecord.storage_class)
        ).all()
    ]
    storage_classes = [item["storage_class"] for item in storage_class_sizes]
    states = dict(session.execute(
        select(ObjectRecord.state, func.count(ObjectRecord.id))
        .where(ObjectRecord.source_id == source_id, current)
        .group_by(ObjectRecord.state)
    ).all())
    source = source_or_404(session, source_id)
    # Older discoveries predate the compact-list cache. This request already
    # calculated the exact total for the selected source, so persist it here
    # without adding any background/global inventory aggregation.
    if source.status == "DISCOVERED" and source.discovery_size_bytes is None:
        source.discovery_size_bytes = int(bytes_total or 0)
        session.commit()
    change_counts = dict(session.execute(
        select(DiscoveryChange.change_type, func.count(DiscoveryChange.id))
        .where(DiscoveryChange.source_id == source_id).group_by(DiscoveryChange.change_type)
    ).all())
    newest_pending_change = session.scalar(select(func.max(DiscoveryChange.detected_at)).where(
        DiscoveryChange.source_id == source_id, DiscoveryChange.change_type == "MODIFIED",
        DiscoveryChange.reprocessed_object_id.is_(None)
    ))
    pending_modified_changes = session.scalar(select(func.count(DiscoveryChange.id)).where(
        DiscoveryChange.source_id == source_id, DiscoveryChange.change_type == "MODIFIED",
        DiscoveryChange.reprocessed_object_id.is_(None)
    )) or 0
    # This deliberately excludes time spent waiting in the durable queue.  If a
    # discovery is currently being processed, include only its active slice.
    discovery_duration_seconds = float(source.discovery_elapsed_seconds or 0)
    if source.status == "DISCOVERING" and source.discovery_started_at:
        discovery_duration_seconds += max(0, (utcnow() - source.discovery_started_at).total_seconds())
    delivery_verified = session.scalar(select(func.count(ObjectRecord.id)).where(ObjectRecord.source_id == source_id, ObjectRecord.delivery_integrity_status == "OCI_ACCEPTED")) or 0
    all_transferred = (states.get(ObjectState.TRANSFERRED, 0) + states.get(ObjectState.VERIFIED, 0)) == count
    adopted = states.get(ObjectState.PRESENT_IN_DESTINATION, 0)
    migration_status = "DESTINATION_DIVERGENT" if source.destination_validation_status == "DIFFERENT" else "COMPLETED" if source.status == "DISCOVERED" and count and (source.destination_validation_status == "VALID" or states.get(ObjectState.VERIFIED, 0) == count or (all_transferred and delivery_verified == count)) else "AWAITING_INTEGRITY_VERIFICATION" if source.status == "DISCOVERED" and count and all_transferred else "IN_PROGRESS" if count else "NOT_STARTED"
    pipeline = session.scalar(
        select(DynamicPipelineRun).where(DynamicPipelineRun.source_id == source_id)
        .order_by(DynamicPipelineRun.id.desc()).limit(1)
    )
    return {"source_id": source_id, "objects": count, "bytes": bytes_total,
            "storage_classes": storage_classes, "storage_class_sizes": storage_class_sizes,
            "object_states": states, "adopted_objects": adopted, "migration_status": migration_status,
            # Source selection must stay inexpensive. The final report has its
            # own endpoint and is calculated only when the operator opens it.
            "completion_statistics_available": migration_status == "COMPLETED",
            "pipeline": {"status": pipeline.status if pipeline else "NOT_STARTED",
                         "run_id": pipeline.id if pipeline else None,
                         "scheduled_restores": bool(pipeline.scheduled_restores) if pipeline else False,
                         "restore_days": int(pipeline.restore_days or 0) if pipeline else 0,
                         "discovery_generation": int(pipeline.discovery_generation or 0) if pipeline else 0},
            "destination_validation": {"status": source.destination_validation_status, "at": source.destination_validation_at,
                                       "missing": source.destination_missing_count, "size_mismatches": source.destination_size_mismatch_count,
                                       "metadata_mismatches": source.destination_metadata_mismatch_count, "extras": source.destination_extra_count,
                                       "found_objects": source.destination_found_count, "found_bytes": source.destination_found_bytes,
                                       "missing_bytes": source.destination_missing_bytes,
                                       "size_mismatch_bytes": source.destination_size_mismatch_bytes,
                                       "current_for_modified_changes": bool(newest_pending_change and source.destination_validation_at and source.destination_validation_at >= newest_pending_change)},
            "discovery": {"status": source.status, "requested_at": source.discovery_requested_at,
                          "completed_at": source.discovery_completed_at, "error": source.discovery_error,
                          "inventory_health": discovery_inventory_health(source),
                          "duration_seconds": int(discovery_duration_seconds),
                          "pages_completed": source.discovery_pages_completed,
                          "objects_inserted": source.discovery_objects_inserted,
                          "mode": source.last_discovery_mode, "generation": source.discovery_generation,
                          "changes": change_counts, "pending_modified_changes": int(pending_modified_changes),
                          "objects_per_second": round(count / discovery_duration_seconds, 2) if discovery_duration_seconds else 0,
                          "pages_per_minute": round(source.discovery_pages_completed * 60 / discovery_duration_seconds, 2) if discovery_duration_seconds else 0,
                          "can_resume": bool(source.discovery_continuation_token)}}


@app.get("/api/sources/{source_id}/completion-statistics")
def source_completion_report(source_id: int, session: Session = Depends(get_session)) -> dict:
    """Calculate the expensive final report only when the operator requests it."""
    source = source_or_404(session, source_id)
    current = ObjectRecord.is_current_revision.is_(True)
    count = session.scalar(select(func.count(ObjectRecord.id)).where(
        ObjectRecord.source_id == source.id, current
    )) or 0
    verified = session.scalar(select(func.count(ObjectRecord.id)).where(
        ObjectRecord.source_id == source.id, current,
        ObjectRecord.state == ObjectState.VERIFIED
    )) or 0
    accepted = session.scalar(select(func.count(ObjectRecord.id)).where(
        ObjectRecord.source_id == source.id, current,
        ObjectRecord.delivery_integrity_status == "OCI_ACCEPTED"
    )) or 0
    transferred = session.scalar(select(func.count(ObjectRecord.id)).where(
        ObjectRecord.source_id == source.id, current,
        ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED])
    )) or 0
    completed = bool(source.status == "DISCOVERED" and count and (
        verified == count or (transferred == count and accepted == count)
    ))
    return source_completion_statistics(session, source, completed=completed)


@app.get("/api/sources/{source_id}/throughput-samples")
def source_throughput_samples(
    source_id: int, buckets: int = Query(default=180, ge=24, le=360),
    session: Session = Depends(get_session),
) -> dict:
    """Return one bounded throughput/Raiju series for the whole transfer.

    Independent aggregate-byte measurements are authoritative wherever they
    exist because they capture throughput and active Raijus at the same
    instant.  Older history is reconstructed from durable completed segments;
    each point declares its provenance so the UI never presents reconstruction
    as direct telemetry.
    """
    source = source_or_404(session, source_id)
    settings = runtime_settings(session)
    try:
        estimate_basis = json.loads(source.completion_estimate_json or "{}")
    except (TypeError, ValueError):
        estimate_basis = {}
    # A final report is historical evidence.  A later settings change must not
    # rewrite its utilization percentage, so prefer the link contract frozen
    # when this source's completion estimate was captured.
    limit_mbps = float(estimate_basis.get("link_mbps") or settings.max_throughput_mbps or 0)

    measurement_rows = list(session.execute(select(
        TransferLaneMeasurement.observed_at,
        TransferLaneMeasurement.aggregate_mbps,
        TransferLaneMeasurement.active_workers,
    ).where(
        TransferLaneMeasurement.source_id == source.id,
        TransferLaneMeasurement.aggregate_mbps > 0,
        TransferLaneMeasurement.active_workers > 0,
    ).order_by(TransferLaneMeasurement.observed_at, TransferLaneMeasurement.id)))
    rows = list(session.execute(select(
        TransferLaneSegment.id,
        TransferLaneSegment.queue_item_id,
        TransferLaneSegment.started_at,
        TransferLaneSegment.completed_at,
        TransferLaneSegment.bytes_transferred,
    ).where(
        TransferLaneSegment.source_id == source.id,
        TransferLaneSegment.started_at.is_not(None),
        TransferLaneSegment.completed_at.is_not(None),
        TransferLaneSegment.bytes_transferred > 0,
    ).order_by(TransferLaneSegment.started_at, TransferLaneSegment.id)))
    latest_positive_id = {
        int(queue_item_id): int(segment_id)
        for segment_id, queue_item_id, _started_at, _completed_at, _bytes in rows
    }
    intervals = [
        (_completion_timestamp(started_at), _completion_timestamp(completed_at), int(size_bytes))
        for segment_id, queue_item_id, started_at, completed_at, size_bytes in rows
        if latest_positive_id.get(int(queue_item_id)) == int(segment_id)
        and completed_at > started_at
    ]
    if not intervals and not measurement_rows:
        return {"source_id": source.id, "limit_mbps": limit_mbps, "samples": 0,
                "measurement_samples": 0, "points": []}
    timeline_starts = [item[0] for item in intervals]
    timeline_ends = [item[1] for item in intervals]
    measurement_times = [_completion_timestamp(row[0]) for row in measurement_rows]
    start = min(timeline_starts + measurement_times)
    end = max(timeline_ends + measurement_times)
    span_seconds = max(1.0, (end - start).total_seconds())
    bucket_count = min(int(buckets), max(1, len(intervals), len(measurement_rows)))
    bucket_seconds = span_seconds / bucket_count
    bucket_bytes = [0.0 for _ in range(bucket_count)]
    bucket_worker_seconds = [0.0 for _ in range(bucket_count)]
    bucket_worker_events: list[list[tuple[datetime, int]]] = [[] for _ in range(bucket_count)]
    for interval_start, interval_end, size_bytes in intervals:
        duration = max(0.001, (interval_end - interval_start).total_seconds())
        first = max(0, min(bucket_count - 1, int((interval_start - start).total_seconds() / bucket_seconds)))
        last = max(0, min(bucket_count - 1, int((interval_end - start).total_seconds() / bucket_seconds)))
        for index in range(first, last + 1):
            bucket_start = start + timedelta(seconds=index * bucket_seconds)
            bucket_end = bucket_start + timedelta(seconds=bucket_seconds)
            clipped_start = max(interval_start, bucket_start)
            clipped_end = min(interval_end, bucket_end)
            overlap = max(0.0, (clipped_end - clipped_start).total_seconds())
            bucket_bytes[index] += size_bytes * overlap / duration
            if overlap > 0:
                bucket_worker_seconds[index] += overlap
                bucket_worker_events[index].extend([(clipped_start, 1), (clipped_end, -1)])

    measurement_buckets: list[list[tuple[float, int]]] = [[] for _ in range(bucket_count)]
    for observed_at, aggregate_mbps, active_workers in measurement_rows:
        timestamp = _completion_timestamp(observed_at)
        index = min(bucket_count - 1, max(0, int((timestamp - start).total_seconds() / bucket_seconds)))
        measurement_buckets[index].append((
            max(0.0, float(aggregate_mbps or 0)), max(0, int(active_workers or 0))
        ))

    def peak_workers(events: list[tuple[datetime, int]]) -> int:
        active = peak = 0
        # End events precede starts at an identical instant: adjacent segments
        # on one slot must not fabricate a momentary extra Raiju.
        for _timestamp, delta in sorted(events, key=lambda item: (item[0], item[1])):
            active += delta
            peak = max(peak, active)
        return peak

    points = []
    for index, transferred in enumerate(bucket_bytes):
        measured = measurement_buckets[index]
        if not measured and transferred <= 0:
            continue
        offset = span_seconds * (index + 0.5) / bucket_count
        if measured:
            rates = [entry[0] for entry in measured]
            workers = [entry[1] for entry in measured]
            observed_mbps = sum(rates) / len(rates)
            average_workers = sum(workers) / len(workers)
            minimum_workers, maximum_workers = min(workers), max(workers)
            provenance, sample_count = "MEASURED", len(measured)
        else:
            reconstructed_mbps = transferred * 8 / bucket_seconds / 1_000_000
            # Segment reconstruction distributes each object's bytes linearly
            # over its interval. Overlapping long objects can otherwise invent
            # a rate above the source's frozen link contract. Only direct
            # measurements may prove a real peak above that reference.
            observed_mbps = min(limit_mbps, reconstructed_mbps) if limit_mbps else reconstructed_mbps
            average_workers = bucket_worker_seconds[index] / bucket_seconds
            minimum_workers = 1 if average_workers > 0 else 0
            maximum_workers = peak_workers(bucket_worker_events[index])
            provenance, sample_count = "RECONSTRUCTED", 1
        points.append({
            "at": start + timedelta(seconds=offset),
            "minimum_mbps": round(observed_mbps, 2),
            "average_mbps": round(observed_mbps, 2),
            "maximum_mbps": round(observed_mbps, 2),
            "average_active_raijus": round(average_workers, 2),
            "minimum_active_raijus": minimum_workers,
            "maximum_active_raijus": maximum_workers,
            "provenance": provenance,
            "samples": sample_count,
        })
    measured_points = sum(point["provenance"] == "MEASURED" for point in points)
    return {
        "source_id": source.id, "limit_mbps": limit_mbps,
        "samples": len(intervals), "started_at": start, "completed_at": end,
        "measurement_samples": len(measurement_rows),
        "basis": "MEASURED_WITH_RECONSTRUCTED_HISTORY",
        "coverage": {"measured_points": measured_points,
                     "reconstructed_points": len(points) - measured_points},
        "points": points,
    }


@app.get("/api/sources/{source_id}/discovery-changes")
def source_discovery_changes(source_id: int, limit: int = 100, session: Session = Depends(get_session)) -> list[dict]:
    """Evidence of source updates detected without rewriting wave history."""
    source_or_404(session, source_id)
    rows = session.scalars(select(DiscoveryChange).where(DiscoveryChange.source_id == source_id)
                           .order_by(DiscoveryChange.detected_at.desc(), DiscoveryChange.id.desc()).limit(min(max(limit, 1), 1000)))
    return [{"id": row.id, "object_key": row.object_key, "type": row.change_type,
             "previous_size_bytes": row.previous_size_bytes, "current_size_bytes": row.current_size_bytes,
             "previous_etag": row.previous_etag, "current_etag": row.current_etag,
             "previous_version_id": row.previous_version_id, "current_version_id": row.current_version_id,
             "previous_last_modified": row.previous_last_modified, "current_last_modified": row.current_last_modified,
             "detected_at": row.detected_at, "discovery_job_id": row.discovery_job_id,
             "reprocessed_object_id": row.reprocessed_object_id, "reprocessed_at": row.reprocessed_at} for row in rows]


@app.post("/api/sources/{source_id}/discovery-changes/reprocess-modified")
def reprocess_modified_discovery_objects(source_id: int, session: Session = Depends(get_session)) -> dict:
    """Create eligible successor records without mutating migrated evidence.

    The operator must first reconcile OCI after the latest rediscovery.  A
    clean reconciliation proves the original version remains auditable before
    the new source revision is scheduled to overwrite that destination key.
    """
    source = active_source_or_409(session, source_id)
    changes = list(session.scalars(select(DiscoveryChange).where(
        DiscoveryChange.source_id == source.id, DiscoveryChange.change_type == "MODIFIED",
        DiscoveryChange.reprocessed_object_id.is_(None)
    ).order_by(DiscoveryChange.detected_at, DiscoveryChange.id)))
    if not changes:
        raise HTTPException(status_code=409, detail="No modified source objects are awaiting reprocessing")
    latest_change = max(change.detected_at for change in changes)
    if source.destination_validation_status != "VALID" or not source.destination_validation_at or source.destination_validation_at < latest_change:
        raise HTTPException(status_code=409, detail="Run Validate OCI destination after the latest rediscovery and resolve any divergence before reprocessing modified objects")
    created = 0
    for change in changes:
        prior = session.scalar(select(ObjectRecord).where(
            ObjectRecord.source_id == source.id, ObjectRecord.object_key == change.object_key,
            ObjectRecord.is_current_revision.is_(True)
        ).order_by(ObjectRecord.id.desc()).limit(1))
        if not prior:
            continue
        # The predecessor is immutable historical evidence.  Its linked wave,
        # integrity data and timestamps are deliberately retained.
        prior.is_current_revision, prior.superseded_at = False, utcnow()
        successor = ObjectRecord(
            source_id=source.id, previous_object_id=prior.id, object_key=prior.object_key,
            destination_object_key=object_destination_key(prior),
            version_id=change.current_version_id, size_bytes=change.current_size_bytes,
            etag=change.current_etag, storage_class=prior.storage_class,
            last_modified=change.current_last_modified, metadata_json=prior.metadata_json,
            tags_json=prior.tags_json, state=ObjectState.DISCOVERED,
        )
        session.add(successor)
        session.flush()
        change.reprocessed_object_id, change.reprocessed_at = successor.id, utcnow()
        created += 1
    if not created:
        raise HTTPException(status_code=409, detail="No active source revision could be prepared for reprocessing")
    record_event(session, "MODIFIED_SOURCE_REPROCESS_QUEUED",
                 f"Prepared {created} changed source object revision(s) for a new wave after successful OCI destination validation",
                 source_id=source.id)
    session.commit()
    return {"source_id": source.id, "created": created, "status": "DISCOVERED"}


@app.get("/api/sources/{source_id}/report")
def source_report(source_id: int, session: Session = Depends(get_session)) -> dict:
    """Consolidated local report; never contacts AWS or OCI."""
    source = source_or_404(session, source_id)
    waves = list(session.scalars(select(Wave).where(Wave.source_id == source.id).order_by(Wave.id)))
    items = []
    for wave in waves:
        total, bytes_total, transferred, transferred_bytes, failed = session.execute(select(
            func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]), 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]), ObjectRecord.size_bytes), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state == ObjectState.FAILED, 1), else_=0)), 0),
        ).where(ObjectRecord.wave_id == wave.id)).one()
        timing = restore_timing(session, wave.id)
        transfer_started_at, transfer_completed_at = session.execute(select(
            func.min(TransferLaneSegment.started_at),
            func.max(TransferLaneSegment.completed_at),
        ).where(
            TransferLaneSegment.wave_id == wave.id,
            TransferLaneSegment.bytes_transferred > 0,
        )).one()
        transfer_calendar_elapsed_seconds = (
            max(0, int((utc_timestamp(transfer_completed_at) - utc_timestamp(
                transfer_started_at
            )).total_seconds()))
            if transfer_started_at and transfer_completed_at else None
        )
        items.append({"wave_id": wave.id, "wave_name": wave.name, "status": wave.status,
                      "objects": int(total), "bytes": int(bytes_total), "transferred_objects": int(transferred),
                      "transferred_bytes": int(transferred_bytes), "failed_objects": int(failed),
                      "restore": timing,
                      "predicted_transfer_seconds": int(wave.predicted_transfer_seconds or 0),
                      "predicted_transfer_service_seconds": int(wave.predicted_transfer_seconds or 0),
                      "transfer_calendar_elapsed_seconds": transfer_calendar_elapsed_seconds,
                      "transfer_forecast_basis": "EXCLUSIVE_LANE_SERVICE",
                      "planned_restore_at": wave.planned_restore_at, "planned_transfer_start_at": wave.planned_transfer_start_at})
    return {"source": {"id": source.id, "name": source.name, "s3_bucket": source.s3_bucket,
                        "s3_prefix": source.s3_prefix, "s3_prefixes": source_prefix_values(source), "aws_region": source.aws_region,
                        "destination_bucket": source.destination_bucket},
            "generated_at": utcnow(), "waves": items}


@app.get("/api/sources/{source_id}/report.csv")
def source_report_csv(source_id: int, session: Session = Depends(get_session)) -> StreamingResponse:
    report = source_report(source_id, session)
    content = io.StringIO()
    writer = csv.writer(content)
    writer.writerow(["source", "wave_id", "wave_name", "status", "objects", "bytes", "transferred_objects", "transferred_bytes", "failed_objects", "restore_requested_at", "first_available_at", "all_available_at", "restore_elapsed_seconds", "predicted_transfer_service_seconds", "transfer_calendar_elapsed_seconds", "transfer_forecast_basis"])
    for wave in report["waves"]:
        timing = wave["restore"]
        writer.writerow([report["source"]["name"], wave["wave_id"], wave["wave_name"], wave["status"], wave["objects"], wave["bytes"], wave["transferred_objects"], wave["transferred_bytes"], wave["failed_objects"], timing["requested_at"], timing["first_available_at"], timing["last_available_at"], timing["restore_elapsed_seconds"], wave["predicted_transfer_service_seconds"], wave["transfer_calendar_elapsed_seconds"], wave["transfer_forecast_basis"]])
    return StreamingResponse(iter([content.getvalue()]), media_type="text/csv", headers={"Content-Disposition": f'attachment; filename="source-{source_id}-report.csv"'})


@app.get("/api/discovery-queue")
def discovery_queue(limit: int = 5, project_id: int | None = None,
                    focus_job_id: int | None = None,
                    session: Session = Depends(get_session)) -> list[dict]:
    """Show one current discovery execution per source, with bounded history.

    ``focus_job_id`` keeps a durable link from an operational report useful:
    the selected job is returned even when it would otherwise fall outside the
    compact queue window.
    """
    limit = min(max(limit, 1), 5)
    project = migration_project_or_404(session, project_id) if project_id is not None else None
    source_scope = Source.migration_project_id == project.id if project else True
    latest_ids = (
        select(DiscoveryJob.source_id.label("source_id"), func.max(DiscoveryJob.id).label("job_id"))
        .join(Source, DiscoveryJob.source_id == Source.id)
        .where(source_scope)
        .group_by(DiscoveryJob.source_id)
        .subquery()
    )
    rows = list(session.execute(
        select(DiscoveryJob, Source)
        .join(Source, DiscoveryJob.source_id == Source.id)
        .join(latest_ids, DiscoveryJob.id == latest_ids.c.job_id)
        .order_by(
            case((DiscoveryJob.state == TaskState.RUNNING, 0), (DiscoveryJob.state == TaskState.READY, 1), else_=2),
            DiscoveryJob.available_at, DiscoveryJob.id,
        ).limit(limit)
    ))
    if focus_job_id is not None and not any(job.id == focus_job_id for job, _ in rows):
        focused = session.execute(
            select(DiscoveryJob, Source)
            .join(Source, DiscoveryJob.source_id == Source.id)
            .where(DiscoveryJob.id == focus_job_id, source_scope)
        ).first()
        if focused:
            # Preserve the compact queue while guaranteeing that a link from
            # the permission report always lands on its own durable job.
            rows = [focused, *rows[:max(0, limit - 1)]]
    now = utcnow()
    source_ids = [source.id for _, source in rows]
    history_by_source: dict[int, list[DiscoveryJob]] = {}
    if source_ids:
        for historical in session.scalars(select(DiscoveryJob).where(
            DiscoveryJob.source_id.in_(source_ids)
        ).order_by(DiscoveryJob.source_id, DiscoveryJob.id.desc())):
            entries = history_by_source.setdefault(int(historical.source_id), [])
            if len(entries) < 20:
                entries.append(historical)

    def elapsed(job: DiscoveryJob, start: datetime | None = None) -> int:
        end = (now if job.state == TaskState.RUNNING or
               (start is not None and job.state == TaskState.READY)
               else (job.completed_at or job.created_at))
        start = start or job.created_at
        if start and start.tzinfo is None:
            started = start.replace(tzinfo=timezone.utc)
        else:
            started = start
        if end and end.tzinfo is None:
            end = end.replace(tzinfo=timezone.utc)
        return max(0, int((end - started).total_seconds())) if started and end else 0

    def probe_eta(job: DiscoveryJob) -> int | None:
        target = int(job.checkpoint_target_objects or 0)
        observed = int(job.checkpoint_objects_observed or 0)
        processing_seconds = elapsed(job, job.processing_started_at)
        if (job.mode != "INTELLIGENT_TIERING_ARCHIVE_PROBE"
                or job.state not in (TaskState.READY, TaskState.RUNNING)
                or not job.checkpoint_recorded_at or target <= 0 or observed <= 0
                or processing_seconds < 5):
            return None
        return math.ceil(max(0, target - observed) * processing_seconds / observed)

    def summary(job: DiscoveryJob) -> dict:
        return {
            "id": job.id, "state": job.state, "attempts": job.attempts,
            "error": job.error, "created_at": job.created_at,
            "completed_at": job.completed_at, "elapsed_seconds": elapsed(job),
        }

    return [{
        "id": job.id, "source_id": source.id, "source_name": source.name, "mode": job.mode,
        "state": job.state, "attempts": job.attempts, "available_at": job.available_at,
        "lease_expires_at": job.lease_expires_at, "worker_id": job.worker_id,
        "error": job.error, "created_at": job.created_at,
        "processing_started_at": job.processing_started_at,
        "completed_at": job.completed_at,
        # These are execution-scoped checkpoints.  Source counters describe
        # the currently materialized inventory and are intentionally not used
        # here: on a rediscovery they can legitimately stay at zero.
        "pages_completed": job.checkpoint_pages_completed,
        "objects_observed": job.checkpoint_objects_observed,
        "bytes_observed": job.checkpoint_bytes_observed,
        "target_objects": job.checkpoint_target_objects,
        "estimated_seconds_remaining": probe_eta(job),
        "current_prefix": job.checkpoint_prefix,
        "objects_per_second": round(int(job.checkpoint_objects_observed or 0) / max(1, elapsed(job, job.processing_started_at)), 2) if job.checkpoint_recorded_at else None,
        "checkpoint_recorded_at": job.checkpoint_recorded_at,
        "elapsed_seconds": elapsed(job),
        "history": [summary(entry) for entry in reversed(history_by_source.get(source.id, []))],
    } for job, source in rows]


@app.post("/api/sources/{source_id}/validate-destination")
def validate_destination(source_id: int, session: Session = Depends(get_session)) -> dict:
    """Explicit OCI-only final reconciliation against the durable discovery."""
    source = active_source_or_409(session, source_id)
    expected = {object_destination_key(obj): obj for obj in session.scalars(
        select(ObjectRecord).where(ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True))
    )}
    if not expected:
        raise HTTPException(status_code=409, detail="Run discovery before validating the destination")
    client = namespace = None
    try:
        import oci
        runtime = read_oci_runtime_config()
        signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
        client = oci_object_storage_client(signer, runtime)
        namespace, _ = resolve_object_storage_namespace(signer, runtime, client=client)
        found: dict[str, int] = {}
        for prefix in [destination_listing_prefix(source)]:
            start = None
            while True:
                arguments = {"prefix": prefix, "limit": 1000, "fields": "name,size"}
                if start:
                    arguments["start"] = start
                response = client.list_objects(namespace, source.destination_bucket, **arguments).data
                for item in response.objects:
                    found[item.name] = int(item.size)
                start = response.next_start_with
                if not start:
                    break
    except Exception as error:
        source.destination_validation_at, source.destination_validation_status = utcnow(), "FAILED"
        target = "OCI destination"
        # Keep the API response actionable without exposing a traceback or
        # credentials. The event preserves the same bounded diagnostic for
        # the operator's audit trail.
        diagnostic = str(error).replace("\n", " ").strip()[:500]
        detail = f"{target} validation failed: {type(error).__name__}"
        if diagnostic:
            detail += f" — {diagnostic}"
        record_event(session, "DESTINATION_VALIDATION_FAILED", detail, source_id=source.id)
        session.commit()
        raise HTTPException(status_code=502, detail=detail) from error
    missing = sorted(key for key in expected if key not in found)
    mismatched = sorted(key for key, obj in expected.items() if key in found and found[key] != obj.size_bytes)
    # The listing establishes coverage cheaply.  HeadObject is performed only
    # for matching objects already handled by Raijin and verifies the source
    # provenance metadata persisted at upload time. Fresh discovery rows may
    # instead be adopted from an external copy (such as rclone) by exact key
    # and size; that evidence is deliberately recorded as pre-existing rather
    # than being represented as a Raijin transfer.
    metadata_mismatched: list[str] = []
    for key, obj in expected.items():
        if key not in found or found[key] != obj.size_bytes or not destination_requires_raijin_provenance(obj):
            continue
        try:
            assert client is not None and namespace is not None
            headers = client.head_object(namespace, source.destination_bucket, key).headers
            if not destination_provenance_matches(obj, headers):
                metadata_mismatched.append(key)
        except Exception:
            metadata_mismatched.append(key)
    extras = sorted(key for key in found if key not in expected)
    missing_bytes = sum(int(expected[key].size_bytes or 0) for key in missing)
    size_mismatch_bytes = sum(
        abs(int(expected[key].size_bytes or 0) - int(found[key] or 0))
        for key in mismatched
    )
    source.destination_validation_at = utcnow()
    source.destination_missing_count, source.destination_size_mismatch_count = len(missing), len(mismatched)
    source.destination_metadata_mismatch_count, source.destination_extra_count = len(metadata_mismatched), len(extras)
    source.destination_found_count = len(found)
    source.destination_found_bytes = sum(found.values())
    source.destination_missing_bytes = missing_bytes
    source.destination_size_mismatch_bytes = size_mismatch_bytes
    source.destination_validation_status = "VALID" if not missing and not mismatched and not metadata_mismatched else "DIFFERENT"
    adopted_keys = [
        key for key, obj in expected.items()
        if key in found and found[key] == obj.size_bytes
        and key not in metadata_mismatched and destination_is_adoptable_external_copy(obj)
    ]
    adopted_at = source.destination_validation_at
    for offset in range(0, len(adopted_keys), 1000):
        for obj in session.scalars(select(ObjectRecord).where(
            ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True),
            ObjectRecord.destination_object_key.in_(adopted_keys[offset:offset + 1000])
        )):
            if destination_is_adoptable_external_copy(obj):
                obj.state = ObjectState.PRESENT_IN_DESTINATION
                obj.delivery_integrity_status = "OCI_PREEXISTING"
                obj.delivery_integrity_verified_at = adopted_at
                obj.integrity_error = None
    affected_wave_counts: dict[int, int] = {}
    divergent_keys = sorted(set(missing + mismatched + metadata_mismatched))
    for offset in range(0, len(divergent_keys), 1000):
        objects = list(session.scalars(select(ObjectRecord).where(
            ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True),
            ObjectRecord.destination_object_key.in_(divergent_keys[offset:offset + 1000])
        )))
        for obj in objects:
            obj.integrity_verified_at, obj.destination_checksum, obj.transferred_at = None, None, None
            obj.delivery_integrity_algorithm, obj.delivery_integrity_checksum = None, None
            obj.delivery_integrity_status, obj.delivery_integrity_verified_at = None, None
            obj.integrity_error = "OCI destination reconciliation found object missing, size-mismatched, or with mismatched provenance metadata"
            if obj.wave_id:
                obj.state = ObjectState.WAVE_ASSIGNED
                affected_wave_counts[obj.wave_id] = affected_wave_counts.get(obj.wave_id, 0) + 1
            else:
                obj.state = ObjectState.DISCOVERED
    for wave_id, affected_objects in affected_wave_counts.items():
        wave = session.get(Wave, wave_id)
        wave.status, wave.batch_job_id, wave.batch_job_status, wave.manifest_key, wave.manifest_etag = "READY_FOR_RESTORE", None, None, None, None
        wave.last_poll_at, wave.poll_count = None, 0
        wave.availability_head_requests, wave.availability_poll_elapsed_seconds = 0, 0
        wave.availability_throttle_retries = 0
        wave.last_availability_poll_objects, wave.last_availability_poll_seconds = 0, 0
        record_event(session, "DESTINATION_DIVERGENCE_REOPENED_WAVE", f"Wave reopened after OCI destination validation; {affected_objects} object(s) require reprocessing", source_id=source.id, wave_id=wave.id)
    record_event(session, "DESTINATION_VALIDATED", f"OCI destination reconciliation: {len(adopted_keys)} pre-existing object(s) adopted by key and size, {len(missing)} missing, {len(mismatched)} size mismatch(es), {len(metadata_mismatched)} Raijin provenance mismatch(es), {len(extras)} extra object(s)", source_id=source.id)
    session.commit()
    return {"source_id": source.id, "status": source.destination_validation_status, "expected": len(expected), "found": len(found), "found_bytes": source.destination_found_bytes, "missing_bytes": missing_bytes, "size_mismatch_bytes": size_mismatch_bytes, "adopted": len(adopted_keys), "missing": len(missing), "size_mismatches": len(mismatched), "metadata_mismatches": len(metadata_mismatched), "extras": len(extras), "missing_examples": missing[:50], "size_mismatch_examples": mismatched[:50], "metadata_mismatch_examples": metadata_mismatched[:50], "extra_examples": extras[:50], "validated_at": source.destination_validation_at}


def conditional_json_payload(payload: dict | list, request: FastAPIRequest | None,
                             response: Response | None) -> dict | list | None:
    """Return 304 only when the exact visible read model is unchanged."""
    if request is None or response is None:
        return payload
    encoded = json.dumps(jsonable_encoder(payload), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    etag = '"' + hashlib.sha256(encoded.encode("utf-8")).hexdigest() + '"'
    response.headers["ETag"] = etag
    response.headers["Cache-Control"] = "private, no-cache"
    if request.headers.get("if-none-match") == etag:
        response.status_code = 304
        return None
    return payload


@app.get("/api/sources/{source_id}/inventory")
def list_inventory(source_id: int, request: FastAPIRequest, response: Response,
                   limit: int = 10, offset: int = 0,
                   after_key: str = Query(default="", max_length=2048),
                   after_id: int = Query(default=0, ge=0),
                   search: str = Query(default="", max_length=512),
                   prefix: str = "", storage_class: str = "", state: str = "",
                   archive_status: str = "", min_size_bytes: int = 0,
                   max_size_bytes: int = 0,
                   session: Session = Depends(get_session)) -> dict | None:
    """Read inventory with keyset pagination when a cursor is supplied.

    ``offset`` remains for old clients only. Raijin's UI uses the key/id
    cursor, so opening page 50,000 does not force PostgreSQL to walk through
    the preceding 499,990 rows.
    """
    source_or_404(session, source_id)
    limit = min(max(limit, 1), 1000)
    filters = [ObjectRecord.source_id == source_id, ObjectRecord.is_current_revision.is_(True)]
    prefix = prefix.strip()
    storage_class = storage_class.strip().upper()
    state = state.strip().upper()
    archive_status = archive_status.strip().upper()
    if len(prefix) > 1024 or len(storage_class) > 64 or state not in {"", *(item.value for item in ObjectState)}:
        raise HTTPException(status_code=422, detail="Invalid inventory filter")
    if archive_status not in {"", "UNOBSERVED", *INTELLIGENT_TIERING_ARCHIVE_STATUSES}:
        raise HTTPException(status_code=422, detail="Invalid archive status filter")
    if (min_size_bytes < 0 or max_size_bytes < 0 or min_size_bytes > 2**63 - 1
            or max_size_bytes > 2**63 - 1 or (max_size_bytes and min_size_bytes > max_size_bytes)):
        raise HTTPException(status_code=422, detail="Invalid inventory size range")
    if prefix:
        literal_prefix = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        filters.append(ObjectRecord.object_key.like(f"{literal_prefix}%", escape="\\"))
    if storage_class:
        filters.append(ObjectRecord.storage_class == storage_class)
    if state:
        filters.append(ObjectRecord.state == state)
    if archive_status == "UNOBSERVED":
        filters.extend((ObjectRecord.storage_class == "INTELLIGENT_TIERING",
                        ObjectRecord.archive_status.is_(None)))
    elif archive_status:
        filters.append(ObjectRecord.archive_status == archive_status)
    if min_size_bytes:
        filters.append(ObjectRecord.size_bytes >= min_size_bytes)
    if max_size_bytes:
        filters.append(ObjectRecord.size_bytes <= max_size_bytes)
    if search.strip():
        filters.append(ObjectRecord.object_key.ilike(f"%{search.strip()}%"))
    use_cursor = bool(after_key)
    if use_cursor:
        filters.append(or_(
            ObjectRecord.object_key > after_key,
            and_(ObjectRecord.object_key == after_key, ObjectRecord.id > after_id),
        ))
    query = select(ObjectRecord).where(*filters).order_by(ObjectRecord.object_key, ObjectRecord.id)
    if not use_cursor:
        query = query.offset(max(offset, 0))
    rows = list(session.scalars(query.limit(limit + 1)))
    has_more = len(rows) > limit
    rows = rows[:limit]
    next_cursor = {"object_key": rows[-1].object_key, "id": rows[-1].id} if rows and has_more else None
    # Counting every row on each navigation becomes an avoidable expensive
    # aggregate for a 100-million-object source. Total is intentionally
    # omitted for cursor calls; source summary already exposes its durable
    # inventory total.
    total = None if use_cursor else session.scalar(select(func.count(ObjectRecord.id)).where(*filters)) or 0
    payload = {"items": [{"id": obj.id, "key": obj.object_key,
                       "destination_key": object_destination_key(obj), "version_id": obj.version_id,
                       "size_bytes": obj.size_bytes, "storage_class": obj.storage_class,
                       "archive_status": obj.archive_status, "state": obj.state,
                       "last_modified": obj.last_modified, "etag": obj.etag, "wave_id": obj.wave_id} for obj in rows],
            "limit": limit, "offset": offset, "total": total, "next_cursor": next_cursor,
            "search": search.strip(), "prefix": prefix, "storage_class": storage_class,
            "state": state, "archive_status": archive_status,
            "min_size_bytes": min_size_bytes, "max_size_bytes": max_size_bytes}
    # The ETag reflects the exact visible page, including object state. It is
    # computed after the bounded keyset read, so a changed transfer/restore
    # row cannot be hidden by a coarse source-level timestamp.
    return conditional_json_payload(payload, request, response)


@app.get("/api/objects/{object_id}")
def object_detail(object_id: int, session: Session = Depends(get_session)) -> dict:
    obj = session.get(ObjectRecord, object_id)
    if not obj:
        raise HTTPException(status_code=404, detail="Object not found")
    return {"id": obj.id, "source_id": obj.source_id, "wave_id": obj.wave_id, "key": obj.object_key,
            "destination_key": object_destination_key(obj),
            "version_id": obj.version_id, "size_bytes": obj.size_bytes, "etag": obj.etag,
            "storage_class": obj.storage_class, "last_modified": obj.last_modified, "state": obj.state,
            "metadata": json.loads(obj.metadata_json), "tags": json.loads(obj.tags_json),
            "integrity": {"source_checksum": obj.source_checksum, "destination_checksum": obj.destination_checksum,
                          "algorithm": obj.checksum_algorithm, "verified_at": obj.integrity_verified_at,
                          "error": obj.integrity_error,
                          "delivery_algorithm": obj.delivery_integrity_algorithm,
                          "delivery_checksum": obj.delivery_integrity_checksum,
                          "delivery_status": obj.delivery_integrity_status,
                          "delivery_verified_at": obj.delivery_integrity_verified_at}, "restored_at": obj.restored_at,
            "transferred_at": obj.transferred_at}


@app.put("/api/objects/{object_id}/integrity")
def record_integrity(object_id: int, payload: IntegrityEvidence, session: Session = Depends(get_session)) -> dict:
    """Persist verification evidence. Production transfer worker is its only intended caller."""
    obj = session.get(ObjectRecord, object_id)
    if not obj:
        raise HTTPException(status_code=404, detail="Object not found")
    if payload.verified and (not payload.source_checksum or not payload.destination_checksum):
        raise HTTPException(status_code=422, detail="Verified evidence requires both source and destination checksums")
    obj.source_checksum = payload.source_checksum
    obj.destination_checksum = payload.destination_checksum
    obj.checksum_algorithm = payload.checksum_algorithm
    obj.integrity_verified_at = utcnow() if payload.verified else None
    obj.integrity_error = payload.error
    if payload.verified:
        obj.state = ObjectState.VERIFIED
    elif payload.error:
        obj.state = ObjectState.FAILED
    record_event(session, "INTEGRITY_RECORDED", f"Integrity evidence recorded for object {obj.id}: {'verified' if payload.verified else 'failed'}", source_id=obj.source_id, wave_id=obj.wave_id)
    session.commit()
    return {"id": obj.id, "state": obj.state, "verified_at": obj.integrity_verified_at}


@app.get("/api/sources/{source_id}/inventory.csv")
def export_inventory(source_id: int, session: Session = Depends(get_session)) -> StreamingResponse:
    source_or_404(session, source_id)
    content = io.StringIO()
    writer = csv.writer(content, lineterminator="\n")
    writer.writerow(["object_key", "destination_object_key", "version_id", "size_bytes", "etag", "storage_class", "archive_status", "last_modified", "state", "delivery_evidence", "delivery_evidence_at", "wave_id", "metadata_json", "tags_json"])
    for obj in session.scalars(select(ObjectRecord).where(ObjectRecord.source_id == source_id, ObjectRecord.is_current_revision.is_(True)).order_by(ObjectRecord.object_key)):
        writer.writerow([obj.object_key, object_destination_key(obj), obj.version_id or "", obj.size_bytes, obj.etag or "", obj.storage_class or "", obj.archive_status or "",
                         obj.last_modified.isoformat() if obj.last_modified else "", obj.state, obj.delivery_integrity_status or "",
                         obj.delivery_integrity_verified_at.isoformat() if obj.delivery_integrity_verified_at else "", obj.wave_id or "", obj.metadata_json, obj.tags_json])
    return StreamingResponse(iter([content.getvalue()]), media_type="text/csv", headers={"Content-Disposition": f'attachment; filename="source-{source_id}-inventory.csv"'})


def normalize_storage_class_filter(value: str | None) -> str:
    """Normalize the UI's all-classes sentinel without trusting the client."""
    normalized = str(value or "").strip().upper()
    return "" if normalized in {"", "ALL", "ALL_CLASSES"} else normalized


def require_discovered_storage_class(session: Session, source_id: int, value: str | None) -> str:
    """Ensure a requested class was actually seen in this source discovery."""
    storage_class = normalize_storage_class_filter(value)
    if not storage_class:
        return ""
    predicate = ObjectRecord.storage_class.is_(None) if storage_class == "UNKNOWN" else func.upper(ObjectRecord.storage_class) == storage_class
    found = session.scalar(select(ObjectRecord.id).where(
        ObjectRecord.source_id == source_id,
        ObjectRecord.is_current_revision.is_(True),
        predicate,
    ).limit(1))
    if found is None:
        raise HTTPException(status_code=422, detail=(
            f"Storage class '{storage_class}' is not available in the current source discovery"
        ))
    return storage_class


def discovered_object_filters(source_id: int, prefix: str = "", storage_class: str = "") -> list:
    filters = [ObjectRecord.source_id == source_id, ObjectRecord.is_current_revision.is_(True), ObjectRecord.state == ObjectState.DISCOVERED]
    if prefix.strip():
        filters.append(ObjectRecord.object_key.startswith(prefix.strip()))
    selected_class = normalize_storage_class_filter(storage_class)
    if selected_class == "UNKNOWN":
        filters.append(ObjectRecord.storage_class.is_(None))
    elif selected_class:
        filters.append(func.upper(ObjectRecord.storage_class) == selected_class)
    return filters


PRIORITIZED_WAVE_IMPORT_MAX_ITEMS = 100_000
PRIORITIZED_WAVE_IMPORT_QUERY_CHUNK = 500


def parse_prioritized_wave_import(content: str, expected_bucket: str) -> tuple[list[str], int]:
    """Parse ordered ``s3://bucket/key`` lines without treating prefixes as objects.

    The input intentionally carries the bucket in every line.  That makes a
    cross-source mistake impossible to silently accept when an operator has
    several sources open in the same project.
    """
    keys: list[str] = []
    seen: set[str] = set()
    duplicates = 0
    for number, raw_line in enumerate(content.splitlines(), start=1):
        value = raw_line.strip()
        if not value or value.startswith("#"):
            continue
        if not value.startswith("s3://"):
            raise HTTPException(status_code=422, detail=f"Line {number} must use the s3://bucket/key format")
        route = value[5:]
        bucket, separator, encoded_key = route.partition("/")
        key = unquote(encoded_key)
        if not separator or not bucket or not key:
            raise HTTPException(status_code=422, detail=f"Line {number} must identify one S3 object")
        if bucket != expected_bucket:
            raise HTTPException(status_code=422, detail=(
                f"Line {number} belongs to bucket '{bucket}', but the selected source uses '{expected_bucket}'"
            ))
        if key in seen:
            duplicates += 1
            continue
        seen.add(key)
        keys.append(key)
        if len(keys) > PRIORITIZED_WAVE_IMPORT_MAX_ITEMS:
            raise HTTPException(status_code=422, detail=(
                f"The import exceeds the safety limit of {PRIORITIZED_WAVE_IMPORT_MAX_ITEMS:,} unique objects"
            ))
    if not keys:
        raise HTTPException(status_code=422, detail="The import contains no S3 object URIs")
    return keys, duplicates


def prioritized_wave_import_selection(session: Session, source_id: int, keys: list[str], *,
                                      storage_class: str = "", lock: bool = False) -> tuple[list[ObjectRecord], list[str], list[ObjectRecord], list[ObjectRecord]]:
    """Return eligible objects in file order plus missing, unavailable and class-mismatched entries."""
    rows_by_key: dict[str, ObjectRecord] = {}
    for start in range(0, len(keys), PRIORITIZED_WAVE_IMPORT_QUERY_CHUNK):
        query = select(ObjectRecord).where(
            ObjectRecord.source_id == source_id,
            ObjectRecord.is_current_revision.is_(True),
            ObjectRecord.object_key.in_(keys[start:start + PRIORITIZED_WAVE_IMPORT_QUERY_CHUNK]),
        )
        if lock:
            query = query.with_for_update(skip_locked=True)
        for row in session.scalars(query):
            rows_by_key[row.object_key] = row
    selected: list[ObjectRecord] = []
    missing: list[str] = []
    unavailable: list[ObjectRecord] = []
    filtered_out: list[ObjectRecord] = []
    selected_class = normalize_storage_class_filter(storage_class)
    for key in keys:
        row = rows_by_key.get(key)
        if row is None:
            missing.append(key)
        elif selected_class and (str(row.storage_class or "UNKNOWN").upper() != selected_class):
            filtered_out.append(row)
        elif row.state != ObjectState.DISCOVERED:
            unavailable.append(row)
        else:
            selected.append(row)
    return selected, missing, unavailable, filtered_out


def prioritized_wave_import_groups(objects: list[ObjectRecord], max_bytes: int) -> tuple[list[tuple[list[ObjectRecord], bool]], int]:
    """Pack the explicitly ordered selection with the normal wave size rule."""
    groups: list[tuple[list[ObjectRecord], bool]] = []
    current: list[ObjectRecord] = []
    current_bytes = 0
    oversized = 0
    for obj in objects:
        if obj.size_bytes > max_bytes:
            if current:
                groups.append((current, False))
                current, current_bytes = [], 0
            groups.append(([obj], True))
            oversized += 1
            continue
        if current and current_bytes + obj.size_bytes > max_bytes:
            groups.append((current, False))
            current, current_bytes = [], 0
        current.append(obj)
        current_bytes += obj.size_bytes
    if current:
        groups.append((current, False))
    return groups, oversized


def prioritized_wave_import_preview(session: Session, source: Source, payload: PrioritizedWaveImport, *, lock: bool = False) -> dict:
    keys, duplicates = parse_prioritized_wave_import(payload.content, source.s3_bucket)
    selected_class = require_discovered_storage_class(session, source.id, payload.storage_class)
    selected, missing, unavailable, filtered_out = prioritized_wave_import_selection(
        session, source.id, keys, storage_class=selected_class, lock=lock
    )
    groups, oversized = prioritized_wave_import_groups(selected, payload.max_bytes)
    storage_classes: dict[str, dict[str, int]] = {}
    for item in selected:
        storage_class = str(item.storage_class or "UNKNOWN").upper()
        totals = storage_classes.setdefault(storage_class, {"objects": 0, "bytes": 0})
        totals["objects"] += 1
        totals["bytes"] += int(item.size_bytes or 0)
    return {
        "keys": keys,
        "objects": selected,
        "missing": missing,
        "unavailable": unavailable,
        "filtered_out": filtered_out,
        "duplicates": duplicates,
        "groups": groups,
        "oversized": oversized,
        "bytes": sum(item.size_bytes for item in selected),
        "storage_classes": [
            {"storage_class": storage_class, **totals}
            for storage_class, totals in sorted(storage_classes.items())
        ],
    }


def assign_wave(session: Session, source_id: int, name: str, max_bytes: int, restore_days: int,
                restore_tier: str, objects: list[ObjectRecord], oversized: bool = False,
                *, planner_mode: str = "MANUAL", predicted_transfer_seconds: float = 0,
                prediction_samples: int = 0, planned_restore_at: datetime | None = None,
                planned_transfer_start_at: datetime | None = None,
                pipeline_run_id: int | None = None,
                transfer_release_policy: str = "AFTER_ALL_RESTORED") -> Wave:
    assigned_bytes = sum(obj.size_bytes for obj in objects)
    restore_first, restore_complete = restore_forecast_seconds(
        restore_tier, runtime_settings(session), source=session.get(Source, source_id),
        object_count=len(objects), total_bytes=assigned_bytes,
    )
    wave = Wave(source_id=source_id, name=name, max_bytes=max_bytes, restore_days=restore_days,
                restore_tier=restore_tier, status="PLANNED", planner_mode=planner_mode,
                predicted_transfer_seconds=predicted_transfer_seconds, prediction_samples=prediction_samples,
                predicted_restore_first_seconds=restore_first,
                predicted_restore_complete_seconds=restore_complete,
                predicted_restore_confidence_seconds=restore_forecast_confidence_seconds(
                    restore_first, restore_complete
                ),
                planned_restore_at=planned_restore_at, planned_transfer_start_at=planned_transfer_start_at,
                pipeline_run_id=pipeline_run_id, transfer_release_policy=transfer_release_policy)
    session.add(wave)
    session.flush()
    for obj in objects:
        obj.wave_id = wave.id
        obj.state = ObjectState.WAVE_ASSIGNED
    suffix = " (contains an object larger than the configured target)" if oversized else ""
    prediction = f"; predicted transfer {format_duration(predicted_transfer_seconds)} from {prediction_samples} historical sample(s)" if planner_mode == "DYNAMIC" else ""
    record_event(session, "WAVE_CREATED", f"Wave '{wave.name}' planned with {len(objects)} object(s) and {assigned_bytes} byte(s){suffix}{prediction}; no task was queued", source_id=source_id, wave_id=wave.id)
    return wave


def prediction_bucket(size_bytes: int, multipart_part_size_mib: int) -> str:
    """Stable, explainable object classes used by the v1 historical model."""
    mib = 1024 ** 2
    if size_bytes >= multipart_part_size_mib * mib:
        return "multipart"
    if size_bytes <= mib:
        return "up_to_1_mib"
    if size_bytes <= 16 * mib:
        return "up_to_16_mib"
    if size_bytes <= 256 * mib:
        return "up_to_256_mib"
    return "large_single_part"


def percentile_75(values: list[float]) -> float:
    ordered = sorted(value for value in values if value > 0)
    if not ordered:
        return 0.0
    return ordered[min(len(ordered) - 1, math.ceil(len(ordered) * .75) - 1)]


def percentile_25(values: list[float]) -> float:
    """Conservative lower-quartile for a small set of lane observations."""
    ordered = sorted(value for value in values if value > 0)
    if not ordered:
        return 0.0
    return ordered[max(0, math.ceil(len(ordered) * .25) - 1)]


def continuous_lane_capacity_profile(session: Session, source_id: int,
                                     configured_mbps: int) -> dict:
    """Return measured aggregate capacity of the durable transfer lane.

    Object elapsed time is deliberately *not* used here.  It is worker work,
    while the lane needs wall time: with five Raijus, summing object durations
    can turn one saturated link hour into five hours (or much more after
    autoscaling).  A wave is only the restore container, not a transfer lane:
    samples are the union of all source intervals.  This prevents overlapping
    waves from dividing one aggregate link measurement into artificial,
    slower per-wave rates.
    The configured limit is a hard ceiling even when historic CONTROL data
    predates effective-lane serialization and looks faster than the link.
    """
    ceiling = max(1.0, float(configured_mbps))
    rows = list(session.execute(
        select(
            TransferLaneSegment.id,
            TransferLaneSegment.queue_item_id,
            TransferLaneSegment.started_at,
            TransferLaneSegment.completed_at,
            TransferLaneSegment.bytes_transferred,
        )
        .where(TransferLaneSegment.source_id == source_id)
        .order_by(TransferLaneSegment.started_at, TransferLaneSegment.id)
    ))
    # A recovered Raiju may leave an older reconciled attempt beside the later
    # successful attempt. Count the latest positive delivery evidence once per
    # queue item; otherwise recovery traffic teaches the planner a fictitious
    # capacity and inflates transferred bytes on the timeline.
    latest_positive_id: dict[int, int] = {}
    for segment_id, queue_item_id, _started_at, _completed_at, transferred_bytes in rows:
        if transferred_bytes:
            latest_positive_id[int(queue_item_id)] = int(segment_id)
    windows: list[dict] = []
    for segment_id, queue_item_id, started_at, completed_at, transferred_bytes in rows:
        if (not started_at or not completed_at or completed_at <= started_at
                or not transferred_bytes
                or latest_positive_id.get(int(queue_item_id)) != int(segment_id)):
            continue
        interval = {"start": started_at, "end": completed_at, "bytes": int(transferred_bytes)}
        if windows and interval["start"] <= windows[-1]["end"]:
            current = windows[-1]
            current["end"] = max(current["end"], interval["end"])
            current["bytes"] += interval["bytes"]
        else:
            windows.append(interval)
    # A source can have many short contiguous runs due to object boundaries,
    # priority handoffs and polling.  They are observations of one link, not
    # independent bandwidth samples.  Weight them as one active-lane sample;
    # otherwise the P25 of tiny runs can predict days of work from a healthy
    # aggregate lane.
    active_seconds = sum((item["end"] - item["start"]).total_seconds() for item in windows)
    active_bytes = sum(int(item["bytes"]) for item in windows)
    rates = [active_bytes * 8 / active_seconds / 1_000_000] if active_seconds > 0 and active_bytes > 0 else []
    observed = percentile_25(rates)
    if observed:
        return {
            "samples": len(rates),
            "p25_mbps": observed,
            # Completed lane segments are the durable planning authority.
            # Prefer them to a five-second active snapshot so reforecast does
            # not oscillate with every Raiju progress heartbeat.
            "effective_mbps": min(ceiling, observed),
            "basis": "DURABLE_LANE_HISTORY",
        }
    live_cutoff = utcnow() - timedelta(minutes=2)
    live_mbps = float(session.scalar(select(func.coalesce(func.sum(ObjectRecord.transfer_rate_mbps), 0)).where(
        ObjectRecord.source_id == source_id,
        ObjectRecord.state == ObjectState.TRANSFERRING,
        ObjectRecord.transfer_progress_at.is_not(None),
        ObjectRecord.transfer_progress_at >= live_cutoff,
    )) or 0)
    if live_mbps > 0:
        return {
            # An instantaneous sample is useful for the queue UI and ETA, but
            # is not durable evidence for scaling restore capacity.
            "samples": 0,
            "p25_mbps": live_mbps,
            "effective_mbps": min(ceiling, live_mbps),
            "basis": "ACTIVE_SNAPSHOT",
        }
    return {
        "samples": 0,
        "p25_mbps": 0.0,
        "effective_mbps": ceiling,
        "basis": "CONFIGURED_LIMIT",
    }


def hierarchical_lane_capacity_profile(session: Session, source_id: int,
                                       configured_mbps: int) -> dict:
    """Use runtime evidence first, then project, then source calibration.

    This preserves source-specific external behaviour while avoiding a cold
    source in a multi-source project pretending that the shared lane has no
    history at all.
    """
    source = session.get(Source, source_id)
    project_id = source.migration_project_id if source else None
    values = list(session.scalars(select(RuntimeLaneMeasurement.aggregate_mbps).where(
        RuntimeLaneMeasurement.aggregate_mbps > 0
    ).order_by(RuntimeLaneMeasurement.observed_at.desc()).limit(360)))
    if values:
        observed = percentile_25([float(value) for value in values])
        return {"samples": len(values), "p25_mbps": observed,
                "effective_mbps": min(float(configured_mbps), observed),
                "basis": "RUNTIME_LANE_MEASUREMENTS", "scope": "RUNTIME"}
    if project_id is not None:
        values = list(session.scalars(select(TransferLaneMeasurement.aggregate_mbps).join(
            Source, Source.id == TransferLaneMeasurement.source_id
        ).where(Source.migration_project_id == project_id,
                TransferLaneMeasurement.aggregate_mbps > 0).order_by(
            TransferLaneMeasurement.observed_at.desc()).limit(360)))
        if values:
            observed = percentile_25([float(value) for value in values])
            return {"samples": len(values), "p25_mbps": observed,
                    "effective_mbps": min(float(configured_mbps), observed),
                    "basis": "PROJECT_LANE_MEASUREMENTS", "scope": "PROJECT"}
    source_profile = continuous_lane_capacity_profile(session, source_id, configured_mbps)
    if int(source_profile.get("samples") or 0) > 0:
        return {**source_profile, "scope": "SOURCE"}
    return {**source_profile, "scope": "CONFIGURED"}


def continuous_lane_forecast_profile(session: Session, source_id: int,
                                     configured_mbps: int,
                                     *, now: datetime | None = None) -> dict:
    """Return a conservative planning rate without changing autoscaling evidence.

    Completed lane segments remain the durable source of truth for the normal
    capacity model.  A sustained recent slowdown, however, must be reflected
    in *future-wave forecasts* before enough objects finish to enter that
    history. This helper intentionally reads the dedicated durable
    aggregate-byte measurements and is used only by the reforecast path: it
    never influences the Raiju autoscaler or restore-slot admission.
    """
    profile = dict(continuous_lane_capacity_profile(session, source_id, configured_mbps))
    reference = now or utcnow()
    window = timedelta(seconds=DYNAMIC_FORECAST_DEGRADED_WINDOW_SECONDS)
    cutoff = reference - window
    prior_cutoff = cutoff - window
    samples = list(session.execute(select(
        TransferLaneMeasurement.observed_at,
        TransferLaneMeasurement.aggregate_mbps,
    ).where(
        TransferLaneMeasurement.source_id == source_id,
        TransferLaneMeasurement.observed_at >= prior_cutoff,
        TransferLaneMeasurement.aggregate_mbps > 0,
    ).order_by(TransferLaneMeasurement.observed_at.desc()).limit(96)))
    def as_utc_timestamp(value: datetime) -> datetime:
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    recent_rates = [float(rate) for observed_at, rate in samples
                    if as_utc_timestamp(observed_at) >= cutoff]
    prior_rates = [float(rate) for observed_at, rate in samples
                   if prior_cutoff <= as_utc_timestamp(observed_at) < cutoff]
    # A current dip must be corroborated by a distinct earlier window before
    # it changes a calendar. This keeps a brief host guard, rollout or object
    # boundary from moving several mutable waves by days. Dispatch and expiry
    # priority remain live and do not depend on this forecast gate.
    if (len(recent_rates) < DYNAMIC_FORECAST_DEGRADED_MIN_SAMPLES_PER_WINDOW
            or len(prior_rates) < DYNAMIC_FORECAST_DEGRADED_MIN_SAMPLES_PER_WINDOW):
        return profile
    recent_p25 = percentile_25(recent_rates)
    prior_p25 = percentile_25(prior_rates)
    durable_rate = max(1.0, float(profile.get("effective_mbps") or configured_mbps))
    if (recent_p25 >= durable_rate * 0.80
            or prior_p25 >= durable_rate * 0.80):
        return profile
    profile.update({
        "effective_mbps": max(1.0, min(float(configured_mbps), recent_p25, prior_p25)),
        "basis": "SUSTAINED_DEGRADED_LANE",
        "recent_samples": len(recent_rates),
        "recent_p25_mbps": recent_p25,
        "prior_samples": len(prior_rates),
        "prior_p25_mbps": prior_p25,
        "durable_effective_mbps": durable_rate,
    })
    return profile


def predicted_continuous_lane_seconds(bytes_total: int, predicted_worker_seconds: float,
                                      settings: "RuntimeSettings", lane_profile: dict) -> float:
    """Estimate elapsed lane time without multiplying parallel Raiju work."""
    rate_mbps = max(1.0, float(lane_profile.get("effective_mbps") or settings.max_throughput_mbps))
    link_seconds = bytes_total * 8 / (rate_mbps * 1_000_000)
    if lane_profile.get("samples", 0):
        # The measured lane is authoritative once it exists.  Per-object
        # logical durations remain useful for diagnostics, never as a second
        # serial bottleneck in an autoscaled continuous lane.
        return link_seconds + 30
    return max(link_seconds, predicted_worker_seconds / RAIJU_MIN_WORKERS) + 30


def transfer_history_profiles(session: Session, source_id: int, multipart_part_size_mib: int) -> dict[str, dict]:
    """Return durable P75 per-object elapsed observations for one source.

    Only completed objects with a measured interval participate.  Failed and
    legacy rows with a zero duration intentionally do not pollute forecasts.
    """
    rows = session.execute(
        select(ObjectRecord.size_bytes, ObjectRecord.transfer_elapsed_seconds)
        .where(ObjectRecord.source_id == source_id,
               ObjectRecord.transferred_at.is_not(None),
               ObjectRecord.transfer_elapsed_seconds > 0,
               ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]))
    )
    grouped: dict[str, list[float]] = {}
    for size_bytes, elapsed in rows:
        grouped.setdefault(prediction_bucket(size_bytes, multipart_part_size_mib), []).append(float(elapsed))
    return {bucket: {"samples": len(values), "p75_seconds": percentile_75(values)}
            for bucket, values in grouped.items()}


def predict_object_transfer_seconds(obj: ObjectRecord, settings: RuntimeSettings, profiles: dict[str, dict]) -> tuple[float, int]:
    """Predict one object conservatively; history is used only with 5 samples."""
    return predict_size_transfer_seconds(obj.size_bytes, settings, profiles)


def predict_size_transfer_seconds(size_bytes: int, settings: RuntimeSettings, profiles: dict[str, dict]) -> tuple[float, int]:
    """Predict an object from scalar inventory data without retaining an ORM row."""
    bucket = prediction_bucket(size_bytes, settings.multipart_part_size_mib)
    profile = profiles.get(bucket, {})
    if profile.get("samples", 0) >= 5 and profile.get("p75_seconds", 0) > 0:
        return float(profile["p75_seconds"]), int(profile["samples"])
    # Link-model fallback: service/object overhead + the object's fair share
    # of configured aggregate bandwidth.  Multipart has a modest setup term.
    throughput_per_worker = max(1.0, settings.max_throughput_mbps / RAIJU_MIN_WORKERS)
    # Small-object operations are dominated by request, TLS and OCI write
    # overhead.  The prior 0.25-second cold estimate underpredicted the
    # Deep Archive validation workload by about 4x.  Use a conservative
    # baseline until this source has its own durable P75 history.
    seconds = 1.25 + (size_bytes * 8 / (throughput_per_worker * 1_000_000))
    if size_bytes >= settings.multipart_part_size_mib * 1024 ** 2:
        parts = math.ceil(size_bytes / (settings.multipart_part_size_mib * 1024 ** 2))
        seconds += 1.0 + parts * .08
    return max(.25, seconds), 0


def automatic_dynamic_duration_limit(restore_days: int) -> tuple[int, int]:
    """Derive a safe copy window from the requested restored-copy retention.

    S3 Batch restore retention is specified in whole days.  We plan against
    its guaranteed lower bound and reserve the larger of eight hours or 25%
    for throughput variance, retries and a recoverable VM interruption.  The
    operator never supplies this value: retention is the operational contract.
    """
    retention_seconds = restore_days * 24 * 3600
    reserve_seconds = max(8 * 3600, math.ceil(retention_seconds * .25))
    return max(300, retention_seconds - reserve_seconds), reserve_seconds


def dynamic_wave_plan(session: Session, source_id: int, max_bytes: int, target_transfer_seconds: int,
                      max_objects: int, prefix: str = "", storage_class: str = "") -> dict:
    """Build, but do not persist, deterministic groups for the dynamic planner."""
    settings = runtime_settings(session)
    profiles = transfer_history_profiles(session, source_id, settings.multipart_part_size_mib)
    lane_profile = hierarchical_lane_capacity_profile(session, source_id, settings.max_throughput_mbps)
    waves: list[dict] = []
    current_count = 0
    bytes_total = predicted_sum = sample_count = 0

    def flush(exclusive: bool = False) -> None:
        nonlocal current_count, bytes_total, predicted_sum, sample_count
        if not current_count:
            return
        # Individual estimates represent worker time. Wall time is bounded by
        # aggregate throughput and by worker parallelism, plus a small setup.
        wall_seconds = predicted_continuous_lane_seconds(bytes_total, predicted_sum, settings, lane_profile)
        waves.append({"bytes": bytes_total, "object_count": current_count,
                      "predicted_transfer_seconds": math.ceil(wall_seconds), "prediction_samples": sample_count,
                      "exclusive": exclusive})
        current_count, bytes_total, predicted_sum, sample_count = 0, 0, 0.0, 0

    rows = session.execute(select(ObjectRecord.size_bytes).where(
        *discovered_object_filters(source_id, prefix, storage_class)
    ).order_by(ObjectRecord.object_key, ObjectRecord.id)).yield_per(5000)
    for (size_bytes,) in rows:
        predicted, samples = predict_size_transfer_seconds(size_bytes, settings, profiles)
        projected_bytes = bytes_total + size_bytes
        projected_count = current_count + 1
        projected_sum = predicted_sum + predicted
        projected_wall = predicted_continuous_lane_seconds(projected_bytes, projected_sum, settings, lane_profile)
        exceeds = projected_bytes > max_bytes or projected_count > max_objects or projected_wall > target_transfer_seconds
        if current_count and exceeds:
            flush()
        if not current_count:
            # An object beyond any hard/soft target forms an exclusive wave;
            # it is never silently skipped.
            current_count = 1
            bytes_total, predicted_sum, sample_count = size_bytes, predicted, samples
            one_wall = predicted_continuous_lane_seconds(bytes_total, predicted_sum, settings, lane_profile)
            if bytes_total > max_bytes or one_wall > target_transfer_seconds:
                flush(exclusive=True)
            continue
        current_count += 1
        # A wave may mix size classes. Keep the strongest historical sample
        # count as a confidence indicator; do not inflate it per object.
        bytes_total, predicted_sum, sample_count = projected_bytes, projected_sum, max(sample_count, samples)
    flush()
    return {"waves": waves, "profiles": profiles, "lane_profile": lane_profile, "settings": settings}


def next_dynamic_wave_plan(session: Session, source_id: int, max_bytes: int,
                           target_transfer_seconds: int, max_objects: int,
                           prefix: str = "", storage_class: str = "") -> tuple[dict | None, dict[str, dict], RuntimeSettings]:
    """Pack only the next unassigned dynamic wave.

    This is deliberately different from :func:`dynamic_wave_plan`, which is a
    read-only preview.  A live adaptive pipeline must not freeze boundaries for
    every remaining object before it has measurements from the first waves.
    """
    settings = runtime_settings(session)
    profiles = transfer_history_profiles(session, source_id, settings.multipart_part_size_mib)
    lane_profile = hierarchical_lane_capacity_profile(session, source_id, settings.max_throughput_mbps)
    object_count = bytes_total = prediction_samples = 0
    predicted_sum = 0.0
    rows = session.execute(select(ObjectRecord.size_bytes).where(
        *discovered_object_filters(source_id, prefix, storage_class)
    ).order_by(ObjectRecord.object_key, ObjectRecord.id)).yield_per(5000)
    for (size_bytes,) in rows:
        predicted, samples = predict_size_transfer_seconds(size_bytes, settings, profiles)
        projected_bytes = bytes_total + size_bytes
        projected_count = object_count + 1
        projected_sum = predicted_sum + predicted
        projected_wall = predicted_continuous_lane_seconds(projected_bytes, projected_sum, settings, lane_profile)
        if object_count and (
            projected_bytes > max_bytes or projected_count > max_objects or projected_wall > target_transfer_seconds
        ):
            break
        object_count = projected_count
        bytes_total = projected_bytes
        predicted_sum = projected_sum
        prediction_samples = max(prediction_samples, samples)
        if object_count == 1 and (bytes_total > max_bytes or projected_wall > target_transfer_seconds):
            return ({"bytes": bytes_total, "object_count": object_count,
                     "predicted_transfer_seconds": math.ceil(projected_wall),
                     "prediction_samples": prediction_samples, "exclusive": True}, profiles, settings)
    if not object_count:
        return None, profiles, settings
    wall_seconds = predicted_continuous_lane_seconds(bytes_total, predicted_sum, settings, lane_profile)
    return ({"bytes": bytes_total, "object_count": object_count,
             "predicted_transfer_seconds": math.ceil(wall_seconds),
             "prediction_samples": prediction_samples, "exclusive": False}, profiles, settings)


def dynamic_wave_schedule(run: DynamicPipelineRun, prior_waves: list[Wave],
                          scheduler_now: datetime,
                          settings: RuntimeSettings | None = None,
                          restore_complete_seconds: int | None = None) -> tuple[datetime, datetime]:
    """Schedule one newly materialized wave after the current transfer lane."""
    # The tail, not the first available object, is the conservative boundary
    # used to reserve restore capacity.  Keep the exact value on each wave so
    # later settings changes cannot rewrite an already-published forecast.
    service_window = int(restore_complete_seconds or restore_forecast_seconds(run.restore_tier, settings)[1])
    if prior_waves:
        predecessor = prior_waves[-1]
        predecessor_start = predecessor.planned_transfer_start_at or scheduler_now
        predecessor_end = predecessor_start + timedelta(seconds=max(1, int(predecessor.predicted_transfer_seconds or 1)))
        transfer_start = max(scheduler_now + timedelta(seconds=service_window), predecessor_end)
    else:
        transfer_start = scheduler_now + timedelta(seconds=service_window)
    restore_lead = service_window + int(run.restore_safety_seconds or 0)
    return max(scheduler_now, transfer_start - timedelta(seconds=restore_lead)), transfer_start


def assign_dynamic_wave_objects(session: Session, wave: Wave, source_id: int, prefix: str,
                                plan: dict, settings: RuntimeSettings,
                                profiles: dict[str, dict], storage_class: str = "") -> int:
    """Assign the exact next deterministic slice without retaining payload rows."""
    assigned = 0
    mappings: list[dict] = []
    rows = session.execute(select(ObjectRecord.id, ObjectRecord.size_bytes).where(
        *discovered_object_filters(source_id, prefix, storage_class)
    ).order_by(ObjectRecord.object_key, ObjectRecord.id).limit(plan["object_count"])).yield_per(5000)
    for object_id, size_bytes in rows:
        prediction, _samples = predict_size_transfer_seconds(size_bytes, settings, profiles)
        mappings.append({"id": object_id, "wave_id": wave.id,
                         "state": ObjectState.WAVE_ASSIGNED,
                         "planned_transfer_seconds": prediction})
        if len(mappings) >= 5000:
            session.bulk_update_mappings(ObjectRecord, mappings)
            assigned += len(mappings)
            mappings.clear()
    if mappings:
        session.bulk_update_mappings(ObjectRecord, mappings)
        assigned += len(mappings)
    if assigned != plan["object_count"]:
        raise RuntimeError(f"Dynamic wave assignment produced {assigned} object(s); expected {plan['object_count']}")
    return assigned


def adaptive_restore_slot_limit(session: Session, run: DynamicPipelineRun,
                                settings: RuntimeSettings) -> int:
    """Return the durable restore-lane capacity for one dynamic pipeline.

    Two concurrent restores are the safe cold-start baseline.  A third slot is
    justified only when measured lane capacity says that the stock already
    restored *plus bytes not yet released by active restores* cannot
    cover one more restore reference window and the target buffer.  This makes
    the decision useful before three waves finish, without pre-restoring data
    that would sit through its temporary-retention period.
    """
    baseline = 2
    configured_ceiling = max(baseline, min(4, int(settings.dynamic_restore_max_slots or 4)))
    if configured_ceiling <= baseline:
        return baseline
    lane_profile = hierarchical_lane_capacity_profile(session, run.source_id, settings.max_throughput_mbps)
    if int(lane_profile.get("samples") or 0) <= 0:
        # No source-specific rate yet: do not turn a cold-start guess into
        # extra restore cost. The initial two waves establish that evidence.
        return baseline
    active_states = ("RESTORE_REQUESTED", "RESTORE_REQUEST_ACCEPTED", "RESTORING")
    active_wave_ids = list(session.scalars(select(Wave.id).where(
        Wave.pipeline_run_id == run.id, Wave.status.in_(active_states)
    )))
    remaining_bytes = 0
    if active_wave_ids:
        remaining_bytes = int(session.scalar(select(func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(
            ObjectRecord.wave_id.in_(active_wave_ids),
            ObjectRecord.state.in_([
                ObjectState.RESTORE_REQUESTED,
                ObjectState.RESTORE_REQUEST_ACCEPTED,
                ObjectState.RESTORING,
            ]),
        )) or 0)
    lane_bps = max(1.0, float(lane_profile["effective_mbps"]) * 1_000_000 / 8)
    protected_stock = continuous_lane_backlog_seconds(session, run.source_id) + remaining_bytes / lane_bps
    restore_seconds = restore_service_window_seconds(run.restore_tier)
    target_seconds = max(0, int(settings.continuous_transfer_target_buffer_seconds or 0))
    retention_seconds = max(1, int(run.restore_days)) * 24 * 3600
    if retention_seconds <= restore_seconds + target_seconds:
        return baseline
    return min(configured_ceiling, 3) if protected_stock < restore_seconds + target_seconds else baseline


def adaptive_global_restore_slot_limit(session: Session,
                                       settings: RuntimeSettings) -> int:
    """Return the physical restore budget shared by every active pipeline.

    Restore capacity is a host-wide cost and retention budget, not a property
    of one source. In particular, a new multi-source project may create one
    cold pipeline per source: letting each one apply its own two-slot baseline
    would turn a safe initial budget of two into N concurrent paid restores.

    The shared budget therefore starts at two. It may grow only when at least
    one active pipeline has durable lane evidence sufficient for its own
    adaptive policy to justify another slot. The per-pipeline policy remains
    enforced by the caller, so one source cannot consume more than its own
    evidence permits.
    """
    baseline = 2
    configured_ceiling = max(baseline, min(4, int(settings.dynamic_restore_max_slots or 4)))
    runs = list(session.scalars(select(DynamicPipelineRun).join(Source).outerjoin(
        MigrationProject, Source.migration_project_id == MigrationProject.id
    ).where(
        DynamicPipelineRun.scheduled_restores.is_(True),
        DynamicPipelineRun.status.not_in(["COMPLETED", "HISTORICAL", "NEEDS_ATTENTION"]),
        Source.archived_at.is_(None),
        or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED"),
    )))
    if not runs:
        return baseline
    evidence_capacity = max(
        adaptive_restore_slot_limit(session, run, settings)
        for run in runs
    )
    return min(configured_ceiling, max(baseline, evidence_capacity))


def project_restore_admission_allocations(session: Session, settings: RuntimeSettings) -> dict[int, dict]:
    """Allocate the single restore budget fairly and durably by project.

    A project receives no implicit two-slot baseline per source.  The runtime
    starts with two slots total and assigns free slots round-robin to projects
    that have a due dynamic restore, recording the decision for operators.
    """
    active_statuses = {"RESTORE_REQUESTED", "RESTORE_REQUEST_ACCEPTED", "RESTORING"}
    projects = list(session.scalars(select(MigrationProject).where(
        MigrationProject.status != "PAUSED"
    ).order_by(MigrationProject.id)))
    if not projects:
        return {}
    capacity = adaptive_global_restore_slot_limit(session, settings)
    result: dict[int, dict] = {}
    total_active = 0
    for project in projects:
        active = int(session.scalar(select(func.count(Wave.id)).join(Source).where(
            Source.migration_project_id == project.id, Source.archived_at.is_(None),
            Wave.status.in_(active_statuses),
        )) or 0)
        demand = int(session.scalar(select(func.count(Wave.id)).join(
            DynamicPipelineRun, Wave.pipeline_run_id == DynamicPipelineRun.id
        ).join(Source, Source.id == Wave.source_id).where(
            Source.migration_project_id == project.id,
            DynamicPipelineRun.scheduled_restores.is_(True),
            Wave.status == "RESTORE_SCHEDULED",
        )) or 0)
        result[project.id] = {"active": active, "demand": demand, "grant": 0}
        total_active += active
    remaining = max(0, capacity - total_active)
    # One pass gives each waiting project a chance before any second slot.
    while remaining:
        candidates = [pid for pid, item in result.items() if item["demand"] > item["grant"]]
        if not candidates:
            break
        for project_id in candidates:
            if remaining <= 0:
                break
            result[project_id]["grant"] += 1
            remaining -= 1
    for project_id, item in result.items():
        state = session.scalar(select(ProjectRestoreAdmissionState).where(
            ProjectRestoreAdmissionState.migration_project_id == project_id
        ).with_for_update())
        if state is None:
            state = ProjectRestoreAdmissionState(migration_project_id=project_id)
            session.add(state)
        state.active_slots = item["active"]
        state.admitted_slots = item["active"] + item["grant"]
        state.queued_demand = item["demand"]
        state.decision_reason = (
            f"runtime restore budget {capacity}; project active={item['active']}, "
            f"waiting={item['demand']}, fair grant={item['grant']}"
        )
        item["capacity"] = state.admitted_slots
        item["reason"] = state.decision_reason
    return result


def next_import_pipeline_wave_objects(session: Session, run: DynamicPipelineRun,
                                      settings: RuntimeSettings) -> tuple[list[tuple[ImportPipelineItem, ObjectRecord, float]], dict]:
    """Pack the next unassigned import-list slice without touching other discovery rows."""
    profiles = transfer_history_profiles(session, run.source_id, settings.multipart_part_size_mib)
    lane_profile = hierarchical_lane_capacity_profile(session, run.source_id, settings.max_throughput_mbps)
    selected: list[tuple[ImportPipelineItem, ObjectRecord, float]] = []
    total_bytes = prediction_samples = 0
    predicted_sum = 0.0
    exclusive = False
    rows = session.execute(select(ImportPipelineItem, ObjectRecord).join(
        ObjectRecord, ObjectRecord.id == ImportPipelineItem.object_id
    ).where(
        ImportPipelineItem.pipeline_run_id == run.id,
        ImportPipelineItem.wave_id.is_(None),
        ObjectRecord.state == ObjectState.DISCOVERED,
    ).order_by(ImportPipelineItem.sequence).with_for_update(skip_locked=True)).yield_per(5000)
    for item, obj in rows:
        predicted, samples = predict_size_transfer_seconds(obj.size_bytes, settings, profiles)
        projected_bytes = total_bytes + obj.size_bytes
        projected_count = len(selected) + 1
        projected_wall = predicted_continuous_lane_seconds(
            projected_bytes, predicted_sum + predicted, settings, lane_profile,
        )
        if selected and (projected_bytes > run.target_max_bytes
                         or projected_count > run.max_objects
                         or projected_wall > run.target_transfer_seconds):
            break
        selected.append((item, obj, predicted))
        total_bytes, predicted_sum = projected_bytes, predicted_sum + predicted
        prediction_samples = max(prediction_samples, samples)
        if len(selected) == 1 and (total_bytes > run.target_max_bytes
                                   or projected_wall > run.target_transfer_seconds):
            exclusive = True
            break
    if not selected:
        return [], {}
    wall_seconds = predicted_continuous_lane_seconds(
        total_bytes, predicted_sum, settings, lane_profile,
    )
    return selected, {"bytes": total_bytes, "object_count": len(selected),
                      "predicted_transfer_seconds": math.ceil(wall_seconds),
                      "prediction_samples": prediction_samples, "exclusive": exclusive}


def materialize_import_pipeline_horizon(session: Session, settings: RuntimeSettings,
                                         run: DynamicPipelineRun,
                                         now: datetime | None = None) -> list[Wave]:
    """Materialize only the restore horizon for a validated file import."""
    refresh_dynamic_pipeline_run(session, run)
    if run.status in {"COMPLETED", "HISTORICAL", "NEEDS_ATTENTION"}:
        return []
    source = session.get(Source, run.source_id) or source_or_404(session, run.source_id)
    scheduler_now = now or source_scheduler_clock(source).effective_now
    slots = adaptive_restore_slot_limit(session, run, settings)
    configured_horizon = int(run.restore_horizon_waves or settings.dynamic_restore_horizon_waves or 1)
    horizon = configured_horizon if slots == 2 else max(configured_horizon, slots + 1)
    existing = list(session.scalars(select(Wave).where(Wave.pipeline_run_id == run.id).order_by(
        Wave.planned_transfer_start_at, Wave.id
    )))
    restore_horizon_statuses = {"RESTORE_SCHEDULED", "RESTORE_REQUESTED", "RESTORE_REQUEST_ACCEPTED", "RESTORING"}
    active = [wave for wave in existing if wave.status in restore_horizon_statuses]
    created: list[Wave] = []
    while len(active) < horizon:
        selected, plan = next_import_pipeline_wave_objects(session, run, settings)
        if not selected:
            break
        restore_first, restore_complete, samples = observed_restore_forecast_seconds(
            session, source.id, run.restore_tier
        )
        restore_at, transfer_at = dynamic_wave_schedule(
            run, existing, scheduler_now, settings, restore_complete_seconds=restore_complete,
        )
        name = automatic_wave_name(session, source, "import-pipeline", run.next_sequence)
        run.next_sequence += 1
        wave = Wave(
            source_id=source.id, name=name, max_bytes=run.target_max_bytes,
            restore_days=run.restore_days, restore_tier=run.restore_tier,
            transfer_release_policy="AS_OBJECTS_AVAILABLE", status="RESTORE_SCHEDULED",
            planner_mode="IMPORT_PIPELINE", predicted_transfer_seconds=plan["predicted_transfer_seconds"],
            prediction_samples=plan["prediction_samples"], predicted_restore_first_seconds=restore_first,
            predicted_restore_complete_seconds=restore_complete,
            predicted_restore_confidence_seconds=restore_forecast_confidence_seconds(
                restore_first, restore_complete, samples=samples
            ), planned_restore_at=restore_at, restore_submission_deadline_at=restore_at,
            planned_transfer_start_at=transfer_at, pipeline_run_id=run.id,
        )
        session.add(wave); session.flush()
        for item, obj, predicted in selected:
            item.wave_id = wave.id
            obj.wave_id = wave.id
            obj.state = ObjectState.WAVE_ASSIGNED
            obj.planned_transfer_seconds = predicted
        record_event(
            session, "IMPORT_PIPELINE_WAVE_MATERIALIZED",
            f"Import pipeline run {run.id} materialized wave '{wave.name}' with {len(selected)} object(s) and {plan['bytes']} byte(s)",
            source_id=source.id, wave_id=wave.id,
        )
        existing.append(wave); active.append(wave); created.append(wave)
    refresh_dynamic_pipeline_run(session, run)
    return created


def materialize_dynamic_pipeline_horizon(session: Session, settings: RuntimeSettings,
                                         run: DynamicPipelineRun,
                                         now: datetime | None = None) -> list[Wave]:
    """Keep only a small, adaptive set of waves materialized ahead of the lane."""
    if import_pipeline_run(run):
        return materialize_import_pipeline_horizon(session, settings, run, now)
    refresh_dynamic_pipeline_run(session, run)
    if run.status in {"COMPLETED", "HISTORICAL", "NEEDS_ATTENTION"}:
        return []
    source = session.get(Source, run.source_id) or source_or_404(session, run.source_id)
    scheduler_now = now or source_scheduler_clock(source).effective_now
    slots = adaptive_restore_slot_limit(session, run, settings)
    # One future wave remains unsubmitted and can be repacked after fresh
    # observations.  The initial 3-wave horizon therefore means two restore
    # slots plus one mutable planning slice.
    configured_horizon = int(run.restore_horizon_waves or settings.dynamic_restore_horizon_waves or 1)
    # Respect an explicit smaller horizon used by controlled tests/operators.
    # The default remains three (two restore slots plus one mutable slice).
    horizon = configured_horizon if slots == 2 else max(configured_horizon, slots + 1)
    existing = list(session.scalars(select(Wave).where(Wave.pipeline_run_id == run.id).order_by(
        Wave.planned_transfer_start_at, Wave.id
    )))
    # This is a restore horizon, not a count of every wave still flowing
    # through the independent transfer lane. Once all restore objects are
    # available, RESTORED/TRANSFERRING/TRANSFER_DRAINING waves no longer
    # consume a restore planning slot. Keeping them here left Raikou with no
    # mutable next wave while Raiju drained an earlier transfer backlog.
    restore_horizon_statuses = {
        "RESTORE_SCHEDULED", "RESTORE_REQUESTED",
        "RESTORE_REQUEST_ACCEPTED", "RESTORING",
    }
    active = [wave for wave in existing if wave.status in restore_horizon_statuses]
    created: list[Wave] = []
    while len(active) < horizon:
        plan, profiles, planner_settings = next_dynamic_wave_plan(
            session, source.id, run.target_max_bytes, run.target_transfer_seconds,
            run.max_objects, run.selection_prefix, run.selection_storage_class,
        )
        if not plan:
            break
        restore_first, restore_complete, _restore_samples = observed_restore_forecast_seconds(
            session, source.id, run.restore_tier
        )
        restore_at, transfer_at = dynamic_wave_schedule(
            run, existing, scheduler_now, settings,
            restore_complete_seconds=restore_complete,
        )
        name = automatic_wave_name(session, source, run.selection_prefix, run.next_sequence)
        run.next_sequence += 1
        wave = Wave(
            source_id=source.id, name=name, max_bytes=run.target_max_bytes,
            restore_days=run.restore_days, restore_tier=run.restore_tier,
            transfer_release_policy="AS_OBJECTS_AVAILABLE",
            status="RESTORE_SCHEDULED", planner_mode="DYNAMIC",
            predicted_transfer_seconds=plan["predicted_transfer_seconds"],
            prediction_samples=plan["prediction_samples"],
            predicted_restore_first_seconds=restore_first,
            predicted_restore_complete_seconds=restore_complete,
            predicted_restore_confidence_seconds=restore_forecast_confidence_seconds(
                restore_first, restore_complete, samples=_restore_samples
            ),
            planned_restore_at=restore_at,
            # This is a deadline, not merely a decorative planned date.  It
            # is persisted independently so a later noisy reforecast cannot
            # make an already-safe submission window disappear.
            restore_submission_deadline_at=restore_at,
            planned_transfer_start_at=transfer_at, pipeline_run_id=run.id,
        )
        session.add(wave)
        session.flush()
        assigned = assign_dynamic_wave_objects(session, wave, source.id, run.selection_prefix,
                                                plan, planner_settings, profiles,
                                                run.selection_storage_class)
        record_event(
            session, "DYNAMIC_WAVE_MATERIALIZED",
            f"Dynamic pipeline run {run.id} materialized wave '{wave.name}' with {assigned} object(s) and {plan['bytes']} byte(s); predicted transfer {format_duration(plan['predicted_transfer_seconds'])} from {plan['prediction_samples']} historical sample(s)",
            source_id=source.id, wave_id=wave.id,
        )
        record_event(
            session, "DYNAMIC_RESTORE_SCHEDULED",
            f"Wave '{wave.name}' restore scheduled for {restore_at.isoformat()} before predicted transfer window {transfer_at.isoformat()}",
            source_id=source.id, wave_id=wave.id,
        )
        existing.append(wave)
        active.append(wave)
        created.append(wave)
    refresh_dynamic_pipeline_run(session, run)
    return created


def next_wave_objects(session: Session, source_id: int, max_bytes: int, prefix: str = "", storage_class: str = "") -> tuple[list[ObjectRecord], bool]:
    """Select the next deterministic group without loading the full inventory."""
    selected: list[ObjectRecord] = []
    remaining = max_bytes
    last_key: str | None = None
    last_id: int | None = None
    filters = discovered_object_filters(source_id, prefix, storage_class)
    while True:
        keyset = []
        if last_key is not None and last_id is not None:
            keyset.append(or_(ObjectRecord.object_key > last_key, and_(ObjectRecord.object_key == last_key, ObjectRecord.id > last_id)))
        rows = list(session.scalars(
            select(ObjectRecord).where(*filters, *keyset).order_by(ObjectRecord.object_key, ObjectRecord.id).limit(1000).with_for_update(skip_locked=True)
        ))
        if not rows:
            return selected, False
        for obj in rows:
            last_key, last_id = obj.object_key, obj.id
            if obj.size_bytes > max_bytes:
                if selected:
                    return selected, False
                return [obj], True
            if selected and obj.size_bytes > remaining:
                return selected, False
            selected.append(obj)
            remaining -= obj.size_bytes
            if remaining == 0:
                return selected, False


def automatic_wave_name(session: Session, source: Source, prefix: str, sequence: int) -> str:
    prefix_part = re.sub(r"[^A-Za-z0-9_-]+", "-", prefix.strip("/")) if prefix.strip("/") else ""
    stem = f"{source.name}-{prefix_part + '-' if prefix_part else ''}wave"
    stem = stem[:120].rstrip("-_") or "wave"
    candidate = f"{stem}-{sequence:03d}"
    while session.scalar(select(Wave.id).where(Wave.source_id == source.id, Wave.name == candidate)):
        sequence += 1
        candidate = f"{stem}-{sequence:03d}"
    return candidate


@app.get("/api/sources/{source_id}/waves/preview")
def preview_automatic_waves(source_id: int, max_bytes: int = Query(gt=0, le=10 * 1024**4),
                            prefix: str = Query(default="", max_length=1024),
                            storage_class: str = Query(default="", max_length=64),
                            session: Session = Depends(get_session)) -> dict:
    active_source_or_409(session, source_id)
    selected_class = require_discovered_storage_class(session, source_id, storage_class)
    filters = discovered_object_filters(source_id, prefix, selected_class)
    objects, total_bytes = session.execute(
        select(func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(*filters)
    ).one()
    oversized = session.scalar(select(func.count(ObjectRecord.id)).where(*filters, ObjectRecord.size_bytes > max_bytes)) or 0
    estimate = (total_bytes + max_bytes - 1) // max_bytes if total_bytes else 0
    # This limit keeps a mistaken MB-sized target from turning a single action
    # into millions of durable tasks on the VM.
    return {"objects": objects, "bytes": total_bytes, "estimated_waves": estimate,
            "oversized_objects": oversized, "prefix": prefix.strip(), "max_automatic_waves": 10000}


def require_dynamic_pipeline_rediscovery(session: Session, source: Source) -> None:
    """Prevent mixing ad-hoc waves into an active continuous source generation."""
    run = session.scalar(select(DynamicPipelineRun).where(
        DynamicPipelineRun.source_id == source.id,
        DynamicPipelineRun.scheduled_restores.is_(True),
        DynamicPipelineRun.status.not_in(["COMPLETED", "HISTORICAL"]),
    ).order_by(DynamicPipelineRun.id.desc()).limit(1))
    if run and int(run.discovery_generation or 0) >= int(source.discovery_generation or 0):
        raise HTTPException(status_code=409, detail=(
            "Continuous transfer lane is active for this inventory. Run a rediscovery that finds new objects before creating more waves."
        ))


@app.post("/api/sources/{source_id}/waves", status_code=201)
def create_wave(source_id: int, payload: WaveCreate, session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    require_dynamic_pipeline_rediscovery(session, source)
    require_non_overlapping_source_scope(session, source)
    if session.scalar(select(Wave).where(Wave.source_id == source_id, Wave.name == payload.name)):
        raise HTTPException(status_code=409, detail="Wave name already exists for this source")
    selected_class = require_discovered_storage_class(session, source_id, payload.storage_class)
    objects, oversized = next_wave_objects(session, source_id, payload.max_bytes, storage_class=selected_class)
    if not objects:
        raise HTTPException(status_code=409, detail="No discovered objects are available for this wave")
    wave = assign_wave(session, source.id, payload.name, payload.max_bytes, payload.restore_days,
                       payload.restore_tier, objects, oversized,
                       transfer_release_policy=payload.transfer_release_policy)
    session.commit()
    return {"id": wave.id, "name": wave.name, "objects": len(objects), "bytes": sum(obj.size_bytes for obj in objects),
            "status": wave.status, "oversized": oversized}


@app.post("/api/sources/{source_id}/waves/automatic", status_code=201)
def create_automatic_waves(source_id: int, payload: AutomaticWaveCreate, session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    require_dynamic_pipeline_rediscovery(session, source)
    require_non_overlapping_source_scope(session, source)
    selected_class = require_discovered_storage_class(session, source_id, payload.storage_class)
    preview = preview_automatic_waves(source_id, payload.max_bytes, payload.prefix, selected_class, session)
    if not preview["objects"]:
        raise HTTPException(status_code=409, detail="No discovered objects match this automatic-wave selection")
    if preview["estimated_waves"] > preview["max_automatic_waves"]:
        raise HTTPException(status_code=422, detail=f"Estimated {preview['estimated_waves']} waves exceeds the safety limit of {preview['max_automatic_waves']}. Increase the target size.")
    created: list[Wave] = []
    sequence = 1
    total_objects = total_bytes = oversized_waves = 0
    while True:
        objects, oversized = next_wave_objects(session, source_id, payload.max_bytes, payload.prefix, selected_class)
        if not objects:
            break
        name = automatic_wave_name(session, source, payload.prefix, sequence)
        wave = assign_wave(session, source.id, name, payload.max_bytes, payload.restore_days,
                           payload.restore_tier, objects, oversized,
                           transfer_release_policy=payload.transfer_release_policy)
        created.append(wave)
        total_objects += len(objects)
        total_bytes += sum(obj.size_bytes for obj in objects)
        oversized_waves += int(oversized)
        sequence += 1
    session.commit()
    return {"waves": len(created), "objects": total_objects, "bytes": total_bytes, "oversized_waves": oversized_waves,
            "names": [wave.name for wave in created]}


def prioritized_wave_import_response(plan: dict) -> dict:
    """Small, operator-friendly response; never return a huge uploaded list."""
    return {
        "objects": len(plan["objects"]),
        "bytes": plan["bytes"],
        "estimated_waves": len(plan["groups"]),
        "storage_classes": plan["storage_classes"],
        "oversized_objects": plan["oversized"],
        "duplicates_ignored": plan["duplicates"],
        "missing": len(plan["missing"]),
        "missing_examples": plan["missing"][:10],
        "unavailable": len(plan["unavailable"]),
        "unavailable_examples": [
            {"key": item.object_key, "state": item.state, "wave_id": item.wave_id}
            for item in plan["unavailable"][:10]
        ],
        "filtered_out": len(plan["filtered_out"]),
        "filtered_out_examples": [
            {"key": item.object_key, "storage_class": item.storage_class or "UNKNOWN"}
            for item in plan["filtered_out"][:10]
        ],
    }


@app.post("/api/sources/{source_id}/waves/prioritized-import/preview")
def preview_prioritized_wave_import(source_id: int, payload: PrioritizedWaveImport,
                                    session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    require_dynamic_pipeline_rediscovery(session, source)
    require_non_overlapping_source_scope(session, source)
    return prioritized_wave_import_response(prioritized_wave_import_preview(session, source, payload))


@app.post("/api/sources/{source_id}/waves/prioritized-import", status_code=201)
def create_prioritized_import_waves(source_id: int, payload: PrioritizedWaveImport,
                                    session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    require_dynamic_pipeline_rediscovery(session, source)
    require_non_overlapping_source_scope(session, source)
    plan = prioritized_wave_import_preview(session, source, payload, lock=True)
    if plan["missing"] or plan["unavailable"] or plan["filtered_out"]:
        raise HTTPException(status_code=409, detail=(
            "The import changed since its preview: some objects are absent from the current discovery or are already assigned. Refresh the preview before creating waves."
        ))
    if not plan["groups"]:
        raise HTTPException(status_code=409, detail="No discovered objects are available for this priority import")
    if len(plan["groups"]) > 10_000:
        raise HTTPException(status_code=422, detail="The import would create more than 10,000 waves; increase the target size")
    created: list[Wave] = []
    for sequence, (objects, oversized) in enumerate(plan["groups"], start=1):
        name = automatic_wave_name(session, source, "priority-import", sequence)
        created.append(assign_wave(
            session, source.id, name, payload.max_bytes, payload.restore_days,
            payload.restore_tier, objects, oversized,
            planner_mode="PRIORITY_IMPORT",
            transfer_release_policy=payload.transfer_release_policy,
        ))
    record_event(
        session, "PRIORITIZED_WAVE_IMPORT_CREATED",
        (f"Priority import created {len(created)} wave(s) with {len(plan['objects'])} object(s) and "
         f"{plan['bytes']} byte(s); {plan['duplicates']} duplicate line(s) ignored"),
        source_id=source.id,
    )
    session.commit()
    return {"waves": len(created), "objects": len(plan["objects"]), "bytes": plan["bytes"],
            "oversized_waves": plan["oversized"], "duplicates_ignored": plan["duplicates"],
            "names": [wave.name for wave in created]}


@app.post("/api/sources/{source_id}/waves/import-pipeline", status_code=201)
def create_import_continuous_pipeline(source_id: int, payload: PrioritizedWaveImport,
                                      session: Session = Depends(get_session)) -> dict:
    """Start a continuous pipeline that can consume only a validated file list."""
    source = active_source_or_409(session, source_id)
    require_dynamic_pipeline_rediscovery(session, source)
    require_non_overlapping_source_scope(session, source)
    plan = prioritized_wave_import_preview(session, source, payload, lock=True)
    if plan["missing"] or plan["unavailable"] or plan["filtered_out"]:
        raise HTTPException(status_code=409, detail=(
            "The import is not valid for this discovery: every URI must exist and be available before the pipeline can start."
        ))
    if not plan["objects"]:
        raise HTTPException(status_code=409, detail="No discovered objects are available for this import pipeline")
    settings = runtime_settings(session)
    target_transfer_seconds, _reserve_seconds = automatic_dynamic_duration_limit(payload.restore_days)
    run = DynamicPipelineRun(
        source_id=source.id, planner_version=IMPORT_PIPELINE_PLANNER_VERSION,
        status="SCHEDULED", target_max_bytes=payload.max_bytes,
        target_transfer_seconds=target_transfer_seconds, max_objects=DYNAMIC_PLATFORM_MAX_OBJECTS,
        restore_safety_seconds=settings.dynamic_restore_safety_seconds,
        restore_horizon_waves=settings.dynamic_restore_horizon_waves,
        restore_days=payload.restore_days, restore_tier=payload.restore_tier,
        transfer_strategy="AS_OBJECTS_AVAILABLE", scheduled_restores=True,
        discovery_generation=int(source.discovery_generation or 0), next_sequence=1,
        historical_samples=sum(value["samples"] for value in transfer_history_profiles(
            session, source.id, settings.multipart_part_size_mib
        ).values()),
    )
    session.add(run); session.flush()
    session.add_all(ImportPipelineItem(
        pipeline_run_id=run.id, object_id=item.id, sequence=sequence
    ) for sequence, item in enumerate(plan["objects"], start=1))
    session.flush()
    created = materialize_dynamic_pipeline_horizon(
        session, settings, run, now=source_scheduler_clock(source).effective_now
    )
    release_dynamic_restore_horizon(session, settings)
    record_event(
        session, "IMPORT_CONTINUOUS_PIPELINE_STARTED",
        f"Import pipeline run {run.id} started with {len(plan['objects'])} validated object(s) / "
        f"{plan['bytes']} byte(s); {len(created)} wave(s) materialized in the initial horizon.",
        source_id=source.id,
    )
    session.commit()
    return {"pipeline_run_id": run.id, "waves": len(created), "objects": len(plan["objects"]),
            "bytes": plan["bytes"], "scheduled_restores": True,
            "names": [wave.name for wave in created]}


def dynamic_schedule_times(now: datetime, plans: list[dict], safety_seconds: int,
                           settings: RuntimeSettings | None = None) -> list[tuple[datetime, datetime]]:
    """Forecast a single transfer lane with restore requests issued in advance."""
    # Safety is an advance-notice allowance for later restore submissions. It
    # is never added to the AWS service window and must not postpone the first
    # transfer. Objects observed as available may be copied even earlier.
    first_tier = plans[0].get("restore_tier") if plans else "BULK"
    transfer_start = now + timedelta(seconds=restore_forecast_seconds(first_tier, settings)[1])
    times: list[tuple[datetime, datetime]] = []
    for plan in plans:
        # Full availability is the slot reservation boundary.  The additional
        # configured safety protects the handoff window; first availability
        # can still feed the continuous lane well before this forecast.
        restore_lead = restore_forecast_seconds(plan.get("restore_tier"), settings)[1] + safety_seconds
        restore_at = max(now, transfer_start - timedelta(seconds=restore_lead))
        times.append((restore_at, transfer_start))
        transfer_start += timedelta(seconds=plan["predicted_transfer_seconds"])
    return times


def restore_forecast_seconds(tier: str | None, settings: RuntimeSettings | None = None,
                             *, source: Source | None = None, object_count: int = 0,
                             total_bytes: int = 0) -> tuple[int, int]:
    """Return the documented reference window for the selected archive tier.

    AWS documents
    BULK Deep Archive as *typically within 48h* and STANDARD as *within 12h*;
    the UI must not present a fabricated intermediate precision as a promise.
    Object availability itself remains event-driven and can warm the lane
    before this reference window ends.
    """
    reference = 48 * 3600 if str(tier or "STANDARD").upper() == "BULK" else 12 * 3600
    return reference, reference


def restore_service_window_seconds(tier: str | None) -> int:
    """Compatibility helper: conservative planning always uses full availability."""
    return restore_forecast_seconds(tier)[1]


def restore_forecast_confidence_seconds(first_seconds: float,
                                        complete_seconds: float,
                                        *, samples: int = 0) -> int:
    """Return a conservative uncertainty band for a restore forecast.

    The former formula used only the distance between first and last object.
    It therefore returned zero for the documented AWS service window and a
    very small value when a wave became available in a tight burst, despite
    uncertainty in the full request-to-completion duration.  Ten percent of
    that duration (with a one-hour floor) reflects the observed pre-production
    error while the availability spread can widen, but never narrow, the band.
    ``samples`` is accepted explicitly so the contract can evolve without
    changing persisted callers; it does not manufacture precision today.
    """
    del samples
    first = max(0.0, float(first_seconds or 0))
    complete = max(first, float(complete_seconds or 0))
    if complete <= 0:
        return 0
    duration_uncertainty = math.ceil(complete * .10)
    availability_uncertainty = math.ceil(max(0.0, complete - first) * .50)
    return int(max(3600, duration_uncertainty, availability_uncertainty))


def restore_submission_lead_seconds(wave: Wave, run: DynamicPipelineRun,
                                    settings: RuntimeSettings) -> int:
    """Return the conservative public-S3 lead required before lane handoff.

    This deliberately uses the documented tier ceiling, not local test backend timing nor
    an optimistic per-object observation.  The safety reserve is operational
    slack after the public service window and therefore also belongs in the
    latest-safe submission calculation.
    """
    return int(restore_service_window_seconds(wave.restore_tier)) + int(
        run.restore_safety_seconds or settings.dynamic_restore_safety_seconds or 0
    )


def restore_submission_deadline(wave: Wave, run: DynamicPipelineRun,
                                settings: RuntimeSettings) -> datetime | None:
    """Derive the latest safe AWS submission from the lane handoff forecast."""
    if wave.planned_transfer_start_at is None:
        return None
    return wave.planned_transfer_start_at - timedelta(
        seconds=restore_submission_lead_seconds(wave, run, settings)
    )


def observed_restore_forecast_seconds(session: Session, source_id: int,
                                      tier: str | None) -> tuple[int, int, int]:
    """Return observed P75 milestones while retaining the service ceiling."""
    service_window = restore_service_window_seconds(tier)
    rows = list(session.execute(select(
        ObjectRecord.wave_id,
        func.min(ObjectRecord.restore_requested_at),
        func.min(ObjectRecord.restored_at),
        func.max(ObjectRecord.restored_at),
    ).join(Wave, Wave.id == ObjectRecord.wave_id).where(
        ObjectRecord.source_id == source_id,
        Wave.restore_tier == str(tier or "STANDARD").upper(),
        Wave.status.in_([
            "RESTORED", "TRANSFERRING", "RESTORE_DRAINING",
            "TRANSFER_DRAINING", "COMPLETED", "VERIFIED",
        ]),
        ObjectRecord.restore_requested_at.is_not(None),
        ObjectRecord.restored_at.is_not(None),
    ).group_by(ObjectRecord.wave_id)))
    first_samples: list[float] = []
    complete_samples: list[float] = []
    for _wave_id, requested, first, complete in rows:
        requested = _completion_timestamp(requested)
        first = _completion_timestamp(first)
        complete = _completion_timestamp(complete)
        if requested and first and complete and first >= requested and complete >= first:
            first_samples.append((first - requested).total_seconds())
            complete_samples.append((complete - requested).total_seconds())
    if not complete_samples:
        return service_window, service_window, 0
    first_seconds = max(1, min(service_window, math.ceil(percentile_75(first_samples))))
    complete_seconds = max(first_seconds, min(
        service_window, math.ceil(percentile_75(complete_samples))
    ))
    return first_seconds, complete_seconds, len(complete_samples)


def _completion_timestamp(value: datetime | None) -> datetime | None:
    """Normalize legacy SQLite timestamps before comparing source windows."""
    return value.replace(tzinfo=timezone.utc) if value is not None and value.tzinfo is None else value


def _completion_windows(intervals: list[tuple[datetime | None, datetime | None]]) -> list[tuple[datetime, datetime]]:
    """Merge calendar windows; parallel workers never inflate elapsed time."""
    normalized = sorted(
        ((start, end) for raw_start, raw_end in intervals
         if (start := _completion_timestamp(raw_start)) is not None
         and (end := _completion_timestamp(raw_end)) is not None and end > start),
        key=lambda item: (item[0], item[1]),
    )
    merged: list[tuple[datetime, datetime]] = []
    for start, end in normalized:
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def _completion_window_seconds(windows: list[tuple[datetime, datetime]]) -> int:
    return int(sum((end - start).total_seconds() for start, end in windows))


def _completion_gap_seconds(windows: list[tuple[datetime, datetime]]) -> int:
    """Only gaps between work count as idle; setup and post-completion do not."""
    return int(sum(max(0, (right[0] - left[1]).total_seconds())
                   for left, right in zip(windows, windows[1:])))


def _completion_lane_idle_breakdown(session: Session, source: Source,
                                    windows: list[tuple[datetime, datetime]]) -> dict:
    """Classify persisted lane gaps without pretending parallel work is serial.

    ``available_at`` is the durable moment at which Raikou could have copied
    an object.  A gap with no available item is restore supply; a gap with
    pending available work is dispatch/lease capacity.  This deliberately
    reports ``unknown`` for historical rows that lack a usable timestamp
    instead of inventing a cause from the duration alone.
    """
    result = {"initial_restore_wait_seconds": 0, "awaiting_restore_seconds": 0,
              "dispatch_or_lease_seconds": 0, "worker_unavailable_seconds": 0,
              "throttle_retry_seconds": 0, "capacity_limited_seconds": 0,
              "unknown_seconds": 0}
    if not windows:
        return result
    availability_column = TransferQueueItem.available_at
    first_available = session.scalar(select(func.min(availability_column)).where(
        TransferQueueItem.source_id == source.id
    ))
    if first_available:
        available = _completion_timestamp(first_available)
        if available and windows[0][0] > available:
            result["initial_restore_wait_seconds"] = int((windows[0][0] - available).total_seconds())
    for left, right in zip(windows, windows[1:]):
        gap = int(max(0, (right[0] - left[1]).total_seconds()))
        if not gap:
            continue
        # Do not compare the provider emulator's effective lane to ``transferred_at``:
        # that is a real wall-clock durability timestamp. A segment beginning
        # after this gap is durable proof that the object was still pending.
        pending = session.scalar(select(func.count(TransferQueueItem.id)).join(
            TransferLaneSegment,
            TransferLaneSegment.queue_item_id == TransferQueueItem.id,
        ).where(
            TransferQueueItem.source_id == source.id,
            availability_column.is_not(None), availability_column <= left[1],
            TransferLaneSegment.started_at >= right[0],
        )) or 0
        if pending:
            # The batch that resumes work is the durable scheduler decision
            # nearest to this gap. Its captured allocation evidence lets the
            # final report distinguish an empty worker pool, a host/link
            # guard and a normal dispatch/lease transition.
            batch = session.scalar(select(TransferDispatchBatch).where(
                TransferDispatchBatch.source_id == source.id,
                TransferDispatchBatch.started_at >= right[0],
            ).order_by(TransferDispatchBatch.started_at, TransferDispatchBatch.id).limit(1))
            reason = " ".join(filter(None, [
                getattr(batch, "autoscale_reason", None),
                getattr(batch, "host_capacity_reason", None),
                getattr(batch, "reason", None),
            ])).lower()
            if batch is not None and int(batch.worker_target or 0) <= 0:
                result["worker_unavailable_seconds"] += gap
            elif "throttl" in reason or "retry" in reason:
                result["throttle_retry_seconds"] += gap
            elif batch is not None and (float(batch.host_capacity_factor or 1) < 1 or "marginal gain" in reason):
                result["capacity_limited_seconds"] += gap
            else:
                result["dispatch_or_lease_seconds"] += gap
        else:
            result["awaiting_restore_seconds"] += gap
    return result


def capture_source_completion_estimate(session: Session, source: Source,
                                       settings: RuntimeSettings | None = None) -> None:
    """Freeze the configured-link transfer forecast at the first paid restore.

    The source can receive adaptive waves later, but this datum deliberately
    remains unchanged: it is the estimate available when execution began.
    """
    if source.completion_estimate_created_at is not None:
        return
    settings = settings or runtime_settings(session)
    total_bytes = session.scalar(select(func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(
        ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True)
    )) or 0
    bits_per_second = max(1.0, float(settings.max_throughput_mbps or 1) * 1_000_000)
    source.completion_estimated_transfer_seconds = float(total_bytes) * 8 / bits_per_second
    source.completion_estimate_created_at = utcnow()
    bulk_first, bulk_complete = restore_forecast_seconds("BULK")
    standard_first, standard_complete = restore_forecast_seconds("STANDARD")
    source.completion_estimate_json = json.dumps({
        "schema": 3,
        "link_mbps": int(settings.max_throughput_mbps),
        "restore_forecast": {
            "bulk": {"first_seconds": bulk_first, "complete_seconds": bulk_complete},
            "standard": {"first_seconds": standard_first, "complete_seconds": standard_complete},
        },
        "restore_max_slots": int(settings.dynamic_restore_max_slots),
        "restore_confidence": "±25% da distância entre primeiro e último arquivo previsto por wave",
        "planner": "v10-documented-service-window",
    }, sort_keys=True)


def source_completion_statistics(session: Session, source: Source,
                                 *, completed: bool) -> dict:
    """Return source-end evidence and forecasts for the arrival report modal."""
    if not completed:
        return {"available": False, "reason": "Aguardando a conclusão e a verificação de integridade da source."}
    settings = runtime_settings(session)
    use_observed_timeline = False
    waves = list(session.scalars(select(Wave).where(Wave.source_id == source.id).order_by(Wave.id)))
    if not waves:
        return {"available": False, "reason": "A source não possui waves com execução concluída."}
    wave_ids = [wave.id for wave in waves]
    object_times = {
        wave_id: (requested, available)
        for wave_id, requested, available in session.execute(
            select(ObjectRecord.wave_id, func.min(ObjectRecord.restore_requested_at), func.max(ObjectRecord.restored_at))
            .where(ObjectRecord.wave_id.in_(wave_ids)).group_by(ObjectRecord.wave_id)
        )
    }
    expected_restore: list[tuple[datetime | None, datetime | None]] = []
    actual_restore: list[tuple[datetime | None, datetime | None]] = []
    for wave in waves:
        persisted_requested, persisted_available = object_times.get(wave.id, (None, None))
        requested = wave.restore_observed_at if use_observed_timeline else persisted_requested
        available = wave.last_restore_available_at if use_observed_timeline else persisted_available
        planned = wave.planned_restore_at or requested
        if planned:
            expected_restore.append((planned, planned + timedelta(seconds=(
                wave.predicted_restore_complete_seconds or restore_service_window_seconds(wave.restore_tier)
            ))))
        if requested and available:
            actual_restore.append((requested, available))

    actual_lane: list[tuple[datetime | None, datetime | None]] = []
    for segment, elapsed, terminal in session.execute(
        select(TransferLaneSegment, ObjectRecord.transfer_elapsed_seconds, Wave.transfer_observed_completed_at)
        .join(TransferQueueItem, TransferQueueItem.id == TransferLaneSegment.queue_item_id)
        .outerjoin(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
        .join(Wave, Wave.id == TransferLaneSegment.wave_id)
        .where(TransferLaneSegment.source_id == source.id)
        .order_by(TransferLaneSegment.started_at, TransferLaneSegment.id)
    ):
        start = segment.started_at
        end = segment.completed_at
        if start and (not end or end <= start):
            recovered = float(elapsed or 0)
            end = start + timedelta(seconds=recovered) if recovered > 0 else terminal
        actual_lane.append((start, end))

    expected_restore_windows = _completion_windows(expected_restore)
    actual_restore_windows = _completion_windows(actual_restore)
    actual_lane_windows = _completion_windows(actual_lane)
    total_bytes = session.scalar(select(func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(
        ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True)
    )) or 0
    estimate_basis = json.loads(source.completion_estimate_json or "{}")
    frozen_link_mbps = int(estimate_basis.get("link_mbps") or settings.max_throughput_mbps or 1)
    configured_estimate = float(total_bytes) * 8 / max(1.0, float(frozen_link_mbps) * 1_000_000)
    estimated_transfer = source.completion_estimated_transfer_seconds
    if estimated_transfer is None:
        estimated_transfer = configured_estimate
    estimated_restore_seconds = _completion_window_seconds(expected_restore_windows)
    actual_restore_seconds = _completion_window_seconds(actual_restore_windows)
    actual_transfer_seconds = _completion_window_seconds(actual_lane_windows)
    effective_mbps = (float(total_bytes) * 8 / actual_transfer_seconds / 1_000_000) if actual_transfer_seconds else 0.0
    lane_idle = _completion_lane_idle_breakdown(session, source, actual_lane_windows)
    delivery_accepted = session.scalar(select(func.count(ObjectRecord.id)).where(
        ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True),
        ObjectRecord.delivery_integrity_status == "OCI_ACCEPTED",
    )) or 0
    deep_verified = session.scalar(select(func.count(ObjectRecord.id)).where(
        ObjectRecord.source_id == source.id, ObjectRecord.is_current_revision.is_(True),
        ObjectRecord.state == ObjectState.VERIFIED,
    )) or 0
    worker_targets = [int(value or 0) for value in session.scalars(select(TransferDispatchBatch.worker_target).where(
        TransferDispatchBatch.source_id == source.id,
        TransferDispatchBatch.worker_target > 0,
    ))]
    # These are Raikou's persisted aggregate-lane samples, rather than one
    # bitrate per object. They therefore represent the observed link usage of
    # all Raijus in parallel at each dispatch decision.
    observed_link_samples = [float(value) for value in session.scalars(select(
        TransferDispatchBatch.observed_lane_mbps
    ).where(
        TransferDispatchBatch.source_id == source.id,
        TransferDispatchBatch.observed_lane_mbps > 0,
    ))]
    observed_link_mbps = {
        "minimum": round(min(observed_link_samples), 2) if observed_link_samples else None,
        "average": round(sum(observed_link_samples) / len(observed_link_samples), 2) if observed_link_samples else None,
        "maximum": round(max(observed_link_samples), 2) if observed_link_samples else None,
        "samples": len(observed_link_samples),
    }
    autoscale_rows = list(session.execute(select(
        TransferDispatchBatch.started_at, TransferDispatchBatch.worker_target,
        TransferDispatchBatch.observed_lane_mbps, TransferDispatchBatch.observed_per_raiju_mbps,
        TransferDispatchBatch.host_capacity_factor, TransferDispatchBatch.host_capacity_reason,
        TransferDispatchBatch.marginal_gain_mbps, TransferDispatchBatch.autoscale_reason,
    ).where(TransferDispatchBatch.source_id == source.id).order_by(
        TransferDispatchBatch.started_at, TransferDispatchBatch.id
    )))
    # A completed source can have tens of thousands of dispatch decisions.
    # The modal needs a representative time series, not another unbounded
    # object list. Keep chronological samples and always retain the terminal
    # decision.
    if len(autoscale_rows) > 120:
        stride = math.ceil(len(autoscale_rows) / 120)
        autoscale_rows = autoscale_rows[::stride]
        if autoscale_rows[-1] != session.execute(select(
            TransferDispatchBatch.started_at, TransferDispatchBatch.worker_target,
            TransferDispatchBatch.observed_lane_mbps, TransferDispatchBatch.observed_per_raiju_mbps,
            TransferDispatchBatch.host_capacity_factor, TransferDispatchBatch.host_capacity_reason,
            TransferDispatchBatch.marginal_gain_mbps, TransferDispatchBatch.autoscale_reason,
        ).where(TransferDispatchBatch.source_id == source.id).order_by(
            TransferDispatchBatch.started_at.desc(), TransferDispatchBatch.id.desc()
        ).limit(1)).one():
            autoscale_rows.append(session.execute(select(
                TransferDispatchBatch.started_at, TransferDispatchBatch.worker_target,
                TransferDispatchBatch.observed_lane_mbps, TransferDispatchBatch.observed_per_raiju_mbps,
                TransferDispatchBatch.host_capacity_factor, TransferDispatchBatch.host_capacity_reason,
                TransferDispatchBatch.marginal_gain_mbps, TransferDispatchBatch.autoscale_reason,
            ).where(TransferDispatchBatch.source_id == source.id).order_by(
                TransferDispatchBatch.started_at.desc(), TransferDispatchBatch.id.desc()
            ).limit(1)).one())
    retry_items = session.scalar(select(func.count(TransferQueueItem.id)).where(
        TransferQueueItem.source_id == source.id, TransferQueueItem.attempts > 1,
    )) or 0
    recovery_events = session.scalar(select(func.count(Event.id)).where(
        Event.source_id == source.id, Event.kind == "CONTINUOUS_TRANSFER_LEASES_RECOVERED",
    )) or 0
    segments_total, empty_segments, segment_bytes = session.execute(select(
        func.count(TransferLaneSegment.id),
        func.count(case((TransferLaneSegment.bytes_transferred <= 0, TransferLaneSegment.id))),
        func.coalesce(func.sum(TransferLaneSegment.bytes_transferred), 0),
    ).where(TransferLaneSegment.source_id == source.id)).one()
    potentially_avoidable_idle = sum(int(lane_idle.get(key, 0) or 0) for key in (
        "dispatch_or_lease_seconds", "worker_unavailable_seconds",
        "throttle_retry_seconds", "capacity_limited_seconds",
    ))
    return {
        "available": True,
        "estimate_created_at": source.completion_estimate_created_at,
        "configured_link_mbps": frozen_link_mbps,
        "estimate_basis": estimate_basis,
        "transfer": {"estimated_seconds": int(estimated_transfer), "actual_seconds": actual_transfer_seconds,
                     "difference_seconds": actual_transfer_seconds - int(estimated_transfer),
                     "effective_mbps": round(effective_mbps, 2),
                     "observed_link_mbps": observed_link_mbps,
                     "configured_mbps": frozen_link_mbps,
                     "utilization_percent": round(100 * effective_mbps / max(1, frozen_link_mbps), 1),
                     "overhead": {
                         "link_model_seconds": int(configured_estimate),
                         "above_link_model_seconds": max(0, actual_transfer_seconds - int(configured_estimate)),
                         "idle_restore_supply_seconds": int(lane_idle.get("awaiting_restore_seconds", 0)),
                         "idle_dispatch_or_lease_seconds": int(lane_idle.get("dispatch_or_lease_seconds", 0)),
                         "idle_worker_unavailable_seconds": int(lane_idle.get("worker_unavailable_seconds", 0)),
                         "idle_throttle_retry_seconds": int(lane_idle.get("throttle_retry_seconds", 0)),
                         "idle_capacity_limited_seconds": int(lane_idle.get("capacity_limited_seconds", 0)),
                     }},
        "restore": {"estimated_seconds": estimated_restore_seconds, "actual_seconds": actual_restore_seconds,
                    "difference_seconds": actual_restore_seconds - estimated_restore_seconds},
        "idle": {"transfer_lane_seconds": _completion_gap_seconds(actual_lane_windows),
                 "restore_queue_seconds": _completion_gap_seconds(actual_restore_windows),
                 "potentially_avoidable_seconds": potentially_avoidable_idle,
                 "potentially_avoidable_percent": round(100 * potentially_avoidable_idle / max(1, _completion_gap_seconds(actual_lane_windows)), 1),
                 **lane_idle},
        "closure": {
            "delivery_accepted_objects": int(delivery_accepted),
            "destination_validation": source.destination_validation_status or "NOT_RUN",
            "destination_validated_at": source.destination_validation_at,
            "destination_differences": {
                "missing": int(source.destination_missing_count or 0),
                "size_mismatches": int(source.destination_size_mismatch_count or 0),
                "metadata_mismatches": int(source.destination_metadata_mismatch_count or 0),
                "extras": int(source.destination_extra_count or 0),
            },
            "deep_audited_objects": int(deep_verified),
        },
        "autoscaling": {"samples": len(worker_targets), "peak_workers": max(worker_targets, default=0),
                        "average_workers": round(sum(worker_targets) / len(worker_targets), 1) if worker_targets else 0,
                        "minimum_marginal_gain_mbps": float(settings.continuous_transfer_min_marginal_gain_mbps or 0),
                        "curve": [{"at": at, "workers": int(workers or 0),
                                   "lane_mbps": round(float(lane_mbps or 0), 2),
                                   "per_raiju_mbps": round(float(per_raiju or 0), 2),
                                   "host_capacity_factor": round(float(host_factor or 1), 2),
                                   "host_reason": host_reason, "marginal_gain_mbps": round(float(marginal or 0), 2),
                                   "reason": reason}
                                  for at, workers, lane_mbps, per_raiju, host_factor, host_reason, marginal, reason in autoscale_rows]},
        "telemetry": {"items_with_retry": int(retry_items or 0),
                      "lease_recovery_events": int(recovery_events or 0),
                      "lane_segments": int(segments_total or 0),
                      "empty_lane_segments": int(empty_segments or 0),
                      "repeated_payload_bytes": max(0, int(segment_bytes or 0) - int(total_bytes))},
        "evidence": {"restore_windows": len(actual_restore_windows), "transfer_windows": len(actual_lane_windows),
                     "waves": len(waves)},
    }


def release_dynamic_restore_horizon(session: Session, settings: RuntimeSettings, now: datetime | None = None) -> int:
    """Release only due restores inside each dynamic run's durable horizon.

    Only the adaptive horizon is materialized. Charged S3 Batch jobs are then
    emitted gradually within that horizon. A restore slot is occupied from
    submission until all of that wave's objects are available. The transfer
    lane remains independent and continuous, which avoids restoring an unbounded
    set of temporary copies while preserving a warm transfer pipeline.
    """
    queue_now = utcnow()
    released = 0
    # Restore and transfer are separate lanes. A wave frees an expensive
    # restore slot when all of its objects are available, even while the
    # continuous transfer lane is still copying it.
    active_statuses = {"RESTORE_REQUESTED", "RESTORE_REQUEST_ACCEPTED", "RESTORING"}
    global_active_restore_slots = int(session.scalar(select(func.count(Wave.id)).join(Source).outerjoin(
        MigrationProject, Source.migration_project_id == MigrationProject.id
    ).where(
        or_(
            Wave.status.in_(active_statuses),
            and_(Wave.status == "RESTORE_SCHEDULED", Wave.id.in_(
                select(Task.wave_id).where(
                    Task.kind == "SUBMIT_BATCH_RESTORE",
                    Task.state.in_([TaskState.READY, TaskState.RUNNING]),
                )
            )),
        ), Source.archived_at.is_(None),
        or_(MigrationProject.id.is_(None), MigrationProject.status != "PAUSED"),
    )) or 0)
    global_restore_capacity = adaptive_global_restore_slot_limit(session, settings)
    global_slots_available = max(0, global_restore_capacity - global_active_restore_slots)
    project_admissions = project_restore_admission_allocations(session, settings)
    # Mutable grants prevent the first source encountered in a project from
    # consuming every project slot in this scheduler pass.
    project_slots_available = {
        project_id: int(item["grant"]) for project_id, item in project_admissions.items()
    }
    runs = list(session.scalars(select(DynamicPipelineRun).where(
        DynamicPipelineRun.scheduled_restores.is_(True),
        DynamicPipelineRun.status.not_in(["COMPLETED", "HISTORICAL"]),
    )))
    for run in runs:
        if run.source.migration_project and run.source.migration_project.status == "PAUSED":
            continue
        # A failed wave is a durable operator decision point.  Do not consume
        # additional restore windows or costs by marching later waves forward
        # after the transfer lane has already stopped.
        refresh_dynamic_pipeline_run(session, run)
        if run.status == "NEEDS_ATTENTION":
            continue
        scheduler_now = now or source_scheduler_clock(run.source).effective_now
        source_release_capacity = adaptive_restore_slot_limit(session, run, settings)
        available_backlog_seconds = continuous_lane_backlog_seconds(session, run.source_id)
        # Restore and transfer are now decoupled.  Do not wait for a calendar
        # slot when Raiju has less than its minimum healthy stock; use the
        # bounded restore slots to warm the lane.  A target-sized backlog is
        # still preferred, but the minimum is the hard anti-idleness signal.
        minimum_buffer = float(settings.continuous_transfer_min_buffer_seconds or 0)
        target_buffer = max(minimum_buffer, float(settings.continuous_transfer_target_buffer_seconds or 0))
        maximum_buffer = max(target_buffer, float(settings.continuous_transfer_max_buffer_seconds or 0))
        # The target is the stock Raikou tries to maintain.  The minimum is a
        # hard anti-idleness threshold, while the ceiling prevents restores
        # from being submitted so far ahead that temporary copies expire.
        replenish_lane = available_backlog_seconds < target_buffer
        within_minimum = available_backlog_seconds < minimum_buffer
        projected_backlog_seconds = available_backlog_seconds
        projected_at_seconds = 0.0
        configured_horizon = int(run.restore_horizon_waves or settings.dynamic_restore_horizon_waves or 1)
        horizon = (configured_horizon if source_release_capacity == 2
                   else max(configured_horizon, source_release_capacity + 1))
        # Keep a future slice mutable.  The baseline is always two concurrent
        # restores; Raikou may safely add slots only after sufficient evidence.
        waves = list(session.scalars(select(Wave).where(Wave.pipeline_run_id == run.id).order_by(
            Wave.planned_restore_at, Wave.id
        )))
        # A file-import pipeline starts with a configuration gate: before
        # releasing a second Batch restore, one initial wave must have passed
        # the control-bucket/IAM preflight and received an AWS Batch job id.
        # A bad control bucket or permission must cost at most one failed
        # submission attempt, never fan out across the imported list.
        import_bootstrap_accepted = (not import_pipeline_run(run) or any(
            wave.status in {
                "RESTORE_REQUESTED", "RESTORE_REQUEST_ACCEPTED", "RESTORING",
                "RESTORED", "TRANSFERRING", "TRANSFER_DRAINING", "TRANSFERRED",
                "COMPLETED", "VERIFIED",
            }
            for wave in waves
        ))
        occupied = sum(1 for wave in waves if wave.status in active_statuses or (
            wave.status == "RESTORE_SCHEDULED" and session.scalar(select(Task.id).where(
                Task.wave_id == wave.id, Task.kind == "SUBMIT_BATCH_RESTORE",
                Task.state.in_([TaskState.READY, TaskState.RUNNING]),
            ).limit(1)) is not None
        ))
        # The source forecast determines how many concurrent restores are
        # useful; the runtime ceiling determines how many may exist across all
        # projects. Both constraints are required for one physical host.
        project_id = run.source.migration_project_id
        project_grant = project_slots_available.get(project_id, global_slots_available)
        release_capacity = min(source_release_capacity, occupied + project_grant)
        if not import_bootstrap_accepted:
            release_capacity = min(release_capacity, 1)
        blocked_older_waves: list[Wave] = []

        def record_restore_deferral(wave: Wave, reason: str) -> None:
            """Explain a due-but-unsubmitted restore without flooding events."""
            if dynamic_reforecast_event_due(
                    session, wave.id, scheduler_now, "DYNAMIC_RESTORE_DEFERRED"):
                record_event(
                    session, "DYNAMIC_RESTORE_DEFERRED",
                    f"Wave '{wave.name}' remains planned without AWS submission: {reason}",
                    source_id=wave.source_id, wave_id=wave.id,
                )

        def record_restore_deadline_missed(wave: Wave, deadline: datetime,
                                           reason: str) -> None:
            """Persist exactly one durable incident for a breached safe deadline."""
            already_recorded = session.scalar(select(Event.id).where(
                Event.wave_id == wave.id,
                Event.kind == "DYNAMIC_RESTORE_DEADLINE_MISSED",
            ).limit(1))
            normalized_deadline = utc_timestamp(deadline)
            normalized_scheduler_now = utc_timestamp(scheduler_now)
            if already_recorded is not None or normalized_deadline >= normalized_scheduler_now:
                return
            delay_seconds = max(0, int(
                (normalized_scheduler_now - normalized_deadline).total_seconds()
            ))
            record_event(
                session, "DYNAMIC_RESTORE_DEADLINE_MISSED",
                f"Wave '{wave.name}' exceeded its safe restore submission deadline by "
                f"{format_duration(delay_seconds)}: {reason}",
                source_id=wave.source_id, wave_id=wave.id,
            )

        for wave in waves:
            if occupied >= release_capacity:
                if wave.status == "RESTORE_SCHEDULED":
                    deadline = wave.restore_submission_deadline_at or restore_submission_deadline(
                        wave, run, settings
                    ) or wave.planned_restore_at
                    deadline_passed = bool(
                        deadline and utc_timestamp(deadline) <= utc_timestamp(scheduler_now)
                    )
                    if deadline and utc_timestamp(deadline) < utc_timestamp(scheduler_now):
                        record_restore_deadline_missed(
                            wave, deadline,
                            f"all {release_capacity} restore slot(s) are occupied",
                        )
                    record_restore_deferral(
                        wave,
                        (
                            f"latest safe submission deadline {deadline.isoformat()} has passed, but all "
                            f"{release_capacity} restore slot(s) are occupied"
                            if deadline_passed else f"all {release_capacity} restore slot(s) are occupied"
                        ),
                    )
                break
            if wave.status != "RESTORE_SCHEDULED":
                continue
            estimated_wave_seconds = max(1.0, float(wave.predicted_transfer_seconds or 0))
            restore_lead_seconds = max(0.0, float(
                wave.predicted_restore_first_seconds
                or restore_forecast_seconds(wave.restore_tier)[0]
            ))
            # ``planned_restore_at`` is a mutable board projection.  The
            # deadline is a separate durable promise to the transfer lane:
            # submit by this instant or record why a physical restore slot
            # made continuity impossible.  A legacy wave gets the same rule
            # from its existing transfer forecast on the first scheduler pass.
            calculated_deadline = restore_submission_deadline(wave, run, settings)
            continuity_deadline = wave.restore_submission_deadline_at or calculated_deadline or wave.planned_restore_at
            if wave.restore_submission_deadline_at is None and continuity_deadline is not None:
                # Upgrade active pre-deadline rows lazily and safely.  The
                # value is derived solely from the Raijin/AWS calendar and
                # does not require an external call or local test backend knowledge.
                wave.restore_submission_deadline_at = continuity_deadline
            continuity_deadline_due = bool(
                continuity_deadline
                and utc_timestamp(continuity_deadline) <= utc_timestamp(scheduler_now)
            )
            if (continuity_deadline
                    and utc_timestamp(continuity_deadline) < utc_timestamp(scheduler_now)):
                record_restore_deadline_missed(
                    wave, continuity_deadline,
                    f"scheduler admission evaluated with {occupied}/{release_capacity} restore slot(s) occupied",
                )
            # A restore submitted now does not add transfer stock now. Model
            # how much of the current lane Raiju will drain before the first
            # file can arrive. Blocking on today's backlog stranded free AWS
            # restore slots even when that backlog would be gone 36–48h later.
            # Advance one shared projection cursor. Multiple restores released
            # in the same pass often have the same arrival lead; that lead may
            # drain today's backlog once, never once per candidate wave.
            backlog_at_first_file = max(0.0, projected_backlog_seconds - max(
                0.0, restore_lead_seconds - projected_at_seconds
            ))
            if backlog_at_first_file >= maximum_buffer and not continuity_deadline_due:
                blocked_older_waves.append(wave)
                if not (wave.planned_restore_at and wave.planned_restore_at > scheduler_now):
                    record_restore_deferral(
                        wave,
                        f"projected lane stock at first availability is already at the maximum buffer "
                        f"({format_duration(backlog_at_first_file)} >= {format_duration(maximum_buffer)})",
                    )
                continue
            post_release_backlog_seconds = backlog_at_first_file + estimated_wave_seconds
            # Evaluate the safety ceiling after adding the candidate wave.
            # The former pre-addition check could release two large restores
            # in one pass even though their combined temporary stock already
            # exceeded the configured maximum.  One indivisible seed wave is
            # still allowed when the lane is empty, otherwise an oversized
            # first slice could deadlock the pipeline forever.
            oversized_seed = occupied == 0 and backlog_at_first_file < minimum_buffer
            # The maximum is a retention-protection heuristic. It cannot
            # veto the first due restore that would otherwise leave less than
            # the minimum healthy lane stock.  Once that seed is admitted,
            # later same-pass waves still obey the cap; this avoids turning a
            # cluster of overdue calendar entries into an unnecessary burst
            # of temporary copies.
            continuity_override = (
                continuity_deadline_due and backlog_at_first_file < minimum_buffer
            )
            if (post_release_backlog_seconds > maximum_buffer
                    and not oversized_seed and not continuity_override):
                blocked_older_waves.append(wave)
                if not (wave.planned_restore_at and wave.planned_restore_at > scheduler_now):
                    record_restore_deferral(
                        wave,
                        f"adding its projected work would exceed the maximum lane buffer "
                        f"({format_duration(post_release_backlog_seconds)} > {format_duration(maximum_buffer)})",
                    )
                continue
            is_future_restore = bool(wave.planned_restore_at and wave.planned_restore_at > scheduler_now)
            # Size-aware planning may find that a later, smaller wave fits
            # while an earlier indivisible wave exceeds the safety ceiling.
            # Such overtaking is allowed only as a hard anti-idleness action,
            # never merely to top the lane up from its minimum to its target.
            if blocked_older_waves and backlog_at_first_file >= minimum_buffer:
                if dynamic_reforecast_event_due(
                        session, wave.id, scheduler_now, "DYNAMIC_RESTORE_ORDER_HELD"):
                    record_event(
                        session, "DYNAMIC_RESTORE_ORDER_HELD",
                        f"Wave '{wave.name}' was not pulled ahead of older wave(s) "
                        f"{', '.join(str(item.id) for item in blocked_older_waves)}: projected "
                        f"lane stock {format_duration(backlog_at_first_file)} is not below the "
                        f"minimum {format_duration(minimum_buffer)}.",
                        source_id=wave.source_id, wave_id=wave.id,
                    )
                continue
            # A future restore may be pulled forward only while the projected
            # post-release lane remains below its target.  Already-due work
            # is still released, unless the safety ceiling is occupied.
            if (is_future_restore and backlog_at_first_file >= target_buffer
                    and not continuity_deadline_due):
                continue
            exists = session.scalar(select(Task.id).where(
                Task.wave_id == wave.id, Task.kind == "SUBMIT_BATCH_RESTORE",
                Task.state.in_([TaskState.READY, TaskState.RUNNING]),
            ).limit(1))
            if exists is not None:
                continue
            preflight = global_restore_expiry_preflight(
                session, wave, restore_lead_seconds=restore_lead_seconds,
                now=scheduler_now,
            )
            if not preflight["safe"]:
                preflight_reason = (
                    f"global lane ETA {preflight['projected_complete_at'].isoformat()} would reach "
                    f"the candidate expiry {preflight['expiry_at'].isoformat()} (aggregate "
                    f"{preflight['rate_mbps']:.2f} Mbps; {preflight['basis']})"
                )
                if dynamic_reforecast_event_due(
                        session, wave.id, scheduler_now, "DYNAMIC_RESTORE_GLOBAL_EXPIRY_RISK"):
                    record_event(
                        session, "DYNAMIC_RESTORE_GLOBAL_EXPIRY_RISK",
                        f"Restore admission preflight for wave '{wave.name}': {preflight_reason}",
                        source_id=wave.source_id, wave_id=wave.id,
                    )
                # Do not spend a new temporary-copy window merely to increase
                # an already healthy buffer.  When continuity is threatened,
                # submission remains the least-worst action and the durable
                # event above makes the global capacity shortfall explicit.
                if backlog_at_first_file >= minimum_buffer and not continuity_deadline_due:
                    record_restore_deferral(wave, f"global expiry preflight rejected admission: {preflight_reason}")
                    continue
            # Task leases always use wall time. A effective timestamp here would
            # make the real durable queue wait until that future date.
            session.add(Task(wave_id=wave.id, kind="SUBMIT_BATCH_RESTORE", available_at=queue_now))
            if global_restore_capacity > 2:
                record_event(
                    session,
                    "DYNAMIC_RESTORE_CAPACITY_SCALED",
                    f"Raikou released shared restore capacity {global_restore_capacity}/"
                    f"{settings.dynamic_restore_max_slots}; this pipeline may use "
                    f"up to {release_capacity} slot(s): observed lane history indicates "
                    "additional restore overlap is needed to protect transfer continuity.",
                    source_id=wave.source_id,
                    wave_id=wave.id,
                )
            release_reason = (
                f"latest safe submission deadline reached ({continuity_deadline.isoformat()}); "
                "released to protect future continuous-lane availability"
                if continuity_deadline_due else (
                f"projected lane at first availability below minimum buffer ({format_duration(backlog_at_first_file)} < {format_duration(minimum_buffer)})"
                if backlog_at_first_file < minimum_buffer else (
                    f"projected lane at first availability below target buffer ({format_duration(backlog_at_first_file)} < {format_duration(target_buffer)})"
                    if backlog_at_first_file < target_buffer else "planned restore time reached"
                )
                )
            )
            record_event(session, "DYNAMIC_RESTORE_RELEASED",
                         f"Dynamic pipeline run {run.id} released restore for wave '{wave.name}' within local capacity {release_capacity}, shared capacity {global_restore_capacity} and materialized horizon {horizon}; {release_reason}",
                         source_id=wave.source_id, wave_id=wave.id)
            if is_future_restore or blocked_older_waves:
                continuity_basis = (
                    f"projected stock {format_duration(backlog_at_first_file)} was below minimum "
                    f"{format_duration(minimum_buffer)}"
                    if backlog_at_first_file < minimum_buffer else
                    f"projected stock {format_duration(backlog_at_first_file)} was below target "
                    f"{format_duration(target_buffer)}"
                )
                overtaken = (
                    f"; overtook older buffer-blocked wave(s) "
                    f"{', '.join(str(item.id) for item in blocked_older_waves)}"
                    if blocked_older_waves else ""
                )
                record_event(
                    session, "DYNAMIC_RESTORE_EARLY_RELEASED",
                    f"Wave '{wave.name}' was submitted before its planned restore time "
                    f"{wave.planned_restore_at.isoformat() if wave.planned_restore_at else 'unknown'} "
                    f"to protect continuity: {continuity_basis}{overtaken}. The planned "
                    "timestamp remains immutable planning history; AWS submission is observed separately.",
                    source_id=wave.source_id, wave_id=wave.id,
                )
            occupied += 1
            global_slots_available = max(0, global_slots_available - 1)
            if project_id in project_slots_available:
                project_slots_available[project_id] = max(0, project_slots_available[project_id] - 1)
            projected_backlog_seconds = post_release_backlog_seconds
            projected_at_seconds = max(projected_at_seconds, restore_lead_seconds)
            released += 1
        refresh_dynamic_pipeline_run(session, run)
    return released


def repackage_unsubmitted_dynamic_waves(session: Session, settings: RuntimeSettings,
                                        run: DynamicPipelineRun, scheduler_now: datetime) -> int:
    """Repack only future waves after the planner receives new observations.

    A materialized wave is still editable until a Batch restore task exists.
    At that point AWS has not been called and every object is only in the
    local ``WAVE_ASSIGNED`` state, so returning the future slices to
    ``DISCOVERED`` and packing them again is safe, deterministic and fully
    auditable.  Anything submitted to AWS is deliberately excluded.
    """
    source = session.get(Source, run.source_id)
    if source is None or source.archived_at:
        return 0
    waves = list(session.scalars(select(Wave).where(Wave.pipeline_run_id == run.id).order_by(
        Wave.planned_transfer_start_at, Wave.id
    )))
    mutable: list[Wave] = []
    for wave in waves:
        if wave.status != "RESTORE_SCHEDULED":
            continue
        submitted = session.scalar(select(Task.id).where(
            Task.wave_id == wave.id, Task.kind == "SUBMIT_BATCH_RESTORE",
            Task.state.in_([TaskState.READY, TaskState.RUNNING]),
        ).limit(1))
        progressed = session.scalar(select(ObjectRecord.id).where(
            ObjectRecord.wave_id == wave.id,
            ObjectRecord.state != ObjectState.WAVE_ASSIGNED,
        ).limit(1))
        if submitted is None and progressed is None:
            mutable.append(wave)
    if not mutable:
        return 0

    mutable_ids = [wave.id for wave in mutable]
    previous = {
        wave.id: (wave.predicted_transfer_seconds, wave.prediction_samples,
                  tuple(session.scalars(select(ObjectRecord.id).where(
                      ObjectRecord.wave_id == wave.id
                  ).order_by(ObjectRecord.object_key, ObjectRecord.id))),
                  wave.planned_restore_at)
        for wave in mutable
    }
    # The objects are made eligible as one local transaction before selecting
    # the new deterministic slices. No external call is performed here.
    session.execute(update(ObjectRecord).where(ObjectRecord.wave_id.in_(mutable_ids)).values(
        wave_id=None, state=ObjectState.DISCOVERED, planned_transfer_seconds=0
    ))
    session.flush()
    profiles = transfer_history_profiles(session, source.id, settings.multipart_part_size_mib)
    preceding = [wave for wave in waves if wave.id not in set(mutable_ids)]
    changed = 0
    for wave in mutable:
        plan, latest_profiles, planner_settings = next_dynamic_wave_plan(
            session, source.id, run.target_max_bytes, run.target_transfer_seconds,
            run.max_objects, run.selection_prefix, run.selection_storage_class,
        )
        if plan is None:
            # A concurrent discovery/operation should not silently delete a
            # planned wave. Keep it empty and let the next governance cycle
            # resolve it with the durable inventory state.
            continue
        restore_at, transfer_at = dynamic_wave_schedule(
            run, preceding, scheduler_now, settings,
            restore_complete_seconds=int(wave.predicted_restore_complete_seconds or 0) or None,
        )
        prior_duration, prior_samples, prior_ids, prior_restore_at = previous[wave.id]
        prior_restore_reference = prior_restore_at
        scheduler_reference = scheduler_now
        if (prior_restore_reference is not None
                and prior_restore_reference.tzinfo is None
                and scheduler_reference.tzinfo is not None):
            prior_restore_reference = prior_restore_reference.replace(tzinfo=timezone.utc)
        if (prior_restore_reference is not None
                and prior_restore_reference.tzinfo is not None
                and scheduler_reference.tzinfo is None):
            scheduler_reference = scheduler_reference.replace(tzinfo=timezone.utc)
        if prior_restore_reference is not None and prior_restore_reference <= scheduler_reference:
            # Repacking may resize an unsubmitted wave, but it must not make
            # already-earned restore eligibility follow the wall clock.
            restore_at = prior_restore_at
        wave.max_bytes = run.target_max_bytes
        wave.predicted_transfer_seconds = plan["predicted_transfer_seconds"]
        wave.prediction_samples = plan["prediction_samples"]
        wave.planned_restore_at, wave.planned_transfer_start_at = restore_at, transfer_at
        assign_dynamic_wave_objects(session, wave, source.id, run.selection_prefix,
                                    plan, planner_settings, latest_profiles or profiles,
                                    run.selection_storage_class)
        current_ids = tuple(session.scalars(select(ObjectRecord.id).where(
            ObjectRecord.wave_id == wave.id
        ).order_by(ObjectRecord.object_key, ObjectRecord.id)))
        duration_changed = materially_changed_duration(
            prior_duration, wave.predicted_transfer_seconds
        )
        if prior_ids != current_ids or duration_changed:
            changed += 1
            record_event(
                session, "DYNAMIC_WAVE_REPACKED",
                f"Wave '{wave.name}' repacked before AWS submission using updated transfer observations; "
                f"{len(prior_ids)} -> {len(current_ids)} object(s), predicted transfer "
                f"{format_duration(prior_duration)} -> {format_duration(wave.predicted_transfer_seconds)}",
                source_id=source.id, wave_id=wave.id,
            )
        elif prior_duration is not None:
            # Sampling noise may improve confidence without changing the
            # actionable plan. Keep the published duration stable so the
            # downstream calendar and timeline do not oscillate.
            wave.predicted_transfer_seconds = prior_duration
        preceding.append(wave)
    return changed


def observed_transfer_lane_window(session: Session, wave: Wave) -> tuple[datetime | None, datetime | None]:
    """Return the measured shared-lane window for one wave.

    The lane is the operational clock for a continuous pipeline.  Summing
    per-object durations and dividing by a fixed worker floor is not a lane
    measurement: it can turn one saturated link hour into many days whenever
    Raikou scales above the minimum worker count.  Older CONTROL records with
    zero-width object segments are recovered from the durable effective wave
    completion or the logical object duration.
    """
    rows = list(session.execute(
        select(TransferLaneSegment.started_at, TransferLaneSegment.completed_at,
               ObjectRecord.transfer_elapsed_seconds)
        .join(TransferQueueItem, TransferQueueItem.id == TransferLaneSegment.queue_item_id)
        .outerjoin(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
        .where(TransferLaneSegment.wave_id == wave.id)
    ))
    if not rows:
        return None, None
    starts: list[datetime] = []
    ends: list[datetime] = []
    terminal_at = wave.transfer_observed_completed_at
    has_prior_segment_before_terminal = bool(
        terminal_at and any(started_at < terminal_at for started_at, _completed_at, _elapsed in rows)
    )
    for started_at, completed_at, logical_elapsed in rows:
        starts.append(started_at)
        if completed_at and completed_at > started_at:
            ends.append(completed_at)
        elif terminal_at is not None and (terminal_at > started_at or has_prior_segment_before_terminal):
            ends.append(max(started_at, terminal_at))
        elif float(logical_elapsed or 0) > 0:
            ends.append(started_at + timedelta(seconds=float(logical_elapsed)))
        else:
            ends.append(started_at)
    return min(starts), max(ends)


def replan_dynamic_pipeline(session: Session, settings: RuntimeSettings, now: datetime | None = None) -> int:
    """Adapt only unsubmitted dynamic waves to durable observed timings.

    Restore requests, active waves and their audit record are immutable. The
    transfer *forecast* remains mutable: moving it never sends an AWS request
    and is required to keep the serial transfer lane truthful after an
    observed delay.  test execution planning uses source-owned observed milestones,
    never wall-clock timestamps produced by a fast CONTROL transfer.
    """
    changed = 0
    changed_by_source: dict[int, int] = {}
    runs = list(session.scalars(select(DynamicPipelineRun).where(
        DynamicPipelineRun.scheduled_restores.is_(True),
        DynamicPipelineRun.status.not_in(["COMPLETED", "HISTORICAL"]),
    )))
    for run in runs:
        if import_pipeline_run(run):
            continue
        if run.source.migration_project and run.source.migration_project.status == "PAUSED":
            continue
        changes_before_run = changed
        refresh_dynamic_pipeline_run(session, run)
        if run.status == "NEEDS_ATTENTION":
            continue
        scheduler_now = now or source_scheduler_clock(run.source).effective_now
        run_changed = False
        latest_profiles = transfer_history_profiles(session, run.source_id, settings.multipart_part_size_mib)
        # Forecasts must react to a sustained operational slowdown even while
        # the older completed segments still describe a faster historical
        # lane. The autoscaler retains its separate capacity model.
        lane_profile = continuous_lane_forecast_profile(session, run.source_id, settings.max_throughput_mbps)
        # The cursor belongs to the source-wide lane.  Individual waves may
        # overlap on that lane, so their own min/max segment windows must not
        # be appended serially when forecasting the next restore slice.
        source_lane_observed_end = session.scalar(select(func.max(TransferLaneSegment.completed_at)).where(
            TransferLaneSegment.source_id == run.source_id,
            TransferLaneSegment.completed_at.is_not(None),
        ))
        latest_samples = sum(value["samples"] for value in latest_profiles.values())
        # A new completed transfer gives the packing model new evidence. Only
        # then recompose unsubmitted waves; routine scheduler cycles merely
        # adjust their times and do not churn object assignments.
        forecast_model_changed = run.planner_version != CONTINUOUS_LANE_FORECAST_VERSION
        recorded_samples = int(run.historical_samples or 0)
        new_samples = max(0, latest_samples - recorded_samples)
        last_repack_at = session.scalar(select(func.max(Event.created_at)).where(
            Event.source_id == run.source_id,
            Event.kind == "DYNAMIC_WAVE_REPACKED",
        ))
        if last_repack_at is not None and last_repack_at.tzinfo is None:
            last_repack_at = last_repack_at.replace(tzinfo=timezone.utc)
        scheduler_reference = scheduler_now
        if scheduler_reference.tzinfo is None:
            scheduler_reference = scheduler_reference.replace(tzinfo=timezone.utc)
        repack_interval_elapsed = (
            last_repack_at is None
            or (scheduler_reference - last_repack_at).total_seconds()
            >= DYNAMIC_REPACK_MIN_INTERVAL_SECONDS
        )
        refresh_packing_model = (
            forecast_model_changed
            or (
                new_samples >= DYNAMIC_REPACK_MIN_NEW_SAMPLES
                and repack_interval_elapsed
            )
        )
        if refresh_packing_model:
            repacked = repackage_unsubmitted_dynamic_waves(session, settings, run, scheduler_now)
            run.historical_samples = latest_samples
            run.planner_version = CONTINUOUS_LANE_FORECAST_VERSION
            changed += repacked
            run_changed = bool(repacked)
        # Pipeline sequence is the materialization order. Ordering by an old
        # forecast can put a corrupted/past transfer slot before its own
        # restore request and recursively amplify the error.
        waves = list(session.scalars(select(Wave).where(Wave.pipeline_run_id == run.id).order_by(Wave.id)))
        real_restore_requested_at = dict(session.execute(
            select(ObjectRecord.wave_id, func.min(ObjectRecord.restore_requested_at))
            .where(
                ObjectRecord.wave_id.in_([wave.id for wave in waves]),
                ObjectRecord.restore_requested_at.is_not(None),
            )
            .group_by(ObjectRecord.wave_id)
        ).all()) if waves else {}
        # local test backend has one effective restore lane per source.  A mutable horizon
        # wave must not be redrawn as eligible "now" while every restore slot
        # is already occupied: it has not been submitted, but its forecast
        # still needs to wait for the first active restore reference window.
        # Keep this test execution-only so the established real planner remains
        # completely untouched by effective-clock scheduling rules.
        restore_slot_floor: datetime | None = None
        if False:
            active_restore_statuses = {"RESTORE_REQUESTED", "RESTORE_REQUEST_ACCEPTED", "RESTORING"}
            occupied_restore_ends: list[datetime] = []
            for candidate in waves:
                has_submission = session.scalar(select(Task.id).where(
                    Task.wave_id == candidate.id, Task.kind == "SUBMIT_BATCH_RESTORE",
                    Task.state.in_([TaskState.READY, TaskState.RUNNING]),
                ).limit(1)) is not None
                if candidate.status not in active_restore_statuses and not (
                    candidate.status == "RESTORE_SCHEDULED" and has_submission
                ):
                    continue
                restore_started = candidate.restore_observed_at or candidate.planned_restore_at
                if restore_started is None:
                    continue
                restored_at = candidate.last_restore_available_at
                occupied_restore_ends.append(
                    restored_at
                    if restored_at
                    else restore_started + timedelta(
                        seconds=restore_service_window_seconds(candidate.restore_tier)
                    )
                )
            restore_capacity = adaptive_restore_slot_limit(session, run, settings)
            if len(occupied_restore_ends) >= restore_capacity:
                restore_slot_floor = min(occupied_restore_ends)
        cursor: datetime | None = None
        cursor_basis = "initial forecast"
        for wave in waves:
            actual_start, actual_end, elapsed_sum, elapsed_max = session.execute(select(
                func.min(ObjectRecord.transfer_started_at), func.max(ObjectRecord.transferred_at),
                func.sum(ObjectRecord.transfer_elapsed_seconds), func.max(ObjectRecord.transfer_elapsed_seconds),
            ).where(ObjectRecord.wave_id == wave.id)).one()
            planned_start = wave.planned_transfer_start_at or scheduler_now
            # The planner is also exercised against an isolated test execution
            # database in tests and recovery tools. The source itself is the
            # durable authority for whether its timing is effective.
            use_observed_timeline = False
            observed_start = wave.transfer_observed_started_at if use_observed_timeline else None
            observed_end = wave.transfer_observed_completed_at if use_observed_timeline else None
            lane_observed_start, lane_observed_end = observed_transfer_lane_window(session, wave)
            if lane_observed_start and lane_observed_end and lane_observed_end >= lane_observed_start:
                # This wave has already entered the shared lane.  Its own
                # calendar window may overlap another wave by design, hence
                # it is evidence of *when this wave first flowed*, not a
                # serial duration to add to the planning cursor.
                actual_lane_start = lane_observed_start
                shifted = abs((wave.planned_transfer_start_at - actual_lane_start).total_seconds()) if wave.planned_transfer_start_at else float("inf")
                if shifted >= 60:
                    prior_transfer_at = wave.planned_transfer_start_at
                    wave.planned_transfer_start_at = actual_lane_start
                    changed += 1
                    run_changed = True
                    record_event(
                        session,
                        "DYNAMIC_WAVE_REPLANNED",
                        f"Wave '{wave.name}' transfer plan aligned to its first observed lane segment "
                        f"({prior_transfer_at.isoformat() if prior_transfer_at else 'unset'} -> {actual_lane_start.isoformat()}); "
                        "shared lane occupancy is source-wide and is not added per wave",
                        source_id=wave.source_id,
                        wave_id=wave.id,
                    )
                # Once a wave has entered the lane, its persisted forecast is
                # historical planning evidence.  Its observed window advances
                # the shared cursor below, but a current slowdown must never
                # rewrite that wave's former plan. Only waves that have not
                # entered the lane are mutable reforecast candidates.
                cursor = max(cursor or lane_observed_end, source_lane_observed_end or lane_observed_end)
                cursor_basis = "observed source-wide continuous lane"
                continue
            duration_seconds = max(1, int(wave.predicted_transfer_seconds or 1))
            observed_basis = "prediction"
            if lane_observed_start and lane_observed_end and lane_observed_end >= lane_observed_start:
                duration_seconds = max(1, int((lane_observed_end - lane_observed_start).total_seconds()))
                observed_start, observed_end = lane_observed_start, lane_observed_end
                observed_basis = "observed continuous lane segments"
            # Compatibility only: older CONTROL evidence may predate the
            # transfer-lane table entirely.  Once a lane segment exists the
            # branch above is mandatory, because summing object work is not a
            # measurement of a saturated, autoscaled shared lane.
            elif False and elapsed_sum:
                duration_seconds = max(
                    1,
                    math.ceil(max(float(elapsed_max or 0), float(elapsed_sum) / RAIJU_MIN_WORKERS)),
                )
                observed_basis = "legacy logical transfer duration"
            elif observed_start and observed_end and observed_end >= observed_start:
                duration_seconds = max(1, int((observed_end - observed_start).total_seconds()))
                observed_basis = "observed transfer milestones"
            elif actual_start and actual_end and actual_end >= actual_start:
                duration_seconds = max(1, int((actual_end - actual_start).total_seconds()))
                observed_basis = "observed transfer timestamps"
            elif not observed_start and not actual_start:
                # A restore submission is immutable, but its future delivery
                # estimate is not.  Reforecast it from the aggregate lane
                # contract so a former per-object/worker model cannot keep
                # the remaining horizon stranded for days.
                wave_bytes = int(session.scalar(select(func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(
                    ObjectRecord.wave_id == wave.id
                )) or 0)
                duration_seconds = max(1, math.ceil(predicted_continuous_lane_seconds(
                    wave_bytes, 0, settings, lane_profile,
                )))
                if (use_observed_timeline or materially_changed_duration(
                        wave.predicted_transfer_seconds, duration_seconds)):
                    prior_duration = int(wave.predicted_transfer_seconds or 0)
                    wave.predicted_transfer_seconds = duration_seconds
                    wave.prediction_samples = max(int(wave.prediction_samples or 0), int(lane_profile["samples"] or 0))
                    run_changed = True
                    if dynamic_reforecast_event_due(
                            session, wave.id, scheduler_now, "DYNAMIC_WAVE_REFORECAST"):
                        record_event(
                            session, "DYNAMIC_WAVE_REFORECAST",
                            f"Wave '{wave.name}' transfer forecast {format_duration(prior_duration)} -> {format_duration(duration_seconds)} "
                            f"from the {int(lane_profile['effective_mbps'])} Mbps "
                            f"continuous-lane forecast ({lane_profile['basis']})",
                            source_id=wave.source_id, wave_id=wave.id,
                        )
                else:
                    # Hysteresis must govern both persistence and placement.
                    # Using a rejected transient estimate here would still
                    # move the downstream calendar while claiming the durable
                    # forecast was stable.
                    duration_seconds = max(1, int(wave.predicted_transfer_seconds or 1))
                observed_basis = "continuous lane capacity forecast"
            has_batch_task = session.scalar(select(Task.id).where(
                Task.wave_id == wave.id, Task.kind == "SUBMIT_BATCH_RESTORE",
                Task.state.in_([TaskState.READY, TaskState.RUNNING]),
            ).limit(1)) is not None
            # A planned restore has not been sent to AWS.  Its transfer slot
            # therefore cannot be earlier than a new request made now plus
            # the public tier window and the configured safety reserve.  This
            # is deliberately independent of local test backend: the scheduler must be
            # correct against real S3 even when local acceptance is faster.
            restore_lead = restore_submission_lead_seconds(wave, run, settings)
            is_unsubmitted_restore = not has_batch_task and wave.status == "RESTORE_SCHEDULED"
            restore_requested_at = (
                wave.restore_observed_at
                if use_observed_timeline else real_restore_requested_at.get(wave.id)
            )
            # Once a wave begins, its effective timestamp is the
            # authoritative lane position.  For a submitted restore that has
            # not produced an object yet, the only defensible transfer floor
            # is its real request plus the tier service window.  A stale plan
            # must never push that work out by days.
            if observed_start:
                lane_start = observed_start
            elif wave.first_restore_available_at:
                lane_start = wave.first_restore_available_at
            elif restore_requested_at:
                # The public tier reference is deliberately stable.  local test backend
                # timing remains observed evidence, never a completion promise
                # used to place a later restore on the calendar.
                restore_complete_seconds = restore_service_window_seconds(wave.restore_tier)
                lane_start = restore_requested_at + timedelta(
                    seconds=restore_complete_seconds
                )
            elif wave.status == "RESTORE_SCHEDULED" and not has_batch_task:
                # An unsubmitted horizon entry is intentionally mutable. Its
                # former calendar slot is an output of this planner, never an
                # input that can keep the rest of the lane stranded.
                lane_start = scheduler_now
            else:
                lane_start = planned_start
            # A submitted restore is immutable evidence.  A merely planned
            # restore is not: preserving it as a floor recursively pins every
            # later wave in the old calendar (the root cause of distant 48h
            # forecasts such as wave #68).
            restore_floor = restore_requested_at
            if restore_floor is None and has_batch_task:
                restore_floor = wave.planned_restore_at
            if restore_floor:
                lane_start = max(lane_start, restore_floor)
            if is_unsubmitted_restore:
                lane_start = max(
                    lane_start,
                    scheduler_now + timedelta(seconds=restore_lead),
                )
            constrained_by_prior_wave = bool(cursor and cursor > lane_start)
            decision_basis = cursor_basis if constrained_by_prior_wave else observed_basis
            start = max(lane_start, cursor) if cursor else lane_start
            if observed_end:
                cursor = max(start, observed_end)
            elif observed_basis == "legacy logical transfer duration" and actual_end:
                cursor = start + timedelta(seconds=duration_seconds)
            elif actual_end:
                cursor = max(start, actual_end)
            else:
                cursor = start + timedelta(seconds=duration_seconds)
            cursor_basis = observed_basis
            # A transfer forecast can safely be fixed even after its restore
            # was submitted. The restore timestamp itself is immutable once a
            # Batch task exists because changing it would falsify evidence.
            # ``start`` may be constrained by the source-wide transfer cursor
            # so that the lane forecast does not double-count parallel work.
            # It must never, however, reserve the restore lane.  Future
            # restore waves become eligible immediately; the durable restore
            # horizon is solely responsible for holding them while its bounded
            # slots are occupied.  Coupling this timestamp to ``start`` made
            # the board falsely place restores after all transfer work.
            if is_unsubmitted_restore:
                # ``planned_restore_at`` is the durable eligibility forecast,
                # not a second hand that follows wall time while all restore
                # slots are occupied. Once both the old and newly calculated
                # eligibility instants are due, retaining the old value makes
                # routine governance cycles idempotent. The actual submission
                # remains independently recorded by restore_requested_at.
                restore_target = restore_slot_floor or scheduler_now
                prior_eligibility = wave.planned_restore_at
                if (prior_eligibility is not None and prior_eligibility.tzinfo is None
                        and scheduler_now.tzinfo is not None):
                    prior_eligibility = prior_eligibility.replace(tzinfo=timezone.utc)
                # Eligibility is historical planning evidence, not a claim
                # that AWS received a request. Once it becomes due, preserve
                # that instant while the separate projected submission/hold
                # fields explain capacity waiting on the board.
                new_restore_at = (
                    prior_eligibility
                    if prior_eligibility is not None and prior_eligibility <= scheduler_now
                    else restore_target
                )
            else:
                new_restore_at = max(scheduler_now, start - timedelta(seconds=restore_lead))
            # The eligibility shown on the board may be refreshed, but the
            # lane-protection deadline is monotonic: fresh evidence can pull
            # it forward when the lane will drain sooner, never postpone an
            # already-safe AWS submission because of a transient slowdown.
            calculated_deadline = start - timedelta(seconds=restore_lead)
            prior_deadline = wave.restore_submission_deadline_at
            if (prior_deadline is not None and prior_deadline.tzinfo is None
                    and calculated_deadline.tzinfo is not None):
                prior_deadline = prior_deadline.replace(tzinfo=timezone.utc)
            earliest_deadline = (
                calculated_deadline if prior_deadline is None
                else min(prior_deadline, calculated_deadline)
            )
            deadline_advanced = (
                is_unsubmitted_restore and (
                    wave.restore_submission_deadline_at is None
                    or earliest_deadline < prior_deadline
                )
            )
            prior_eligibility_for_history = wave.planned_restore_at
            if (prior_eligibility_for_history is not None
                    and prior_eligibility_for_history.tzinfo is None
                    and scheduler_now.tzinfo is not None):
                prior_eligibility_for_history = prior_eligibility_for_history.replace(
                    tzinfo=timezone.utc
                )
            preserve_overdue_plan = bool(
                is_unsubmitted_restore
                and prior_eligibility_for_history is not None
                and prior_eligibility_for_history <= scheduler_now
                # The first pass over a legacy/invalid overdue row must still
                # repair its impossible transfer projection and materialize
                # the independent deadline. Once that durable deadline
                # exists, both original plan timestamps become historical
                # evidence; current slot waiting is a separate board field.
                and prior_deadline is not None
            )
            persisted_transfer_start = (
                wave.planned_transfer_start_at if preserve_overdue_plan else start
            )
            transfer_schedule_changed = (
                abs((utc_timestamp(wave.planned_transfer_start_at) - utc_timestamp(
                    persisted_transfer_start
                )).total_seconds()) >= 60
                if use_observed_timeline and wave.planned_transfer_start_at else
                materially_changed_schedule(
                    wave.planned_transfer_start_at,
                    persisted_transfer_start,
                    duration_seconds,
                )
            )
            restore_schedule_changed = bool(
                not has_batch_task
                and wave.status == "RESTORE_SCHEDULED"
                and (
                    abs((utc_timestamp(wave.planned_restore_at) - utc_timestamp(
                        new_restore_at
                    )).total_seconds()) >= 60
                    if use_observed_timeline and wave.planned_restore_at else
                    materially_changed_schedule(
                        wave.planned_restore_at,
                        new_restore_at,
                        restore_lead,
                    )
                )
            )
            # Restore-slot and transfer-lane forecasts are independent. A
            # future wave may already have the right transfer start while its
            # restore is still incorrectly drawn at the source origin.
            if transfer_schedule_changed or restore_schedule_changed:
                prior_transfer_at = wave.planned_transfer_start_at
                prior_restore_at = wave.planned_restore_at
                if transfer_schedule_changed:
                    wave.planned_transfer_start_at = persisted_transfer_start
                if (restore_schedule_changed
                        and not has_batch_task
                        and wave.status == "RESTORE_SCHEDULED"):
                    wave.planned_restore_at = new_restore_at
                changed += 1
                run_changed = True
                if dynamic_reforecast_event_due(session, wave.id, scheduler_now):
                    restore_description = (
                        new_restore_at.isoformat()
                        if not has_batch_task and wave.status == "RESTORE_SCHEDULED"
                        else f"unchanged (submitted: {prior_restore_at.isoformat() if prior_restore_at else 'not recorded'})"
                    )
                    record_event(
                        session,
                        "DYNAMIC_WAVE_REPLANNED",
                        f"Wave '{wave.name}' moved from transfer {prior_transfer_at.isoformat() if prior_transfer_at else 'unset'} / restore {prior_restore_at.isoformat() if prior_restore_at else 'unset'} to transfer {start.isoformat()} / restore {restore_description}; basis: {decision_basis}, current duration {format_duration(duration_seconds)}",
                        source_id=wave.source_id,
                        wave_id=wave.id,
                    )
            if deadline_advanced:
                wave.restore_submission_deadline_at = earliest_deadline
                changed += 1
                run_changed = True
                if dynamic_reforecast_event_due(
                        session, wave.id, scheduler_now,
                        "DYNAMIC_RESTORE_DEADLINE_ADVANCED"):
                    record_event(
                        session, "DYNAMIC_RESTORE_DEADLINE_ADVANCED",
                        f"Wave '{wave.name}' latest safe AWS restore submission is "
                        f"{earliest_deadline.isoformat()}; the deadline can only move earlier "
                        "when the continuous-lane forecast contracts.",
                        source_id=wave.source_id, wave_id=wave.id,
                    )
        if run_changed:
            # Keep the semantic version that drives the repackage guard.
            # Reverting it to v2 made every governance cycle treat the model
            # as stale and repeatedly repack/reforecast an unchanged wave.
            run.planner_version = CONTINUOUS_LANE_FORECAST_VERSION
            # Source summaries are intentionally coalesced. The detailed
            # wave evidence above remains available whenever it is material.
            changed_by_source[run.source_id] = (
                changed_by_source.get(run.source_id, 0) + (changed - changes_before_run)
            )
    for source_id, source_changes in changed_by_source.items():
        if dynamic_pipeline_replan_event_due(session, source_id, now or utcnow()):
            record_event(
                session,
                "DYNAMIC_PIPELINE_REPLANNED",
                f"Adapted {source_changes} dynamic wave forecast(s) from observed transfer timings",
                source_id=source_id,
            )
    return changed


@app.get("/api/sources/{source_id}/waves/dynamic-preview")
def preview_dynamic_waves(source_id: int, prefix: str = Query(default="", max_length=1024),
                          restore_days: int = Query(ge=1, le=30),
                          restore_tier: str = Query(default="BULK", pattern="^(BULK|STANDARD)$"),
                          storage_class: str = Query(default="", max_length=64),
                          session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    selected_class = require_discovered_storage_class(session, source_id, storage_class)
    target_transfer_seconds, reserve_seconds = automatic_dynamic_duration_limit(restore_days)
    result = dynamic_wave_plan(session, source_id, DYNAMIC_PLATFORM_MAX_BYTES, target_transfer_seconds,
                               DYNAMIC_PLATFORM_MAX_OBJECTS, prefix, selected_class)
    plans = result["waves"]
    for plan in plans:
        plan["restore_tier"] = restore_tier
    scheduler_now = source_scheduler_clock(source).effective_now
    times = dynamic_schedule_times(
        scheduler_now, plans, result["settings"].dynamic_restore_safety_seconds,
        result["settings"],
    )
    total_predicted_seconds = sum(int(plan["predicted_transfer_seconds"]) for plan in plans)
    historical_waves = sum(1 for plan in plans if plan["prediction_samples"] > 0)
    return {
        "objects": sum(plan["object_count"] for plan in plans), "bytes": sum(plan["bytes"] for plan in plans),
        "estimated_waves": len(plans), "target_transfer_seconds": target_transfer_seconds,
        "automatic_duration_reserve_seconds": reserve_seconds,
        "restore_retention_seconds": restore_days * 24 * 3600,
        "platform_max_bytes": DYNAMIC_PLATFORM_MAX_BYTES,
        "platform_max_objects": DYNAMIC_PLATFORM_MAX_OBJECTS, "profiles": result["profiles"],
        "historical_samples": sum(value["samples"] for value in result["profiles"].values()),
        "forecast": {"pipeline_completion_at": (times[-1][1] + timedelta(seconds=plans[-1]["predicted_transfer_seconds"])) if times else scheduler_now,
                     "total_predicted_transfer_seconds": total_predicted_seconds,
                     "restore_horizon_waves": result["settings"].dynamic_restore_horizon_waves,
                     "historical_waves": historical_waves, "cold_start_waves": len(plans) - historical_waves},
        "waves": [{"objects": plan["object_count"], "bytes": plan["bytes"],
                    "predicted_transfer_seconds": plan["predicted_transfer_seconds"],
                    "prediction_samples": plan["prediction_samples"], "exclusive": plan["exclusive"],
                    "planned_restore_at": times[index][0], "planned_transfer_start_at": times[index][1]}
                  for index, plan in enumerate(plans[:100])],
        "truncated": len(plans) > 100,
    }


@app.post("/api/sources/{source_id}/waves/dynamic", status_code=201)
def create_dynamic_waves(source_id: int, payload: DynamicWaveCreate, session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    require_dynamic_pipeline_rediscovery(session, source)
    require_non_overlapping_source_scope(session, source)
    settings = runtime_settings(session)
    selected_class = require_discovered_storage_class(session, source_id, payload.storage_class)
    target_transfer_seconds, reserve_seconds = automatic_dynamic_duration_limit(payload.restore_days)
    matching_objects, matching_bytes = session.execute(select(
        func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0)
    ).where(*discovered_object_filters(source_id, payload.prefix, selected_class))).one()
    if not matching_objects:
        raise HTTPException(status_code=409, detail="No discovered objects match this dynamic-wave selection")
    run = DynamicPipelineRun(
        source_id=source.id, planner_version="v4-adaptive-horizon",
        status="SCHEDULED",
        target_max_bytes=DYNAMIC_PLATFORM_MAX_BYTES, target_transfer_seconds=target_transfer_seconds,
        max_objects=DYNAMIC_PLATFORM_MAX_OBJECTS, restore_safety_seconds=settings.dynamic_restore_safety_seconds,
        restore_days=payload.restore_days, restore_tier=payload.restore_tier,
        transfer_strategy="AS_OBJECTS_AVAILABLE", scheduled_restores=True,
        selection_prefix=payload.prefix.strip(), selection_storage_class=selected_class,
        discovery_generation=int(source.discovery_generation or 0), next_sequence=1,
        restore_horizon_waves=settings.dynamic_restore_horizon_waves,
        historical_samples=sum(value["samples"] for value in transfer_history_profiles(
            session, source.id, settings.multipart_part_size_mib
        ).values()),
    )
    session.add(run); session.flush()
    record_event(session, "DYNAMIC_PIPELINE_STARTED",
                 f"Dynamic pipeline run {run.id} scheduled with horizon {run.restore_horizon_waves} for {matching_objects} object(s) / {matching_bytes} byte(s). The controller will materialize the initial waves asynchronously.",
                 source_id=source.id)
    session.commit()
    # Packing and assigning an initial horizon can touch hundreds of
    # thousands of inventory rows.  It must run in the controller loop, not
    # in the browser request: otherwise a large discovery leaves the UI in a
    # misleading "creating" state for minutes and risks a reverse-proxy
    # timeout.  The durable run is enough for the controller to pick it up
    # on its next cycle.
    return {"waves": 0, "objects": matching_objects,
            "bytes": matching_bytes, "scheduled_restores": True,
            "historical_samples": run.historical_samples, "pipeline_run_id": run.id,
            "names": [], "materialization": "SCHEDULED"}


@app.get("/api/sources/{source_id}/waves")
def list_waves(source_id: int, session: Session = Depends(get_session),
               request: FastAPIRequest = None, response: Response = None) -> list[dict] | None:
    source_or_404(session, source_id)
    executed_wave_ids = set(session.scalars(
        select(Task.wave_id).join(Wave).where(Wave.source_id == source_id, Task.attempts > 0)
    ))
    progressed_wave_ids = set(session.scalars(
        select(ObjectRecord.wave_id).where(ObjectRecord.source_id == source_id, ObjectRecord.wave_id.is_not(None),
                                            ObjectRecord.state != ObjectState.WAVE_ASSIGNED)
    ))
    # A continuous dispatcher is source-scoped; queue ownership identifies
    # the wave whose bytes are actually being transferred.
    transferring_wave_ids = set(session.scalars(
        select(TransferQueueItem.wave_id).where(
            TransferQueueItem.source_id == source_id,
            TransferQueueItem.state == TransferQueueState.LEASED,
        )
    ))
    ready_transfer_wave_ids = set(session.scalars(
        select(TransferQueueItem.wave_id).where(
            TransferQueueItem.source_id == source_id,
            TransferQueueItem.state.in_([
                TransferQueueState.AVAILABLE, TransferQueueState.READY,
                TransferQueueState.MULTIPART_RESUME, TransferQueueState.RETRY_WAIT,
            ]),
        )
    ))
    verification_wave_ids = set(session.scalars(select(Task.wave_id).join(Wave).where(
        Wave.source_id == source_id,
        Task.kind == "VERIFY_WAVE",
        Task.state.in_([TaskState.READY, TaskState.RUNNING]),
    )))
    rows = list(session.execute(
        select(Wave, func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
               func.min(ObjectRecord.transfer_started_at), func.max(ObjectRecord.transferred_at))
        .outerjoin(ObjectRecord, ObjectRecord.wave_id == Wave.id)
        .where(Wave.source_id == source_id)
        .group_by(Wave.id)
        .order_by(Wave.id)
    ))
    wave_ids = [wave.id for wave, *_ in rows]
    timing_by_wave = {
        wave_id: {
            "requested_at": requested_at,
            "first_available_at": first_available_at,
            "last_available_at": last_available_at,
            "earliest_expiry_at": earliest_expiry_at,
            "restore_elapsed_seconds": max(0, int((last_available_at - requested_at).total_seconds()))
            if requested_at and last_available_at else None,
        }
        for wave_id, requested_at, first_available_at, last_available_at, earliest_expiry_at in session.execute(
            select(
                ObjectRecord.wave_id,
                func.min(ObjectRecord.restore_requested_at),
                func.min(ObjectRecord.restored_at),
                func.max(ObjectRecord.restored_at),
                func.min(ObjectRecord.restore_expires_at),
            )
            .where(ObjectRecord.wave_id.in_(wave_ids), ObjectRecord.restore_requested_at.is_not(None))
            .group_by(ObjectRecord.wave_id)
        )
    } if wave_ids else {}
    restore_calibration_samples = {
        tier: observed_restore_forecast_seconds(session, source_id, tier)[2]
        for tier in {str(wave.restore_tier or "STANDARD").upper() for wave, *_rest in rows}
    }

    def restore_first_forecast_error_seconds(wave: Wave) -> int | None:
        timing = timing_by_wave.get(wave.id, {})
        requested = _completion_timestamp(timing.get("requested_at"))
        first = _completion_timestamp(timing.get("first_available_at"))
        predicted = int(wave.predicted_restore_first_seconds or 0)
        if not requested or not first or predicted <= 0:
            return None
        return int((first - requested).total_seconds()) - predicted

    def displayed_status(wave: Wave) -> str:
        # A task lease is the source of truth while a worker owns the wave.
        # This also heals UI state left behind by a controlled worker restart:
        # a re-queued transfer must be RESTORED, never READY_FOR_RESTORE.
        # Partial release is deliberately dual-state: RESTORING remains the
        # primary lifecycle state while ``is_transferring`` renders the live
        # Raiju lane as a secondary tag in the interface.
        if wave.id in verification_wave_ids:
            return "VERIFICATION_QUEUED"
        if wave.id in transferring_wave_ids and wave.status != "RESTORING":
            return "TRANSFERRING"
        if wave.id in ready_transfer_wave_ids and wave.status in {"READY_FOR_RESTORE", "RESTORED", "TRANSFERRING"}:
            return "RESTORED"
        return wave.status

    payload = [{"id": wave.id, "name": wave.name,
             "status": displayed_status(wave),
             "restore_tier": wave.restore_tier,
             "restore_days": wave.restore_days, "objects": count, "bytes": size, "batch_job_id": wave.batch_job_id,
             "planner_mode": wave.planner_mode, "predicted_transfer_seconds": wave.predicted_transfer_seconds,
             "predicted_transfer_service_seconds": wave.predicted_transfer_seconds,
             "transfer_forecast_basis": "EXCLUSIVE_LANE_SERVICE",
             "prediction_samples": wave.prediction_samples, "planned_restore_at": wave.planned_restore_at,
             "restore_forecast_samples": restore_calibration_samples.get(
                 str(wave.restore_tier or "STANDARD").upper(), 0
             ),
             "restore_first_forecast_error_seconds": restore_first_forecast_error_seconds(wave),
             "restore_submission_deadline_at": wave.restore_submission_deadline_at,
             "planned_transfer_start_at": wave.planned_transfer_start_at,
             "restore_timing": timing_by_wave.get(wave.id, {}),
             "transfer_duration_seconds": int((finished - started).total_seconds()) if started and finished and displayed_status(wave) in {"COMPLETED", "TRANSFERRED", "VERIFIED"} else None,
             "transfer_calendar_elapsed_seconds": int((finished - started).total_seconds()) if started and finished else None,
             "last_poll_at": wave.last_poll_at,
             "can_delete": wave.id not in executed_wave_ids and wave.id not in progressed_wave_ids,
             "is_transferring": wave.id in transferring_wave_ids}
            for wave, count, size, started, finished in rows]
    return conditional_json_payload(payload, request, response)


@app.get("/api/migration-projects/{project_id}/waves")
def list_project_waves(project_id: int, source_id: int | None = Query(default=None, ge=1),
                       session: Session = Depends(get_session)) -> dict:
    """Aggregate project waves without changing their source ownership."""
    project = migration_project_or_404(session, project_id)
    # Direct internal/test callers receive FastAPI's Query placeholder when
    # omitting this argument; requests receive an int or None.
    source_id = source_id if isinstance(source_id, int) else None
    source_query = select(Source).where(Source.migration_project_id == project.id)
    if source_id is not None:
        source_query = source_query.where(Source.id == source_id)
    sources = list(session.scalars(source_query.order_by(Source.name, Source.id)))
    if source_id is not None and not sources:
        raise HTTPException(status_code=404, detail="Source does not belong to this migration project")
    waves = []
    for source in sources:
        for wave in list_waves(source.id, session):
            waves.append({"source_id": source.id, "source_name": source.name, **wave})
    waves.sort(key=lambda item: (item["source_name"].lower(), int(item["id"])))
    sources_with_waves = [source for source in sources if any(
        int(wave["source_id"]) == source.id for wave in waves
    )]
    return {
        "project_id": project.id, "project_name": project.name,
        "sources": [{"id": source.id, "name": source.name} for source in sources_with_waves],
        "waves": waves,
        "transfer_drain": {
            "requested": bool(project.continuous_transfer_drain_requested),
            "requested_at": project.continuous_transfer_drain_requested_at,
            "completed_at": project.continuous_transfer_drain_completed_at,
            # The project screen must show the effective admission state.  A
            # global drain supersedes this project's own switch, so the UI can
            # offer the operator the correct (global) resume action.
            "blocked_by_global": bool(runtime_settings(session).continuous_transfer_drain_requested),
        },
    }


@app.delete("/api/waves/{wave_id}")
def delete_wave(wave_id: int, session: Session = Depends(get_session)) -> dict:
    wave = wave_or_404(session, wave_id)
    executed = session.scalar(select(Task.id).where(Task.wave_id == wave.id, Task.attempts > 0))
    progressed = session.scalar(select(ObjectRecord.id).where(
        ObjectRecord.wave_id == wave.id, ObjectRecord.state != ObjectState.WAVE_ASSIGNED
    ))
    if executed or progressed:
        raise HTTPException(status_code=409, detail="A wave with started restore, polling, transfer, or verification cannot be deleted")
    objects = list(session.scalars(select(ObjectRecord).where(ObjectRecord.wave_id == wave.id).with_for_update()))
    for obj in objects:
        obj.wave_id = None
        obj.state = ObjectState.DISCOVERED
    session.query(Event).filter(Event.wave_id == wave.id).delete(synchronize_session=False)
    session.query(Task).filter(Task.wave_id == wave.id).delete(synchronize_session=False)
    session.query(TransferQueueItem).filter(TransferQueueItem.wave_id == wave.id).delete(synchronize_session=False)
    source_id, name = wave.source_id, wave.name
    session.delete(wave)
    record_event(session, "WAVE_DELETED", f"Unexecuted wave '{name}' deleted; {len(objects)} object(s) returned to discovery", source_id=source_id)
    session.commit()
    return {"wave_id": wave_id, "objects_returned": len(objects)}


@app.get("/api/waves/{wave_id}/objects")
def wave_objects(wave_id: int, limit: int = 100, offset: int = 0, session: Session = Depends(get_session)) -> dict:
    wave_or_404(session, wave_id)
    limit = min(max(limit, 1), 1000)
    total = session.scalar(select(func.count(ObjectRecord.id)).where(ObjectRecord.wave_id == wave_id)) or 0
    rows = session.scalars(
        select(ObjectRecord).where(ObjectRecord.wave_id == wave_id).order_by(ObjectRecord.object_key).offset(offset).limit(limit)
    )
    return {"items": [{"id": obj.id, "key": obj.object_key, "size_bytes": obj.size_bytes,
                        "state": obj.state, "etag": obj.etag, "storage_class": obj.storage_class}
                      for obj in rows], "total": total, "limit": limit, "offset": offset}


@app.get("/api/waves/{wave_id}/manifest.csv")
def wave_manifest(wave_id: int, session: Session = Depends(get_session)) -> StreamingResponse:
    wave = session.get(Wave, wave_id)
    if not wave:
        raise HTTPException(status_code=404, detail="Wave not found")
    source = wave.source
    content = io.StringIO()
    writer = csv.writer(content, lineterminator="\n")
    for obj in session.scalars(select(ObjectRecord).where(ObjectRecord.wave_id == wave_id).order_by(ObjectRecord.object_key)):
        # S3 Batch Operations manifests require URL-encoded object keys. The
        # AWS adapter uploads this immutable text unchanged when credentials exist.
        from urllib.parse import quote
        row = [source.s3_bucket, quote(obj.object_key, safe="/")]
        if obj.version_id:
            row.append(obj.version_id)
        writer.writerow(row)
    filename = f"wave-{wave_id}-manifest.csv"
    return StreamingResponse(iter([content.getvalue()]), media_type="text/csv", headers={"Content-Disposition": f'attachment; filename="{filename}"'})


@app.get("/api/waves/{wave_id}/report")
def wave_report(wave_id: int, session: Session = Depends(get_session)) -> dict:
    wave = wave_or_404(session, wave_id)
    by_state = dict(session.execute(
        select(ObjectRecord.state, func.count(ObjectRecord.id))
        .where(ObjectRecord.wave_id == wave_id)
        .group_by(ObjectRecord.state)
    ).all())
    total_objects, total_bytes = session.execute(select(func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(ObjectRecord.wave_id == wave_id)).one()
    archive_objects, archive_bytes = session.execute(select(
        func.count(ObjectRecord.id),
        func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
    ).where(
        ObjectRecord.wave_id == wave_id,
        archive_object_filter(),
    )).one()
    integrity_verified, integrity_failed = session.execute(
        select(
            func.coalesce(func.sum(case((ObjectRecord.integrity_verified_at.is_not(None), 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.integrity_error.is_not(None), 1), else_=0)), 0),
        ).where(ObjectRecord.wave_id == wave_id)
    ).one()
    attempts = list(session.scalars(select(RestoreAttempt).where(RestoreAttempt.wave_id == wave_id).order_by(RestoreAttempt.id.desc())))
    # Relationships have no implicit SQL order. Fetch the durable task
    # history explicitly so reports always tell the execution story in order.
    tasks = list(session.scalars(select(Task).where(Task.wave_id == wave_id).order_by(Task.id)))
    latest_poll = session.scalar(
        select(Task).where(Task.wave_id == wave_id, Task.kind == "POLL_RESTORE").order_by(Task.id.desc())
    )
    lane_segment_count, lane_segment_bytes = session.execute(select(
        func.count(TransferLaneSegment.id),
        func.coalesce(func.sum(TransferLaneSegment.bytes_transferred), 0),
    ).where(TransferLaneSegment.wave_id == wave_id)).one()
    dispatch_batch_count = session.scalar(select(func.count(TransferDispatchBatch.id)).where(
        TransferDispatchBatch.wave_id == wave_id
    )) or 0
    # Query the most recent window first, then restore chronological order for
    # the report.  This preserves useful diagnostics without materializing the
    # complete immutable history on every page load.
    lane_segments = list(reversed(list(session.scalars(select(TransferLaneSegment).where(
        TransferLaneSegment.wave_id == wave_id
    ).order_by(TransferLaneSegment.started_at.desc(), TransferLaneSegment.id.desc())
     .limit(WAVE_REPORT_LANE_HISTORY_PAGE_SIZE)))))
    dispatch_batches = list(reversed(list(session.scalars(select(TransferDispatchBatch).where(
        TransferDispatchBatch.wave_id == wave_id
    ).order_by(TransferDispatchBatch.started_at.desc(), TransferDispatchBatch.id.desc())
     .limit(WAVE_REPORT_LANE_HISTORY_PAGE_SIZE)))))
    transfer_started_at, transfer_completed_at, transferred_files, transferred_bytes, failed_objects = session.execute(
        select(
            func.min(ObjectRecord.transfer_started_at),
            func.max(ObjectRecord.transferred_at),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]), 1), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state.in_([ObjectState.TRANSFERRED, ObjectState.VERIFIED]), ObjectRecord.size_bytes), else_=0)), 0),
            func.coalesce(func.sum(case((ObjectRecord.state == ObjectState.FAILED, 1), else_=0)), 0),
        ).where(ObjectRecord.wave_id == wave_id)
    ).one()
    now = utcnow()
    worker_effort_seconds = int(session.scalar(select(
        func.coalesce(func.sum(ObjectRecord.transfer_elapsed_seconds), 0)
    ).where(ObjectRecord.wave_id == wave_id)) or 0)
    transfer_time_basis = "WALL_CLOCK"
    # local test backend finishes logical payload operations quickly in wall-clock time.
    # The durable wave milestones and lane segments are the only truthful
    # calendar for a migration.  Never compare physical object
    # timestamps with restore timestamps from the effective clock.
    transfer_elapsed_seconds = max(0, int(((transfer_completed_at or now) - transfer_started_at).total_seconds())) if transfer_started_at else None
    failed_tasks = sum(1 for task in tasks if task.state == TaskState.FAILED)
    timing = restore_timing(session, wave_id)
    attempt_diagnostics = {
        attempt.id: restore_result_diagnostics(session, attempt.id) if attempt.report_manifest_key else None
        for attempt in attempts
    }
    latest_attempt = attempts[0] if attempts else None
    restore_diagnosis = attempt_diagnostics.get(latest_attempt.id) if latest_attempt else None
    if latest_attempt and restore_diagnosis is None and latest_attempt.failure_summary:
        restore_diagnosis = {
            "action_required": True,
            "summary": latest_attempt.failure_summary,
            "recommended_action": "Import the AWS completion report before deciding whether a new restore submission is required.",
            "reasons": [],
            "raw_succeeded": int(latest_attempt.succeeded_objects or 0),
            "accepted_equivalent": 0,
            "effective_accepted": int(latest_attempt.succeeded_objects or 0),
            "unexpected_failed": int(latest_attempt.failed_objects or 0),
            "pending_evidence": 0,
        }
    if restore_diagnosis is not None:
        restore_diagnosis["can_retry_evidence"] = bool(
            wave.batch_job_id and latest_attempt and not latest_attempt.report_manifest_key
            and not session.scalar(select(Task.id).where(
                Task.wave_id == wave.id, Task.state.in_([TaskState.READY, TaskState.RUNNING])
            ))
        )
    # A completed restore can still become unavailable before the copy worker
    # consumes it (for example after its temporary restore window expires).
    # In that case the old Batch completion evidence remains useful history,
    # but it must not be presented as the current restore diagnosis.  The
    # operator needs an unambiguous reason for the required, potentially
    # billable, new restore approval.
    if wave.restore_reapproval_required:
        reapproval_count, reapproval_bytes = session.execute(select(
            func.count(TransferQueueItem.id),
            func.coalesce(func.sum(TransferQueueItem.size_bytes), 0),
        ).where(
            TransferQueueItem.wave_id == wave.id,
            TransferQueueItem.state == TransferQueueState.REAPPROVAL_REQUIRED,
        )).one()
        restore_diagnosis = {
            "action_required": True,
            "summary": "The previously restored copy is no longer available for transfer",
            "recommended_action": "Review the wave report and explicitly approve a new restore before reprocessing. A new restore may incur AWS charges.",
            "reasons": [{
                "code": "RESTORE_REAPPROVAL_REQUIRED",
                "http_status": None,
                "message": wave.restore_reapproval_reason or "A restored object is no longer available.",
                "count": int(reapproval_count or 0),
                "sample_keys": [],
            }],
            "raw_succeeded": int(latest_attempt.succeeded_objects or 0) if latest_attempt else 0,
            "accepted_equivalent": 0,
            "effective_accepted": 0,
            "unexpected_failed": 0,
            "pending_evidence": 0,
            "can_retry_evidence": bool(
                wave.batch_job_id
                and reapproval_count
                and not session.scalar(select(Task.id).where(
                    Task.wave_id == wave.id,
                    Task.kind.in_(["SUBMIT_BATCH_RESTORE", "POLL_RESTORE"]),
                    Task.state.in_([TaskState.READY, TaskState.RUNNING]),
                ))
            ),
        }
    transfer_failure_groups: dict[str, dict] = {}
    failed_queue_items = session.scalars(select(TransferQueueItem).where(
        TransferQueueItem.wave_id == wave.id,
        TransferQueueItem.state == TransferQueueState.FAILED,
    ).order_by(TransferQueueItem.id.desc()).limit(1000)).all()
    for item in failed_queue_items:
        try:
            details = json.loads(item.priority_details_json or "{}")
        except (TypeError, ValueError):
            details = {}
        evidence = details.get("last_transfer_error") if isinstance(details, dict) else None
        if not isinstance(evidence, dict):
            evidence = {"message": item.decision_reason or "Permanent transfer failure"}
        signature = json.dumps(evidence, sort_keys=True, default=str)
        group = transfer_failure_groups.setdefault(signature, {
            "evidence": evidence, "objects": 0, "sample_queue_item_ids": [],
        })
        group["objects"] += 1
        if len(group["sample_queue_item_ids"]) < 5:
            group["sample_queue_item_ids"].append(item.id)
    return {"wave_id": wave_id, "status": wave.status, "objects": total_objects, "bytes": total_bytes, "object_states": by_state,
            "restore_requirement": {
                "required": bool(archive_objects),
                "archive_objects": int(archive_objects or 0),
                "archive_bytes": int(archive_bytes or 0),
            },
            "summary": {"transfer_elapsed_seconds": transfer_elapsed_seconds,
                        "transfer_time_basis": transfer_time_basis,
                        "transfer_started_at": transfer_started_at,
                        "transfer_completed_at": transfer_completed_at,
                        "worker_effort_seconds": worker_effort_seconds,
                        "transfer_started_at": transfer_started_at, "transfer_completed_at": transfer_completed_at,
                        "transferred_files": int(transferred_files or 0), "transferred_bytes": int(transferred_bytes or 0),
                        "failed_objects": int(failed_objects or 0), "failed_tasks": failed_tasks,
                        "failures_or_errors": int(failed_objects or 0) + failed_tasks},
            "batch": {"job_id": wave.batch_job_id, "status": wave.batch_job_status, "manifest_key": wave.manifest_key, "last_poll_at": wave.last_poll_at, "poll_count": wave.poll_count},
            "restore_reapproval": {
                "required": bool(wave.restore_reapproval_required),
                "reason": wave.restore_reapproval_reason,
                "detected_at": wave.restore_reapproval_detected_at,
                "affected_objects": int(reapproval_count or 0) if wave.restore_reapproval_required else 0,
                "affected_bytes": int(reapproval_bytes or 0) if wave.restore_reapproval_required else 0,
            },
            "restore_diagnosis": restore_diagnosis,
            "restore_attempts": [{"id": attempt.id, "job_id": attempt.job_id, "region": attempt.aws_region, "status": attempt.job_status,
                                  "expected": attempt.expected_objects, "succeeded": attempt.succeeded_objects, "failed": attempt.failed_objects,
                                  "manifest_key": attempt.manifest_key, "report_manifest_key": attempt.report_manifest_key,
                                  "submission": "AWS_ACCEPTED" if attempt.job_id else "NOT_SUBMITTED",
                                  "completion_evidence": "PUBLISHED" if attempt.report_manifest_key else "PENDING",
                                  "request_metrics": {"describe_requests": int(attempt.batch_describe_requests or 0),
                                                      "completion_report_list_requests": int(attempt.completion_report_list_requests or 0),
                                                      "completion_report_get_requests": int(attempt.completion_report_get_requests or 0)},
                                  "diagnosis": attempt_diagnostics.get(attempt.id),
                                  "failure_summary": attempt.failure_summary,
                                  "created_at": attempt.created_at, "completed_at": attempt.completed_at}
                                 for attempt in attempts],
            "restore_timing": timing,
            "polling": {"state": latest_poll.state if latest_poll else None, "error": latest_poll.error if latest_poll else None,
                        "method": "HeadObject (pending wave objects)",
                        "head_requests": int(wave.availability_head_requests or 0),
                        "elapsed_seconds": round(float(wave.availability_poll_elapsed_seconds or 0), 2),
                        "throttle_retries": int(wave.availability_throttle_retries or 0),
                        "last_checked_objects": int(wave.last_availability_poll_objects or 0),
                        "last_elapsed_seconds": round(float(wave.last_availability_poll_seconds or 0), 2)},
            "batch_evidence_polling": {"describe_requests": int(sum(attempt.batch_describe_requests or 0 for attempt in attempts)),
                                       "completion_report_list_requests": int(sum(attempt.completion_report_list_requests or 0 for attempt in attempts)),
                                       "completion_report_get_requests": int(sum(attempt.completion_report_get_requests or 0 for attempt in attempts))},
            "integrity": {"verified": integrity_verified, "failed": integrity_failed, "pending": total_objects - integrity_verified - integrity_failed},
            "transfer_failure_evidence": list(transfer_failure_groups.values()),
            "continuous_lane": {
                "dispatch_batches": [{
                    "id": batch.id, "state": batch.state,
                    "priority_band": batch.priority_band,
                    "priority_score": int(batch.priority_score or 0),
                    "object_limit": int(batch.object_limit or 0),
                    "byte_limit": int(batch.byte_limit or 0),
                    "object_count": int(batch.object_count or 0),
                    "bytes_planned": int(batch.bytes_planned or 0),
                    "worker_target": int(batch.worker_target or 0),
                    "reason": batch.reason, "preempted_batch_id": batch.preempted_batch_id,
                    "started_at": batch.started_at, "completed_at": batch.completed_at,
                } for batch in dispatch_batches],
                "segments": [{
                    "id": segment.id, "worker_slot": segment.worker_slot,
                    "started_at": segment.started_at, "completed_at": segment.completed_at,
                    "bytes_transferred": int(segment.bytes_transferred or 0),
                    "object_count": int(segment.object_count or 0),
                    "entry_reason": segment.entry_reason, "exit_reason": segment.exit_reason,
                    "nearest_expiry_at": segment.nearest_expiry_at,
                } for segment in lane_segments],
                "dispatches": int(lane_segment_count or 0),
                "bytes_transferred": int(lane_segment_bytes or 0),
                "segments_returned": len(lane_segments),
                "segments_truncated": int(lane_segment_count or 0) > len(lane_segments),
                "dispatch_batches_returned": len(dispatch_batches),
                "dispatch_batches_truncated": int(dispatch_batch_count or 0) > len(dispatch_batches),
            },
            "tasks": [{"id": t.id, "kind": t.kind, "state": t.state, "attempts": t.attempts, "error": t.error} for t in tasks]}


@app.get("/api/waves/{wave_id}/cost-estimate")
def get_wave_cost_estimate(wave_id: int, session: Session = Depends(get_session)) -> dict:
    if not runtime_settings(session).cost_estimation_enabled:
        raise HTTPException(status_code=409, detail="Cost estimation is disabled in operational settings")
    return wave_cost_estimate(session, wave_or_404(session, wave_id))


@app.get("/api/sources/{source_id}/cost-estimate")
def get_source_cost_estimate(source_id: int, session: Session = Depends(get_session)) -> dict:
    if not runtime_settings(session).cost_estimation_enabled:
        raise HTTPException(status_code=409, detail="Cost estimation is disabled in operational settings")
    source = source_or_404(session, source_id)
    waves = list(session.scalars(select(Wave).where(Wave.source_id == source.id).order_by(Wave.id)))
    estimates = [wave_cost_estimate(session, wave) for wave in waves]
    unassigned_objects, unassigned_bytes = session.execute(select(func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(ObjectRecord.source_id == source.id, ObjectRecord.wave_id.is_(None))).one()
    def total(key: str):
        values = [item["totals"][key] for item in estimates]
        return round(sum(values), 6) if values and all(value is not None for value in values) else None
    observed_values = [item["observed_temporary_restore"] for item in estimates]
    observed_costs = [item["cost"] for item in observed_values]
    return {"source_id": source.id, "source_name": source.name, "connection_label": source.aws_connection.label if source.aws_connection else None,
            "currency": estimates[0]["currency"] if estimates else "USD",
            "waves": len(estimates), "estimated_objects": sum(item["quantities"]["objects"] for item in estimates),
            "unassigned_objects": unassigned_objects, "unassigned_bytes": unassigned_bytes,
            "complete": bool(estimates) and not unassigned_objects and all(item["complete"] for item in estimates),
            "totals": {"one_time": total("one_time"), "recurring_monthly": total("recurring_monthly"), "optional_deep_audit": total("optional_deep_audit")},
            "observed_temporary_restore": {
                "objects": sum(int(item["objects"] or 0) for item in observed_values),
                "in_progress_objects": sum(int(item["in_progress_objects"] or 0) for item in observed_values),
                "gib_months": round(sum(float(item["gib_months"] or 0) for item in observed_values), 9),
                "cost": round(sum(float(value) for value in observed_costs), 6) if observed_costs and all(value is not None for value in observed_costs) else None,
                "complete": bool(observed_values) and all(item["complete"] for item in observed_values),
            },
            "total_completeness": {key: bool(estimates) and all(item["total_completeness"][key] for item in estimates)
                                   for key in ("one_time", "recurring_monthly", "optional_deep_audit")},
            "wave_estimates": [{"wave_id": item["wave_id"], "one_time": item["totals"]["one_time"], "complete": item["complete"]} for item in estimates]}


@app.get("/api/waves/{wave_id}/deep-audit-preview")
def deep_audit_preview(wave_id: int, session: Session = Depends(get_session)) -> dict:
    wave = wave_or_404(session, wave_id)
    require_deep_audit_content_access(wave.source)
    if wave.status not in {"COMPLETED", "TRANSFERRED", "TRANSFERRED_WITH_ERRORS", "VERIFICATION_FAILED"}:
        raise HTTPException(status_code=409, detail="Integrity verification can only be requested after transfer completes")
    objects, total_bytes, multipart_evidence_objects = session.execute(select(
        func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
        func.coalesce(func.sum(case((ObjectRecord.checksum_algorithm == "SHA256_MULTIPART_PARTS", 1), else_=0)), 0),
    ).where(ObjectRecord.wave_id == wave.id)).one()
    throughput_mbps = runtime_settings(session).max_throughput_mbps
    denominator = max(1, throughput_mbps * 1_000_000)
    minimum_seconds = max(1, (int(total_bytes) * 8 + denominator - 1) // denominator) if total_bytes else 0
    return {"wave_id": wave.id, "wave_name": wave.name, "source_name": wave.source.name,
            "objects": int(objects), "bytes": int(total_bytes), "multipart_evidence_objects": int(multipart_evidence_objects), "throughput_mbps": throughput_mbps,
            "minimum_seconds": minimum_seconds}


def source_deep_audit_candidates(session: Session, source: Source) -> list[Wave]:
    """Completed waves that can safely enter Raikou's serial audit queue."""
    eligible_statuses = {"COMPLETED", "TRANSFERRED", "TRANSFERRED_WITH_ERRORS", "VERIFICATION_FAILED"}
    queued_ids = set(session.scalars(select(Task.wave_id).where(
        Task.kind == "VERIFY_WAVE", Task.state.in_([TaskState.READY, TaskState.RUNNING, TaskState.PAUSED])
    )))
    return [wave for wave in session.scalars(select(Wave).where(
        Wave.source_id == source.id, Wave.status.in_(eligible_statuses)
    ).order_by(Wave.id)) if wave.id not in queued_ids]


def require_deep_audit_content_access(source: Source) -> None:
    """A CONTROL test execution has no replayable bytes for a SHA-256 reread."""
@app.get("/api/sources/{source_id}/deep-audit-preview")
def source_deep_audit_preview(source_id: int, session: Session = Depends(get_session)) -> dict:
    source = source_or_404(session, source_id)
    require_deep_audit_content_access(source)
    waves = source_deep_audit_candidates(session, source)
    wave_ids = [wave.id for wave in waves]
    objects, total_bytes = session.execute(select(
        func.count(ObjectRecord.id), func.coalesce(func.sum(ObjectRecord.size_bytes), 0)
    ).where(ObjectRecord.wave_id.in_(wave_ids))).one() if wave_ids else (0, 0)
    throughput_mbps = runtime_settings(session).max_throughput_mbps
    minimum_seconds = max(1, (int(total_bytes) * 8 + throughput_mbps * 1_000_000 - 1) // (throughput_mbps * 1_000_000)) if total_bytes else 0
    return {"source_id": source.id, "source_name": source.name, "waves": len(waves),
            "wave_names": [wave.name for wave in waves], "objects": int(objects), "bytes": int(total_bytes),
            "throughput_mbps": throughput_mbps, "minimum_seconds": minimum_seconds}


@app.post("/api/sources/{source_id}/deep-audit")
def start_source_deep_audit(source_id: int, payload: DeepAuditStart,
                            session: Session = Depends(get_session)) -> dict:
    if not payload.confirmed:
        raise HTTPException(status_code=422, detail="Explicit deep-audit confirmation is required")
    source = source_or_404(session, source_id)
    require_deep_audit_content_access(source)
    waves = source_deep_audit_candidates(session, source)
    if not waves:
        raise HTTPException(status_code=409, detail="No completed waves are eligible for a deep audit")
    # Raikou owns governance work as a single worker. Tasks are created in
    # stable wave order, so it processes this source audit sequentially.
    for wave in waves:
        wave.status = "VERIFICATION_QUEUED"
        session.add(Task(wave_id=wave.id, kind="VERIFY_WAVE"))
        record_event(session, "SOURCE_DEEP_AUDIT_QUEUED",
                     f"Source deep SHA-256 audit queued in serial order for wave '{wave.name}'",
                     source_id=source.id, wave_id=wave.id)
    session.commit()
    return {"source_id": source.id, "waves": len(waves), "wave_ids": [wave.id for wave in waves],
            "message": "Source deep audit queued sequentially"}


@app.post("/api/waves/{wave_id}/verify")
def verify_wave(wave_id: int, payload: DeepAuditStart, session: Session = Depends(get_session)) -> dict:
    """Queue a costly full OCI reread only after an explicit acknowledgement."""
    if not payload.confirmed:
        raise HTTPException(status_code=422, detail="Explicit deep-audit confirmation is required")
    wave = wave_or_404(session, wave_id)
    require_deep_audit_content_access(wave.source)
    if wave.status not in {"COMPLETED", "TRANSFERRED", "TRANSFERRED_WITH_ERRORS", "VERIFICATION_FAILED"}:
        raise HTTPException(status_code=409, detail="Integrity verification can only be requested after transfer completes")
    queued = session.scalar(select(Task.id).where(
        Task.wave_id == wave.id, Task.kind == "VERIFY_WAVE", Task.state.in_([TaskState.READY, TaskState.RUNNING, TaskState.PAUSED])
    ))
    if queued:
        raise HTTPException(status_code=409, detail="Integrity verification is already queued or running for this wave")
    wave.status = "VERIFICATION_QUEUED"
    session.add(Task(wave_id=wave.id, kind="VERIFY_WAVE"))
    record_event(session, "DEEP_AUDIT_QUEUED", f"Full OCI SHA-256 reread explicitly approved for wave '{wave.name}'", source_id=wave.source_id, wave_id=wave.id)
    session.commit()
    return {"wave_id": wave.id, "status": wave.status, "message": "Deep audit queued"}


@app.post("/api/waves/{wave_id}/pause")
def pause_wave(wave_id: int, session: Session = Depends(get_session)) -> dict:
    wave = wave_or_404(session, wave_id)
    if wave.status == "PAUSED":
        return {"wave_id": wave.id, "status": wave.status}
    cancelled = cancel_active_wave_tasks(session, wave, "wave paused by operator")
    wave.status = "PAUSED"
    record_event(session, "WAVE_PAUSED", f"Wave '{wave.name}' paused by operator; {cancelled} pending work item(s) cancelled", source_id=wave.source_id, wave_id=wave.id)
    session.commit()
    return {"wave_id": wave.id, "status": wave.status}


@app.post("/api/waves/{wave_id}/resume")
def resume_wave(wave_id: int, session: Session = Depends(get_session)) -> dict:
    wave = wave_or_404(session, wave_id)
    if wave.status != "PAUSED":
        raise HTTPException(status_code=409, detail="Only a paused wave can be resumed")
    active_task = session.scalar(
        select(Task)
        .where(Task.wave_id == wave.id, Task.state.in_([TaskState.READY, TaskState.RUNNING]))
        .order_by(Task.id.desc())
    )
    # A pause can happen while restore polling or copy work is already queued.
    # Preserve that durable step: submitting another Batch restore would be both
    # unnecessary and potentially billable.
    status_by_task = {
        "SUBMIT_BATCH_RESTORE": "READY_FOR_RESTORE",
        "POLL_RESTORE": "RESTORING",
        "TRANSFER_CONTINUOUS": "TRANSFER_DRAINING",
        "VERIFY_WAVE": "VERIFICATION_QUEUED",
    }
    restored_items = list(session.scalars(select(TransferQueueItem).where(
        TransferQueueItem.wave_id == wave.id,
        TransferQueueItem.state == TransferQueueState.CANCELLED,
    )))
    for item in restored_items:
        obj = session.get(ObjectRecord, item.object_id)
        if obj and obj.state == ObjectState.RESTORED:
            item.state, item.decision_reason = TransferQueueState.READY, "Reactivated after operator resume"
    if restored_items:
        wave.status = "TRANSFER_DRAINING"
        # A transfer task is anchored to any eligible wave of the same source;
        # Raikou will create it in its next reconciliation pass if none exists.
        resumed_step = "TRANSFER_CONTINUOUS"
    elif active_task:
        wave.status = status_by_task.get(active_task.kind, "READY_FOR_RESTORE")
        resumed_step = active_task.kind
    else:
        wave.status = "READY_FOR_RESTORE"
        session.add(Task(wave_id=wave.id, kind="SUBMIT_BATCH_RESTORE"))
        resumed_step = "SUBMIT_BATCH_RESTORE"
    record_event(
        session,
        "WAVE_RESUMED",
        f"Wave '{wave.name}' resumed at durable step {resumed_step}",
        source_id=wave.source_id,
        wave_id=wave.id,
    )
    session.commit()
    return {"wave_id": wave.id, "status": wave.status}


@app.post("/api/waves/{wave_id}/queue")
def queue_planned_wave(wave_id: int, session: Session = Depends(get_session)) -> dict:
    wave = wave_or_404(session, wave_id)
    if wave.status != "PLANNED":
        raise HTTPException(status_code=409, detail="Only a planned wave can be added to the queue")
    wave.status = "READY_FOR_RESTORE"
    session.add(Task(wave_id=wave.id, kind="SUBMIT_BATCH_RESTORE"))
    record_event(session, "WAVE_QUEUED", f"Wave '{wave.name}' added to the restore queue by operator", source_id=wave.source_id, wave_id=wave.id)
    session.commit()
    return {"wave_id": wave.id, "status": wave.status}


@app.post("/api/sources/{source_id}/waves/queue-all")
def queue_all_planned_waves(source_id: int, session: Session = Depends(get_session)) -> dict:
    source = active_source_or_409(session, source_id)
    waves = list(session.scalars(select(Wave).where(Wave.source_id == source.id, Wave.status == "PLANNED").order_by(Wave.id)))
    for wave in waves:
        wave.status = "READY_FOR_RESTORE"
        session.add(Task(wave_id=wave.id, kind="SUBMIT_BATCH_RESTORE"))
        record_event(session, "WAVE_QUEUED", f"Wave '{wave.name}' added to the restore queue by operator", source_id=source.id, wave_id=wave.id)
    session.commit()
    return {"queued": len(waves)}


@app.get("/api/waves/{wave_id}/reprocess-preview")
def reprocess_preview(wave_id: int, session: Session = Depends(get_session)) -> dict:
    """Return the small, auditable approval scope without loading a report.

    A reprocess approval is often requested precisely when a wave has a large
    continuous-lane history.  The UI must never need that history merely to
    tell an operator how many expired temporary copies would be restored.
    """
    wave = wave_or_404(session, wave_id)
    reapproval_object_ids = select(TransferQueueItem.object_id).where(
        TransferQueueItem.wave_id == wave.id,
        TransferQueueItem.state == TransferQueueState.REAPPROVAL_REQUIRED,
    )
    requires_approval = bool(
        wave.restore_reapproval_required
        or wave.status == "RESTORE_REAPPROVAL_REQUIRED"
        or session.scalar(select(TransferQueueItem.id).where(
            TransferQueueItem.wave_id == wave.id,
            TransferQueueItem.state == TransferQueueState.REAPPROVAL_REQUIRED,
        ).limit(1))
    )
    reset_states = (
        ObjectState.RESTORE_REQUESTED, ObjectState.RESTORE_REQUEST_ACCEPTED,
        ObjectState.RESTORING, ObjectState.RESTORED, ObjectState.TRANSFERRING,
        ObjectState.FAILED,
    )
    affected_query = select(
        func.count(ObjectRecord.id),
        func.coalesce(func.sum(ObjectRecord.size_bytes), 0),
    ).where(
        ObjectRecord.wave_id == wave.id,
        ObjectRecord.state.in_(reset_states),
    )
    if requires_approval:
        affected_query = affected_query.where(ObjectRecord.id.in_(reapproval_object_ids))
    affected_objects, affected_bytes = session.execute(affected_query).one()
    return {
        "wave_id": wave.id,
        "status": wave.status,
        "requires_approval": requires_approval,
        "affected_objects": int(affected_objects or 0),
        "affected_bytes": int(affected_bytes or 0),
        "reason": wave.restore_reapproval_reason if requires_approval else None,
    }


@app.post("/api/waves/{wave_id}/reprocess")
def reprocess_wave(wave_id: int, payload: WaveReprocessRequest | None = None, session: Session = Depends(get_session)) -> dict:
    """Queue a new controlled restore submission; no external call is made here."""
    wave = wave_or_404(session, wave_id)
    reapproval_items = list(session.scalars(select(TransferQueueItem).where(
        TransferQueueItem.wave_id == wave.id,
        TransferQueueItem.state == TransferQueueState.REAPPROVAL_REQUIRED,
    )))
    selective_reapproval = bool(
        reapproval_items
        or wave.restore_reapproval_required
        or wave.status == "RESTORE_REAPPROVAL_REQUIRED"
    )
    if selective_reapproval and not (payload and payload.approve_new_restore):
        raise HTTPException(
            status_code=409,
            detail=("A temporary restored copy is no longer available. A new restore may incur AWS charges; "
                    "review the wave report and explicitly approve the new restore before reprocessing."),
        )
    if wave.status == "PAUSED":
        raise HTTPException(status_code=409, detail="Resume the wave before reprocessing it")
    # A stale continuous-transfer dispatcher can remain READY after all of
    # its queue entries became reapproval-required.  It is not a restore
    # submission and must not prevent the operator from approving the
    # selective retry.  A live dispatcher still blocks the reset boundary.
    queued = session.scalar(select(Task.id).where(
        Task.wave_id == wave.id,
        or_(
            Task.state == TaskState.RUNNING,
            and_(Task.kind.in_(["SUBMIT_BATCH_RESTORE", "POLL_RESTORE"]),
                 Task.state == TaskState.READY),
        ),
    ))
    if queued:
        raise HTTPException(status_code=409, detail="This wave already has a queued or running task")
    if wave.batch_job_id and not session.scalar(select(RestoreAttempt.id).where(RestoreAttempt.job_id == wave.batch_job_id)):
        session.add(RestoreAttempt(wave_id=wave.id, aws_region=wave.source.aws_region, job_id=wave.batch_job_id,
                                   job_status=wave.batch_job_status, manifest_key=wave.manifest_key,
                                   manifest_etag=wave.manifest_etag, expected_objects=session.scalar(select(func.count(ObjectRecord.id)).where(ObjectRecord.wave_id == wave.id)) or 0,
                                   failure_summary="Historic Batch job retained while starting a new restore attempt"))
    # A paid reapproval is strictly object-scoped.  Its new manifest contains
    # only entries whose durable queue evidence says the temporary copy is no
    # longer available.  Generic manual recovery remains limited to unfinished
    # objects and can never roll back completed or verified delivery evidence.
    reapproval_object_ids = {item.object_id for item in reapproval_items}
    reset_states = {
        ObjectState.RESTORE_REQUESTED, ObjectState.RESTORE_REQUEST_ACCEPTED,
        ObjectState.RESTORING, ObjectState.RESTORED, ObjectState.TRANSFERRING,
        ObjectState.FAILED,
    }
    reset_object_ids = []
    object_query = select(ObjectRecord).where(
        ObjectRecord.wave_id == wave.id,
        ObjectRecord.state.in_(reset_states),
    )
    if selective_reapproval:
        if not reapproval_object_ids:
            raise HTTPException(
                status_code=409,
                detail="The wave requests restore reapproval but no affected object evidence is available; refresh restore evidence before approving a paid restore.",
            )
        object_query = object_query.where(ObjectRecord.id.in_(reapproval_object_ids))
    for obj in session.scalars(object_query):
        obj.state = ObjectState.WAVE_ASSIGNED
        obj.restored_at = obj.restore_expires_at = None
        reset_object_ids.append(obj.id)
    if not reset_object_ids:
        raise HTTPException(status_code=409, detail="No unfinished object requires restore reprocessing")
    if reset_object_ids:
        # TransferLaneSegment is immutable audit evidence and references the
        # original queue row.  Cancel the reusable lane entries instead of
        # deleting them; when restore polling observes the object again,
        # enqueue_available_transfer_objects reactivates the same identity.
        for item in session.scalars(select(TransferQueueItem).where(
            TransferQueueItem.wave_id == wave.id,
            TransferQueueItem.object_id.in_(reset_object_ids),
        )):
            item.state = TransferQueueState.CANCELLED
            item.lease_token = item.lease_owner = None
            item.lease_expires_at = item.retry_at = None
            item.preemption_cooldown_until = None
            item.preemption_successor_item_id = None
            item.preemption_requested_at = None
            item.dispatch_batch_id = None
            item.decision_reason = "Awaiting availability after approved selective restore reprocessing"
        # This dispatcher has no eligible item after the reset.  Cancelling
        # it avoids a no-op Raiju claim and lets the next admission create the
        # sole restore task for this wave.
        session.execute(update(Task).where(
            Task.wave_id == wave.id,
            Task.kind == "TRANSFER_CONTINUOUS",
            Task.state.in_([TaskState.READY, TaskState.PAUSED]),
        ).values(state=TaskState.CANCELLED, worker_id=None, lease_expires_at=None))
    # Explicit approval authorizes a potentially billable retry; it is not an
    # admission decision.  In particular, a sequence of operator approvals
    # must not bypass Raikō::Sei's shared project/host restore-slot budget.
    # Dynamic pipelines are released only by release_dynamic_restore_horizon,
    # which records a deferral while their slots are occupied.
    if wave.pipeline_run_id is not None:
        wave.status = "RESTORE_SCHEDULED"
    else:
        # Legacy, non-pipeline waves have no scheduler run to admit them.  The
        # normal legacy worker contract remains READY_FOR_RESTORE; new waves
        # always use the guarded dynamic branch above.
        wave.status = "READY_FOR_RESTORE"
    wave.batch_job_id, wave.batch_job_status = None, None
    wave.manifest_key, wave.manifest_etag, wave.last_poll_at, wave.poll_count = None, None, None, 0
    wave.availability_head_requests, wave.availability_poll_elapsed_seconds = 0, 0
    wave.availability_throttle_retries = 0
    wave.last_availability_poll_objects, wave.last_availability_poll_seconds = 0, 0
    wave.restore_reapproval_required, wave.restore_reapproval_reason = False, None
    wave.restore_reapproval_detected_at = None
    if wave.pipeline_run_id is None:
        session.add(Task(wave_id=wave.id, kind="SUBMIT_BATCH_RESTORE"))
    else:
        # A permanent submission failure halts the whole pipeline and cancels
        # any queued sibling submissions.  Reprocessing is the explicit
        # operator acknowledgement that the shared configuration was fixed;
        # only resume once every failed sibling has received the same review.
        run = session.get(DynamicPipelineRun, wave.pipeline_run_id)
        remaining_failure = session.scalar(select(Wave.id).where(
            Wave.pipeline_run_id == wave.pipeline_run_id,
            Wave.id != wave.id,
            Wave.status.in_(["FAILED", "RESTORE_REQUEST_FAILED", "VERIFICATION_FAILED"]),
        ).limit(1))
        if run and run.status == "NEEDS_ATTENTION" and remaining_failure is None:
            run.status, run.completed_at = "SCHEDULED", None
            record_event(
                session,
                "DYNAMIC_PIPELINE_RESUMED",
                f"Pipeline run {run.id} resumed by explicit reprocessing of wave '{wave.name}' after operator correction.",
                source_id=wave.source_id,
                wave_id=wave.id,
            )
    affected_bytes = session.scalar(select(func.coalesce(func.sum(ObjectRecord.size_bytes), 0)).where(
        ObjectRecord.id.in_(reset_object_ids)
    )) or 0
    record_event(
        session,
        "WAVE_REPROCESS_APPROVED",
        (
            f"Selective restore approved for {len(reset_object_ids)} unfinished object(s) / "
            f"{int(affected_bytes)} byte(s) in wave '{wave.name}'; "
            "Raikō::Sei will admit the AWS submission only when a restore slot is available"
            if wave.pipeline_run_id is not None else
            f"Selective restore submission queued for {len(reset_object_ids)} unfinished object(s) / "
            f"{int(affected_bytes)} byte(s) in legacy wave '{wave.name}' by explicit operator approval"
        ),
        source_id=wave.source_id,
        wave_id=wave.id,
    )
    session.commit()
    return {
        "wave_id": wave.id,
        "status": wave.status,
        "affected_objects": len(reset_object_ids),
        "affected_bytes": int(affected_bytes),
        "message": (
            "Selective restore approved; waiting for Raikō::Sei restore-slot admission"
            if wave.pipeline_run_id is not None else "Selective restore task queued"
        ),
    }


@app.post("/api/waves/{wave_id}/retry-restore-evidence")
def retry_restore_evidence(wave_id: int, session: Session = Depends(get_session)) -> dict:
    """Re-read evidence for an accepted Batch job without submitting a new paid restore."""
    wave = wave_or_404(session, wave_id)
    attempt = session.scalar(
        select(RestoreAttempt).where(RestoreAttempt.wave_id == wave.id).order_by(RestoreAttempt.id.desc())
    )
    if not wave.batch_job_id or not attempt or attempt.job_id != wave.batch_job_id:
        raise HTTPException(status_code=409, detail="No current AWS Batch restore job is available for evidence recovery")
    queued = session.scalar(select(Task.id).where(
        Task.wave_id == wave.id,
        Task.kind.in_(["SUBMIT_BATCH_RESTORE", "POLL_RESTORE"]),
        Task.state.in_([TaskState.READY, TaskState.RUNNING]),
    ))
    if queued:
        raise HTTPException(status_code=409, detail="This wave already has a queued or running task")
    if attempt.report_manifest_key:
        diagnosis = restore_result_diagnostics(session, attempt.id)
        if diagnosis["action_required"]:
            raise HTTPException(status_code=409, detail=diagnosis["recommended_action"])
    affected = list(session.scalars(select(TransferQueueItem).where(
        TransferQueueItem.wave_id == wave.id,
        TransferQueueItem.state == TransferQueueState.REAPPROVAL_REQUIRED,
    )))
    if not affected:
        raise HTTPException(
            status_code=409,
            detail="No object is waiting for restore-expiry evidence recovery",
        )
    # Evidence recovery is deliberately free of a new Batch submission.  It
    # re-HEADs only affected objects through the existing POLL_RESTORE path;
    # the durable queue identity and multipart checkpoint are retained.
    for item in affected:
        obj = session.get(ObjectRecord, item.object_id)
        if not obj or obj.state in {ObjectState.TRANSFERRED, ObjectState.VERIFIED}:
            continue
        obj.state = ObjectState.RESTORE_REQUESTED
        item.state = TransferQueueState.CANCELLED
        item.lease_token = item.lease_owner = None
        item.lease_expires_at = item.retry_at = None
        item.dispatch_batch_id = None
        item.decision_reason = "Awaiting authoritative HeadObject evidence refresh"
    wave.status = "RESTORE_REQUESTED"
    wave.restore_reapproval_required = False
    wave.restore_reapproval_reason = None
    wave.restore_reapproval_detected_at = None
    session.add(Task(wave_id=wave.id, kind="POLL_RESTORE"))
    record_event(
        session, "RESTORE_EVIDENCE_RECOVERY_QUEUED",
        f"AWS completion evidence recovery queued for {len(affected)} affected object(s) from existing Batch job {wave.batch_job_id}; no new restore was submitted",
        source_id=wave.source_id, wave_id=wave.id,
    )
    session.commit()
    return {"wave_id": wave.id, "status": wave.status, "affected_objects": len(affected),
            "message": "Completion evidence recovery queued; no new restore job was submitted"}


@app.get("/api/tasks")
def list_tasks(limit: int = 100, state: TaskState | None = None,
               wave_id: int | None = None, project_id: int | None = None,
               session: Session = Depends(get_session)) -> list[dict]:
    limit = min(max(limit, 1), 500)
    query = (select(Task, Wave.name, Source.id, Source.name)
             .join(Wave, Task.wave_id == Wave.id)
             .join(Source, Wave.source_id == Source.id))
    if project_id is not None:
        project = migration_project_or_404(session, project_id)
        query = query.where(Source.migration_project_id == project.id)
    if state is not None:
        query = query.where(Task.state == state)
    if wave_id is not None:
        query = query.where(Task.wave_id == wave_id)
    now = utcnow()
    rows = session.execute(query.order_by(Task.available_at, Task.id).limit(limit))
    result = []
    for task, wave_name, source_id, source_name in rows:
        available_at = task.available_at
        lease_expires_at = task.lease_expires_at
        if available_at and available_at.tzinfo is None:
            available_at = available_at.replace(tzinfo=timezone.utc)
        if lease_expires_at and lease_expires_at.tzinfo is None:
            lease_expires_at = lease_expires_at.replace(tzinfo=timezone.utc)
        recoverable = bool(task.state == TaskState.RUNNING and lease_expires_at and lease_expires_at < now)
        if recoverable:
            wait_reason = "Lease expirado; recuperação disponível"
        elif task.state == TaskState.RUNNING:
            wait_reason = "Em execução pelo worker" if lease_expires_at else "Em execução; lease não informado"
        elif task.state == TaskState.READY and available_at and available_at > now:
            wait_reason = "Aguardando prazo de nova tentativa" if task.attempts else "Aguardando horário de execução"
        elif task.state == TaskState.READY:
            wait_reason = "Pronta; aguardando worker"
        elif task.state == TaskState.FAILED:
            wait_reason = "Falhou; investigar erro e ação da wave"
        elif task.state == TaskState.PAUSED:
            wait_reason = "Pausada; verificar estado da wave"
        elif task.state == TaskState.CANCELLED:
            wait_reason = "Cancelada"
        else:
            wait_reason = "Concluída"
        result.append({"id": task.id, "wave_id": task.wave_id, "wave_name": wave_name,
                       "source_id": source_id, "source_name": source_name,
                       "kind": task.kind, "state": task.state, "attempts": task.attempts,
                       "available_at": task.available_at, "lease_expires_at": task.lease_expires_at,
                       "worker_id": task.worker_id, "error": task.error,
                       "wait_reason": wait_reason, "recoverable": recoverable})
    return result


@app.get("/api/task-details/{task_id}")
def task_details(task_id: int, session: Session = Depends(get_session)) -> dict:
    """Resolve a stable task link even when it is outside the recent queue."""
    row = session.execute(
        select(Task, Wave, Source)
        .join(Wave, Wave.id == Task.wave_id)
        .join(Source, Source.id == Wave.source_id)
        .where(Task.id == task_id)
    ).one_or_none()
    if row is None:
        raise HTTPException(status_code=404, detail="Task not found")
    task, wave, source = row
    return {
        "id": task.id, "kind": task.kind, "state": task.state,
        "source_id": source.id, "source_name": source.name,
        "wave_id": wave.id, "wave_name": wave.name,
        "attempts": task.attempts, "worker_id": task.worker_id,
        "available_at": task.available_at, "lease_expires_at": task.lease_expires_at,
        "created_at": task.created_at, "error": task.error,
    }


@app.get("/api/tasks.csv")
def export_tasks(session: Session = Depends(get_session)) -> StreamingResponse:
    content = io.StringIO()
    writer = csv.writer(content, lineterminator="\n")
    writer.writerow(["id", "wave_id", "kind", "state", "attempts", "available_at", "lease_expires_at", "worker_id", "error"])
    for task in session.scalars(select(Task).order_by(Task.id)):
        writer.writerow([task.id, task.wave_id, task.kind, task.state, task.attempts, task.available_at.isoformat(),
                         task.lease_expires_at.isoformat() if task.lease_expires_at else "", task.worker_id or "", task.error or ""])
    return StreamingResponse(iter([content.getvalue()]), media_type="text/csv", headers={"Content-Disposition": 'attachment; filename="tasks.csv"'})


@app.get("/api/events")
def list_events(limit: int = 100, source_id: int | None = None,
                wave_id: int | None = None, project_id: int | None = None,
                session: Session = Depends(get_session)) -> list[dict]:
    limit = min(max(limit, 1), 500)
    # An event can be associated directly with a source, only with a wave, or
    # with both. Join both paths so the operational history remains readable
    # when wave names are reused by different sources.
    wave_source = aliased(Source)
    query = (
        select(
            Event,
            func.coalesce(Source.id, wave_source.id).label("resolved_source_id"),
            func.coalesce(Source.name, wave_source.name).label("source_name"),
            Wave.name.label("wave_name"),
        )
        .outerjoin(Source, Event.source_id == Source.id)
        .outerjoin(Wave, Event.wave_id == Wave.id)
        .outerjoin(wave_source, Wave.source_id == wave_source.id)
    )
    if source_id is not None:
        query = query.where(or_(Event.source_id == source_id, Wave.source_id == source_id))
    if project_id is not None:
        project = migration_project_or_404(session, project_id)
        project_source = aliased(Source)
        project_source_ids = select(project_source.id).where(
            project_source.migration_project_id == project.id
        )
        query = query.where(or_(Event.source_id.in_(project_source_ids),
                                Wave.source_id.in_(project_source_ids)))
    if wave_id is not None:
        query = query.where(Event.wave_id == wave_id)
    rows = session.execute(query.order_by(Event.created_at.desc(), Event.id.desc()).limit(limit))
    return [{"id": event.id, "kind": event.kind, "message": event.message,
             "source_id": resolved_source_id, "source_name": source_name,
             "wave_id": event.wave_id, "wave_name": wave_name,
             "created_at": event.created_at}
            for event, resolved_source_id, source_name, wave_name in rows]


@app.get("/api/events.csv")
def export_events(session: Session = Depends(get_session)) -> StreamingResponse:
    content = io.StringIO()
    writer = csv.writer(content, lineterminator="\n")
    writer.writerow(["id", "created_at", "kind", "source_name", "source_id", "wave_name", "wave_id", "message"])
    wave_source = aliased(Source)
    rows = session.execute(
        select(
            Event,
            func.coalesce(Source.id, wave_source.id).label("resolved_source_id"),
            func.coalesce(Source.name, wave_source.name).label("source_name"),
            Wave.name.label("wave_name"),
        )
        .outerjoin(Source, Event.source_id == Source.id)
        .outerjoin(Wave, Event.wave_id == Wave.id)
        .outerjoin(wave_source, Wave.source_id == wave_source.id)
        .order_by(Event.created_at.desc(), Event.id.desc())
    )
    for event, resolved_source_id, source_name, wave_name in rows:
        writer.writerow([event.id, event.created_at.isoformat(), event.kind, source_name or "", resolved_source_id or "",
                         wave_name or "", event.wave_id or "", event.message])
    return StreamingResponse(iter([content.getvalue()]), media_type="text/csv", headers={"Content-Disposition": 'attachment; filename="events.csv"'})


@app.post("/api/tasks/claim")
def claim_task(payload: ClaimRequest, session: Session = Depends(get_session)) -> dict | None:
    now = utcnow()
    expired = Task.state == TaskState.RUNNING
    available = (Task.state == TaskState.READY) | (expired & (Task.lease_expires_at < now))
    task = session.scalar(select(Task).join(Wave).join(Source).where(
        available, Task.available_at <= now, Wave.status != "PAUSED", Source.archived_at.is_(None)
    ).order_by(Task.available_at, Task.id).with_for_update(skip_locked=True).limit(1))
    if not task:
        return None
    task.state = TaskState.RUNNING
    task.worker_id = payload.worker_id
    task.attempts += 1
    task.lease_expires_at = now + timedelta(seconds=payload.lease_seconds)
    record_event(session, "TASK_CLAIMED", f"Task {task.id} claimed by worker '{payload.worker_id}'", wave_id=task.wave_id)
    session.commit()
    return {"task_id": task.id, "kind": task.kind, "wave_id": task.wave_id, "attempt": task.attempts, "lease_expires_at": task.lease_expires_at}


@app.post("/api/tasks/{task_id}/heartbeat")
def heartbeat_task(task_id: int, payload: ClaimRequest, session: Session = Depends(get_session)) -> dict:
    task = task_or_404(session, task_id)
    if task.state != TaskState.RUNNING or task.worker_id != payload.worker_id:
        raise HTTPException(status_code=409, detail="Task is not leased by this worker")
    task.lease_expires_at = utcnow() + timedelta(seconds=payload.lease_seconds)
    session.commit()
    return {"task_id": task.id, "lease_expires_at": task.lease_expires_at}


@app.post("/api/tasks/{task_id}/succeed")
def succeed_task(task_id: int, payload: TaskUpdate, session: Session = Depends(get_session)) -> dict:
    task = task_or_404(session, task_id)
    if task.state != TaskState.RUNNING or task.worker_id != payload.worker_id:
        raise HTTPException(status_code=409, detail="Task is not leased by this worker")
    task.state = TaskState.SUCCEEDED
    task.lease_expires_at = None
    task.error = None
    record_event(session, "TASK_SUCCEEDED", f"Task {task.id} succeeded", wave_id=task.wave_id)
    session.commit()
    return {"task_id": task.id, "state": task.state}


@app.post("/api/tasks/{task_id}/fail")
def fail_task(task_id: int, payload: TaskUpdate, session: Session = Depends(get_session)) -> dict:
    task = task_or_404(session, task_id)
    if task.state != TaskState.RUNNING or task.worker_id != payload.worker_id:
        raise HTTPException(status_code=409, detail="Task is not leased by this worker")
    task.state = TaskState.READY
    task.available_at = utcnow() + timedelta(seconds=payload.retry_after_seconds)
    task.lease_expires_at = None
    task.error = payload.error or "Worker reported failure"
    record_event(session, "TASK_RETRY_QUEUED", f"Task {task.id} returned to queue: {task.error}", wave_id=task.wave_id)
    session.commit()
    return {"task_id": task.id, "state": task.state, "available_at": task.available_at}


@app.post("/api/tasks/recover")
def recover_expired_tasks(session: Session = Depends(get_session)) -> dict:
    now = utcnow()
    expired = list(session.scalars(select(Task).where(Task.state == TaskState.RUNNING, Task.lease_expires_at < now).with_for_update(skip_locked=True)))
    for task in expired:
        task.state = TaskState.READY
        task.available_at = now
        task.worker_id = None
        task.lease_expires_at = None
        task.error = "Lease expired; task recovered after worker interruption"
        record_event(session, "TASK_RECOVERED", f"Task {task.id} recovered after lease expiration", wave_id=task.wave_id)
    session.commit()
    return {"recovered": len(expired)}


@app.post("/api/tasks/{task_id}/recover")
def recover_expired_task(task_id: int, session: Session = Depends(get_session)) -> dict:
    """Recover only one expired lease; repeated operator requests are harmless."""
    now = utcnow()
    task = session.scalar(select(Task).where(
        Task.id == task_id,
        Task.state == TaskState.RUNNING,
        Task.lease_expires_at < now,
    ).with_for_update(skip_locked=True))
    if task is None:
        if session.get(Task, task_id) is None:
            raise HTTPException(status_code=404, detail="Task not found")
        return {"task_id": task_id, "recovered": False,
                "message": "Task is not recoverable now"}
    task.state = TaskState.READY
    task.available_at = now
    task.worker_id = None
    task.lease_expires_at = None
    task.error = "Lease expired; task recovered after worker interruption"
    record_event(session, "TASK_RECOVERED", f"Task {task.id} recovered after lease expiration", wave_id=task.wave_id)
    session.commit()
    return {"task_id": task.id, "recovered": True, "state": task.state}
