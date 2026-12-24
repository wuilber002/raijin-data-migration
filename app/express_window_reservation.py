"""Durable, opt-in reservation for one Express multipart batch on the lane.

Not wired to the live dispatcher. Callers must commit before starting any
parts and settle only after all in-flight operations and checkpoints stop.
An expired observation is not proof that an outstanding upload has stopped.
"""
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from math import ceil
from uuid import uuid4

from sqlalchemy import BigInteger, CheckConstraint, Column, DateTime, Integer, MetaData, String, Table, delete, insert, select, update

from app import restore_slack

metadata = MetaData()
reservation = Table('express_multipart_window_reservations', metadata,
    Column('id', Integer, primary_key=True),
    Column('token', String(32), nullable=False),
    Column('item_id', BigInteger, nullable=False),
    Column('lease_token', String(64), nullable=False),
    Column('part_count', Integer, nullable=False),
    Column('reserved_bytes', BigInteger, nullable=False),
    Column('valid_until', DateTime(timezone=True), nullable=False),
    CheckConstraint('id = 1 AND part_count >= 0 AND reserved_bytes >= 0'))
MAX_BATCH_PARTS = 4


@dataclass(frozen=True)
class Grant:
    reason: str
    token: str | None = None
    part_count: int = 0
    reserved_bytes: int = 0
    valid_until: datetime | None = None


class WindowUnavailable(RuntimeError):
    """No remote work may start under this decision."""


def _lock_lane(session):
    from app.main import RuntimeLaneControlState
    lane = RuntimeLaneControlState.__table__
    if session.get_bind().dialect.name == 'sqlite':
        # Take the SQLite write lock before reading the reservation. A
        # SELECT FOR UPDATE would silently do nothing on this dialect.
        return session.execute(update(lane).where(lane.c.id == 1)
            .values(id=lane.c.id)).rowcount == 1
    return session.scalar(select(lane.c.id).where(lane.c.id == 1)
        .with_for_update(skip_locked=True)) == 1


def reserve(session, item_id, lease_token, sizes, *, observe, clock, checkpoint_guard_seconds):
    """Reserve a batch (or an empty commit) inside the caller's transaction.

    Observe runs inside the lock and returns (budget, additional bytes, hold).
    Callers must provide current restore/capacity checks, never cached guesses.
    """
    from app.main import ObjectRecord, TransferQueueItem
    if (type(item_id) is not int or item_id <= 0 or not isinstance(lease_token, str)
            or not 1 <= len(lease_token) <= 64 or not isinstance(sizes, tuple)
            or len(sizes) > MAX_BATCH_PARTS
            or any(type(size) is not int or not 0 < size < 2**63 for size in sizes)
            or sum(sizes) >= 2**63
            or type(checkpoint_guard_seconds) is not int or checkpoint_guard_seconds <= 0):
        return Grant('INVALID_REQUEST')
    if not _lock_lane(session):
        return Grant('CONTROLLER_UNAVAILABLE')
    if session.scalar(select(reservation.c.id)) is not None:
        return Grant('WINDOW_ALREADY_RESERVED')
    queue = TransferQueueItem.__table__
    obj = ObjectRecord.__table__
    row = session.execute(select(queue.c.lease_token, queue.c.lease_expires_at, queue.c.state,
            obj.c.storage_class, obj.c.etag).join(obj, obj.c.id == queue.c.object_id)
        .where(queue.c.id == item_id).with_for_update(of=queue, skip_locked=True)).first()
    if not row or row.lease_token != lease_token or row.state != 'LEASED' or not row.lease_expires_at:
        return Grant('LEASE_LOST')
    if row.storage_class != 'STANDARD' or not row.etag:
        return Grant('UNSUPPORTED_OBJECT')
    budget, extra, hold = observe(session)
    if hold:
        return Grant(hold)
    if type(extra) is not int or extra < 0:
        return Grant('OCCUPANCY_UNCERTAIN')
    now = restore_slack.timestamp(clock())
    lease_until = restore_slack.timestamp(row.lease_expires_at)
    if now >= lease_until:
        return Grant('LEASE_LOST')
    try:
        until = restore_slack.timestamp(budget.get('valid_until'))
        observed = restore_slack.timestamp(budget.get('observed_at'))
        if not observed <= now < until <= observed + restore_slack.TTL:
            return Grant('STALE_BUDGET')
        until = min(until, lease_until)
        # Check the largest prefix first, including exact short tail sizes.
        for count in (range(len(sizes), 0, -1) if sizes else (0,)):
            size = sum(sizes[:count])
            charged = size + extra
            reason = restore_slack.simulate(budget, charged, now)
            if reason == 'INSUFFICIENT_SLACK' and count:
                continue
            if reason != 'WOULD_FIT':
                return Grant(reason)
            margin = restore_slack.remaining_file_slack(budget, charged, now)
            seconds = ceil(charged * 8 / 1_000_000 / budget['conservative_mbps'])
            if seconds + checkpoint_guard_seconds >= (until - now).total_seconds():
                continue
            if margin is not None and margin <= checkpoint_guard_seconds:
                continue
            token = uuid4().hex
            session.execute(insert(reservation).values(id=1, token=token, item_id=item_id,
                lease_token=lease_token, part_count=count, reserved_bytes=size, valid_until=until))
            return Grant('RESERVED', token, count, size, until)
    except (ArithmeticError, AttributeError, KeyError, TypeError, ValueError):
        return Grant('UNKNOWN_BUDGET')
    return Grant('NO_PART_FITS' if sizes else 'NO_COMMIT_WINDOW')


def settle(session, item_id, lease_token, token):
    """Release only the exact drained grant. Never sweep it by time alone."""
    return session.execute(delete(reservation).where(reservation.c.id == 1,
        reservation.c.item_id == item_id, reservation.c.lease_token == lease_token,
        reservation.c.token == token)).rowcount == 1


class DurableWindow:
    """Own a committed reservation through one batch or the final delivery.

    Uncertain outcomes keep their record. This adapter is not enabled by a
    runtime flag and is not yet used by the production dispatcher.
    """

    def __init__(self, sessions, item_id, lease_token, *, observe, clock, checkpoint_guard_seconds):
        self.sessions = sessions
        self.item_id = item_id
        self.lease_token = lease_token
        self.observe = observe
        self.clock = clock
        self.guard = checkpoint_guard_seconds

    def check_unresolved(self):
        """Block retries before any destination lookup or upload creation."""
        with self.sessions() as session:
            if session.scalar(select(reservation.c.id)) is not None:
                raise WindowUnavailable('WINDOW_ALREADY_RESERVED')

    @contextmanager
    def admit(self, sizes):
        sizes = tuple(sizes)[:MAX_BATCH_PARTS]
        with self.sessions.begin() as session:
            grant = reserve(session, self.item_id, self.lease_token, sizes,
                observe=self.observe, clock=self.clock, checkpoint_guard_seconds=self.guard)
        if grant.token is None:
            raise WindowUnavailable(grant.reason)
        if restore_slack.timestamp(self.clock()) >= grant.valid_until:
            # This process knows it has issued no cloud work for this token.
            self._settle(grant.token)
            raise WindowUnavailable('STALE_BUDGET')
        # No database transaction remains open while the worker calls OCI.
        # If copy/checkpoint/commit raises we do not assume OCI stopped.
        yield grant.part_count if sizes else 1
        self._settle(grant.token)

    def _settle(self, token):
        with self.sessions.begin() as session:
            if not settle(session, self.item_id, self.lease_token, token):
                raise RuntimeError('Express multipart reservation lost before settlement')


def recover_orphan(session, item_id, lease_token, token, *, evidence):
    """Apply independently verified recovery evidence to the exact old grant.

    Verification must happen outside the lock. It must establish that the
    old worker is fenced and no remote operation for this token can still
    change part/commit state. Lease timeout or an OCI listing alone is not
    sufficient. No automatic caller currently supplies that evidence.
    """
    if not isinstance(evidence, RecoveryEvidence) or not (
            evidence.worker_fenced is True and evidence.remote_settled is True
            and (evidence.item_id, evidence.lease_token, evidence.token) == (item_id, lease_token, token)):
        return False
    if not _lock_lane(session):
        return False
    from app.main import TransferQueueItem
    queue = TransferQueueItem.__table__
    # A replaced lease is not sufficient evidence, but the unreleased old
    # lease is always a veto, even after its nominal expiration.
    owner = session.execute(select(queue.c.state, queue.c.lease_token)
        .where(queue.c.id == item_id).with_for_update()).first()
    if owner and owner.state == 'LEASED' and owner.lease_token == lease_token:
        return False
    return settle(session, item_id, lease_token, token)


@dataclass(frozen=True)
class RecoveryEvidence:
    item_id: int
    lease_token: str
    token: str
    worker_fenced: bool
    remote_settled: bool
