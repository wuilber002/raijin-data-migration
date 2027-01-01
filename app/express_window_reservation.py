"""Durable, opt-in reservation for one Express multipart batch on the lane.

Callers must commit before starting any
parts and settle only after all in-flight operations and checkpoints stop.
An expired observation is not proof that an outstanding upload has stopped.
"""
import hashlib
import json
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from threading import Lock
from typing import NamedTuple
from uuid import uuid4

from sqlalchemy import BigInteger, CheckConstraint, Column, DateTime, Integer, MetaData, String, Table, delete, insert, select, text, tuple_, update
from sqlalchemy import true
from sqlalchemy.orm import Bundle
from sqlalchemy.exc import SQLAlchemyError

from app import restore_slack
from app.express_sample_contract import DISPATCH_CHECKPOINT_GUARD_SECONDS, MAX_BATCH_PARTS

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
commit_intent = Table('express_multipart_commit_intents', metadata,
    Column('token', String(32), primary_key=True),
    Column('object_id', BigInteger, nullable=False),
    Column('upload_id', String(255), nullable=False),
    Column('upload_marker', String(32), nullable=False),
    Column('endpoint', String(2048), nullable=False),
    Column('namespace', String(255), nullable=False),
    Column('bucket', String(255), nullable=False),
    Column('object_key', String(2048), nullable=False),
    Column('size_bytes', BigInteger, nullable=False),
    Column('source_etag', String(255), nullable=False),
    Column('source_version', String(1024)),
    Column('checksum', String(44), nullable=False),
    Column('dispatch_fingerprint', String(64)))
part_requests = Table('express_multipart_part_requests', metadata,
    Column('token', String(32), primary_key=True),
    Column('part_number', Integer, primary_key=True),
    Column('client_request_id', String(40), nullable=False),
    Column('upload_id', String(255), nullable=False),
    Column('size_bytes', BigInteger, nullable=False),
    CheckConstraint('part_number BETWEEN 1 AND 10000 AND size_bytes > 0'))


ROUTE_FIELDS = ('s3_bucket', 's3_prefix', 'destination_bucket', 'destination_prefix', 'aws_region',
                'aws_connection_id', 'aws_connection_region_id', 'aws_endpoint_snapshot_json')


def multipart_reserved():
    """An expired window or a zero-byte commit still owns the lane until settlement."""
    return select(reservation.c.id).where(reservation.c.id == 1).exists()


def dispatch_fingerprint(item, obj, source):
    """Bind a commit to its original identity without duplicating keys or route details.

    This format must remain readable after an upgrade. Lease, pause and
    progress fields legitimately change when a stopped copy is parked.
    """
    modified = restore_slack.timestamp(obj.last_modified)
    identity = [
        'express-dispatch-v1', item.id, item.project_id, item.source_id, item.wave_id, item.dispatch_batch_id,
        obj.id, obj.object_key, obj.destination_object_key, obj.version_id, obj.etag, obj.size_bytes,
        modified.isoformat() if modified else None, obj.multipart_part_size,
        [getattr(source, field) for field in ROUTE_FIELDS],
    ]
    return hashlib.sha256(json.dumps(identity, separators=(',', ':')).encode()).hexdigest()


class PartRequest(NamedTuple):
    part_number: int
    client_request_id: str
    upload_id: str
    size_bytes: int


@dataclass(frozen=True)
class Grant:
    reason: str
    token: str | None = None
    part_count: int = 0
    reserved_bytes: int = 0
    valid_until: datetime | None = None
    issue_before: datetime | None = None
    requests: tuple[PartRequest, ...] = ()
    covered_bytes: int = 0


class WindowUnavailable(RuntimeError):
    """No remote work may start under this decision."""


class CommitNotStarted(WindowUnavailable):
    """The owning worker positively knows that it has not called commit."""


class PartIssuance:
    """Process-local fence immediately before entering the OCI SDK."""

    def __init__(self):
        self._lock = Lock()
        self._closed = False
        self._authorized = {}
        self._pending = set()
        self._deadline = None
        self._veto = None

    def arm(self, deadline, authorized):
        with self._lock:
            if self._closed or self._deadline is not None:
                raise WindowUnavailable('PART_WINDOW_CLOSED')
            self._deadline = deadline
            self._authorized = dict(authorized)

    def begin(self, clock, number, request_id, *, veto=None):
        with self._lock:
            if self._closed or self._deadline is None:
                raise WindowUnavailable('PART_WINDOW_CLOSED')
            # A sibling may have read an earlier snapshot and arrive here
            # after a veto. Stop new starts, not receipts already in flight.
            if not self._veto:
                self._veto = veto or ('STALE_BUDGET' if clock() >= self._deadline else None)
            if self._veto:
                raise WindowUnavailable(self._veto)
            if number not in self._authorized or self._authorized[number] != request_id:
                raise WindowUnavailable('INVALID_PART_REQUEST')
            del self._authorized[number]
            self._pending.add((number, request_id))

    def checkpointed(self, number, request_id):
        """Only the coordinator can acknowledge a successful upload after DB commit."""
        with self._lock:
            if self._closed or (number, request_id) not in self._pending:
                raise WindowUnavailable('INVALID_PART_REQUEST')
            self._pending.remove((number, request_id))

    def close(self):
        """Fence late starts and report whether any issued write is still unproven."""
        with self._lock:
            self._closed = True
            return bool(self._pending)


def reservation_hold(session, item_id, import_run_id):
    if session.scalar(select(reservation.c.id)) is None:
        return None
    if import_run_id:
        owner = session.scalar(select(reservation.c.item_id))
        if type(owner) is int and owner != item_id:
            return 'PEER_WINDOW_BUSY'
    # Our own outstanding requests may already have reached the provider.
    return 'WINDOW_ALREADY_RESERVED'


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


def locked_import_deadline(session, item_id, token, run_id, now):
    """A skipped approval row is not proof of revocation or permission."""
    from app.express_import_authority import dispatch
    deadline = dispatch(session, item_id, token, run_id, now, lock=True)
    if deadline is None and dispatch(session, item_id, token, run_id, now) is not None:
        # Never use the unlocked result to issue work. Retry in a new transaction.
        raise WindowUnavailable('APPROVAL_BUSY')
    return deadline


def covered_standard_bytes(busy, row):
    """Only the same STANDARD dispatch can reuse its published occupancy."""
    if not isinstance(busy, dict):
        return 0
    charges, batches = busy.get('standard_charges'), busy.get('batches')
    if not isinstance(charges, dict) or not isinstance(batches, dict):
        return 0
    key = str(row.id)
    entry, total = charges.get(key), busy.get('additional_bytes')
    if not isinstance(entry, dict) or type(total) is not int:
        return 0
    expected = dict(batch_id=row.dispatch_batch_id, object_id=row.object_id, source_id=row.source_id,
                    wave_id=row.wave_id, size_bytes=row.size_bytes)
    if (type(batches.get(key)) is not int or batches[key] != row.dispatch_batch_id
            or any(type(entry.get(k)) is not int or entry[k] != v or v <= 0 for k, v in expected.items())):
        return 0
    remaining = entry.get('remaining_bytes')
    return remaining if type(remaining) is int and 0 < remaining <= min(total, row.size_bytes) else 0


def checkpoint_hold(budget, charged, covered, now, until, guard):
    """Explain a denied checkpoint; never authorize a write from this result."""
    margin = restore_slack.remaining_file_slack(budget, charged - covered, now)
    if margin is not None and margin <= guard:
        return 'INSUFFICIENT_SLACK'
    if until < restore_slack.timestamp(budget['valid_until']):
        return 'AUTHORITY_WINDOW_SHORT'
    return 'MEASUREMENT_WINDOW_SHORT'


def reserve(session, item_id, lease_token, sizes, *, observe, clock, checkpoint_guard_seconds,
            import_run_id=None, read_guard_seconds=3, finalize=False):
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
    if finalize and (sizes or not import_run_id):
        return Grant('INVALID_REQUEST')
    if not _lock_lane(session):
        return Grant('CONTROLLER_UNAVAILABLE')
    busy_reason = reservation_hold(session, item_id, import_run_id)
    if busy_reason:
        return Grant(busy_reason)
    queue = TransferQueueItem.__table__
    obj = ObjectRecord.__table__
    row = session.execute(select(queue.c.lease_token, queue.c.lease_expires_at, queue.c.state,
            queue.c.id, queue.c.dispatch_batch_id, queue.c.object_id, queue.c.source_id,
            queue.c.wave_id, queue.c.size_bytes,
            obj.c.storage_class, obj.c.etag).join(obj, obj.c.id == queue.c.object_id)
        .where(queue.c.id == item_id).with_for_update(of=queue, skip_locked=True)).first()
    if not row and import_run_id is not None:
        # SKIP LOCKED also skips a concurrent heartbeat. A matching MVCC
        # snapshot only permits a fresh attempt, never issuance without a lock.
        if session.scalar(select(queue.c.id).where(queue.c.id == item_id,
                queue.c.lease_token == lease_token, queue.c.state == 'LEASED',
                queue.c.lease_expires_at > clock())):
            return Grant('LEASE_BUSY')
    if not row or row.lease_token != lease_token or row.state != 'LEASED' or not row.lease_expires_at:
        return Grant('LEASE_LOST')
    if not row.etag or (import_run_id is None and row.storage_class != 'STANDARD'):
        return Grant('UNSUPPORTED_OBJECT')
    deadline = None
    if import_run_id is not None:
        try:
            deadline = locked_import_deadline(session, item_id, lease_token, import_run_id, clock())
        except WindowUnavailable as exc:
            return Grant(str(exc))
        if not deadline:
            return Grant('DISPATCH_PAUSED')
    budget, extra, hold = observe(session)
    if hold:
        return Grant(hold)
    if type(extra) is not int or extra < 0:
        return Grant('OCCUPANCY_UNCERTAIN')
    now = restore_slack.timestamp(clock())
    lease_until = restore_slack.timestamp(row.lease_expires_at)
    if now >= lease_until:
        return Grant('LEASE_LOST')
    if finalize:
        # Metadata only. Bound issuance independently of throughput samples.
        until = min(now + timedelta(seconds=10), lease_until, deadline)
        if now >= until:
            return Grant('DISPATCH_PAUSED')
        token = uuid4().hex
        session.execute(insert(reservation).values(id=1, token=token, item_id=item_id,
            lease_token=lease_token, part_count=0, reserved_bytes=0, valid_until=until))
        return Grant('RESERVED', token, 0, 0, until, until)
    try:
        until = restore_slack.timestamp(budget.get('valid_until'))
        observed = restore_slack.timestamp(budget.get('observed_at'))
        if not observed <= now < until <= observed + restore_slack.TTL:
            return Grant('STALE_BUDGET')
        until = min(until, lease_until)
        if deadline:
            until = min(until, deadline)
        covered = covered_standard_bytes(budget.get('occupancy'), row) if row.storage_class == 'STANDARD' else 0
        # Check the largest prefix first, including exact short tail sizes.
        for count in (range(len(sizes), 0, -1) if sizes else (0,)):
            size = sum(sizes[:count])
            charged = size + extra
            overlap = min(size, covered)
            reason = restore_slack.simulate(budget, charged - overlap, now)
            if reason == 'INSUFFICIENT_SLACK' and count:
                if import_run_id is not None and count == 1:
                    return Grant(reason)
                continue
            if reason != 'WOULD_FIT':
                return Grant(reason)
            issue_before = restore_slack.checkpoint_deadline(
                budget, charged, until, checkpoint_guard_seconds, covered_bytes=overlap,
                competing_bytes=extra if import_run_id is not None else 0)
            if issue_before is None or now >= issue_before:
                if import_run_id is not None and count <= 1:
                    return Grant(checkpoint_hold(budget, charged, overlap, now, until, checkpoint_guard_seconds))
                continue
            # Leave time for the source read and SDK preflight. Try a shorter
            # prefix before waiting; never extend a grant or a lease in place.
            if (import_run_id is not None and count and until == restore_slack.timestamp(budget['valid_until'])
                    # Never demand more lead time than even a fresh point can offer.
                    and (issue_before - now).total_seconds() < min(
                        read_guard_seconds, max(3, (issue_before - observed).total_seconds() / 2))
                    and (issue_before - observed).total_seconds() >= 3
                    and checkpoint_hold(budget, charged, overlap, issue_before, until,
                                        checkpoint_guard_seconds) == 'MEASUREMENT_WINDOW_SHORT'):
                if count == 1:
                    return Grant('MEASUREMENT_WINDOW_SHORT')
                continue
            token = uuid4().hex
            session.execute(insert(reservation).values(id=1, token=token, item_id=item_id,
                lease_token=lease_token, part_count=count, reserved_bytes=size, valid_until=until))
            return Grant('RESERVED', token, count, size, until, issue_before, covered_bytes=overlap)
    except (ArithmeticError, AttributeError, KeyError, TypeError, ValueError):
        return Grant('UNKNOWN_BUDGET')
    return Grant('NO_PART_FITS' if sizes else 'NO_COMMIT_WINDOW')


def commit_only():
    """Part requests cannot be retired with proof of a completed object."""
    requests = select(part_requests.c.token).where(
        part_requests.c.token == reservation.c.token).correlate(reservation)
    return (reservation.c.part_count == 0) & (reservation.c.reserved_bytes == 0) & ~requests.exists()


def retire_commit(session, item_id, lease_token, token, intent):
    """Retire only the expected commit state. The caller must roll back on failure."""
    if intent is not None and (intent['token'] != token or
            session.execute(delete(commit_intent).filter_by(**intent)).rowcount != 1):
        raise WindowUnavailable('COMMIT_IDENTITY_CHANGED')
    released = session.execute(delete(reservation).where(
        reservation.c.id == 1, reservation.c.item_id == item_id,
        reservation.c.lease_token == lease_token, reservation.c.token == token, commit_only(),
        ~select(commit_intent.c.token).where(commit_intent.c.token == token).exists()))
    if released.rowcount != 1:
        raise WindowUnavailable('COMMIT_IDENTITY_CHANGED')


def _exact_parts(token, requests):
    """Check the complete batch, including siblings that have not started."""
    rows = select(part_requests.c.part_number).where(part_requests.c.token == token)
    if not requests:
        return ~rows.exists()
    numbers = [part.part_number for part in requests]
    exact = ~rows.where(part_requests.c.part_number.not_in(numbers)).exists()
    for part in requests:
        exact &= rows.filter_by(**part._asdict()).exists()
    return (exact & (reservation.c.part_count == len(requests))
            & (reservation.c.reserved_bytes == sum(part.size_bytes for part in requests)))


def settle(session, item_id, lease_token, token, *, requests=(), recovery=False):
    """Release drained parts or an unarmed commit, never an armed intent."""
    # A live caller can positively account for an unused, untraced
    # reservation. A replacement process cannot infer that from missing rows.
    shape = commit_only() if recovery and not requests else (reservation.c.part_count > 0) | commit_only()
    released = session.execute(delete(reservation).where(reservation.c.id == 1,
        reservation.c.item_id == item_id, reservation.c.lease_token == lease_token,
        reservation.c.token == token, shape, _exact_parts(token, requests),
        ~select(commit_intent.c.token).where(commit_intent.c.token == token).exists())).rowcount == 1
    if released and requests:
        # A concurrent replacement between statements must survive. Roll
        # back the whole settlement if even one exact row was not retired.
        c = part_requests.c
        unexpected = select(c.token).where(c.token == token,
            c.part_number.not_in([part.part_number for part in requests])).exists()
        retired = session.execute(delete(part_requests).where(c.token == token,
            ~unexpected, ~select(commit_intent.c.token).where(commit_intent.c.token == token).exists(),
            tuple_(c.part_number, c.client_request_id, c.upload_id, c.size_bytes).in_(requests)))
        if retired.rowcount != len(requests):
            raise WindowUnavailable('EXPRESS_OUTCOME_UNCONFIRMED')
    return released


class DurableWindow:
    """Own a committed reservation through one batch or the final delivery.

    Uncertain outcomes keep their record. Live use requires an active grant.
    """

    def __init__(self, sessions, item_id, lease_token, *, observe, clock, checkpoint_guard_seconds,
                 barrier=None, issue_hold=None, delivery_guard=None, import_run_id=None,
                 observe_parts=None, observe_commit=None):
        self.observe_commit = observe_commit
        self.import_run_id = import_run_id
        self.timing = None
        self.sessions = sessions
        self.item_id = item_id
        self.lease_token = lease_token
        self.observe = observe
        self.observe_parts = observe_parts
        self.read_guard_seconds = 3
        self.clock = clock
        self.guard = checkpoint_guard_seconds
        self.barrier = barrier
        self._issue_hold = issue_hold
        self._delivery_guard = delivery_guard
        self._active_grant = None
        self._intent = None

    def issue_hold(self, upload):
        if self._issue_hold is None:
            return None
        if self._active_grant is None:
            return 'STALE_BUDGET'
        return self._issue_hold(upload, self._active_grant, self._intent)

    def observe_part_reads(self, count, stats):
        # Estimate next preflight from settled parts, independent of telemetry.
        # Only shrink/defer requests; never extend any deadline. Decay slow reads.
        if self.import_run_id and count:
            seconds = sum(stats.get(k, 0) for k in ('download', 'checksum', 'client', 'express_guard')) / count
            self.read_guard_seconds = min(8, max(3, self.read_guard_seconds * .8, seconds * 1.2))

    def before_part_call(self, issuance, upload, number, request_id):
        issuance.begin(self.clock, number, request_id, veto=self.issue_hold(upload))

    def before_create_call(self, marker, first_size):
        """Only the creating process can prove it has not yet called OCI."""
        if self._issue_hold is not None:
            reason = self._issue_hold((None, marker, None), None, None, first_size=first_size)
            if reason:
                raise WindowUnavailable(reason)

    def check_unresolved(self):
        """Block retries before any destination lookup or upload creation."""
        with self._turn():
            self._check_unresolved()

    def _turn(self):
        from contextlib import nullcontext
        from app.express_shared import turns
        return turns.take() if self.import_run_id else nullcontext()

    def _check_unresolved(self):
        with self.sessions.begin() as session:
            if self.barrier:
                self.barrier(session)
                if not _lock_lane(session):
                    raise WindowUnavailable('CONTROLLER_UNAVAILABLE')
            busy_reason = reservation_hold(session, self.item_id, self.import_run_id)
            if busy_reason:
                raise WindowUnavailable(busy_reason)
            if self.barrier:
                # Read-only preflight; never issues a grant.
                if self.observe_commit:
                    from app.main import ObjectRecord, TransferQueueItem
                    # A full checkpoint permits inspection, not a remote write.
                    # Missing or mismatched OCI parts still require fresh grants.
                    complete = session.scalar(select(ObjectRecord.id)
                        .join(TransferQueueItem, TransferQueueItem.object_id == ObjectRecord.id)
                        .where(TransferQueueItem.id == self.item_id,
                               ObjectRecord.size_bytes > 0,
                               ObjectRecord.transfer_progress_bytes == ObjectRecord.size_bytes,
                               ObjectRecord.multipart_upload_id.is_not(None),
                               ObjectRecord.multipart_upload_marker.is_not(None)))
                    if complete is not None:
                        _, _, hold = self.observe_commit(session)
                        if hold:
                            raise WindowUnavailable(hold)
                        return
                budget, extra, hold = (self.observe_parts or self.observe)(session)
                reason = hold or restore_slack.simulate(budget, extra, self.clock())
                if reason != 'WOULD_FIT':
                    raise WindowUnavailable(reason)

    @contextmanager
    def admit(self, sizes, *, part_numbers=(), request_ids=None, upload_id=None, issuance=None):
        with self._turn(), self._admit(sizes, part_numbers=part_numbers, request_ids=request_ids,
                                      upload_id=upload_id, issuance=issuance) as count:
            yield count

    @contextmanager
    def _admit(self, sizes, *, part_numbers, request_ids, upload_id, issuance):
        sizes = tuple(sizes)[:MAX_BATCH_PARTS]
        part_numbers = tuple(part_numbers)[:MAX_BATCH_PARTS]
        if request_ids is not None and (not isinstance(upload_id, str) or not 1 <= len(upload_id) <= 255
                or not sizes or len(part_numbers) != len(sizes)
                or len(set(part_numbers)) != len(part_numbers)
                or any(type(n) is not int or not 1 <= n <= 10000 for n in part_numbers)):
            raise WindowUnavailable('INVALID_PART_REQUEST')
        if issuance is not None and (not isinstance(issuance, PartIssuance) or request_ids is None):
            raise WindowUnavailable('INVALID_PART_REQUEST')
        authorized = {}
        observation = {}
        observer = self.observe_parts if issuance is not None and self.observe_parts else self.observe
        finalize = not sizes and self.observe_commit is not None
        if finalize:
            observer = self.observe_commit

        def measured_observe(session):
            budget, extra, hold = observer(session)
            observation.update(budget=budget, extra=extra)
            return budget, extra, hold

        with self.sessions.begin() as session:
            if self.barrier:
                self.barrier(session)
            grant = reserve(session, self.item_id, self.lease_token, sizes,
                observe=measured_observe if self.timing is not None else observer,
                clock=self.clock, checkpoint_guard_seconds=self.guard,
                read_guard_seconds=self.read_guard_seconds, finalize=finalize,
                import_run_id=self.import_run_id)
            if grant.token and request_ids is not None:
                from app.main import ObjectRecord, TransferQueueItem
                current_upload = session.scalar(select(ObjectRecord.multipart_upload_id)
                    .join(TransferQueueItem, TransferQueueItem.object_id == ObjectRecord.id)
                    .where(TransferQueueItem.id == self.item_id))
                if current_upload != upload_id:
                    raise WindowUnavailable('EXPRESS_UPLOAD_CHANGED')
                authorized = {n: 'raijin-' + uuid4().hex for n in part_numbers[:grant.part_count]}
                grant = replace(grant, requests=tuple(
                    PartRequest(n, authorized[n], upload_id, size) for n, size in zip(authorized, sizes)))
                session.execute(insert(part_requests), [
                    dict(token=grant.token, **part._asdict()) for part in grant.requests])
        if self.timing is not None:
            self.timing.admission(sizes, grant, **observation)
        if grant.token is None:
            raise WindowUnavailable(grant.reason)
        if grant.issue_before is None or restore_slack.timestamp(self.clock()) >= grant.issue_before:
            # This process knows it has issued no cloud work for this token.
            self._settle(grant)
            raise WindowUnavailable('STALE_BUDGET')
        # No database transaction remains open while the worker calls OCI.
        # If copy/checkpoint/commit raises we do not assume OCI stopped.
        try:
            self._active_grant = grant
            if issuance is not None:
                issuance.arm(grant.issue_before, authorized)
            if request_ids is not None:
                request_ids.update(authorized)
            yield grant.part_count if sizes else 1
            staged = self._active_grant is None
            if self._intent is not None and not staged:
                raise WindowUnavailable('EXPRESS_OUTCOME_UNCONFIRMED')
            if issuance is not None and issuance.close():
                raise WindowUnavailable('EXPRESS_OUTCOME_UNCONFIRMED')
        except CommitNotStarted:
            if not sizes:
                # A veto proves only that this worker did not issue its
                # own intent. A replacement must remain fenced.
                with self.sessions.begin() as session:
                    retire_commit(session, self.item_id, self.lease_token, grant.token, self._intent)
            raise
        except Exception:
            if issuance is not None and not issuance.close():
                self._settle(grant)
            raise
        finally:
            self._active_grant = None
            self._intent = None
            if issuance is not None:
                issuance.close()
            if request_ids is not None:
                for n in authorized:
                    request_ids.pop(n, None)
        if not staged:
            self._settle(grant)

    def _settle(self, grant):
        with self.sessions.begin() as session:
            if not settle(session, self.item_id, self.lease_token, grant.token, requests=grant.requests):
                if session.scalar(select(reservation.c.id).where(reservation.c.token == grant.token)):
                    raise WindowUnavailable('EXPRESS_OUTCOME_UNCONFIRMED')
                raise RuntimeError('Express multipart reservation lost before settlement')

    def prepare_commit(self, session, *, obj, endpoint, namespace, bucket, key, checksum):
        from app.main import Source, TransferQueueItem
        if not obj.multipart_upload_marker:
            if self.barrier:
                raise CommitNotStarted('COMMIT_IDENTITY_UNAVAILABLE')
            return  # Legacy uploads have no independent upload identity.
        queue, source = TransferQueueItem.__table__, Source.__table__
        grant = session.execute(select(reservation.c.token, reservation.c.valid_until, queue.c.lease_expires_at,
                queue.c.id, queue.c.project_id, queue.c.source_id, queue.c.wave_id, queue.c.dispatch_batch_id,
                *(source.c[name] for name in ROUTE_FIELDS))
            .join(queue, queue.c.id == reservation.c.item_id)
            .join(source, source.c.id == queue.c.source_id)
            .where(reservation.c.id == 1, reservation.c.item_id == self.item_id,
                   reservation.c.lease_token == self.lease_token, commit_only(),
                   queue.c.object_id == obj.id, queue.c.lease_token == self.lease_token,
                   queue.c.state == 'LEASED')).one_or_none()
        if (not grant or not grant.lease_expires_at or not endpoint or not self._active_grant
                or self._active_grant.token != grant.token):
            raise CommitNotStarted('COMMIT_IDENTITY_UNAVAILABLE')
        until = min(self._active_grant.issue_before, restore_slack.timestamp(grant.valid_until),
                    restore_slack.timestamp(grant.lease_expires_at))
        if restore_slack.timestamp(self.clock()) >= until:
            raise CommitNotStarted('STALE_BUDGET')
        intent = dict(token=grant.token, object_id=obj.id,
            upload_id=obj.multipart_upload_id, upload_marker=obj.multipart_upload_marker,
            endpoint=endpoint, namespace=namespace, bucket=bucket, object_key=key,
            size_bytes=obj.size_bytes, source_etag=obj.etag, source_version=obj.version_id, checksum=checksum,
            dispatch_fingerprint=dispatch_fingerprint(grant, obj, grant))
        session.execute(insert(commit_intent).values(**intent))
        session.commit()
        self._intent = intent
        if restore_slack.timestamp(self.clock()) >= until:
            raise CommitNotStarted('STALE_BUDGET')
        return until

    def stage_delivery(self, session, *, object_id, checksum):
        """Retire the exact commit grant in the worker's delivery transaction.

        A rollback must preserve the upload, part checkpoints and reservation
        together. Never retry settlement independently after staging it.
        """
        from app.main import ObjectRecord, TransferQueueItem

        intent, grant = self._intent, self._active_grant
        if (not intent or not grant or intent['token'] != grant.token
                or intent['object_id'] != object_id or intent['checksum'] != checksum):
            raise WindowUnavailable('COMMIT_IDENTITY_CHANGED')
        queue, obj = TransferQueueItem.__table__, ObjectRecord.__table__
        statement = (select(reservation.c.id)
            .join(queue, queue.c.id == reservation.c.item_id)
            .join(obj, obj.c.id == queue.c.object_id)
            .where(reservation.c.id == 1, reservation.c.token == grant.token, commit_only(),
                   reservation.c.item_id == self.item_id, reservation.c.lease_token == self.lease_token,
                   queue.c.state == 'LEASED', queue.c.lease_token == self.lease_token,
                   obj.c.id == object_id, obj.c.multipart_upload_id == intent['upload_id'],
                   obj.c.multipart_upload_marker == intent['upload_marker'],
                   obj.c.etag == intent['source_etag'], obj.c.version_id == intent['source_version'],
                   obj.c.size_bytes == intent['size_bytes']))
        if self._delivery_guard is not None:
            statement = self._delivery_guard(statement, intent)
        owner = session.execute(statement.with_for_update()).one_or_none()
        if not owner:
            raise WindowUnavailable('COMMIT_IDENTITY_CHANGED')
        retire_commit(session, self.item_id, self.lease_token, grant.token, intent)
        self._active_grant = None

    def before_commit_call(self, deadline, upload):
        """Check the persisted grant again at the SDK boundary."""
        if reason := self.issue_hold(upload):
            raise CommitNotStarted(reason)
        if deadline is None or self._intent is None:
            raise CommitNotStarted('COMMIT_IDENTITY_UNAVAILABLE')
        if restore_slack.timestamp(self.clock()) >= deadline:
            raise CommitNotStarted('STALE_BUDGET')


def for_dispatch(sessions, item_id, lease_token, *, source_bucket, destination_bucket,
                 clock, pause_requested, dispatch_revision=None, import_run_id=None):
    """Build the gate using only durable identifiers, not dispatcher ORM state."""
    from app import express_priority as priority, maintenance, main
    from app.express_admission import awaiting_capture
    from app.express_pilot_scope import bound_pilot_reads
    from app.express_import_authority import dispatch, COPY_STATES

    imported = import_run_id is not None

    def revision(session, *, lock=False):
        if imported:
            if lock:
                return locked_import_deadline(session, item_id, lease_token, import_run_id, clock())
            return dispatch(session, item_id, lease_token, import_run_id, clock())
        return priority.dispatch_revision(session, lock=True) if lock else priority.dispatch_revision(session, bounded=True)

    pinned_object = None
    pinned_route = None
    pinned_scope = None
    pinned_batch = None
    admitted_state = None
    admitted_limit = None
    admitted_auth_key = None
    admitted_sample_basis = None
    admitted_lease_until = None
    admitted_submissions = None
    admitted_batches = None
    admitted_budget = None
    admitted_extra = None
    admitted_publication = None
    object_fields = ('id', 'object_key', 'destination_object_key', 'version_id', 'etag', 'size_bytes', 'last_modified')

    def object_identity(obj):
        return tuple(getattr(obj, name) for name in object_fields)

    def route_identity(source):
        return tuple(getattr(source, name) for name in ROUTE_FIELDS)

    def delivery_guard(statement, intent):
        # A pause or a new budget cannot undo a successful remote commit.
        # Lock only the identity rows, after OCI returns, in the same query
        # that checks ownership before retiring the durable intent.
        if pinned_scope is None:
            raise WindowUnavailable('COMMIT_IDENTITY_CHANGED')
        q, o = main.TransferQueueItem.__table__.c, main.ObjectRecord.__table__.c
        source, wave = main.Source.__table__, main.Wave.__table__
        project_id, source_id, wave_id = pinned_scope
        identity = dict(zip(object_fields, pinned_object))
        if (identity['destination_object_key'] or identity['object_key']) != intent['object_key']:
            raise WindowUnavailable('COMMIT_IDENTITY_CHANGED')
        return (statement.join(source, source.c.id == q.source_id).join(wave, wave.c.id == q.wave_id)
            .where(q.project_id == project_id, q.source_id == source_id, q.wave_id == wave_id,
                   q.dispatch_batch_id == pinned_batch, q.size_bytes == o.size_bytes,
                   source.c.migration_project_id == project_id, wave.c.source_id == source_id,
                   source.c.destination_bucket == intent['bucket'],
                   o.source_id == source_id, o.wave_id == wave_id, o.state == admitted_state,
                   o.is_current_revision.is_(True), priority.no_delivery_evidence(o, q),
                   *(o[name] == value for name, value in identity.items()),
                   *(source.c[name] == value for name, value in zip(ROUTE_FIELDS, pinned_route))))

    def barrier(session):
        nonlocal dispatch_revision
        if pause_requested():
            raise WindowUnavailable('DISPATCH_PAUSED')
        current_revision = revision(session, lock=True)
        if (current_revision is None or pause_requested()
                or (dispatch_revision is not None and current_revision != dispatch_revision)):
            raise WindowUnavailable('DISPATCH_PAUSED')
        dispatch_revision = current_revision
        if maintenance.locked_control(session.connection(), shared=True)['active']:
            raise WindowUnavailable('MAINTENANCE_ACTIVE')

    def hold(reason):
        return None, 0, reason

    def capture_pending(session, budget):
        if window.timing is None:
            return awaiting_capture(session, budget)
        evidence = {}
        pending = awaiting_capture(session, budget, evidence=evidence)
        if pending:
            window.timing.point['last_restore_capture'] = dict(evidence, at=clock().isoformat())
        return pending

    def competing_bytes(session, accounted, stamp):
        queue = main.TransferQueueItem
        leases = session.execute(select(queue.id, queue.size_bytes, queue.dispatch_batch_id, queue.lease_expires_at)
            .where(queue.state == 'LEASED', queue.id != item_id).limit(restore_slack.MAX_ACTIVE)).all()
        if len(leases) >= restore_slack.MAX_ACTIVE:
            return None
        return priority.unobserved_bytes(leases, accounted, stamp)

    def issue_hold(upload, grant, intent, *, first_size=None):
        try:
            return read_issue_hold(upload, grant, intent, first_size=first_size)
        except SQLAlchemyError:
            # No call has started. An inconclusive check is a cooperative
            # hold, not an ambiguous remote write or a consumed retry.
            return 'CONTROLLER_UNAVAILABLE'

    def read_issue_hold(upload, grant, intent, *, first_size):
        # Bounded reads per Express write, after any slow source read.
        # Do not hold an SQL transaction or lock while calling the provider.
        if not priority.dispatch_capable() or pause_requested():
            return 'DISPATCH_PAUSED'
        q, w, s, p, settings = (main.TransferQueueItem, main.Wave, main.Source,
                                 main.MigrationProject, main.RuntimeSettings)
        obj, policy = main.ObjectRecord, priority.policies.c
        auth = main.aws_auth_blocker.blocks.c
        with sessions() as session:
            if session.get_bind().dialect.name == 'postgresql':
                # The pinned lease, batch identity and physical samples
                # must all come from the same read snapshot.
                session.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
                # Start with the single leased queue row, then follow primary
                # keys. Avoid planning permutations of seven joined tables
                # for each parallel part. Local to this read-only transaction.
                bound_pilot_reads(session, ordered_joins=True)
            from app.express_dispatch_control import active_window
            approved = None
            active = priority.active_wave(w)
            if imported:
                active = w.status.in_(COPY_STATES) & w.restore_reapproval_required.is_(False)
                if not dispatch_revision or revision(session) != dispatch_revision:
                    return 'DISPATCH_PAUSED'
            else:
                window = active_window(session)
                if not window or dispatch_revision is None or window.revision != dispatch_revision:
                    return 'DISPATCH_PAUSED'
                approved = window.batch if priority.ui_build() else priority.APPROVED_BATCH
                if priority.ui_build() and approved is None:
                    return 'DISPATCH_PAUSED'
            if grant is None:
                # Upload creation has a marker but no part/commit grant yet.
                fence = ~select(reservation.c.id).exists() & priority.empty_multipart_checkpoint(obj)
            else:
                reserved = select(reservation.c.id).where(
                    reservation.c.id == 1, reservation.c.item_id == item_id,
                    reservation.c.lease_token == lease_token, reservation.c.token == grant.token,
                    reservation.c.part_count == grant.part_count,
                    reservation.c.reserved_bytes == grant.reserved_bytes)
                if intent is not None:
                    reserved = reserved.where(commit_only(),
                        select(commit_intent.c.token).filter_by(**intent).exists())
                else:
                    reserved = reserved.where(
                        _exact_parts(grant.token, grant.requests),
                        ~select(commit_intent.c.token).where(commit_intent.c.token == grant.token).exists())
                fence = reserved.exists()
            finalizing = imported and intent is not None and grant is not None and not grant.part_count
            budget_current = (true() if finalizing else
                              priority.publication_query(*admitted_publication).exists())
            row = session.execute(select(
                q.lease_expires_at, active.label('active_wave'),
                priority.active_owner(s, p).label('active_owner'),
                (settings.continuous_transfer_drain_requested | s.continuous_transfer_drain_requested
                 | p.continuous_transfer_drain_requested).label('draining'),
                Bundle('identity', *(getattr(obj, name) for name in (*object_fields, 'is_current_revision',
                    'storage_class', 'archive_status', 'restore_requested_at', 'restore_expires_at',
                    'multipart_upload_id', 'multipart_upload_marker', 'multipart_part_size'))),
                Bundle('route', *(getattr(s, name) for name in ROUTE_FIELDS)),
                policy.priority, main.source_region_aligned_condition().label('route_ready'),
                settings.max_throughput_mbps,
                select(auth.context_key).where(
                    auth.context_key == admitted_auth_key, auth.state == 'BLOCKED').exists().label('auth_blocked'),
                settings.continuous_transfer_min_buffer_seconds,
                budget_current.label('budget_current'),
                Bundle('scope_item', q.id, q.wave_id, q.project_id, q.source_id, q.dispatch_batch_id),
                Bundle('dispatch', q.size_bytes, q.restore_expires_at, obj.state,
                       priority.no_delivery_evidence(obj, q).label('undelivered')),
                select(maintenance.control.c.active).where(
                    maintenance.control.c.id == 1).scalar_subquery().label('maintenance_active'),
            ).select_from(q).join(w, w.id == q.wave_id)
                .join(s, (s.id == q.source_id) & (s.id == w.source_id))
                .join(p, (p.id == q.project_id) & (p.id == s.migration_project_id))
                .join(obj, (obj.id == q.object_id) & (obj.source_id == s.id) & (obj.wave_id == w.id))
                .outerjoin(priority.policies, (policy.wave_id == w.id) & (policy.source_id == s.id)
                           & (policy.pipeline_run_id == w.pipeline_run_id)
                           & (policy.configuration_id == w.creation_configuration_id))
                .join(settings, settings.id == 1)
                .where(q.id == item_id, q.lease_token == lease_token, q.state == 'LEASED', fence)).first()
            if row and row.maintenance_active is not False:
                return 'MAINTENANCE_ACTIVE'
            if row and not row.budget_current:
                # Only a verified successor may confirm a still-live part
                # grant. Never extend the original issuance deadline.
                if not imported or grant is None or intent is not None or not grant.part_count:
                    return 'NEW_INPUT'
                replacement = priority.published(session, claim=False)
                if (not replacement or replacement['generation'] != admitted_publication[0]
                        or replacement['version'] <= admitted_publication[1]):
                    return 'NEW_INPUT'
                fresh = replacement['payload']
                if (not fresh.get('sample_basis') or fresh.get('reason') != 'OBSERVED'
                        or restore_slack.timestamp(replacement['computed_at']) != restore_slack.timestamp(fresh.get('observed_at'))
                        or restore_slack.bandwidth_limit_changed(fresh, admitted_limit)
                        or capture_pending(session, fresh)):
                    return 'NEW_INPUT'
                batches = (fresh.get('occupancy') or {}).get('batches')
                if not isinstance(batches, dict) or fresh['occupancy'].get('leased_objects') != len(batches):
                    return 'OCCUPANCY_UNCERTAIN'
                peer = competing_bytes(session, batches, clock())
                if peer is None:
                    return 'OCCUPANCY_UNCERTAIN'
                stamp = clock()
                if (restore_slack.simulate(fresh, grant.reserved_bytes + peer, stamp) != 'WOULD_FIT'
                        or not restore_slack.checkpoint_fits(fresh, grant.reserved_bytes + peer, stamp,
                            min(grant.valid_until, restore_slack.timestamp(fresh['valid_until'])),
                            DISPATCH_CHECKPOINT_GUARD_SECONDS, competing_bytes=peer)):
                    return 'NEW_INPUT'
            # The lease token alone does not prove that the item still
            # represents the same in-flight, restore-free copy.
            if row and ((row.scope_item.project_id, row.scope_item.source_id, row.scope_item.wave_id) != pinned_scope
                        or row.scope_item.dispatch_batch_id != pinned_batch
                        or row.dispatch.size_bytes != row.identity.size_bytes
                        or (not imported and row.dispatch.restore_expires_at is not None)
                        or not row.dispatch.undelivered or row.dispatch.state != admitted_state):
                return 'SCOPE_CHANGED'
            if row and approved is not None and not approved.matches_item(session, row.scope_item):
                return 'PILOT_SCOPE_UNVERIFIED'
            if row and intent is not None and intent['dispatch_fingerprint'] != dispatch_fingerprint(
                    row.scope_item, row.identity, row.route):
                return 'COMMIT_IDENTITY_CHANGED'
            samples_changed = False
            if row and not finalizing and row.budget_current and admitted_sample_basis is not None:
                samples = restore_slack.recent_samples(session.connection())
                samples_changed = (len(samples) != restore_slack.SAMPLES
                                   or restore_slack.sample_basis(samples) != admitted_sample_basis)
            if row and not finalizing and not samples_changed:
                if capture_pending(session, {'observed_submissions': admitted_submissions}):
                    return 'RESTORE_CAPTURE_PENDING'
                if priority.risk_pending(session, row, clock()):
                    return 'RESTORE_RISK'
                extra = competing_bytes(session, admitted_batches, clock())
        # Scope and risk checks used a repeatable snapshot. Recheck
        # authority independently, before the final lease and time checks.
        with sessions() as session:
            if revision(session) != dispatch_revision:
                return 'DISPATCH_PAUSED'
        # A shortened lease invalidates the original time budget. A renewal
        # never extends the issue cutoff already armed for this batch.
        if (not row or row.lease_expires_at is None or restore_slack.timestamp(row.lease_expires_at) <= clock()
                or (admitted_lease_until and restore_slack.timestamp(row.lease_expires_at) < admitted_lease_until)):
            return 'LEASE_LOST'
        if not row.active_wave or not row.active_owner:
            return 'DISPATCH_PAUSED'
        if row.draining:
            return 'DRAINING'
        current = row.identity
        if (pinned_object != object_identity(current)
                or pinned_route != route_identity(row.route) or not current.is_current_revision):
            return 'SCOPE_CHANGED'
        if not imported and (row.priority != 0 or current.storage_class != 'STANDARD' or current.archive_status
                or current.restore_requested_at is not None or current.restore_expires_at is not None):
            return 'SCOPE_CHANGED'
        if not row.route_ready or admitted_auth_key is None or row.auth_blocked:
            return 'ROUTE_UNAVAILABLE'
        if upload != (current.multipart_upload_id, current.multipart_upload_marker, current.multipart_part_size):
            return 'EXPRESS_UPLOAD_CHANGED'
        if finalizing:
            return None
        if row.max_throughput_mbps != admitted_limit:
            return 'BANDWIDTH_LIMIT_CHANGED'
        if samples_changed:
            return 'NEW_INPUT'
        if extra is None:
            return 'OCCUPANCY_UNCERTAIN'
        if grant is None:
            if type(first_size) is not int or first_size <= 0:
                return 'UNKNOWN_SIZE'
            now = restore_slack.timestamp(clock())
            until = min(admitted_lease_until, restore_slack.timestamp(admitted_budget['valid_until']))
            if imported:
                until = min(until, dispatch_revision)
            if not restore_slack.timestamp(admitted_budget['observed_at']) <= now < until:
                return 'STALE_BUDGET'
            if not restore_slack.checkpoint_fits(
                    admitted_budget, first_size + max(extra, admitted_extra), now, until,
                    DISPATCH_CHECKPOINT_GUARD_SECONDS,
                    competing_bytes=max(extra, admitted_extra) if imported else 0,
                    covered_bytes=min(first_size, admitted_budget['creation_coverage'])):
                if imported:
                    return checkpoint_hold(admitted_budget, first_size + max(extra, admitted_extra),
                        min(first_size, admitted_budget['creation_coverage']), now, until,
                        DISPATCH_CHECKPOINT_GUARD_SECONDS)
                return 'INSUFFICIENT_SLACK'
            return None
        # Reprice the entire batch, not just this part. A departing peer
        # never extends the original cutoff enforced by the issuance fence.
        now = restore_slack.timestamp(clock())
        if extra > admitted_extra and not restore_slack.checkpoint_fits(
                admitted_budget, grant.reserved_bytes + extra, now, grant.valid_until,
                DISPATCH_CHECKPOINT_GUARD_SECONDS, covered_bytes=grant.covered_bytes,
                competing_bytes=extra if imported else 0):
            if imported:
                return checkpoint_hold(admitted_budget, grant.reserved_bytes + extra, grant.covered_bytes,
                                       now, grant.valid_until, DISPATCH_CHECKPOINT_GUARD_SECONDS)
            return 'INSUFFICIENT_SLACK'
        return None

    def observe(session, *, parts=False, finalize=False):
        nonlocal pinned_object, pinned_route, pinned_batch, pinned_scope, admitted_state, admitted_limit, admitted_auth_key
        nonlocal admitted_sample_basis, admitted_lease_until, admitted_submissions
        nonlocal admitted_batches, admitted_budget, admitted_extra, admitted_publication
        item = session.get(main.TransferQueueItem, item_id)
        if (not item or item.state != 'LEASED' or item.lease_token != lease_token
                or not item.lease_expires_at or restore_slack.timestamp(item.lease_expires_at) <= clock()):
            return hold('LEASE_LOST')
        if not imported:
            permitted, approved = priority.dispatch_scope(session)
            if not permitted or (approved is not None and not approved.matches_item(session, item)):
                return hold('PILOT_SCOPE_UNVERIFIED')
        obj = session.get(main.ObjectRecord, item.object_id)
        wave = session.get(main.Wave, item.wave_id)
        source = session.get(main.Source, item.source_id)
        if (not obj or not wave or not source or source.archived_at or wave.source_id != source.id
                or source.migration_project_id is None or source.migration_project_id != item.project_id
                or wave.status not in (COPY_STATES if imported else priority.TRANSFER_STATES)
                or wave.restore_reapproval_required is not False
                or obj.state not in ('RESTORED', 'TRANSFERRING') or obj.size_bytes != item.size_bytes
                or item.transferred_at is not None or priority.has_delivery_evidence(obj)
                or (source.s3_bucket, source.destination_bucket) != (source_bucket, destination_bucket)
                or (not imported and item.restore_expires_at) or (obj.multipart_upload_id and not obj.multipart_upload_marker)):
            return hold('SCOPE_CHANGED')
        try:
            if imported:
                eligible = dispatch_revision and revision(session) == dispatch_revision
            else:
                policy = priority.for_wave(session, wave)
                eligible = policy and priority.eligible(policy, source, obj)
        except (TypeError, ValueError):
            eligible = False
        if not eligible:
            return hold('SCOPE_CHANGED')
        identity, route = object_identity(obj), route_identity(source)
        scope = (item.project_id, item.source_id, item.wave_id)
        if pinned_object is not None and (pinned_object != identity or pinned_route != route or pinned_scope != scope
                                          or pinned_batch != item.dispatch_batch_id):
            return hold('SCOPE_CHANGED')
        pinned_scope = scope
        pinned_object, pinned_route, pinned_batch = identity, route, item.dispatch_batch_id
        admitted_state = obj.state
        project = session.get(main.MigrationProject, item.project_id)
        settings = session.get(main.RuntimeSettings, 1)
        if (not settings or not project or project.archived_at or project.status == 'PAUSED'
                or source.status == 'PAUSED'):
            return hold('DISPATCH_PAUSED')
        if main.continuous_transfer_drain_requested(session, source.id):
            return hold('DRAINING')
        if not main.source_region_alignment(source)['ready']:
            return hold('ROUTE_UNAVAILABLE')
        auth_context = main.aws_auth_blocker.context(source)
        if not auth_context or main.aws_auth_blocker.is_blocked(session, source):
            return hold('ROUTE_UNAVAILABLE')
        if finalize:
            if not imported or not obj.multipart_upload_id or not obj.multipart_upload_marker:
                return hold('COMMIT_IDENTITY_UNAVAILABLE')
            admitted_auth_key = auth_context['context_key']
            admitted_lease_until = restore_slack.timestamp(item.lease_expires_at)
            return None, 0, None
        from app.express_admission_trace import trace
        details = {}
        with trace(details):
            if imported and parts and not obj.multipart_upload_id:
                # Preflight has no issuance rights. Creation rechecks the
                # publication identity immediately before the provider call.
                point = priority.published(session, claim=False)
            elif parts and obj.multipart_upload_id:
                point = priority.published(session, claim=True, inflight_parts=True)
            else:
                point = priority.published(session, claim=True)
        if window.timing is not None:
            window.timing.point['publication'] = details
        budget = point.get('payload') if point else None
        if (not point or point.get('availability') != 'AVAILABLE' or not point.get('generation')
                or type(point.get('version')) is not int or point['version'] < 0 or not budget):
            return hold('UNAVAILABLE')
        try:
            observed = restore_slack.timestamp(budget.get('observed_at'))
            until = restore_slack.timestamp(budget.get('valid_until'))
            valid = (restore_slack.timestamp(point.get('computed_at')) == observed
                     and observed <= clock() < until <= observed + restore_slack.TTL)
        except (ValueError, TypeError, AttributeError, ArithmeticError):
            valid = False
        if not valid:
            return hold('UNKNOWN_VERSION')
        if restore_slack.bandwidth_limit_changed(budget, settings.max_throughput_mbps):
            return hold('BANDWIDTH_LIMIT_CHANGED')
        if capture_pending(session, budget):
            return hold('RESTORE_CAPTURE_PENDING')
        stamp = clock()
        if priority.risk_pending(session, settings, stamp):
            return hold('RESTORE_RISK')
        busy = budget.get('occupancy') or {}
        accounted = busy.get('batches')
        if (not isinstance(accounted, dict) or len(accounted) > restore_slack.MAX_ACTIVE
                or busy.get('leased_objects') != len(accounted)):
            return hold('OCCUPANCY_UNCERTAIN')
        if str(item.id) in accounted:
            previous = accounted[str(item.id)]
            if type(previous) is not int or previous <= 0:
                return hold('OCCUPANCY_UNCERTAIN')
            if previous != item.dispatch_batch_id:
                # Only our token-fenced STANDARD lease can replace an older
                # batch here. Retain the old charge and price the new work
                # in full (covered_standard_bytes rejects the old batch).
                if (not imported or obj.storage_class != 'STANDARD'
                        or type(item.dispatch_batch_id) is not int or item.dispatch_batch_id <= previous):
                    return hold('OCCUPANCY_UNCERTAIN')
        extra = competing_bytes(session, accounted, stamp)
        if extra is None:
            return hold('OCCUPANCY_UNCERTAIN')
        admitted_limit = settings.max_throughput_mbps
        admitted_auth_key = auth_context['context_key']
        admitted_sample_basis = budget.get('sample_basis')
        admitted_submissions = list(budget.get('observed_submissions', []))
        admitted_batches = dict(accounted)
        admitted_budget = {key: budget.get(key) for key in (
            'observed_at', 'valid_until', 'conservative_mbps', 'minimum_slack_seconds')}
        admitted_budget['creation_coverage'] = covered_standard_bytes(busy, item) if obj.storage_class == 'STANDARD' else 0
        admitted_extra = extra
        admitted_publication = (point['generation'], point['version'], point['computed_at'])
        admitted_lease_until = restore_slack.timestamp(item.lease_expires_at)
        return budget, extra, None

    window = DurableWindow(sessions, item_id, lease_token, observe=observe, clock=clock,
                         observe_parts=(lambda db: observe(db, parts=True)) if imported else None,
                         observe_commit=(lambda db: observe(db, finalize=True)) if imported else None,
                         checkpoint_guard_seconds=DISPATCH_CHECKPOINT_GUARD_SECONDS, barrier=barrier,
                         issue_hold=issue_hold, delivery_guard=delivery_guard, import_run_id=import_run_id)
    return window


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
    requests = evidence.requests
    if (not isinstance(requests, tuple) or len(requests) > MAX_BATCH_PARTS
            or any(not isinstance(part, PartRequest) or type(part.part_number) is not int
                   or not 1 <= part.part_number <= 10000 or type(part.size_bytes) is not int
                   or not 0 < part.size_bytes < 2**63 or not isinstance(part.upload_id, str)
                   or not part.upload_id or not isinstance(part.client_request_id, str)
                   or not part.client_request_id for part in requests)
            or len({part.part_number for part in requests}) != len(requests)
            or len({part.client_request_id for part in requests}) != len(requests)
            or len({part.upload_id for part in requests}) > 1):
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
    if session.scalar(select(commit_intent.c.token).where(commit_intent.c.token == token)):
        return False  # An armed commit must be reconciled together with delivery.
    return settle(session, item_id, lease_token, token, requests=requests, recovery=True)


@dataclass(frozen=True)
class RecoveryEvidence:
    item_id: int
    lease_token: str
    token: str
    worker_fenced: bool
    remote_settled: bool
    requests: tuple[PartRequest, ...] = ()
