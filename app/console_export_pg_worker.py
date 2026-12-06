"""Private executor for ONE explicitly enrolled detailed CSV job.

The caller supplies an independent worker/process: this is not an HTTP handler,
Root turn, startup hook, dispatcher, schema installer or automatic retry loop.
Partial native snapshots are never resumed. A separate committed cleanup must
retire the old attempt before another call can start the same job.
"""
from dataclasses import dataclass, field
import hashlib
import math
import time

from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError

from app import console_export_jobs as jobs, console_export_resources as resources
from app import console_export_pg_attempts as attempts, console_export_pg_csv as csv
from app import console_export_pg_snapshot as snapshots
from app import console_export_store as files


# Held by the ACTUAL read transaction, not a heartbeat or separate supervisor
# connection. Losing it therefore ends that reader's transaction as well.
SLOT_KEY = int.from_bytes(hashlib.sha256(b'raijin.detailed-export.reader-slot.v1').digest()[:8], 'big', signed=True)
PERMANENT = frozenset({'EXPORT_SOURCE_NOT_FOUND', 'EXPORT_PROJECT_NOT_FOUND',
    'EXPORT_WAVE_NOT_FOUND', 'EXPORT_SOURCE_PREFIXES_INVALID', 'EXPORT_BYTE_ADMISSION_EXCEEDED'})


@dataclass(frozen=True)
class Limits:
    snapshot: snapshots.Limits = field(default_factory=snapshots.Limits)
    # Output pacing, NOT a server physical-I/O/CPU limit. One part of burst.
    bytes_per_second: int = 16 * 1024**2

    def __post_init__(self):
        if (not isinstance(self.snapshot, snapshots.Limits) or type(self.bytes_per_second) is not int
                or not 65536 <= self.bytes_per_second <= 1024**3):
            raise jobs.Unavailable('EXPORT_NATIVE_WORKER_LIMITS_INVALID')


def _code(error):
    # Never forward a SQL statement, path, credentials, CSV contents or a
    # callback's arbitrary exception text to persistent job/public metadata.
    value = str(error)
    if isinstance(error, (jobs.Unavailable, snapshots.Unavailable, files.Unavailable)) and (
            value.startswith('EXPORT_') and len(value) <= 64 and all(c.isupper() or c.isdigit() or c == '_' for c in value)):
        return value
    return 'EXPORT_NATIVE_EXECUTION_FAILED'


def _timeouts(connection, limits):
    snapshots._timeouts(connection, limits.snapshot)


def _space(config, policy):
    config.store.verify_identity(config.storage_identity)
    if config.store.available_bytes() < policy.min_free_bytes + 2 * files.PART_BYTES:
        raise jobs.Unavailable('EXPORT_STORAGE_HEADROOM_LOW')


def _retire(engine, participant, config, limits):
    # An old process must NEVER fence a newer epoch after cleanup/restart.
    with engine.begin() as connection:
        _timeouts(connection, limits)
        _job, current, _allocation = attempts._locked(connection, participant.identity, config)
        if current is not None and (current['epoch'], current['attempt_id']) == (participant.epoch, participant.attempt_id):
            attempts.interrupt(connection, participant.identity, config)


def _part(engine, snapshot, participant, config, limits, body, *, ordinal, offset, rows):
    snapshot.check()
    with engine.begin() as connection:
        _timeouts(connection, limits)
        policy = resources.state(connection)['policy']
        _space(config, policy)
        descriptor = files.Part(ordinal, len(body), hashlib.sha256(body).hexdigest())
        checkpoint = {'attempt': participant.attempt_id, 'offset': offset, 'rows': rows}
        lease = jobs.plan_part(connection, participant.lease, descriptor, checkpoint)
    participant.lease = lease
    # The committed intent MUST precede any physical part publication.
    snapshot.check()
    with engine.begin() as connection:
        _timeouts(connection, limits)
        config.store.create_job(participant.identity)
        lease = jobs.commit_part(connection, participant.lease, config.store, body, verifier=participant.verifier)
    participant.lease = lease


def _build(engine, snapshot, participant, config, limits, job, *, clock, sleep):
    if snapshot._bounded_one(select(func.pg_try_advisory_xact_lock(SLOT_KEY)))[0] is not True:
        raise jobs.Unavailable('EXPORT_NATIVE_READER_BUSY')
    stream = csv.Stream(snapshot, job['kind'], job['scope_id'])
    iterator = stream.chunks()
    pending = bytearray()
    total = rows = ordinal = 0
    started = clock()
    last_check = started

    def check():
        nonlocal last_check
        snapshot._check_local()
        current = clock()
        if current - last_check >= .25:
            snapshot.check()
            last_check = current

    def publish(body):
        nonlocal ordinal
        # Pacing waits remain interruptible by stop/maintenance/cancellation.
        while True:
            check()
            delay = total / limits.bytes_per_second - (clock() - started)
            if not math.isfinite(delay):
                raise jobs.Unavailable('EXPORT_NATIVE_CLOCK_INVALID')
            if delay <= 0:
                break
            sleep(min(.05, delay))
        _part(engine, snapshot, participant, config, limits, body,
            ordinal=ordinal, offset=total, rows=rows)
        ordinal += 1

    try:
        for chunk in iterator:
            # Providers already perform the DB barrier between bounded
            # batches/fragments. Do not reflect/lock the journal per CSV row.
            check()
            if (type(chunk) is not csv.Chunk or type(chunk.body) is not bytes
                    or not 0 < len(chunk.body) <= csv.CHUNK_BYTES or not jobs._int(chunk.rows)):
                raise jobs.Unavailable('EXPORT_NATIVE_CHUNK_INVALID')
            if total + len(chunk.body) > job['byte_limit']:
                raise jobs.Unavailable('EXPORT_BYTE_ADMISSION_EXCEEDED')
            cursor = 0
            while cursor < len(chunk.body):
                length = min(files.PART_BYTES - len(pending), len(chunk.body) - cursor)
                pending.extend(chunk.body[cursor:cursor + length])
                cursor += length
                total += length
                if cursor == len(chunk.body):
                    rows += chunk.rows
                if len(pending) == files.PART_BYTES:
                    publish(bytes(pending))
                    pending.clear()
        if not stream.complete or (stream.rows, stream.size_bytes) != (rows, total):
            raise jobs.Unavailable('EXPORT_NATIVE_EOF_UNPROVEN')
        if pending:
            publish(bytes(pending))
            pending.clear()
        snapshot.check()
        with engine.begin() as connection:
            _timeouts(connection, limits)
            return participant.finish(connection, rows=rows, size_bytes=total, config=config)
    except BaseException as error:
        if _code(error) in PERMANENT:
            with engine.begin() as connection:
                _timeouts(connection, limits)
                jobs.fail(connection, participant.lease, _code(error))
        raise
    finally:
        iterator.close()


def execute(engine, identity, config, *, limits=None, stop=None, clock=time.monotonic, sleep=time.sleep):
    """Generate/sign a previously enrolled job, or fence its partial attempt.

    Failed/interrupted output stays charged until the existing proven cleanup.
    This function never runs a different job or restarts against a new snapshot.
    Only the standalone executor's call path should invoke this private API.
    """
    limits = Limits() if limits is None else limits
    if not isinstance(limits, Limits):
        raise jobs.Unavailable('EXPORT_NATIVE_WORKER_LIMITS_INVALID')
    if engine.dialect.name != 'postgresql' or engine.dialect.driver != 'psycopg':
        raise jobs.Unavailable('EXPORT_SNAPSHOT_POSTGRES_REQUIRED')
    if config.storage_identity is None:
        raise jobs.Unavailable('EXPORT_STORE_IDENTITY_REQUIRED')
    participant = None
    try:
        if stop is not None and stop():
            raise snapshots.Unavailable('EXPORT_SNAPSHOT_STOPPED')
        with engine.begin() as connection:
            _timeouts(connection, limits)
            job, _previous, _allocation = attempts._locked(connection, identity, config)
            _space(config, resources.state(connection)['policy'])
            participant = attempts.begin(connection, identity, config)
        with snapshots.Snapshot(engine, limits=limits.snapshot, participant=participant, stop=stop, clock=clock) as snapshot:
            return _build(engine, snapshot, participant, config, limits, job, clock=clock, sleep=sleep)
    except BaseException as error:
        if participant is not None:
            try:
                _retire(engine, participant, config, limits)
            except (SQLAlchemyError, jobs.Unavailable):
                # Durable OPENING/READING plus the per-job transaction guard
                # remain the evidence for the supervisor; never clear them
                # on uncertainty, and never release quota here.
                raise jobs.Unavailable('EXPORT_NATIVE_RECOVERY_PENDING') from None
        if isinstance(error, (KeyboardInterrupt, SystemExit)):
            raise
        raise jobs.Unavailable(_code(error)) from None
