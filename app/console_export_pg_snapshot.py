"""Private, maintenance-tracked PostgreSQL snapshot for detailed exports.

This is a data transport boundary, NOT a job dispatcher or a Root producer.
No enrollment, schema installation, artifact publication or automatic retry
occurs here. A lost connection cannot be replaced within an attempt.

Providers must project bounded cells/fragments: a server-side cursor bounds
the number of rows buffered, not the size of an arbitrary Text value. The
dedicated producer, attempt journal and public adapters are separate work.
"""

from dataclasses import asdict, dataclass
from datetime import timezone
import math
import time
from uuid import uuid4

from sqlalchemy import delete, insert, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.sql.selectable import Select

from app import maintenance


COMPONENT = 'console-detailed-export'
PROTOCOL = 1


class Unavailable(ValueError):
    """Stable, sanitized code; never embed SQL, a URL or source contents."""


@dataclass(frozen=True)
class Limits:
    statement_timeout_ms: int = 2000
    lock_timeout_ms: int = 250
    idle_timeout_ms: int = 30000
    lifetime_seconds: float = 21600
    batch_rows: int = 512

    def __post_init__(self):
        integers = (
            (self.statement_timeout_ms, 1, 30000),
            (self.lock_timeout_ms, 1, self.statement_timeout_ms),
            (self.idle_timeout_ms, 1, 300000),
            (self.batch_rows, 1, 8192),
        )
        if (any(type(value) is not int or not low <= value <= high
                for value, low, high in integers)
                or type(self.lifetime_seconds) not in (int, float)
                or not math.isfinite(self.lifetime_seconds)
                or not .01 <= self.lifetime_seconds <= 86400):
            raise Unavailable('EXPORT_SNAPSHOT_LIMITS_INVALID')


@dataclass(frozen=True)
class Provenance:
    protocol: int
    producer: str
    attempt_id: str
    snapshot_sha256: str
    backend_pid: int
    backend_started_at: str
    sampled_at: str
    isolation_level: str
    read_only: bool

    def document(self):
        # A native snapshot identity, deliberately NOT jobs.POINT_KEYS v1.
        return asdict(self)


def _timeouts(connection, limits, remaining_ms=None):
    timeout = limits.statement_timeout_ms
    if remaining_ms is not None:
        timeout = min(timeout, remaining_ms)
    connection.execute(text("SELECT set_config('statement_timeout', :statement, true), "
        "set_config('lock_timeout', :lock, true)"),
        {'statement': str(timeout), 'lock': str(min(limits.lock_timeout_ms, timeout))})


class Snapshot:
    """Single-use context; control transactions never share its data connection.

    Normal completion/interruption rolls back the read transaction BEFORE
    acknowledging maintenance. Unknown connection death keeps the durable
    operation registered: the future attempt supervisor must prove the old
    backend/snapshot gone, not expire it by lease/heartbeat alone.
    """

    def __init__(self, engine, *, limits=None, stop=None, clock=time.monotonic, participant=None):
        self.engine = engine
        self.limits = Limits() if limits is None else limits
        if not isinstance(self.limits, Limits):
            raise Unavailable('EXPORT_SNAPSHOT_LIMITS_INVALID')
        if engine.dialect.name != 'postgresql' or engine.dialect.driver != 'psycopg':
            raise Unavailable('EXPORT_SNAPSHOT_POSTGRES_REQUIRED')
        self._stop = stop or (lambda: False)
        self._clock = clock
        self._connection = None
        self._read_transaction = None
        self._result = None
        self._used = False
        self._closed = False
        self._generation = None
        self._deadline = None
        self._participant = participant
        self.operation_id = None
        self.provenance = None
        self.acknowledged = False

    def _register(self):
        with self.engine.begin() as connection:
            _timeouts(connection, self.limits, self._remaining_ms())
            # No implicit seeding/repair of missing maintenance evidence.
            current = connection.execute(select(maintenance.control).where(
                maintenance.control.c.id == 1).with_for_update()).mappings().first()
            if current is None:
                raise Unavailable('EXPORT_SNAPSHOT_MAINTENANCE_UNKNOWN')
            if current['active']:
                raise Unavailable('EXPORT_SNAPSHOT_MAINTENANCE')
            token = uuid4().hex
            connection.execute(insert(maintenance.operations).values(id=token,
                component=COMPONENT, process_id=maintenance.PROCESS_ID,
                generation=current['generation'], started_at=maintenance.now()))
            if self._participant is not None:
                self._participant.registered(connection, token, current['generation'])
            generation = current['generation']
        # Expose the token only after the registration transaction commits.
        self.operation_id = token
        self._generation = generation

    def _remaining_ms(self):
        remaining = self._deadline - self._clock()
        if remaining <= 0:
            raise Unavailable('EXPORT_SNAPSHOT_DEADLINE')
        return max(1, math.ceil(remaining * 1000))

    def _check_local(self):
        """Cheap transport guard; does NOT replace the control/batch barrier."""
        if self._closed or self._connection is None:
            raise Unavailable('EXPORT_SNAPSHOT_CLOSED')
        if self._connection.get_transaction() is not self._read_transaction:
            raise Unavailable('EXPORT_SNAPSHOT_TRANSACTION_LOST')
        self._remaining_ms()
        if self._stop():
            raise Unavailable('EXPORT_SNAPSHOT_STOPPED')

    def check(self):
        self._check_local()
        try:
            # A new control transaction sees maintenance committed AFTER the
            # long data snapshot. A generation change also fences an enter/exit
            # pair which happened entirely between two batches.
            with self.engine.begin() as connection:
                _timeouts(connection, self.limits, self._remaining_ms())
                current = connection.execute(select(maintenance.control.c.active,
                    maintenance.control.c.generation).where(
                    maintenance.control.c.id == 1)).first()
            if current is None:
                raise Unavailable('EXPORT_SNAPSHOT_MAINTENANCE_UNKNOWN')
            if current.active or current.generation != self._generation:
                raise Unavailable('EXPORT_SNAPSHOT_MAINTENANCE')
            if self._participant is not None:
                with self.engine.begin() as connection:
                    _timeouts(connection, self.limits, self._remaining_ms())
                    self._participant.check(connection)
        except SQLAlchemyError:
            raise Unavailable('EXPORT_SNAPSHOT_CONTROL_UNAVAILABLE') from None

    def __enter__(self):
        if self._used:
            raise Unavailable('EXPORT_SNAPSHOT_SINGLE_USE')
        self._used = True
        self._deadline = self._clock() + self.limits.lifetime_seconds
        try:
            if self._stop():
                raise Unavailable('EXPORT_SNAPSHOT_STOPPED')
            self._register()
            # Keep the checked-out handle even if applying driver isolation
            # options fails, so that the exception path can always close it.
            self._connection = self.engine.connect()
            self._connection = self._connection.execution_options(
                isolation_level='REPEATABLE READ', postgresql_readonly=True,
                postgresql_deferrable=False)
            self._read_transaction = self._connection.begin()
            _timeouts(self._connection, self.limits, self._remaining_ms())
            if self._participant is not None:
                guarded = self._connection.scalar(text('SELECT pg_try_advisory_xact_lock(:key)'),
                    {'key': self._participant.guard_key})
                if not guarded:
                    raise Unavailable('EXPORT_SNAPSHOT_GUARD_BUSY')
            self._connection.execute(text("SELECT "
                "set_config('idle_in_transaction_session_timeout', :idle, true), "
                "set_config('max_parallel_workers_per_gather', '0', true), "
                "set_config('work_mem', '4MB', true)"),
                {'idle': str(self.limits.idle_timeout_ms)})
            row = self._connection.execute(text("SELECT "
                "encode(sha256(convert_to(pg_current_snapshot()::text, 'UTF8')), 'hex') AS digest, "
                "pg_backend_pid() AS pid, transaction_timestamp() AS sampled_at, "
                "(SELECT backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid()) AS backend_start, "
                "current_setting('transaction_isolation') AS isolation, "
                "current_setting('transaction_read_only') AS read_only")).mappings().one()
            if row['isolation'] != 'repeatable read' or row['read_only'] != 'on' or row['backend_start'] is None:
                raise Unavailable('EXPORT_SNAPSHOT_ISOLATION_INVALID')
            self.provenance = Provenance(PROTOCOL, 'postgresql-repeatable-read',
                self._participant.attempt_id if self._participant is not None else uuid4().hex,
                row['digest'], row['pid'],
                row['backend_start'].astimezone(timezone.utc).isoformat(),
                row['sampled_at'].astimezone(timezone.utc).isoformat(),
                'REPEATABLE READ', True)
            if self._participant is not None:
                with self.engine.begin() as connection:
                    _timeouts(connection, self.limits, self._remaining_ms())
                    self._participant.opened(connection, self.provenance)
            self.check()
            return self
        except SQLAlchemyError:
            self.close()
            raise Unavailable('EXPORT_SNAPSHOT_OPEN_FAILED') from None
        except BaseException:
            self.close()
            raise

    def batches(self, statement, parameters=None, *, batch_rows=None):
        """Server-cursor batches of a provider's bounded SQL projections.

        Does not accept arbitrary statement strings/DML, buffer the entire
        result, or reconnect/restart on error. Output byte quotas and encoding
        belong to the producer; this primitive is not a public CSV adapter.
        """
        if not isinstance(statement, Select):
            raise Unavailable('EXPORT_SNAPSHOT_SELECT_REQUIRED')
        if batch_rows is not None and (type(batch_rows) is not int or batch_rows < 1):
            raise Unavailable('EXPORT_SNAPSHOT_BATCH_INVALID')
        batch_rows = self.limits.batch_rows if batch_rows is None else min(self.limits.batch_rows, batch_rows)
        self.check()
        if self._result is not None:
            raise Unavailable('EXPORT_SNAPSHOT_CURSOR_BUSY')
        try:
            _timeouts(self._connection, self.limits, self._remaining_ms())
            self._result = self._connection.execute(statement, parameters or {},
                execution_options={'stream_results': True,
                    'max_row_buffer': batch_rows, 'yield_per': batch_rows})
            while True:
                self.check()
                _timeouts(self._connection, self.limits, self._remaining_ms())
                batch = self._result.fetchmany(batch_rows)
                if not batch:
                    return
                yield batch
        except SQLAlchemyError:
            raise Unavailable('EXPORT_SNAPSHOT_READ_FAILED') from None
        finally:
            if self._result is not None:
                result, self._result = self._result, None
                try:
                    result.close()
                except SQLAlchemyError:
                    # close() must still inspect/rollback the connection and
                    # must not turn a failed cleanup into acknowledgement.
                    self._connection.invalidate()

    def _bounded_one(self, statement, parameters=None):
        """Private metadata/fragment projection, also beside a live cursor.

        Callers must bound each projected cell in SQL. LIMIT alone is not a
        Text-size bound. This helper is not an arbitrary public query API.
        """
        if not isinstance(statement, Select):
            raise Unavailable('EXPORT_SNAPSHOT_SELECT_REQUIRED')
        self.check()
        try:
            _timeouts(self._connection, self.limits, self._remaining_ms())
            with self._connection.execute(statement.limit(2), parameters or {}) as result:
                values = result.fetchmany(2)
            if not values:
                raise Unavailable('EXPORT_SNAPSHOT_ROW_MISSING')
            if len(values) != 1:
                raise Unavailable('EXPORT_SNAPSHOT_ROW_NOT_UNIQUE')
            return values[0]
        except SQLAlchemyError:
            raise Unavailable('EXPORT_SNAPSHOT_READ_FAILED') from None

    def close(self):
        if self._closed:
            return
        self._closed = True
        certain = True
        connection, self._connection = self._connection, None
        if connection is not None:
            certain = not connection.invalidated
            try:
                if self._result is not None:
                    result, self._result = self._result, None
                    result.close()
                connection.rollback()
            except SQLAlchemyError:
                certain = False
                connection.invalidate()
            finally:
                certain = certain and not connection.invalidated
                connection.close()
        if self.operation_id is not None:
            if not certain:
                raise Unavailable('EXPORT_SNAPSHOT_BACKEND_UNCONFIRMED')
            try:
                with self.engine.begin() as control:
                    # Acknowledgement remains possible after the export
                    # deadline: it has its own short SQL/lock timeout.
                    _timeouts(control, self.limits)
                    control.execute(select(maintenance.control.c.id).where(
                        maintenance.control.c.id == 1).with_for_update()).one()
                    already = (self._participant.closed(control) if self._participant is not None else False)
                    removed = control.execute(delete(maintenance.operations).where(
                        maintenance.operations.c.id == self.operation_id,
                        maintenance.operations.c.component == COMPONENT,
                        maintenance.operations.c.process_id == maintenance.PROCESS_ID,
                        maintenance.operations.c.generation == self._generation))
                    if removed.rowcount != 1 and not already:
                        raise Unavailable('EXPORT_SNAPSHOT_ACK_PENDING')
                self.acknowledged = True
            except SQLAlchemyError:
                raise Unavailable('EXPORT_SNAPSHOT_ACK_PENDING') from None

    def __exit__(self, *_exception):
        self.close()
        return False
