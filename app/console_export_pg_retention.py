"""Bounded native CSV retention; NEVER a Root turn or accounting-only release.

An explicitly enrolled job may be retired only after cancellation, failure or
expiry. The attempt journal proves the old data transaction ended; shared pins
and OS locks protect downloads. Every destructive phase follows a committed
intent. Only the final transaction credits the shared quota, after proving
exact physical and derived-input absence. No schema install, dispatcher,
directory sweep, canonical-data deletion, cloud call or HTTP entry point.
"""
import re
import math
import time
from contextlib import contextmanager

from sqlalchemy import BigInteger, Integer, String, Text, event, inspect, select

from app import console_export_jobs as jobs, console_export_resources as resources
from app import console_export_lifecycle as lifecycle, console_export_pg_attempts as attempts
from app import console_export_pg_point as point, console_export_pg_snapshot as snapshots
from app import console_export_inputs as inputs
from app import console_export_report_snapshot as reports, console_export_report_integrity as report_integrity
from app import console_export_inventory_snapshot as inventories, console_export_inventory_integrity as inventory_integrity
from app import console_export_object_inputs as objects
from app import console_export_spool as spool, console_export_spool_integrity as spool_integrity

TERMINAL = frozenset({'CANCELLED', 'FAILED', 'EXPIRED'})


@contextmanager
def _bounded(connection, seconds):
    if type(seconds) not in (int, float) or not math.isfinite(seconds) or not .01 <= seconds <= 10:
        raise jobs.Unavailable('EXPORT_NATIVE_RETENTION_BUDGET_INVALID')
    deadline = time.monotonic() + seconds
    key = 'console_export_native_phase_deadlines'
    transaction = connection.get_transaction()
    inherited = connection.info.get(key)
    if inherited is not None and inherited[0] is transaction:
        # Supervisor/retirement helpers share one guard, not two SET round
        # trips per statement per nesting level. Keep the earliest deadline;
        # never cache schema/ownership/guard validation across phases.
        _transaction, deadlines, check = inherited
        deadlines.append(deadline)
        try:
            check()
            yield
            check()
        finally:
            deadlines.pop()
        return
    deadlines = [deadline]

    def check():
        remaining = int(1000*(min(deadlines)-time.monotonic()))
        if remaining < 1:
            raise inputs.Deferred('EXPORT_NATIVE_RETENTION_BUDGET_EXHAUSTED')
        return remaining

    def guard(_connection, cursor, sql, *_args):
        if sql.upper().startswith(('ROLLBACK TO SAVEPOINT ', 'RELEASE SAVEPOINT ')):
            # Nested atomic helpers must recover too, while this outer guard
            # is still installed. Outer check() still prevents a late commit.
            return
        remaining = check()
        # Direct DBAPI cursor call avoids recursive engine events. The whole
        # phase, including catalog reflection, shares ONE shrinking deadline.
        cursor.execute(f"SET LOCAL statement_timeout='{min(2000,remaining)}ms'")
        cursor.execute(f"SET LOCAL lock_timeout='{min(250,remaining)}ms'")

    state = (transaction, deadlines, check)
    connection.info[key] = state
    event.listen(connection, 'before_cursor_execute', guard)
    try:
        check()
        yield
        check()  # A slow physical step cannot acknowledge progress afterward.
    finally:
        # Rollback/release of the caller's savepoint must remain possible even
        # after its paid unit is exhausted. No listener leaks to pooled reuse.
        event.remove(connection, 'before_cursor_execute', guard)
        if connection.info.get(key) is state:
            connection.info.pop(key)


def _shape(inspector, table):
    """Known columns, types and PK; future/partial metadata is not ours to GC."""
    if not inspector.has_table(table.name):
        return False
    columns = inspector.get_columns(table.name)
    if ({column['name'] for column in columns} != set(table.c.keys())
            or tuple(inspector.get_pk_constraint(table.name)['constrained_columns'])
                != tuple(column.name for column in table.primary_key)):
        return False
    for column in columns:
        actual, expected = column['type'], table.c[column['name']].type
        if column['nullable'] != table.c[column['name']].nullable:
            return False
        if isinstance(expected, Text):
            if not isinstance(actual, Text):
                return False
        elif isinstance(expected, String):
            if not isinstance(actual, String) or actual.length != expected.length:
                return False
        elif isinstance(expected, BigInteger):
            if not isinstance(actual, BigInteger):
                return False
        elif isinstance(expected, Integer):
            if not isinstance(actual, Integer) or isinstance(actual, BigInteger):
                return False
        elif (actual._type_affinity is not expected._type_affinity
                or getattr(actual, 'timezone', None) != getattr(expected, 'timezone', None)):
            return False
    return True


def _core_schema(connection):
    inspector = inspect(connection)
    if not all(_shape(inspector, table) for family in (jobs.metadata, resources.metadata, lifecycle.metadata)
            for table in family.sorted_tables):
        raise jobs.Unavailable('EXPORT_NATIVE_RETENTION_SCHEMA_UNAVAILABLE')


def _foreign_inputs_empty(connection, identity):
    # Native snapshots NEVER own these Root/COW/spool inputs. Do not delete or
    # adopt even one conflicting record. No raw Text/Binary is selected here.
    inspector = inspect(connection)
    for family, ready in ((inputs.metadata, inputs.retirement_ready),
            (reports.metadata, report_integrity.ready),
            (inventories.metadata, inventory_integrity.ready),
            (objects.metadata, objects.ready), (spool.metadata, spool_integrity.ready)):
        tables = family.sorted_tables
        present = [inspector.has_table(table.name) for table in tables]
        if not any(present):
            continue
        if not all(present) or not all(_shape(inspector, table) for table in tables) or not ready(connection):
            raise jobs.Unavailable('EXPORT_RETIREMENT_EXTENSION_UNAVAILABLE')
        for table in tables:
            for name in ('job_id', 'input_id', 'active_job'):
                if name in table.c:
                    key = table.c[name]
                    if connection.execute(select(key).where(key == identity).limit(1)).first():
                        raise jobs.Unavailable('EXPORT_NATIVE_INPUT_FORMAT_CONFLICT')


def _empty(connection, identity, config):
    if (lifecycle._any_pin(connection, identity)
            or not config.store.probe_idle(identity, config.storage_identity)):
        raise jobs.Unavailable('EXPORT_DOWNLOAD_ACTIVE')
    if (not config.store.job_absent(identity, config.storage_identity)
            or connection.execute(select(jobs.parts.c.job_id).where(jobs.parts.c.job_id == identity).limit(1)).first()):
        raise jobs.Unavailable('EXPORT_RETIREMENT_NOT_EMPTY')


@jobs._atomic
def retire(connection, identity, config, *, budget_seconds=2.0):
    """One bounded, caller-committed native phase; True means quota released.

    READY remains untouched until explicit deletion/expiry. Failed/cancelled
    jobs can be drained even when new admissions are disabled. The tombstones
    stay: retries/old processes cannot turn an acknowledged release into work.
    """
    if connection.dialect.name != 'postgresql':
        raise jobs.Unavailable('EXPORT_SNAPSHOT_POSTGRES_REQUIRED')
    with _bounded(connection, budget_seconds):
        return _retire(connection, identity, config)


def _retire(connection, identity, config):
    _core_schema(connection)
    control = lifecycle._control(connection, config, enabled=False)
    allocation = lifecycle._allocation(connection, control, identity)
    job = lifecycle._job(connection, control, allocation)
    if not attempts.ready(connection):
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
    attempt = attempts._get(connection, identity, locked=True)
    if (attempt is None or job['kind'] not in point.KINDS
            or attempt['binding'] != config.binding or attempt['storage_identity'] != config.storage_identity
            or job['point'] is not None and job['point'].get('protocol') != 2):
        raise jobs.Unavailable('EXPORT_NATIVE_RETENTION_BINDING_MISMATCH')
    config.store.verify_identity(config.storage_identity)
    _foreign_inputs_empty(connection, identity)
    ticket = lifecycle._ticket(connection, identity)
    if ticket is not None and (ticket['binding'] != config.binding
            or ticket['storage_identity'] != config.storage_identity
            or ticket['stage'] not in {'PARTS', 'FINALIZE', 'DONE'}
            or re.fullmatch(r'pg:[0-9]{1,20}', ticket['transaction_id']) is None):
        raise jobs.Unavailable('EXPORT_NATIVE_RETENTION_RECEIPT_INCOMPATIBLE')
    if allocation['state'] == 'RELEASED':
        if (ticket is None or ticket['stage'] != 'DONE' or ticket['completed_at'] is None
                or job['state'] not in TERMINAL or attempt['state'] != 'STOPPED'):
            raise jobs.Unavailable('EXPORT_NATIVE_RETENTION_RECEIPT_INCOMPATIBLE')
        _empty(connection, identity, config)
        return True
    if job['state'] not in TERMINAL:
        if jobs._time(job['expires_at']) > jobs.now():
            raise jobs.Unavailable('EXPORT_NATIVE_RETENTION_NOT_DUE')
        resources.expire(connection, identity)
        job = jobs._get(connection, identity)
    if ticket is None:
        # Even an epoch-zero cancel has a committed attempt fence before its
        # exact directory could be examined/removed by the next transaction.
        attempts.interrupt(connection, identity, config)
        connection.execute(lifecycle.retirements.insert().values(job_id=identity, protocol=lifecycle.VERSION,
            binding=config.binding, storage_identity=config.storage_identity, stage='PARTS',
            transaction_id=jobs._transaction(connection), updated_at=jobs.now()))
        resources.served(connection, identity, next_at=jobs.now(), retiring=True)
        return False
    if (allocation['state'] != 'RETIRING' or ticket['stage'] == 'DONE'
            or ticket['transaction_id'] == jobs._transaction(connection)):
        raise jobs.Unavailable('EXPORT_RETIREMENT_INTENT_NOT_COMMITTED')
    if attempt['state'] != 'STOPPED':
        if ticket['stage'] != 'PARTS':
            raise jobs.Unavailable('EXPORT_NATIVE_RETENTION_RECEIPT_INCOMPATIBLE')
        if attempt['state'] != 'RETIRING':
            attempts.interrupt(connection, identity, config)
            return False
        if attempts.cleanup(connection, identity, config):
            lifecycle._stage(connection, identity, 'FINALIZE')
        return False
    if any(attempt[name] is not None for name in ('writer_token', 'operation_id', 'process_id',
            'maintenance_generation', 'provenance_json', 'eof_bytes', 'eof_rows')):
        raise jobs.Unavailable('EXPORT_NATIVE_RETENTION_RECEIPT_INCOMPATIBLE')
    if not attempts._guard(connection, identity):
        raise snapshots.Unavailable('EXPORT_SNAPSHOT_STILL_ACTIVE')
    _empty(connection, identity, config)
    if ticket['stage'] == 'PARTS':
        lifecycle._stage(connection, identity, 'FINALIZE')
        return False
    # No files, parts, pins, native snapshot or optional inputs survive. The
    # global/job locks serialize against admission, retries and other GC.
    lifecycle._credit_retirement(connection, control, allocation, identity)
    return True
