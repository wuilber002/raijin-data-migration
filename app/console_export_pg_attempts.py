"""Private native-attempt journal over the shared export artifacts/accounting.

One stable user job, one current attempt, no durable native cursor. A retry
first fences the old writer, proves its read transaction ended, removes only
journaled partial files, then resets the job WITHOUT releasing its reservation.
Enrollment is explicit in the admitted request transaction; this module never
initializes schema on a read or starts a snapshot by itself.
"""
from datetime import timedelta
import hashlib
import json
import re
from uuid import uuid4

from sqlalchemy import (BigInteger, Column, Integer, MetaData, String, Table,
    delete, inspect, select, text, update)

from app import maintenance
from app import console_export_jobs as jobs, console_export_resources as resources
from app import console_export_pg_point as point, console_export_pg_snapshot as snapshot
from app.console_export_store import Part

VERSION = 1
SCHEMA_REVISION = 103
META_BYTES = 8192
STATES = {'QUEUED', 'OPENING', 'READING', 'EOF', 'RETIRING', 'DONE', 'STOPPED'}
STAGES = {'PARTS', 'DIRECTORY_VALIDATE', 'DIRECTORY_REMOVE', 'RESET'}
metadata = MetaData()
control = Table('console_export_pg_attempt_control', metadata,
    Column('id', Integer, primary_key=True), Column('protocol', Integer, nullable=False))
attempts = Table('console_export_pg_attempts', metadata,
    Column('job_id', String(32), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('binding', String(64), nullable=False), Column('storage_identity', String(32), nullable=False),
    Column('epoch', BigInteger, nullable=False), Column('attempt_id', String(32)),
    Column('state', String(24), nullable=False), Column('writer_token', String(32)),
    Column('operation_id', String(32)), Column('process_id', String(32)),
    Column('maintenance_generation', BigInteger), Column('provenance_json', String(jobs.POINT_BYTES)),
    Column('eof_bytes', BigInteger), Column('eof_rows', BigInteger),
    Column('stage', String(24)), Column('stage_transaction', String(64)))


def _present(connection):
    inspector = inspect(connection)
    return [inspector.has_table(table.name) for table in metadata.sorted_tables]


def ready(connection):
    inspector = inspect(connection)
    for table in metadata.sorted_tables:
        if not inspector.has_table(table.name):
            return False
        columns = inspector.get_columns(table.name)
        if {column['name'] for column in columns} != set(table.c.keys()):
            return False
        if set(inspector.get_pk_constraint(table.name)['constrained_columns']) != {column.name for column in table.primary_key}:
            return False
        for column in columns:
            if column['nullable'] != table.c[column['name']].nullable:
                return False
            expected = table.c[column['name']].type
            actual = column['type']
            if isinstance(expected, String):
                if not isinstance(actual, String) or actual.length != expected.length:
                    return False
            elif isinstance(expected, BigInteger):
                # SQLite INTEGER is a signed 64-bit storage class too. The
                # ORM's canonical SQLite test compiler uses that spelling;
                # PostgreSQL must still have a real BIGINT, never int4.
                sqlite_integer=connection.dialect.name=='sqlite' and isinstance(actual,Integer)
                if not isinstance(actual, BigInteger) and not sqlite_integer:
                    return False
            elif not isinstance(actual, Integer) or isinstance(actual, BigInteger):
                return False
    value = connection.scalar(select(control.c.protocol).where(control.c.id == 1))
    return type(value) is int and value == VERSION


def required(connection):
    """A durable migration receipt survives loss of BOTH native tables."""
    if not connection.dialect.has_table(connection, 'raijin_schema_revisions'):
        return False  # Historical/private adapters without native deployment.
    revision=connection.scalar(text('SELECT max(version) FROM raijin_schema_revisions'))
    if revision is not None and not jobs._int(revision):
        raise jobs.Unavailable('EXPORT_NATIVE_DEPLOYMENT_SCHEMA_UNAVAILABLE')
    return type(revision) is int and revision >= SCHEMA_REVISION


def preflight(connection, *, mandatory=False):
    present=_present(connection)
    if not any(present) and not mandatory:
        return False
    if not all(present) or not ready(connection):
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
    return True


def deployment_ready(connection):
    """Exact current release + native receipt, metadata only; never repair."""
    from app.production_migrations import PRODUCTION_SCHEMA_VERSION, MIGRATION_DESCRIPTIONS, migration_checksum
    if not connection.dialect.has_table(connection, 'raijin_schema_revisions'):
        return False
    revision=connection.scalar(text('SELECT max(version) FROM raijin_schema_revisions'))
    if type(revision) is not int or revision != PRODUCTION_SCHEMA_VERSION or revision < SCHEMA_REVISION:
        return False
    receipt=connection.execute(text('SELECT substr(description,1,8193),substr(checksum,1,65) '
        'FROM raijin_schema_revisions WHERE version=:v'),{'v':SCHEMA_REVISION}).first()
    expected=MIGRATION_DESCRIPTIONS[SCHEMA_REVISION]
    return bool(receipt and tuple(receipt)==(expected,migration_checksum(SCHEMA_REVISION,expected))
        and preflight(connection,mandatory=True))


def install(connection):
    """Inactive migration/private setup; never repair a partial/future family."""
    if any(_present(connection)):
        if not ready(connection):
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
        return
    metadata.create_all(connection)
    connection.execute(control.insert().values(id=1, protocol=VERSION))


def optional(connection, identity):
    if not any(_present(connection)):
        if required(connection):
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
        return None
    if not ready(connection):
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
    return _get(connection, identity)


def _get(connection, identity, *, locked=False):
    query = select(*jobs._columns(attempts)).where(attempts.c.job_id == identity)
    row = connection.execute(query.with_for_update() if locked else query).mappings().first()
    if row is None:
        return None
    if (type(row['protocol']) is not int or row['protocol'] != VERSION
            or not jobs._hex(row['job_id']) or not jobs._hex(row['binding'], 64)
            or not jobs._hex(row['storage_identity']) or not jobs._int(row['epoch'])
            or (row['epoch'] == 0) != (row['attempt_id'] is None)
            or row['state'] not in STATES or row['stage'] is not None and row['stage'] not in STAGES
            or any(row[name] is not None and not jobs._hex(row[name])
                for name in ('attempt_id', 'writer_token', 'operation_id', 'process_id'))
            or row['maintenance_generation'] is not None and not jobs._int(row['maintenance_generation'])
            or (row['operation_id'] is None) != (row['process_id'] is None)
            or (row['operation_id'] is None) != (row['maintenance_generation'] is None)
            or row['state'] in {'OPENING', 'READING', 'EOF', 'DONE'} and row['attempt_id'] is None
            or row['state'] in {'OPENING', 'READING', 'EOF'} and row['writer_token'] is None
            or row['state'] in {'READING', 'EOF', 'DONE'} and row['provenance_json'] is None
            or (row['eof_bytes'] is None) != (row['eof_rows'] is None)
            or row['eof_bytes'] is not None and (not jobs._int(row['eof_bytes']) or not jobs._int(row['eof_rows']))
            or row['state'] in {'OPENING', 'READING'} and row['eof_bytes'] is not None
            or row['state'] in {'EOF', 'DONE'} and row['eof_bytes'] is None
            or row['state'] == 'QUEUED' and any(row[name] is not None for name in (
                'writer_token', 'operation_id', 'provenance_json', 'eof_bytes'))
            or (row['state'] == 'RETIRING') != (row['stage'] is not None)
            or (row['stage'] is None) != (row['stage_transaction'] is None)
            or row['stage_transaction'] is not None and (type(row['stage_transaction']) is not str
                or re.fullmatch('(?:pg:[0-9]{1,20}|local:[0-9a-f]{32})', row['stage_transaction']) is None)):
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_INCOMPATIBLE')
    if row['provenance_json'] is not None:
        try:
            value = json.loads(row['provenance_json'])
            job = jobs._get(connection, identity)
            if (job is None or jobs._point(job, value) != row['provenance_json'] or value['attempt_id'] != row['attempt_id']
                    or job['point'] is not None and job['point'] != value):
                raise ValueError()
        except (ValueError, TypeError, KeyError, RecursionError):
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_INCOMPATIBLE') from None
    return dict(row)


def _locked(connection, identity, config=None):
    if not ready(connection):
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
    owner = resources.state(connection, locked=True)
    allocation = resources.reservation(connection, identity)
    connection.execute(select(jobs.jobs.c.job_id).where(jobs.jobs.c.job_id == identity).with_for_update())
    job = jobs._get(connection, identity)
    attempt = _get(connection, identity, locked=True)
    if (owner is None or allocation is None or job is None or allocation['state'] == 'RELEASED'
            or (allocation['tenant_id'], allocation['owner_id'], allocation['output_bytes'])
            != (job['tenant_id'], job['owner_id'], job['byte_limit']) or owner['tenant_id'] != job['tenant_id']
            or job['kind'] not in point.KINDS):
        raise jobs.Unavailable('EXPORT_NATIVE_RESERVATION_MISMATCH')
    if attempt is not None and (attempt['binding'] != owner['binding']
            or config is not None and (attempt['binding'], attempt['storage_identity'])
                != (config.binding, config.storage_identity)):
        raise jobs.Unavailable('EXPORT_NATIVE_BINDING_MISMATCH')
    return job, attempt, allocation


def guard_key(identity):
    if not jobs._hex(identity):
        raise jobs.Unavailable('EXPORT_JOB_ID_INVALID')
    return int.from_bytes(hashlib.sha256(('raijin.native-export-snapshot.v1:' + identity).encode('ascii')).digest()[:8],
        'big', signed=True)


def _guard(connection, identity):
    if connection.dialect.name != 'postgresql':
        raise jobs.Unavailable('EXPORT_SNAPSHOT_POSTGRES_REQUIRED')
    return connection.scalar(text('SELECT pg_try_advisory_xact_lock(:key)'), {'key': guard_key(identity)}) is True


def _live_guard(connection, identity, value):
    """Match the exact data backend AND the job's transaction-level guard."""
    from datetime import datetime
    unsigned = guard_key(identity) % (2**64)
    return connection.scalar(text("SELECT EXISTS (SELECT 1 FROM pg_locks l "
        "JOIN pg_stat_activity a ON a.pid=l.pid WHERE l.locktype='advisory' "
        "AND l.pid=:pid AND a.backend_start=:started AND a.xact_start IS NOT NULL "
        "AND l.classid::bigint=:hi AND l.objid::bigint=:lo AND l.objsubid=1 "
        "AND l.mode='ExclusiveLock' AND l.granted)"),
        {'pid': value['backend_pid'], 'started': datetime.fromisoformat(value['backend_started_at']),
            'hi': unsigned >> 32, 'lo': unsigned & (2**32 - 1)}) is True


@jobs._atomic
def enroll(connection, identity, config):
    if not ready(connection):
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
    job, previous, allocation = _locked(connection, identity, config)
    if previous is not None:
        return previous
    if (job['state'] != 'PREPARING' or job['revision'] != 1 or job['point'] is not None or job['lease_token'] is not None
            or allocation['state'] != 'LIVE' or allocation['input_bytes'] < META_BYTES
            or not jobs._hex(config.storage_identity) or config.binding != resources.state(connection)['binding']
            or connection.execute(select(jobs.parts.c.job_id).where(jobs.parts.c.job_id == identity).limit(1)).first()):
        raise jobs.Unavailable('EXPORT_NATIVE_ENROLLMENT_INVALID')
    connection.execute(attempts.insert().values(job_id=identity, protocol=VERSION, binding=config.binding,
        storage_identity=config.storage_identity, epoch=0, state='QUEUED'))
    return _get(connection, identity)


@jobs._atomic
def begin(connection, identity, config):
    if not ready(connection):
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
    job, previous, _allocation = _locked(connection, identity, config)
    if not resources.state(connection)['enabled']:
        raise jobs.Unavailable('EXPORT_RESOURCES_DISABLED')
    if previous is None or previous['state'] != 'QUEUED' or job['state'] != 'PREPARING':
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_NOT_QUEUED')
    if previous['epoch'] >= 2**63 - 1:
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_EXHAUSTED')
    lease = jobs.claim(connection, identity)
    if lease is None:
        raise jobs.Unavailable('EXPORT_WRITER_BUSY')
    identity_attempt = uuid4().hex
    connection.execute(update(attempts).where(attempts.c.job_id == identity).values(
        epoch=previous['epoch'] + 1, attempt_id=identity_attempt, state='OPENING', writer_token=lease.token,
        operation_id=None, process_id=None, maintenance_generation=None, provenance_json=None,
        eof_bytes=None, eof_rows=None, stage=None, stage_transaction=None))
    return Participant(identity, identity_attempt, previous['epoch'] + 1, lease)


def _fence(connection, job):
    if job['state'] in jobs.ACTIVE:
        if job['revision'] >= 2**63 - 1:
            raise jobs.Unavailable('EXPORT_REVISION_EXHAUSTED')
        connection.execute(update(jobs.jobs).where(jobs.jobs.c.job_id == job['job_id']).values(
            revision=job['revision'] + 1, lease_token=None, lease_until=None, updated_at=jobs.now()))


@jobs._atomic
def interrupt(connection, identity, config):
    job, attempt, _allocation = _locked(connection, identity, config)
    if attempt is None:
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_MISSING')
    if job['state'] == 'READY' or attempt['state'] in {'RETIRING', 'STOPPED'}:
        return False
    _fence(connection, job)
    connection.execute(update(attempts).where(attempts.c.job_id == identity).values(state='RETIRING',
        stage='PARTS', stage_transaction=jobs._transaction(connection)))
    return True


class Participant:
    """Snapshot observer. Calls are internal, behind the job's committed lease."""
    def __init__(self, identity, attempt_id, epoch, lease):
        self.identity, self.attempt_id, self.epoch, self.lease = identity, attempt_id, epoch, lease
        self.guard_key = guard_key(identity)
        self._provenance_json = None

    def _mine(self, connection, config=None):
        job, attempt, allocation = _locked(connection, self.identity, config)
        if attempt is None or (attempt['attempt_id'], attempt['epoch']) != (self.attempt_id, self.epoch):
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_FENCED')
        if attempt['state'] in {'OPENING', 'READING', 'EOF'} and attempt['writer_token'] != self.lease.token:
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_FENCED')
        return job, attempt, allocation

    def registered(self, connection, token, generation):
        job, attempt, _allocation = self._mine(connection)
        if attempt['state'] != 'OPENING' or attempt['operation_id'] is not None:
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_FENCED')
        jobs._held(connection, self.lease)
        connection.execute(update(attempts).where(attempts.c.job_id == self.identity).values(
            operation_id=token, process_id=maintenance.PROCESS_ID, maintenance_generation=generation))

    def opened(self, connection, provenance):
        job, attempt, _allocation = self._mine(connection)
        jobs._held(connection, self.lease)
        value = point.from_snapshot(job, provenance)
        raw = jobs._point(job, value)
        if attempt['state'] != 'OPENING' or attempt['operation_id'] is None or value['attempt_id'] != self.attempt_id:
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_FENCED')
        self._provenance_json = raw
        connection.execute(update(attempts).where(attempts.c.job_id == self.identity).values(
            state='READING', provenance_json=raw))
        self.lease = jobs.bind_point(connection, self.lease, value, verifier=self.verifier)

    def check(self, connection):
        job, attempt, _allocation = self._mine(connection)
        if not resources.state(connection)['enabled']:
            raise jobs.Unavailable('EXPORT_RESOURCES_DISABLED')
        if (attempt['state'] != 'READING' or job['state'] != 'BUILDING'
                or job['lease_token'] != self.lease.token or job['revision'] != self.lease.revision
                or jobs._time(job['lease_until']) <= jobs.now()
                or jobs._time(job['expires_at']) <= jobs.now()):
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_FENCED')
        # Refresh only when needed, not a heartbeat write for every row/batch.
        # Token/revision are unchanged; a replacement lease cannot be revived.
        if (jobs._time(job['lease_until']) - jobs.now()).total_seconds() < 10:
            connection.execute(update(jobs.jobs).where(jobs.jobs.c.job_id == self.identity,
                jobs.jobs.c.lease_token == self.lease.token, jobs.jobs.c.lease_until > jobs.now()).values(
                lease_until=jobs.now() + timedelta(seconds=30)))

    def verifier(self, connection, value, checkpoint, *, complete=False):
        # The shared core already holds the job row here. Do not invert its
        # lock order by acquiring the global quota row from a verifier. All
        # attempt mutations require this same job lock, so these plain reads
        # see a stable owner/input binding until the core commits/rolls back.
        if not ready(connection):
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
        job = jobs._get(connection, self.identity)
        attempt = _get(connection, self.identity)
        if attempt is None or (attempt['attempt_id'], attempt['epoch']) != (self.attempt_id, self.epoch):
            return False
        if self._provenance_json is None or jobs._point(job, value) != self._provenance_json:
            return False
        if (attempt['state'] not in {'READING', 'EOF'} or value != json.loads(attempt['provenance_json'])
                or attempt['writer_token'] != self.lease.token
                or job['lease_token'] != self.lease.token or not _live_guard(connection, self.identity, value)):
            return False
        if checkpoint == {}:
            valid = job['size_bytes'] == 0
        else:
            valid = (type(checkpoint) is dict and set(checkpoint) == {'attempt', 'offset', 'rows'}
                and checkpoint['attempt'] == self.attempt_id and jobs._int(checkpoint['offset'])
                and jobs._int(checkpoint['rows']) and checkpoint['offset'] == job['size_bytes'])
        if not complete:
            return valid
        return (valid and attempt['state'] == 'EOF' and attempt['eof_bytes'] == job['size_bytes']
            and (checkpoint.get('rows', 0), checkpoint.get('offset', 0)) == (attempt['eof_rows'], attempt['eof_bytes']))

    def closed(self, connection):
        job, attempt, _allocation = _locked(connection, self.identity)
        if attempt is None:
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_MISSING')
        if attempt['epoch'] > self.epoch or attempt['epoch'] == self.epoch and attempt['state'] in {'QUEUED', 'STOPPED'}:
            # Proven cleanup may already have acknowledged this exact old
            # operation after observing its transaction lock released.
            return True
        if (attempt['attempt_id'], attempt['epoch']) != (self.attempt_id, self.epoch):
            raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_FENCED')
        if attempt['operation_id'] is None and attempt['state'] in {'RETIRING', 'DONE'}:
            # The supervisor can acknowledge the exact closed read backend
            # before this process finishes its own close/ack transaction.
            return True
        if job['state'] == 'READY':
            connection.execute(update(attempts).where(attempts.c.job_id == self.identity).values(state='DONE'))
        elif attempt['state'] != 'RETIRING':
            _fence(connection, job)
            connection.execute(update(attempts).where(attempts.c.job_id == self.identity).values(state='RETIRING',
                stage='PARTS', stage_transaction=jobs._transaction(connection)))
        # This shares Snapshot.close's acknowledgement transaction; rollback
        # restores the receipt if deleting the exact maintenance op fails.
        connection.execute(update(attempts).where(attempts.c.job_id == self.identity).values(
            operation_id=None, process_id=None, maintenance_generation=None))
        return False

    def finish(self, connection, *, rows, size_bytes, config):
        return _finish(connection, self, rows=rows, size_bytes=size_bytes, config=config)


@jobs._atomic
def _finish(connection, participant, *, rows, size_bytes, config):
    job, attempt, _allocation = participant._mine(connection, config)
    jobs._held(connection, participant.lease)
    if (attempt['state'] != 'READING' or not jobs._int(rows) or not jobs._int(size_bytes)
            or job['size_bytes'] != size_bytes or jobs._intent(connection, job['job_id'], job['next_part']) is not None):
        raise jobs.Unavailable('EXPORT_NATIVE_EOF_UNPROVEN')
    if not resources.state(connection)['enabled']:
        raise jobs.Unavailable('EXPORT_RESOURCES_DISABLED')
    if size_bytes == 0:
        # A valid empty manifest has no parts, but needs the same private
        # directory/reader lock as any other signed download. Its committed
        # job/attempt already authorizes this exact generated directory.
        config.store.verify_identity(attempt['storage_identity'])
        config.store.create_empty_job(job['job_id'], attempt['storage_identity'])
    connection.execute(update(attempts).where(attempts.c.job_id == job['job_id']).values(
        state='EOF', eof_bytes=size_bytes, eof_rows=rows))
    checkpoint = {'attempt': participant.attempt_id, 'offset': size_bytes, 'rows': rows}
    participant.lease = jobs._advance(connection, job, checkpoint_json=jobs._checkpoint(checkpoint))
    return jobs.finish(connection, participant.lease, verifier=participant.verifier,
        signing_key=config.signing_key, signing_generation=config.signing_generation)


@jobs._atomic
def acknowledge_closed(connection, identity, config):
    """Proven backend acknowledgement only, safe while maintenance is active.

    Never removes files, releases quota or requeues work. A disappeared lease
    or process heartbeat is insufficient: the actual read transaction's guard
    must be obtainable. READY output is preserved, including its signed point.
    """
    job, attempt, _allocation = _locked(connection, identity, config)
    if attempt is None or not (attempt['state'] == 'RETIRING'
            or job['state'] == 'READY' and attempt['state'] in {'EOF', 'DONE'}):
        raise jobs.Unavailable('EXPORT_NATIVE_ACK_NOT_FENCED')
    if attempt['state'] == 'RETIRING' and attempt['stage_transaction'] == jobs._transaction(connection):
        raise jobs.Unavailable('EXPORT_NATIVE_CLEANUP_NOT_COMMITTED')
    if not _guard(connection, identity):
        raise snapshot.Unavailable('EXPORT_SNAPSHOT_STILL_ACTIVE')
    if attempt['operation_id'] is None:
        return False
    connection.execute(delete(maintenance.operations).where(
        maintenance.operations.c.id == attempt['operation_id'],
        maintenance.operations.c.component == snapshot.COMPONENT,
        maintenance.operations.c.process_id == attempt['process_id'],
        maintenance.operations.c.generation == attempt['maintenance_generation']))
    connection.execute(update(attempts).where(attempts.c.job_id == identity).values(
        operation_id=None, process_id=None, maintenance_generation=None,
        state='DONE' if job['state'] == 'READY' else 'RETIRING'))
    return True


@jobs._atomic
def cleanup(connection, identity, config):
    """One committed retry-cleanup phase. Keeps ALL accounting charged.

    The transaction-level advisory lock lives in the original read connection.
    Obtaining it is proof that snapshot ended, even after a network partition;
    a lease timeout or a missing heartbeat alone is never such proof.
    """
    job, attempt, allocation = _locked(connection, identity, config)
    if attempt is None or attempt['state'] != 'RETIRING' or job['state'] == 'READY':
        raise jobs.Unavailable('EXPORT_NATIVE_CLEANUP_NOT_FENCED')
    if attempt['stage_transaction'] == jobs._transaction(connection):
        raise jobs.Unavailable('EXPORT_NATIVE_CLEANUP_NOT_COMMITTED')
    if not _guard(connection, identity):
        raise snapshot.Unavailable('EXPORT_SNAPSHOT_STILL_ACTIVE')
    config.store.verify_identity(attempt['storage_identity'])
    from app import console_export_lifecycle as lifecycle
    if inspect(connection).has_table(lifecycle.pins.name) and lifecycle._any_pin(connection, identity):
        raise jobs.Unavailable('EXPORT_DOWNLOAD_ACTIVE')
    if not config.store.probe_idle(identity, attempt['storage_identity']):
        raise jobs.Unavailable('EXPORT_DOWNLOAD_ACTIVE')
    if attempt['operation_id'] is not None:
        # Guard proof, protocol/owner checked, old writer already durably fenced.
        connection.execute(delete(maintenance.operations).where(
            maintenance.operations.c.id == attempt['operation_id'],
            maintenance.operations.c.component == snapshot.COMPONENT,
            maintenance.operations.c.process_id == attempt['process_id'],
            maintenance.operations.c.generation == attempt['maintenance_generation']))
    stage = attempt['stage']
    if stage == 'PARTS':
        ordinal = connection.scalar(select(jobs.parts.c.ordinal).where(jobs.parts.c.job_id == identity)
            .order_by(jobs.parts.c.ordinal).limit(1))
        if ordinal is not None:
            part = jobs._intent(connection, identity, ordinal)
            config.store.cleanup_part(identity, Part(ordinal, part['size_bytes'], part['sha256']), attempt['storage_identity'])
            connection.execute(delete(jobs.parts).where(jobs.parts.c.job_id == identity, jobs.parts.c.ordinal == ordinal))
            return False
        next_stage = 'DIRECTORY_VALIDATE'
    elif stage == 'DIRECTORY_VALIDATE':
        config.store.validate_empty_job(identity, attempt['storage_identity'])
        next_stage = 'DIRECTORY_REMOVE'
    elif stage == 'DIRECTORY_REMOVE':
        config.store.remove_empty_job(identity, attempt['storage_identity'])
        next_stage = 'RESET'
    else:
        if (not config.store.job_absent(identity, attempt['storage_identity'])
                or connection.execute(select(jobs.parts.c.job_id).where(jobs.parts.c.job_id == identity).limit(1)).first()):
            raise jobs.Unavailable('EXPORT_NATIVE_PARTIAL_NOT_EMPTY')
        if job['state'] in jobs.ACTIVE and jobs._time(job['expires_at']) <= jobs.now():
            resources.expire(connection, identity)
            job = jobs._get(connection, identity)
        if job['state'] in jobs.ACTIVE:
            if allocation['state'] != 'LIVE':
                raise jobs.Unavailable('EXPORT_NATIVE_RESERVATION_MISMATCH')
            if job['revision'] >= 2**63 - 1:
                raise jobs.Unavailable('EXPORT_REVISION_EXHAUSTED')
            connection.execute(update(jobs.jobs).where(jobs.jobs.c.job_id == identity).values(
                state='PREPARING', point_json=None, checkpoint_json='{}', next_part=0, size_bytes=0,
                chain_sha256=jobs.INITIAL_CHAIN, lease_token=None, lease_until=None,
                revision=job['revision'] + 1, updated_at=jobs.now()))
            state = 'QUEUED'
        else:
            state = 'STOPPED'
        connection.execute(update(attempts).where(attempts.c.job_id == identity).values(state=state,
            operation_id=None, process_id=None, maintenance_generation=None, writer_token=None,
            provenance_json=None, eof_bytes=None, eof_rows=None, stage=None, stage_transaction=None))
        return True
    connection.execute(update(attempts).where(attempts.c.job_id == identity).values(
        stage=next_stage, stage_transaction=jobs._transaction(connection)))
    return False
