"""Independent supervisor over the existing native CSV/artifact journals.

No second indicator consolidator, schema setup, enrollment, domain writes or
cloud calls. One call performs one short, committed recovery/GC phase OR one
bounded native snapshot. The read transaction itself owns the global reader
slot; supervisor liveness/lease expiry never proves that reader has ended.
"""
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
import argparse
import json
import math
import os
import signal
import sys
import threading
import time
from uuid import uuid4

from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError

from app import maintenance
from app import console_export_jobs as jobs, console_export_resources as resources
from app import console_export_lifecycle as lifecycle, console_export_store as files
from app import console_export_pg_attempts as attempts, console_export_pg_retention as retention
from app import console_export_pg_snapshot as snapshots, console_export_pg_worker as worker


@dataclass(frozen=True)
class Limits:
    execution: worker.Limits = field(default_factory=worker.Limits)
    phase_seconds: float = 2.0

    def __post_init__(self):
        if (not isinstance(self.execution, worker.Limits) or type(self.phase_seconds) not in (int, float)
                or not math.isfinite(self.phase_seconds) or not .01 <= self.phase_seconds <= 10):
            raise jobs.Unavailable('EXPORT_NATIVE_SUPERVISOR_LIMITS_INVALID')


@dataclass(frozen=True)
class Result:
    state: str
    job_id: str | None = None
    code: str | None = None


class _Unit:
    def __init__(self):
        self.used = 0

    def pay(self, amount):
        if type(amount) is not int or amount < 0 or self.used + amount > 1:
            raise jobs.Unavailable('EXPORT_NATIVE_SUPERVISOR_UNIT_EXHAUSTED')
        self.used += amount


def _maintenance(connection):
    # Same order as snapshot registration: maintenance BEFORE resource/job
    # locks. No implicit seeding of missing control or maintenance evidence.
    row = connection.execute(select(maintenance.control).where(
        maintenance.control.c.id == 1).with_for_update()).mappings().first()
    if (row is None or type(row['active']) is not bool
            or not jobs._int(row['generation'])):
        raise snapshots.Unavailable('EXPORT_SNAPSHOT_MAINTENANCE_UNKNOWN')
    return row


def _owner(connection, config):
    retention._core_schema(connection)
    if attempts.required(connection):
        if not attempts.deployment_ready(connection):
            raise jobs.Unavailable('EXPORT_NATIVE_DEPLOYMENT_SCHEMA_UNAVAILABLE')
    elif not attempts.ready(connection):
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_SCHEMA_UNAVAILABLE')
    row = resources.state(connection, locked=True)
    if (row is None or row['binding'] != config.binding or not jobs._hex(config.storage_identity)):
        raise jobs.Unavailable('EXPORT_NATIVE_BINDING_MISMATCH')
    config.store.verify_identity(config.storage_identity)
    return row


def service_preflight(engine, config, limits):
    """An actual deployment needs the current migration, not private setup."""
    if engine.dialect.name != 'postgresql' or engine.dialect.driver != 'psycopg':
        raise jobs.Unavailable('EXPORT_SNAPSHOT_POSTGRES_REQUIRED')
    with engine.begin() as connection, retention._bounded(connection, limits.phase_seconds):
        _maintenance(connection)
        if not attempts.required(connection):
            raise jobs.Unavailable('EXPORT_NATIVE_DEPLOYMENT_SCHEMA_UNAVAILABLE')
        _owner(connection, config)


class Heartbeat:
    """Liveness during a long snapshot; never evidence its backend closed.

    The host supplies an existing directory. No mkdir, credentials, paths,
    CSV data or job identifiers in the public readiness document.
    """
    def __init__(self, stopped):
        raw=os.getenv('RAIJIN_COMPONENT_HEARTBEAT_FILE')
        self.path=files.Store(raw) if raw else None
        if self.path and self.path.root.name!='console-detailed-export.json':
            raise jobs.Unavailable('EXPORT_NATIVE_HEARTBEAT_CONFIGURATION_INVALID')
        self.revision=os.getenv('RAIJIN_BUILD_REVISION','unknown')
        if self.path and not jobs._hex(self.revision,40):
            raise jobs.Unavailable('EXPORT_NATIVE_HEARTBEAT_CONFIGURATION_INVALID')
        self.state='STARTING'
        self.lock=threading.Lock()
        self.stopped=stopped
        self.done=threading.Event()
        self.failed=False
        self.thread=None

    def write(self, state=None):
        with self.lock:
            if state is not None:self.state=state
            if self.path is None:return
            body=json.dumps({'component':snapshots.COMPONENT,'state':self.state,
                'revision':self.revision,'updated_at':datetime.now(timezone.utc).isoformat()}).encode()
            temporary='.console-detailed-export.'+uuid4().hex+'.tmp'
            with self.path._parent() as parent:
                child=os.open(temporary,files.CREATE_FLAGS,0o600,dir_fd=parent)
                try:
                    with os.fdopen(child,'wb') as stream:
                        stream.write(body);stream.flush();os.fsync(stream.fileno())
                    os.replace(temporary,self.path.root.name,src_dir_fd=parent,dst_dir_fd=parent)
                finally:
                    try:os.unlink(temporary,dir_fd=parent)
                    except FileNotFoundError:pass

    def start(self):
        self.write()
        if self.path is None:return
        def pulse():
            while not self.done.wait(5):
                try:self.write()
                except (OSError,files.Unavailable):
                    self.failed=True;self.stopped.set();return
        self.thread=threading.Thread(target=pulse,name='native-export-heartbeat',daemon=True)
        self.thread.start()

    def close(self):
        self.done.set()
        if self.thread:self.thread.join(timeout=6)
        try:self.write('STOPPED')
        except (OSError,files.Unavailable):pass


def _serve(connection, identity, *, code=None, later=False):
    owner = resources.state(connection)
    allocation = resources.reservation(connection, identity)
    if allocation is None or allocation['state'] == 'RELEASED':
        return
    at = jobs.now() + timedelta(seconds=owner['policy'].retry_seconds if later else 0)
    resources.served(connection, identity, next_at=at, wait_code=code,
        retiring=allocation['state'] == 'RETIRING')


def _select(connection, owner, held):
    at = jobs.now()
    # Three bounded metadata heads, never a scan/count of completed history.
    choices = [('job', resources.next_job(connection, owner, at, native=True)),
        ('retire', lifecycle.retiring_job(connection, owner, at, native=True))]
    if not held:
        choices.append(('pin', lifecycle.expired_pin(connection, owner, at, native=True)))
    start = owner['revision'] % len(choices)
    return next((choices[(start + offset) % len(choices)] for offset in range(len(choices))
        if choices[(start + offset) % len(choices)][1] is not None), None)


def _phase(connection, identity, config, limits, held, enabled):
    job, attempt, allocation = attempts._locked(connection, identity, config)
    if attempt is None:
        raise jobs.Unavailable('EXPORT_NATIVE_ATTEMPT_MISSING')
    # Finish/ack can straddle a process failure. A signed READY artifact is
    # never failed, restarted or deleted merely because the process vanished.
    if allocation['state'] == 'LIVE' and job['state'] == 'READY' and jobs._time(job['expires_at']) > jobs.now():
        if attempt['state'] not in {'EOF', 'DONE'}:
            raise jobs.Unavailable('EXPORT_NATIVE_JOB_STATE_MISMATCH')
        if attempt['operation_id'] is not None:
            attempts.acknowledge_closed(connection, identity, config)
        resources.served(connection, identity, next_at=job['expires_at'])
        return Result('READY', identity)
    if held:
        if attempt['state'] in {'OPENING', 'READING', 'EOF'}:
            if not attempts._guard(connection, identity):
                raise snapshots.Unavailable('EXPORT_SNAPSHOT_STILL_ACTIVE')
            attempts.interrupt(connection, identity, config)
            _serve(connection, identity)
            return Result('RECOVERING', identity)
        if attempt['state'] == 'RETIRING' and attempt['operation_id'] is not None:
            attempts.acknowledge_closed(connection, identity, config)
        # Maintenance permits acknowledgement of a PROVEN closed backend,
        # not new readers, physical cleanup, quota release or a new attempt.
        _serve(connection, identity, code='EXPORT_SNAPSHOT_MAINTENANCE', later=True)
        return Result('HELD', identity)
    if (allocation['state'] == 'RETIRING' or job['state'] not in jobs.ACTIVE | {'READY'}
            or jobs._time(job['expires_at']) <= jobs.now()):
        released = retention.retire(connection, identity, config, budget_seconds=limits.phase_seconds)
        return Result('RELEASED' if released else 'RETIRING', identity)
    if attempt['state'] in {'OPENING', 'READING', 'EOF'}:
        # An intact backend beats an expired lease, even across process loss.
        if not attempts._guard(connection, identity):
            raise snapshots.Unavailable('EXPORT_SNAPSHOT_STILL_ACTIVE')
        if job['lease_until'] is not None and jobs._time(job['lease_until']) > jobs.now():
            _serve(connection, identity, code='EXPORT_NATIVE_WRITER_STARTING', later=True)
            return Result('WAITING', identity)
        attempts.interrupt(connection, identity, config)
        _serve(connection, identity)
        return Result('RECOVERING', identity)
    if attempt['state'] == 'RETIRING':
        attempts.cleanup(connection, identity, config)
        _serve(connection, identity)
        return Result('RECOVERING', identity)
    if not enabled:
        _serve(connection, identity, code='EXPORT_RESOURCES_DISABLED', later=True)
        return Result('DISABLED', identity)
    if attempt['state'] != 'QUEUED' or job['state'] != 'PREPARING':
        raise jobs.Unavailable('EXPORT_NATIVE_JOB_STATE_MISMATCH')
    # Preflight avoids opening snapshots while another reader is busy. The
    # real hard limit remains worker.SLOT_KEY in the ACTUAL data transaction,
    # including a race between this short preflight and worker.execute().
    if connection.scalar(select(func.pg_try_advisory_xact_lock(worker.SLOT_KEY))) is not True:
        raise jobs.Unavailable('EXPORT_NATIVE_READER_BUSY')
    _serve(connection, identity, later=True)
    return Result('EXECUTE', identity)


def _delay(engine, identity, config, limits, code, *, pin=False):
    if identity is None:
        return
    # Error handling is a separate short transaction, never a late commit of
    # a timed-out physical/metadata phase. Preserve future or released rows.
    try:
        with engine.begin() as connection, retention._bounded(connection, limits.phase_seconds):
            _maintenance(connection)
            owner = _owner(connection, config)
            if pin:
                row = lifecycle._pin(connection, identity)
                if row is not None and row['tenant_id'] == owner['tenant_id']:
                    connection.execute(lifecycle.pins.update().where(lifecycle.pins.c.pin_id == identity)
                        .values(next_at=jobs.now()+timedelta(seconds=owner['policy'].retry_seconds)))
                    lifecycle.bump_control(connection, owner)
            else:
                _serve(connection, identity, code=code, later=True)
    except (SQLAlchemyError, jobs.Unavailable, snapshots.Unavailable, files.Unavailable):
        pass


def run_once(engine, config, *, limits=None, stop=None, clock=time.monotonic, sleep=time.sleep):
    """Only explicitly enrolled native jobs; no repair, DDL or HTTP fallback."""
    limits = Limits() if limits is None else limits
    if not isinstance(limits, Limits):
        raise jobs.Unavailable('EXPORT_NATIVE_SUPERVISOR_LIMITS_INVALID')
    if config is None:
        return Result('OFF')
    if engine.dialect.name != 'postgresql' or engine.dialect.driver != 'psycopg':
        raise jobs.Unavailable('EXPORT_SNAPSHOT_POSTGRES_REQUIRED')
    if stop is not None and stop():
        return Result('STOPPED')
    identity = None
    kind = None
    try:
        with engine.begin() as connection, retention._bounded(connection, limits.phase_seconds):
            current = _maintenance(connection)
            owner = _owner(connection, config)
            selected = _select(connection, owner, current['active'])
            if selected is None:
                return Result('HELD' if current['active'] else 'IDLE')
            kind, identity = selected
            if kind == 'pin':
                lifecycle.reap_pin(connection, identity, config, _Unit(), enabled=False)
                return Result('PIN_CHECKED')
            result = _phase(connection, identity, config, limits, current['active'], owner['enabled'])
        if result.state != 'EXECUTE':
            return result
        # No control transaction spans the streaming snapshot or filesystem
        # work. execute() revalidates all admission/maintenance/token proofs.
        worker.execute(engine, identity, config, limits=limits.execution, stop=stop, clock=clock, sleep=sleep)
        with engine.begin() as connection, retention._bounded(connection, limits.phase_seconds):
            _maintenance(connection)
            _owner(connection, config)
            job = jobs._get(connection, identity)
            allocation = resources.reservation(connection, identity)
            if allocation['state'] != 'RELEASED':
                resources.served(connection, identity, next_at=job['expires_at'] if job['state'] == 'READY' else jobs.now(),
                    retiring=allocation['state'] == 'RETIRING')
            return Result(job['state'], identity)
    except (SQLAlchemyError, jobs.Unavailable, snapshots.Unavailable, files.Unavailable) as error:
        code = worker._code(error)
        _delay(engine, identity, config, limits, code, pin=kind == 'pin')
        return Result('WAITING' if identity is not None else 'UNAVAILABLE', None if kind == 'pin' else identity, code)


def environment():
    """Explicit process limits, not permission to initialize/enroll anything."""
    try:
        def integer(name, default):
            raw=os.getenv('RAIJIN_CONSOLE_EXPORT_NATIVE_'+name,str(default))
            if not raw.isdecimal() or len(raw)>19:
                raise ValueError()
            return int(raw)
        def decimal(name, default):
            raw=os.getenv('RAIJIN_CONSOLE_EXPORT_NATIVE_'+name,str(default))
            if len(raw)>32:
                raise ValueError()
            return float(raw)
        snapshot=snapshots.Limits(
            statement_timeout_ms=integer('STATEMENT_MS',2000),lock_timeout_ms=integer('LOCK_MS',250),
            idle_timeout_ms=integer('IDLE_MS',30000),lifetime_seconds=decimal('LIFETIME_SECONDS',21600),
            batch_rows=integer('BATCH_ROWS',128))
        limits=Limits(worker.Limits(snapshot=snapshot,bytes_per_second=integer('RATE_BYTES_PER_SECOND',16*1024**2)),
            phase_seconds=decimal('PHASE_SECONDS',2))
        poll,idle=decimal('POLL_SECONDS',.25),decimal('IDLE_SECONDS',5)
        if not all(math.isfinite(value) and .25<=value<=30 for value in (poll,idle)) or idle<poll:
            raise ValueError()
        return limits,poll,idle
    except (ValueError,TypeError,OverflowError):
        raise jobs.Unavailable('EXPORT_NATIVE_SERVICE_CONFIGURATION_INVALID') from None


def main(argv=None, *, engine=None, stop_event=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--once',action='store_true',help='One phase or snapshot; no automatic retry loop')
    options=parser.parse_args(argv)
    enabled=os.getenv('RAIJIN_CONSOLE_EXPORT_NATIVE_ENABLED','0')
    if enabled=='0':
        print(json.dumps({'state':'OFF'}),flush=True)
        return 0
    try:
        if enabled!='1':
            raise jobs.Unavailable('EXPORT_NATIVE_SERVICE_CONFIGURATION_INVALID')
        limits,poll,idle=environment()
        from app import console_export_runtime as runtime
        config=runtime.configured()
        if config is None or config.storage_identity is None:
            raise jobs.Unavailable('EXPORT_RUNTIME_CONFIGURATION_INVALID')
        # Default-OFF/help/invalid configuration never import the app engine.
        if engine is None:
            from app.main import engine
    except (jobs.Unavailable,files.Unavailable):
        print(json.dumps({'state':'UNAVAILABLE','code':'EXPORT_NATIVE_SERVICE_CONFIGURATION_INVALID'}),file=sys.stderr)
        return 2
    stopped=threading.Event() if stop_event is None else stop_event
    previous={}
    if threading.current_thread() is threading.main_thread():
        for name in (signal.SIGINT,signal.SIGTERM):
            previous[name]=signal.getsignal(name)
            signal.signal(name,lambda *_args:stopped.set())
    last=None
    heartbeat=None
    try:
        heartbeat=Heartbeat(stopped)
        heartbeat.start()
        validated=False
        while not stopped.is_set():
            if not validated:
                service_preflight(engine,config,limits)
                heartbeat.write('READY')
                validated=True
            result=run_once(engine,config,limits=limits,stop=stopped.is_set)
            if result.state=='UNAVAILABLE':
                heartbeat.write('RETRYING');validated=False
            # Bounded metadata only; no SQL/provider/path/CSV/credential text.
            document=asdict(result)
            if document!=last:
                print(json.dumps(document,sort_keys=True),flush=True)
                last=document
            if options.once:
                return 2 if result.state=='UNAVAILABLE' or heartbeat.failed else 0
            stopped.wait(idle if result.state in {'IDLE','HELD','DISABLED','UNAVAILABLE','WAITING'} else poll)
        return 2 if heartbeat.failed else 0
    except (OSError,SQLAlchemyError,jobs.Unavailable,snapshots.Unavailable,files.Unavailable):
        print(json.dumps({'state':'UNAVAILABLE','code':'EXPORT_NATIVE_SERVICE_PREFLIGHT_UNAVAILABLE'}),file=sys.stderr)
        return 2
    finally:
        if heartbeat:heartbeat.close()
        for name,handler in previous.items():
            signal.signal(name,handler)


if __name__=='__main__':
    raise SystemExit(main())
