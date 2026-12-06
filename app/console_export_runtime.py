"""A fair, explicitly configured child turn of the existing Root.

Only source-report has a native adapter so far. No HTTP route is switched,
no store is initialized on import/startup/read, and configuration is opt-in.
Expiry/cancellation fence metadata but DO NOT free quota without physical GC.
"""
from dataclasses import dataclass, field
from datetime import timedelta
import hashlib
import json
import math
import os
import stat
import time

from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy import func, inspect, select, text, update

from app import (console_export_jobs as jobs, console_export_inputs as inputs,
    console_export_resources as resources, console_export_source_report as report,
    console_export_store as files, console_generation_context as context)
from app import (console_export_native_report as native_report, console_export_report_snapshot as native_inputs,
    console_export_report_integrity as native_integrity)

ADAPTERS = frozenset({'source-report'})
_cache = None


def _pairs(values):
    result = {}
    for key, value in values:
        if key in result:
            raise ValueError('Duplicate signing configuration field')
        result[key] = value
    return result


@dataclass(frozen=True)
class Config:
    store: files.Store
    signing_key: str = field(repr=False)
    signing_generation: str
    storage_identity: str | None = None

    def __post_init__(self):
        if (not isinstance(self.store, files.Store) or not jobs._hex(self.signing_key, 64) or not jobs._hex(self.signing_generation)
                or self.storage_identity is not None and not jobs._hex(self.storage_identity)):
            raise jobs.Unavailable('EXPORT_RUNTIME_CONFIGURATION_INVALID')

    @property
    def binding(self):
        # Detect path/key/generation drift without exposing/persisting a key.
        value = dict(root=str(self.store.root), generation=self.signing_generation, key=self.signing_key)
        if self.storage_identity is not None:
            value['storage_identity'] = self.storage_identity
        raw = jobs._json(value, 8192)
        return hashlib.sha256(raw.encode()).hexdigest()


def read_config(store_path, key_path):
    """Explicit, read-only configuration probe, with no process cache or DB."""
    try:
        path = files.Store(key_path).root
        # Pin each parent too: a private final key through a symlinked parent
        # must not silently select another deployment's signing material.
        with files.Store(path)._parent() as parent:
            fd = os.open(path.name, files.READ_FLAGS, dir_fd=parent)
            try:
                before = os.fstat(fd)
                if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid()
                        or before.st_mode & 0o077 or not 0 < before.st_size <= 512):
                    raise ValueError()
                raw = os.read(fd, 513)
                after = os.fstat(fd)
                if (len(raw) != before.st_size or (before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns)
                        != (after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns)):
                    raise ValueError()
            finally:
                os.close(fd)
        value = json.loads(raw, object_pairs_hook=_pairs)
        if (type(value) is not dict or type(value.get('protocol')) is not int or value['protocol'] not in {1, 2}
                or set(value) != ({'protocol', 'generation', 'key'} if value['protocol'] == 1
                    else {'protocol', 'generation', 'key', 'storage_identity'})):
            raise ValueError()
        return Config(files.Store(store_path), value['key'], value['generation'], value.get('storage_identity'))
    except (OSError, ValueError, TypeError):
        raise jobs.Unavailable('EXPORT_RUNTIME_CONFIGURATION_INVALID') from None


def configured():
    """Immutable per-process configuration; provision/rotation need explicit work.

    Merely configuring paths, importing, or issuing GET never creates files.
    """
    global _cache
    paths = (os.getenv('RAIJIN_CONSOLE_EXPORT_STORE'), os.getenv('RAIJIN_CONSOLE_EXPORT_KEY_FILE'))
    if not any(paths):
        return None
    if _cache is not None and _cache[0] == paths:
        if isinstance(_cache[1], str):
            raise jobs.Unavailable(_cache[1])
        return _cache[1]
    try:
        config = read_config(*paths)
    except jobs.Unavailable:
        _cache = (paths, 'EXPORT_RUNTIME_CONFIGURATION_INVALID')
        raise jobs.Unavailable('EXPORT_RUNTIME_CONFIGURATION_INVALID') from None
    _cache = (paths, config)
    return config


def _enabled(connection, current, config):
    if (context.slot() != 1 or current['state'] != 'SHADOW' or not current['capture_enabled']
            or not current['baseline_complete'] or config is None):
        return None
    row = resources.state(connection)
    return row if row is not None and row['enabled'] and row['binding'] == config.binding else None


def work_pending(connection, current, at):
    try:
        config = configured()
        row = _enabled(connection, current, config)
        identity = resources.next_job(connection, row, at) if row is not None else None
        if identity is not None and resources.reservation(connection, identity) is not None:
            return True
        if row is not None and config.storage_identity is not None:
            from app import console_export_lifecycle as lifecycle
            return lifecycle.retiring_job(connection, row, at) is not None or lifecycle.expired_pin(connection, row, at) is not None
        return False
    except jobs.Unavailable:
        return False  # Administrative diagnostic, never break other families.


def _input_usage(frame):
    # Conservative LOGICAL allowance, not a claim about exact PostgreSQL disk
    # pages/MVCC/index bloat. Physical free space is checked separately per turn.
    return 2*frame['raw_bytes']+frame['next_fragment']*256+frame['node_count']*4096+inputs.FRAME_UNIT_BYTES


def native_mode(connection):
    """Known pre99 journals keep their adapter; schema damage is not fallback."""
    if inspect(connection).has_table(native_inputs.frames.name):
        return True
    if inspect(connection).has_table('raijin_schema_revisions'):
        revision = connection.scalar(text('SELECT max(version) FROM raijin_schema_revisions'))
        return revision is not None and revision >= 99
    return False


def _bytes_used(connection):
    value = connection.info.get('console_export_byte_usage')
    return value[1] if value and value[0] is connection.get_transaction() else 0


def _pay_bytes(connection, size):
    connection.info['console_export_byte_usage'] = (connection.get_transaction(), _bytes_used(connection)+size)


def quiet_turn_pending(connection, current, at):
    """Only a real charged, not-yet-frozen native request needs a quiet turn."""
    config = configured()
    owner = _enabled(connection, current, config)
    if owner is None or not native_mode(connection):
        return False
    identity = resources.next_job(connection, owner, at)
    if identity is None:
        return False
    state = connection.scalar(select(jobs.jobs.c.state).where(jobs.jobs.c.job_id == identity,
        jobs.jobs.c.protocol == jobs.VERSION))
    return (state == 'PREPARING' and connection.scalar(select(inputs.frames.c.input_id).where(
        inputs.frames.c.input_id == identity)) is None and connection.scalar(select(native_inputs.frames.c.input_id)
        .where(native_inputs.frames.c.input_id == identity)) is None)


def _abort_capture(connection, identity, code):
    """Fixed closing writes, not another scan after Root's deadline.

    If a custom guard prevents fencing, the derived Root transaction MUST roll
    back. Domain/outbox transactions and transfer workers are independent.
    """
    connection.execute(update(native_inputs.frames).where(native_inputs.frames.c.input_id == identity,
        native_inputs.frames.c.protocol == native_inputs.VERSION, native_inputs.frames.c.state == 'CAPTURING')
        .values(state='ABORTED', error_code=code))
    connection.execute(update(native_inputs.control).where(native_inputs.control.c.id == 1,
        native_inputs.control.c.input_id == identity).values(input_id=None))


def observe_root(connection, current, batch):
    """Derived fixed-fanout COW of ALREADY paid original Root entities.

    Never another worker or domain replay. Each original batch has at most
    8*n+1 admitted before-image operations (hard cap1000), 16MiB shared with
    the export child and the same deadline. Operations are reported separately
    from original entities, like the existing contribution-cell write fanout.
    """
    if context.slot() != 1 or not native_mode(connection):
        return 0
    identity = connection.scalar(select(native_inputs.control.c.input_id).where(native_inputs.control.c.id == 1))
    if identity is None:
        return 0
    header = connection.execute(select(native_inputs.frames.c.protocol, native_inputs.frames.c.state,
        native_inputs.frames.c.root_namespace, native_inputs.frames.c.root_generation,
        native_inputs.frames.c.root_contract, native_inputs.frames.c.tenant_id, native_inputs.frames.c.source_id,
        native_inputs.frames.c.input_limit).where(native_inputs.frames.c.input_id == identity)).mappings().first()
    from app import console_read_models as rm
    if (header is None or type(header['protocol']) is not int or header['protocol'] != native_inputs.VERSION
            or type(header['root_contract']) is not int or header['root_contract'] != rm.CONTRACT_VERSION
            or header['state'] not in {'CAPTURING','SEALED','ABORTED','RETIRING'}):
        raise jobs.Unavailable('EXPORT_REPORT_CAPTURE_UNSUPPORTED')
    if header['state'] != 'CAPTURING':
        connection.execute(update(native_inputs.control).where(native_inputs.control.c.id == 1,
            native_inputs.control.c.input_id == identity).values(input_id=None))
        return 0
    if ((header['root_namespace'], header['root_generation'], header['root_contract'])
            != (current['tenant_id'], current['generation'], rm.CONTRACT_VERSION)
            or current['state'] != 'SHADOW' or not current['baseline_complete'] or configured() is None):
        _abort_capture(connection, identity, 'EXPORT_REPORT_ROOT_CHANGED')
        return 0
    if not native_integrity.ready(connection):
        _abort_capture(connection, identity, 'EXPORT_REPORT_GUARD_CHANGED')
        return 0
    allocation = resources.reservation(connection, identity)
    job = connection.execute(select(jobs.jobs.c.protocol, jobs.jobs.c.tenant_id, jobs.jobs.c.owner_id,
        jobs.jobs.c.scope_id, jobs.jobs.c.kind, jobs.jobs.c.state, jobs.jobs.c.expires_at)
        .where(jobs.jobs.c.job_id == identity)).mappings().first()
    if (allocation is None or job is None or type(job['protocol']) is not int or job['protocol'] != jobs.VERSION
            or (allocation['tenant_id'], allocation['input_bytes']) != (header['tenant_id'], header['input_limit'])
            or (job['tenant_id'], job['owner_id'], job['scope_id'], job['kind']) !=
                (allocation['tenant_id'], allocation['owner_id'], header['source_id'], 'source-report')):
        _abort_capture(connection, identity, 'EXPORT_RESERVATION_JOB_MISMATCH')
        return 0
    if allocation['state'] != 'LIVE' or job['state'] != 'PREPARING' or jobs._time(job['expires_at']) <= jobs.now():
        _abort_capture(connection, identity, 'EXPORT_REPORT_JOB_ENDED')
        return 0
    if not batch['ledger'] and not batch['deltas']:
        return 0
    paid = connection.info.get('console_projection_budget')
    if not paid or paid[0] is not connection.get_transaction():
        raise jobs.Unavailable('EXPORT_ROOT_UNIT_REQUIRED')
    available = inputs.MAX_UNIT_BYTES-_bytes_used(connection)
    if available <= 0 or time.monotonic() >= paid[1]:
        _abort_capture(connection, identity, 'EXPORT_INPUT_UNIT_EXHAUSTED')
        return 0
    budget = inputs.Budget(min(1000, 1+8*max(1, len(batch['ledger']))), available, paid[1])
    try:
        native_inputs.observe(connection, current, batch['ledger'], batch.get('previous', {}), batch['deltas'], budget)
    except inputs.Deferred:
        _abort_capture(connection, identity, 'EXPORT_INPUT_UNIT_EXHAUSTED')
    finally:
        _pay_bytes(connection, budget.used_bytes)
    connection.info['console_export_copy_work'] = (connection.get_transaction(), budget.used_entities)
    return budget.used_entities


def _metadata_ready(connection, current):
    from app import console_read_models as rm
    rows = dict(connection.execute(select(rm.facts.checkpoint.c.entity_type, rm.facts.checkpoint.c.done).where(
        rm.facts.checkpoint.c.tenant_id == current['tenant_id'],
        rm.facts.checkpoint.c.entity_type.in_(['sources', 'waves'])).limit(2)).all())
    if set(rows) != {'sources', 'waves'} or not all(rows.values()):
        raise inputs.Deferred('EXPORT_REPORT_METADATA_PREPARING')
    # This is an APPLIED point, not a comparison against live ORM fields.
    # Completed replay waits for its own queued pages to be acknowledged.
    # Requiring an empty metadata inbox here would starve new captures under
    # continuous source/wave changes; their before-images belong to COW.


def _prepare_native(connection, current, row, lease, allocation, budget, frame):
    from app import console_export_inventory_snapshot as inventory
    identity = row['job_id']
    if frame is not None and ((frame['tenant_id'], frame['source_id'], frame['input_limit']) !=
            (row['tenant_id'], row['scope_id'], allocation['input_bytes'])):
        raise jobs.Unavailable('EXPORT_INPUT_OWNER_MISMATCH')
    if frame is None:
        if inventory.busy(connection):
            raise inputs.Deferred('EXPORT_CAPTURE_BUSY')
        if allocation['input_bytes']<native_inputs.FRAME_BYTES:
            raise jobs.Unavailable('EXPORT_INPUT_RESERVATION_EXCEEDED')
        if connection.info.get('console_export_capture_boundary') is not connection.get_transaction():
            raise inputs.Deferred('EXPORT_REPORT_BOUNDARY_PENDING')
        from app import console_read_models as rm
        if not rm.scopes.source_allowed(connection,row['scope_id']):
            raise jobs.Unavailable('EXPORT_REPORT_SCOPE_CHANGED')
        _metadata_ready(connection, current)
        try:
            frame = native_inputs.start(connection, current, identity, row['scope_id'], budget,
                tenant_id=row['tenant_id'], input_limit=allocation['input_bytes'])
        except native_inputs.values.UpgradePending:
            raise inputs.Deferred('EXPORT_REPORT_METADATA_PREPARING') from None
        except jobs.Unavailable as error:
            if str(error)=='EXPORT_REPORT_SOURCE_MISSING':
                # A just-created source may be visible to HTTP before its
                # first Root packet. This PK is admission only, never data
                # used in the frozen header/counters.
                exists=connection.execute(text('SELECT id FROM sources WHERE id=:id'),dict(id=row['scope_id'])).first()
                if exists is not None:
                    raise inputs.Deferred('EXPORT_REPORT_SCOPE_PREPARING') from None
            raise
    elif frame['state'] == 'CAPTURING':
        frame = native_inputs.advance(connection, current, identity, budget)
    elif frame['state'] == 'SEALED':
        budget.pay(1, native_inputs.FRAME_BYTES)
        lease = native_report.bind(connection, lease)
    else:
        raise jobs.Unavailable('EXPORT_REPORT_CAPTURE_ABORTED')
    if ((frame['tenant_id'], frame['source_id']) != (row['tenant_id'], row['scope_id'])
            or frame['used_bytes'] > allocation['input_bytes']):
        raise jobs.Unavailable('EXPORT_INPUT_RESERVATION_EXCEEDED')
    return lease


def _space(config, policy):
    # Artifact volume only: this is not telemetry for PostgreSQL on a separate
    # volume. Database layout/bloat/headroom remains an operational gate.
    if config.storage_identity is not None:
        config.store.verify_identity(config.storage_identity)
    if config.store.available_bytes() < policy.min_free_bytes+inputs.MAX_UNIT_BYTES:
        raise inputs.Deferred('EXPORT_STORAGE_HEADROOM_LOW')


def _phase(connection, current, allocation, config, budget):
    identity = allocation['job_id']
    protocol = connection.scalar(select(jobs.jobs.c.protocol).where(jobs.jobs.c.job_id == identity))
    if protocol != jobs.VERSION or type(protocol) is not int:
        raise inputs.Deferred('EXPORT_JOB_PROTOCOL_UNSUPPORTED')
    row = jobs._get(connection, identity)
    if (row is None or (row['tenant_id'], row['owner_id'], row['byte_limit'])
            != (allocation['tenant_id'], allocation['owner_id'], allocation['output_bytes'])):
        raise jobs.Unavailable('EXPORT_RESERVATION_JOB_MISMATCH')
    if jobs._time(row['expires_at']) <= jobs.now():
        budget.pay(1)
        resources.expire(connection, identity)
        return
    if row['state'] not in jobs.ACTIVE:
        budget.pay(1)
        resources.served(connection, identity, next_at=row['expires_at'] if row['state']=='READY' else jobs.now(),
            retiring=row['state'] != 'READY')
        return
    if row['kind'] not in ADAPTERS:
        raise inputs.Deferred('EXPORT_ADAPTER_UNAVAILABLE')
    owner = resources.state(connection)
    _space(config, owner['policy'])
    lease = jobs.claim(connection, identity)
    if lease is None:
        raise inputs.Deferred('EXPORT_WRITER_BUSY')
    old_frame = inputs._frame(connection, identity)
    use_native = native_mode(connection)
    new_frame = native_inputs._frame(connection, identity) if use_native else None
    if old_frame is not None and new_frame is not None:
        raise jobs.Unavailable('EXPORT_INPUT_FORMAT_CONFLICT')
    use_native = use_native and old_frame is None
    adapter = native_report if use_native else report
    if use_native and not native_integrity.ready(connection):
        raise inputs.Deferred('EXPORT_INPUT_GUARD_UNAVAILABLE')
    if row['state'] == 'PREPARING':
        frame = old_frame
        if use_native:
            lease = _prepare_native(connection, current, row, lease, allocation, budget, new_frame)
        elif frame is None:
            frame = inputs.capture_source_report(connection, lease, current, budget)
        elif frame['state'] != 'READY':
            frame = inputs.advance(connection, lease, budget)
        else:
            budget.pay(1, inputs.FRAME_UNIT_BYTES)
            lease = jobs.bind_point(connection, lease, inputs.point(connection, identity), verifier=report.verifier(identity))
        if not use_native and _input_usage(frame) > allocation['input_bytes']:
            raise jobs.Unavailable('EXPORT_INPUT_RESERVATION_EXCEEDED')
    else:
        proof = adapter.verifier(identity)
        if proof(connection, row['point'], row['checkpoint'], complete=True):
            budget.pay(1, inputs.FRAME_UNIT_BYTES)
            jobs.finish(connection, lease, verifier=proof, signing_key=config.signing_key,
                signing_generation=config.signing_generation)
            resources.served(connection, identity, next_at=row['expires_at'])
            return
        intent = jobs._intent(connection, identity, row['next_part'])
        if intent is None:
            lease = adapter.plan(connection, lease, budget)
        else:
            # The intent came from an EARLIER committed Root unit. Only now
            # may the private directory/part be materialized on disk.
            config.store.create_job(identity)
            lease = adapter.commit(connection, lease, config.store, budget)
    jobs.release(connection, lease)
    resources.served(connection, identity, next_at=jobs.now())


def _advance_unit(connection, current, at, limit, *, deadline, budget):
    """At most ONE phase in ONE active Root transaction, including retries.

    Savepoint rollback preserves the previous committed intent after fsync.
    A staging generation cannot run this global child lane a second time.
    Caller charges returned work against Root's remaining entity allowance.
    """
    if type(limit) is not int or not 0 <= limit <= 1000:
        raise ValueError('Invalid export Root allowance')
    if not limit or time.monotonic() >= deadline:
        return 0
    config = configured()
    if _enabled(connection, current, config) is None:
        return 0
    # Root owns the advisory lock before entering its child lanes. Resource
    # mutations consistently lock the singleton BEFORE any job/owner row.
    row = resources.state(connection, locked=True)
    if not row['enabled'] or row['binding'] != config.binding:
        return 0
    identity = resources.next_job(connection, row, at)
    if config.storage_identity is not None:
        from app import console_export_lifecycle as lifecycle
        choices = [('produce', identity), ('retire', lifecycle.retiring_job(connection, row, at)),
            ('pin', lifecycle.expired_pin(connection, row, at))]
        start = row['revision'] % len(choices)
        selected = next((choices[(start+offset) % len(choices)] for offset in range(len(choices))
            if choices[(start+offset) % len(choices)][1] is not None), None)
        if selected is not None and selected[0] != 'produce':
            kind, target = selected
            try:
                with connection.begin_nested():
                    if kind == 'retire':
                        lifecycle.retire(connection, current, target, config, budget)
                    else:
                        lifecycle.reap_pin(connection, target, config, budget)
            except (jobs.Unavailable, files.Unavailable) as error:
                if kind == 'retire':
                    wait = (str(error) if isinstance(error, inputs.Deferred) else 'EXPORT_DOWNLOAD_ACTIVE'
                        if isinstance(error, files.Busy) else 'EXPORT_RETIREMENT_REVIEW')
                    resources.served(connection, target, next_at=jobs.now()+timedelta(seconds=row['policy'].retry_seconds),
                        wait_code=wait, retiring=True)
                else:
                    connection.execute(lifecycle.pins.update().where(lifecycle.pins.c.pin_id == target).values(
                        next_at=jobs.now()+timedelta(seconds=row['policy'].retry_seconds)))
                    lifecycle.bump_control(connection)
            return max(1, budget.used_entities)
    if identity is None:
        return 0
    try:
        allocation = resources.reservation(connection, identity)
    except jobs.Unavailable:
        return 0  # Preserve incompatible metadata; do not fail other Root lanes.
    try:
        with connection.begin_nested():
            _phase(connection, current, allocation, config, budget)
    except (inputs.Deferred, files.Unavailable) as error:
        code = str(error) if isinstance(error, inputs.Deferred) else 'EXPORT_STORE_UNAVAILABLE'
        resources.served(connection, identity, next_at=jobs.now()+timedelta(seconds=row['policy'].retry_seconds), wait_code=code)
    except (jobs.Unavailable, inputs.parser.InvalidArchiveJSON, IntegrityError) as error:
        if isinstance(error, jobs.Unavailable) and str(error) in {'EXPORT_LEASE_STALE', 'EXPORT_JOB_CHANGED',
                'EXPORT_JOB_INCOMPATIBLE', 'EXPORT_INPUT_INCOMPATIBLE', 'EXPORT_RESERVATION_JOB_MISMATCH',
                'EXPORT_REPORT_FRAME_INCOMPATIBLE', 'EXPORT_REPORT_CONTRACT_CHANGED'}:
            resources.served(connection, identity, next_at=jobs.now()+timedelta(seconds=row['policy'].retry_seconds), wait_code='EXPORT_JOURNAL_RETRY')
        else:
            # Claim again AFTER rolling back the unsuccessful phase. Never
            # fail/modify an unsupported journal or adopt an uncharged job.
            candidate = jobs._get(connection, identity)
            if candidate is None or candidate['state'] not in jobs.ACTIVE:
                raise
            lease = jobs.claim(connection, identity)
            if lease is None:
                raise
            code = (str(error) if isinstance(error, jobs.Unavailable)
                else 'EXPORT_INPUT_INVALID')
            jobs.fail(connection, lease, code)
            resources.served(connection, identity, next_at=jobs.now(), retiring=True)
    except DBAPIError:
        resources.served(connection, identity, next_at=jobs.now()+timedelta(seconds=row['policy'].retry_seconds), wait_code='EXPORT_DATABASE_RETRY')
    return max(1, budget.used_entities)


def guarded_advance(connection, current, at, limit, *, deadline):
    """Isolate even admission-lock timeouts from the rest of Root's unit."""
    if type(limit) is not int or not 0 <= limit <= 1000:
        raise ValueError('Invalid export Root allowance')
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise ValueError('Invalid export Root deadline')
    if not limit or time.monotonic() >= deadline:
        return 0
    if connection.info.get('console_export_turn') is connection.get_transaction():
        return 0
    paid = connection.info.get('console_projection_budget')
    if (not isinstance(paid, tuple) or len(paid) != 2 or paid[0] is not connection.get_transaction()
            or deadline > paid[1]):
        raise jobs.Unavailable('EXPORT_ROOT_UNIT_REQUIRED')
    available = inputs.MAX_UNIT_BYTES-_bytes_used(connection)
    if available <= 0:
        return 0
    budget = inputs.Budget(min(limit, 200), available, deadline)
    connection.info['console_export_turn'] = connection.get_transaction()
    try:
        # The singleton lock itself belongs inside the savepoint. Catching a
        # PostgreSQL lock_timeout OUTSIDE one leaves Root's transaction aborted.
        with connection.begin_nested():
            return _advance_unit(connection, current, at, limit, deadline=deadline, budget=budget)
    except (jobs.Unavailable, DBAPIError):
        # Never "repair" a future journal or emit provider/SQL details. Keep
        # attempted work charged even when the private phase was rolled back.
        return max(1, budget.used_entities)
    finally:
        _pay_bytes(connection, budget.used_bytes)
