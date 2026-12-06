"""Download pins and bounded retirement of generated (never canonical) data.

Database lease TTL is NOT proof of a dead client. Shared per-job flock protects
every output byte; expired pins are reaped only after an exclusive probe proves
no reader/writer still holds that inode. No transaction spans client yields.

Retirement confirms SQL intents before filesystem deletion, and releases quota
only after exact file-directory and input/part absence. No recursive deletion,
namespace GC, provider operation, or HTTP authorization is implemented here.
"""
from contextlib import ExitStack, contextmanager
from datetime import timedelta
import time
from uuid import uuid4

from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
    String, Table, delete, func, inspect, select, tuple_, update)

from app import (console_export_jobs as jobs, console_export_inputs as inputs,
    console_export_resources as resources, console_export_store as files)
from app import console_export_report_snapshot as native_inputs, console_export_report_integrity as native_integrity
from app import (console_export_inventory_snapshot as inventory_inputs,
    console_export_inventory_integrity as inventory_integrity, console_export_object_inputs as object_inputs,
    console_export_spool as spool, console_export_spool_integrity as spool_integrity,
    console_export_original_versions as admitted)

VERSION = 1
PIN_SECONDS = 60
STAGES = ('PARTS', 'DIRECTORY_VALIDATE', 'DIRECTORY_REMOVE', 'INPUT_NODES', 'INPUT_PARTS', 'INPUT_FRAME',
    'NATIVE_ROWS', 'NATIVE_CELLS', 'NATIVE_WAVES', 'NATIVE_FRAME', 'SPOOL', 'INVENTORY_INPUTS', 'FINALIZE', 'DONE')
metadata = MetaData()
pins = Table('console_export_download_pins', metadata,
    Column('pin_id', String(32), primary_key=True), Column('token', String(32), nullable=False),
    Column('protocol', Integer, nullable=False), Column('tenant_id', String(64), nullable=False),
    Column('owner_id', BigInteger, nullable=False), Column('job_id', String(32), nullable=False),
    Column('state', String(16), nullable=False), Column('expires_at', DateTime(timezone=True), nullable=False),
    Column('next_at', DateTime(timezone=True), nullable=False),
    Index('ix_console_export_pin_due', 'tenant_id', 'protocol', 'next_at', 'expires_at', 'pin_id'),
    Index('ix_console_export_pin_job', 'job_id', 'pin_id'),
    Index('ix_console_export_pin_owner', 'tenant_id', 'owner_id', 'pin_id'))
retirements = Table('console_export_retirements', metadata,
    Column('job_id', String(32), primary_key=True), Column('protocol', Integer, nullable=False),
    Column('binding', String(64), nullable=False), Column('storage_identity', String(32), nullable=False),
    Column('stage', String(24), nullable=False), Column('transaction_id', String(64), nullable=False),
    Column('updated_at', DateTime(timezone=True), nullable=False), Column('completed_at', DateTime(timezone=True)))


def _identity(config):
    if not jobs._hex(config.storage_identity):
        raise jobs.Unavailable('EXPORT_STORE_IDENTITY_REQUIRED')
    return config.storage_identity


def _control(connection, config, *, enabled=True):
    row = resources.state(connection, locked=True)
    if row is None or row['binding'] != config.binding or enabled and not row['enabled']:
        raise jobs.Unavailable('EXPORT_RESOURCES_UNAVAILABLE')
    _identity(config)
    return row


def bump_control(connection, control=None):
    row = control or resources.state(connection, locked=True)
    connection.execute(update(resources.control).where(resources.control.c.id == 1).values(
        revision=row['revision']+1, updated_at=jobs.now()))


def _allocation(connection, control, identity):
    value = resources.reservation(connection, identity)
    if value is None or value['tenant_id'] != control['tenant_id']:
        raise jobs.Unavailable('EXPORT_RESERVATION_MISSING')
    return value


def _job(connection, control, allocation):
    connection.execute(select(jobs.jobs.c.job_id).where(jobs.jobs.c.job_id == allocation['job_id']).with_for_update())
    row = jobs._get(connection, allocation['job_id'])
    if (row is None or (row['tenant_id'], row['owner_id'], row['byte_limit'])
            != (control['tenant_id'], allocation['owner_id'], allocation['output_bytes'])):
        raise jobs.Unavailable('EXPORT_RESERVATION_JOB_MISMATCH')
    return row


def _pin(connection, identity):
    if not jobs._hex(identity):
        raise jobs.Unavailable('EXPORT_PIN_INVALID')
    row = connection.execute(select(*jobs._columns(pins)).where(pins.c.pin_id == identity)).mappings().first()
    if row is None:
        return None
    if (type(row['protocol']) is not int or row['protocol'] != VERSION or not jobs._hex(row['token'])
            or not jobs._hex(row['job_id']) or not jobs._tenant(row['tenant_id']) or not jobs._int(row['owner_id'])
            or row['state'] not in {'PLANNED', 'ACTIVE'}):
        raise jobs.Unavailable('EXPORT_PIN_INCOMPATIBLE')
    return dict(row)


def _any_pin(connection, identity):
    return connection.execute(select(pins.c.pin_id).where(pins.c.job_id == identity).limit(1)).first() is not None


@jobs._atomic
def plan_download(connection, config, identity, *, owner):
    """Commit this bounded intent before acquiring a filesystem read lock."""
    if not jobs._int(owner):
        raise jobs.Unavailable('EXPORT_OWNER_INVALID')
    control = _control(connection, config, enabled=False)
    allocation = _allocation(connection, control, identity)
    if allocation['owner_id'] != owner or allocation['state'] != 'LIVE':
        raise jobs.Unavailable('EXPORT_DOWNLOAD_UNAVAILABLE')
    row = _job(connection, control, allocation)
    jobs.verify_ready(row, signing_key=config.signing_key, signing_generation=config.signing_generation)
    maximum = min(64, control['policy'].global_jobs*2)
    # Every retained pin occupies a slot, including expired records whose OS
    # reader has not been proved dead. A growing historical COUNT is not used.
    values = list(connection.execute(select(pins.c.owner_id, func.substr(pins.c.job_id, 1, 33), pins.c.protocol)
        .where(pins.c.tenant_id == control['tenant_id']).limit(maximum+1)))
    if any(type(value.protocol) is not int or value.protocol != VERSION for value in values):
        raise jobs.Unavailable('EXPORT_PIN_INCOMPATIBLE')
    if (len(values) >= maximum or sum(value[0] == owner for value in values) >= min(16, control['policy'].owner_jobs*2)
            or sum(value[1] == identity for value in values) >= 2):
        raise jobs.Unavailable('EXPORT_DOWNLOAD_SLOTS_EXHAUSTED')
    pin, token = uuid4().hex, uuid4().hex
    until = jobs.now()+timedelta(seconds=PIN_SECONDS)
    connection.execute(pins.insert().values(pin_id=pin, token=token, protocol=VERSION, tenant_id=control['tenant_id'],
        owner_id=owner, job_id=identity, state='PLANNED', expires_at=until, next_at=until))
    bump_control(connection, control)
    return pin, token


@jobs._atomic
def activate_download(connection, config, pin_id, token):
    control = _control(connection, config, enabled=False)
    pin = _pin(connection, pin_id)
    if (pin is None or pin['token'] != token or pin['tenant_id'] != control['tenant_id']
            or pin['state'] != 'PLANNED' or jobs._time(pin['expires_at']) <= jobs.now()):
        raise jobs.Unavailable('EXPORT_PIN_EXPIRED')
    allocation = _allocation(connection, control, pin['job_id'])
    row = _job(connection, control, allocation)
    jobs.verify_ready(row, signing_key=config.signing_key, signing_generation=config.signing_generation)
    if allocation['state'] != 'LIVE' or allocation['owner_id'] != pin['owner_id']:
        raise jobs.Unavailable('EXPORT_DOWNLOAD_UNAVAILABLE')
    until = jobs.now()+timedelta(seconds=PIN_SECONDS)
    connection.execute(update(pins).where(pins.c.pin_id == pin_id).values(state='ACTIVE', expires_at=until, next_at=until))
    bump_control(connection, control)
    return row


@jobs._atomic
def heartbeat_download(connection, config, pin_id, token):
    """Only a continuously held shared-reader context calls this internal API.

    A paused stream may renew an old TTL: the reaper cannot erase that pin
    while its real shared flock remains alive. No new download is admitted.
    """
    control = _control(connection, config, enabled=False)
    pin = _pin(connection, pin_id)
    if pin is None or pin['token'] != token or pin['state'] != 'ACTIVE' or pin['tenant_id'] != control['tenant_id']:
        raise jobs.Unavailable('EXPORT_PIN_EXPIRED')
    until = jobs.now()+timedelta(seconds=PIN_SECONDS)
    connection.execute(update(pins).where(pins.c.pin_id == pin_id).values(expires_at=until, next_at=until))
    bump_control(connection, control)


@jobs._atomic
def close_download(connection, config, pin_id, token):
    control = _control(connection, config, enabled=False)
    pin = _pin(connection, pin_id)
    if pin is None:
        return
    if pin['token'] != token or pin['tenant_id'] != control['tenant_id']:
        raise jobs.Unavailable('EXPORT_PIN_INVALID')
    connection.execute(delete(pins).where(pins.c.pin_id == pin_id))
    bump_control(connection, control)


@contextmanager
def _download_transaction(engine):
    """A busy Root/resource row must not indefinitely hold a browser thread."""
    with engine.begin() as connection:
        if connection.dialect.name == 'postgresql':
            connection.exec_driver_sql("SET LOCAL statement_timeout='2000ms'")
            connection.exec_driver_sql("SET LOCAL lock_timeout='250ms'")
        yield connection


class Download:
    """Service object, not a StreamingResponse. Caller must close on ALL paths.

    First bytes/manifest are verified BEFORE returning, so a future HTTP
    adapter can set Content-Length and status only after admission succeeds.
    chunks() closes on completion/cancellation; an adapter must additionally
    close if headers/response construction fail before iteration starts.
    """
    def __init__(self, engine, config, identity, owner):
        self.engine, self.config = engine, config
        self.stack = ExitStack()
        self.iterator = None
        self.closed = False
        self.pin_id = self.token = None
        try:
            with _download_transaction(engine) as connection:
                self.pin_id, self.token = plan_download(connection, config, identity, owner=owner)
            reader = self.stack.enter_context(config.store.reader(identity, _identity(config)))
            with _download_transaction(engine) as connection:
                self.row = activate_download(connection, config, self.pin_id, self.token)
            self.iterator = jobs.output(engine, reader, self.row, signing_key=config.signing_key,
                signing_generation=config.signing_generation)
            self.first = next(self.iterator, None)
            self.heartbeat_at = time.monotonic()
        except BaseException:
            self.close()
            raise

    def __repr__(self):
        return '<GeneratedExportDownload closed='+str(self.closed)+'>'

    def chunks(self):
        if self.closed:
            raise jobs.Unavailable('EXPORT_DOWNLOAD_CLOSED')
        try:
            if self.first is not None:
                yield self.first
            for body in self.iterator:
                if time.monotonic()-self.heartbeat_at >= 15:
                    with _download_transaction(self.engine) as connection:
                        heartbeat_download(connection, self.config, self.pin_id, self.token)
                    self.heartbeat_at = time.monotonic()
                yield body
        finally:
            self.close()

    def close(self):
        if self.closed:
            return
        self.closed = True
        try:
            if self.iterator is not None:
                self.iterator.close()
        finally:
            self.stack.close()  # Release OS lock BEFORE freeing its SQL slot.
            if self.pin_id is not None:
                try:
                    with _download_transaction(self.engine) as connection:
                        close_download(connection, self.config, self.pin_id, self.token)
                except Exception:
                    pass  # Expired-pin reaper safely retries after proving idle.


def expired_pin(connection, control, at, *, native=None):
    identity = connection.scalar(select(func.substr(pins.c.pin_id, 1, 33)).where(pins.c.tenant_id == control['tenant_id'],
        pins.c.protocol == VERSION, pins.c.next_at <= at, pins.c.expires_at <= at,
        resources.native_membership(connection, pins.c.job_id, native))
        .order_by(pins.c.next_at, pins.c.pin_id).limit(1))
    if identity is not None and not jobs._hex(identity):
        raise jobs.Unavailable('EXPORT_PIN_INCOMPATIBLE')
    return identity


def retiring_job(connection, control, at, *, native=None):
    identity = connection.scalar(select(func.substr(resources.reservations.c.job_id, 1, 33)).where(
        resources.reservations.c.tenant_id == control['tenant_id'], resources.reservations.c.protocol == resources.VERSION,
        resources.reservations.c.state == 'RETIRING', resources.reservations.c.next_at <= at,
        resources.native_membership(connection, resources.reservations.c.job_id, native))
        .order_by(resources.reservations.c.next_at, resources.reservations.c.last_served_revision,
            resources.reservations.c.job_id).limit(1))
    if identity is not None and not jobs._hex(identity):
        raise jobs.Unavailable('EXPORT_RETIREMENT_INCOMPATIBLE')
    return identity


def _input(connection, row):
    """Ownership/format only; NEVER fetch parser/raw body during retirement."""
    columns = (inputs.frames.c.protocol, inputs.frames.c.tenant_id, inputs.frames.c.kind,
        inputs.frames.c.scope_id, inputs.frames.c.root_contract, inputs.frames.c.state, inputs.frames.c.raw_bytes)
    columns = [func.substr(column, 1, column.type.length+1).label(column.name)
        if isinstance(column.type, String) else column for column in columns]
    frame = connection.execute(select(*columns).where(inputs.frames.c.input_id == row['job_id'])).mappings().first()
    native = _native_input(connection, row)
    if frame is not None and native is not None:
        raise jobs.Unavailable('EXPORT_INPUT_FORMAT_CONFLICT')
    if native is not None:
        for table in (inputs.nodes, inputs.fragments):
            if connection.execute(select(table.c.input_id).where(table.c.input_id == row['job_id']).limit(1)).first():
                raise jobs.Unavailable('EXPORT_INPUT_FORMAT_CONFLICT')
        return native
    if frame is None:
        for table in (inputs.nodes, inputs.fragments):
            if connection.execute(select(table.c.input_id).where(table.c.input_id == row['job_id']).limit(1)).first():
                raise jobs.Unavailable('EXPORT_INPUT_ORPHANED')
        return None
    from app import console_read_models as rm
    if (type(frame['protocol']) is not int or frame['protocol'] != inputs.VERSION or frame['root_contract'] != rm.CONTRACT_VERSION
            or (frame['tenant_id'], frame['kind'], frame['scope_id']) != (row['tenant_id'], row['kind'], row['scope_id'])
            or frame['state'] not in inputs.STATES or not jobs._int(frame['raw_bytes'], 1, inputs.MAX_RAW_BYTES)):
        raise jobs.Unavailable('EXPORT_INPUT_INCOMPATIBLE')
    return dict(frame, format='json')


def _native_input(connection, row):
    from app import console_export_runtime as runtime, console_read_models as rm
    if not runtime.native_mode(connection):
        return None
    if not native_integrity.ready(connection):
        raise jobs.Unavailable('EXPORT_INPUT_GUARD_UNAVAILABLE')
    # Do not parse source/totals/CSV bodies to retire a corrupt input. Only
    # fixed owner/protocol/resource fields authorize deleting its bounded PKs.
    fields = ('protocol', 'tenant_id', 'source_id', 'root_contract', 'state', 'used_bytes', 'input_limit')
    columns = [native_inputs.frames.c[name] for name in fields]
    columns = [func.substr(column,1,column.type.length+1).label(column.name)
        if isinstance(column.type,String) else column for column in columns]
    frame = connection.execute(select(*columns).where(native_inputs.frames.c.input_id == row['job_id'])).mappings().first()
    if frame is None:
        for table in (native_inputs.rows, native_inputs.cells, native_inputs.waves, native_inputs.control):
            if connection.execute(select(table.c.input_id).where(table.c.input_id == row['job_id']).limit(1)).first():
                raise jobs.Unavailable('EXPORT_INPUT_ORPHANED')
        return None
    if (type(frame['protocol']) is not int or frame['protocol'] != native_inputs.VERSION
            or frame['root_contract'] != rm.CONTRACT_VERSION or row['kind'] != 'source-report'
            or (frame['tenant_id'], frame['source_id']) != (row['tenant_id'], row['scope_id'])
            or frame['state'] not in {'CAPTURING','SEALED','ABORTED','RETIRING'}
            or not jobs._int(frame['input_limit'],native_inputs.FRAME_BYTES)
            or not jobs._int(frame['used_bytes'],native_inputs.FRAME_BYTES,frame['input_limit'])):
        raise jobs.Unavailable('EXPORT_INPUT_INCOMPATIBLE')
    return dict(frame,format='native')


def _inventory_input(connection,row,allocation):
    """Known optional protocol only; no install, body read or format fallback."""
    if (not object_inputs.ready(connection) or not inventory_integrity.ready(connection)
            or not spool_integrity.ready(connection)):
        raise jobs.Unavailable('EXPORT_INVENTORY_RETIREMENT_GUARD_UNAVAILABLE')
    if _input(connection,row) is not None:
        raise jobs.Unavailable('EXPORT_INPUT_FORMAT_CONFLICT')
    frame=inventory_inputs._frame(connection,row['job_id'])
    if frame is not None and (frame['tenant_id'],frame['source_id'],frame['input_limit'])!=\
            (row['tenant_id'],row['scope_id'],allocation['input_bytes']):
        raise jobs.Unavailable('EXPORT_INVENTORY_OWNER_MISMATCH')
    # A missing frame is legal before capture or after its final cleanup unit,
    # but not when it hides orphan inputs. The paged retire helper also checks
    # this at its stage; checking now fences file deletion on incompatible data.
    if frame is None:
        for table in (inventory_inputs.members,object_inputs.owners,object_inputs.blocks):
            if connection.execute(select(table.c.job_id).where(table.c.job_id==row['job_id']).limit(1)).first():
                raise jobs.Unavailable('EXPORT_INVENTORY_RETIREMENT_ORPHANS')
    return frame


def _optional_inventory_empty(connection,identity,budget):
    """Do not credit even an old report while private derived data still exists.

    Each known optional family is either entirely absent (historical installs)
    or has its exact enabled guards. Unknown/partial/future metadata holds the
    quota; none is installed/repaired/adopted by this finalizer.
    """
    groups=((object_inputs.metadata,object_inputs.ready,object_inputs.control,None),
        (inventory_inputs.metadata,inventory_integrity.ready,inventory_inputs.control,'active_job'),
        (spool.metadata,spool_integrity.ready,spool.control,None))
    with admitted.admitted_unit(connection,budget,0,extra_bytes=3*spool.GUARD_BYTES):
        inspector=inspect(connection)
        for metadata,ready,control,active in groups:
            tables=metadata.sorted_tables
            present=[inspector.has_table(table.name) for table in tables]
            if not any(present):continue
            if not all(present) or not ready(connection):
                raise jobs.Unavailable('EXPORT_RETIREMENT_EXTENSION_UNAVAILABLE')
            for table in tables:
                key=table.c[active] if table is control and active else table.c.get('job_id')
                if key is not None and connection.execute(select(key).where(key==identity).limit(1)).first():
                    raise jobs.Unavailable('EXPORT_RETIREMENT_NOT_EMPTY')


def _ticket(connection, identity):
    value = connection.execute(select(*jobs._columns(retirements)).where(retirements.c.job_id == identity)).mappings().first()
    if value is not None and (type(value['protocol']) is not int or value['protocol'] != VERSION
            or value['stage'] not in STAGES or not jobs._hex(value['binding'], 64) or not jobs._hex(value['storage_identity'])
            or type(value['transaction_id']) is not str or len(value['transaction_id']) > 64):
        raise jobs.Unavailable('EXPORT_RETIREMENT_INCOMPATIBLE')
    return dict(value) if value is not None else None


def _stage(connection, identity, stage):
    connection.execute(update(retirements).where(retirements.c.job_id == identity).values(
        stage=stage, transaction_id=jobs._transaction(connection), updated_at=jobs.now()))
    resources.served(connection, identity, next_at=jobs.now(), retiring=True)


def _erase_page(connection, identity, table, key, budget):
    maximum = min(200, budget.entities-budget.used_entities)
    if maximum < 1:
        raise inputs.Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
    budget.pay(maximum, maximum*64)
    values = list(connection.scalars(select(key).where(table.c.input_id == identity).order_by(key).limit(maximum)))
    budget.used_entities -= maximum-max(1, len(values))
    if values:
        connection.execute(delete(table).where(table.c.input_id == identity, key.in_(values)))
    return bool(values)


def _erase_native_cells(connection, identity, budget):
    maximum = min(200,budget.entities-budget.used_entities)
    if maximum < 1:
        raise inputs.Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
    budget.pay(maximum,maximum*2048)
    table = native_inputs.cells
    keys = list(connection.execute(select(table.c.wave_id,func.substr(table.c.dimension,1,257)).where(
        table.c.input_id == identity).order_by(table.c.wave_id,table.c.dimension).limit(maximum)))
    if any(not jobs._int(wave,1) or type(dimension) is not str or not 1<=len(dimension)<=256 for wave,dimension in keys):
        raise jobs.Unavailable('EXPORT_INPUT_INCOMPATIBLE')
    budget.used_entities -= maximum-max(1,len(keys))
    if keys:
        connection.execute(delete(table).where(table.c.input_id == identity,
            tuple_(table.c.wave_id,table.c.dimension).in_([tuple(key) for key in keys])))
    return bool(keys)


def _release(connection, config, control, allocation, row, budget):
    identity = row['job_id']
    from app import console_export_pg_attempts as pg_attempts
    if (pg_attempts.optional(connection, identity) is not None
            or row['point'] is not None and row['point'].get('protocol') == 2):
        raise jobs.Unavailable('EXPORT_NATIVE_RETIREMENT_PENDING')
    if not config.store.job_absent(identity, _identity(config)) or _any_pin(connection, identity):
        raise jobs.Unavailable('EXPORT_RETIREMENT_NOT_EMPTY')
    for table, key in ((jobs.parts, jobs.parts.c.job_id), (inputs.frames, inputs.frames.c.input_id),
            (inputs.fragments, inputs.fragments.c.input_id), (inputs.nodes, inputs.nodes.c.input_id)):
        if connection.execute(select(key).where(key == identity).limit(1)).first():
            raise jobs.Unavailable('EXPORT_RETIREMENT_NOT_EMPTY')
    from app import console_export_runtime as runtime
    if runtime.native_mode(connection):
        for table in native_inputs.metadata.sorted_tables:
            if connection.execute(select(table.c.input_id).where(table.c.input_id == identity).limit(1)).first():
                raise jobs.Unavailable('EXPORT_RETIREMENT_NOT_EMPTY')
    _optional_inventory_empty(connection,identity,budget)
    _credit_retirement(connection, control, allocation, identity)


def _credit_retirement(connection, control, allocation, identity):
    """Shared SQL tail AFTER a caller proves file/input/reader absence.

    Private to the two retirement protocols, never an accounting API. Both
    callers hold resources then job locks and keep their protocol-specific
    final proof/receipt in the SAME transaction as this tail.
    """
    ticket = _ticket(connection, identity)
    if (allocation['state'] != 'RETIRING' or ticket is None or ticket['stage'] != 'FINALIZE'
            or ticket['transaction_id'] == jobs._transaction(connection)):
        raise jobs.Unavailable('EXPORT_RETIREMENT_NOT_FENCED')
    account = resources._owner(connection, allocation['tenant_id'], allocation['owner_id'])
    for value in (control, account):
        if (value['reserved_jobs'] < 1 or value['output_bytes'] < allocation['output_bytes']
                or value['input_bytes'] < allocation['input_bytes']):
            raise jobs.Unavailable('EXPORT_RESOURCE_ACCOUNTING_INCOMPATIBLE')
    connection.execute(update(resources.control).where(resources.control.c.id == 1).values(
        reserved_jobs=control['reserved_jobs']-1, output_bytes=control['output_bytes']-allocation['output_bytes'],
        input_bytes=control['input_bytes']-allocation['input_bytes'], revision=control['revision']+1, updated_at=jobs.now()))
    connection.execute(update(resources.owners).where(resources.owners.c.tenant_id == allocation['tenant_id'],
        resources.owners.c.owner_id == allocation['owner_id']).values(reserved_jobs=account['reserved_jobs']-1,
        output_bytes=account['output_bytes']-allocation['output_bytes'], input_bytes=account['input_bytes']-allocation['input_bytes']))
    connection.execute(update(resources.reservations).where(resources.reservations.c.job_id == identity).values(
        state='RELEASED', wait_code=None, last_served_revision=control['revision']+1, last_served_at=jobs.now()))
    connection.execute(update(retirements).where(retirements.c.job_id == identity).values(
        stage='DONE', updated_at=jobs.now(), completed_at=jobs.now()))


def retire(connection, current, identity, config, budget):
    """One bounded phase, called ONLY inside the admitted Root savepoint."""
    with admitted.admitted_unit(connection,budget,0,extra_bytes=3*spool.GUARD_BYTES):
        from app import console_read_models as rm
        # Same order as capture/render: Root, resources, job. Reentering the
        # already-held Root lock is cheap; a direct private caller cannot
        # accidentally invert that order while invoking the input helpers.
        if not rm._lock(connection):raise inputs.Deferred('EXPORT_RETIREMENT_ROOT_BUSY')
        return _retire(connection,current,identity,config,budget)


def _retire(connection,current,identity,config,budget):
    control = _control(connection, config)
    allocation = _allocation(connection, control, identity)
    row = _job(connection, control, allocation)
    if allocation['state'] != 'RETIRING' or row['state'] not in {'EXPIRED', 'CANCELLED', 'FAILED'}:
        raise jobs.Unavailable('EXPORT_RETIREMENT_NOT_FENCED')
    from app import console_export_pg_attempts as pg_attempts
    if (pg_attempts.optional(connection, identity) is not None
            or row['point'] is not None and row['point'].get('protocol') == 2):
        raise inputs.Deferred('EXPORT_NATIVE_RETIREMENT_PENDING')
    if row['kind'] not in {'source-report','source-inventory'}:
        raise jobs.Unavailable('EXPORT_RETIREMENT_ADAPTER_UNAVAILABLE')
    config.store.verify_identity(_identity(config))
    if not inputs.retirement_ready(connection):
        raise jobs.Unavailable('EXPORT_INPUT_GUARD_UNAVAILABLE')
    frame = (_inventory_input(connection,row,allocation) if row['kind']=='source-inventory' else _input(connection,row))
    ticket = _ticket(connection, identity)
    budget.pay(size=65536)
    if ticket is None:
        budget.pay(1)
        if row['kind']=='source-report' and frame is not None and frame['state'] != 'RETIRING':
            table = native_inputs.frames if frame['format']=='native' else inputs.frames
            connection.execute(update(table).where(table.c.input_id == identity).values(state='RETIRING'))
            if frame['format']=='native':
                connection.execute(update(native_inputs.control).where(native_inputs.control.c.id==1,
                    native_inputs.control.c.input_id==identity).values(input_id=None))
        connection.execute(retirements.insert().values(job_id=identity, protocol=VERSION, binding=config.binding,
            storage_identity=config.storage_identity, stage='PARTS', transaction_id=jobs._transaction(connection), updated_at=jobs.now()))
        resources.served(connection, identity, next_at=jobs.now(), retiring=True)
        return
    if ticket['binding'] != config.binding or ticket['storage_identity'] != config.storage_identity:
        raise jobs.Unavailable('EXPORT_RETIREMENT_BINDING_MISMATCH')
    if ticket['transaction_id'] == jobs._transaction(connection):
        raise jobs.Unavailable('EXPORT_RETIREMENT_INTENT_NOT_COMMITTED')
    if _any_pin(connection, identity):
        raise inputs.Deferred('EXPORT_DOWNLOAD_ACTIVE')
    stage = ticket['stage']
    if stage == 'PARTS':
        budget.pay(1, 2*files.PART_BYTES)
        ordinal = connection.scalar(select(jobs.parts.c.ordinal).where(jobs.parts.c.job_id == identity)
            .order_by(jobs.parts.c.ordinal).limit(1))
        if ordinal is None:
            _stage(connection, identity, 'DIRECTORY_VALIDATE')
        else:
            part = jobs._intent(connection, identity, ordinal)
            config.store.cleanup_part(identity, files.Part(ordinal, part['size_bytes'], part['sha256']), config.storage_identity)
            connection.execute(delete(jobs.parts).where(jobs.parts.c.job_id == identity, jobs.parts.c.ordinal == ordinal))
            resources.served(connection, identity, next_at=jobs.now(), retiring=True)
    elif stage == 'DIRECTORY_VALIDATE':
        budget.pay(1)
        config.store.validate_empty_job(identity, config.storage_identity)
        _stage(connection, identity, 'DIRECTORY_REMOVE')
    elif stage == 'DIRECTORY_REMOVE':
        budget.pay(1)
        config.store.remove_empty_job(identity, config.storage_identity)
        _stage(connection, identity, 'SPOOL' if row['kind']=='source-inventory' else
            'NATIVE_ROWS' if frame and frame['format']=='native' else 'INPUT_NODES')
    elif stage in {'SPOOL','INVENTORY_INPUTS'}:
        if row['kind']!='source-inventory':
            raise jobs.Unavailable('EXPORT_RETIREMENT_ADAPTER_UNAVAILABLE')
        remaining=min(16,budget.entities-budget.used_entities)
        if remaining<1:raise inputs.Deferred('EXPORT_INPUT_UNIT_EXHAUSTED')
        result=(spool.retire(connection,identity,budget,limit=remaining) if stage=='SPOOL'
            else inventory_inputs.retire(connection,identity,budget,limit=remaining))
        if not result['processed']:budget.pay(1)
        if result['done']:
            _stage(connection,identity,'INVENTORY_INPUTS' if stage=='SPOOL' else 'FINALIZE')
        else:resources.served(connection,identity,next_at=jobs.now(),retiring=True)
    elif stage in {'INPUT_NODES', 'INPUT_PARTS'}:
        table, key = (inputs.nodes, inputs.nodes.c.node_id) if stage == 'INPUT_NODES' else (inputs.fragments, inputs.fragments.c.ordinal)
        if not _erase_page(connection, identity, table, key, budget):
            _stage(connection, identity, 'INPUT_PARTS' if stage == 'INPUT_NODES' else 'INPUT_FRAME')
        else:
            resources.served(connection, identity, next_at=jobs.now(), retiring=True)
    elif stage == 'INPUT_FRAME':
        budget.pay(1, inputs.MAX_RAW_BYTES)
        if frame is not None:
            connection.execute(delete(inputs.frames).where(inputs.frames.c.input_id == identity, inputs.frames.c.protocol == inputs.VERSION))
        _stage(connection, identity, 'FINALIZE')
    elif stage in {'NATIVE_ROWS','NATIVE_CELLS','NATIVE_WAVES'}:
        if frame is None or frame['format']!='native':
            raise jobs.Unavailable('EXPORT_INPUT_INCOMPATIBLE')
        if stage=='NATIVE_CELLS':
            present = _erase_native_cells(connection,identity,budget)
        else:
            table,key = ((native_inputs.rows,native_inputs.rows.c.ordinal) if stage=='NATIVE_ROWS'
                else (native_inputs.waves,native_inputs.waves.c.wave_id))
            present = _erase_page(connection,identity,table,key,budget)
        if not present:
            _stage(connection,identity,{'NATIVE_ROWS':'NATIVE_CELLS','NATIVE_CELLS':'NATIVE_WAVES','NATIVE_WAVES':'NATIVE_FRAME'}[stage])
        else:
            resources.served(connection,identity,next_at=jobs.now(),retiring=True)
    elif stage=='NATIVE_FRAME':
        budget.pay(1,native_inputs.FRAME_BYTES)
        if frame is not None:
            if frame['format']!='native':
                raise jobs.Unavailable('EXPORT_INPUT_INCOMPATIBLE')
            connection.execute(delete(native_inputs.frames).where(native_inputs.frames.c.input_id==identity,
                native_inputs.frames.c.protocol==native_inputs.VERSION,native_inputs.frames.c.state=='RETIRING'))
        _stage(connection,identity,'FINALIZE')
    elif stage == 'FINALIZE':
        budget.pay(1)
        _release(connection, config, control, allocation, row, budget)
    else:
        raise jobs.Unavailable('EXPORT_RETIREMENT_ALREADY_RELEASED')


def reap_pin(connection, identity, config, budget, *, enabled=True):
    control = _control(connection, config, enabled=enabled)
    pin = _pin(connection, identity)
    if pin is None or pin['tenant_id'] != control['tenant_id'] or jobs._time(pin['expires_at']) > jobs.now():
        return
    budget.pay(1)
    config.store.verify_identity(config.storage_identity)
    if not config.store.probe_idle(pin['job_id'], config.storage_identity):
        connection.execute(update(pins).where(pins.c.pin_id == identity).values(
            next_at=jobs.now()+timedelta(seconds=control['policy'].retry_seconds)))
        bump_control(connection, control)
        return
    connection.execute(delete(pins).where(pins.c.pin_id == identity, pins.c.protocol == VERSION))
    bump_control(connection, control)


@jobs._atomic
def request_retirement(connection, config, identity, *, owner):
    """Explicit owner deletion, including READY, without touching domain data."""
    if not jobs._int(owner):
        raise jobs.Unavailable('EXPORT_OWNER_INVALID')
    control = _control(connection, config)
    allocation = _allocation(connection, control, identity)
    if allocation['owner_id'] != owner:
        return False
    row = _job(connection, control, allocation)
    if allocation['state'] == 'RELEASED':
        return False
    if row['revision'] >= 2**63-1:
        raise jobs.Unavailable('EXPORT_REVISION_EXHAUSTED')
    connection.execute(update(jobs.jobs).where(jobs.jobs.c.job_id == identity).values(state='EXPIRED',
        revision=row['revision']+1, lease_token=None, lease_until=None, updated_at=jobs.now()))
    resources.served(connection, identity, next_at=jobs.now(), retiring=True)
    return True
