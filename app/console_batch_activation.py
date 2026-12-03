"""Explicit physical Batch capture, independent of replaceable namespaces.

One small control row records the approved producer/cohort. No migration,
startup or reader opts in. Initial activation, gap recovery and expansion
share Root's admission, writer lock and atomic physical table barrier.
"""

import hashlib

from sqlalchemy import Boolean, Column, DateTime, Integer, MetaData, String, Table, inspect, select, text, update

from app import console_batch_capture as capture, console_batch_indexes as indexes

VERSION = 1
TABLES = ('objects', 'restore_attempts', 'restore_object_results', 'waves')
TRIGGERS = (('restore_object_results','console_capture'), ('objects','console_batch_object_capture'),
            ('waves','console_batch_parent_capture'), ('restore_attempts','console_batch_parent_capture'))
metadata = MetaData()
control = Table('console_batch_capture_control', metadata,
    Column('id', Integer, primary_key=True),
    Column('capture_tenant_id', String(64), nullable=False),
    Column('enabled', Boolean, nullable=False),
    Column('policy_version', Integer, nullable=False),
    Column('scope_hash', String(64), nullable=False),
    Column('updated_at', DateTime(timezone=True), nullable=False))


def ensure_columns(connection):
    """Small per-namespace checkpoints only, before old steps import models."""
    table = 'console_batch_owner_bootstrap'
    if not inspect(connection).has_table(table):
        return
    names = {entry['name'] for entry in inspect(connection).get_columns(table)}
    for name, kind in (('references_cursor_id','BIGINT NOT NULL DEFAULT 0'),
                       ('references_ceiling_id','BIGINT'), ('references_done','BOOLEAN NOT NULL DEFAULT false')):
        if name not in names:
            connection.execute(text(f'ALTER TABLE {table} ADD COLUMN {name} {kind}'))


def state(connection):
    return connection.execute(select(control).where(control.c.id == 1)).mappings().first()


def scope_hash(connection):
    from app import console_read_models as rm, console_read_scope as scopes
    ids = scopes.configuration(connection)['source_ids']
    return hashlib.sha256(rm.dumps(dict(version=VERSION, source_ids=None if ids is None else sorted(ids))).encode()).hexdigest()


def matches(connection, current, row):
    from app import console_read_models as rm
    return bool(row and row['enabled'] and row['policy_version'] == VERSION
        and row['capture_tenant_id'] == rm.route_owner(current) and row['scope_hash'] == scope_hash(connection))


def lock_tables(connection):
    if connection.dialect.name == 'postgresql':
        connection.execute(text("SET LOCAL lock_timeout='1s'"))
        connection.execute(text("SET LOCAL statement_timeout='3s'"))
        connection.execute(text('LOCK TABLE '+','.join(TABLES)+' IN SHARE ROW EXCLUSIVE MODE'))


def _disable(connection):
    if connection.dialect.name == 'postgresql':
        connection.execute(text("SET LOCAL lock_timeout='1s'"))
        for table, name in TRIGGERS:
            exists = connection.scalar(text('SELECT EXISTS(SELECT 1 FROM pg_trigger '
                'WHERE tgrelid=to_regclass(:table) AND tgname=:name AND NOT tgisinternal)'), dict(table=table,name=name))
            if exists:
                connection.execute(text(f'ALTER TABLE {table} DISABLE TRIGGER {name}'))
    elif connection.dialect.name == 'sqlite':
        names = ['console_batch_capture_result_'+op for op in ('insert','update','delete')]
        names += ['console_batch_object_capture_'+op for op in ('update','delete')]
        names += ['console_batch_parent_'+table+'_'+op for table in ('waves','restore_attempts') for op in ('update','delete')]
        for name in names:
            connection.execute(text('DROP TRIGGER IF EXISTS '+name))
    else:
        raise ValueError('Unsupported Batch capture database')


def reconcile_install(connection, *, explicit=False):
    """Reinstall a healthy opt-in, never repair a capture gap during startup.

    An incomplete optional producer stays unavailable without aborting the
    platform's unrelated readers/workers. The operator can explicitly reset
    and reactivate it through CLI; no startup backfill or silent repair.
    """
    from app import console_read_models as rm, console_batch_driver as driver
    from app.console_generation_context import require_active
    require_active()
    row = state(connection)
    if row is None:
        return
    current = rm.state(connection)
    if not row['enabled'] or not current['capture_enabled']:
        _disable(connection)
        return
    if not matches(connection, current, row) or driver.checkpoint(connection, current) is None:
        if explicit:
            raise ValueError('Batch physical capture intent does not match this namespace/cohort')
        return False
    if not explicit and not ready(connection, current):
        return False
    if not indexes.report(connection)['ready']:
        if explicit:
            raise ValueError('Batch physical capture requires the explicitly prepared indexes')
        return False
    capture.install_results(connection, managed=True)
    capture.install_objects(connection, managed=True)
    capture.install_parents(connection, managed=True)
    return True


def ready(connection, current):
    """Small control/catalog proof only; not a comparison or public DTO fence."""
    if not current['capture_enabled'] or not matches(connection, current, state(connection)):
        return False
    if connection.dialect.name == 'postgresql':
        for table, name in TRIGGERS:
            if not connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE "
                    "tgrelid=to_regclass(:table) AND tgname=:name AND tgenabled='O' AND NOT tgisinternal)"),
                    dict(table=table,name=name)):
                return False
        return True
    if connection.dialect.name == 'sqlite':
        names = ['console_batch_capture_result_'+op for op in ('insert','update','delete')]
        names += ['console_batch_object_capture_'+op for op in ('update','delete')]
        names += ['console_batch_parent_'+table+'_'+op for table in ('waves','restore_attempts') for op in ('update','delete')]
        return all(connection.scalar(text("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' AND name=:name)"),
            {'name':name}) for name in names)
    return False


def _record(connection, current, enabled):
    from app import console_read_models as rm
    rm._upsert(connection, control, dict(id=1, capture_tenant_id=rm.route_owner(current), enabled=enabled,
        policy_version=VERSION, scope_hash=scope_hash(connection), updated_at=rm.now()), ('id',),
        ('capture_tenant_id','enabled','policy_version','scope_hash','updated_at'))


def configure(engine, *, enabled, confirmed=False):
    from app import console_read_models as rm, console_batch_recovery as recovery, console_batch_driver as driver
    from app import console_generation_context as context, console_generation_rebuild as replacement
    from app.console_generation_admin import admitted
    context.require_active()
    if type(enabled) is not bool or confirmed is not True:
        raise ValueError('Explicit Batch capture confirmation and boolean switch are required')
    with admitted(engine), rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):
            raise rm.ProjectionUnavailable('Aguarde a unidade atual do consolidador.')
        replacement.require_idle(connection)
        current = rm.state(connection)
        if not current['capture_enabled'] or current['state'] not in {'BUILDING','SHADOW'}:
            raise rm.ProjectionUnavailable('Captura principal inativa ou suspensa; Batch não alterado.')
        previous = state(connection)
        if enabled and not indexes.report(connection)['ready']:
            raise rm.ProjectionUnavailable('Prepare explicitamente os índices Batch antes de ativar a captura.')
        lock_tables(connection)
        if enabled:
            already = matches(connection, current, previous) and ready(connection, current)
            recovery.prepare_bootstrap(connection, current)
            if not already:
                recovery.reset_bootstrap(connection, current)
        _record(connection, current, enabled)
        reconcile_install(connection, explicit=True)
        return driver.diagnostics(connection, rm.state(connection))


def expanding(connection, current):
    """Called within the expansion table barrier, after the cohort becomes ALL."""
    from app import console_batch_recovery as recovery
    row = state(connection)
    if row and row['enabled']:
        _record(connection, current, True)
        recovery.reset_bootstrap(connection, current)
