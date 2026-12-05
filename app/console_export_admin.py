"""Explicit host administration of existing export resources, not rollout.

No DDL, storage initialization, job admission, domain mutation or cloud call.
Status is metadata-only/read-only. Changes join the maintenance barrier and
Root lock before the resource singleton, matching the consolidator's order.
"""
from dataclasses import asdict, fields
from contextlib import contextmanager

from sqlalchemy import inspect, select, text

from app import console_export_jobs as jobs, console_export_resources as resources
from app import console_export_runtime as runtime, console_export_report_integrity as integrity
from app import console_export_store as files


def _schema(connection):
    from app.production_migrations import PRODUCTION_SCHEMA_VERSION
    if not inspect(connection).has_table('raijin_schema_revisions'):
        return False
    value=connection.scalar(text('SELECT max(version) FROM raijin_schema_revisions'))
    return type(value) is int and value==PRODUCTION_SCHEMA_VERSION


def _timeouts(connection,*,read_only=False):
    if connection.dialect.name=='postgresql':
        if read_only:connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        connection.exec_driver_sql("SET LOCAL statement_timeout='2000ms'")
        connection.exec_driver_sql("SET LOCAL lock_timeout='250ms'")


def _storage():
    config=runtime.configured()
    if config is None or config.storage_identity is None:
        raise jobs.Unavailable('EXPORT_ADMIN_STORAGE_NOT_CONFIGURED')
    config.store.verify_identity(config.storage_identity)
    return config


@contextmanager
def _admission(engine):
    from app import console_generation_admin as admin,console_read_models as rm
    class BoundedBarrierEngine:
        @contextmanager
        def begin(self):
            with engine.begin() as connection:
                _timeouts(connection)
                yield connection
    try:
        with admin.admitted(BoundedBarrierEngine()):yield
    except rm.ProjectionUnavailable:
        raise jobs.Unavailable('EXPORT_ADMIN_MAINTENANCE_ACTIVE') from None


def status(engine):
    from app import console_read_models as rm,maintenance,console_export_report_snapshot as frozen
    with engine.connect() as connection,connection.begin():
        _timeouts(connection,read_only=True)
        if not _schema(connection):
            return dict(protocol=1,state='SCHEMA_REQUIRED',configured=False)
        row=resources.state(connection)
        current=rm.state(connection)
        maintenance_active=connection.scalar(select(maintenance.control.c.active).where(maintenance.control.c.id==1))
        guard=integrity.ready(connection)
        storage='VERIFIED'
        config=None
        try:config=_storage()
        except (jobs.Unavailable,files.Unavailable,OSError):storage='UNAVAILABLE'
        matching=bool(row and config and row['binding']==config.binding)
        share_ready=bool(row and row['policy'].owner_input_bytes//row['policy'].owner_jobs>=frozen.FRAME_BYTES)
        return dict(protocol=1,state='CONFIGURED' if row else 'UNCONFIGURED',configured=row is not None,
            revision=row['revision'] if row else 0,enabled=row['enabled'] if row else False,
            tenant_id=row['tenant_id'] if row else None,
            policy=asdict(row['policy']) if row else None,
            reserved=dict(jobs=row['reserved_jobs'],output_bytes=row['output_bytes'],input_bytes=row['input_bytes']) if row else None,
            readiness=dict(storage=storage,binding_matches=matching,guards=guard,
                maintenance_active=maintenance_active,input_share_ready=share_ready,
                root_state=current['state'],root_complete=current['baseline_complete'],
                accepting=bool(row and row['enabled'] and matching and guard and current['capture_enabled']
                    and current['baseline_complete'] and current['state']=='SHADOW'
                    and maintenance_active is False and share_ready)))


def change(engine,action,*,overrides=None,expected_revision=None):
    """An explicitly confirmed caller invokes this writer, never startup/GET."""
    from app import console_read_models as rm,maintenance
    if action not in {'configure','enable','disable'}:
        raise ValueError('Unknown export administrative action')
    overrides={} if overrides is None else overrides
    allowed={field.name for field in fields(resources.Policy)}
    if (type(overrides) is not dict or not set(overrides)<=allowed
            or any(not jobs._int(value,1) for value in overrides.values())
            or action!='configure' and overrides
            or expected_revision is not None and not jobs._int(expected_revision)):
        raise jobs.Unavailable('EXPORT_ADMIN_ARGUMENT_INVALID')
    # Check before entering maintenance admission: even a missing schema must
    # never be initialized by this administrator or mutate barrier evidence.
    with engine.connect() as connection,connection.begin():
        _timeouts(connection,read_only=True)
        if not _schema(connection):raise jobs.Unavailable('EXPORT_ADMIN_SCHEMA_REQUIRED')
        active=connection.scalar(select(maintenance.control.c.active).where(maintenance.control.c.id==1))
        if active is None:raise jobs.Unavailable('EXPORT_ADMIN_MAINTENANCE_UNAVAILABLE')
        if active:raise jobs.Unavailable('EXPORT_ADMIN_MAINTENANCE_ACTIVE')
    with _admission(engine),rm.projection_transaction(engine) as connection:
        _timeouts(connection)
        if not rm._lock(connection):raise jobs.Unavailable('EXPORT_ADMIN_ROOT_BUSY')
        current=rm.state(connection)
        if connection.dialect.name=='postgresql':
            connection.exec_driver_sql('SELECT pg_advisory_xact_lock(818001697)')
        previous=resources.state(connection,locked=True)
        revision=previous['revision'] if previous else 0
        if expected_revision is not None and revision!=expected_revision:
            raise jobs.Unavailable('EXPORT_ADMIN_REVISION_CHANGED')
        if action!='configure' and previous is None:
            raise jobs.Unavailable('EXPORT_ADMIN_NOT_CONFIGURED')
        if action=='disable':
            # Emergency pause works without the key/mount. Keep the exact
            # existing tenant, binding, policy, counters and retained bytes.
            resources.configure(connection,tenant=previous['tenant_id'],binding=previous['binding'],
                enabled=False,policy=previous['policy'])
        else:
            config=_storage()
            if not integrity.ready(connection):raise jobs.Unavailable('EXPORT_ADMIN_GUARDS_UNAVAILABLE')
            if previous and previous['binding']!=config.binding:
                raise jobs.Unavailable('EXPORT_ADMIN_BINDING_MISMATCH')
            values=asdict(previous['policy']) if previous else asdict(resources.Policy())
            policy=resources.Policy(**(values|overrides))
            enabled=action=='enable' or bool(previous and previous['enabled'])
            if enabled:
                from app import console_export_report_snapshot as frozen
                if (current['state']!='SHADOW' or not current['capture_enabled'] or not current['baseline_complete']):
                    raise jobs.Unavailable('EXPORT_ADMIN_ROOT_NOT_READY')
                if policy.owner_input_bytes//policy.owner_jobs<frozen.FRAME_BYTES:
                    raise jobs.Unavailable('EXPORT_ADMIN_INPUT_SHARE_TOO_SMALL')
            tenant=previous['tenant_id'] if previous else current.get('capture_tenant_id') or current['tenant_id']
            resources.configure(connection,tenant=tenant,binding=config.binding,enabled=enabled,policy=policy)
        # Metadata already validated under the same locks; no post-commit
        # "status failed" may make a successful mutation appear unsuccessful.
        result=resources.state(connection)
        return dict(protocol=1,state='UPDATED',revision=result['revision'],enabled=result['enabled'],
            policy=asdict(result['policy']),reserved=dict(jobs=result['reserved_jobs'],
                output_bytes=result['output_bytes'],input_bytes=result['input_bytes']))
