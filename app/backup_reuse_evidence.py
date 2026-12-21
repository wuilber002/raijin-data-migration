"""Read-only evidence for host-serialized retries of full platform updates."""
import json
import re

from sqlalchemy import select, text

from app import backup_config, backup_execution, backup_oci_identity, maintenance
from app.backup_reuse_integrity import verify_recorded_object
from app.backup_reuse_window import current_window

# Only host bookkeeping and heartbeats are allowed to change during a retry.
# Never exempt domain, auth, configuration, schema or projection tables.
BOOKKEEPING = ('maintenance_participants', 'maintenance_control', 'maintenance_runs',
               'postgres_backup_executions')


def _marker(c):
    # A transaction that wrote BEFORE the start LSN could commit after pg_dump
    # takes its snapshot. Refuse the opening boundary if any writer predates it.
    # Take the snapshot *before* sampling the LSN. Checking locks afterwards
    # alone misses a transaction committing between these two statements.
    if c.scalar(text("SELECT EXISTS (SELECT FROM pg_snapshot_xip(pg_current_snapshot()))")):
        raise ValueError('concurrent writer')
    marker = dict(c.execute(text("""
        SELECT pg_current_wal_insert_lsn()::text AS lsn,
               pg_postmaster_start_time()::text AS boot,
               (pg_control_system()).system_identifier::text AS cluster,
               (pg_control_checkpoint()).timeline_id AS timeline,
               current_database() AS db, current_schema() AS namespace
        WHERE current_setting('server_version_num')::int / 10000 = 16
          AND pg_size_bytes(current_setting('wal_block_size')) = 8192
          AND pg_size_bytes(current_setting('wal_segment_size')) = 16777216
          AND current_setting('wal_level') IN ('replica','logical')
          AND NOT pg_is_in_recovery()
          AND NOT EXISTS (SELECT FROM pg_prepared_xacts)
          AND NOT EXISTS (SELECT FROM pg_class WHERE relpersistence='u'
                          AND relkind IN ('r','m','S'))
    """)).mappings().one())
    if c.scalar(text("""
        SELECT EXISTS (SELECT FROM pg_locks
            WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database())
              AND pid IS DISTINCT FROM pg_backend_pid() AND granted AND locktype='relation'
              AND mode IN ('RowExclusiveLock','ShareRowExclusiveLock','ExclusiveLock','AccessExclusiveLock'))
    """)):
        raise ValueError('concurrent writer')
    # Include TOAST and indexes only for those four tables. Everything else,
    # including DDL and writes in other databases, invalidates the receipt.
    paths = c.scalars(text("""
        WITH base AS (
            SELECT oid, reltoastrelid FROM pg_class WHERE relnamespace=current_schema()::regnamespace
                AND relname = ANY(:names) AND relkind='r' AND relpersistence='p'
        ), heaps AS (
            SELECT oid FROM base UNION SELECT reltoastrelid FROM base WHERE reltoastrelid<>0
        )
        SELECT pg_relation_filepath(oid) FROM heaps
        UNION SELECT pg_relation_filepath(indexrelid) FROM pg_index WHERE indrelid IN (SELECT oid FROM heaps)
    """), dict(names=list(BOOKKEEPING))).all()
    if not paths or any(not re.fullmatch(r'base/[0-9]+/[0-9]+', p) for p in paths):
        raise ValueError('unsupported tablespace')
    marker['allowed'] = sorted(p.replace('base/', '1663/') for p in paths)
    return marker


def _check(c, *, window_id, current, target, request, execution, retry):
    if not (all(re.fullmatch('[0-9a-f]{32}', v) for v in (window_id, request, execution))
            and all(re.fullmatch('[0-9a-f]{40}', v) for v in (current, target)) and current != target):
        raise ValueError('invalid identifiers')
    c.execute(text("SET LOCAL lock_timeout='250ms'"))
    c.execute(text("SET LOCAL statement_timeout='2s'"))
    window = current_window(c)
    if not window or window['execution_id'] != window_id:
        raise ValueError('inactive maintenance')
    run = c.execute(select(maintenance.runs).where(maintenance.runs.c.id == window_id)).mappings().one()
    control = c.execute(select(maintenance.control).where(maintenance.control.c.id == 1)).mappings().one()
    if (any(r['target_revision'] != target or r['state'] != 'UPDATING' for r in (control, run))
            or c.scalar(select(maintenance.operations.c.id).limit(1))):
        raise ValueError('different maintenance')
    table = backup_config.executions
    job = dict(c.execute(select(table).where(table.c.id == execution)).mappings().one())
    cfg = backup_config.get(c)
    if (job['kind'] != 'update' or not backup_config.update_ready(cfg)
            or cfg['revision'] != job['configuration_revision']
            or not job['object_name'].startswith(cfg['update_prefix'].strip('/') + '/update-')
            or job['state'] != ('SUCCEEDED' if retry else 'PREPARING')):
        raise ValueError('invalid backup')
    if retry:
        prior = json.loads(run['update_result_json'])
        if (not job['finished_at'] or not job['request_id'] or prior.get('state') != 'FAILED'
                or prior.get('request_id') != job['request_id'] or request == job['request_id']
                or prior.get('current_revision') != current or prior.get('available_revision') != target
                or c.scalar(select(table.c.id).where(
                    (table.c.state.in_(backup_execution.ACTIVE)) | (table.c.request_id == request)
                    | (table.c.started_at > job['started_at'])).limit(1))):
            raise ValueError('not a retry')
    elif request != job['request_id']:
        raise ValueError('wrong backup')
    marker = _marker(c)
    marker.update(window=window, current=current, target=target, execution=execution,
                  original_request=job['request_id'], name=job['object_name'], revision=cfg['revision'])
    return marker, job, cfg


def capture(engine, **args):
    with engine.begin() as c:
        return _check(c, retry=False, **args)[0]


def candidate(engine, receipt, **args):
    with engine.begin() as c:
        marker, job, cfg = _check(c, retry=True, **args)
    if not isinstance(receipt, dict) or marker != dict(receipt, lsn=marker['lsn']):
        raise ValueError('invalid start marker')
    return marker, job, cfg


def verify_remote(engine, receipt, **args):
    _, job, cfg = candidate(engine, receipt, **args)
    signer, client = backup_oci_identity.instance_client(cfg['region'])
    if signer.tenancy_id != cfg['tenancy_id'] or client.get_namespace().data != cfg['namespace']:
        raise ValueError('OCI identity changed')
    verify_recorded_object(client, cfg['namespace'], cfg['bucket'], job)
    after, latest, config = candidate(engine, receipt, **args)
    if latest != job or config != cfg:
        raise ValueError('backup changed during verification')
    return after
