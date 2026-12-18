"""Bounded metadata for scheduled/mandatory PostgreSQL backup executions.

Each operation must run inside a transaction. Execution data intentionally
does not contain credentials or provider responses. The host serializes the
actual dump/upload separately; these records do not prove that a process died.
"""
from __future__ import annotations

from datetime import datetime, timezone
import re
import uuid

from sqlalchemy import delete, insert, select, update

from app import backup_config, maintenance
from app.backup_oci_transfer import new_object_name
from app.executive_cron import Schedule

ACTIVE = ('PREPARING', 'UPLOADING', 'VERIFYING', 'VERIFIED')
TRANSITIONS = {'PREPARING': {'UPLOADING', 'FAILED'},
               'UPLOADING': {'VERIFYING', 'FAILED'},
               'VERIFYING': {'VERIFIED', 'FAILED'},
               'VERIFIED': {'SUCCEEDED', 'FAILED'}}


class Unavailable(ValueError):
    pass


def _utc(value):
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def request_manual(connection, request_id, *, now=None):
    """Persist an idempotent request; the host timer performs actual work."""
    if not isinstance(request_id, str) or not re.fullmatch('[0-9a-f]{32}', request_id):
        raise Unavailable('INVALID_REQUEST')
    if maintenance.locked_control(connection, shared=True)['active']:
        raise Unavailable('MAINTENANCE_ACTIVE')
    row = connection.execute(select(backup_config.configuration).where(
        backup_config.configuration.c.id == 1).with_for_update()).mappings().first()
    if not backup_config.update_ready(row):
        raise Unavailable('BACKUP_NOT_CONFIGURED')
    prior = connection.execute(select(backup_config.executions.c.id).where(
        backup_config.executions.c.request_id == request_id).limit(1)).scalar_one_or_none()
    if prior:
        return {'request_id': request_id, 'execution_id': prior, 'state': 'ADMITTED'}
    if row['manual_request_id']:
        if row['manual_request_id'] == request_id:
            return {'request_id': request_id, 'execution_id': None, 'state': 'PENDING'}
        raise Unavailable('BACKUP_ALREADY_REQUESTED')
    active = connection.execute(select(backup_config.executions.c.id).where(
        backup_config.executions.c.state.in_(ACTIVE)).limit(1)).first()
    if active:
        raise Unavailable('BACKUP_ALREADY_RUNNING')
    connection.execute(update(backup_config.configuration).where(
        backup_config.configuration.c.id == 1).values(
            manual_request_id=request_id, manual_requested_at=now or datetime.now(timezone.utc)))
    return {'request_id': request_id, 'execution_id': None, 'state': 'PENDING'}


def begin(connection, kind, *, now=None, update_request_id=None):
    """Reserve one due schedule or one mandatory backup, serialized by config row."""
    if kind not in ('daily', 'update', 'restore'):
        raise Unavailable('INVALID_KIND')
    if update_request_id is not None and (kind != 'update' or not isinstance(update_request_id,str)
            or not re.fullmatch('[0-9a-f]{32}',update_request_id)):
        raise Unavailable('INVALID_REQUEST')
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise Unavailable('INVALID_TIME')
    control = None
    if kind == 'daily':
        control = maintenance.locked_control(connection, shared=True)
        if control['active']:
            return None
    row = connection.execute(select(backup_config.configuration).where(
        backup_config.configuration.c.id == 1).with_for_update()).mappings().first()
    if not backup_config.update_ready(row):
        raise Unavailable('BACKUP_NOT_CONFIGURED')
    active = connection.execute(select(backup_config.executions.c.id).where(
        backup_config.executions.c.state.in_(ACTIVE)).limit(1)).first()
    if active:
        raise Unavailable('BACKUP_ALREADY_RUNNING')
    scheduled_for = None
    request_id = update_request_id
    if kind == 'daily':
        request_id = row['manual_request_id']
        due = (row['automatic_enabled'] and row['next_due_at'] is not None
               and _utc(row['next_due_at']) <= now)
        if not request_id and not due:
            return None
        changes = {}
        if request_id:
            changes.update(manual_request_id=None, manual_requested_at=None)
        if due:
            scheduled_for = _utc(row['next_due_at'])
            # Coalesce missed occurrences: do not flood the DB/host on restart.
            changes['next_due_at'] = Schedule(row['cron'], row['timezone']).next(now)
        connection.execute(update(backup_config.configuration).where(
            backup_config.configuration.c.id == 1).values(**changes))
    prefix_field = {'daily': 'automatic_prefix', 'update': 'update_prefix', 'restore': 'restore_prefix'}[kind]
    object_name = new_object_name(row[prefix_field], kind)
    execution = dict(id=uuid.uuid4().hex, kind=kind, state='PREPARING',
                     configuration_revision=row['revision'], scheduled_for=scheduled_for, request_id=request_id,
                     started_at=now, object_name=object_name)
    connection.execute(insert(backup_config.executions).values(**execution))
    if kind == 'daily':
        # Admission and the maintenance fence share one transaction. Keep the
        # operation durable across the separate host-side dump/upload processes.
        connection.execute(insert(maintenance.operations).values(
            id=execution['id'], component='postgres-backup', process_id='backup-host',
            generation=control['generation'], started_at=now))
    return {'execution': execution, 'destination': {
        name: row[name] for name in ('namespace', 'tenancy_id', 'region', 'bucket')}}


def transition(connection, execution_id, state, *, error_code=None, digest=None, provider=None, now=None):
    if not isinstance(execution_id, str) or not re.fullmatch('[0-9a-f]{32}', execution_id):
        raise Unavailable('INVALID_EXECUTION')
    # Follow the same lock order as admission and maintenance status.
    if state in ('SUCCEEDED', 'FAILED'):
        kind = connection.execute(select(backup_config.executions.c.kind).where(
            backup_config.executions.c.id == execution_id)).scalar_one_or_none()
        if kind == 'daily':
            maintenance.locked_control(connection, shared=True)
    row = connection.execute(select(backup_config.executions).where(
        backup_config.executions.c.id == execution_id).with_for_update()).mappings().first()
    if not row or state not in TRANSITIONS.get(row['state'], set()):
        raise Unavailable('INVALID_TRANSITION')
    fields = {'state': state}
    if state in ('SUCCEEDED', 'FAILED'):
        fields['finished_at'] = now or datetime.now(timezone.utc)
    if state == 'FAILED':
        if error_code not in {'DUMP_FAILED', 'CATALOG_INVALID', 'OCI_UPLOAD_FAILED',
                              'INTEGRITY_FAILED', 'LOCAL_CHANGED', 'LOCAL_CLEANUP_FAILED',
                              'FINALIZE_FAILED', 'INTERRUPTED'}:
            raise Unavailable('INVALID_ERROR_CODE')
        fields['error_code'] = error_code
    elif error_code is not None:
        raise Unavailable('INVALID_ERROR_CODE')
    if provider is not None:
        if state != 'FAILED' or not isinstance(provider, dict) or set(provider) != {'code', 'status', 'request_id'}:
            raise Unavailable('INVALID_PROVIDER_EVIDENCE')
        code, status, request_id = provider['code'], provider['status'], provider['request_id']
        if code is not None and (not isinstance(code, str) or not re.fullmatch(r'[A-Za-z0-9_.-]{1,80}', code)):
            raise Unavailable('INVALID_PROVIDER_EVIDENCE')
        if status is not None and (type(status) is not int or not 100 <= status <= 599):
            raise Unavailable('INVALID_PROVIDER_EVIDENCE')
        if request_id is not None and (not isinstance(request_id, str) or not re.fullmatch(r'[A-Za-z0-9_./-]{1,128}', request_id)):
            raise Unavailable('INVALID_PROVIDER_EVIDENCE')
        fields.update(provider_code=code, provider_status=status, provider_request_id=request_id)
    if state == 'VERIFIED':
        from app.backup_integrity import valid_crc32c
        sha = digest.sha256 if digest is not None else None
        crc = digest.crc32c if digest is not None else None
        if (digest is None or type(digest.size) is not int or digest.size < 1
                or (bool(sha) == bool(crc))
                or (sha is not None and (not isinstance(sha, str) or not re.fullmatch('[0-9a-f]{64}', sha)))
                or (crc is not None and not valid_crc32c(crc))):
            raise Unavailable('INVALID_DIGEST')
        fields.update(size_bytes=digest.size, sha256=sha, crc32c=crc)
    elif digest is not None:
        raise Unavailable('INVALID_DIGEST')
    if state == 'SUCCEEDED':
        from app.backup_integrity import valid_crc32c
        sha_valid = bool(re.fullmatch('[0-9a-f]{64}', row['sha256'] or ''))
        crc_valid = valid_crc32c(row['crc32c'])
        evidence_ok = ((sha_valid and row['crc32c'] is None) or (crc_valid and row['sha256'] is None))
        if type(row['size_bytes']) is not int or row['size_bytes'] < 1 or not evidence_ok:
            raise Unavailable('INVALID_DIGEST')
    connection.execute(update(backup_config.executions).where(
        backup_config.executions.c.id == execution_id).values(**fields))
    if state in ('SUCCEEDED', 'FAILED') and row['kind'] == 'daily':
        connection.execute(delete(maintenance.operations).where(
            maintenance.operations.c.id == execution_id,
            maintenance.operations.c.component == 'postgres-backup',
            maintenance.operations.c.process_id == 'backup-host'))
