"""Trusted host-to-container backup control; never deletes local data."""
from __future__ import annotations

import os
from pathlib import Path
import re
import stat

from sqlalchemy import select

from app import backup_config, backup_execution, backup_oci_identity, backup_oci_transfer


def _transaction(engine, function):
    with engine.begin() as connection:
        return function(connection)


def start(engine, kind, *, update_request_id=None):
    try:
        result = _transaction(engine, lambda c: backup_execution.begin(c, kind, update_request_id=update_request_id))
    except backup_execution.Unavailable as error:
        if kind == 'daily' and str(error) == 'BACKUP_NOT_CONFIGURED':
            return None
        raise
    return result['execution']['id'] if result else None


def mark(engine, identity, state, **values):
    return _transaction(engine, lambda c: backup_execution.transition(c, identity, state, **values))


def inspect_execution(engine, identity):
    if not isinstance(identity, str) or not re.fullmatch('[0-9a-f]{32}', identity):
        raise ValueError('invalid backup identity')
    with engine.connect() as connection:
        row = connection.execute(select(backup_config.executions.c.id, backup_config.executions.c.kind,
            backup_config.executions.c.state, backup_config.executions.c.configuration_revision,
            backup_config.executions.c.started_at).where(backup_config.executions.c.id == identity)).mappings().first()
        if not row:
            raise ValueError('backup execution not found')
        return dict(row)


def _job_and_configuration(engine, identity):
    with engine.connect() as connection:
        job = connection.execute(select(backup_config.executions).where(
            backup_config.executions.c.id == identity)).mappings().first()
        config = backup_config.get(connection)
        if not job or not config or job['configuration_revision'] != config['revision']:
            raise backup_execution.Unavailable('CONFIGURATION_CHANGED')
        return dict(job), config


def _upload_workers(kind):
    raw = os.environ.get('RAIJIN_UPDATE_BACKUP_UPLOAD_WORKERS', '4') if kind == 'update' else '1'
    if not re.fullmatch(r'(?:[1-9]|1[0-6])', raw):
        raise ValueError('invalid update backup upload worker count')
    return int(raw)


def upload(engine, identity, staging_root, *, signer_factory=None, client_factory=None, manager_factory=None):
    """Upload one exact, newly-created private file. Caller holds host lock."""
    if not isinstance(identity, str) or not re.fullmatch('[0-9a-f]{32}', identity):
        raise ValueError('invalid backup identity')
    path = Path(staging_root) / (identity + '.dump')
    info = os.lstat(path)
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise ValueError('backup staging file is not private')
    job, config = _job_and_configuration(engine, identity)
    if job['state'] != 'PREPARING':
        raise backup_execution.Unavailable('INVALID_TRANSITION')
    mark(engine, identity, 'UPLOADING')
    try:
        signer, client = backup_oci_identity.instance_client(
            config['region'], signer_factory=signer_factory, client_factory=client_factory)
        namespace = client.get_namespace().data
        if signer.tenancy_id != config['tenancy_id'] or namespace != config['namespace']:
            raise ValueError('instance tenancy or namespace changed')
        if manager_factory is None:
            from app.backup_multipart import UploadManager
            manager_factory = UploadManager
        # Only update backups change their transfer policy. Bound concurrency
        # to avoid an accidental unbounded number of OCI upload workers.
        workers = _upload_workers(job['kind'])
        manager = manager_factory(client, allow_multipart_uploads=True,
            allow_parallel_uploads=workers > 1, parallel_process_count=workers)
        transfer = (backup_oci_transfer.upload_and_verify_checksum if job['kind'] == 'update'
                    else backup_oci_transfer.upload_and_verify)
        digest = transfer(
            client, manager, namespace, config['bucket'], job['object_name'], path,
            on_uploaded=lambda: mark(engine, identity, 'VERIFYING'))
        mark(engine, identity, 'VERIFIED', digest=digest)
        return digest
    except Exception as error:
        # Preserve the staging file and remote object for investigation. An
        # interrupted/ambiguous transfer is never reported as success.
        try:
            # OCI ServiceError exposes structured, bounded fields; never copy
            # raw exception messages, response bodies or signed URLs.
            code = getattr(error, 'code', None)
            status = getattr(error, 'status', None)
            request_id = getattr(error, 'request_id', None)
            safe = lambda value, pattern: value if isinstance(value, str) and re.fullmatch(pattern, value) else None
            provider = {'code': safe(code, r'[A-Za-z0-9_.-]{1,80}'),
                        'status': status if type(status) is int and 100 <= status <= 599 else None,
                        'request_id': safe(request_id, r'[A-Za-z0-9_./-]{1,128}')}
            reason = 'INTEGRITY_FAILED' if isinstance(error, ValueError) and 'integrity mismatch' in str(error) else 'OCI_UPLOAD_FAILED'
            mark(engine, identity, 'FAILED', error_code=reason, provider=provider)
        except Exception:
            pass
        raise
