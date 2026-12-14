"""OCI transport primitives; no local or remote deletion is performed here."""
from __future__ import annotations

import hashlib
import os
import re
import shutil
import tempfile
import uuid
from pathlib import Path

from app.backup_integrity import BackupDigest, digest_stream, verify_stream


def _header(headers, name):
    return next((value for key, value in headers.items() if key.lower() == name.lower()), None)


def new_object_name(prefix: str, backup_type: str) -> str:
    if backup_type not in {'daily', 'update', 'restore'}:
        raise ValueError('unsupported backup type')
    prefix = prefix.strip('/')
    if not prefix or any(part in {'', '.', '..'} for part in prefix.split('/')):
        raise ValueError('invalid backup prefix')
    return f'{prefix}/{backup_type}-{uuid.uuid4().hex}.dump'


def upload_and_verify(client, upload_manager, namespace: str, bucket: str,
                      object_name: str, path: Path, *, on_uploaded=None) -> BackupDigest:
    """Upload a completed dump and independently read it back before success.

    A transport failure leaves both the source and any remote object intact.
    This is not a restore test and callers must not infer one from success.
    """
    if not namespace or not bucket or not object_name:
        raise ValueError('incomplete backup destination')
    with path.open('rb') as source:
        expected = digest_stream(source)
    if expected.size <= 0:
        raise ValueError('empty backups are not accepted')
    uploaded = upload_manager.upload_file(
        namespace, bucket, object_name, str(path), if_none_match='*',
        opc_checksum_algorithm='SHA256',
        metadata={'raijin-sha256': expected.sha256, 'raijin-size': str(expected.size)},
    )
    # Pin the read-back to the exact committed object; HEAD/metadata alone do
    # not establish that its contents match the local backup. The ETag is an
    # identity token, never interpreted as the file's SHA-256 or MD5.
    headers = uploaded.headers or {}
    etag = headers.get('etag') or headers.get('ETag')
    if not etag:
        raise ValueError('upload did not return object identity')
    if on_uploaded:
        on_uploaded()
    response = client.get_object(namespace, bucket, object_name, if_match=etag)
    try:
        verify_stream(response.data.raw, expected)
    finally:
        response.data.close()
    # Source modification during upload means the remotely verified bytes no
    # longer prove anything about the current local path.
    with path.open('rb') as source:
        verify_stream(source, expected)
    return expected


def download_verified(client, namespace: str, bucket: str, object_name: str, destination: Path,
                      *, minimum_free_bytes: int = 1024**3) -> BackupDigest:
    """Download to a new private file, verifying recorded size/hash and ETag.

    The returned digest establishes consistency with the metadata written at
    backup creation, not authenticity against an actor with bucket write
    access and not the ability to restore PostgreSQL.
    """
    head = client.head_object(namespace, bucket, object_name)
    headers = head.headers or {}
    etag = _header(headers, 'etag')
    digest = _header(headers, 'opc-meta-raijin-sha256')
    size = _header(headers, 'opc-meta-raijin-size')
    if (not etag or not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest)
            or not isinstance(size, str) or not re.fullmatch(r'[1-9][0-9]{0,19}', size)):
        raise ValueError('missing or invalid backup integrity metadata')
    expected = BackupDigest(size=int(size), sha256=digest)
    if type(minimum_free_bytes) is not int or minimum_free_bytes < 0:
        raise ValueError('invalid free space reserve')
    if shutil.disk_usage(destination.parent).free < expected.size + minimum_free_bytes:
        raise ValueError('insufficient free space for remote backup download')
    response = client.get_object(namespace, bucket, object_name, if_match=etag)
    temporary_name = None
    try:
        fd, temporary_name = tempfile.mkstemp(prefix='.raijin-restore-', dir=str(destination.parent))
        with os.fdopen(fd, 'wb') as output:
            digest_value = hashlib.sha256()
            total = 0
            while True:
                chunk = response.data.raw.read(4 * 1024 * 1024)
                if not chunk:
                    break
                total += len(chunk)
                if total > expected.size:
                    raise ValueError('remote backup integrity mismatch')
                digest_value.update(chunk)
                output.write(chunk)
            output.flush()
            os.fsync(output.fileno())
        if BackupDigest(total, digest_value.hexdigest()) != expected:
            raise ValueError('remote backup integrity mismatch')
        # A new hard link is atomic and fails if an existing destination was
        # supplied; it cannot clobber another backup or an operator's file.
        os.link(temporary_name, destination, follow_symlinks=False)
        return expected
    finally:
        response.data.close()
        if temporary_name is not None:
            os.unlink(temporary_name)
