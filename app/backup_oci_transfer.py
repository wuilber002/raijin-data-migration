"""OCI transport primitives; no local or remote deletion is performed here."""
from __future__ import annotations

import hashlib
import base64
import os
import re
import shutil
import tempfile
import uuid
from pathlib import Path

from app.backup_integrity import BackupDigest, digest_stream, valid_crc32c, verify_stream


def _header(headers, name):
    return next((value for key, value in headers.items() if key.lower() == name.lower()), None)


def new_object_name(prefix: str, backup_type: str) -> str:
    if backup_type not in {'daily', 'update', 'restore'}:
        raise ValueError('unsupported backup type')
    prefix = prefix.strip('/')
    if not prefix or any(part in {'', '.', '..'} for part in prefix.split('/')):
        raise ValueError('invalid backup prefix')
    return f'{prefix}/{backup_type}-{uuid.uuid4().hex}.dump'


def _file_identity(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def upload_and_verify_checksum(client, upload_manager, namespace: str, bucket: str,
                               object_name: str, path: Path, *, on_uploaded=None) -> BackupDigest:
    """Verify update uploads against OCI's whole-object CRC32C without a GET.

    CRC32C detects accidental corruption, not a malicious actor controlling
    the object. Older SHA-256 backups retain their existing restore path.
    """
    import crc32c

    if not namespace or not bucket or not object_name:
        raise ValueError('incomplete backup destination')
    checksum = crc32c.CRC32CHash()
    sha256 = hashlib.sha256()
    size = 0
    with path.open('rb') as source:
        before = _file_identity(os.fstat(source.fileno()))
        while chunk := source.read(4 * 1024 * 1024):
            size += len(chunk)
            checksum.update(chunk)
            sha256.update(chunk)
        if size <= 0 or size != before[2] or _file_identity(os.fstat(source.fileno())) != before:
            raise ValueError('backup integrity mismatch: local file changed')
    if _file_identity(os.lstat(path)) != before:
        raise ValueError('backup integrity mismatch: local file changed')
    crc = base64.b64encode(checksum.digest()).decode('ascii')
    sha = sha256.hexdigest()
    expected = BackupDigest(size=size, sha256=sha, crc32c=crc)
    uploaded = upload_manager.upload_file(namespace, bucket, object_name, str(path), if_none_match='*',
        opc_checksum_algorithm='CRC32C', metadata={'raijin-sha256': sha, 'raijin-crc32c': crc, 'raijin-size': str(size)})
    etag = _header(uploaded.headers or {}, 'etag')
    if not etag:
        raise ValueError('upload did not return object identity')
    if on_uploaded:
        on_uploaded()
    remote = client.head_object(namespace, bucket, object_name, if_match=etag)
    headers = remote.headers or {}
    if (_header(headers, 'etag') != etag or _header(headers, 'opc-content-crc32c') != crc
            or _header(headers, 'content-length') != str(size)
            or _header(headers, 'opc-meta-raijin-sha256') != sha
            or _header(headers, 'opc-meta-raijin-crc32c') != crc
            or _header(headers, 'opc-meta-raijin-size') != str(size)):
        raise ValueError('remote backup integrity mismatch')
    if _file_identity(os.lstat(path)) != before:
        raise ValueError('backup integrity mismatch: local file changed')
    return expected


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
    crc = _header(headers, 'opc-meta-raijin-crc32c')
    size = _header(headers, 'opc-meta-raijin-size')
    sha_valid = isinstance(digest, str) and bool(re.fullmatch(r'[0-9a-f]{64}', digest))
    crc_valid = valid_crc32c(crc) and _header(headers, 'opc-content-crc32c') == crc
    if (not etag or not (sha_valid or crc_valid) or (digest is not None and not sha_valid)
            or (crc is not None and not crc_valid)
            or not isinstance(size, str) or not re.fullmatch(r'[1-9][0-9]{0,19}', size)):
        raise ValueError('missing or invalid backup integrity metadata')
    expected = BackupDigest(size=int(size), sha256=digest if sha_valid else None, crc32c=crc if crc_valid else None)
    if type(minimum_free_bytes) is not int or minimum_free_bytes < 0:
        raise ValueError('invalid free space reserve')
    if shutil.disk_usage(destination.parent).free < expected.size + minimum_free_bytes:
        raise ValueError('insufficient free space for remote backup download')
    response = client.get_object(namespace, bucket, object_name, if_match=etag)
    temporary_name = None
    try:
        fd, temporary_name = tempfile.mkstemp(prefix='.raijin-restore-', dir=str(destination.parent))
        with os.fdopen(fd, 'wb') as output:
            if crc_valid:
                import crc32c
                crc_value = crc32c.CRC32CHash()
            sha_value = hashlib.sha256() if sha_valid else None
            total = 0
            while True:
                chunk = response.data.raw.read(4 * 1024 * 1024)
                if not chunk:
                    break
                total += len(chunk)
                if total > expected.size:
                    raise ValueError('remote backup integrity mismatch')
                if crc_valid:
                    crc_value.update(chunk)
                if sha_value is not None:
                    sha_value.update(chunk)
                output.write(chunk)
            output.flush()
            os.fsync(output.fileno())
        actual = BackupDigest(total, sha256=sha_value.hexdigest() if sha_value is not None else None,
            crc32c=base64.b64encode(crc_value.digest()).decode('ascii') if crc_valid else None)
        if actual != expected:
            raise ValueError('remote backup integrity mismatch')
        # A new hard link is atomic and fails if an existing destination was
        # supplied; it cannot clobber another backup or an operator's file.
        os.link(temporary_name, destination, follow_symlinks=False)
        return expected
    finally:
        response.data.close()
        if temporary_name is not None:
            os.unlink(temporary_name)
