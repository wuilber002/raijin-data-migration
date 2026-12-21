"""Read-only verification of a previously successful backup object.

This is only one prerequisite for reuse. It does not certify maintenance,
database immutability, or authorize an update to skip its backup.
"""
from __future__ import annotations

import hashlib
import re

from app.backup_oci_transfer import _header


def verify_recorded_object(client, namespace, bucket, execution):
    """Pin a fresh OCI read to its ETag and compare actual bytes to the DB record."""
    if not isinstance(execution, dict) or execution.get('state') != 'SUCCEEDED':
        raise ValueError('Backup execution is not successful')
    size, digest, name = execution.get('size_bytes'), execution.get('sha256'), execution.get('object_name')
    if (type(size) is not int or size <= 0 or not isinstance(digest, str)
            or not re.fullmatch(r'[0-9a-f]{64}', digest)
            or not isinstance(name, str) or not name or len(name) > 1024
            or not isinstance(namespace, str) or not namespace
            or not isinstance(bucket, str) or not bucket):
        raise ValueError('Incomplete backup evidence')
    response = client.head_object(namespace, bucket, name)
    headers = response.headers or {}
    etag = _header(headers, 'etag')
    # Metadata alone is not evidence of content integrity. It is checked in
    # addition to a complete, version-pinned read and comparison to the DB.
    if (not isinstance(etag, str) or not etag
            or _header(headers, 'opc-meta-raijin-sha256') != digest
            or _header(headers, 'opc-meta-raijin-size') != str(size)):
        raise ValueError('Backup object identity or metadata mismatch')
    remote = client.get_object(namespace, bucket, name, if_match=etag)
    try:
        actual, checksum = 0, hashlib.sha256()
        while True:
            chunk = remote.data.raw.read(min(4 * 1024 * 1024, size - actual + 1))
            if not chunk:
                break
            actual += len(chunk)
            if actual > size:
                raise ValueError('remote backup integrity mismatch')
            checksum.update(chunk)
        if actual != size or checksum.hexdigest() != digest:
            raise ValueError('remote backup integrity mismatch')
    finally:
        remote.data.close()
    return {'size_bytes': size, 'sha256': digest, 'etag': etag}
