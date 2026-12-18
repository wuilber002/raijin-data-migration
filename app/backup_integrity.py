"""Bounded-memory integrity checks for logical backups.

These primitives do not delete data and do not imply a successful restore.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import base64
import binascii
from typing import BinaryIO


@dataclass(frozen=True)
class BackupDigest:
    size: int
    sha256: str | None = None
    crc32c: str | None = None


def valid_crc32c(value):
    if not isinstance(value, str):
        return False
    try:
        raw = base64.b64decode(value, validate=True)
        return len(raw) == 4 and base64.b64encode(raw).decode('ascii') == value
    except (ValueError, binascii.Error):
        return False


def digest_stream(stream: BinaryIO, *, chunk_bytes: int = 4 * 1024 * 1024) -> BackupDigest:
    if not isinstance(chunk_bytes, int) or chunk_bytes <= 0:
        raise ValueError('chunk_bytes must be positive')
    digest = hashlib.sha256()
    size = 0
    while True:
        data = stream.read(chunk_bytes)
        if not data:
            break
        size += len(data)
        digest.update(data)
    return BackupDigest(size=size, sha256=digest.hexdigest())


def verify_stream(stream: BinaryIO, expected: BackupDigest) -> None:
    if expected.size <= 0:
        raise ValueError('empty backups are not accepted')
    actual = digest_stream(stream)
    if actual != expected:
        raise ValueError('remote backup integrity mismatch')
