"""Bounded-memory integrity checks for logical backups.

These primitives do not delete data and do not imply a successful restore.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import BinaryIO


@dataclass(frozen=True)
class BackupDigest:
    size: int
    sha256: str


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
