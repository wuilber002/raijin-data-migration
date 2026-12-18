#!/usr/bin/env python3
"""Explicit, isolated OCI smoke test for the update backup transport.

Creates exactly one uniquely named test object and never deletes remote data.
Run with the same instance identity and OCI runtime configuration as Raijin.
"""
import argparse
import os
from pathlib import Path
import shutil
import tempfile
import time
import uuid

from app.backup_multipart import UploadManager
from app.backup_oci_identity import instance_client
from app.backup_oci_transfer import download_verified, upload_and_verify_checksum


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--region', required=True)
    parser.add_argument('--namespace', required=True)
    parser.add_argument('--bucket', required=True)
    parser.add_argument('--prefix', required=True)
    args = parser.parse_args()
    if not args.prefix or args.prefix.startswith('/') or any(p in ('', '.', '..') for p in args.prefix.split('/')):
        parser.error('prefix must be a nonempty relative object prefix')

    mib = 1024 * 1024
    size = 129 * mib
    if shutil.disk_usage(tempfile.gettempdir()).free < 1024 * mib:
        raise RuntimeError('At least 1 GiB of temporary disk space is required')
    name = args.prefix + '/test-' + uuid.uuid4().hex + '.bin'
    print('Test object:', name, flush=True)
    print('Temporary data: 129 MiB; remote object will be preserved.', flush=True)
    _, client = instance_client(args.region)
    if client.get_namespace().data != args.namespace:
        raise RuntimeError('Instance namespace differs from requested namespace')
    if client.get_bucket(args.namespace, args.bucket).data.name != args.bucket:
        raise RuntimeError('Unexpected bucket')
    manager = UploadManager(client, allow_parallel_uploads=True, parallel_process_count=4)
    with tempfile.TemporaryDirectory(prefix='raijin-backup-smoke-') as directory:
        source = Path(directory) / 'source.bin'
        chunk = os.urandom(mib)
        with source.open('xb') as stream:
            for _ in range(129):
                stream.write(chunk)
        start = time.monotonic()
        digest = upload_and_verify_checksum(client, manager, args.namespace, args.bucket, name, source)
        elapsed = time.monotonic() - start
        print(f'Branch upload and OCI verification: {elapsed:.2f} s', flush=True)
        print(f'Bytes: {digest.size}; CRC32C: {digest.crc32c}; SHA-256: {digest.sha256}', flush=True)
        restored = Path(directory) / 'download.bin'
        start = time.monotonic()
        downloaded = download_verified(client, args.namespace, args.bucket, name, restored,
                                       minimum_free_bytes=512 * mib)
        if downloaded != digest:
            raise ValueError('Restore checksum mismatch')
        print(f'Download and integrity verification: {time.monotonic() - start:.2f} s', flush=True)
    print('RESULT: PASS; the remote test object remains in the bucket.', flush=True)


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'RESULT: FAILED ({type(error).__name__}); '
              f'OCI code={getattr(error, "code", None)}, HTTP status={getattr(error, "status", None)}, '
              f'request ID={getattr(error, "request_id", None)}', flush=True)
        raise SystemExit(1)
