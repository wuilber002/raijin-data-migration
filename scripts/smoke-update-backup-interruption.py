#!/usr/bin/env python3
"""Exercise a controlled multipart failure against an explicit OCI test prefix.

The only remote cleanup attempted is aborting the upload ID created by this
execution. No object or pre-existing upload is deleted. This is not a process
kill or a complete update/rollback test.
"""
import argparse
import os
from pathlib import Path
import shutil
import tempfile
from types import SimpleNamespace
import uuid

import oci

from app.backup_multipart import UploadManager
from app.backup_oci_identity import instance_client
from app.backup_oci_transfer import upload_and_verify_checksum


class InjectedFailure(Exception):
    pass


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
    if shutil.disk_usage(tempfile.gettempdir()).free < 512 * mib:
        raise RuntimeError('At least 512 MiB of temporary disk space is required')
    name = args.prefix + '/interruption-' + uuid.uuid4().hex + '.bin'
    print('Test object:', name, flush=True)
    print('A synthetic failure will abort only this execution\'s multipart upload.', flush=True)
    _, client = instance_client(args.region)
    if client.get_namespace().data != args.namespace:
        raise RuntimeError('Instance namespace differs from requested namespace')
    if client.get_bucket(args.namespace, args.bucket).data.name != args.bucket:
        raise RuntimeError('Unexpected bucket')
    observed = {'upload_id': None, 'abort_returned': False, 'commit_called': False, 'callback_called': False}

    class FailingAssembler:
        def __init__(self, *arguments, **kwargs):
            self.real = oci.object_storage.MultipartObjectAssembler(*arguments, **kwargs)

        def new_upload(self):
            self.real.new_upload()
            observed['upload_id'] = self.real.manifest['uploadId']
            print('Test multipart upload ID:', observed['upload_id'], flush=True)

        def add_parts_from_file(self, path):
            self.real.add_parts_from_file(path)

        def upload(self):
            self.real.upload()
            raise InjectedFailure('Deliberate failure after part upload and before commit')

        def abort(self):
            self.real.abort()
            observed['abort_returned'] = True

        def commit(self):
            observed['commit_called'] = True
            raise AssertionError('Commit must not happen after the injected failure')

    manager = UploadManager(client, allow_parallel_uploads=True, parallel_process_count=4,
                            sdk=SimpleNamespace(MultipartObjectAssembler=FailingAssembler))
    with tempfile.TemporaryDirectory(prefix='raijin-backup-interruption-') as directory:
        source = Path(directory) / 'test.bin'
        block = os.urandom(mib)
        with source.open('xb') as output:
            for _ in range(129):
                output.write(block)
        def on_uploaded():
            observed['callback_called'] = True
        try:
            upload_and_verify_checksum(client, manager, args.namespace, args.bucket, name, source,
                                       on_uploaded=on_uploaded)
        except InjectedFailure:
            pass
        else:
            raise RuntimeError('Injected failure did not propagate')
        if (not observed['upload_id'] or not observed['abort_returned'] or observed['commit_called']
                or observed['callback_called'] or source.stat().st_size != 129 * mib):
            raise RuntimeError('Failure handling did not preserve the required safety guarantees')
        print('Injected failure propagated; abort returned; commit and success callback were not called.', flush=True)
        print('Test source remained intact through the failure.', flush=True)

        def expect_not_found(label, action):
            try:
                action()
            except oci.exceptions.ServiceError as error:
                if error.status != 404:
                    raise
                print(label + ': OCI returned 404', flush=True)
                return
            raise RuntimeError(label + ' still exists or could not be ruled out')

        expect_not_found('Committed object', lambda: client.head_object(args.namespace, args.bucket, name))
        expect_not_found('Aborted multipart upload', lambda: client.list_multipart_upload_parts(
            args.namespace, args.bucket, name, observed['upload_id']))
    print('RESULT: PASS (controlled failure; no process crash was simulated).', flush=True)


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'RESULT: FAILED ({type(error).__name__}); '
              f'OCI code={getattr(error, "code", None)}, HTTP status={getattr(error, "status", None)}, '
              f'request ID={getattr(error, "request_id", None)}', flush=True)
        raise SystemExit(1)
