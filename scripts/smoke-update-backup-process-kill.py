#!/usr/bin/env python3
"""Isolated crash-before-commit test; abort only this execution's upload."""
import argparse
import json
import os
from pathlib import Path
import select
import signal
import time
from types import SimpleNamespace
import uuid

import oci
from app.backup_multipart import UploadManager
from app.backup_oci_identity import instance_client
from app.backup_oci_transfer import upload_and_verify_checksum


def emit(fd, event, **data):
    os.write(fd, (json.dumps({'event': event, **data}) + '\n').encode())


def child(fd, source, region, namespace, bucket, name):
    _, client = instance_client(region)
    class PausingAssembler:
        def __init__(self, *args, **kwargs):
            self.real = oci.object_storage.MultipartObjectAssembler(*args, **kwargs)

        def new_upload(self):
            self.real.new_upload()
            emit(fd, 'created', upload_id=self.real.manifest['uploadId'])

        def add_parts_from_file(self, path):
            self.real.add_parts_from_file(path)

        def upload(self):
            self.real.upload()
            emit(fd, 'parts_uploaded')
            os.kill(os.getpid(), signal.SIGSTOP)
            raise RuntimeError('Child resumed unexpectedly')

        def abort(self):
            self.real.abort()

        def commit(self):
            raise RuntimeError('Commit must not be called by crash test')

    manager = UploadManager(client, allow_parallel_uploads=True, parallel_process_count=4,
                            sdk=SimpleNamespace(MultipartObjectAssembler=PausingAssembler))
    upload_and_verify_checksum(client, manager, namespace, bucket, name, source)
    raise RuntimeError('Upload unexpectedly returned')


def await_child(fd, timeout=300):
    deadline = time.monotonic() + timeout
    buffer = b''
    upload_id = None
    while time.monotonic() < deadline:
        ready, _, _ = select.select([fd], [], [], max(0, deadline - time.monotonic()))
        if not ready:
            break
        chunk = os.read(fd, 65536)
        if not chunk:
            raise RuntimeError(f'Child exited before interruption; upload ID: {upload_id}')
        buffer += chunk
        if len(buffer) > 65536:
            raise RuntimeError('Excessive child output')
        while b'\n' in buffer:
            line, buffer = buffer.split(b'\n', 1)
            data = json.loads(line)
            if data['event'] == 'created':
                upload_id = data['upload_id']
                print('Upload ID:', upload_id, flush=True)
            elif data['event'] == 'parts_uploaded' and upload_id:
                return upload_id
            elif data['event'] == 'error':
                raise RuntimeError(f"Child failed: {data['kind']}; upload ID: {upload_id}")
    raise RuntimeError(f'Timeout; upload ID: {upload_id}')


def require_404(label, operation):
    try:
        operation()
    except oci.exceptions.ServiceError as error:
        if error.status == 404:
            print(label + ': OCI 404', flush=True)
            return
        raise
    raise RuntimeError(label + ' unexpectedly exists')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--source', type=Path, required=True)
    args = parser.parse_args()
    source = args.source
    if not source.is_file() or source.stat().st_size != 129 * 1024 * 1024:
        raise ValueError('Expected an existing 129 MiB synthetic file')
    namespace, bucket, region = 'gry0y1cwbogk', 'bkp-raijin', 'sa-vinhedo-1'
    name = 'raijin/throughput-validation/crash-' + uuid.uuid4().hex + '.bin'
    print('Test object:', name, flush=True)
    print('Source will be preserved:', source, flush=True)
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(read_fd)
        try:
            child(write_fd, source, region, namespace, bucket, name)
        except BaseException as error:
            emit(write_fd, 'error', kind=type(error).__name__)
        os._exit(1)
    os.close(write_fd)
    try:
        upload_id = await_child(read_fd)
        os.kill(pid, signal.SIGKILL)
        _, status = os.waitpid(pid, 0)
        pid = None
        if not os.WIFSIGNALED(status) or os.WTERMSIG(status) != signal.SIGKILL:
            raise RuntimeError('Child did not terminate by SIGKILL')
        print('Isolated child terminated before commit.', flush=True)
        _, client = instance_client(region)
        if client.get_namespace().data != namespace or client.get_bucket(namespace, bucket).data.name != bucket:
            raise RuntimeError('Unexpected OCI destination')
        require_404('Committed object', lambda: client.head_object(namespace, bucket, name))
        parts = client.list_multipart_upload_parts(namespace, bucket, name, upload_id).data
        if len(parts) < 2:
            raise RuntimeError('Expected at least two completed parts')
        print('Incomplete upload parts:', len(parts), flush=True)
        # Only this exact new object name and upload ID are eligible for cleanup.
        client.abort_multipart_upload(namespace, bucket, name, upload_id)
        print('Aborted this test upload only.', flush=True)
        require_404('Aborted upload', lambda: client.list_multipart_upload_parts(namespace, bucket, name, upload_id))
        require_404('Committed object after abort', lambda: client.head_object(namespace, bucket, name))
        if source.stat().st_size != 129 * 1024 * 1024:
            raise RuntimeError('Synthetic source changed')
        print('RESULT: PASS (SIGKILL after parts, before commit).', flush=True)
    finally:
        os.close(read_fd)
        if pid is not None:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            os.waitpid(pid, 0)


if __name__ == '__main__':
    main()
