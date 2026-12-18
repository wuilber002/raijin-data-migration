"""Local fake OCI exercises isolation and exact cleanup of the crash test."""
import importlib.util
import os
from pathlib import Path
from types import SimpleNamespace

import oci
import pytest


def load_smoke():
    path = Path('scripts/smoke-update-backup-process-kill.py')
    spec = importlib.util.spec_from_file_location('backup_process_kill_smoke', path)
    smoke = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(smoke)
    return smoke


def test_child_failure_or_missing_upload_id_cannot_confirm_crash():
    smoke = load_smoke()
    read_fd, write_fd = os.pipe()
    try:
        os.write(write_fd, b'{"event":"parts_uploaded"}\n')
        os.close(write_fd)
        write_fd = None
        with pytest.raises(RuntimeError, match='before interruption'):
            smoke.await_child(read_fd, timeout=1)
    finally:
        os.close(read_fd)
        if write_fd is not None: os.close(write_fd)


def test_existing_object_or_non_404_is_not_accepted():
    smoke = load_smoke()
    with pytest.raises(RuntimeError, match='unexpectedly exists'):
        smoke.require_404('Object', lambda: object())
    def forbidden():
        raise oci.exceptions.ServiceError(403, 'Forbidden', {}, 'denied')
    with pytest.raises(oci.exceptions.ServiceError):
        smoke.require_404('Object', forbidden)


def test_process_kill_aborts_only_its_own_upload(tmp_path, monkeypatch, capfd):
    smoke = load_smoke()
    source = tmp_path / 'synthetic.bin'
    with source.open('wb') as output:
        output.truncate(129 * 1024 * 1024)
    operations = []
    class FakeClient:
        aborted = False
        def get_namespace(self): return SimpleNamespace(data='gry0y1cwbogk')
        def get_bucket(self, ns, bucket): return SimpleNamespace(data=SimpleNamespace(name=bucket))
        def head_object(self, ns, bucket, name):
            operations.append(('head', ns, bucket, name))
            raise oci.exceptions.ServiceError(404, 'NotFound', {}, 'missing')
        def list_multipart_upload_parts(self, ns, bucket, name, upload_id):
            operations.append(('list', ns, bucket, name, upload_id))
            if self.aborted: raise oci.exceptions.ServiceError(404, 'NotFound', {}, 'missing')
            return SimpleNamespace(data=[1, 2])
        def abort_multipart_upload(self, ns, bucket, name, upload_id):
            operations.append(('abort', ns, bucket, name, upload_id))
            self.aborted = True
    class FakeAssembler:
        def __init__(self, *args, **kwargs): self.manifest = {'uploadId': 'only-this-upload'}
        def new_upload(self): pass
        def add_parts_from_file(self, path): pass
        def upload(self): pass
        def abort(self): raise AssertionError('The killed child must not abort')
    client = FakeClient()
    monkeypatch.setattr(smoke, 'instance_client', lambda _region: (None, client))
    monkeypatch.setattr(smoke.oci.object_storage, 'MultipartObjectAssembler', FakeAssembler)
    monkeypatch.setattr('sys.argv', ['smoke', '--source', str(source)])
    smoke.main()
    output = capfd.readouterr().out
    assert 'RESULT: PASS' in output
    aborts = [operation for operation in operations if operation[0] == 'abort']
    assert len(aborts) == 1 and aborts[0][-1] == 'only-this-upload'
    assert aborts[0][3].startswith('raijin/throughput-validation/crash-')
    assert source.stat().st_size == 129 * 1024 * 1024
