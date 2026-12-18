import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest


@pytest.fixture
def smoke(monkeypatch):
    spec = importlib.util.spec_from_file_location('backup_smoke', 'scripts/smoke-update-backup-throughput.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(sys, 'argv', ['smoke', '--region', 'r', '--namespace', 'ns',
                                     '--bucket', 'bucket', '--prefix', 'validation/run'])
    return module


def test_smoke_refuses_other_namespace_before_creating_object(smoke, monkeypatch):
    client = SimpleNamespace(get_namespace=lambda: SimpleNamespace(data='wrong'))
    monkeypatch.setattr(smoke, 'instance_client', lambda region: (None, client))
    monkeypatch.setattr(smoke, 'UploadManager', lambda *a, **k: pytest.fail('must not create upload'))
    with pytest.raises(RuntimeError, match='namespace'):
        smoke.main()


def test_smoke_runs_branch_upload_and_verification_without_remote_deletion(smoke, monkeypatch, capsys):
    client = SimpleNamespace(get_namespace=lambda: SimpleNamespace(data='ns'),
                             get_bucket=lambda *args: SimpleNamespace(data=SimpleNamespace(name='bucket')))
    monkeypatch.setattr(smoke, 'instance_client', lambda region: (None, client))
    monkeypatch.setattr(smoke, 'UploadManager', lambda *a, **k: 'manager')
    digest = SimpleNamespace(size=129 * 1024 * 1024, crc32c='crc', sha256='sha')
    observed = {}

    def upload(client_arg, manager, namespace, bucket, name, source):
        assert client_arg is client and manager == 'manager'
        assert (namespace, bucket) == ('ns', 'bucket') and name.startswith('validation/run/test-')
        assert Path(source).stat().st_size == digest.size
        observed['source'] = Path(source)
        observed['name'] = name
        return digest

    def download(client_arg, namespace, bucket, name, target, *, minimum_free_bytes):
        assert client_arg is client and name == observed['name']
        assert minimum_free_bytes == 512 * 1024 * 1024
        return digest

    monkeypatch.setattr(smoke, 'upload_and_verify_checksum', upload)
    monkeypatch.setattr(smoke, 'download_verified', download)
    smoke.main()
    assert not observed['source'].exists()
    assert 'RESULT: PASS' in capsys.readouterr().out
