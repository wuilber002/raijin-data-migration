import hashlib
import io

import pytest
from types import SimpleNamespace

from app.backup_integrity import BackupDigest, digest_stream, verify_stream
from app.backup_oci_transfer import download_verified, new_object_name, upload_and_verify


def test_digest_stream_reads_in_bounded_chunks():
    class Stream(io.BytesIO):
        def read(self, size=-1):
            assert 0 < size <= 3
            return super().read(size)

    assert digest_stream(Stream(b'abcdefgh'), chunk_bytes=3) == BackupDigest(
        8, hashlib.sha256(b'abcdefgh').hexdigest())


def test_verify_rejects_corrupt_truncated_and_empty_data():
    expected = digest_stream(io.BytesIO(b'backup'))
    verify_stream(io.BytesIO(b'backup'), expected)
    for data in (b'backu', b'backuP', b''):
        with pytest.raises(ValueError):
            verify_stream(io.BytesIO(data), expected)
    with pytest.raises(ValueError):
        verify_stream(io.BytesIO(b''), BackupDigest(0, hashlib.sha256(b'').hexdigest()))


def test_upload_reads_back_and_never_removes_source(tmp_path):
    backup = tmp_path / 'backup.dump'
    backup.write_bytes(b'important')
    class Upload:
        def upload_file(self, *args, **kwargs):
            assert kwargs['if_none_match'] == '*'
            assert kwargs['opc_checksum_algorithm'] == 'SHA256'
            assert kwargs['metadata']['raijin-sha256'] == hashlib.sha256(b'important').hexdigest()
            return SimpleNamespace(headers={'etag': 'object-version'})
    class Client:
        def __init__(self, data): self.data = data
        def get_object(self, *args, **kwargs):
            assert kwargs == {'if_match': 'object-version'}
            data = SimpleNamespace(raw=io.BytesIO(self.data), close=lambda: None)
            return SimpleNamespace(data=data)
    name = new_object_name('raijin/daily', 'daily')
    assert upload_and_verify(Client(b'important'), Upload(), 'ns', 'bucket', name, backup).size == 9
    with pytest.raises(ValueError, match='integrity mismatch'):
        upload_and_verify(Client(b'corrupted'), Upload(), 'ns', 'bucket', name, backup)
    assert backup.read_bytes() == b'important'


@pytest.mark.parametrize('prefix', ['', '/', '../x', 'a//b'])
def test_bad_prefix_is_rejected(prefix):
    with pytest.raises(ValueError):
        new_object_name(prefix, 'daily')


def test_download_verified_is_atomic_and_does_not_overwrite(tmp_path):
    data = b'backup data'
    class Client:
        def head_object(self, *args):
            return SimpleNamespace(headers={'etag': 'v1', 'opc-meta-raijin-sha256': hashlib.sha256(data).hexdigest(),
                                            'opc-meta-raijin-size': str(len(data))})
        def get_object(self, *args, **kwargs):
            assert kwargs['if_match'] == 'v1'
            return SimpleNamespace(data=SimpleNamespace(raw=io.BytesIO(data), close=lambda: None))
    target = tmp_path / 'restore.dump'
    assert download_verified(Client(), 'ns', 'bucket', 'name', target).size == len(data)
    assert target.read_bytes() == data
    with pytest.raises(FileExistsError):
        download_verified(Client(), 'ns', 'bucket', 'name', target)
    assert target.read_bytes() == data
    assert sorted(p.name for p in tmp_path.iterdir()) == ['restore.dump']


def test_download_corruption_never_publishes_file(tmp_path):
    class Client:
        def head_object(self, *args):
            return SimpleNamespace(headers={'ETag': 'v1', 'opc-meta-raijin-sha256': hashlib.sha256(b'correct').hexdigest(),
                                            'opc-meta-raijin-size': '7'})
        def get_object(self, *args, **kwargs):
            return SimpleNamespace(data=SimpleNamespace(raw=io.BytesIO(b'bad'), close=lambda: None))
    with pytest.raises(ValueError, match='integrity mismatch'):
        download_verified(Client(), 'ns', 'bucket', 'name', tmp_path / 'restore.dump')
    assert list(tmp_path.iterdir()) == []


def test_upload_fails_if_identity_missing_or_local_file_changes(tmp_path):
    backup = tmp_path / 'backup.dump'
    backup.write_bytes(b'original')
    class Client:
        def get_object(self, *args, **kwargs):
            return SimpleNamespace(data=SimpleNamespace(raw=io.BytesIO(b'original'), close=lambda: None))
    class UploadNoIdentity:
        def upload_file(self, *args, **kwargs): return SimpleNamespace(headers={})
    with pytest.raises(ValueError, match='identity'):
        upload_and_verify(Client(), UploadNoIdentity(), 'ns', 'bucket', 'name', backup)
    assert backup.read_bytes() == b'original'
    class UploadChangesSource:
        def upload_file(self, *args, **kwargs):
            backup.write_bytes(b'modified')
            return SimpleNamespace(headers={'etag': 'v1'})
    with pytest.raises(ValueError, match='integrity mismatch'):
        upload_and_verify(Client(), UploadChangesSource(), 'ns', 'bucket', 'name', backup)
    assert backup.read_bytes() == b'modified'


def test_upload_collision_keeps_existing_object_and_local_file(tmp_path):
    backup = tmp_path / 'backup.dump'
    backup.write_bytes(b'new backup')
    existing = {'name': b'previous backup'}

    class Upload:
        def upload_file(self, namespace, bucket, name, path, **kwargs):
            assert kwargs['if_none_match'] == '*'
            if name in existing:
                raise FileExistsError('precondition failed')
            with open(path, 'rb') as source:
                existing[name] = source.read()

    with pytest.raises(FileExistsError):
        upload_and_verify(object(), Upload(), 'ns', 'bucket', 'name', backup)
    assert existing['name'] == b'previous backup'
    assert backup.read_bytes() == b'new backup'
