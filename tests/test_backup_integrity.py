import hashlib
import io

import pytest
from types import SimpleNamespace

from app.backup_integrity import BackupDigest, digest_stream, verify_stream
from app.backup_oci_transfer import download_verified, new_object_name, upload_and_verify, upload_and_verify_checksum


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


def test_update_upload_compares_oci_crc_without_downloading(tmp_path):
    import base64, crc32c
    backup = tmp_path / 'backup.dump'; backup.write_bytes(b'123456789')
    # CRC32C Castagnoli's standard test vector is e3069283.
    crc = base64.b64encode(bytes.fromhex('e3069283')).decode('ascii')
    assert base64.b64encode(crc32c.CRC32CHash(b'123456789').digest()).decode('ascii') == crc
    class Upload:
        def upload_file(self, *args, **kwargs):
            assert kwargs['if_none_match'] == '*' and kwargs['opc_checksum_algorithm'] == 'CRC32C'
            assert kwargs['metadata']['raijin-crc32c'] == crc
            assert kwargs['metadata']['raijin-sha256'] == hashlib.sha256(b'123456789').hexdigest()
            return SimpleNamespace(headers={'ETag':'v1'})
    class Client:
        def head_object(self, *args, **kwargs):
            assert kwargs == {'if_match':'v1'}
            return SimpleNamespace(headers={'ETag':'v1','Content-Length':'9','opc-content-crc32c':crc,
                'opc-meta-raijin-sha256':hashlib.sha256(b'123456789').hexdigest(),
                'opc-meta-raijin-crc32c':crc,'opc-meta-raijin-size':'9'})
        def get_object(self, *args, **kwargs): pytest.fail('update must not download the object')
    result=upload_and_verify_checksum(Client(), Upload(), 'ns', 'bucket', 'name', backup)
    assert result.size == 9 and backup.read_bytes() == b'123456789'


@pytest.mark.parametrize('headers', [
    {'opc-content-crc32c':None},
    {'opc-content-crc32c':'incorrect'},
    {'content-length':'8'},
    {'etag':'other'},
    {'opc-meta-raijin-crc32c':None},
    {'opc-meta-raijin-sha256':None},
    {'opc-meta-raijin-size':'8'},
])
def test_update_upload_rejects_missing_or_mismatched_oci_evidence(tmp_path, headers):
    backup=tmp_path/'backup.dump';backup.write_bytes(b'123456789')
    class Upload:
        def upload_file(self,*args,**kwargs):return SimpleNamespace(headers={'etag':'v1'})
    class Client:
        def head_object(self,*args,**kwargs):
            valid={'etag':'v1','content-length':'9','opc-content-crc32c':'4waSgw==',
                   'opc-meta-raijin-sha256':hashlib.sha256(b'123456789').hexdigest(),
                   'opc-meta-raijin-crc32c':'4waSgw==','opc-meta-raijin-size':'9'}
            return SimpleNamespace(headers={**valid,**headers})
    with pytest.raises(ValueError,match='integrity mismatch'):
        upload_and_verify_checksum(Client(),Upload(),'ns','bucket','name',backup)
    assert backup.read_bytes()==b'123456789'


def test_update_upload_rejects_local_change_during_transfer(tmp_path):
    backup=tmp_path/'backup.dump';backup.write_bytes(b'123456789')
    class Upload:
        def upload_file(self,*args,**kwargs):
            backup.write_bytes(b'abcdefghi')
            return SimpleNamespace(headers={'etag':'v1'})
    class Client:
        def head_object(self,*args,**kwargs):
            return SimpleNamespace(headers={'etag':'v1','content-length':'9','opc-content-crc32c':'4waSgw==',
                'opc-meta-raijin-sha256':hashlib.sha256(b'123456789').hexdigest(),
                'opc-meta-raijin-crc32c':'4waSgw==','opc-meta-raijin-size':'9'})
    with pytest.raises(ValueError,match='local file changed'):
        upload_and_verify_checksum(Client(),Upload(),'ns','bucket','name',backup)


def test_update_upload_keeps_existing_restore_contract(tmp_path):
    import base64, crc32c
    backup=tmp_path/'backup.dump';backup.write_bytes(b'restorable data')
    remote={}
    class Upload:
        def upload_file(self,namespace,bucket,name,path,**kwargs):
            assert path == str(backup)
            remote['body']=backup.read_bytes()
            remote['metadata']=kwargs['metadata']
            return SimpleNamespace(headers={'etag':'v1'})
    class Client:
        def head_object(self,*args,**kwargs):
            body=remote['body'];meta=remote['metadata']
            return SimpleNamespace(headers={'etag':'v1','content-length':str(len(body)),
                'opc-content-crc32c':base64.b64encode(crc32c.CRC32CHash(body).digest()).decode('ascii'),
                'opc-meta-raijin-sha256':meta['raijin-sha256'],
                'opc-meta-raijin-crc32c':meta['raijin-crc32c'],'opc-meta-raijin-size':meta['raijin-size']})
        def get_object(self,*args,**kwargs):
            assert kwargs=={'if_match':'v1'}
            return SimpleNamespace(data=SimpleNamespace(raw=io.BytesIO(remote['body']),close=lambda:None))
    client=Client()
    original=upload_and_verify_checksum(client,Upload(),'ns','bucket','name',backup)
    target=tmp_path/'restored.dump'
    assert download_verified(client,'ns','bucket','name',target)==original
    assert target.read_bytes()==backup.read_bytes()


@pytest.mark.parametrize('crc,service_crc,sha', [
    ('4waSgw==','different',None),
    ('invalid','invalid',None),
    ('4waSgw==','4waSgw==','invalid'),
])
def test_restore_rejects_conflicting_or_unverified_crc_metadata(tmp_path,crc,service_crc,sha):
    class Client:
        def head_object(self,*args):
            headers={'etag':'v1','opc-meta-raijin-size':'9','opc-meta-raijin-crc32c':crc,
                     'opc-content-crc32c':service_crc}
            if sha is not None:headers['opc-meta-raijin-sha256']=sha
            return SimpleNamespace(headers=headers)
        def get_object(self,*args,**kwargs):pytest.fail('invalid evidence must not download')
    with pytest.raises(ValueError,match='integrity metadata'):
        download_verified(Client(),'ns','bucket','name',tmp_path/'restore.dump')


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
