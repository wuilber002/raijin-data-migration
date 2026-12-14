from types import SimpleNamespace

import pytest

from app.backup_multipart import UploadManager


def test_multipart_failure_aborts_only_its_own_upload_and_keeps_source(tmp_path):
    source = tmp_path / 'source.dump'; source.write_bytes(b'a' * (1024 * 1024 + 1))
    calls = []
    class Assembler:
        def __init__(self, client, namespace, bucket, name, **kwargs):
            calls.append(('create', namespace, bucket, name, kwargs))
        def new_upload(self): calls.append('new')
        def add_parts_from_file(self, path): calls.append(('parts', path))
        def upload(self): raise OSError('network failure')
        def abort(self): calls.append('abort')
    sdk = SimpleNamespace(MultipartObjectAssembler=Assembler)
    manager = UploadManager(object(), sdk=sdk, part_bytes=1024 * 1024)
    with pytest.raises(OSError):
        manager.upload_file('ns', 'bucket', 'name', str(source), if_none_match='*', opc_checksum_algorithm='SHA256')
    assert calls[-1] == 'abort'
    assert source.stat().st_size == 1024 * 1024 + 1
    assert calls[0][4]['allow_parallel_uploads'] is False
    assert calls[0][4]['if_none_match'] == '*'


def test_ambiguous_new_upload_is_not_aborted_without_id(tmp_path):
    source = tmp_path / 'source.dump'; source.write_bytes(b'a' * (1024 * 1024 + 1))
    class Assembler:
        def __init__(self, *args, **kwargs): pass
        def new_upload(self): raise OSError('response lost')
        def abort(self): pytest.fail('No upload ID was received')
    manager = UploadManager(object(), sdk=SimpleNamespace(MultipartObjectAssembler=Assembler), part_bytes=1024 * 1024)
    with pytest.raises(OSError): manager.upload_file('ns', 'bucket', 'name', str(source))


def test_real_oci_sdk_multipart_contract(tmp_path, monkeypatch):
    sdk = pytest.importorskip('oci.object_storage')
    source = tmp_path / 'source.dump'
    source.write_bytes(b'a' * (1024 * 1024 + 1))
    calls = []

    class Client:
        def create_multipart_upload(self, namespace, bucket, request, **kwargs):
            calls.append(('create', namespace, bucket, request.object, request.metadata, kwargs))
            return SimpleNamespace(data=SimpleNamespace(upload_id='upload-id'))

        def commit_multipart_upload(self, namespace, bucket, name, upload_id, details, **kwargs):
            calls.append(('commit', namespace, bucket, name, upload_id, len(details.parts_to_commit)))
            return SimpleNamespace(headers={'etag': 'etag'})

    def upload(assembler):
        for part in assembler.manifest['parts']:
            part['etag'] = 'etag'

    monkeypatch.setattr(sdk.MultipartObjectAssembler, 'upload', upload)
    UploadManager(Client(), sdk=sdk, part_bytes=1024 * 1024).upload_file(
        'ns', 'bucket', 'name', str(source), if_none_match='*',
        opc_checksum_algorithm='SHA256', metadata={'raijin-sha256': 'abc'})
    assert calls[0][4] == {'opc-meta-raijin-sha256': 'abc'}
    assert calls[0][5]['if_none_match'] == '*'
    assert calls[0][5]['opc_checksum_algorithm'] == 'SHA256'
    assert calls[1] == ('commit', 'ns', 'bucket', 'name', 'upload-id', 2)
