from types import SimpleNamespace

import pytest

from app.backup_multipart import UploadManager


@pytest.mark.parametrize('workers', [1,4])
def test_multipart_failure_aborts_only_its_own_upload_and_keeps_source(tmp_path,workers):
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
    manager = UploadManager(object(), sdk=sdk, part_bytes=1024 * 1024,
        allow_parallel_uploads=workers > 1, parallel_process_count=workers)
    with pytest.raises(OSError):
        manager.upload_file('ns', 'bucket', 'name', str(source), if_none_match='*', opc_checksum_algorithm='SHA256')
    assert calls[-1] == 'abort'
    assert source.stat().st_size == 1024 * 1024 + 1
    assert calls[0][4]['allow_parallel_uploads'] is (workers > 1)
    assert calls[0][4]['parallel_process_count'] == workers
    assert calls[0][4]['if_none_match'] == '*'


def test_ambiguous_new_upload_is_not_aborted_without_id(tmp_path):
    source = tmp_path / 'source.dump'; source.write_bytes(b'a' * (1024 * 1024 + 1))
    class Assembler:
        def __init__(self, *args, **kwargs): pass
        def new_upload(self): raise OSError('response lost')
        def abort(self): pytest.fail('No upload ID was received')
    manager = UploadManager(object(), sdk=SimpleNamespace(MultipartObjectAssembler=Assembler), part_bytes=1024 * 1024)
    with pytest.raises(OSError): manager.upload_file('ns', 'bucket', 'name', str(source))


@pytest.mark.parametrize('workers', [1, 4, 16])
def test_parallel_policy_is_forwarded_to_multipart_assembler(tmp_path, workers):
    source = tmp_path / 'source.dump'; source.write_bytes(b'a' * (1024 * 1024 + 1))
    seen = {}
    class Assembler:
        def __init__(self, *args, **kwargs): seen.update(kwargs)
        def new_upload(self): pass
        def add_parts_from_file(self, path): assert path == str(source)
        def upload(self): pass
        def commit(self): return 'committed'
    manager = UploadManager(object(), sdk=SimpleNamespace(MultipartObjectAssembler=Assembler),
        part_bytes=1024 * 1024, allow_parallel_uploads=workers > 1, parallel_process_count=workers)
    assert manager.upload_file('ns', 'bucket', 'name', str(source)) == 'committed'
    assert seen['parallel_process_count'] == workers
    assert seen['allow_parallel_uploads'] is (workers > 1)


@pytest.mark.parametrize('workers', [0, 17, True, '4'])
def test_invalid_parallel_policy_is_rejected(workers):
    with pytest.raises(ValueError, match='unsupported'):
        UploadManager(object(), sdk=object(), allow_parallel_uploads=True, parallel_process_count=workers)


@pytest.mark.parametrize('workers,algorithm', [(1,'SHA256'), (4,'CRC32C')])
def test_real_oci_sdk_multipart_contract(tmp_path, monkeypatch, workers, algorithm):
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
        assert assembler.parallel_process_count == workers
        for part in assembler.manifest['parts']:
            part['etag'] = 'etag'

    monkeypatch.setattr(sdk.MultipartObjectAssembler, 'upload', upload)
    metadata = {'raijin-crc32c':'4waSgw=='} if algorithm == 'CRC32C' else {'raijin-sha256':'abc'}
    UploadManager(Client(), sdk=sdk, part_bytes=1024 * 1024,
                  allow_parallel_uploads=workers > 1, parallel_process_count=workers).upload_file(
        'ns', 'bucket', 'name', str(source), if_none_match='*',
        opc_checksum_algorithm=algorithm, metadata=metadata)
    assert calls[0][4] == {'opc-meta-' + key:value for key,value in metadata.items()}
    assert calls[0][5]['if_none_match'] == '*'
    assert calls[0][5]['opc_checksum_algorithm'] == algorithm
    assert calls[1] == ('commit', 'ns', 'bucket', 'name', 'upload-id', 2)


def test_real_oci_sdk_upload_runs_parts_concurrently(tmp_path, monkeypatch):
    import threading
    sdk = pytest.importorskip('oci.object_storage')
    source=tmp_path/'source.dump';source.write_bytes(b'a'*(1024*1024+1))
    barrier=threading.Barrier(2,timeout=5);workers=set()
    class Client:
        def create_multipart_upload(self,*args,**kwargs):
            return SimpleNamespace(data=SimpleNamespace(upload_id='upload-id'))
        def commit_multipart_upload(self,*args,**kwargs):
            return SimpleNamespace(headers={'etag':'v1'})
    def upload_part(_assembler,*,part_num,part,**_kwargs):
        workers.add(threading.get_ident())
        barrier.wait()
        part['etag']=f'part-{part_num}'
    monkeypatch.setattr(sdk.MultipartObjectAssembler,'_upload_part',upload_part)
    result=UploadManager(Client(),sdk=sdk,part_bytes=1024*1024,
        allow_parallel_uploads=True,parallel_process_count=2).upload_file(
            'ns','bucket','name',str(source),opc_checksum_algorithm='CRC32C')
    assert result.headers['etag']=='v1' and len(workers)==2
