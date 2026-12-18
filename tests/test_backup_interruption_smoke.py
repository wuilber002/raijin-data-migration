import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace

import oci
import pytest


@pytest.mark.parametrize('abort_fails', [False, True])
def test_controlled_interruption_aborts_only_owned_upload(monkeypatch, capsys, abort_fails):
    spec = importlib.util.spec_from_file_location('interruption_smoke', 'scripts/smoke-update-backup-interruption.py')
    smoke = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(smoke)
    monkeypatch.setattr(sys, 'argv', ['smoke', '--region', 'r', '--namespace', 'ns',
                                     '--bucket', 'bucket', '--prefix', 'validation/run'])
    seen = []

    def missing(*args):
        seen.append(args)
        raise oci.exceptions.ServiceError(404, 'NotFound', {}, 'not found')

    client = SimpleNamespace(get_namespace=lambda: SimpleNamespace(data='ns'),
        get_bucket=lambda *a: SimpleNamespace(data=SimpleNamespace(name='bucket')),
        head_object=missing, list_multipart_upload_parts=missing)
    monkeypatch.setattr(smoke, 'instance_client', lambda region: (None, client))

    class Assembler:
        def __init__(self, actual_client, namespace, bucket, name, **kwargs):
            assert actual_client is client and namespace == 'ns' and bucket == 'bucket'
            assert name.startswith('validation/run/interruption-')
            self.manifest = {'uploadId': None}
        def new_upload(self): self.manifest['uploadId'] = 'our-upload'
        def add_parts_from_file(self, path): assert Path(path).stat().st_size == 129 * 1024 * 1024
        def upload(self): pass
        def abort(self):
            seen.append(('abort', self.manifest['uploadId']))
            if abort_fails: raise RuntimeError('abort failed')

    monkeypatch.setattr(smoke.oci.object_storage, 'MultipartObjectAssembler', Assembler)
    if abort_fails:
        with pytest.raises(RuntimeError, match='safety guarantees'):
            smoke.main()
        assert seen == [('abort', 'our-upload')]
    else:
        smoke.main()
        assert seen[0] == ('abort', 'our-upload')
        assert len(seen) == 3 and seen[2][-1] == 'our-upload'
        assert 'RESULT: PASS' in capsys.readouterr().out
