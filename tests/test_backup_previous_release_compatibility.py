"""Exercise the real previous release's reader against a new update backup."""
import base64
import io
from pathlib import Path
import subprocess
from types import SimpleNamespace

import crc32c
import pytest

from app.backup_oci_transfer import upload_and_verify_checksum

PREVIOUS = '8e4be14438cabaee56d7336d5451253405dd3d00'


def test_previous_release_can_verify_new_update_backup(tmp_path):
    try:
        code = subprocess.check_output(
            ['git', 'show', f'{PREVIOUS}:app/backup_oci_transfer.py'],
            text=True, stderr=subprocess.DEVNULL,
        )
    except (FileNotFoundError, subprocess.CalledProcessError):
        pytest.skip('Previous release commit is unavailable in this clone')
    legacy = {}
    exec(compile(code, 'previous_backup_oci_transfer.py', 'exec'), legacy)
    remote = {}

    class Upload:
        def upload_file(self, namespace, bucket, name, path, **kwargs):
            remote['body'] = Path(path).read_bytes()
            remote['metadata'] = kwargs['metadata']
            return SimpleNamespace(headers={'etag': 'v1'})

    class Client:
        def head_object(self, *args, **kwargs):
            body, metadata = remote['body'], remote['metadata']
            return SimpleNamespace(headers={
                'etag': 'v1', 'content-length': str(len(body)),
                'opc-content-crc32c': base64.b64encode(crc32c.CRC32CHash(body).digest()).decode(),
                **{'opc-meta-' + key: value for key, value in metadata.items()},
            })

        def get_object(self, *args, **kwargs):
            assert kwargs['if_match'] == 'v1'
            return SimpleNamespace(data=SimpleNamespace(raw=io.BytesIO(remote['body']), close=lambda: None))

    source, target = tmp_path / 'source', tmp_path / 'restored'
    source.write_bytes(b'legacy-compatible backup evidence')
    client = Client()
    digest = upload_and_verify_checksum(client, Upload(), 'ns', 'bucket', 'object', source)
    previous_digest = legacy['download_verified'](client, 'ns', 'bucket', 'object', target,
                                                  minimum_free_bytes=0)
    assert target.read_bytes() == source.read_bytes()
    assert previous_digest.sha256 == digest.sha256
