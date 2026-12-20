"""Exercise the real previous release's reader against a new update backup."""
import base64
import io
from pathlib import Path
import subprocess
from types import SimpleNamespace

import crc32c
import pytest
from sqlalchemy import create_engine, text

from app.backup_oci_transfer import upload_and_verify_checksum
from app.main import Base
from app.production_migrations import PRODUCTION_SCHEMA_VERSION, migrate
from test_cost_pricing_reads_postgres import pricing_postgres

PREVIOUS = ('4c3043b4a7801b56b0301341453687c7877aeb5d',
            '8e4be14438cabaee56d7336d5451253405dd3d00')


@pytest.mark.parametrize('revision', PREVIOUS)
def test_previous_release_can_verify_new_update_backup(tmp_path, revision):
    try:
        code = subprocess.check_output(
            ['git', 'show', f'{revision}:app/backup_oci_transfer.py'],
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


@pytest.mark.parametrize('backend', ['sqlite', 'pricing_postgres'])
def test_installed_migrator_accepts_schema_after_new_backup(request, backend):
    try:
        code = subprocess.check_output(
            ['git', 'show', f'{PREVIOUS[0]}:app/production_migrations.py'],
            text=True, stderr=subprocess.DEVNULL,
        )
    except (FileNotFoundError, subprocess.CalledProcessError):
        pytest.skip('Installed release commit is unavailable in this clone')
    legacy = {'__name__': 'previous_production_migrations'}
    exec(compile(code, 'previous_production_migrations.py', 'exec'), legacy)
    engine = create_engine('sqlite://') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    # Update backups are created before the new release migrates the schema.
    # Reconstruct that exact installed revision with the installed migrator;
    # the current release may require a later revision after installation.
    assert legacy['PRODUCTION_SCHEMA_VERSION'] == 129
    assert legacy['migrate'](engine, Base.metadata) == 129
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO postgres_backup_executions "
            "(id,kind,state,configuration_revision,started_at,finished_at,object_name,size_bytes,sha256) "
            "VALUES (:id,'update','SUCCEEDED',1,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'test.dump',12,:sha)"),
            {'id': 'a' * 32, 'sha': 'b' * 64})
        receipts = connection.execute(text(
            'SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')).all()
    assert legacy['migrate'](engine, Base.metadata) == 129
    with engine.connect() as connection:
        assert connection.execute(text(
            'SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')).all() == receipts
        assert connection.execute(text(
            'SELECT state,size_bytes,sha256 FROM postgres_backup_executions')).one() == ('SUCCEEDED', 12, 'b' * 64)
    # Upgrade and repeat startup with the candidate. The installed receipts
    # and the successful pre-migration backup must survive both operations.
    for _ in range(2):
        assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
        with engine.connect() as connection:
            upgraded = connection.execute(text(
                'SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')).all()
            assert upgraded[:len(receipts)] == receipts
            assert [r.version for r in upgraded[len(receipts):]] == list(range(130, PRODUCTION_SCHEMA_VERSION+1))
            assert connection.execute(text(
                'SELECT state,size_bytes,sha256 FROM postgres_backup_executions')).one() == ('SUCCEEDED', 12, 'b' * 64)
