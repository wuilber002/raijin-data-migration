"""Real pg_dump/pg_restore with an in-memory OCI transport; never production."""
import hashlib
import io
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace
import uuid

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from app.backup_oci_transfer import download_verified, upload_and_verify


def test_dump_remote_roundtrip_and_full_restore(tmp_path):
    raw = os.getenv('RAIJIN_TEST_POSTGRES_URL')
    container = os.getenv('RAIJIN_TEST_POSTGRES_CONTAINER')
    if not raw or not container: pytest.skip('Requires an isolated PostgreSQL container')
    url = make_url(raw)
    assert url.host in {'localhost', '127.0.0.1'} and url.database == 'maintenance_test'
    assert container.startswith('raijin-bkp-oci-test-') and all(c.isalnum() or c == '-' for c in container)
    suffix = uuid.uuid4().hex[:12]
    schema, restored_db = 'bkp_' + suffix, 'restore_' + suffix
    engine = create_engine(url)
    source_dump = tmp_path / 'source.dump'
    restored_dump = tmp_path / 'download.dump'
    remote = {}
    class Manager:
        def upload_file(self, namespace, bucket, name, path, **kwargs):
            remote['bytes'] = Path(path).read_bytes()
            remote['meta'] = kwargs['metadata']
            return SimpleNamespace(headers={'etag': 'test-object-v1'})
    class Client:
        def head_object(self, namespace, bucket, name):
            return SimpleNamespace(headers={'etag': 'test-object-v1',
                'opc-meta-raijin-sha256': remote['meta']['raijin-sha256'],
                'opc-meta-raijin-size': remote['meta']['raijin-size']})
        def get_object(self, namespace, bucket, name, **kwargs):
            assert kwargs['if_match'] == 'test-object-v1'
            return SimpleNamespace(data=SimpleNamespace(raw=io.BytesIO(remote['bytes']), close=lambda: None))
    try:
        with engine.begin() as connection:
            connection.execute(text(f'CREATE SCHEMA "{schema}"'))
            connection.execute(text(f'CREATE TABLE "{schema}".evidence (id integer primary key, value text)'))
            connection.execute(text(f"INSERT INTO \"{schema}\".evidence VALUES (1, 'verified')"))
        with source_dump.open('wb') as stream:
            subprocess.run(['podman','exec',container,'pg_dump','-U','maintenance','-d','maintenance_test',
                            '--format=custom'], stdout=stream, check=True)
        checksum = upload_and_verify(Client(), Manager(), 'ns', 'bucket', 'test', source_dump)
        assert checksum.sha256 == hashlib.sha256(source_dump.read_bytes()).hexdigest()
        download_verified(Client(), 'ns', 'bucket', 'test', restored_dump, minimum_free_bytes=0)
        subprocess.run(['podman','exec',container,'createdb','-U','maintenance',restored_db], check=True)
        with restored_dump.open('rb') as stream:
            subprocess.run(['podman','exec','-i',container,'pg_restore','-U','maintenance','-d',restored_db,
                            '--exit-on-error'], stdin=stream, check=True)
        result = subprocess.run(['podman','exec',container,'psql','-U','maintenance','-d',restored_db,
                                 '-Atqc',f'SELECT value FROM "{schema}".evidence'],
                                capture_output=True, text=True, check=True)
        assert result.stdout.strip() == 'verified'
    finally:
        with engine.begin() as connection:
            connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        engine.dispose()
        subprocess.run(['podman','exec',container,'dropdb','-U','maintenance','--if-exists',restored_db],
                       check=True, capture_output=True)
