from datetime import datetime, timezone
import io
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, select

from app import backup_config, backup_execution, backup_runtime, maintenance


def prepare():
    engine = create_engine('sqlite://')
    backup_config.metadata.create_all(engine)
    maintenance.metadata.create_all(engine)
    values = backup_config.validate(dict(region='sa-saopaulo-1', bucket='bucket', automatic_prefix='daily',
        update_prefix='update', restore_prefix='restore', automatic_enabled=True, cron='0 2 * * *', timezone='UTC'),
        discovered_namespace='ns', discovered_tenancy='tenancy')
    with engine.begin() as connection:
        backup_config.save(connection, values, expected_revision=0, actor_id=1,
                           now=datetime(2026, 1, 1, tzinfo=timezone.utc))
    return engine


def test_runtime_verifies_remote_content_and_never_removes_local(tmp_path):
    engine = prepare()
    identity = backup_runtime.start(engine, 'update')
    path = tmp_path / (identity + '.dump')
    path.write_bytes(b'valid backup')
    path.chmod(0o600)
    signer = SimpleNamespace(tenancy_id='tenancy')
    class Client:
        def __init__(self, *args, **kwargs): pass
        def get_namespace(self): return SimpleNamespace(data='ns')
        def get_object(self, *args, **kwargs):
            assert kwargs['if_match'] == 'etag'
            return SimpleNamespace(data=SimpleNamespace(raw=io.BytesIO(b'valid backup'), close=lambda: None))
    class Manager:
        def __init__(self, client, **kwargs): assert kwargs['allow_parallel_uploads'] is False
        def upload_file(self, *args, **kwargs): return SimpleNamespace(headers={'etag': 'etag'})
    digest = backup_runtime.upload(engine, identity, tmp_path, signer_factory=lambda: signer,
                                   client_factory=Client, manager_factory=Manager)
    assert digest.size == len(b'valid backup') and path.read_bytes() == b'valid backup'
    with engine.connect() as connection:
        row = connection.execute(select(backup_config.executions)).mappings().one()
        assert row['state'] == 'VERIFIED' and row['sha256'] == digest.sha256


def test_runtime_refuses_changed_tenancy_and_retains_file(tmp_path):
    engine = prepare()
    identity = backup_runtime.start(engine, 'update')
    path = tmp_path / (identity + '.dump')
    path.write_bytes(b'dump')
    path.chmod(0o600)
    class Client:
        def __init__(self, *args, **kwargs): pass
        def get_namespace(self): return SimpleNamespace(data='ns')
    with pytest.raises(ValueError, match='tenancy'):
        backup_runtime.upload(engine, identity, tmp_path,
            signer_factory=lambda: SimpleNamespace(tenancy_id='different'), client_factory=Client)
    assert path.read_bytes() == b'dump'
    with engine.connect() as connection:
        row = connection.execute(select(backup_config.executions)).mappings().one()
        assert row['state'] == 'FAILED'


def test_provider_evidence_is_bounded_and_does_not_include_exception_message(tmp_path):
    engine = prepare()
    identity = backup_runtime.start(engine, 'update')
    path = tmp_path / (identity + '.dump')
    path.write_bytes(b'dump'); path.chmod(0o600)
    class Error(Exception):
        code = 'NotAuthorizedOrNotFound'
        status = 404
        request_id = 'request-id/123'
    class Client:
        def __init__(self, *args, **kwargs): pass
        def get_namespace(self): raise Error('SECRET-not-for-logs')
    with pytest.raises(Error):
        backup_runtime.upload(engine, identity, tmp_path,
            signer_factory=lambda: SimpleNamespace(tenancy_id='tenancy'), client_factory=Client)
    with engine.connect() as connection:
        row = connection.execute(select(backup_config.executions)).mappings().one()
        assert row['provider_code'] == 'NotAuthorizedOrNotFound' and row['provider_status'] == 404
        assert row['provider_request_id'] == 'request-id/123'
        assert 'SECRET' not in str(dict(row))
