"""Dedicated PostgreSQL, real maintenance and execution state, memory-only OCI."""
import hashlib
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from app import backup_config, backup_execution, maintenance
from app import backup_reuse_evidence as evidence, backup_reuse_wal as wal
from app.backup_integrity import BackupDigest
from test_backup_reuse_integrity import Client
from test_maintenance_postgres import postgres

pytestmark = pytest.mark.skipif(not os.getenv('RAIJIN_TEST_WALDUMP'), reason='Dedicated disposable PostgreSQL only')


def setup(engine):
    backup_config.metadata.create_all(engine)
    with engine.begin() as c:
        values = backup_config.validate(dict(region='sa-saopaulo-1', bucket='backup',
            automatic_prefix='daily', update_prefix='update', restore_prefix='restore',
            automatic_enabled=False, cron='0 1 * * *', timezone='UTC'),
            discovered_namespace='ns', discovered_tenancy='tenancy')
        backup_config.save(c, values, expected_revision=0, actor_id=1)
    window = maintenance.enter(engine, actor='test', reason='update', revision='a'*40)
    maintenance.mark(engine, 'UPDATING', execution_id=window['execution_id'])
    with engine.begin() as c:
        job = backup_execution.begin(c, 'update', update_request_id='b'*32)['execution']
    return dict(window_id=window['execution_id'], current='c'*40, target='a'*40,
                request='b'*32, execution=job['id'])


def finish(engine, args, digest):
    with engine.begin() as c:
        for state in ('UPLOADING','VERIFYING','VERIFIED','SUCCEEDED'):
            backup_execution.transition(c, args['execution'], state,
                digest=digest if state == 'VERIFIED' else None)
    maintenance.mark(engine, 'ERROR_PAUSED', execution_id=args['window_id'], update_result=dict(
        maintenance_id=args['window_id'], state='FAILED', request_id=args['request'],
        current_revision=args['current'], available_revision=args['target']))
    maintenance.mark(engine, 'UPDATING', execution_id=args['window_id'])
    return dict(args, request='d'*32)


@pytest.mark.parametrize("write", [
    "UPDATE runtime_settings SET deep_audit_queue_paused=true",
    "INSERT INTO console_auth_audit_events VALUES ('UPDATE_REQUESTED')",
])
def test_real_retry_boundaries(postgres, monkeypatch, write):
    args = setup(postgres)
    with postgres.begin() as c:
        c.execute(text("CREATE TABLE console_auth_audit_events (event_type TEXT)"))
    with postgres.connect() as writer:
        writer.execute(text("UPDATE runtime_settings SET deep_audit_queue_paused=true"))
        with pytest.raises(ValueError, match='concurrent writer'):
            evidence.capture(postgres, **args)
    receipt = evidence.capture(postgres, **args)
    binaries = Path(os.environ['RAIJIN_TEST_WALDUMP']).parent
    with postgres.connect() as connection:
        schema = connection.scalar(text('SELECT current_schema()'))
    assert schema.startswith('maintenance_test_')
    url = postgres.url._replace(drivername='postgresql', password=None)
    env = dict(os.environ, PGPASSWORD=postgres.url.password or '')
    dump = subprocess.check_output([binaries / 'pg_dump', '-Fc', '--schema', schema,
        '--dbname', url.render_as_string()], env=env, timeout=30)
    catalog = subprocess.check_output([binaries / 'pg_restore', '--list'], input=dump, timeout=30)
    assert f'TABLE DATA {schema} runtime_settings '.encode() in catalog
    digest = hashlib.sha256(dump).hexdigest()
    retry = finish(postgres, args, BackupDigest(len(dump), digest))
    client = Client(dump)
    client.head_object = lambda *_: SimpleNamespace(headers={
        'ETag': 'dump-version', 'opc-meta-raijin-sha256': digest, 'opc-meta-raijin-size': str(len(dump))})
    client.get_namespace = lambda: SimpleNamespace(data='ns')
    monkeypatch.setattr(evidence.backup_oci_identity, 'instance_client',
        lambda region: (SimpleNamespace(tenancy_id='tenancy'), client))
    end = evidence.verify_remote(postgres, receipt, **retry)
    monkeypatch.setenv('PGDATA', os.environ['RAIJIN_TEST_WALROOT'])
    command = [os.environ['RAIJIN_TEST_WALDUMP']]
    assert wal.verify(receipt['lsn'], end['lsn'], end['timeline'], end['allowed'], command=command)
    for bad in (args, dict(retry, target='1'*40), dict(retry, current='1'*40), dict(retry, window_id='1'*32)):
        with pytest.raises(ValueError):
            evidence.verify_remote(postgres, receipt, **bad)
    with postgres.begin() as c:
        c.execute(text(write))
    end = evidence.verify_remote(postgres, receipt, **retry)
    assert not wal.verify(receipt['lsn'], end['lsn'], end['timeline'], end['allowed'], command=command)
