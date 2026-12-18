from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, select

from app import backup_config, backup_execution, maintenance
from app.backup_integrity import BackupDigest


def setup_config(enabled=True):
    engine = create_engine('sqlite://')
    backup_config.metadata.create_all(engine)
    maintenance.metadata.create_all(engine)
    now = datetime(2026, 12, 14, 0, 0, tzinfo=timezone.utc)
    payload = dict(region='sa-saopaulo-1', bucket='backup', automatic_prefix='daily', update_prefix='update', restore_prefix='restore',
                   automatic_enabled=enabled, cron='0 1 * * *', timezone='UTC')
    values = backup_config.validate(payload, discovered_namespace='ns', discovered_tenancy='tenancy')
    with engine.begin() as connection:
        backup_config.save(connection, values, expected_revision=0, actor_id=1, now=now)
    return engine, now, values


def test_scheduled_execution_is_coalesced_and_blocks_config_change():
    engine, now, values = setup_config()
    with engine.begin() as connection:
        assert backup_execution.begin(connection, 'daily', now=now) is None
        work = backup_execution.begin(connection, 'daily', now=now + timedelta(days=3, hours=2))
        assert work['execution']['scheduled_for'] == now + timedelta(hours=1)
        assert backup_config.get(connection)['next_due_at'].day == 18
        with pytest.raises(backup_config.ConfigurationConflict):
            backup_config.save(connection, values, expected_revision=1, actor_id=1, now=now)
        with pytest.raises(backup_execution.Unavailable, match='BACKUP_ALREADY_RUNNING'):
            backup_execution.begin(connection, 'update', now=now)
        job = work['execution']['id']
        assert connection.execute(select(maintenance.operations.c.id)).scalar_one() == job
        backup_execution.transition(connection, job, 'UPLOADING')
        backup_execution.transition(connection, job, 'VERIFYING')
        backup_execution.transition(connection, job, 'VERIFIED', digest=BackupDigest(1, 'a' * 64))
        backup_execution.transition(connection, job, 'SUCCEEDED')
        assert connection.execute(select(maintenance.operations.c.id)).scalar_one_or_none() is None
        assert connection.execute(select(backup_config.executions.c.state)).scalar_one() == 'SUCCEEDED'
        assert backup_config.save(connection, values, expected_revision=1, actor_id=1, now=now)['revision'] == 2


def test_disabled_schedule_does_not_disable_mandatory_update():
    engine, now, _ = setup_config(False)
    with engine.begin() as connection:
        assert backup_execution.begin(connection, 'daily', now=now + timedelta(days=1)) is None
        work = backup_execution.begin(connection, 'update', now=now)
        with pytest.raises(backup_execution.Unavailable, match='INVALID_TRANSITION'):
            backup_execution.transition(connection, work['execution']['id'], 'SUCCEEDED', digest=BackupDigest(1, 'a' * 64))


def test_crc_backup_can_succeed_without_fabricating_sha256():
    engine,now,_=setup_config(False)
    with engine.begin() as connection:
        job=backup_execution.begin(connection,'update',now=now)['execution']['id']
        backup_execution.transition(connection,job,'UPLOADING')
        backup_execution.transition(connection,job,'VERIFYING')
        for bad in (BackupDigest(9,crc32c='invalid'), BackupDigest(9,sha256='a'*64,crc32c='4waSgw=='), BackupDigest(9)):
            with pytest.raises(backup_execution.Unavailable,match='INVALID_DIGEST'):
                backup_execution.transition(connection,job,'VERIFIED',digest=bad)
        backup_execution.transition(connection,job,'VERIFIED',digest=BackupDigest(9,crc32c='4waSgw=='))
        backup_execution.transition(connection,job,'SUCCEEDED')
        row=connection.execute(select(backup_config.executions)).mappings().one()
        assert row['state']=='SUCCEEDED' and row['sha256'] is None and row['crc32c']=='4waSgw=='


def test_update_backup_accepts_only_correlated_update_identity():
    engine,now,_=setup_config(False)
    with engine.begin() as connection:
        with pytest.raises(backup_execution.Unavailable,match='INVALID_REQUEST'):
            backup_execution.begin(connection,'update',now=now,update_request_id='invalid')
        with pytest.raises(backup_execution.Unavailable,match='INVALID_REQUEST'):
            backup_execution.begin(connection,'restore',now=now,update_request_id='a'*32)
        work=backup_execution.begin(connection,'update',now=now,update_request_id='a'*32)
        assert work['execution']['request_id']=='a'*32


def test_failed_daily_releases_maintenance_operation():
    engine, now, _ = setup_config()
    with engine.begin() as connection:
        job = backup_execution.begin(connection, 'daily', now=now + timedelta(days=1))['execution']['id']
        assert connection.execute(select(maintenance.operations.c.id)).scalar_one() == job
        backup_execution.transition(connection, job, 'FAILED', error_code='INTERRUPTED')
        assert connection.execute(select(maintenance.operations.c.id)).scalar_one_or_none() is None


def test_daily_is_not_admitted_during_maintenance_but_update_is():
    engine, now, _ = setup_config()
    with engine.begin() as connection:
        maintenance.locked_control(connection)
        connection.execute(maintenance.control.update().where(maintenance.control.c.id == 1).values(active=True))
        assert backup_execution.begin(connection, 'daily', now=now + timedelta(days=1)) is None
        assert backup_execution.begin(connection, 'update', now=now)['execution']['kind'] == 'update'


def test_manual_request_is_idempotent_and_allowed_with_schedule_disabled():
    engine, now, values = setup_config(False)
    identity = 'a' * 32
    with engine.begin() as connection:
        first = backup_execution.request_manual(connection, identity, now=now)
        assert first['state'] == 'PENDING'
        assert backup_execution.request_manual(connection, identity, now=now) == first
        with pytest.raises(backup_config.ConfigurationConflict):
            backup_config.save(connection, values, expected_revision=1, actor_id=1, now=now)
        work = backup_execution.begin(connection, 'daily', now=now)
        assert work['execution']['request_id'] == identity
        assert backup_execution.request_manual(connection, identity, now=now)['execution_id'] == work['execution']['id']
        with pytest.raises(backup_execution.Unavailable, match='BACKUP_ALREADY_RUNNING'):
            backup_execution.request_manual(connection, 'b' * 32, now=now)
