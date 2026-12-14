"""PostgreSQL-only admission and configuration concurrency checks."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import os
import threading
import uuid

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from app import backup_config, backup_execution, maintenance


@pytest.fixture
def pg():
    raw = os.getenv('RAIJIN_TEST_POSTGRES_URL')
    if not raw: pytest.skip('Requires isolated PostgreSQL test database')
    url = make_url(raw)
    assert url.host in {'localhost', '127.0.0.1'} and url.database == 'maintenance_test'
    schema = 'backup_test_' + uuid.uuid4().hex[:16]
    admin = create_engine(url)
    with admin.begin() as connection:
        connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
    engine = create_engine(url, connect_args={'options': f'-c search_path={schema}'})
    try:
        with engine.begin() as connection:
            maintenance.metadata.create_all(connection)
            backup_config.install(connection)
            values = backup_config.validate(dict(region='sa-saopaulo-1', bucket='backups',
                automatic_prefix='daily', update_prefix='update', restore_prefix='restore',
                automatic_enabled=True, cron='0 1 * * *', timezone='UTC'),
                discovered_namespace='namespace', discovered_tenancy='tenancy')
            backup_config.save(connection, values, expected_revision=0, actor_id=1,
                               now=datetime(2026, 1, 1, tzinfo=timezone.utc))
        yield engine, values
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


def test_postgresql_serializes_competing_reservations_and_config_changes(pg):
    engine, values = pg
    when = datetime(2026, 1, 2, tzinfo=timezone.utc)
    def reserve(_):
        try:
            with engine.begin() as connection:
                return backup_execution.begin(connection, 'daily', now=when)
        except backup_execution.Unavailable as error:
            assert str(error) == 'BACKUP_ALREADY_RUNNING'
            return None
    with ThreadPoolExecutor(max_workers=2) as pool:
        result = list(pool.map(reserve, range(2)))
    assert len([value for value in result if value]) == 1
    with engine.begin() as connection:
        assert backup_config.preflight(connection, mandatory=True)
        with pytest.raises(backup_config.ConfigurationConflict):
            backup_config.save(connection, values, expected_revision=1, actor_id=1, now=when)


def test_daily_admission_fences_maintenance_and_leaves_durable_operation(pg):
    engine, _ = pg
    admitted = threading.Event()
    allow_commit = threading.Event()
    barrier_acquired = threading.Event()

    def start_backup():
        with engine.begin() as connection:
            job = backup_execution.begin(connection, 'daily', now=datetime(2026, 1, 2, tzinfo=timezone.utc))
            admitted.set()
            assert allow_commit.wait(10)
            return job['execution']['id']

    def enter_barrier():
        assert admitted.wait(10)
        with engine.begin() as connection:
            maintenance.locked_control(connection)
            barrier_acquired.set()
            return connection.execute(maintenance.operations.select()).mappings().all()

    with ThreadPoolExecutor(max_workers=2) as pool:
        backup = pool.submit(start_backup)
        barrier = pool.submit(enter_barrier)
        assert admitted.wait(10)
        try:
            assert not barrier_acquired.wait(0.25)
        finally:
            allow_commit.set()
        job_id = backup.result(timeout=10)
        operations = barrier.result(timeout=10)
    assert len(operations) == 1
    assert operations[0]['id'] == job_id
    assert operations[0]['component'] == 'postgres-backup'
