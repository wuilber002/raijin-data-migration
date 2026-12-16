import pytest
from sqlalchemy import MetaData, create_engine, inspect, text
from app import aws_permission_jobs as jobs, production_migrations as migrations


def test_upgrade_from_127_installs_empty_probe_journal_and_preserves_data():
    engine = create_engine('sqlite://')
    assert migrations.migrate(engine, MetaData()) == migrations.PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE probe_upgrade_sentinel (id INTEGER PRIMARY KEY)'))
        connection.execute(text('INSERT INTO probe_upgrade_sentinel VALUES (42)'))
        jobs.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 128'))
    assert migrations.migrate(engine, MetaData()) == migrations.PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.scalar(text('SELECT id FROM probe_upgrade_sentinel')) == 42
        assert connection.scalar(text('SELECT count(*) FROM aws_permission_probe_jobs')) == 0
    assert inspect(engine).has_table('aws_permission_probe_batch_items')


def test_missing_probe_schema_fails_closed_at_current_revision():
    engine = create_engine('sqlite://')
    migrations.migrate(engine, MetaData())
    with engine.begin() as connection:
        jobs.batch_items.drop(connection)
    with pytest.raises(migrations.ProductionMigrationError, match='permission probe schema'):
        migrations.migrate(engine, MetaData())
