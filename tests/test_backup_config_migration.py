from sqlalchemy import create_engine, text

from app import backup_config
from app.main import Base, Source
from app.production_migrations import PRODUCTION_SCHEMA_VERSION, ProductionMigrationError, migrate
import pytest
from test_cost_pricing_reads_postgres import pricing_postgres


def test_revision_126_installs_empty_configuration_and_preserves_sources():
    engine = create_engine('sqlite://')
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(Source.__table__.insert().values(
            id=9191, name='preserved', s3_bucket='bucket', aws_region='us-east-1', destination_bucket='dest'))
        backup_config.executions.drop(connection)
        backup_config.configuration.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=126'))
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        assert backup_config.preflight(connection, mandatory=True)
        assert backup_config.get(connection) is None
        assert connection.execute(text('SELECT name FROM sources WHERE id=9191')).scalar_one() == 'preserved'
        connection.execute(text('ALTER TABLE postgres_backup_configuration ADD COLUMN unexpected TEXT'))
    with pytest.raises(ProductionMigrationError, match='Backup configuration schema'):
        migrate(engine, Base.metadata)


@pytest.mark.parametrize('backend', ['sqlite','pricing_postgres'])
def test_crc_revision_preserves_legacy_success_and_previous_receipts(request, backend):
    engine = create_engine('sqlite://') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO postgres_backup_executions "
            "(id,kind,state,configuration_revision,started_at,finished_at,object_name,size_bytes,sha256) "
            "VALUES (:id,'update','SUCCEEDED',1,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,'old.dump',12,:sha)"),
            {'id':'a'*32,'sha':'b'*64})
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version=130'))
        connection.execute(text('ALTER TABLE postgres_backup_executions DROP COLUMN crc32c'))
        receipts = connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')).all()
    assert migrate(engine, Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.connect() as connection:
        assert connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<=129 ORDER BY version')).all() == receipts
        row = connection.execute(text('SELECT state,size_bytes,sha256,crc32c FROM postgres_backup_executions')).one()
        assert tuple(row) == ('SUCCEEDED',12,'b'*64,None)


def test_unreceipted_crc_column_is_not_adopted_or_repaired():
    engine=create_engine('sqlite://')
    migrate(engine,Base.metadata)
    with engine.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version=130'))
        before=connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')).all()
    with pytest.raises(ProductionMigrationError,match='Backup configuration schema'):
        migrate(engine,Base.metadata)
    with engine.connect() as connection:
        assert connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')).all()==before
        assert 'crc32c' in {row[1] for row in connection.execute(text('PRAGMA table_info(postgres_backup_executions)'))}


def test_receipted_crc_column_missing_is_not_silently_recreated():
    engine=create_engine('sqlite://')
    migrate(engine,Base.metadata)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE postgres_backup_executions DROP COLUMN crc32c'))
        before=connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')).all()
    with pytest.raises(ProductionMigrationError,match='Backup configuration schema'):
        migrate(engine,Base.metadata)
    with engine.connect() as connection:
        assert connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')).all()==before
        assert 'crc32c' not in {row[1] for row in connection.execute(text('PRAGMA table_info(postgres_backup_executions)'))}
