from sqlalchemy import create_engine, text

from app import backup_config
from app.main import Base, Source
from app.production_migrations import PRODUCTION_SCHEMA_VERSION, ProductionMigrationError, migrate
import pytest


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
