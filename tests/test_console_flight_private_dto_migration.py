"""Revision 132 installs only empty private DTO persistence."""
import re

import pytest
from sqlalchemy import create_engine, event, inspect, select, text

from app import console_flight_private_dto_builds as dto_builds
from app import console_flight_private_dto_verifications as dto_verifications
from app import console_flight_run_waves as run_waves
from app import main
from app.production_migrations import (MIGRATION_DESCRIPTIONS,
    PRODUCTION_SCHEMA_VERSION, ProductionMigrationError, migrate,
    migration_checksum)
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture(params=['sqlite', 'postgres'])
def database(request):
    engine = (create_engine('sqlite+pysqlite:///:memory:')
              if request.param == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    yield engine
    if request.param == 'sqlite':
        engine.dispose()


def test_v132_expands_131_empty_and_idempotent(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION == 136
    with database.begin() as connection:
        assert dto_builds.empty(connection)
        assert dto_verifications.empty(connection)
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version=136'))
        for table in reversed(run_waves.metadata.sorted_tables):
            table.drop(connection)
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version=135'))
        from app import console_flight_backlog_totals as backlog
        for table in reversed(backlog.metadata.sorted_tables):
            table.drop(connection)
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version=134'))
        dto_verifications.verifications.drop(connection)
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version=133'))
        for table in reversed(dto_builds.metadata.sorted_tables):
            table.drop(connection)
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version=132'))
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9132, name='v132-preserved', status='RUNNING'))
    statements = []
    def record(_connection, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
    event.listen(database, 'before_cursor_execute', record)
    try:
        assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(database, 'before_cursor_execute', record)
    with database.connect() as connection:
        assert dto_builds.empty(connection)
        assert dto_verifications.empty(connection)
        assert connection.scalar(select(main.MigrationProject.name).where(
            main.MigrationProject.id == 9132)) == 'v132-preserved'
        receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions '
            'WHERE version=132')).one()
        assert receipt == (MIGRATION_DESCRIPTIONS[132],
            migration_checksum(132, MIGRATION_DESCRIPTIONS[132]))
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
                             r'(?:objects|tasks|waves|sources|restore_attempts)\b', sql)
                   for sql in statements)


def test_v132_preserves_partial_storage_without_receipt(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    missing = dto_builds.metadata.sorted_tables[-1]
    with database.begin() as connection:
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version=136'))
        for table in reversed(run_waves.metadata.sorted_tables):
            table.drop(connection)
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version=135'))
        from app import console_flight_backlog_totals as backlog
        for table in reversed(backlog.metadata.sorted_tables):
            table.drop(connection)
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version=134'))
        dto_verifications.verifications.drop(connection)
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version=133'))
        missing.drop(connection)
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version=132'))
    with pytest.raises(ProductionMigrationError,
                       match='Private flight DTO schema is absent or incompatible'):
        migrate(database, main.Base.metadata)
    with database.connect() as connection:
        assert not inspect(connection).has_table(missing.name)
        assert connection.execute(text(
            'SELECT 1 FROM raijin_schema_revisions WHERE version=132')).first() is None
