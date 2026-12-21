"""Revision 136 installs only bounded applied wave ownership replay."""
import re

import pytest
from sqlalchemy import create_engine, event, inspect, select, text

from app import console_flight_run_waves as run_waves
from app import console_flight_scope_builds as scope_builds
from app import console_flight_scope_waves as scope_waves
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


def rollback_to_135(connection):
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version>=138'))
    for metadata in (scope_builds.metadata, scope_waves.metadata):
        for table in reversed(metadata.sorted_tables):
            table.drop(connection)
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version=137'))
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version=136'))
    for table in reversed(run_waves.metadata.sorted_tables):
        table.drop(connection)


def test_v136_installs_empty_ownership_and_replays_only_wave_scalars(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        rollback_to_135(connection)
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9136, name='v136-preserved', status='RUNNING'))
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
        assert connection.execute(select(run_waves.rows).limit(1)).first() is None
        control = connection.execute(select(run_waves.controls)).mappings().one()
        assert control['done'] is False
        assert connection.scalar(select(main.MigrationProject.name).where(
            main.MigrationProject.id == 9136)) == 'v136-preserved'
        receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions '
            'WHERE version=136')).one()
        assert receipt == (MIGRATION_DESCRIPTIONS[136],
            migration_checksum(136, MIGRATION_DESCRIPTIONS[136]))
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
                             r'(?:objects|transfer_queue_items)\b', sql)
                   for sql in statements)


def test_v136_preserves_partial_storage_without_receipt(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        rollback_to_135(connection)
        run_waves.rows.create(connection)
    with pytest.raises(ProductionMigrationError,
                       match='Flight run ownership (?:storage|schema)'):
        migrate(database, main.Base.metadata)
    with database.connect() as connection:
        assert inspect(connection).has_table(run_waves.rows.name)
        assert not inspect(connection).has_table(run_waves.controls.name)
        assert connection.execute(text(
            'SELECT 1 FROM raijin_schema_revisions WHERE version=136')).first() is None
