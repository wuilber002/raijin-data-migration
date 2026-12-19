"""Revision 138 installs only bounded applied scope membership replay."""
import re

import pytest
from sqlalchemy import create_engine, event, inspect, select, text

from app import console_flight_scope_waves as scope
from app import console_flight_scope_builds as owners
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


def rollback_to_137(connection):
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version>=138'))
    for table in reversed(owners.metadata.sorted_tables):
        table.drop(connection)
    for table in reversed(scope.metadata.sorted_tables):
        table.drop(connection)


def test_v138_installs_empty_scope_index_and_metadata_replay(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION == 140
    with database.begin() as connection:
        rollback_to_137(connection)
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9138, name='v138-preserved', status='RUNNING'))
    statements = []
    def record(_connection, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
    event.listen(database, 'before_cursor_execute', record)
    try:
        assert migrate(database, main.Base.metadata) == 140
        assert migrate(database, main.Base.metadata) == 140
    finally:
        event.remove(database, 'before_cursor_execute', record)
    with database.connect() as connection:
        assert connection.execute(select(scope.waves).limit(1)).first() is None
        assert connection.execute(select(scope.sources).limit(1)).first() is None
        control = connection.execute(select(scope.controls)).mappings().one()
        assert control['done'] is False
        assert connection.scalar(select(main.MigrationProject.name).where(
            main.MigrationProject.id == 9138)) == 'v138-preserved'
        receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions '
            'WHERE version=138')).one()
        assert receipt == (MIGRATION_DESCRIPTIONS[138],
            migration_checksum(138, MIGRATION_DESCRIPTIONS[138]))
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
                             r'(?:objects|transfer_queue_items|tasks|waves|sources)\b', sql)
                   for sql in statements)


def test_v138_preserves_partial_storage_without_receipt(database):
    assert migrate(database, main.Base.metadata) == 140
    with database.begin() as connection:
        rollback_to_137(connection)
        scope.waves.create(connection)
    with pytest.raises(ProductionMigrationError,
                       match='Flight scope (?:storage|schema)'):
        migrate(database, main.Base.metadata)
    with database.connect() as connection:
        assert inspect(connection).has_table(scope.waves.name)
        assert not inspect(connection).has_table(scope.controls.name)
        assert connection.execute(text(
            'SELECT 1 FROM raijin_schema_revisions WHERE version=138')).first() is None
