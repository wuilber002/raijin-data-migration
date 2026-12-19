"""Revision 142 installs only empty protected private publication pointers."""
import re

import pytest
from sqlalchemy import create_engine, event, inspect, select, text

from app import console_flight_private_publications as publications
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


def rollback_to_141(connection):
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version>=142'))
    publications.pointers.drop(connection)


def test_v142_installs_empty_publication_storage_without_work(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION == 143
    with database.begin() as connection:
        rollback_to_141(connection)
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9142, name='v142-preserved', status='RUNNING'))
    statements = []
    def record(_connection, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
    event.listen(database, 'before_cursor_execute', record)
    try:
        assert migrate(database, main.Base.metadata) == 143
        assert migrate(database, main.Base.metadata) == 143
    finally:
        event.remove(database, 'before_cursor_execute', record)
    with database.connect() as connection:
        assert publications.empty(connection)
        assert connection.scalar(select(main.MigrationProject.name).where(
            main.MigrationProject.id == 9142)) == 'v142-preserved'
        receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions '
            'WHERE version=142')).one()
        assert receipt == (MIGRATION_DESCRIPTIONS[142],
            migration_checksum(142, MIGRATION_DESCRIPTIONS[142]))
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
                             r'(?:objects|transfer_queue_items|tasks|waves|sources)\b', sql)
                   for sql in statements)


def test_v142_preserves_incompatible_storage_without_receipt(database):
    assert migrate(database, main.Base.metadata) == 143
    index = next(iter(publications.pointers.indexes))
    with database.begin() as connection:
        rollback_to_141(connection)
        publications.pointers.create(connection)
        index.drop(connection)
    with pytest.raises(ProductionMigrationError,
                       match='Private flight publication storage'):
        migrate(database, main.Base.metadata)
    with database.connect() as connection:
        assert inspect(connection).has_table(publications.pointers.name)
        assert index.name not in {item['name'] for item in
                                  inspect(connection).get_indexes(
                                      publications.pointers.name)}
        assert connection.execute(text(
            'SELECT 1 FROM raijin_schema_revisions WHERE version=142')).first() is None
