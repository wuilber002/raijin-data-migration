"""Revision 140 installs only empty private comparison receipts."""
import re

import pytest
from sqlalchemy import create_engine, event, inspect, select, text

from app import console_flight_private_comparisons as comparisons
from app import console_flight_scope_labels as labels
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


def rollback_to_139(connection):
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version>=140'))
    publications.pointers.drop(connection)
    labels.labels.drop(connection)
    comparisons.receipts.drop(connection)


def test_v140_installs_empty_comparison_storage_without_work(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        rollback_to_139(connection)
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9140, name='v140-preserved', status='RUNNING'))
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
        assert comparisons.empty(connection)
        assert connection.scalar(select(main.MigrationProject.name).where(
            main.MigrationProject.id == 9140)) == 'v140-preserved'
        receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions '
            'WHERE version=140')).one()
        assert receipt == (MIGRATION_DESCRIPTIONS[140],
            migration_checksum(140, MIGRATION_DESCRIPTIONS[140]))
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
                             r'(?:objects|transfer_queue_items|tasks|waves|sources)\b', sql)
                   for sql in statements)


def test_v140_preserves_incompatible_storage_without_receipt(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    index = next(index for index in comparisons.receipts.indexes
                 if index.name == 'ix_flight_private_comparison_scope')
    with database.begin() as connection:
        rollback_to_139(connection)
        comparisons.receipts.create(connection)
        index.drop(connection)
    with pytest.raises(ProductionMigrationError,
                       match='Private flight comparison storage'):
        migrate(database, main.Base.metadata)
    with database.connect() as connection:
        assert inspect(connection).has_table(comparisons.receipts.name)
        assert index.name not in {item['name'] for item in
                                  inspect(connection).get_indexes(
                                      comparisons.receipts.name)}
        assert connection.execute(text(
            'SELECT 1 FROM raijin_schema_revisions WHERE version=140')).first() is None
