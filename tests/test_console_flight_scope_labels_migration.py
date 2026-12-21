"""Revision 141 installs only empty frozen flight scope labels."""
import re

import pytest
from sqlalchemy import create_engine, event, inspect, select, text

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


def rollback_to_140(connection):
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version>=141'))
    publications.pointers.drop(connection)
    labels.labels.drop(connection)


def test_v141_installs_empty_scope_label_storage_without_work(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        rollback_to_140(connection)
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9141, name='v141-preserved', status='RUNNING'))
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
        assert labels.empty(connection)
        assert connection.scalar(select(main.MigrationProject.name).where(
            main.MigrationProject.id == 9141)) == 'v141-preserved'
        receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions '
            'WHERE version=141')).one()
        assert receipt == (MIGRATION_DESCRIPTIONS[141],
            migration_checksum(141, MIGRATION_DESCRIPTIONS[141]))
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
                             r'(?:objects|transfer_queue_items|tasks|waves|sources)\b', sql)
                   for sql in statements)


def test_v141_preserves_incompatible_storage_without_receipt(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    index = next(iter(labels.labels.indexes))
    with database.begin() as connection:
        rollback_to_140(connection)
        labels.labels.create(connection)
        index.drop(connection)
    with pytest.raises(ProductionMigrationError,
                       match='Flight scope label storage'):
        migrate(database, main.Base.metadata)
    with database.connect() as connection:
        assert inspect(connection).has_table(labels.labels.name)
        assert index.name not in {item['name'] for item in
                                  inspect(connection).get_indexes(
                                      labels.labels.name)}
        assert connection.execute(text(
            'SELECT 1 FROM raijin_schema_revisions WHERE version=141')).first() is None
