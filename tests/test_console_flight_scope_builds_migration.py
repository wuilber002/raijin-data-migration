"""Revision 139 installs only empty exact scope-owner storage."""
import re

import pytest
from sqlalchemy import create_engine, event, inspect, select, text

from app import console_flight_scope_builds as owners
from app import console_flight_private_comparisons as comparisons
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


def rollback_to_138(connection):
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version>=139'))
    comparisons.receipts.drop(connection)
    for table in reversed(owners.metadata.sorted_tables):
        table.drop(connection)


def test_v139_installs_empty_scope_owner_without_work(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        rollback_to_138(connection)
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9139, name='v139-preserved', status='RUNNING'))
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
        assert owners.empty(connection)
        assert connection.scalar(select(main.MigrationProject.name).where(
            main.MigrationProject.id == 9139)) == 'v139-preserved'
        receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions '
            'WHERE version=139')).one()
        assert receipt == (MIGRATION_DESCRIPTIONS[139],
            migration_checksum(139, MIGRATION_DESCRIPTIONS[139]))
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
                             r'(?:objects|transfer_queue_items|tasks|waves|sources)\b', sql)
                   for sql in statements)


def test_v139_preserves_partial_owner_storage_without_receipt(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        rollback_to_138(connection)
        owners.heads.create(connection)
    with pytest.raises(ProductionMigrationError,
                       match='Flight scope owner storage'):
        migrate(database, main.Base.metadata)
    with database.connect() as connection:
        assert inspect(connection).has_table(owners.heads.name)
        assert not inspect(connection).has_table(owners.builds.name)
        assert connection.execute(text(
            'SELECT 1 FROM raijin_schema_revisions WHERE version=139')).first() is None
