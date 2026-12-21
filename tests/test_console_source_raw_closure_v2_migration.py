"""Revision 143 installs an empty native task/attempt closure namespace."""
import re

import pytest
from sqlalchemy import create_engine, event, inspect, text

from app import console_source_raw_closure as closure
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


def rollback_to_142(connection):
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version>=143'))
    closure.metadata.drop_all(connection)


def test_v143_installs_empty_v2_namespace_without_touching_operational_rows(
        database):
    assert migrate(database, main.Base.metadata) == (
        PRODUCTION_SCHEMA_VERSION)
    with database.begin() as connection:
        rollback_to_142(connection)
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9143, name='v143-preserved', status='RUNNING'))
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
        assert closure.preflight(connection, mandatory=True)
        assert closure.empty(connection)
        assert connection.scalar(text(
            'SELECT name FROM migration_projects WHERE id=9143')) == (
                'v143-preserved')
        receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions '
            'WHERE version=143')).one()
        assert receipt == (MIGRATION_DESCRIPTIONS[143],
            migration_checksum(143, MIGRATION_DESCRIPTIONS[143]))
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
        r'(?:objects|transfer_queue_items|tasks|restore_attempts|waves|sources)\b',
        sql) for sql in statements)


def test_v143_preserves_partial_namespace_without_receipt(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        rollback_to_142(connection)
        closure.jobs.create(connection)
    with pytest.raises(ProductionMigrationError,
                       match='Raw closure v2 storage'):
        migrate(database, main.Base.metadata)
    with database.connect() as connection:
        assert inspect(connection).has_table(closure.jobs.name)
        assert not inspect(connection).has_table(closure.members.name)
        assert connection.execute(text(
            'SELECT 1 FROM raijin_schema_revisions WHERE version=143'
        )).first() is None
