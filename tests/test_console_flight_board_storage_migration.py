"""Revision 130 installs only empty, disabled private timeline storage."""
import re

import pytest
from sqlalchemy import create_engine, event, inspect, select, text

from app import console_flight_board_control as control
from app import console_flight_board_storage as storage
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


def test_v130_upgrades_from_129_empty_disabled_and_idempotent(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION == 138
    with database.begin() as connection:
        history = list(connection.execute(text(
            'SELECT version,description,checksum FROM raijin_schema_revisions '
            'WHERE version<130 ORDER BY version')))
        storage.preflight(connection, mandatory=True)
        assert storage.empty(connection)
        assert control.get(connection)['mode'] == 'DISABLED'
        # Recreate the exact 129 state without touching operational rows.
        control.metadata.drop_all(connection)
        for metadata in reversed((
                storage.requests.metadata, storage.composition.metadata,
                storage.task_verify.metadata, storage.tasks.metadata,
                storage.attempt_verify.metadata, storage.attempts.metadata,
                storage.objects.metadata)):
            metadata.drop_all(connection)
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version>=130'))
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9130, name='v130-preserved', status='RUNNING'))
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
        assert list(connection.execute(text(
            'SELECT version,description,checksum FROM raijin_schema_revisions '
            'WHERE version<130 ORDER BY version'))) == history
        assert connection.scalar(select(main.MigrationProject.name).where(
            main.MigrationProject.id == 9130)) == 'v130-preserved'
        assert storage.empty(connection)
        receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions '
            'WHERE version=130')).one()
        assert receipt == (MIGRATION_DESCRIPTIONS[130],
            migration_checksum(130, MIGRATION_DESCRIPTIONS[130]))
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
                             r'(?:objects|tasks|waves|sources|restore_attempts)\b', sql)
                   for sql in statements)


def test_v130_preserves_partial_schema_and_does_not_record_receipt(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        storage.TABLES[-1].drop(connection)
        connection.execute(text(
            'DELETE FROM raijin_schema_revisions WHERE version>=130'))
    with pytest.raises(ProductionMigrationError,
                       match='Private timeline storage is partial'):
        migrate(database, main.Base.metadata)
    with database.connect() as connection:
        assert not inspect(connection).has_table(storage.TABLES[-1].name)
        assert connection.execute(text(
            'SELECT 1 FROM raijin_schema_revisions WHERE version=130')).first() is None
