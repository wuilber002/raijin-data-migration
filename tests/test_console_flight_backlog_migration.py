"""Revision 135 installs only resumable numeric backlog aggregation."""
import re

import pytest
from sqlalchemy import create_engine, event, func, inspect, select, text

from app import console_flight_backlog_totals as backlog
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


def rollback_to_134(connection):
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
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version=135'))
    for table in reversed(backlog.metadata.sorted_tables):
        table.drop(connection)


def test_v135_installs_empty_totals_and_only_enrolls_metadata_replay(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        rollback_to_134(connection)
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9135, name='v135-preserved', status='RUNNING'))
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
        assert connection.scalar(select(func.count()).select_from(backlog.items)) == 0
        assert connection.scalar(select(func.count()).select_from(backlog.totals)) == 0
        replay = connection.execute(select(backlog.replays)).mappings().one()
        assert replay['cursor_id'] == 0 and replay['done'] is False
        assert connection.scalar(select(main.MigrationProject.name).where(
            main.MigrationProject.id == 9135)) == 'v135-preserved'
        receipt = connection.execute(text(
            'SELECT description,checksum FROM raijin_schema_revisions '
            'WHERE version=135')).one()
        assert receipt == (MIGRATION_DESCRIPTIONS[135],
            migration_checksum(135, MIGRATION_DESCRIPTIONS[135]))
    assert not any(re.search(r'\b(?:from|join|update|into)\s+'
                             r'(?:objects|transfer_queue_items)\b', sql)
                   for sql in statements)


def test_v135_preserves_partial_storage_without_receipt(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        rollback_to_134(connection)
        backlog.items.create(connection)
    with pytest.raises(ProductionMigrationError,
                       match='Flight backlog total (?:storage|schema)'):
        migrate(database, main.Base.metadata)
    with database.connect() as connection:
        assert inspect(connection).has_table(backlog.items.name)
        assert not inspect(connection).has_table(backlog.totals.name)
        assert connection.execute(text(
            'SELECT 1 FROM raijin_schema_revisions WHERE version=135')).first() is None
