"""Revision 138 installs only bounded applied scope membership replay."""
import re

import pytest
from sqlalchemy import create_engine, event, inspect, select, text

from app import console_flight_scope_waves as scope
from app import console_flight_run_waves as runs
from app import console_source_raw_epochs as raw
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


@pytest.mark.parametrize('module', [runs, scope])
def test_wave_catalog_batched_and_revalidated(database, module):
    with database.begin() as connection:
        module.metadata.create_all(connection)
        statements = []

        def count(_connection, _cursor, sql, *_args):
            statements.append(sql)

        event.listen(connection, 'before_cursor_execute', count)
        try:
            catalog = inspect(connection)
            tables = module.metadata.sorted_tables
            assert all(catalog.has_table(table.name) for table in tables)
            for table in tables:
                catalog = inspect(connection)
                assert catalog.has_table(table.name)
                catalog.get_columns(table.name)
                catalog.get_pk_constraint(table.name)
                catalog.get_indexes(table.name)
            separate = len(statements)
            statements.clear()
            assert module.preflight(connection)
            grouped = len(statements)
        finally:
            event.remove(connection, 'before_cursor_execute', count)
        print(module.__name__, database.dialect.name, separate, grouped)
        if database.dialect.name == 'postgresql':
            assert grouped < separate
        index = next(index for table in tables for index in table.indexes)
        index.drop(connection)
        with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
            module.preflight(connection)


def test_combined_flight_catalog_checks_only_installed_groups(database):
    from app import console_flight_backlog_totals as backlog, console_flight_catalog
    modules = (backlog, runs, scope)
    groups = [(m.metadata, m.STORAGE_ERROR) for m in modules]
    with database.begin() as connection:
        scope.metadata.create_all(connection)
        assert console_flight_catalog.check(connection, *groups) == (False, False, True)
        backlog.metadata.create_all(connection)
        runs.metadata.create_all(connection)
        statements = []

        def count(_connection, _cursor, sql, *_args):
            statements.append(sql)

        event.listen(connection, 'before_cursor_execute', count)
        try:
            assert all(m.preflight(connection) for m in modules)
            separate = len(statements)
            statements.clear()
            assert console_flight_catalog.check(connection, *groups) == (True, True, True)
            grouped = len(statements)
        finally:
            event.remove(connection, 'before_cursor_execute', count)
        print('joint catalog', database.dialect.name, separate, grouped)
        if database.dialect.name == 'postgresql':
            assert grouped < separate
            assert grouped <= 7
        next(i for t in backlog.metadata.sorted_tables for i in t.indexes).drop(connection)
        with pytest.raises(raw.Unavailable, match=backlog.STORAGE_ERROR):
            console_flight_catalog.check(connection, *groups)


def test_catalog_rechecks_shadowed_relations(pricing_postgres):
    with pricing_postgres.begin() as connection:
        scope.metadata.create_all(connection)
        assert scope.preflight(connection)
        with connection.begin_nested() as savepoint:
            connection.execute(text(f'CREATE TEMP VIEW {scope.waves.name} AS SELECT 1 AS wrong'))
            with pytest.raises(raw.Unavailable, match=scope.STORAGE_ERROR):
                scope.preflight(connection)
            savepoint.rollback()
        assert scope.preflight(connection)


def rollback_to_137(connection):
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version>=138'))
    for table in reversed(owners.metadata.sorted_tables):
        table.drop(connection)
    for table in reversed(scope.metadata.sorted_tables):
        table.drop(connection)


def test_v138_installs_empty_scope_index_and_metadata_replay(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        rollback_to_137(connection)
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9138, name='v138-preserved', status='RUNNING'))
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
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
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
