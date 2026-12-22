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


def test_postgres_dto_contract_batches_and_rechecks_each_transaction(pricing_postgres):
    from app import console_flight_private_dto_builds as builds
    from app import console_flight_private_dto_verifications as checks
    from app import console_source_raw_epochs as raw

    with pricing_postgres.begin() as connection:
        builds.install(connection)
        checks.install(connection)
    with pricing_postgres.begin() as connection:
        connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        statements = []
        event.listen(connection, 'before_cursor_execute',
                     lambda _c, _cur, sql, *_: statements.append(sql))
        for module in (builds, checks):
            statements.clear()
            assert module.preflight(connection, mandatory=True)
            assert len(statements) == 4
    for module, damage in (
            (builds, 'ALTER TABLE console_flight_dto_waves ADD COLUMN future_contract TEXT'),
            (builds, 'DROP INDEX ix_flight_dto_page_order'),
            (checks, 'DROP INDEX ix_flight_dto_verification_due')):
        with pricing_postgres.begin() as connection:
            savepoint = connection.begin_nested()
            connection.exec_driver_sql(damage)
            with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
                module.preflight(connection, mandatory=True)
            savepoint.rollback()
            assert module.preflight(connection, mandatory=True)


def test_postgres_read_only_contract_rejects_partial_or_reordered_index(pricing_postgres):
    from app import console_source_raw_epochs as raw
    with pricing_postgres.begin() as connection:
        publications.install(connection)
    with pricing_postgres.begin() as connection:
        connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        statements = []
        event.listen(connection, 'before_cursor_execute',
                     lambda _c, _cur, sql, *_: statements.append(sql))
        assert publications.preflight(connection, mandatory=True)
        assert len(statements) == 4
    for definition in ('(tenant_id,scope_generation,material_generation) WHERE scope_id>0',
                       '(tenant_id,material_generation,scope_generation)',
                       '(tenant_id,scope_generation) INCLUDE (material_generation)'):
        with pricing_postgres.begin() as connection:
            connection.exec_driver_sql('DROP INDEX ix_flight_private_publication_generation')
            connection.exec_driver_sql('CREATE INDEX ix_flight_private_publication_generation '
                'ON console_flight_private_publications '+definition)
            with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
                publications.preflight(connection, mandatory=True)


def rollback_to_141(connection):
    connection.execute(text(
        'DELETE FROM raijin_schema_revisions WHERE version>=142'))
    publications.pointers.drop(connection)


def test_v142_installs_empty_publication_storage_without_work(database):
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with database.begin() as connection:
        rollback_to_141(connection)
        connection.execute(main.MigrationProject.__table__.insert().values(
            id=9142, name='v142-preserved', status='RUNNING'))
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
    assert migrate(database, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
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
