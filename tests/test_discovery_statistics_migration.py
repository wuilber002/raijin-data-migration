"""Revision109 is additive metadata only, with immutable preflight receipts."""
import pytest
from sqlalchemy import create_engine, event, select, text

from app import discovery_statistics as statistics, main
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION, ProductionMigrationError
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v109_adds_empty_receipts_without_reading_inventory_or_rewriting_history(backend, request):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, main.Base.metadata)
    with engine.begin() as connection:
        statistics.receipts.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=109'))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    statements = []
    def capture(_c, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<109 ORDER BY version'))) == history
        assert connection.execute(select(statistics.receipts)).first() is None
    assert not any('from objects' in sql or 'join objects' in sql or 'update sources' in sql
                   or 'insert into discovery_inventory_statistics' in sql for sql in statements)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v109_missing_receipted_family_is_rejected_before_ddl(backend, request):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, main.Base.metadata)
    with engine.begin() as connection:
        statistics.receipts.drop(connection)
    statements = []
    def capture(_c, _cursor, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        with pytest.raises(ProductionMigrationError, match='statistics'):
            migrate(engine, main.Base.metadata)
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert not any(sql.lstrip().startswith(('create ', 'alter ', 'drop ')) for sql in statements)
