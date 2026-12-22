"""Do not adopt an unreceipted capacity family during schema migration."""
import pytest
from sqlalchemy import create_engine, event, select, text

from app import main, console_flight_capacity_builds as builds
from app.production_migrations import migrate, ProductionMigrationError
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend', ['sqlite', 'pricing_postgres'])
def test_v145_does_not_adopt_unreceipted_capacity_tables(request, backend):
    engine = create_engine('sqlite://') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, main.Base.metadata)
    with engine.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version >= 146'))
        connection.execute(builds.copies.insert().values(
            tenant_id='preserved', generation='g', entity_type='source', entity_id=1,
            protocol=1, present=True))
        before = list(connection.execute(select(builds.copies)))
        receipts = list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
    statements = []
    def record(_connection, _cursor, sql, *_args):
        statements.append(sql.lower().lstrip())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        with pytest.raises(ProductionMigrationError, match='Frozen capacity schema'):
            migrate(engine, main.Base.metadata)
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    assert not any(sql.startswith(('create ', 'alter ', 'drop ', 'insert ', 'update ', 'delete '))
                   for sql in statements)
    with engine.connect() as connection:
        assert list(connection.execute(select(builds.copies))) == before
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version'))) == receipts
