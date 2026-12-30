"""Expected side effects when a historical upgrade also crosses revision 152."""
import pytest
from sqlalchemy import create_engine, select

from app import console_read_models as rm


def later_console_maintenance(sql):
    """Only derived DTO invalidation and cleanup cursor remapping on later upgrades."""
    return sql in {
        'delete from console_flight_dto_' + suffix
        for suffix in ('builds', 'pages', 'verifications', 'waves')
    } or sql.startswith('update console_generation_cleanup set table_index=case when (console_generation_cleanup.table_index >=')


@pytest.fixture(params=['sqlite','postgresql'])
def database(request):
    """Start with receipts but no current-generation producer activity."""
    from app import main, production_migrations
    engine = (create_engine('sqlite+pysqlite:///:memory:') if request.param == 'sqlite'
              else request.getfixturevalue('pricing_postgres'))
    try:
        production_migrations.migrate(engine, main.Base.metadata)
        yield engine
    finally:
        if request.param == 'sqlite':
            engine.dispose()


def assert_queue_republication(connection, tables, before):
    owner = rm.state(connection)
    assert owner['capture_enabled']
    for table in tables:
        original = [dict(row._mapping) for row in before[table.name]]
        actual = list(connection.execute(select(table)).mappings())
        if table is rm.facts.panel_jobs:
            assert not original
            job, = actual
            assert (job['tenant_id'], job['family'], job['scope_id'], job['requested_version'],
                    job['attempts'], job['error_code']) == (
                owner['tenant_id'], 'transfer-queue', 0, owner['version'], 0, None)
            assert job['queued_at'] == job['due_at']
            continue
        if table is rm.facts.panel_bootstrap:
            for row in original:
                if row['tenant_id'] == owner['tenant_id']:
                    row.update(project_cursor=0, projects_done=False, wave_cursor=0, waves_done=False)
        assert actual == original, table.name
