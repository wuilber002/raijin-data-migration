"""Wave counter migration schedules bounded replay without scanning waves."""
import pytest
from datetime import datetime, timezone
from sqlalchemy import create_engine, event, select, text, update

import test_maintenance_http  # Initialise isolated application settings.
from app import main, aws_route_health, console_read_models as rm, console_read_facts as facts
from app.production_migrations import PRODUCTION_SCHEMA_VERSION, MIGRATION_DESCRIPTIONS, ProductionMigrationError, migrate, migration_checksum
from test_cost_pricing_reads_postgres import pricing_postgres

pytestmark = pytest.mark.skip(reason='Wave counter replay migration is deferred to UI async phase 2')


@pytest.mark.parametrize('backend',['sqlite','pricing_postgres'])
def test_wave_count_migration_rewinds_active_checkpoint_without_domain_scan(request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue(backend)
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        current=rm.state(connection);tenant=current['tenant_id']
        facts.prepare(connection,tenant,fresh=True)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(capture_enabled=True))
        connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.tenant_id==tenant,
            facts.checkpoint.c.entity_type=='waves').values(cursor_id=55,done=True))
        connection.execute(aws_route_health.observations.insert().values(
            region_id=987,service='S3',check_kind='TCP_TLS',fingerprint='a'*64,
            status='AVAILABLE',observed_at=datetime.now(timezone.utc),expires_at=datetime.now(timezone.utc)))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version=128'))
    statements=[]
    def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine,'before_cursor_execute',capture)
    assert not any('from waves' in sql or 'join waves' in sql for sql in statements)
    with engine.connect() as connection:
        assert connection.scalar(text('SELECT checksum FROM raijin_schema_revisions WHERE version=127')) == migration_checksum(127,MIGRATION_DESCRIPTIONS[127])
        assert connection.scalar(select(aws_route_health.observations.c.status).where(
            aws_route_health.observations.c.region_id==987)) == 'AVAILABLE'
        row=connection.execute(select(facts.checkpoint.c.cursor_id,facts.checkpoint.c.done).where(
            facts.checkpoint.c.tenant_id==tenant,facts.checkpoint.c.entity_type=='waves')).one()
        assert row.cursor_id==0 and row.done is False
    if backend=='sqlite':engine.dispose()


@pytest.mark.parametrize('backend',['sqlite','pricing_postgres'])
def test_wave_upgrade_rejects_altered_route_health_revision_without_replay(request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue(backend)
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(text("UPDATE raijin_schema_revisions SET checksum='invalid' WHERE version=127"))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version=128'))
    with pytest.raises(ProductionMigrationError,match='checksum mismatch'):
        migrate(engine,main.Base.metadata)
    with engine.connect() as connection:
        assert connection.scalar(text('SELECT count(*) FROM raijin_schema_revisions WHERE version=128'))==0
        assert connection.scalar(text('SELECT checksum FROM raijin_schema_revisions WHERE version=127'))=='invalid'
    if backend=='sqlite':engine.dispose()
