"""Private wave counters fail closed until replay and inputs are covered."""
import pytest
from sqlalchemy import delete, event, insert, select, text, update

import test_maintenance_http
from app import main, console_project_wave_counts as counts, console_read_models as rm, console_read_panels as panels, console_read_facts as facts
from app.production_migrations import MIGRATION_DESCRIPTIONS, migrate, migration_checksum
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres, pricing_postgres

pytestmark = pytest.mark.skip(reason='Private wave counter capture is deferred to UI async phase 2')


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_private_counts_require_migration_coverage_and_no_pending_inputs(request,backend):
    engine,factory,_project,source=request.getfixturevalue(backend)
    with factory.begin() as session:
        other=main.Source(name='counter-unrelated',s3_bucket='other',aws_region='us-east-1',destination_bucket='other')
        session.add(other);session.flush();other_id=other.id
        session.add_all([main.Wave(source_id=source,name='state-a',status='DRAFT',max_bytes=1,restore_days=3,restore_tier='BULK'),
                         main.Wave(source_id=source,name='state-b',status='RESTORING',max_bytes=1,restore_days=3,restore_tier='BULK')])
    settle(engine)
    with factory() as session:
        expected=dict(session.execute(select(main.Wave.status,main.func.count(main.Wave.id))
            .where(main.Wave.source_id==source).group_by(main.Wave.status)).all())
    with engine.begin() as connection:
        tenant=rm.state(connection)['tenant_id']
        with panels.building(connection,tenant) as view:
            with pytest.raises(rm.ProjectionUnavailable):counts.read(view,[source])
        connection.execute(text('CREATE TABLE IF NOT EXISTS raijin_schema_revisions (version INTEGER PRIMARY KEY, checksum TEXT)'))
        connection.execute(text('INSERT INTO raijin_schema_revisions(version,checksum) VALUES (128,:checksum)'),
            {'checksum':migration_checksum(128,MIGRATION_DESCRIPTIONS[128])})
        statements=[]
        def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',capture)
        try:
            with panels.building(connection,tenant) as view:
                assert counts.read(view,[source])==expected
                with pytest.raises(ValueError):counts.read(view,[source,source])
                with pytest.raises(rm.ProjectionUnavailable):counts.read(view,[999999])
        finally:
            event.remove(connection,'before_cursor_execute',capture)
        assert not any('from waves' in sql or 'join waves' in sql for sql in statements)
        connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.tenant_id==tenant,
            facts.checkpoint.c.entity_type=='waves').values(done=False))
        with panels.building(connection,tenant) as view:
            with pytest.raises(rm.ProjectionUnavailable):counts.read(view,[source])
        connection.execute(update(facts.checkpoint).where(facts.checkpoint.c.tenant_id==tenant,
            facts.checkpoint.c.entity_type=='waves').values(done=True))
        connection.execute(insert(rm.cells).values(tenant_id=tenant,scope_type='global',scope_id=0,
            dimension=counts.INVALID,metrics_json='{"objects":1}'))
        with panels.building(connection,tenant) as view:
            with pytest.raises(rm.ProjectionUnavailable):counts.read(view,[source])
        connection.execute(delete(rm.cells).where(rm.cells.c.tenant_id==tenant,rm.cells.c.dimension==counts.INVALID))
        connection.execute(insert(rm.cells).values(tenant_id=tenant,scope_type='source',scope_id=source,
            dimension=counts.INVALID,metrics_json='{"objects":1}'))
        with panels.building(connection,tenant) as view:
            with pytest.raises(rm.ProjectionUnavailable):counts.read(view,[source])
            assert counts.read(view,[other_id])=={}
        connection.execute(delete(rm.cells).where(rm.cells.c.tenant_id==tenant,rm.cells.c.dimension==counts.INVALID))
        key=(rm.cells.c.tenant_id==tenant,rm.cells.c.scope_type=='source',rm.cells.c.scope_id==source,
             rm.cells.c.dimension==counts.PREFIX+'DRAFT')
        original=connection.scalar(select(rm.cells.c.metrics_json).where(*key))
        connection.execute(update(rm.cells).where(*key).values(metrics_json='{"objects":1,"objects":2}'))
        with panels.building(connection,tenant) as view:
            with pytest.raises(rm.ProjectionUnavailable):counts.read(view,[source])
        connection.execute(update(rm.cells).where(*key).values(metrics_json=original))
        connection.execute(insert(rm.changes).values(tenant_id=tenant,entity_type='waves',entity_id=999999,
            bootstrap=False,queued_at=rm.now(),changed_at=rm.now(),source_id=source))
        with panels.building(connection,tenant) as view:
            with pytest.raises(rm.ProjectionUnavailable):counts.read(view,[source])


def test_postgres_committed_wave_change_invalidates_concurrent_private_read(pipeline_postgres):
    engine,factory,_project,source=pipeline_postgres
    migrate(engine,main.Base.metadata)
    with factory.begin() as session:
        wave=main.Wave(source_id=source,name='concurrent-counter',status='DRAFT',max_bytes=1,restore_days=3,restore_tier='BULK')
        session.add(wave);session.flush();wave_id=wave.id
    settle(engine)
    with engine.begin() as connection:
        tenant=rm.state(connection)['tenant_id']
    with engine.connect() as writer, engine.connect() as reader:
        write_tx=writer.begin();read_tx=reader.begin()
        try:
            writer.execute(update(main.Wave).where(main.Wave.id==wave_id).values(status='RESTORING'))
            with panels.building(reader,tenant) as view:
                assert counts.read(view,[source])['DRAFT']==1
                write_tx.commit()
                with pytest.raises(rm.ProjectionUnavailable):counts.read(view,[source])
        finally:
            if write_tx.is_active:write_tx.rollback()
            read_tx.rollback()
    settle(engine)
    with engine.begin() as connection:
        with panels.building(connection,tenant) as view:
            assert counts.read(view,[source])=={'RESTORING':1}
