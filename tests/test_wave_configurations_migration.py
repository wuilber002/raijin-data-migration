"""Production v20 -> v21, legacy lineage and no discovery inventory scans."""
import pytest
from sqlalchemy import event, select, text
from sqlalchemy.orm import Session

from app import main as m
from app.production_migrations import migrate, MIGRATION_DESCRIPTIONS, migration_checksum, PRODUCTION_SCHEMA_VERSION
from test_restored_transfer_priority import session


def test_real_v20_upgrade_preserves_legacy_history_without_reading_objects(session):
    if session.bind.dialect.name!='postgresql':pytest.skip('Legacy ALTER/FK contract requires PostgreSQL')
    source=m.Source(name='legacy',s3_bucket='legacy',aws_region='us-east-1',destination_bucket='legacy')
    session.add(source);session.flush()
    run=m.DynamicPipelineRun(source_id=source.id,planner_version=m.IMPORT_PIPELINE_PLANNER_VERSION,
        status='IN_PROGRESS',scheduled_restores=True,target_max_bytes=1024**4,restore_days=7,restore_tier='BULK',transfer_strategy='AS_OBJECTS_AVAILABLE')
    session.add(run);session.flush()
    wave=m.Wave(source_id=source.id,pipeline_run_id=run.id,name='accepted',max_bytes=1024**4,
        restore_days=7,restore_tier='BULK',status='RESTORING',batch_job_id='accepted-aws-job')
    manual=m.Wave(source_id=source.id,name='standalone-legacy',max_bytes=10,restore_days=3,restore_tier='STANDARD')
    session.add_all([wave,manual]);session.commit()
    source_id,run_id,wave_id,manual_id=source.id,run.id,wave.id,manual.id
    session.close()
    engine=session.bind
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE waves DROP COLUMN creation_configuration_id'))
        connection.execute(text('DROP TABLE wave_creation_configurations'))
        connection.execute(text('ALTER TABLE dynamic_pipeline_runs DROP COLUMN generation_completed_at'))
        connection.execute(text('ALTER TABLE dynamic_pipeline_runs DROP COLUMN queue_position'))
        connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, applied_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, description TEXT NOT NULL, checksum VARCHAR(64))'))
        for version in range(1,21):
            connection.execute(text('INSERT INTO raijin_schema_revisions (version,description,checksum) VALUES (:version,:description,:checksum)'),
                dict(version=version,description=MIGRATION_DESCRIPTIONS[version],checksum=migration_checksum(version,MIGRATION_DESCRIPTIONS[version])))
    statements=[]
    def capture(_connection,_cursor,statement,*_args):statements.append(statement)
    event.listen(engine,'before_cursor_execute',capture)
    try:assert migrate(engine,m.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert not any('from objects' in sql.lower() or 'join objects' in sql.lower() for sql in statements)
    assert migrate(engine,m.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with Session(engine) as check:
        configs=list(check.scalars(select(m.WaveCreationConfiguration).order_by(m.WaveCreationConfiguration.id)))
        assert len(configs)==2
        assert configs[0].pipeline_run_id==run_id and configs[0].mode=='import-pipeline'
        assert configs[1].mode=='legacy' and configs[1].activated_at
        assert all(item.legacy and item.source_id==source_id for item in configs)
        assert check.get(m.Wave,wave_id).batch_job_id=='accepted-aws-job'
        assert check.get(m.Wave,wave_id).creation_configuration_id==configs[0].id
        assert check.get(m.Wave,manual_id).creation_configuration_id==configs[1].id
