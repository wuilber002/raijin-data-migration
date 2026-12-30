"""Schema99 is expand-only: no job admission, source scan or runtime repair."""
import json

import pytest
from sqlalchemy import create_engine,event,select,text,update

from app import main,console_read_models as rm,console_read_facts as facts
from app import console_export_report_integrity as integrity,console_export_report_snapshot as frozen
from app import console_export_jobs as jobs,console_export_resources as resources,console_export_runtime as runtime
from app import console_export_store as files,console_generation_cleanup as cleanup
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_export_report_values import native


@pytest.mark.parametrize('backend',['sqlite','postgresql'])
def test_schema99_preserves_history_flags_jobs_and_existing_guard_policy(backend,request,monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        assert integrity.ready(connection)
        current=rm.state(connection)
        # Seed only the fixed metadata checkpoints and one unrelated clock.
        for kind in ('sources','waves','objects'):
            rm._upsert(connection,facts.checkpoint,dict(tenant_id=current['tenant_id'],entity_type=kind,cursor_id=123,done=True),
                ('tenant_id','entity_type'),('cursor_id','done'))
        name=frozen.rows.name+'_update_guard'
        if backend=='postgresql':
            connection.execute(text(f'ALTER TABLE {frozen.rows.name} DISABLE TRIGGER {name}'))
        else:
            connection.execute(text(f'DROP TRIGGER {name}'))
        guards=integrity._existing(connection)
        flags=list(connection.execute(select(rm.routes)))
        inputs=list(connection.execute(select(rm.changes)))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=99'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    def forbidden(*_a,**_k):pytest.fail('Schema99 invoked runtime, job admission or files')
    for name in ('configured','guarded_advance','observe_root'):
        monkeypatch.setattr(runtime,name,forbidden)
    for name in ('request','configure','cancel','expire'):
        monkeypatch.setattr(resources,name,forbidden)
    for name in ('initialize','create_job','write_part','cleanup_part'):
        monkeypatch.setattr(files.Store,name,forbidden)
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',observe)
    with engine.connect() as connection:
        assert rm.state(connection)==current
        assert integrity._existing(connection)==guards and not integrity.ready(connection)
        assert list(connection.execute(select(rm.routes)))==flags
        assert list(connection.execute(select(rm.changes)))==inputs
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<99 ORDER BY version')))==history
        checkpoints={kind:(cursor,done) for kind,cursor,done in connection.execute(select(facts.checkpoint.c.entity_type,
            facts.checkpoint.c.cursor_id,facts.checkpoint.c.done).where(facts.checkpoint.c.tenant_id==current['tenant_id']))}
        assert checkpoints['sources']==checkpoints['waves']==(0,False)
        assert checkpoints['objects']==(123,True)
        for table in (jobs.jobs,resources.control,frozen.control,frozen.frames):
            assert list(connection.execute(select(table)))==[]
    assert not any(sql.startswith(('insert into console_export_','update console_export_','delete from console_export_',
        'update console_read_control ','insert into console_read_changes ')) for sql in statements)
    assert not any(token in sql for sql in statements for token in (' from objects ',' from sources ',' from waves ',' from tasks '))
    assert not set(frozen.metadata.tables)&set(rm.ENTITY_TABLES)
    assert not set(frozen.metadata.tables)&set(cleanup.TABLES)
    assert cleanup.TABLE_CONTRACT==cleanup.V55_TABLE_CONTRACT
    if backend=='sqlite':engine.dispose()


@pytest.mark.parametrize('kind,identity',[('sources',11),('waves',31)])
@pytest.mark.parametrize('missing',[False,True])
def test_bounded_fact_replay_requests_only_missing_native_metadata_version(native,kind,identity,missing):
    with native.engine.begin() as connection:
        payload=rm._encode_payload(kind,dict(id=identity,source_id=11,name='native-replay',status='TRANSFERRING',
            predicted_transfer_seconds=0,restore_days=7,restore_tier='BULK',pipeline_run_id=None))
        assert payload['source_report_metadata_version']==1
        if missing:payload.pop('source_report_metadata_version')
        connection.execute(rm.ledger.update().where(rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id==identity)
            .values(payload_json=rm.dumps(payload)))
        facts.prepare(connection,'native-values')
        connection.execute(facts.checkpoint.update().values(done=True))
        rm._upsert(connection,facts.checkpoint,dict(tenant_id='native-values',entity_type=kind,cursor_id=0,done=False),
            ('tenant_id','entity_type'),('cursor_id','done'))
        assert facts.replay(connection,'native-values',1)==1
        queued=connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id=='native-values',
            rm.changes.c.entity_type==kind,rm.changes.c.entity_id==identity)).first()
        assert (queued is not None)==missing
