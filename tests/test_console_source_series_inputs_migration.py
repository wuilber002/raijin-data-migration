"""The throughput input expansion is inactive and never rewrites old proofs."""
import pytest
from sqlalchemy import create_engine,event,select,text

from app import main,console_read_models as rm,console_source_series as series,console_source_series_inputs as capture
from app import console_generation_cleanup as gc
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v85_installs_empty_capture_and_preserves_legacy_series_and_raw_tail_cursor(backend,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        capture.metadata.drop_all(connection)
        connection.exec_driver_sql('ALTER TABLE console_source_series_jobs DROP COLUMN input_kind')
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=87'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        before={table.name:list(connection.execute(select(table))) for table in (rm.control,rm.routes,rm.changes,rm.generation_rebuild.jobs)}
        for protocol in (1,999):
            connection.execute(series.jobs.insert().values(tenant_id='old',generation=str(protocol).zfill(32),resolution=180,
                protocol=protocol,root_generation='a'*32,source_id=1,phase='SEGMENTS',control_json='{}'))
        for identity,state in [('known','WORKING'),('done','DONE')]:
            connection.execute(gc.checkpoints.insert().values(execution_id=identity,namespace='old',purpose='RETIRED',state=state,
                table_index=len(gc.NAMESPACE_TABLES_V36)+3,cursor_json='[1,"a",2,"objects",19]',
                table_contract=gc.V36_TABLE_CONTRACT,not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
    statements=[]
    def record(_c,_cu,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<87 ORDER BY version')))==history
        for table in (rm.control,rm.routes,rm.changes,rm.generation_rebuild.jobs):assert list(connection.execute(select(table)))==before[table.name]
        for table in (capture.heads,capture.jobs,capture.rows):assert connection.execute(select(table)).first() is None
        old=list(connection.execute(select(series.jobs)).mappings())
        assert len(old)==2 and {item['protocol'] for item in old}=={1,999}
        assert all(item['input_kind']=='completion' and item['control_json']=='{}' and item['phase']=='SEGMENTS' for item in old)
        points={item['execution_id']:item for item in connection.execute(select(gc.checkpoints)).mappings()}
        assert points['known']['table_contract']==gc.TABLE_CONTRACT
        assert points['known']['table_index']==len(gc.TABLES)+3 and points['known']['cursor_json']=='[1,"a",2,"objects",19]'
        assert points['done']['table_contract']==gc.V36_TABLE_CONTRACT
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    assert not any(sql.startswith(('create trigger ','create or replace function ','insert into console_'))
                   for sql in without_runtime_capture_ddl(statements))
    assert not any(' from '+name+' ' in sql for sql in statements for name in ('objects','sources','transfer_queue_items','transfer_lane_segments','transfer_lane_measurements'))
    if backend=='sqlite':engine.dispose()
