"""Installing the throughput worker never enrolls or promotes a source."""
import pytest
from sqlalchemy import create_engine,event,select,text

from app import main,console_read_models as rm,console_source_series as series,console_source_series_driver as driver
from app import console_generation_cleanup as gc
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres
from test_production_migrations import _series_validation_ddl_allowed


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v86_installs_empty_drivers_and_preserves_old_series_history_and_gc_tail(backend,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        driver.metadata.drop_all(connection)
        connection.exec_driver_sql('ALTER TABLE console_source_series_jobs DROP COLUMN base_resolution')
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=88'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        before={table.name:list(connection.execute(select(table))) for table in (rm.control,rm.routes,rm.changes,rm.generation_rebuild.jobs)}
        connection.execute(series.jobs.insert().values(tenant_id='old',generation='a'*32,resolution=180,protocol=999,
            root_generation='b'*32,source_id=1,input_kind='future',phase='SEGMENTS',control_json='{}'))
        for identity,state in [('known','WORKING'),('done','DONE')]:
            connection.execute(gc.checkpoints.insert().values(execution_id=identity,namespace='old',purpose='RETIRED',state=state,
                table_index=len(gc.NAMESPACE_TABLES_V37)+3,cursor_json='[1,"a",2,"objects",19]',table_contract=gc.V37_TABLE_CONTRACT,
                not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<88 ORDER BY version')))==history
        for table in (rm.control,rm.routes,rm.changes,rm.generation_rebuild.jobs):assert list(connection.execute(select(table)))==before[table.name]
        for table in driver.metadata.tables.values():assert connection.execute(select(table)).first() is None
        old=connection.execute(select(series.jobs)).mappings().one()
        assert old['protocol']==999 and old['input_kind']=='future' and old['base_resolution'] is None
        rows={item['execution_id']:item for item in connection.execute(select(gc.checkpoints)).mappings()}
        assert rows['known']['table_contract']==gc.TABLE_CONTRACT and rows['known']['table_index']==len(gc.TABLES)+3
        assert rows['known']['cursor_json']=='[1,"a",2,"objects",19]'
        assert rows['done']['table_contract']==gc.V37_TABLE_CONTRACT
    assert not any(sql.startswith(('create trigger ','create or replace function ','insert into console_'))
        and not _series_validation_ddl_allowed(sql) for sql in statements)
    assert not any(' from '+name+' ' in sql for sql in statements for name in ('objects','sources','transfer_queue_items','transfer_lane_segments','transfer_lane_measurements'))
    if backend=='sqlite':engine.dispose()
