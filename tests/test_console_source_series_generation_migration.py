"""The private matrix producer installs without enrollment or rollout."""
import pytest
from sqlalchemy import create_engine,event,inspect,select,text

from app import main,console_read_models as rm,console_generation_cleanup as cleanup
from app import console_source_series_generation as comparison,console_source_series_driver as driver
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v88_installs_empty_matrix_pairs_without_touching_policy_or_previous_revisions(backend,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        comparison.metadata.drop_all(connection)
        driver.retry_index.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=90'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        before={table.name:list(connection.execute(select(table))) for table in (rm.control,rm.routes,driver.jobs,driver.parents,rm.changes)}
        count=len(cleanup.NAMESPACE_TABLES_V39)
        for identity,state,contract,index,cursor in [('known','WORKING',cleanup.V39_TABLE_CONTRACT,count+3,'[1,"x",2,"objects",9]'),
                ('done','DONE',cleanup.V39_TABLE_CONTRACT,count+3,'[1,"x",2,"objects",9]'),
                ('future','WORKING','f'*64,count+3,'[1,"x",2,"objects",9]'),
                ('bad','WORKING',cleanup.V39_TABLE_CONTRACT,count+2,'[9]')]:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity,namespace='old-matrix',purpose='RETIRED',
                state=state,table_contract=contract,table_index=index,cursor_json=cursor,
                not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<90 ORDER BY version')))==history
        for table in (rm.control,rm.routes,driver.jobs,driver.parents,rm.changes):assert list(connection.execute(select(table)))==before[table.name]
        for table in comparison.metadata.tables.values():assert connection.execute(select(table)).first() is None
        assert driver.retry_index.name in {index['name'] for index in inspect(connection).get_indexes(driver.jobs.name)}
        rows={row.execution_id:row for row in connection.execute(select(cleanup.checkpoints))}
        assert rows['known'].table_contract==cleanup.TABLE_CONTRACT and rows['known'].table_index==len(cleanup.TABLES)+3
        assert rows['known'].cursor_json=='[1,"x",2,"objects",9]'
        assert rows['done'].table_contract==cleanup.V39_TABLE_CONTRACT
        assert rows['future'].table_contract=='f'*64 and rows['bad'].table_contract==cleanup.V39_TABLE_CONTRACT
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    assert not any(sql.startswith(('create trigger ','create or replace function ','insert into console_'))
                   for sql in without_runtime_capture_ddl(statements))
    assert not any(' from '+name+' ' in sql for sql in statements for name in ('objects','sources','transfer_queue_items','transfer_lane_segments','transfer_lane_measurements'))
