"""Historical replay migration installs only empty derived control metadata."""
import pytest
from sqlalchemy import create_engine,event,select,text

from app import main,console_read_models as rm,console_source_completion_replay as replay
from app import console_generation_cleanup as gc
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v83_installs_empty_replay_and_translates_known_tail_without_creating_work(backend,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        replay.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=85'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        before={table.name:list(connection.execute(select(table))) for table in (rm.control,rm.routes,rm.changes)}
        for identity,state in [('known','WORKING'),('done','DONE')]:
            connection.execute(gc.checkpoints.insert().values(execution_id=identity,namespace='old',purpose='RETIRED',state=state,
                table_index=len(gc.NAMESPACE_TABLES_V34)+3,cursor_json='[1,"a",2,"objects",19]',
                table_contract=gc.V34_TABLE_CONTRACT,not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
    statements=[]
    def record(_c,_cu,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<85 ORDER BY version')))==history
        assert connection.execute(select(replay.jobs)).first() is None
        for table in (rm.control,rm.routes,rm.changes):assert list(connection.execute(select(table)))==before[table.name]
        rows={row['execution_id']:row for row in connection.execute(select(gc.checkpoints)).mappings()}
        assert rows['known']['table_contract']==gc.TABLE_CONTRACT
        assert rows['known']['table_index']==len(gc.TABLES)+3 and rows['known']['cursor_json']=='[1,"a",2,"objects",19]'
        assert rows['done']['table_contract']==gc.V34_TABLE_CONTRACT
        assert rows['done']['table_index']==len(gc.NAMESPACE_TABLES_V34)+3
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    assert not any(sql.startswith(('insert into console_','create trigger ','create or replace function '))
                   for sql in without_runtime_capture_ddl(statements))
    assert not any(' from '+name+' ' in sql for sql in statements for name in ('objects','sources','transfer_queue_items','transfer_lane_segments'))
    if backend=='sqlite':engine.dispose()
