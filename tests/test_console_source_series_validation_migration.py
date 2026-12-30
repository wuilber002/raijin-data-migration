"""Schema 89 tracks derived policies without enrolling readers or native work."""
import re

import pytest
from sqlalchemy import create_engine,event,select,text

from app import main,console_read_models as rm,console_generation_cleanup as cleanup
from app import console_source_series_validation as comparison
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres
from test_production_migrations import _series_validation_ddl_allowed


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v89_preserves_existing_revisions_and_creates_only_derived_tracking_and_empty_proof_jobs(backend,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        comparison.metadata.drop_all(connection);comparison.tracking_metadata.drop_all(connection)
        comparison.unmatched_index.drop(connection)
        for _family,table,name,operation,_state in comparison._states(connection):
            connection.execute(text(f'DROP TRIGGER {name} ON {table.name}' if backend=='postgres' else f'DROP TRIGGER {name}_{operation}'))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=91'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        tables=(rm.control,rm.routes,rm.changes,comparison.producer.driver.jobs,comparison.producer.driver.parents,comparison.producer.pairs)
        before={table.name:list(connection.execute(select(table))) for table in tables}
        count=len(cleanup.NAMESPACE_TABLES_V40)
        for identity,state,contract,index,cursor in [('known','WORKING',cleanup.V40_TABLE_CONTRACT,count+3,'[1,"x",2,"objects",9]'),
                ('done','DONE',cleanup.V40_TABLE_CONTRACT,count+3,'[1,"x",2,"objects",9]'),
                ('future','WORKING','f'*64,count+3,'[1,"x",2,"objects",9]'),
                ('bad','WORKING',cleanup.V40_TABLE_CONTRACT,count+2,'[9]')]:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity,namespace='retired-scoped-series',purpose='RETIRED',
                state=state,table_contract=contract,table_index=index,cursor_json=cursor,
                not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        with engine.connect() as connection:first=connection.scalar(select(comparison.tracking.c.generation))
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<91 ORDER BY version')))==history
        for table in tables:assert list(connection.execute(select(table)))==before[table.name]
        for table in comparison.metadata.tables.values():assert connection.execute(select(table)).first() is None
        row=connection.execute(select(comparison.tracking)).mappings().one()
        assert row['protocol']==1 and row['generation']==first and comparison.ready(connection)
        rows={row.execution_id:row for row in connection.execute(select(cleanup.checkpoints))}
        assert rows['known'].table_contract==cleanup.TABLE_CONTRACT and rows['known'].table_index==len(cleanup.TABLES)+3
        assert rows['known'].cursor_json=='[1,"x",2,"objects",9]'
        assert rows['done'].table_contract==cleanup.V40_TABLE_CONTRACT
        assert rows['future'].table_contract=='f'*64 and rows['bad'].table_contract==cleanup.V40_TABLE_CONTRACT
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    assert any(_series_validation_ddl_allowed(sql) for sql in without_runtime_capture_ddl(statements))
    assert not any(sql.startswith(('create trigger ','create or replace function ')) and not _series_validation_ddl_allowed(sql) for sql in statements)
    assert not any(re.search(r'\b(?:from|join|update)\s+(?:objects|sources|waves|events|transfer_queue_items|transfer_lane_segments|transfer_lane_measurements)\b',sql)
        or sql.startswith(('insert into console_source_series_subscriptions','insert into console_source_series_generation_',
            'insert into console_source_series_validation_heads','insert into console_source_series_validation_attempts',
            'insert into console_read_changes','update console_read_control')) for sql in statements)
