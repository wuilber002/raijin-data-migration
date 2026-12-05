"""Schema 91 adds an empty comparison, derived hooks and typed GC translation."""
import re

import pytest
from sqlalchemy import create_engine,event,select,text,update

from app import main,console_read_models as rm,console_generation_cleanup as cleanup
from app import console_source_series_reference as comparison,console_source_series_validation as validation
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres
from test_production_migrations import _series_validation_ddl_allowed


@pytest.mark.parametrize('backend',['sqlite','postgres'])
@pytest.mark.parametrize('future_tracking',[False,True])
def test_v91_preserves_history_and_flags_without_native_capture_or_comparison_enrollment(backend,request,future_tracking):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        for _family,table,name,operation,_state in comparison._states(connection):
            connection.execute(text(f'DROP TRIGGER {name} ON {table.name}' if backend=='postgres' else f'DROP TRIGGER {name}_{operation}'))
            if backend=='postgres':connection.execute(text(f'DROP FUNCTION {name}()'))
        comparison.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=91'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        preserved=(rm.control,rm.routes,rm.changes,comparison.driver.jobs,comparison.driver.parents,
            comparison.native.jobs,comparison.native.rows,comparison.native.documents,comparison.publication.common.signing.control)
        before={table.name:list(connection.execute(select(table))) for table in preserved}
        if future_tracking:connection.execute(update(validation.tracking).values(protocol=999))
        tracking_before=dict(connection.execute(select(validation.tracking)).mappings().one())
        count=len(cleanup.NAMESPACE_TABLES_V41)
        for identity,state,contract,index,cursor in [('known','WORKING',cleanup.V41_TABLE_CONTRACT,count+3,'[1,"x",2,"objects",9]'),
                ('done','DONE',cleanup.V41_TABLE_CONTRACT,count+3,'[1,"x",2,"objects",9]'),
                ('future','WORKING','f'*64,count+3,'[1,"x",2,"objects",9]'),
                ('bad','WORKING',cleanup.V41_TABLE_CONTRACT,count+2,'[9]')]:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity,namespace='retired-original-series',purpose='RETIRED',
                state=state,table_contract=contract,table_index=index,cursor_json=cursor,
                not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        with engine.connect() as connection:token=dict(connection.execute(select(validation.tracking)).mappings().one())
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<91 ORDER BY version')))==history
        for table in preserved:assert list(connection.execute(select(table)))==before[table.name]
        assert connection.execute(select(comparison.jobs)).first() is None
        assert dict(connection.execute(select(validation.tracking)).mappings().one())==token
        if future_tracking:
            assert token==tracking_before
            assert all(state is None for *_,state in comparison._states(connection))
        else:
            assert token['generation']!=tracking_before['generation']
            assert comparison._guards(connection)==token['generation']
        rows={row.execution_id:row for row in connection.execute(select(cleanup.checkpoints))}
        assert rows['known'].table_contract==cleanup.TABLE_CONTRACT and rows['known'].table_index==len(cleanup.TABLES)+3
        assert rows['known'].cursor_json=='[1,"x",2,"objects",9]'
        assert rows['done'].table_contract==cleanup.V41_TABLE_CONTRACT
        assert rows['future'].table_contract=='f'*64 and rows['bad'].table_contract==cleanup.V41_TABLE_CONTRACT
    assert not any(re.search(r'\b(?:from|join|update)\s+(?:objects|sources|waves|events|transfer_queue_items|transfer_lane_segments|transfer_lane_measurements)\b',sql)
        or sql.startswith(('insert into console_source_series_references','insert into console_read_changes','update console_read_control',
            'insert into console_source_completion_reference')) for sql in statements)
    assert not any(sql.startswith(('create trigger ','create or replace function '))
        and not _series_validation_ddl_allowed(sql) for sql in statements)
