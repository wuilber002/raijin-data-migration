"""Schema 87 preserves uncertified legacy points and paid cleanup cursors."""
import re

import pytest
from sqlalchemy import create_engine,event,select,text

from app import console_read_models as rm,console_generation_cleanup as cleanup
from app import console_source_series_inputs as capture,console_source_series_driver as driver
from app import console_source_series_replay as replay
from app.main import Base
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_production_migrations import sqlite_bigint
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v87_preserves_legacy_inputs_and_only_moves_known_cleanup_contracts(backend,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
    count=len(cleanup.NAMESPACE_TABLES_V38);header=len(driver.TABLES_V1)-1
    gc_samples=[('namespace','WORKING',cleanup.V38_TABLE_CONTRACT,2,'[7]'),
        ('tail','WORKING',cleanup.V38_TABLE_CONTRACT,count+1,'["source",9]'),
        ('done','DONE',cleanup.V38_TABLE_CONTRACT,count+1,'[9]'),
        ('future','WORKING','f'*64,count+1,'[9]'),
        ('bad-tail','WORKING',cleanup.V38_TABLE_CONTRACT,count+2,'[9]')]
    retired_samples=[(1,1,driver.CONTRACT_V1,'WORKING',2,'[9]'),
        (2,1,driver.CONTRACT_V1,'WORKING',header,'[]'),
        (3,1,driver.CONTRACT_V1,'BLOCKED',header,'[]'),
        (4,1,driver.CONTRACT_V1,'WORKING',header,'[9]'),
        (5,999,driver.CONTRACT_V1,'WORKING',header,'[]'),
        (6,1,'f'*64,'WORKING',header,'[]'),
        (7,1,driver.CONTRACT_V1,'DONE',header,'[]')]
    with engine.begin() as connection:
        before=rm.state(connection)
        connection.execute(capture.jobs.insert().values(tenant_id='legacy-throughput',generation='1'*32,protocol=1,
            root_generation='a'*32,source_id=1,source_version=0,sampled_at=rm.now(),state='SEALED',seal_version=0,
            kind_index=2,frontiers_json='{"transfer_lane_segments":0,"transfer_lane_measurements":0}',
            cursors_json='{"transfer_lane_segments":0,"transfer_lane_measurements":0}',limit_mbps=0))
        connection.execute(text('ALTER TABLE console_source_series_input_jobs DROP COLUMN seal_version'))
        legacy=dict(connection.execute(text('SELECT * FROM console_source_series_input_jobs')).mappings().one())
        capture.certificates.metadata.drop_all(connection);replay.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=87'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        for identity,state,contract,index,cursor in gc_samples:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity,namespace='old-throughput',
                purpose='RETIRED',state=state,table_contract=contract,table_index=index,cursor_json=cursor,
                not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
        for identity,protocol,contract,state,index,cursor in retired_samples:
            connection.execute(driver.retired.insert().values(tenant_id='legacy-throughput',generation=f'{identity:032x}',
                protocol=protocol,root_generation='a'*32,source_id=1,table_contract=contract,state=state,
                    table_index=index,cursor_json=cursor,not_before=rm.now()))
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert rm.state(connection)==before
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<87 ORDER BY version')))==history
        after=dict(connection.execute(text('SELECT * FROM console_source_series_input_jobs')).mappings().one())
        assert after.pop('seal_version')==0 and after==legacy
        for table in (*capture.certificates.metadata.tables.values(),*replay.metadata.tables.values()):
            assert connection.execute(select(table)).first() is None
        checkpoints={row.execution_id:row for row in connection.execute(select(cleanup.checkpoints))}
        assert checkpoints['namespace'].table_contract==cleanup.TABLE_CONTRACT and checkpoints['namespace'].table_index==2
        assert checkpoints['tail'].table_contract==cleanup.TABLE_CONTRACT and checkpoints['tail'].table_index==len(cleanup.TABLES)+1
        assert checkpoints['tail'].cursor_json=='["source",9]'
        for identity in ('done','bad-tail'):assert checkpoints[identity].table_contract==cleanup.V38_TABLE_CONTRACT
        assert checkpoints['future'].table_contract=='f'*64
        retired={row.generation:row for row in connection.execute(select(driver.retired))}
        for identity in (1,2,3):
            row=retired[f'{identity:032x}']
            assert row.table_contract==driver.CONTRACT and row.table_index==(2 if identity==1 else header+1)
        for identity in (4,5,7):assert retired[f'{identity:032x}'].table_contract==driver.CONTRACT_V1
        assert retired[f'{6:032x}'].table_contract=='f'*64
        assert retired[f'{4:032x}'].cursor_json=='[9]'
    assert not any(re.search(r'\b(?:from|join|update)\s+(?:objects|sources|waves|events|transfer_queue_items|console_read_contributions)\b',sql)
        or sql.startswith(('insert into console_source_series_', 'insert into console_read_changes','update console_read_control'))
        for sql in statements)
