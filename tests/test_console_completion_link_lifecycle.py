"""Append-only metadata migration and exact durable cleanup cursor evolution."""
import pytest
from sqlalchemy import create_engine,delete,event,select,text,update

from app import main,console_read_models as rm
from app import console_completion_link_snapshots as snapshots,console_completion_queue_links as links
from app import console_generation_cleanup as gc,console_source_completion_retention as retention
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v82_installs_empty_manifest_without_reinterpreting_legacy_points_or_creating_work(backend,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        snapshots.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=84'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        before={table.name:list(connection.execute(select(table))) for table in (rm.control,rm.routes,rm.changes)}
        marker=dict(tenant_id='legacy',generation='b'*32,segment_id=0,protocol=links.VERSION,present=False,valid=True,
            queue_id=None,started_at=None,root_generation='a'*32,ceiling_id=100)
        connection.execute(links.rows.insert().values(**marker))
        connection.execute(gc.checkpoints.insert().values(execution_id='legacy-raw-cursor',namespace='old',purpose='RETIRED',
            state='WORKING',table_index=len(gc.NAMESPACE_TABLES_V33)+3,cursor_json='[1,"a",2,"objects",19]',
            table_contract=gc.V33_TABLE_CONTRACT,not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
        connection.execute(retention.retired.insert().values(tenant_id='legacy',generation='b'*32,protocol=1,
            root_generation='a'*32,source_id=1,state='WORKING',table_index=13,cursor_json='[19]',
            table_contract=retention.V2_TABLE_CONTRACT,not_before=rm.now(),last_served=0,failures=0))
    statements=[]
    def record(_c,_cu,statement,*_args):statements.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<84 ORDER BY version')))==history
        assert connection.execute(select(snapshots.manifests)).first() is None
        for table in (rm.control,rm.routes,rm.changes):assert list(connection.execute(select(table)))==before[table.name]
        assert dict(connection.execute(select(links.rows).where(links.rows.c.tenant_id=='legacy')).mappings().one())==marker
        checkpoint=connection.execute(select(gc.checkpoints)).mappings().one()
        assert checkpoint['table_contract']==gc.TABLE_CONTRACT
        assert checkpoint['table_index']==len(gc.TABLES)+3 and checkpoint['cursor_json']=='[1,"a",2,"objects",19]'
        point=connection.execute(select(retention.retired)).mappings().one()
        assert point['table_contract']==retention.TABLE_CONTRACT and (point['table_index'],point['cursor_json'])==(13,'[19]')
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    assert not any(sql.startswith(('insert into console_','create trigger ','create or replace function '))
                   for sql in without_runtime_capture_ddl(statements))
    assert not any(' from '+table+' ' in sql for sql in statements for table in ('objects','sources','transfer_queue_items','transfer_lane_segments'))
    if backend=='sqlite':engine.dispose()


def test_gc34_preserves_active_raw_typed_cursors_and_does_not_touch_done_unknown_or_invalid_controls():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    count=len(gc.NAMESPACE_TABLES_V33)
    cases=[('normal','WORKING',3,'[12]',True),('pins','PENDING',count,'[7]',True),
        ('checks','WORKING',count+1,'["source",1]',True),('summary','WORKING',count+2,'[]',True),
        ('raw-members','WORKING',count+3,'[1,"a",2,"objects",19]',True),
        ('raw-jobs','WORKING',count+4,'[1]',True),('final','WORKING',count+5,'[]',True),
        ('bad-summary','WORKING',count+2,'[7]',False),('bad-final','WORKING',count+5,'[7]',False),
        ('negative','WORKING',-1,'[]',False),('past','WORKING',count+6,'[]',False),('done','DONE',3,'[]',False)]
    with engine.begin() as connection:
        gc.metadata.create_all(connection)
        for name,state,index,cursor,_expected in cases:
            connection.execute(gc.checkpoints.insert().values(execution_id=name,namespace='old',purpose='RETIRED',state=state,
                table_index=index,cursor_json=cursor,table_contract=gc.V33_TABLE_CONTRACT,
                not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
        gc.migrate_v33_checkpoints(connection)
        for name,_state,index,cursor,expected in cases:
            row=connection.execute(select(gc.checkpoints).where(gc.checkpoints.c.execution_id==name)).mappings().one()
            assert row['table_contract']==(gc.V34_TABLE_CONTRACT if expected else gc.V33_TABLE_CONTRACT)
            assert row['cursor_json']==cursor
            assert row['table_index']==(index+1 if expected and index>=count else index)
        before=list(connection.execute(select(gc.checkpoints)))
        gc.migrate_v33_checkpoints(connection)
        assert list(connection.execute(select(gc.checkpoints)))==before
        assert all(gc._table(name).name==name for name in gc.TABLES)


def test_retention_v3_keeps_known_v2_cursors_and_excludes_completed_or_unknown_intents():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        retention.metadata.create_all(connection)
        cases=[('a','WORKING',3,retention.V2_TABLE_CONTRACT,True),
            ('b','BLOCKED',len(retention.TABLE_NAMES_V2)-1,retention.V2_TABLE_CONTRACT,True),
            ('c','DONE',3,retention.V2_TABLE_CONTRACT,False),('d','WORKING',3,'f'*64,False),
            ('e','WORKING',len(retention.TABLE_NAMES_V2),retention.V2_TABLE_CONTRACT,False)]
        for name,state,index,contract,_expected in cases:
            connection.execute(retention.retired.insert().values(tenant_id='test',generation=name*32,protocol=1,
                root_generation='a'*32,source_id=1,state=state,table_index=index,cursor_json='[19]',
                table_contract=contract,not_before=rm.now(),last_served=0,failures=0))
        retention.migrate_v2_checkpoints(connection)
        for name,state,index,contract,expected in cases:
            row=connection.execute(select(retention.retired).where(retention.retired.c.generation==name*32)).mappings().one()
            assert row['table_contract']==(retention.TABLE_CONTRACT if expected else contract)
            assert (row['state'],row['table_index'],row['cursor_json'])==(state,index,'[19]')
        before=list(connection.execute(select(retention.retired)))
        retention.migrate_v2_checkpoints(connection)
        assert list(connection.execute(select(retention.retired)))==before
