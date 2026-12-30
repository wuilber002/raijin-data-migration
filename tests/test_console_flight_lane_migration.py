"""v112 creates empty derived selection; no inventory or history startup scan."""
import pytest
from sqlalchemy import create_engine, delete, event, select, text, update

from app import main, console_read_models as rm, console_flight_lane_inputs as lane
from app import console_flight_board_inputs as board, console_generation_cleanup as cleanup
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION, ProductionMigrationError
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v112_empty_schema_preserves_receipts_object_and_attempt_progress(request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        lane.positives.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=112'))
        for name in ('board_lane_cursor','board_lane_done'):
            connection.execute(text('ALTER TABLE console_read_panel_bootstrap DROP COLUMN '+name))
        current=rm.state(connection)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(capture_enabled=True))
        connection.execute(rm.facts.panel_bootstrap.insert().values(tenant_id=current['tenant_id'],
            source_cursor=10,project_cursor=11,sources_done=True,projects_done=True,wave_cursor=12,waves_done=True,
            board_cursor=7654322,board_done=True,board_attempt_cursor=321,board_attempt_done=True))
        connection.execute(rm.facts.checkpoint.insert().values(tenant_id=current['tenant_id'],
            entity_type='objects',cursor_id=7654322,done=True))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        controls=list(connection.execute(select(rm.control)));flags=list(connection.execute(select(rm.routes)))
    statements=[]
    def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql or 'update '+name+' ' in sql
        for name in ('objects','transfer_lane_segments','transfer_queue_items','console_read_contributions') for sql in statements)
    for sql in statements:
        if sql.startswith('update console_read_facts_bootstrap'):
            assert 'tenant_id in (' in sql and 'entity_type in (' in sql
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    ddl=without_runtime_capture_ddl([sql for sql in statements if sql.startswith(('create ','alter ','drop '))])
    assert len(ddl)==5  # One empty table, its two indexes, two metadata columns.
    assert not any('index' in sql and 'console_read_facts' in sql for sql in ddl)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<112 ORDER BY version')))==history
        assert list(connection.execute(select(rm.control)))==controls
        assert list(connection.execute(select(rm.routes)))==flags
        assert connection.execute(select(rm.facts.checkpoint.c.cursor_id,rm.facts.checkpoint.c.done)
            .where(rm.facts.checkpoint.c.entity_type=='objects')).one()==(7654322,True)
        assert connection.execute(select(lane.positives)).first() is None
        row=connection.execute(select(rm.facts.panel_bootstrap)).mappings().one()
        assert (row['board_cursor'],row['board_done'],row['board_attempt_cursor'],row['board_attempt_done'])==(7654322,True,321,True)
        assert (row['board_lane_cursor'],row['board_lane_done'])==(0,False)
        assert set(connection.scalars(select(rm.facts.panel_jobs.c.family)))=={
            board.REPLAYS[lane.KIND][2],board.REPLAYS['transfer_queue_items'][2],rm.flight_capacity_inputs.FAMILY,
            'transfer-queue'}
    with engine.begin() as connection:
        connection.execute(update(rm.facts.panel_bootstrap).values(board_lane_cursor=99))
    migrate(engine,main.Base.metadata)
    with engine.connect() as connection:
        assert connection.scalar(select(rm.facts.panel_bootstrap.c.board_lane_cursor))==99


@pytest.mark.parametrize('backend',['sqlite','postgres'])
@pytest.mark.parametrize('damage',['table','index'])
def test_receipted_positive_selection_is_not_repaired_silently(request,backend,damage):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        if damage=='table':lane.positives.drop(connection)
        else:connection.execute(text('DROP INDEX ix_flight_positive_wave_queue'))
    statements=[]
    def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with pytest.raises(ProductionMigrationError,match='Positive lane selector'):
            migrate(engine,main.Base.metadata)
        with engine.begin() as connection,pytest.raises(ValueError):lane.install(connection)
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert not any(sql.startswith(('create ','alter ','drop ','insert ','update ','delete ')) for sql in statements)


def test_gc45_translates_only_known_v44_cursors_and_keeps_old_policy():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    count=len(cleanup.NAMESPACE_TABLES_V44)
    with engine.begin() as connection:
        cleanup.metadata.create_all(connection)
        base=dict(namespace='retired',purpose='RETIRED',not_before=rm.now(),updated_at=rm.now(),created_at=rm.now(),
            state='WORKING',table_index=count+1,cursor_json='[7]',table_contract=cleanup.V44_TABLE_CONTRACT)
        connection.execute(cleanup.checkpoints.insert(),[
            dict(base,execution_id='known'),dict(base,execution_id='table',table_index=count-1),
            dict(base,execution_id='empty-tail',table_index=count+2,cursor_json='[]'),
            dict(base,execution_id='unknown-tail',table_index=count+2),
            dict(base,execution_id='done',state='DONE'),dict(base,execution_id='future',table_contract='future')])
        cleanup.migrate_v44_checkpoints(connection)
        rows={row['execution_id']:row for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        for name in ('known','table','empty-tail'):assert rows[name]['table_contract']==cleanup.V45_TABLE_CONTRACT
        assert rows['known']['table_index']==count+2 and rows['known']['cursor_json']=='[7]'
        assert rows['table']['table_index']==count-1
        assert rows['empty-tail']['table_index']==count+3
        assert rows['unknown-tail']['table_contract']==rows['done']['table_contract']==cleanup.V44_TABLE_CONTRACT
        assert rows['future']['table_contract']=='future'
        assert cleanup._table(lane.positives.name) is lane.positives
    assert lane.positives.name not in cleanup.NAMESPACE_TABLES_V44
    assert cleanup.NAMESPACE_TABLES_V45==cleanup.NAMESPACE_TABLES_V44+(lane.positives.name,)
    assert cleanup.V44_TABLE_CONTRACT=='91c18389264cd09bf5787893805d286fa65bc907053c9729e9abd15449fed844'
