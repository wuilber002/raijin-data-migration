"""v113: empty journals, strict receipts, independent segment-only replay."""
import pytest
from sqlalchemy import create_engine, delete, event, select, text, update

from app import main, console_read_models as rm, console_flight_lane_builds as build
from app import console_generation_cleanup as gc, console_flight_board_inputs as board
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION, ProductionMigrationError
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v113_is_empty_idempotent_metadata_only_and_preserves_object_attempt_cursors(request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        build.metadata.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=113'))
        current=rm.state(connection)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(capture_enabled=True))
        connection.execute(rm.facts.panel_bootstrap.insert().values(tenant_id=current['tenant_id'],source_cursor=1,
            project_cursor=2,sources_done=True,projects_done=True,wave_cursor=3,waves_done=True,
            board_cursor=7654322,board_done=True,board_attempt_cursor=321,board_attempt_done=True,
            board_lane_cursor=99,board_lane_done=True))
        receipts=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        flags=list(connection.execute(select(rm.routes)));controls=list(connection.execute(select(rm.control)))
    statements=[]
    def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql or 'update '+name+' ' in sql
        for sql in statements for name in ('objects','transfer_queue_items','transfer_lane_segments','console_read_contributions'))
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    ddl=without_runtime_capture_ddl([sql for sql in statements if sql.startswith(('create ','alter ','drop '))])
    assert len(ddl)==7  # Four EMPTY tables, three indexes on those empty tables.
    with engine.begin() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<113 ORDER BY version')))==receipts
        assert list(connection.execute(select(rm.routes)))==flags and list(connection.execute(select(rm.control)))==controls
        for table in build.metadata.sorted_tables:assert connection.execute(select(table)).first() is None
        cursor=connection.execute(select(rm.facts.panel_bootstrap)).mappings().one()
        assert (cursor['board_cursor'],cursor['board_attempt_cursor'],cursor['board_lane_cursor'])==(7654322,321,0)
        assert cursor['board_done'] and cursor['board_attempt_done'] and not cursor['board_lane_done']
        assert set(connection.scalars(select(rm.facts.panel_jobs.c.family)))=={
            board.REPLAYS['transfer_lane_segments'][2],board.REPLAYS['transfer_queue_items'][2],rm.flight_capacity_inputs.FAMILY,'transfer-queue'}
        connection.execute(update(rm.facts.panel_bootstrap).values(board_lane_cursor=123))
    migrate(engine,main.Base.metadata)
    with engine.connect() as connection:assert connection.scalar(select(rm.facts.panel_bootstrap.c.board_lane_cursor))==123


@pytest.mark.parametrize('backend',['sqlite','postgres'])
@pytest.mark.parametrize('damage',['missing-family','partial-family','index','predicate'])
def test_v113_receipt_refuses_loss_or_bad_index_before_any_repair(request,backend,damage):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        if damage=='missing-family':build.metadata.drop_all(connection)
        elif damage=='partial-family':build.copies.drop(connection)
        elif damage=='index':connection.execute(text('DROP INDEX ix_flight_lane_window_order'))
        else:
            connection.execute(text('DROP INDEX ix_flight_lane_joined_first'))
            connection.execute(text('CREATE INDEX ix_flight_lane_joined_first ON console_flight_lane_inputs '
                '(tenant_id,generation,entity_type,wave_id,started_at,entity_id)'))
    statements=[]
    def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with pytest.raises(ProductionMigrationError,match='Coherent flight lane'):migrate(engine,main.Base.metadata)
        with engine.begin() as connection,pytest.raises(ValueError):build.install(connection)
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert not any(sql.startswith(('create ','alter ','drop ','insert ','update ','delete ')) for sql in statements)


def test_gc46_preserves_old_policy_and_only_translates_known_v45_positions():
    engine=create_engine('sqlite+pysqlite:///:memory:');count=len(gc.NAMESPACE_TABLES_V45)
    with engine.begin() as connection:
        gc.metadata.create_all(connection)
        base=dict(namespace='retired',purpose='RETIRED',not_before=rm.now(),created_at=rm.now(),updated_at=rm.now(),
            state='WORKING',table_index=count+1,cursor_json='[7]',table_contract=gc.V45_TABLE_CONTRACT)
        connection.execute(gc.checkpoints.insert(),[dict(base,execution_id='known'),dict(base,execution_id='table',table_index=count-1),
            dict(base,execution_id='done',state='DONE'),dict(base,execution_id='bad',table_index=count+2),
            dict(base,execution_id='empty',table_index=count+2,cursor_json='[]')])
        gc.migrate_v45_checkpoints(connection)
        rows={r['execution_id']:r for r in connection.execute(select(gc.checkpoints)).mappings()}
        assert rows['known']['table_index']==count+5 and rows['known']['cursor_json']=='[7]'
        assert rows['known']['table_contract']==rows['table']['table_contract']==rows['empty']['table_contract']==gc.V46_TABLE_CONTRACT
        assert rows['table']['table_index']==count-1 and rows['empty']['table_index']==count+6
        assert rows['done']['table_contract']==rows['bad']['table_contract']==gc.V45_TABLE_CONTRACT
    assert not set(build.metadata.tables)&set(gc.NAMESPACE_TABLES_V45)
    for name,table in build.metadata.tables.items():assert gc._table(name) is table
