"""v114 is empty metadata expansion and only queue input replay, never inventory."""
import pytest
from sqlalchemy import create_engine,event,select,text,update

from app import main,console_read_models as rm,console_flight_queue_frames as frames
from app import console_flight_board_inputs as board,console_generation_cleanup as gc
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION,ProductionMigrationError
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v114_preserves_receipts_and_other_cursors_and_installs_only_empty_queue_metadata(request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as c:
        frames.rows.drop(c);c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=114'))
        for name in ('board_queue_cursor','board_queue_done'):
            c.execute(text('ALTER TABLE console_read_panel_bootstrap DROP COLUMN '+name))
        current=rm.state(c);c.execute(update(rm.control).where(rm.control.c.id==1).values(capture_enabled=True))
        c.execute(rm.facts.panel_bootstrap.insert().values(tenant_id=current['tenant_id'],source_cursor=1,project_cursor=2,
            sources_done=True,projects_done=True,wave_cursor=3,waves_done=True,board_cursor=7654322,board_done=True,
            board_attempt_cursor=321,board_attempt_done=True,board_lane_cursor=456,board_lane_done=True))
        receipts=list(c.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        flags=list(c.execute(select(rm.routes)));controls=list(c.execute(select(rm.control)))
    sql=[]
    def capture(_c,_cursor,statement,*_args):sql.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    assert len(without_runtime_capture_ddl([s for s in sql if s.startswith(('create ','alter ','drop '))]))==5
    assert not any('from '+name+' ' in s or 'join '+name+' ' in s or 'update '+name+' ' in s
        for s in sql for name in ('objects','transfer_queue_items','transfer_lane_segments','console_read_contributions'))
    with engine.begin() as c:
        assert list(c.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<114 ORDER BY version')))==receipts
        assert list(c.execute(select(rm.routes)))==flags and list(c.execute(select(rm.control)))==controls
        row=c.execute(select(rm.facts.panel_bootstrap)).mappings().one()
        assert (row['board_cursor'],row['board_attempt_cursor'],row['board_lane_cursor'],row['board_queue_cursor'])==(7654322,321,456,0)
        assert row['board_done'] and row['board_attempt_done'] and row['board_lane_done'] and not row['board_queue_done']
        assert c.execute(select(frames.rows)).first() is None
        assert set(c.scalars(select(rm.facts.panel_jobs.c.family)))=={board.REPLAYS['transfer_queue_items'][2],rm.flight_capacity_inputs.FAMILY,'transfer-queue'}
        c.execute(update(rm.facts.panel_bootstrap).values(board_queue_cursor=999))
    migrate(engine,main.Base.metadata)
    with engine.connect() as c:assert c.scalar(select(rm.facts.panel_bootstrap.c.board_queue_cursor))==999


@pytest.mark.parametrize('backend',['sqlite','postgres'])
@pytest.mark.parametrize('damage',['table','index','cursor'])
def test_receipted_queue_family_is_never_silently_repaired(request,backend,damage):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as c:
        if damage=='table':frames.rows.drop(c)
        elif damage=='index':c.execute(text('DROP INDEX ix_flight_queue_priority'))
        else:c.execute(text('ALTER TABLE console_read_panel_bootstrap DROP COLUMN board_queue_cursor'))
    sql=[]
    def capture(_c,_cursor,statement,*_args):sql.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with pytest.raises(ProductionMigrationError):migrate(engine,main.Base.metadata)
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert not any(s.startswith(('create ','alter ','drop ','insert ','update ','delete ')) for s in sql)


def test_gc47_keeps_v46_policy_immutable_and_moves_only_known_cursors():
    engine=create_engine('sqlite+pysqlite:///:memory:');count=len(gc.NAMESPACE_TABLES_V46)
    with engine.begin() as c:
        gc.metadata.create_all(c)
        base=dict(namespace='retired',purpose='RETIRED',not_before=rm.now(),created_at=rm.now(),updated_at=rm.now(),
            state='WORKING',table_index=count+1,cursor_json='[7]',table_contract=gc.V46_TABLE_CONTRACT)
        c.execute(gc.checkpoints.insert(),[dict(base,execution_id='known'),dict(base,execution_id='table',table_index=count-1),
            dict(base,execution_id='done',state='DONE'),dict(base,execution_id='unknown',table_index=count+2),
            dict(base,execution_id='empty',table_index=count+2,cursor_json='[]')])
        gc.migrate_v46_checkpoints(c)
        result={r['execution_id']:r for r in c.execute(select(gc.checkpoints)).mappings()}
        assert result['known']['table_index']==count+2 and result['known']['cursor_json']=='[7]'
        assert result['known']['table_contract']==result['table']['table_contract']==result['empty']['table_contract']==gc.V47_TABLE_CONTRACT
        assert result['table']['table_index']==count-1 and result['empty']['table_index']==count+3
        assert result['done']['table_contract']==result['unknown']['table_contract']==gc.V46_TABLE_CONTRACT
    assert frames.rows.name not in gc.NAMESPACE_TABLES_V46 and gc._table(frames.rows.name) is frames.rows
