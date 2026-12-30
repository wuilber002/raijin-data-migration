"""v115 installs empty calibration metadata, without source-history replay."""
import json

import pytest
from sqlalchemy import create_engine,event,select,text,update,tuple_

from app import main,console_read_models as rm,console_flight_source_capacity as capacity
from app import console_generation_cleanup as gc
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION,ProductionMigrationError
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_inputs import AT


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v115_adds_only_empty_metadata_and_preserves_all_existing_progress_and_approvals(request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as c:
        capacity.metadata.drop_all(c);c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=115'))
        current=rm.state(c);c.execute(update(rm.control).where(rm.control.c.id==1).values(capture_enabled=True))
        c.execute(rm.facts.panel_bootstrap.insert().values(tenant_id=current['tenant_id'],source_cursor=1,project_cursor=2,
            sources_done=True,projects_done=True,wave_cursor=3,waves_done=True,board_cursor=7654322,board_done=True,
            board_attempt_cursor=321,board_attempt_done=True,board_lane_cursor=456,board_lane_done=True,
            board_queue_cursor=789,board_queue_done=True))
        receipts=list(c.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        controls=list(c.execute(select(rm.control)));routes=list(c.execute(select(rm.routes)))
        cursors=list(c.execute(select(rm.facts.panel_bootstrap)))
    statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    assert len(without_runtime_capture_ddl([s for s in statements if s.startswith(('create ','alter ','drop '))]))==4
    assert not any('from '+name+' ' in s or 'join '+name+' ' in s or 'update '+name+' ' in s for s in statements
        for name in ('objects','transfer_queue_items','transfer_lane_segments','runtime_lane_measurements',
            'transfer_lane_measurements','console_read_contributions'))
    with engine.connect() as c:
        assert list(c.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<115 ORDER BY version')))==receipts
        assert list(c.execute(select(rm.control)))==controls and list(c.execute(select(rm.routes)))==routes
        # Revision 152 republishes only project and wave panels.
        assert list(c.execute(select(rm.facts.panel_bootstrap)).mappings()) == [
            dict(row._mapping, project_cursor=0, projects_done=False, wave_cursor=0, waves_done=False)
            for row in cursors]
        assert set(c.scalars(select(rm.facts.panel_jobs.c.family)))=={rm.flight_capacity_inputs.FAMILY,'transfer-queue'}
        for t in capacity.metadata.sorted_tables:assert c.execute(select(t)).first() is None
    migrate(engine,main.Base.metadata)


@pytest.mark.parametrize('backend',['sqlite','postgres'])
@pytest.mark.parametrize('damage',['all','partial','index'])
def test_receipted_source_capacity_is_never_repaired_silently(request,backend,damage):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as c:
        if damage=='all':capacity.metadata.drop_all(c)
        elif damage=='partial':capacity.winners.drop(c)
        else:c.execute(text('DROP INDEX ix_flight_capacity_time'))
    statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(sql.lower().lstrip())
    event.listen(engine,'before_cursor_execute',record)
    try:
        with pytest.raises(ProductionMigrationError,match='Source flight capacity'):migrate(engine,main.Base.metadata)
    finally:event.remove(engine,'before_cursor_execute',record)
    assert not any(s.startswith(('create ','alter ','drop ','update ','insert ','delete ')) for s in statements)


def test_gc48_preserves_old_contract_and_moves_only_known_live_v47_positions():
    engine=create_engine('sqlite+pysqlite:///:memory:');count=len(gc.NAMESPACE_TABLES_V47)
    with engine.begin() as c:
        gc.metadata.create_all(c)
        base=dict(namespace='retired',purpose='RETIRED',not_before=rm.now(),created_at=rm.now(),updated_at=rm.now(),
            state='WORKING',table_index=count+1,cursor_json='[7]',table_contract=gc.V47_TABLE_CONTRACT)
        c.execute(gc.checkpoints.insert(),[dict(base,execution_id='known'),dict(base,execution_id='table',table_index=count-1),
            dict(base,execution_id='done',state='DONE'),dict(base,execution_id='unknown',table_index=count+2),
            dict(base,execution_id='empty',table_index=count+2,cursor_json='[]')])
        gc.migrate_v47_checkpoints(c)
        result={r['execution_id']:r for r in c.execute(select(gc.checkpoints)).mappings()}
        assert result['known']['table_index']==count+3 and result['known']['cursor_json']=='[7]'
        assert result['known']['table_contract']==result['table']['table_contract']==result['empty']['table_contract']==gc.V48_TABLE_CONTRACT
        assert result['table']['table_index']==count-1 and result['empty']['table_index']==count+4
        assert result['done']['table_contract']==result['unknown']['table_contract']==gc.V47_TABLE_CONTRACT
    assert not set(capacity.metadata.tables)&set(gc.NAMESPACE_TABLES_V47)
    for name,table in capacity.metadata.tables.items():assert gc._table(name) is table


def test_postgres_union_ignores_large_invalid_and_foreign_ranges_by_index(pricing_postgres,record_testsuite_property):
    engine=pricing_postgres
    with engine.begin() as c:
        capacity.install(c)
        for generation,valid in (('a'*32,True),('b'*32,True),('c'*32,False)):
            c.execute(text("""INSERT INTO console_flight_capacity_winners
                (tenant_id,generation,queue_id,protocol,segment_id,started_at,completed_at,size_bytes,valid)
                SELECT 'test',:generation,n,1,n,TIMESTAMPTZ '2026-10-01 00:00:00+00'+n*interval '1 second',
                    TIMESTAMPTZ '2026-10-01 00:00:01+00'+n*interval '1 second',1,:valid
                    FROM generate_series(1,20000)n"""),dict(generation=generation,valid=valid))
        c.exec_driver_sql('ANALYZE console_flight_capacity_winners')
        t=capacity.winners;boundary=AT.replace(year=2026,month=10,day=1,hour=0,minute=0,second=0,microsecond=0)
        from datetime import timedelta
        query=select(t).where(t.c.tenant_id=='test',t.c.generation=='a'*32,t.c.valid.is_(True),
            tuple_(t.c.started_at,t.c.segment_id)>(boundary+timedelta(seconds=19000),19000)).order_by(t.c.started_at,t.c.segment_id).limit(8)
        sql=str(query.compile(dialect=c.dialect,compile_kwargs={'literal_binds':True}))
        plan=c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        assert any(n.get('Index Name')=='ix_flight_capacity_time' for n in nodes(plan)),plan
        assert not any(n['Node Type'] in ('Seq Scan','Sort','Incremental Sort') or n.get('Rows Removed by Filter',0) for n in nodes(plan)),plan
        assert plan['Actual Rows']==8 and plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)<32,plan
        record_testsuite_property('flight_source_capacity_union',json.dumps(plan,sort_keys=True))
