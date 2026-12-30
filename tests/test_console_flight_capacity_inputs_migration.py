"""Independent runtime expansion preserves already published inventory/panels."""
import json

import pytest
from sqlalchemy import create_engine,delete,event,select,text,update,tuple_

from app import main,console_read_models as rm,console_flight_capacity_inputs as inputs
from app import console_generation_cleanup as gc
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION,ProductionMigrationError
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_inputs import AT


def remove_runtime_capture(c):
    if c.dialect.name=='postgresql':
        c.execute(text('DROP TRIGGER IF EXISTS console_capture ON runtime_lane_measurements'))
        c.execute(text('DROP FUNCTION IF EXISTS console_capture_runtime_lane_measurements()'))
    else:
        for suffix in ('insert','update','delete','old_identity'):
            c.execute(text('DROP TRIGGER IF EXISTS console_capture_runtime_lane_measurements_'+suffix))


def without_runtime_capture_ddl(statements):
    """Only the independently added runtime hook may accompany old upgrades."""
    prefixes=('drop trigger if exists console_capture_runtime_lane_measurements_',
        'create trigger if not exists console_capture_runtime_lane_measurements_',
        'create or replace function console_capture_runtime_lane_measurements()',
        'drop trigger if exists console_capture on runtime_lane_measurements',
        'create trigger console_capture after insert or update or delete on runtime_lane_measurements',
        'alter table runtime_lane_measurements disable trigger console_capture',
        'alter table runtime_lane_measurements enable trigger console_capture')
    return [s for s in statements if not s.startswith(prefixes)]


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v116_preserves_inventory_panel_checkpoints_receipts_and_flags_without_history_reads(request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as c:
        inputs.metadata.drop_all(c);remove_runtime_capture(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=116'))
        current=rm.state(c);c.execute(update(rm.control).where(rm.control.c.id==1).values(capture_enabled=True,baseline_complete=True,state='SHADOW'))
        active=dict(c.execute(select(rm.control).where(rm.control.c.id==1)).mappings().one())
        c.execute(rm.control.insert().values(**dict(active,id=2,tenant_id='candidate',generation='b'*32)))
        c.execute(rm.bootstrap.insert().values(tenant_id=current['tenant_id'],entity_type='objects',cursor_id=7654322,enumerated=True))
        c.execute(rm.bootstrap.insert().values(tenant_id='candidate',entity_type='objects',cursor_id=12345,enumerated=True))
        c.execute(rm.facts.panel_bootstrap.insert().values(tenant_id=current['tenant_id'],source_cursor=65,project_cursor=20,
            sources_done=True,projects_done=True,wave_cursor=111,waves_done=True,board_cursor=7654322,board_done=True,
            board_attempt_cursor=321,board_attempt_done=True,board_lane_cursor=456,board_lane_done=True,
            board_queue_cursor=789,board_queue_done=True))
        panel=list(c.execute(select(rm.facts.panel_bootstrap)));controls=list(c.execute(select(rm.control)));routes=list(c.execute(select(rm.routes)))
        receipts=list(c.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    reads=[s for s in statements if s.startswith(('select ','with '))]
    assert not any('from '+name+' ' in s or 'join '+name+' ' in s for s in reads for name in (
        'objects','sources','transfer_queue_items','transfer_lane_segments','runtime_lane_measurements',
        'transfer_lane_measurements','console_read_contributions'))
    with engine.begin() as c:
        assert list(c.execute(select(rm.control)))==controls and list(c.execute(select(rm.routes)))==routes
        # Revision 152 republishes only project and wave panels.
        assert list(c.execute(select(rm.facts.panel_bootstrap)).mappings()) == [
            dict(row._mapping, project_cursor=0, projects_done=False, wave_cursor=0, waves_done=False)
            for row in panel]
        assert list(c.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<116 ORDER BY version')))==receipts
        root=rm.state(c)
        b={r['entity_type']:r for r in c.execute(select(rm.bootstrap).where(rm.bootstrap.c.tenant_id==current['tenant_id'])).mappings()}
        assert b['objects']['cursor_id']==7654322 and b['objects']['enumerated']
        assert b[inputs.RUNTIME]['cursor_id']==0 and not b[inputs.RUNTIME]['enumerated']
        candidate={r['entity_type']:r for r in c.execute(select(rm.bootstrap).where(rm.bootstrap.c.tenant_id=='candidate')).mappings()}
        assert candidate['objects']['cursor_id']==12345 and candidate['objects']['enumerated']
        assert candidate[inputs.RUNTIME]['cursor_id']==0 and not candidate[inputs.RUNTIME]['enumerated']
        assert set(c.scalars(select(rm.facts.panel_jobs.c.family)))=={inputs.FAMILY,'transfer-queue'}
        assert all(not r['done'] and r['cursor_id']==0 for r in c.execute(select(inputs.replays)).mappings())
        assert c.scalar(select(rm.facts.checkpoint.c.done).where(rm.facts.checkpoint.c.entity_type==inputs.RUNTIME))
        assert c.execute(select(inputs.observations)).first() is None and c.execute(select(inputs.owners)).first() is None
        c.execute(update(inputs.replays).where(inputs.replays.c.entity_type=='sources').values(cursor_id=17))
        c.execute(text("INSERT INTO runtime_lane_measurements (observed_at,aggregate_mbps,active_workers) VALUES(:at,2,1)"),dict(at=AT))
        assert c.scalar(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type==inputs.RUNTIME)) is not None
    migrate(engine,main.Base.metadata)
    with engine.connect() as c:assert set(c.scalars(select(inputs.replays.c.cursor_id).where(inputs.replays.c.entity_type=='sources')))=={17}


@pytest.mark.parametrize('backend',['sqlite','postgres'])
@pytest.mark.parametrize('damage',['all','partial','index'])
def test_v116_receipt_refuses_any_silent_repair_before_writes(request,backend,damage):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as c:
        if damage=='all':inputs.metadata.drop_all(c)
        elif damage=='partial':inputs.observations.drop(c)
        else:c.execute(text('DROP INDEX ix_flight_capacity_source'))
    statements=[]
    def capture(_c,_cursor,sql,*_args):statements.append(sql.lower().lstrip())
    event.listen(engine,'before_cursor_execute',capture)
    try:
        with pytest.raises(ProductionMigrationError,match='Flight capacity input'):migrate(engine,main.Base.metadata)
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert not any(s.startswith(('create ','alter ','drop ','insert ','update ','delete ')) for s in statements)


def test_gc49_keeps_v48_contract_and_translates_only_known_live_positions():
    engine=create_engine('sqlite+pysqlite:///:memory:');count=len(gc.NAMESPACE_TABLES_V48)
    with engine.begin() as c:
        gc.metadata.create_all(c)
        base=dict(namespace='retired',purpose='RETIRED',not_before=rm.now(),created_at=rm.now(),updated_at=rm.now(),
            state='WORKING',table_index=count+1,cursor_json='[7]',table_contract=gc.V48_TABLE_CONTRACT)
        c.execute(gc.checkpoints.insert(),[dict(base,execution_id='known'),dict(base,execution_id='table',table_index=count-1),
            dict(base,execution_id='done',state='DONE'),dict(base,execution_id='unknown',table_index=count+2),
            dict(base,execution_id='empty',table_index=count+2,cursor_json='[]')])
        gc.migrate_v48_checkpoints(c)
        result={r['execution_id']:r for r in c.execute(select(gc.checkpoints)).mappings()}
        assert result['known']['table_index']==count+4 and result['known']['cursor_json']=='[7]'
        assert result['known']['table_contract']==result['table']['table_contract']==result['empty']['table_contract']==gc.V49_TABLE_CONTRACT
        assert result['table']['table_index']==count-1 and result['empty']['table_index']==count+5
        assert result['done']['table_contract']==result['unknown']['table_contract']==gc.V48_TABLE_CONTRACT
    for name,table in inputs.metadata.tables.items():assert gc._table(name) is table and name not in gc.NAMESPACE_TABLES_V48


def test_postgres_positive_and_owner_seeks_do_not_filter_or_sort_large_other_histories(pricing_postgres,record_testsuite_property):
    engine=pricing_postgres
    with engine.begin() as c:
        inputs.install(c)
        for kind,source in ((inputs.RUNTIME,None),(inputs.SOURCE,1),(inputs.SOURCE,2)):
            c.execute(text("""INSERT INTO console_flight_capacity_observations
                (tenant_id,entity_type,entity_id,protocol,classification,source_id,observed_at,mbps)
                SELECT 'test',:kind,n+:offset,1,'POSITIVE',:source,TIMESTAMPTZ '2026-10-01 00:00:00+00'+n*interval '1 second',n
                FROM generate_series(1,20000)n"""),dict(kind=kind,source=source,offset=20000 if source==2 else 0))
        c.execute(text("""INSERT INTO console_flight_capacity_owners (tenant_id,source_id,protocol,valid,project_id)
            SELECT 'test',n,1,true,CASE WHEN n<=20000 THEN 1 ELSE 2 END FROM generate_series(1,40000)n"""))
        c.exec_driver_sql('ANALYZE console_flight_capacity_observations');c.exec_driver_sql('ANALYZE console_flight_capacity_owners')
        t=inputs.observations
        queries=[('runtime',select(t).where(t.c.tenant_id=='test',t.c.entity_type==inputs.RUNTIME,t.c.classification=='POSITIVE')
            .order_by(t.c.observed_at.desc(),t.c.entity_id.desc()).limit(8),'ix_flight_capacity_observed'),
            ('source',select(t).where(t.c.tenant_id=='test',t.c.entity_type==inputs.SOURCE,t.c.classification=='POSITIVE',t.c.source_id==1)
            .order_by(t.c.observed_at.desc(),t.c.entity_id.desc()).limit(8),'ix_flight_capacity_source'),
            ('owners',select(inputs.owners).where(inputs.owners.c.tenant_id=='test',inputs.owners.c.project_id==1,inputs.owners.c.source_id>19000)
            .order_by(inputs.owners.c.source_id).limit(8),'ix_flight_capacity_project')]
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        for name,query,index in queries:
            sql=str(query.compile(dialect=c.dialect,compile_kwargs={'literal_binds':True}))
            plan=c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            assert any(n.get('Index Name')==index for n in nodes(plan)),(name,plan)
            assert not any(n['Node Type'] in ('Seq Scan','Sort','Incremental Sort') or n.get('Rows Removed by Filter',0) for n in nodes(plan)),(name,plan)
            assert plan['Actual Rows']==8 and plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)<32,(name,plan)
            record_testsuite_property('flight_capacity_'+name,json.dumps(plan,sort_keys=True))
