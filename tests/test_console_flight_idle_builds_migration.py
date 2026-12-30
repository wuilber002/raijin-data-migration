"""Idle metadata is inactive, additive and cannot silently repair a receipt."""
import json
from datetime import timedelta

import pytest
from sqlalchemy import create_engine,event,select,text,tuple_,update

from app import main,console_read_models as rm,console_flight_idle_builds as idle
from app import console_generation_cleanup as gc
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION,ProductionMigrationError
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_inputs import AT


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v117_adds_only_empty_control_and_index_without_changing_progress_or_flags(request,backend):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as c:
        idle.metadata.drop_all(c);c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=117'))
        current=rm.state(c)
        c.execute(update(rm.control).values(capture_enabled=True,baseline_complete=True,state='SHADOW'))
        c.execute(rm.bootstrap.insert().values(tenant_id=current['tenant_id'],entity_type='objects',cursor_id=7654322,enumerated=True))
        c.execute(rm.facts.panel_bootstrap.insert().values(tenant_id=current['tenant_id'],source_cursor=65,project_cursor=20,
            sources_done=True,projects_done=True,wave_cursor=111,waves_done=True,board_cursor=7654322,board_done=True,
            board_attempt_cursor=321,board_attempt_done=True,board_lane_cursor=456,board_lane_done=True,
            board_queue_cursor=789,board_queue_done=True))
        tables=(rm.control,rm.routes,rm.bootstrap,rm.facts.panel_bootstrap,rm.facts.panel_jobs)
        before={t.name:list(c.execute(select(t))) for t in tables}
        receipts=list(c.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    assert len([s for s in statements if s.startswith(('create ','alter ','drop '))])==2
    assert not any('from '+name+' ' in s or 'join '+name+' ' in s for s in statements for name in (
        'objects','transfer_queue_items','transfer_lane_segments','transfer_dispatch_batches','console_read_contributions'))
    with engine.connect() as c:
        from queue_migration_checks import assert_queue_republication
        assert_queue_republication(c, tables, before)
        assert list(c.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<117 ORDER BY version')))==receipts
        assert c.execute(select(idle.jobs)).first() is None
    migrate(engine,main.Base.metadata)


@pytest.mark.parametrize('backend',['sqlite','postgres'])
@pytest.mark.parametrize('damage',['table','index'])
def test_v117_receipt_refuses_missing_control_or_index_before_any_write(request,backend,damage):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as c:
        if damage=='table':idle.metadata.drop_all(c)
        else:c.execute(text('DROP INDEX ix_flight_idle_due'))
    statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(sql.lower().lstrip())
    event.listen(engine,'before_cursor_execute',record)
    try:
        with pytest.raises(ProductionMigrationError,match='Flight idle'):migrate(engine,main.Base.metadata)
    finally:event.remove(engine,'before_cursor_execute',record)
    assert not any(s.startswith(('create ','alter ','drop ','update ','insert ','delete ')) for s in statements)


def test_gc50_preserves_v49_contract_and_translates_only_known_live_positions():
    engine=create_engine('sqlite+pysqlite:///:memory:');count=len(gc.NAMESPACE_TABLES_V49)
    with engine.begin() as c:
        gc.metadata.create_all(c)
        base=dict(namespace='retired',purpose='RETIRED',not_before=rm.now(),created_at=rm.now(),updated_at=rm.now(),
            state='WORKING',table_index=count+1,cursor_json='[7]',table_contract=gc.V49_TABLE_CONTRACT)
        c.execute(gc.checkpoints.insert(),[dict(base,execution_id='known'),dict(base,execution_id='table',table_index=count-1),
            dict(base,execution_id='done',state='DONE'),dict(base,execution_id='unknown',table_index=count+2),
            dict(base,execution_id='empty',table_index=count+2,cursor_json='[]')])
        gc.migrate_v49_checkpoints(c)
        result={r['execution_id']:r for r in c.execute(select(gc.checkpoints)).mappings()}
        assert result['known']['table_index']==count+2 and result['known']['cursor_json']=='[7]'
        assert result['known']['table_contract']==result['table']['table_contract']==result['empty']['table_contract']==gc.V50_TABLE_CONTRACT
        assert result['table']['table_index']==count-1 and result['empty']['table_index']==count+3
        assert result['done']['table_contract']==result['unknown']['table_contract']==gc.V49_TABLE_CONTRACT
    assert gc.NAMESPACE_TABLES_V50[:-1]==gc.NAMESPACE_TABLES_V49
    assert gc._table(idle.jobs.name) is idle.jobs


def test_postgres_idle_probes_use_natural_seeks_amid_large_competing_histories(pricing_postgres,record_testsuite_property):
    engine=pricing_postgres;point='a'*32;other='b'*32
    with engine.begin() as c:
        for metadata in (idle.metadata,idle.contexts.metadata,idle.frames.metadata,
                         idle.links.metadata,idle.source.metadata,
                         idle.lane.metadata):
            metadata.create_all(c)
        for owner in (1,2):
            c.execute(text("""INSERT INTO console_completion_context_rows
                (tenant_id,generation,entity_type,entity_id,protocol,present,valid,member,source_id,payload_json)
                SELECT 'seek',:point,'transfer_queue_items',n+:offset,1,true,true,false,:owner,'{}'
                FROM generate_series(1,20000)n"""),dict(point=point,owner=owner,offset=(owner-1)*20000))
            c.execute(text("""INSERT INTO console_completion_frame_rows
                (tenant_id,generation,entity_type,entity_id,protocol,present,source_id,started_at)
                SELECT 'seek',:point,'transfer_dispatch_batches',n+:offset,1,true,:owner,
                    :at+ n*interval '1 second' FROM generate_series(1,20000)n"""),
                dict(point=point,owner=owner,offset=(owner-1)*20000,at=AT))
            c.execute(text("""INSERT INTO console_completion_queue_links
                (tenant_id,generation,segment_id,protocol,present,valid,queue_id,started_at)
                SELECT 'seek',:point,n+:offset,1,true,true,:owner,:at+n*interval '1 second'
                FROM generate_series(1,20000)n"""),dict(point=point,owner=owner,offset=(owner-1)*20000,at=AT))
            c.execute(text("""INSERT INTO console_source_completion_queues
                (tenant_id,generation,queue_id,protocol,available_at,attempts,links_done,max_segment_at,prefix_ready,prefix_max_segment_at)
                SELECT 'seek',:point,n,2,:at+n*interval '1 second',0,true,:at,true,:at
                FROM generate_series(1,20000)n"""),dict(point=point if owner==1 else other,at=AT))
            c.execute(text("""INSERT INTO console_flight_lane_windows
                (tenant_id,generation,kind,entity_id,protocol,source_id,
                 started_at,completed_at,payload_json)
                SELECT 'seek',:point,'MERGED',n+:offset,1,:owner,
                    :at+n*interval '1 second',:at+n*interval '1 second'+interval '500 milliseconds','{}'
                FROM generate_series(1,20000)n"""),
                dict(point=point,owner=owner,offset=(owner-1)*20000,at=AT))
        c.execute(text("""INSERT INTO console_flight_idle_builds
            (tenant_id,generation,protocol,root_generation,source_id,source_version,sampled_at,state,phase,control_json)
            SELECT 'seek',md5(n::text),1,:point,1,1,:at,
                CASE WHEN n=20000 THEN 'CAPTURING' ELSE 'DONE' END,'DONE','{}'
            FROM generate_series(1,20000)n"""),dict(point=point,at=AT))
        for table in (idle.jobs,idle.contexts.copies,idle.frames.copies,
                      idle.links.rows,idle.source.queues,idle.lane.intervals):
            c.exec_driver_sql('ANALYZE '+table.name)
        t=idle.contexts.copies
        probes=[('idle_source_capture',select(t.c.entity_id).where(t.c.tenant_id=='seek',t.c.generation==point,
            t.c.entity_type==idle.QUEUE,t.c.source_id==1,t.c.entity_id>19000).order_by(t.c.entity_id).limit(8),
            'ix_console_completion_context_owner',8)]
        t=idle.links.rows
        probes.append(('idle_reverse_link',select(t.c.segment_id).where(t.c.tenant_id=='seek',t.c.generation==point,
            t.c.queue_id==1,t.c.segment_id>19000,t.c.segment_id<=20000).order_by(t.c.segment_id).limit(8),
            'ix_completion_queue_links_parent',8))
        t=idle.source.queues
        probes.append(('idle_prefix_predecessor',select(t.c.prefix_max_segment_at).where(t.c.tenant_id=='seek',t.c.generation==point,
            t.c.available_at<=AT+timedelta(seconds=19000),t.c.prefix_ready.is_(True))
            .order_by(t.c.available_at.desc(),t.c.queue_id.desc()).limit(1),'ix_completion_source_queue_availability',1))
        t=idle.frames.copies
        probes.append(('idle_first_decision',select(t).where(t.c.tenant_id=='seek',t.c.generation==point,t.c.entity_type==idle.BATCH,
            t.c.source_id==1,t.c.present.is_(True),t.c.started_at>=AT+timedelta(seconds=19000))
            .order_by(t.c.started_at,t.c.entity_id).limit(1),'ix_console_completion_frame_time',1))
        t=idle.jobs
        probes.append(('idle_due',select(t.c.generation,t.c.protocol).where(t.c.tenant_id=='seek',t.c.root_generation==point,
            t.c.state=='CAPTURING').order_by(t.c.generation).limit(2),'ix_flight_idle_due',1))
        t=idle.lane.intervals
        probes.append(('attached_idle_windows',select(t.c.entity_id).where(
            t.c.tenant_id=='seek',t.c.generation==point,t.c.kind=='MERGED',
            t.c.source_id==2,
            tuple_(t.c.started_at,t.c.completed_at,t.c.entity_id)>
                tuple_(AT+timedelta(seconds=19000),
                       AT+timedelta(seconds=19000,milliseconds=500),39000))
            .order_by(t.c.started_at,t.c.completed_at,t.c.entity_id).limit(8),
            'ix_flight_lane_window_order',8))
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        for name,query,index,expected in probes:
            sql=str(query.compile(dialect=c.dialect,compile_kwargs={'literal_binds':True}))
            plan=c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            assert any(n.get('Index Name')==index for n in nodes(plan)),plan
            assert not any(n['Node Type'] in ('Seq Scan','Sort','Incremental Sort') or n.get('Rows Removed by Filter',0)
                for n in nodes(plan)),plan
            assert plan['Actual Rows']==expected and plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)<32,plan
            record_testsuite_property(name,json.dumps(plan,sort_keys=True))
