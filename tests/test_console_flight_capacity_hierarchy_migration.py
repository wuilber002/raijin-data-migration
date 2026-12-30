"""Empty150, immutable149, bounded Root metadata and GC55 contract."""
import pytest
from sqlalchemy import event,select,text,update

from app import main,console_read_models as rm,console_flight_capacity_hierarchy as h
from app import production_migrations as migrations,console_generation_cleanup as gc
from test_console_flight_retention_migration import database
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_inputs import AT


def test_upgrade149_only_installs_empty_hierarchy_without_inputs_replay_jobs_or_rollout(database):
    with database.begin() as c:
        h.metadata.drop_all(c);c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=150'))
        c.execute(update(rm.control).values(state='SHADOW',capture_enabled=True,baseline_complete=True,version=87654))
        current=rm.state(c);point='c'*32
        c.execute(h.source.jobs.insert().values(tenant_id=current['tenant_id'],generation=point,protocol=1,
            root_generation=current['generation'],source_id=1,source_version=12,sampled_at=AT,configured_mbps=25,
            state='ABORTED',phase='LIVE',frontier=999,after_id=0,copies_count=1,read_work=0,seen=0,live_sum=0))
        c.execute(h.source.copies.insert().values(tenant_id=current['tenant_id'],generation=point,entity_id=1,protocol=1,present=False))
        c.execute(h.source.capture.jobs.insert().values(tenant_id=current['tenant_id'],generation=point,protocol=1,
            root_generation=current['generation'],source_id=1,source_version=12,sampled_at=AT,state='ABORTED',seal_version=1,
            kind_index=0,frontiers_json=rm.dumps(dict.fromkeys(h.source.capture.KINDS,999)),
            cursors_json=rm.dumps(dict.fromkeys(h.source.capture.KINDS,0)),limit_mbps=777))
        tables=(rm.control,rm.bootstrap,rm.routes,rm.facts.panel_jobs,h.source.jobs,h.source.copies,h.source.capture.jobs,
            h.capacity.jobs,h.capacity.copies)
        before={t.name:list(c.execute(select(t))) for t in tables}
        receipts=list(c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
    statements=[]
    def trace(_c,_cur,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(database,'before_cursor_execute',trace)
    try:
        assert migrations.migrate(database,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
        assert migrations.migrate(database,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
    finally:event.remove(database,'before_cursor_execute',trace)
    assert len([s for s in statements if s.startswith(('create ','alter ','drop '))])==3
    assert not any('from '+t+' ' in s or 'join '+t+' ' in s for s in statements for t in (
        'objects','sources','waves','transfer_queue_items','console_read_contributions',
        'console_flight_capacity_observations','console_flight_live_inputs'))
    with database.connect() as c:
        from queue_migration_checks import assert_queue_republication
        assert_queue_republication(c, tables, before)
        assert list(c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<=149 ORDER BY version')))==receipts
        assert not c.execute(select(h.jobs)).first()


@pytest.mark.parametrize('damage',['table','column','index','receipt'])
def test_receipted_hierarchy_damage_is_refused_before_any_write(database,damage):
    with database.begin() as c:
        if damage=='table':h.jobs.drop(c)
        elif damage=='column':c.exec_driver_sql('ALTER TABLE console_flight_capacity_hierarchies RENAME COLUMN source_generation TO unknown_owner')
        elif damage=='index':c.exec_driver_sql('DROP INDEX ix_flight_hierarchy_source')
        else:c.execute(text('DELETE FROM raijin_schema_revisions WHERE version=149'))
    statements=[]
    def trace(_c,_cur,sql,*_args):statements.append(sql.lstrip().lower())
    event.listen(database,'before_cursor_execute',trace)
    try:
        with pytest.raises(migrations.ProductionMigrationError):migrations.migrate(database,main.Base.metadata)
    finally:event.remove(database,'before_cursor_execute',trace)
    assert not any(s.startswith(('create ','alter ','drop ','insert ','update ','delete ')) for s in statements)


def test_gc55_translates_only_known54_checkpoints_and_preserves_completed_or_unknown(database):
    with database.begin() as c:
        count=len(gc.NAMESPACE_TABLES_V54)
        base=dict(namespace='old',purpose='RETIRED',state='WORKING',table_contract=gc.V54_TABLE_CONTRACT,
            table_index=count+3,cursor_json='[7]',not_before=AT,created_at=AT,updated_at=AT)
        for key,changes in (('known',{}),('prefix',dict(table_index=count-1)),('unknown',dict(table_index=count+2)),('done',dict(state='DONE'))):
            c.execute(gc.checkpoints.insert().values(execution_id=key,**dict(base,**changes)))
        gc.migrate_v54_checkpoints(c)
        values={r['execution_id']:r for r in c.execute(select(gc.checkpoints)).mappings()}
        assert values['known']['table_index']==count+4 and values['known']['cursor_json']=='[7]'
        assert values['prefix']['table_index']==count-1
        assert values['known']['table_contract']==values['prefix']['table_contract']==gc.V55_TABLE_CONTRACT
        assert values['unknown']['table_contract']==values['done']['table_contract']==gc.V54_TABLE_CONTRACT
    assert gc.NAMESPACE_TABLES_V55[:-1]==gc.NAMESPACE_TABLES_V54 and gc._table(h.jobs.name) is h.jobs


def test_exact_runtime_witness_and_coowner_references_seek_without_history_scan(pricing_postgres,record_testsuite_property):
    engine=pricing_postgres
    with engine.begin() as c:
        h.install(c);h.capacity.inputs.install(c)
        c.execute(text('''INSERT INTO console_flight_capacity_observations
            (tenant_id,entity_type,entity_id,protocol,classification,observed_at,mbps)
            SELECT 'seek','runtime_lane_measurements',n,1,'POSITIVE',:at+n*interval '1 second',n
            FROM generate_series(1,40000)n'''),dict(at=AT))
        c.execute(text('''INSERT INTO console_flight_capacity_hierarchies
            (tenant_id,generation,protocol,root_generation,source_id,source_version,sampled_at,configured_mbps,
             state,phase,mode,project_id,source_generation,profile_json)
            SELECT tenant,lpad(to_hex(n),32,'0'),99,:root,1,1,:at,25,'ABORTED','PROJECT','PROJECT',7,
                lpad(to_hex(n),32,'0'),'null'
            FROM generate_series(1,10000)n CROSS JOIN (VALUES ('seek'),('other'))t(tenant)'''),dict(root='a'*32,at=AT))
        for table in (h.jobs,h.capacity.inputs.observations):c.exec_driver_sql('ANALYZE '+table.name)
        current=dict(tenant_id='seek');point=f'{9000:032x}'
        assert h.protects(c,current,point) and h.protects(c,current,point,source_point=True)
        queries=(('runtime',h._witness_query(current)),('parent',h._reference_query(current,point)),
            ('source',h._reference_query(current,point,source_point=True)))
        for name,query in queries:
            sql=str(query.compile(dialect=c.dialect,compile_kwargs=dict(literal_binds=True)))
            plan=c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            def nodes(item):
                yield item
                for child in item.get('Plans',[]):yield from nodes(child)
            assert plan['Actual Rows']==1 and any('Index' in n['Node Type'] for n in nodes(plan)),plan
            assert all(n['Node Type'] not in ('Sort','Seq Scan') and not n.get('Rows Removed by Filter',0) for n in nodes(plan)),plan
            blocks=plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)
            assert blocks<=8,plan
            record_testsuite_property('hierarchy_'+name+'_blocks',blocks)
