"""Empty149, immutable148 and bounded typed source basis storage."""
from datetime import timedelta

import pytest
from sqlalchemy import event,select,text,update

from app import main,console_read_models as rm,console_flight_capacity_basis as basis
from app import production_migrations as migrations,console_generation_cleanup as gc
from test_console_flight_retention_migration import database
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_inputs import AT


def test_upgrade148_is_empty_and_preserves_root_flags_receipts_jobs_and_cursors(database):
    with database.begin() as c:
        basis.metadata.drop_all(c);c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=149'))
        c.execute(update(rm.control).values(capture_enabled=True,state='SHADOW',baseline_complete=True,version=8765))
        tables=(rm.control,rm.bootstrap,rm.routes,rm.facts.panel_jobs)
        before={t.name:list(c.execute(select(t))) for t in tables}
        receipts=list(c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
    statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(database,'before_cursor_execute',record)
    try:
        assert migrations.migrate(database,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
        assert migrations.migrate(database,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
    finally:event.remove(database,'before_cursor_execute',record)
    assert len([s for s in statements if s.startswith(('create ','alter ','drop '))])==4
    assert not any('from '+t+' ' in s or 'join '+t+' ' in s for s in statements for t in (
        'objects','sources','waves','transfer_queue_items','transfer_lane_segments','console_read_contributions','console_flight_live_inputs'))
    with database.connect() as c:
        assert list(c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<=148 ORDER BY version')))==receipts
        from queue_migration_checks import assert_queue_republication
        assert_queue_republication(c, tables, before)
        assert not c.execute(select(basis.jobs)).first() and not c.execute(select(basis.copies)).first()


@pytest.mark.parametrize('damage',['table','column','index','receipt'])
def test_receipted_basis_is_never_repaired_or_adopted_before_mutation(database,damage):
    with database.begin() as c:
        if damage=='table':basis.copies.drop(c)
        elif damage=='column':c.exec_driver_sql('ALTER TABLE console_flight_capacity_bases RENAME COLUMN live_sum TO unknown_sum')
        elif damage=='index':c.exec_driver_sql('DROP INDEX ix_flight_basis_time')
        else:c.execute(text('DELETE FROM raijin_schema_revisions WHERE version=148'))
    statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(sql.lstrip().lower())
    event.listen(database,'before_cursor_execute',record)
    try:
        with pytest.raises(migrations.ProductionMigrationError):migrations.migrate(database,main.Base.metadata)
    finally:event.remove(database,'before_cursor_execute',record)
    assert not any(s.startswith(('create ','alter ','drop ','insert ','update ','delete ')) for s in statements)


def test_gc54_preserves_prior_contracts_and_translates_only_known53_positions(database):
    with database.begin() as c:
        count=len(gc.NAMESPACE_TABLES_V53)
        base=dict(namespace='old',purpose='RETIRED',state='WORKING',table_contract=gc.V53_TABLE_CONTRACT,
            table_index=count+3,cursor_json='[7]',not_before=AT,created_at=AT,updated_at=AT)
        for key,changes in (('known',{}),('prefix',dict(table_index=count-1)),('unknown',dict(table_index=count+2)),('done',dict(state='DONE'))):
            c.execute(gc.checkpoints.insert().values(execution_id=key,**dict(base,**changes)))
        gc.migrate_v53_checkpoints(c)
        values={r['execution_id']:r for r in c.execute(select(gc.checkpoints)).mappings()}
        assert values['known']['table_index']==count+5 and values['known']['cursor_json']=='[7]'
        assert values['prefix']['table_index']==count-1
        assert values['known']['table_contract']==values['prefix']['table_contract']==gc.V54_TABLE_CONTRACT
        assert values['unknown']['table_contract']==values['done']['table_contract']==gc.V53_TABLE_CONTRACT
    assert gc.NAMESPACE_TABLES_V54[:-2]==gc.NAMESPACE_TABLES_V53
    assert gc._table(basis.copies.name) is basis.copies and gc._table(basis.jobs.name) is basis.jobs


def test_exact_basis_temporal_pages_and_retained_headers_use_natural_bounded_seeks(pricing_postgres,record_testsuite_property):
    engine=pricing_postgres
    with engine.begin() as c:
        basis.install(c);basis.live.install(c)
        c.execute(text('''INSERT INTO console_flight_live_inputs
            (tenant_id,entity_id,protocol,classification,source_id,progress_at,mbps)
            SELECT 'seek',n,1,'VALID',CASE WHEN n%2=0 THEN 1 ELSE 2 END,:at+n*interval '1 second',n
            FROM generate_series(1,40000)n'''),dict(at=AT))
        c.execute(text('''INSERT INTO console_flight_basis_images
            (tenant_id,generation,entity_id,protocol,present,source_id,progress_at,mbps)
            SELECT tenant_id,:point,entity_id,1,true,source_id,progress_at,mbps FROM console_flight_live_inputs'''),dict(point='b'*32))
        c.execute(text('''INSERT INTO console_flight_capacity_bases
            (tenant_id,generation,protocol,root_generation,source_id,source_version,sampled_at,configured_mbps,state,phase,
             frontier,after_id,copies_count,read_work,seen,live_sum)
            SELECT tenant,lpad(to_hex(n),32,'0'),1,:root,1,1,:at,0,'DONE','DONE',40000,0,0,0,0,0
            FROM generate_series(1,10000)n CROSS JOIN (VALUES ('seek'),('other'))t(tenant)'''),dict(root='a'*32,at=AT))
        for t in (basis.jobs,basis.copies,basis.live.rows):c.exec_driver_sql('ANALYZE '+t.name)
        current=dict(tenant_id='seek')
        job=dict(generation='b'*32,source_id=1,sampled_at=AT+timedelta(seconds=39000),after_at=AT+timedelta(seconds=38900),after_id=38900)
        queries=[('live',basis._query(current,job,copied=False,limit=8)),('images',basis._query(current,job,copied=True,limit=8)),('headers',basis._headers(current))]
        for name,query in queries:
            sql=str(query.compile(dialect=c.dialect,compile_kwargs=dict(literal_binds=True)))
            plan=c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            def nodes(item):
                yield item
                for child in item.get('Plans',[]):yield from nodes(child)
            assert plan['Actual Rows']==8 and any('Index' in n['Node Type'] for n in nodes(plan)),plan
            assert all(n['Node Type'] not in ('Sort','Seq Scan') and not n.get('Rows Removed by Filter',0) for n in nodes(plan)),plan
            blocks=plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)
            assert blocks<=16,plan
            record_testsuite_property('capacity_basis_'+name+'_blocks',blocks)
