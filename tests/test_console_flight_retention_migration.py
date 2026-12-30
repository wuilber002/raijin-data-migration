"""Empty147, immutable146 receipts and paid GC52 namespace compatibility."""
import pytest
from sqlalchemy import create_engine,event,select,text,update

from app import main,console_read_models as rm,console_flight_retention as retention
from app import console_generation_cleanup as cleanup,production_migrations as migrations
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_inputs import AT


@pytest.fixture(params=['sqlite','postgresql'])
def database(request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrations.migrate(engine,main.Base.metadata)
    return engine


def test_upgrade146_only_adds_empty_retirement_family_preserving_routes_cursors_and_receipts(database):
    with database.begin() as c:
        retention.metadata.drop_all(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=147'))
        c.execute(update(rm.control).values(capture_enabled=True,state='SHADOW',baseline_complete=True,version=42))
        current=rm.state(c)
        c.execute(rm.bootstrap.insert().values(tenant_id=current['tenant_id'],entity_type='objects',cursor_id=7654322,enumerated=True))
        tables=(rm.control,rm.routes,rm.bootstrap,rm.scopes.cursors,rm.facts.panel_jobs)
        before={t.name:list(c.execute(select(t))) for t in tables}
        receipts=list(c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
    statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(database,'before_cursor_execute',record)
    try:assert migrations.migrate(database,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
    finally:event.remove(database,'before_cursor_execute',record)
    assert len([s for s in statements if s.startswith(('create ','alter ','drop '))])==6
    assert not any('from '+t+' ' in s or 'join '+t+' ' in s for s in statements for t in (
        'objects','sources','waves','tasks','transfer_queue_items','runtime_lane_measurements',
        'transfer_lane_measurements','console_flight_lane_inputs','console_flight_capacity_copies'))
    with database.connect() as c:
        from queue_migration_checks import assert_queue_republication
        assert_queue_republication(c, tables, before)
        assert list(c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<=146 ORDER BY version')))==receipts
        assert not c.execute(select(retention.retired)).first() and not c.execute(select(retention.leases)).first()


def test_unreceipted_lease_cannot_be_adopted(database):
    with database.begin() as c:
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=147'))
        c.execute(retention.leases.insert().values(tenant_id='old', generation='a'*32,
            lease_id='b'*32, protocol=1, root_generation='c'*32, expires_at=AT))
    with pytest.raises(migrations.ProductionMigrationError, match='retirement'):
        migrations.migrate(database, main.Base.metadata)
    with database.begin() as c:
        assert c.scalar(select(retention.leases.c.lease_id)) == 'b'*32
        assert c.scalar(text('SELECT max(version) FROM raijin_schema_revisions')) == 146


@pytest.mark.parametrize('damage',['missing-table','column','index','receipt'])
def test_receipted_family_is_never_silently_repaired(database,damage):
    with database.begin() as c:
        if damage=='missing-table':retention.leases.drop(c)
        elif damage=='column':c.exec_driver_sql('ALTER TABLE console_flight_points_retired RENAME COLUMN cursor_json TO invalid_cursor')
        elif damage=='index':c.exec_driver_sql('DROP INDEX ix_flight_lease_expiry')
        else:c.execute(text('DELETE FROM raijin_schema_revisions WHERE version=146'))
    statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(sql.lower().lstrip())
    event.listen(database,'before_cursor_execute',record)
    try:
        with pytest.raises(migrations.ProductionMigrationError):migrations.migrate(database,main.Base.metadata)
    finally:event.remove(database,'before_cursor_execute',record)
    assert not any(s.startswith(('create ','alter ','drop ','insert ','update ','delete ')) for s in statements)


def test_gc52_translates_only_known51_cursors_and_preserves_the_table_prefix(database):
    with database.begin() as c:
        count=len(cleanup.NAMESPACE_TABLES_V51)
        base=dict(namespace='old',purpose='RETIRED',state='WORKING',table_contract=cleanup.V51_TABLE_CONTRACT,
            table_index=count+3,cursor_json='[7]',not_before=AT,created_at=AT,updated_at=AT)
        for identity,changes in (('known',{}),('prefix',dict(table_index=count-1)),('unknown',dict(table_index=count+2)),
                ('done',dict(state='DONE'))):
            c.execute(cleanup.checkpoints.insert().values(execution_id=identity,**dict(base,**changes)))
        cleanup.migrate_v51_checkpoints(c)
        values={r['execution_id']:r for r in c.execute(select(cleanup.checkpoints)).mappings()}
        assert values['known']['table_index']==count+5 and values['known']['cursor_json']=='[7]'
        assert values['known']['table_contract']==values['prefix']['table_contract']==cleanup.V52_TABLE_CONTRACT
        assert values['unknown']['table_contract']==values['done']['table_contract']==cleanup.V51_TABLE_CONTRACT
    assert cleanup.NAMESPACE_TABLES_V52[:-2]==cleanup.NAMESPACE_TABLES_V51
    assert cleanup._table(retention.retired.name) is retention.retired
    assert cleanup._table(retention.leases.name) is retention.leases


def test_real_point_and_expiry_queries_seek_bounded_pages_without_bodies_or_history(pricing_postgres,record_testsuite_property):
    engine=pricing_postgres
    with engine.begin() as c:
        retention.lane.install(c);retention.install(c)
        for point in ('1'*32,'2'*32):
            c.execute(text('''INSERT INTO console_flight_lane_inputs
                (tenant_id,generation,entity_type,entity_id,parent_id,protocol,present,
                 wave_id,queue_id,started_at,joined,payload_json)
                SELECT 'seek',:point,'transfer_lane_segments',n,0,1,true,2,n,:at,true,'{}'
                FROM generate_series(1,20000)n'''),dict(point=point,at=AT))
        for tenant,count in (('foreign',20000),('seek',512)):
            c.execute(text('''INSERT INTO console_flight_point_leases
                (tenant_id,generation,lease_id,protocol,root_generation,expires_at)
                SELECT :tenant,lpad(to_hex(n%8+1),32,'0'),lpad(to_hex(n),32,'0'),1,:root,
                    :at + n * interval '1 second' FROM generate_series(1,:count)n'''),
                dict(tenant=tenant,count=count,root='a'*32,at=AT))
        c.exec_driver_sql('ANALYZE console_flight_lane_inputs')
        c.exec_driver_sql('ANALYZE console_flight_point_leases')
        current=dict(tenant_id='seek',generation='a'*32)
        query=retention._page_query(current,dict(generation='1'*32,cursor_json='["transfer_lane_segments",19000,0]'),retention.lane.copies,8)[0]
        for name,query in (('point',query),('expiry',retention._lease_expiry_query(current,8))):
            sql=str(query.compile(dialect=c.dialect,compile_kwargs=dict(literal_binds=True)))
            assert 'payload_json' not in sql
            plan=c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            def nodes(node):
                yield node
                for child in node.get('Plans',[]):yield from nodes(child)
            kinds=[p['Node Type'] for p in nodes(plan)]
            assert plan['Actual Rows']==8
            assert any('Index' in kind for kind in kinds) and not any(kind in ('Seq Scan','Sort') for kind in kinds),plan
            assert all(p.get('Rows Removed by Filter',0)==0 for p in nodes(plan)),plan
            blocks=plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)
            assert blocks<=16,plan
            record_testsuite_property('flight_retirement_'+name+'_blocks',blocks)
