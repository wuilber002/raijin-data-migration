"""Empty inactive family, strict preflight and versioned namespace cleanup."""
from datetime import timedelta
import pytest
from sqlalchemy import create_engine, event, select, text, update

from app import main, console_read_models as rm, console_generation_cleanup as gc
from app import console_flight_capacity_builds as builds
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION, ProductionMigrationError
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_inputs import AT


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_v146_only_adds_empty_tables_and_indices_preserving_every_existing_receipt_and_cursor(request, backend):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, main.Base.metadata)
    with engine.begin() as c:
        builds.metadata.drop_all(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=146'))
        c.execute(update(rm.control).values(capture_enabled=True, baseline_complete=True, state='SHADOW'))
        current = rm.state(c)
        c.execute(rm.bootstrap.insert().values(tenant_id=current['tenant_id'], entity_type='objects', cursor_id=7654322, enumerated=True))
        tables = (rm.control, rm.routes, rm.bootstrap, rm.facts.panel_bootstrap, rm.facts.panel_jobs, rm.flight_capacity_inputs.replays)
        before = {t.name: list(c.execute(select(t))) for t in tables}
        receipts = list(c.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    statements = []
    def record(_c, _cursor, sql, *_args): statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try: assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert len([s for s in statements if s.startswith(('create ', 'alter ', 'drop '))]) == 6
    assert not any('from '+t+' ' in s or 'join '+t+' ' in s for s in statements for t in (
        'objects', 'transfer_queue_items', 'transfer_lane_measurements', 'runtime_lane_measurements', 'console_read_contributions'))
    with engine.connect() as c:
        from queue_migration_checks import assert_queue_republication
        assert_queue_republication(c, tables, before)
        assert list(c.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<146 ORDER BY version'))) == receipts
        assert c.execute(select(builds.jobs)).first() is None and c.execute(select(builds.copies)).first() is None
    migrate(engine, main.Base.metadata)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
@pytest.mark.parametrize('damage', ['table', 'index', 'column'])
def test_v146_receipt_rejects_incompatible_journal_before_any_write(request, backend, damage):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine, main.Base.metadata)
    with engine.begin() as c:
        if damage == 'table': builds.copies.drop(c)
        elif damage == 'index': c.execute(text('DROP INDEX ix_flight_capacity_copy_time'))
        else: c.execute(text('ALTER TABLE console_flight_capacity_builds ADD COLUMN future_field INTEGER'))
    statements = []
    def record(_c, _cursor, sql, *_args): statements.append(sql.lower().lstrip())
    event.listen(engine, 'before_cursor_execute', record)
    try:
        with pytest.raises(ProductionMigrationError, match='Frozen capacity'): migrate(engine, main.Base.metadata)
    finally: event.remove(engine, 'before_cursor_execute', record)
    assert not any(s.startswith(('create ', 'alter ', 'drop ', 'insert ', 'update ', 'delete ')) for s in statements)


def test_gc51_only_translates_known_live_v50_positions_and_keeps_old_contracts():
    engine = create_engine('sqlite+pysqlite:///:memory:'); count = len(gc.NAMESPACE_TABLES_V50)
    with engine.begin() as c:
        gc.metadata.create_all(c)
        base = dict(namespace='retired', purpose='RETIRED', not_before=AT, created_at=AT, updated_at=AT,
            state='WORKING', table_index=count+1, cursor_json='[7]', table_contract=gc.V50_TABLE_CONTRACT)
        c.execute(gc.checkpoints.insert(), [dict(base, execution_id='known'), dict(base, execution_id='table', table_index=count-1),
            dict(base, execution_id='done', state='DONE'), dict(base, execution_id='unknown', table_index=count+2),
            dict(base, execution_id='empty', table_index=count+2, cursor_json='[]')])
        gc.migrate_v50_checkpoints(c)
        result = {r['execution_id']: r for r in c.execute(select(gc.checkpoints)).mappings()}
        assert result['known']['table_index'] == count+3 and result['known']['cursor_json'] == '[7]'
        assert result['known']['table_contract'] == result['table']['table_contract'] == result['empty']['table_contract'] == gc.V51_TABLE_CONTRACT
        assert result['table']['table_index'] == count-1 and result['empty']['table_index'] == count+4
        assert result['done']['table_contract'] == result['unknown']['table_contract'] == gc.V50_TABLE_CONTRACT
    assert gc.NAMESPACE_TABLES_V51[:-2] == gc.NAMESPACE_TABLES_V50
    assert gc._table(builds.jobs.name) is builds.jobs and gc._table(builds.copies.name) is builds.copies


def test_postgres_frozen_temporal_membership_and_capture_pages_have_natural_seeks(pricing_postgres, record_testsuite_property):
    engine = pricing_postgres; generation = 'a'*32
    with engine.begin() as c:
        builds.install(c)
        for kind, source in ((builds.inputs.RUNTIME, None), (builds.inputs.SOURCE, 1), ('sources', None)):
            c.execute(text('''INSERT INTO console_flight_capacity_copies
                (tenant_id,generation,entity_type,entity_id,protocol,present,project_id,source_id,observed_at,mbps)
                SELECT 'seek',:point,:kind,n,1,true,:project,:source,
                    :at + n * interval '1 second',n FROM generate_series(1,20000)n'''),
                dict(point=generation, kind=kind, source=source, project=7 if kind=='sources' else None, at=AT))
        c.exec_driver_sql('ANALYZE console_flight_capacity_copies')
        for name, kind, predicate, order in (
            ('runtime', builds.inputs.RUNTIME, 'source_id IS NULL AND (observed_at,entity_id)<(:at,19999)', 'observed_at DESC,entity_id DESC'),
            ('source', builds.inputs.SOURCE, 'source_id=1 AND (observed_at,entity_id)<(:at,19999)', 'observed_at DESC,entity_id DESC'),
            ('member', 'sources', 'project_id=7 AND entity_id>19000', 'entity_id'),
            ('capture', builds.inputs.SOURCE, 'entity_id>19000 AND entity_id<=20000', 'entity_id')):
            plan = c.execute(text('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT * FROM console_flight_capacity_copies '
                'WHERE tenant_id=\'seek\' AND generation=:point AND entity_type=:kind AND present IS TRUE AND '+predicate+
                ' ORDER BY '+order+' LIMIT 8'), dict(point=generation, kind=kind, at=AT+timedelta(seconds=19999))).scalar_one()[0]['Plan']
            def nodes(node):
                yield node
                for child in node.get('Plans', []): yield from nodes(child)
            kinds = [n['Node Type'] for n in nodes(plan)]
            assert plan['Actual Rows'] == 8
            assert any('Index' in n for n in kinds) and not any(n in ('Seq Scan', 'Sort') for n in kinds), (name, plan)
            record_testsuite_property('frozen_capacity_'+name+'_blocks', plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0))


def test_namespace_admission_seeks_only_eight_headers_among_foreign_history(pricing_postgres, record_testsuite_property):
    with pricing_postgres.begin() as c:
        builds.install(c)
        # Header-scale fixture ONLY: deliberately do not create valid selection
        # bodies or pretend these synthetic rows are usable frozen results.
        for tenant, count in (('foreign', 20000), ('target', 16)):
            c.execute(text('''INSERT INTO console_flight_capacity_builds
                (tenant_id,generation,protocol,root_generation,source_version,sampled_at,
                 scope,project_id,configured_mbps,state,phase,control_json,selection_json)
                SELECT :tenant,lpad(to_hex(n),32,'0'),1,:root,10,:at,
                    'RUNTIME',NULL,0,'DONE','DONE','{}','{}'
                FROM generate_series(1,:count)n'''), dict(tenant=tenant,count=count,root='a'*32,at=AT))
        c.exec_driver_sql('ANALYZE console_flight_capacity_builds')
        sql = str(builds._namespace_query(dict(tenant_id='target')).compile(dialect=c.dialect,
            compile_kwargs=dict(literal_binds=True)))
        plan = c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
    def nodes(node):
        yield node
        for child in node.get('Plans', []): yield from nodes(child)
    kinds = [n['Node Type'] for n in nodes(plan)]
    assert plan['Actual Rows'] == 8
    assert any('Index' in name for name in kinds) and not any(name in ('Seq Scan','Sort') for name in kinds), plan
    assert all(n.get('Rows Removed by Filter',0) == 0 for n in nodes(plan)), plan
    blocks = plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)
    assert blocks <= 16, plan
    record_testsuite_property('capacity_admission_header_blocks', blocks)
