"""Empty148, immutable147, explicit preparation and natural sparse seeks."""
import runpy
import sys

import pytest
from sqlalchemy import event,select,text,update

from app import main,console_read_models as rm,console_flight_live_inputs as live
from app import production_migrations as migrations,console_generation_cleanup as gc
from test_console_flight_retention_migration import database
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_flight_lane_inputs import AT


@pytest.mark.parametrize('predicate',[
    "protocol != 1 OR classification != 'VALID'",
    "((protocol <> 1) OR ((classification)::text <> 'VALID'::text))",
    "console_flight_live_inputs.protocol != 1 OR console_flight_live_inputs.classification != 'VALID'",
])
def test_guard_expression_keeps_the_same_structure_across_dialects(predicate):
    assert live._index_predicate(predicate)==live._index_predicate(str(live.INCOMPATIBLE))


@pytest.mark.parametrize('predicate',[
    "protocol != 1 OR classification != 'valid'",
    "protocol != 1 OR classification != 'VALID::text'",
    "(protocol <> (1 OR classification)) <> 'VALID'",
    "protocol != 1 AND classification != 'VALID'",
    "protocol != 1 OR classification != 'VALID' -- unknown",
])
def test_guard_expression_never_erases_grouping_literal_case_or_unknown_syntax(predicate):
    try:result=live._index_predicate(predicate)
    except ValueError:return
    assert result!=live._index_predicate(str(live.INCOMPATIBLE))


def test_upgrade147_creates_only_empty_family_and_does_not_prepare_or_restart_root(database):
    with database.begin() as c:
        live.metadata.drop_all(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=148'))
        c.execute(update(rm.control).values(capture_enabled=True,baseline_complete=True,state='SHADOW',version=54321))
        tables=(rm.control,rm.bootstrap,rm.routes,rm.facts.panel_jobs)
        before={t.name:list(c.execute(select(t))) for t in tables}
        receipts=list(c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
    statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(database,'before_cursor_execute',record)
    try:assert migrations.migrate(database,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
    finally:event.remove(database,'before_cursor_execute',record)
    assert len([sql for sql in statements if sql.startswith(('create ','alter ','drop '))])==4
    assert not any('from '+table+' ' in sql or 'join '+table+' ' in sql for sql in statements for table in (
        'objects','transfer_queue_items','sources','waves','console_read_contributions'))
    with database.connect() as c:
        from queue_migration_checks import assert_queue_republication
        assert_queue_republication(c, tables, before)
        assert list(c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<=147 ORDER BY version')))==receipts
        assert not c.execute(select(live.rows)).first() and not c.execute(select(live.replays)).first()


def test_installed_predicate_is_recognized_without_repair_or_replay(database):
    with database.begin() as c:
        assert live.preflight(c,mandatory=True)
        live.install(c)
        assert not c.execute(select(live.replays)).first()
    assert migrations.migrate(database,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION


@pytest.mark.parametrize('damage',['table','column','index','predicate','receipt'])
def test_receipted_live_schema_cannot_be_repaired_or_relabelled_before_writes(database,damage):
    with database.begin() as c:
        if damage=='table':live.replays.drop(c)
        elif damage=='column':c.exec_driver_sql('ALTER TABLE console_flight_live_inputs RENAME COLUMN mbps TO unknown_mbps')
        elif damage=='receipt':c.execute(text('DELETE FROM raijin_schema_revisions WHERE version=147'))
        else:
            c.exec_driver_sql('DROP INDEX ix_flight_live_invalid')
            if damage=='predicate':c.exec_driver_sql('CREATE INDEX ix_flight_live_invalid ON console_flight_live_inputs (tenant_id,source_id,entity_id) WHERE protocol=1')
    statements=[]
    def record(_c,_cursor,sql,*_args):statements.append(sql.lstrip().lower())
    event.listen(database,'before_cursor_execute',record)
    try:
        with pytest.raises(migrations.ProductionMigrationError):migrations.migrate(database,main.Base.metadata)
    finally:event.remove(database,'before_cursor_execute',record)
    assert not any(sql.startswith(('create ','alter ','drop ','insert ','update ','delete ')) for sql in statements)


def test_gc53_translates_only_known52_cursors_and_keeps_unknown_and_done(database):
    with database.begin() as c:
        count=len(gc.NAMESPACE_TABLES_V52)
        base=dict(namespace='retired',purpose='RETIRED',state='WORKING',table_contract=gc.V52_TABLE_CONTRACT,
            table_index=count+3,cursor_json='[7]',not_before=AT,created_at=AT,updated_at=AT)
        for key,changes in (('known',{}),('prefix',dict(table_index=count-1)),('unknown',dict(table_index=count+2)),('done',dict(state='DONE'))):
            c.execute(gc.checkpoints.insert().values(execution_id=key,**dict(base,**changes)))
        gc.migrate_v52_checkpoints(c)
        values={r['execution_id']:r for r in c.execute(select(gc.checkpoints)).mappings()}
        assert values['known']['table_index']==count+5 and values['known']['cursor_json']=='[7]'
        assert values['prefix']['table_index']==count-1
        assert values['known']['table_contract']==values['prefix']['table_contract']==gc.V53_TABLE_CONTRACT
        assert values['unknown']['table_contract']==values['done']['table_contract']==gc.V52_TABLE_CONTRACT
    assert gc.NAMESPACE_TABLES_V53[:-2]==gc.NAMESPACE_TABLES_V52
    assert gc._table(live.rows.name) is live.rows and gc._table(live.replays.name) is live.replays


@pytest.mark.parametrize('options',[[],['--source-id','1'],['--project-id','1'],['--all'],['--scope-id','1'],
    ['--panel','waves'],['--execution-id','a'*32],['--grace-seconds','60'],['--wave-id','1'],['--item-id','1']])
def test_cli_requires_confirmation_and_does_not_accept_scope_or_inventory_selectors(options,monkeypatch):
    monkeypatch.setattr(live,'request_preparation',lambda *_:pytest.fail('Invalid CLI invoked a writer'))
    monkeypatch.setattr(sys,'argv',['console-read-models.py','prepare-flight-live-inputs',*(['--confirm'] if options else []),*options])
    with pytest.raises(SystemExit) as exc:runpy.run_path('scripts/console-read-models.py')['main']()
    assert exc.value.code==2


def test_cli_requests_preparation_only_without_promoting_any_reader(monkeypatch,capsys):
    sentinel=object();calls=[];monkeypatch.setattr(main,'engine',sentinel)
    def request(engine):
        assert engine is sentinel;calls.append(engine)
        return dict(state='PREPARING',frozen_basis=False)
    monkeypatch.setattr(live,'request_preparation',request)
    monkeypatch.setattr(sys,'argv',['console-read-models.py','prepare-flight-live-inputs','--confirm'])
    assert runpy.run_path('scripts/console-read-models.py')['main']()==0 and calls==[sentinel]
    assert '"frozen_basis": false' in capsys.readouterr().out


def test_exact_replay_and_live_queries_seek_with_many_stale_foreign_and_invalid_rows(pricing_postgres,record_testsuite_property):
    from datetime import timedelta
    engine=pricing_postgres
    with engine.begin() as c:
        live.install(c);rm.ledger.create(c)
        c.execute(text('''INSERT INTO console_read_contributions (tenant_id,entity_type,entity_id,payload_json)
            SELECT 'seek','objects',n,'{}' FROM generate_series(1,40000)n'''))
        c.execute(text('''INSERT INTO console_flight_live_inputs
            (tenant_id,entity_id,protocol,classification,source_id,progress_at,mbps)
            SELECT 'seek',n,1,'VALID',CASE WHEN n%2=0 THEN 1 ELSE 2 END,:at+n*interval '1 second',n
            FROM generate_series(1,40000)n'''),dict(at=AT))
        c.execute(text('''INSERT INTO console_flight_live_inputs
            (tenant_id,entity_id,protocol,classification,source_id)
            SELECT 'seek',n+50000,1,'INVALID',3 FROM generate_series(1,20000)n'''))
        c.exec_driver_sql('ANALYZE console_read_contributions');c.exec_driver_sql('ANALYZE console_flight_live_inputs')
        current=dict(tenant_id='seek');at=AT+timedelta(seconds=39000)
        queries=[('page',live._page_query(current,1,at,None,8),8),('replay',live._replay_query(current,39000,8),8),
            ('unrelated-invalid',live._invalid_query(current,1),0),('unknown-owner',live._invalid_query(current,None),0)]
        for name,query,count in queries:
            sql=str(query.compile(dialect=c.dialect,compile_kwargs=dict(literal_binds=True)))
            plan=c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            def nodes(item):
                yield item
                for child in item.get('Plans',[]):yield from nodes(child)
            assert plan['Actual Rows']==count and any('Index' in n['Node Type'] for n in nodes(plan)),plan
            assert all(n['Node Type'] not in ('Sort','Seq Scan') and not n.get('Rows Removed by Filter',0) for n in nodes(plan)),(
                name,[{k:n[k] for k in ('Node Type','Index Name','Index Cond','Filter','Rows Removed by Filter','Actual Rows') if k in n} for n in nodes(plan)])
            blocks=plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)
            assert blocks<=16,plan
            record_testsuite_property('flight_live_'+name+'_blocks',blocks)
        c.execute(text('''INSERT INTO console_flight_live_inputs
            (tenant_id,entity_id,protocol,classification,source_id)
            SELECT 'seek',n+80000,1,'INVALID',NULL FROM generate_series(1,20000)n'''))
        c.exec_driver_sql('ANALYZE console_flight_live_inputs')
        sql=str(live._invalid_query(current,None).compile(dialect=c.dialect,compile_kwargs=dict(literal_binds=True)))
        plan=c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
        assert plan['Actual Rows']==1
        assert any('Index' in n['Node Type'] for n in nodes(plan))
        assert all(n['Node Type'] not in ('Sort','Seq Scan') and not n.get('Rows Removed by Filter',0) for n in nodes(plan)),plan
        blocks=plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)
        assert blocks<=16,plan
        record_testsuite_property('flight_live_many_unknown_owners_blocks',blocks)
