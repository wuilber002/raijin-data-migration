"""Source point GC is bounded, restartable, scoped and pointer-protected."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import importlib.util
import json
from pathlib import Path
import time

import pytest
from sqlalchemy import (Boolean, DateTime, Float, Integer, String, create_engine,
    event, select, text, update)

from app import console_read_models as rm
from app import maintenance
from app import console_source_completion_driver as driver
from app import console_source_completion_retention as retention
from test_cost_pricing_reads_postgres import pricing_postgres

AT = datetime(2026, 12, 4, 20, tzinfo=timezone.utc)
OLD, LAST, OTHER, ROOT = 'a'*32, 'b'*32, 'c'*32, 'd'*32


def row(table, **overrides):
    values = {}
    for column in table.c:
        if column.nullable: continue
        if isinstance(column.type, Boolean): value = False
        elif isinstance(column.type, DateTime): value = AT
        elif isinstance(column.type, Integer): value = 1
        elif isinstance(column.type, Float): value = 0.
        else: value = 'x'
        values[column.name] = value
    values.update(tenant_id='retention-test', generation=OLD, protocol=1, root_generation=ROOT,
        source_id=1, state='ABORTED')
    values.update(overrides)
    if table is retention.builds.queue_links.rows:
        values.update(present=True,valid=True,queue_id=1,started_at=AT,root_generation=None)
    if table.name=='console_completion_link_manifests':
        from app import console_completion_link_snapshots as snapshots
        values.update(state='SEALED',ceiling_id=0,cursor_id=0,row_count=0,data_sha256=snapshots.INITIAL)
        values['checksum']=snapshots._checksum(values)
    return {name:value for name,value in values.items() if name in table.c}


@pytest.fixture(params=['sqlite', 'postgres'])
def db(request, monkeypatch):
    engine = (create_engine('sqlite+pysqlite:///:memory:') if request.param == 'sqlite'
        else request.getfixturevalue('pricing_postgres'))
    monkeypatch.setattr(rm, 'now', lambda: AT)
    with engine.begin() as connection:
        rm.control.create(connection)
        maintenance.metadata.create_all(connection)
        rm.generation_rebuild.metadata.create_all(connection)
        connection.execute(rm.control.insert().values(id=1, tenant_id='retention-test',
            capture_enabled=True, baseline_complete=True, state='SHADOW', generation=ROOT,
            version=10, updated_at=AT))
        driver.metadata.create_all(connection)
        driver.watch.metadata.create_all(connection)
        retention.metadata.create_all(connection)
        from app import console_source_completion_replay as replay
        replay.metadata.create_all(connection)
        for index in range(len(retention.TABLE_NAMES)):
            table = retention._table(index)
            table.create(connection, checkfirst=True)
            protocol = retention.builds.JOB_VERSION if table is retention.builds.jobs else (
                retention.builds.VERSION if table in (retention.builds.queues, retention.builds.ranges,
                    retention.builds.wave_folds) else 1)
            connection.execute(table.insert().values(**row(table, protocol=protocol)))
            connection.execute(table.insert().values(**row(table, generation=OTHER, protocol=protocol, source_id=2)))
        for table in (retention.builds.frames.heads, retention.builds.contexts.heads):
            table.create(connection, checkfirst=True)
            connection.execute(table.insert().values(tenant_id='retention-test', protocol=1))
        connection.execute(driver.jobs.insert().values(**row(driver.jobs, generation=None,
            state='IDLE', phase='COMPLETE', last_generation=LAST, request_version=1,
            pending_json='[]', waiting_json='[]', max_text_bytes=1024)))
        rm.completion_texts.metadata.create_all(connection)
    yield engine
    if request.param == 'sqlite': engine.dispose()


@contextmanager
def unit(db):
    with rm.projection_transaction(db) as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        current = rm.state(connection)
        yield connection, current
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=current['version']+1))


def intent(db):
    with unit(db) as (connection, current): retention.retire(connection, current, OLD, 1)


def test_subscription_last_complete_protects_point_even_when_driver_last_is_a_newer_partial(db,monkeypatch):
    intent(db)
    with unit(db) as (connection,current):
        connection.execute(driver.watch.policies.insert().values(tenant_id='retention-test',source_id=1,protocol=1,
            root_generation=ROOT,enabled=True,state='WAITING',desired_revision=10,last_revision=1,last_generation=OLD,
            last_served=0,max_text_bytes=1024,failures=0))
        connection.execute(update(retention.retired).values(not_before=AT-timedelta(seconds=1)))
        before=list(connection.execute(select(retention.builds.frames.frames)))
        assert retention.advance(connection,current,limit=1)==1
        assert connection.scalar(select(retention.retired.c.state))=='BLOCKED'
        assert list(connection.execute(select(retention.builds.frames.frames)))==before


@pytest.mark.parametrize('values',[{'root_generation':'f'*32},{'source_id':99},{'protocol':99}])
def test_dependency_retirement_never_deletes_unknown_namespace_owner_or_protocol(db,values):
    intent(db)
    table=driver.watch.dependencies
    with unit(db) as (connection,current):
        connection.execute(update(table).where(table.c.generation==OLD).values(**values))
        connection.execute(update(retention.retired).values(not_before=AT-timedelta(seconds=1),
            table_index=retention.TABLE_NAMES.index(table.name)))
        before=list(connection.execute(select(table)))
        assert retention.advance(connection,current,limit=1)==1
        assert connection.scalar(select(retention.retired.c.state))=='BLOCKED'
        assert list(connection.execute(select(table)))==before


def due(monkeypatch):
    monkeypatch.setattr(rm, 'now', lambda: AT+timedelta(seconds=retention.GRACE_SECONDS+1))


def test_intent_only_grace_restart_all_tables_and_no_neighbor_domain_or_canonical_writes(db, monkeypatch):
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(db, 'before_cursor_execute', capture)
    try:
        intent(db)
        with unit(db) as (connection, current):
            before = dict(connection.execute(select(retention.retired)).mappings().one())
            retention.retire(connection, current, OLD, 1)
            assert dict(connection.execute(select(retention.retired)).mappings().one()) == before
            assert retention.advance(connection, current, limit=1) == 0
        due(monkeypatch)
        for _ in range(100):
            with unit(db) as (connection, current):
                used = driver.advance(connection, current, limit=1)
                assert used == 1
                if connection.execute(select(retention.retired)).first() is None: break
            if db.dialect.name == 'postgresql': db.dispose()  # Durable cursor, no process-local state.
        else: pytest.fail('Point retirement did not finish')
        with db.connect() as connection:
            for index in range(len(retention.TABLE_NAMES)):
                table = retention._table(index)
                assert connection.execute(select(table.c.generation).where(table.c.generation == OLD)).first() is None
                assert list(connection.scalars(select(table.c.generation))) == [OTHER]
            assert connection.scalar(select(driver.jobs.c.last_generation)) == LAST
    finally: event.remove(db, 'before_cursor_execute', capture)
    for statement in sql:
        assert not any(' from '+name+' ' in statement for name in ('objects', 'tasks', 'waves', 'sources', 'transfer_queue_items'))
        if statement.startswith('delete '):
            assert any(statement.startswith('delete from '+name+' ') for name in (*retention.TABLE_NAMES, retention.retired.name))
        assert 'count(' not in statement and 'sum(' not in statement


@pytest.mark.parametrize('protection', ['active', 'last', 'frame', 'context', 'future-owner', 'future-head', 'future-parent'])
def test_every_unit_rechecks_protected_pointers_and_future_headers(db, monkeypatch, protection):
    intent(db); due(monkeypatch)
    with unit(db) as (connection, current):
        # Commit the first child-table deletion before introducing protection.
        assert retention.advance(connection, current, limit=1) == 1
    with db.begin() as connection:
        if protection in {'active', 'last', 'future-owner'}:
            values = {'generation': OLD} if protection == 'active' else (
                {'last_generation': OLD} if protection == 'last' else {'protocol': 99})
            connection.execute(update(driver.jobs).values(**values))
        else:
            table = retention.builds.jobs if protection == 'future-parent' else (
                retention.builds.contexts.heads if protection == 'context' else retention.builds.frames.heads)
            values = {'protocol': 99} if protection.startswith('future') else {'capturing_generation': OLD}
            connection.execute(update(table).values(**values))
        before = list(connection.execute(select(retention.builds.curve.points)))
    with unit(db) as (connection, current):
        assert retention.advance(connection, current, limit=1) == 1
        assert list(connection.execute(select(retention.builds.curve.points))) == before
        assert connection.scalar(select(retention.retired.c.state)) == 'BLOCKED'
        assert retention.advance(connection, current, limit=1) == 0


def test_timestamp_composite_seek_and_cursor_delete_rollback_together(db, monkeypatch):
    table = retention.builds.series.events
    with db.begin() as connection:
        connection.execute(table.insert(), [row(table, segment_id=identity, delta=delta,
            at=AT+timedelta(microseconds=microsecond)) for identity, delta, microsecond in
            [(2, -1, 0), (3, 1, 1), (4, -1, 1)]])
    intent(db); due(monkeypatch)
    with db.begin() as connection:
        connection.execute(update(retention.retired).values(table_index=retention.TABLE_NAMES.index(table.name)))
    original = retention._page
    def crash(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError('crash after deleting a page')
    monkeypatch.setattr(retention, '_page', crash)
    with pytest.raises(RuntimeError):
        with unit(db) as (connection, current): retention.advance(connection, current, limit=1)
    monkeypatch.setattr(retention, '_page', original)
    with db.connect() as connection:
        assert len(list(connection.execute(select(table).where(table.c.generation == OLD)))) == 4
        assert connection.scalar(select(retention.retired.c.cursor_json)) == '[]'
    for _ in range(4):
        with unit(db) as (connection, current): assert retention.advance(connection, current, limit=1) == 1
    with db.connect() as connection:
        cursor = json.loads(connection.scalar(select(retention.retired.c.cursor_json)))
        assert cursor[:2] == [1, 1] and cursor[3:] == [1, 3]
        assert rm.facts.timestamp(cursor[2]) == AT+timedelta(microseconds=1)
        assert connection.execute(select(table).where(table.c.generation == OLD)).first() is None


@pytest.mark.parametrize('fault', ['cursor', 'child', 'contract', 'protocol', 'root'])
def test_bad_known_cursor_or_child_quarantines_and_future_controls_are_untouched(db, monkeypatch, fault):
    intent(db); due(monkeypatch)
    with db.begin() as connection:
        if fault == 'child': connection.execute(update(retention.builds.curve.points).values(protocol=99))
        values = {'table_index': 1}
        if fault == 'cursor': values['cursor_json'] = '[true]'
        if fault == 'contract': values['table_contract'] = 'f'*64
        if fault == 'protocol': values['protocol'] = 99
        if fault == 'root': values['root_generation'] = 'f'*32
        connection.execute(update(retention.retired).values(**values))
        before = dict(connection.execute(select(retention.retired)).mappings().one())
        points = list(connection.execute(select(retention.builds.curve.points)))
    with unit(db) as (connection, current):
        assert retention.advance(connection, current, limit=1) == (1 if fault in {'cursor','child'} else 0)
        assert list(connection.execute(select(retention.builds.curve.points))) == points
        actual = dict(connection.execute(select(retention.retired)).mappings().one())
        if fault in {'cursor','child'}: assert actual['state'] == 'BLOCKED' and actual['cursor_json'] == before['cursor_json']
        else: assert actual == before


def test_live_reverse_links_and_wrong_identity_cannot_be_enqueued(db):
    with unit(db) as (connection, current):
        for generation, source in [(OLD, 2), (retention.builds.queue_links.LIVE, 1), ('f'*32, 1)]:
            with pytest.raises((ValueError, rm.ProjectionUnavailable)):
                retention.retire(connection, current, generation, source)
        assert connection.execute(select(retention.retired)).first() is None


def test_budget_expiry_rolls_back_page_and_cursor_then_retries_with_bounded_backoff(db,monkeypatch):
    intent(db);due(monkeypatch)
    original=retention._page
    def exhaust(connection,*args,**kwargs):
        result=original(connection,*args,**kwargs)
        connection.info['console_projection_budget']=(connection.get_transaction(),0)
        return result
    monkeypatch.setattr(retention,'_page',exhaust)
    for failure in range(1,4):
        with unit(db) as (connection,current):
            before=list(connection.execute(select(retention.builds.curve.points)))
            assert driver.advance(connection,current,limit=1)==1
            actual=connection.execute(select(retention.retired)).mappings().one()
            assert actual['failures']==failure and actual['cursor_json']=='[]' and actual['table_index']==0
            assert actual['state']==('WORKING' if failure<3 else 'BLOCKED')
            assert list(connection.execute(select(retention.builds.curve.points)))==before
            assert connection.execute(select(retention._table(0)).where(retention._table(0).c.generation==OLD)).first() is not None
        with unit(db) as (connection,current):assert not driver.work_pending(connection,current)
        clock=rm.now()+timedelta(seconds=31)
        monkeypatch.setattr(rm,'now',lambda clock=clock:clock)
    with unit(db) as (connection,current):assert not driver.work_pending(connection,current)


def test_empty_retirement_does_not_enumerate_jobs_or_original_tables(db):
    statements=[]
    def capture(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(db,'before_cursor_execute',capture)
    try:
        with unit(db) as (connection,current):assert retention.next_due(connection,current) is None
    finally:event.remove(db,'before_cursor_execute',capture)
    assert all(' from '+table+' ' not in sql for sql in statements for table in
        ('console_source_completion_jobs','sources','objects','transfer_queue_items','console_completion_context_rows'))


def test_due_seek_uses_natural_namespace_protocol_contract_index_with_many_future_controls(db,monkeypatch):
    if db.dialect.name!='postgresql':pytest.skip('Native PostgreSQL EXPLAIN')
    intent(db);due(monkeypatch)
    with db.begin() as connection:
        seed=dict(connection.execute(select(retention.retired)).mappings().one())
        connection.execute(retention.retired.insert(),[dict(seed,generation=f'{identity:032x}',protocol=99,
            table_contract='f'*64) for identity in range(1,10001)])
        connection.execute(text('ANALYZE console_source_completion_retired'))
    with unit(db) as (connection,current):
        query=retention._next_query(current)
        compiled=str(query.compile(dialect=db.dialect,compile_kwargs={'literal_binds':True}))
        plan=connection.execute(text('EXPLAIN (FORMAT JSON) '+compiled)).scalar_one()
        rendered=json.dumps(plan)
        assert 'ix_source_retirement_due' in rendered and 'Seq Scan' not in rendered,rendered
        assert retention.next_due(connection,current)['generation']==OLD


def test_malformed_retirement_fairness_metadata_cannot_abort_other_root_work(db,monkeypatch):
    if db.dialect.name!='sqlite':pytest.skip('SQLite permissive storage corruption seam')
    intent(db);due(monkeypatch)
    with db.begin() as connection:
        connection.execute(text("UPDATE console_source_completion_retired SET last_served='invalid'"))
    monkeypatch.setattr(driver,'_next',lambda _connection,_current:1)
    with unit(db) as (connection,current):
        assert driver.advance(connection,current,limit=1)==1
        assert connection.scalar(select(retention.retired.c.state))=='BLOCKED'


def test_explicit_retry_after_correction_preserves_cursor_and_enqueues_only_metadata(db,monkeypatch):
    intent(db);due(monkeypatch)
    with db.begin() as connection:
        connection.execute(update(driver.jobs).values(last_generation=OLD))
    with unit(db) as (connection,current):assert retention.advance(connection,current,limit=1)==1
    with pytest.raises(rm.ProjectionUnavailable):retention.retry(db,1,OLD)
    with db.begin() as connection:connection.execute(update(driver.jobs).values(last_generation=LAST))
    result=retention.retry(db,1,OLD)
    assert result==dict(source_id=1,generation=OLD,state='WORKING',table_index=0,cursor_preserved=True)
    with db.connect() as connection:
        row=connection.execute(select(retention.retired)).mappings().one()
        assert row['cursor_json']=='[]' and row['failures']==0 and row['error_code'] is None
        assert connection.execute(select(retention._table(0)).where(retention._table(0).c.generation==OLD)).first() is not None
    with unit(db) as (connection,current):assert retention.advance(connection,current,limit=1)==1


def test_retry_cannot_bypass_maintenance_future_contract_or_damaged_cursor(db,monkeypatch):
    intent(db);due(monkeypatch)
    with db.begin() as connection:
        connection.execute(update(retention.retired).values(state='BLOCKED',cursor_json='['))
    with pytest.raises(ValueError):retention.retry(db,1,OLD)
    with db.begin() as connection:
        connection.execute(update(retention.retired).values(table_contract='f'*64))
        before=dict(connection.execute(select(retention.retired)).mappings().one())
    with pytest.raises(rm.ProjectionUnavailable):retention.retry(db,1,OLD)
    with db.begin() as connection:
        assert dict(connection.execute(select(retention.retired)).mappings().one())==before
        maintenance.locked_control(connection)
        connection.execute(update(maintenance.control).values(active=True,state='QUIESCENT'))
    with pytest.raises(rm.ProjectionUnavailable):retention.retry(db,1,OLD)


def cli():
    spec=importlib.util.spec_from_file_location('retirement_cli',Path(__file__).parents[1]/'scripts/console-read-models.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module


@pytest.mark.parametrize('arguments',[[],['--confirm'],['--source-id','1','--confirm'],
    ['--source-id','1','--point-generation',OLD],['--source-id','0','--point-generation',OLD,'--confirm'],
    ['--source-id','1','--point-generation',OLD,'--confirm','--all']])
def test_cli_retry_requires_exact_source_point_and_confirmation(monkeypatch,arguments):
    module=cli();monkeypatch.setattr('sys.argv',['console-read-models.py','retry-source-completion-retention',*arguments])
    with pytest.raises(SystemExit):module.main()


def test_cli_passes_only_the_selected_source_and_point(monkeypatch):
    module=cli();calls=[]
    monkeypatch.setattr(retention,'retry',lambda _engine,source,generation:calls.append((source,generation)) or {})
    monkeypatch.setattr('sys.argv',['console-read-models.py','retry-source-completion-retention','--source-id','1',
        '--point-generation',OLD,'--confirm'])
    module.main();assert calls==[(1,OLD)]
