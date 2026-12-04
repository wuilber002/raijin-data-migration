"""Direct ownership, finite exact receipts, compensable lifetime counts."""
import json
import importlib.util
from pathlib import Path

import pytest
from sqlalchemy import delete, event, select, text, update

from app import console_completion_events as events, console_read_models as rm
from test_console_completion_receipts import receipt_model, root, AT, pricing_postgres


def packet(source=1, *, kind=events.RECOVERY, inferred=99):
    return dict(kind=kind, s=source if source is not None else inferred, w=1,
        **events.encode('events',dict(source_id=source,kind=kind)))


@pytest.fixture
def model(receipt_model):
    with root(receipt_model) as (connection,current):
        rm.scopes.metadata.create_all(connection)
        events.metadata.create_all(connection)
        events.request(connection,current,limit=1)  # Explicit empty Event ledger, not an empty whole namespace.
        assert events.ready(connection,current)
    return receipt_model


def apply(connection,current,identity,value):
    if value is None:
        connection.execute(delete(rm.ledger).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'events',rm.ledger.c.entity_id == identity))
    else:
        rm._upsert(connection,rm.ledger,dict(tenant_id=current['tenant_id'],entity_type='events',entity_id=identity,
            payload_json=rm.dumps(value)),('tenant_id','entity_type','entity_id'),('payload_json',))
    events.sync(connection,current,{('events',identity):value})


@pytest.mark.parametrize('source', [None,1,2,0,True,'1'])
def test_metadata_keeps_only_direct_nullable_owner_and_not_wave_or_secrets(source):
    encoded = events.encode('events',dict(source_id=source,kind=events.RECOVERY,message='SECRET',secret_ocid='SECRET'))
    assert 'SECRET' not in json.dumps(encoded)
    if source is None or type(source) is int and source > 0:
        assert events._item(dict(kind=events.RECOVERY,s=999,**encoded)) == dict(kind=events.RECOVERY,source_id=source)
    else:
        with pytest.raises(ValueError): events._item(dict(kind=events.RECOVERY,**encoded))
    assert events.encode('tasks',{}) == {}


def test_repeats_nullable_direct_owner_kind_changes_moves_and_deletion_are_exact(model):
    with root(model) as (connection,current):
        for identity,source in ((1,1),(2,None),(3,2)):
            apply(connection,current,identity,packet(source))
        assert [events.total(connection,current,source) for source in (1,2,99)] == [1,1,0]
        assert connection.scalar(select(events.rows.c.source_id).where(events.rows.c.event_id == 2)) is None
        for _ in range(3): apply(connection,current,1,packet(1))
        assert events.total(connection,current,1) == 1
        apply(connection,current,1,packet(2))
        assert [events.total(connection,current,source) for source in (1,2)] == [0,2]
        apply(connection,current,3,packet(2,kind='UNRELATED'))
        assert events.total(connection,current,2) == 1
        apply(connection,current,1,None)
        assert events.total(connection,current,2) == 0
        assert connection.execute(select(events.counts)).first() is None


def test_replay_acks_only_its_finite_ids_and_never_waits_for_global_or_same_id_inbox_idle(model):
    with root(model) as (connection,current):
        connection.execute(delete(events.replays))
        for identity in (10,20,30):
            rm._upsert(connection,rm.ledger,dict(tenant_id=current['tenant_id'],entity_type='events',entity_id=identity,
                payload_json=rm.dumps(dict(kind=events.RECOVERY,s=1,w=1))),
                ('tenant_id','entity_type','entity_id'),('payload_json',))
        with pytest.raises(rm.ProjectionUnavailable): events.total(connection,current,1)
        assert events.request(connection,current,limit=2) == 2
        control = events._control(connection,current)
        assert control['ceiling_id'] == 30 and events._waiting(control) == [10,20]
        assert not events.work_pending(connection,current)
        apply(connection,current,999,packet(2))
        apply(connection,current,5,packet(2))  # Fresh low ID is maintained normally, not missed by the fixed replay.
        assert events._waiting(events._control(connection,current)) == [10,20]
        apply(connection,current,10,packet(1))
        assert events._waiting(events._control(connection,current)) == [20]
        apply(connection,current,20,packet(None,inferred=1))
        assert events.request(connection,current,limit=2) == 1
        assert events._waiting(events._control(connection,current)) == [30]
        apply(connection,current,30,None)  # Exact deletion receipt, not an invented known owner.
        assert events.guarded_advance(connection,current,1) == 1
        assert events.ready(connection,current)
        assert events.total(connection,current,1) == 1
        assert events.total(connection,current,2) == 2
        assert connection.execute(select(rm.changes)).first() is not None
        assert events.request(connection,current,limit=1) == 0
        apply(connection,current,1000,packet(1))
        assert events._control(connection,current)['ceiling_id'] == 30
        assert events.total(connection,current,1) == 2


def test_malformed_and_future_inputs_are_unavailable_not_inferred_and_recover_through_known_apply(model):
    with root(model) as (connection,current):
        apply(connection,current,1,packet(1))
        for value in (dict(kind=events.RECOVERY,s=1),dict(packet(1),completion_event_version=99),
                dict(packet(1),completion_event_input=dict(kind=events.RECOVERY,source_id=0))):
            apply(connection,current,1,value)
            assert not events.ready(connection,current)
            with pytest.raises(rm.ProjectionUnavailable): events.total(connection,current,1)
            apply(connection,current,1,packet(1))
            assert events.total(connection,current,1) == 1


@pytest.mark.parametrize('corruption', ['index','counter','control'])
def test_future_owned_metadata_is_preserved_and_never_spins_or_blocks_other_root_data(model,corruption):
    with root(model) as (connection,current):
        apply(connection,current,1,packet(1))
        table = events.rows if corruption == 'index' else events.counts if corruption == 'counter' else events.replays
        connection.execute(update(table).values(protocol=99))
        before = list(connection.execute(select(table)))
        apply(connection,current,1,packet(2))
        assert list(connection.execute(select(table))) == before
        assert not events.ready(connection,current) and not events.work_pending(connection,current)
        with pytest.raises(rm.ProjectionUnavailable): events.total(connection,current,2)
        apply(connection,current,2,packet(2,kind='UNRELATED'))
        assert connection.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.entity_type == 'events',rm.ledger.c.entity_id == 2)) == 2
        with pytest.raises(rm.ProjectionUnavailable): events.request(connection,current,limit=1)


def test_counter_index_ledger_and_receipts_rollback_together_after_index_write(model,monkeypatch):
    with root(model) as (connection,current):
        apply(connection,current,1,packet(1))
        before = {table.name:list(connection.execute(select(table))) for table in (rm.ledger,events.rows,events.counts,events.replays)}
    original = rm._upsert
    def fail(connection,table,*args,**kwargs):
        result = original(connection,table,*args,**kwargs)
        if table is events.rows: raise RuntimeError('crash after event index')
        return result
    monkeypatch.setattr(rm,'_upsert',fail)
    with pytest.raises(RuntimeError,match='event index'):
        with root(model) as (connection,current): apply(connection,current,1,packet(2))
    with model.connect() as connection:
        for table in (rm.ledger,events.rows,events.counts,events.replays): assert list(connection.execute(select(table))) == before[table.name]


@pytest.mark.parametrize('corruption', ['waiting','generation','cursor','future'])
def test_corrupt_or_future_replay_intent_is_not_reset_or_interpreted(model,corruption):
    with root(model) as (connection,current):
        change = dict(waiting_json='['*50000) if corruption == 'waiting' else dict(root_generation='f'*32) \
            if corruption == 'generation' else dict(cursor_id=1,ceiling_id=0) if corruption == 'cursor' else dict(protocol=99)
        # Keep SQL size constraints; malformed small JSON is sufficient.
        if corruption == 'waiting': change['waiting_json'] = '['*100
        connection.execute(update(events.replays).values(**change))
        before = list(connection.execute(select(events.replays)))
        assert not events.work_pending(connection,current)
        with pytest.raises(rm.ProjectionUnavailable): events.request(connection,current,limit=1)
        assert list(connection.execute(select(events.replays))) == before


def test_readers_are_readonly_and_missing_coverage_never_starts_preparation(model):
    with root(model) as (connection,current): apply(connection,current,1,packet(1))
    for readers in (1,10):
        statements = []
        def record(_c,_cu,statement,*_a): statements.append(' '.join(statement.lower().split()))
        event.listen(model,'before_cursor_execute',record)
        try:
            for _ in range(readers):
                with model.begin() as connection:
                    if model.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
                    assert events.total(connection,rm.state(connection),1) == 1
        finally: event.remove(model,'before_cursor_execute',record)
        assert not any(statement.startswith(('insert ','update ','delete ')) or 'count(' in statement or 'sum(' in statement
            or ' from events ' in statement or ' from '+rm.ledger.name+' ' in statement for statement in statements)
    with root(model) as (connection,current):
        connection.execute(delete(events.replays))
        with pytest.raises(rm.ProjectionUnavailable): events.total(connection,current,1)
        assert events.diagnostics(connection,current)['state'] == 'NOT_PREPARED'
        assert events._control(connection,current) is None


def test_ordinary_counts_are_not_repaired_silently_after_underflow(model):
    with root(model) as (connection,current):
        apply(connection,current,1,packet(1))
        connection.execute(delete(events.counts))
        with pytest.raises(rm.ProjectionUnavailable,match='zero'): events.total(connection,current,1)
        apply(connection,current,1,None)
        assert not events.ready(connection,current)
        assert events._control(connection,current)['error_code'] == 'COUNTER_INCOMPATIBLE'
        assert not events.work_pending(connection,current)


def test_replay_cursor_enqueue_and_waiting_ids_rollback_after_deadline(model,monkeypatch):
    with root(model) as (connection,current):
        apply(connection,current,1,packet(1))
        connection.execute(delete(events.replays))
    original = rm._upsert
    def expire(connection,table,*args,**kwargs):
        result = original(connection,table,*args,**kwargs)
        if table is rm.changes: connection.info['console_projection_budget']=(connection.get_transaction(),0)
        return result
    monkeypatch.setattr(rm,'_upsert',expire)
    with root(model) as (connection,current):
        # Explicit request intent first; the guarded Root page owns its savepoint.
        connection.execute(events.replays.insert().values(tenant_id=current['tenant_id'],protocol=1,
            root_generation=current['generation'],requested=True,cursor_id=0,ceiling_id=1,
            enumerated=False,done=False,waiting_json='[]'))
        before=list(connection.execute(select(events.replays)))
        assert events.guarded_advance(connection,current,1) == 0
        assert list(connection.execute(select(events.replays))) == before
        assert connection.execute(select(rm.changes)).first() is None


def test_invalid_source_index_never_becomes_a_zero_for_a_valid_source(model):
    with root(model) as (connection,current):
        connection.execute(events.rows.insert().values(tenant_id=current['tenant_id'],event_id=999,
            protocol=1,valid=True,source_id=0))
        assert not events.ready(connection,current)
        with pytest.raises(rm.ProjectionUnavailable): events.total(connection,current,1)


def test_natural_postgres_plans_use_sparse_bad_index_and_exact_source_counter(model):
    if model.dialect.name != 'postgresql': pytest.skip('PostgreSQL EXPLAIN contract')
    with root(model) as (connection,current):
        apply(connection,current,1,packet(1))
        connection.execute(text('''INSERT INTO console_completion_event_index(tenant_id,event_id,protocol,valid,source_id)
            SELECT 'neighbor',g,99,true,1 FROM generate_series(1,10000) g'''))
        connection.execute(text('''INSERT INTO console_completion_event_counts(tenant_id,source_id,protocol,recoveries)
            SELECT 'neighbor',g,1,1 FROM generate_series(1,10000) g'''))
        connection.execute(text('''INSERT INTO console_completion_event_index(tenant_id,event_id,protocol,valid,source_id)
            SELECT :tenant,g+1,1,true,g+1 FROM generate_series(1,10000) g'''),dict(tenant=current['tenant_id']))
        for table in (events.rows,events.counts): connection.execute(text('ANALYZE '+table.name))
        statement = events._bad_query(current)
        bad_plan='\n'.join(connection.execute(text('EXPLAIN '+str(statement.compile(connection,compile_kwargs={'literal_binds':True})))).scalars())
        count_plan='\n'.join(connection.execute(text('EXPLAIN SELECT recoveries FROM console_completion_event_counts '
            'WHERE tenant_id=:tenant AND source_id=1'),dict(tenant=current['tenant_id'])).scalars())
        assert 'ix_completion_event_incompatible' in bad_plan and 'Seq Scan' not in bad_plan
        assert 'console_completion_event_counts_pkey' in count_plan and 'Seq Scan' not in count_plan
        owner_plan='\n'.join(connection.execute(text('EXPLAIN SELECT event_id FROM console_completion_event_index '
            'WHERE tenant_id=:tenant AND source_id=900001 LIMIT 1'),dict(tenant=current['tenant_id'])).scalars())
        assert 'ix_completion_event_direct_source' in owner_plan and 'Seq Scan' not in owner_plan
        assert events.total(connection,current,1) == 1
        assert events.total(connection,current,900001) == 0
        predicate=str(events.BAD.compile(connection,compile_kwargs={'literal_binds':True}))
        connection.exec_driver_sql('PREPARE completion_event_bad_probe(varchar) AS SELECT event_id '
            'FROM console_completion_event_index WHERE tenant_id=$1 AND ('+predicate+') ORDER BY event_id LIMIT 1')
        try:
            connection.exec_driver_sql('SET LOCAL plan_cache_mode=force_generic_plan')
            generic='\n'.join(connection.exec_driver_sql("EXPLAIN EXECUTE completion_event_bad_probe('receipts')").scalars())
            assert 'ix_completion_event_incompatible' in generic and 'Seq Scan' not in generic
            sql=str(statement.compile(connection))
            assert 'protocol != 1' in sql and 'source_id <= 0' in sql
        finally: connection.exec_driver_sql('DEALLOCATE completion_event_bad_probe')


def test_cold_empty_certificate_cannot_be_used_to_certify_an_existing_ledger(model):
    with root(model) as (connection,current):
        connection.execute(delete(events.replays))
        assert not events.prepare_empty(connection,current)
        assert events._control(connection,current) is None
        assert not events.ready(connection,current)
        events.request(connection,current,limit=1)
        assert events.total(connection,current,1) == 0  # Explicitly proved empty Event prefix.


def test_counter_zero_row_and_missing_counter_are_never_accepted_as_known_zero(model):
    with root(model) as (connection,current):
        apply(connection,current,1,packet(1))
        connection.execute(update(events.counts).values(recoveries=0))
        with pytest.raises(rm.ProjectionUnavailable): events.total(connection,current,1)
        connection.execute(delete(events.counts))
        with pytest.raises(rm.ProjectionUnavailable): events.total(connection,current,1)


@pytest.mark.parametrize('arguments',[[],['--confirm','--source-id','1'],['--confirm','--project-id','1'],
    ['--confirm','--all'],['--confirm','--batch-id','1']])
def test_cli_preparation_requires_confirmation_and_does_not_expand_or_accept_unrelated_scope(monkeypatch,arguments):
    path=Path(__file__).resolve().parents[1]/'scripts'/'console-read-models.py'
    spec=importlib.util.spec_from_file_location('direct_event_cli',path)
    cli=importlib.util.module_from_spec(spec); spec.loader.exec_module(cli)
    monkeypatch.setattr('sys.argv',[str(path),'prepare-completion-events',*arguments])
    with pytest.raises(SystemExit) as error: cli.main()
    assert error.value.code == 2


def test_cli_calls_only_the_explicit_admitted_preparation(monkeypatch):
    path=Path(__file__).resolve().parents[1]/'scripts'/'console-read-models.py'
    spec=importlib.util.spec_from_file_location('direct_event_cli',path)
    cli=importlib.util.module_from_spec(spec); spec.loader.exec_module(cli)
    called=[]
    def prepare(engine): called.append(engine); return dict(state='PENDING')
    monkeypatch.setattr(cli.models.completion_events,'prepare',prepare)
    monkeypatch.setattr('sys.argv',[str(path),'prepare-completion-events','--confirm'])
    assert cli.main() == 0 and called == [cli.engine]


def test_namespace_gc_removes_only_its_event_rows_counts_and_control_with_json_cursors(model):
    from app import console_generation_cleanup as cleanup
    with root(model) as (connection,current):
        apply(connection,current,1,packet(1)); apply(connection,current,2,packet(2))
        for table in (events.rows,events.counts,events.replays):
            originals=list(connection.execute(select(table)).mappings())
            for tenant in ('events-retired','events-neighbor'):
                connection.execute(table.insert(),[dict(row,tenant_id=tenant) for row in originals])
    for table,expected in ((events.rows,2),(events.counts,2),(events.replays,1)):
        removed,cursor=0,[]
        for _ in range(8):
            with model.begin() as connection:
                page,after=cleanup._page(connection,cleanup._table(table.name),'events-retired',cursor,1)
                removed+=len(page); cursor=json.loads(rm.dumps(after))
                if not page: break
        assert removed == expected
        with model.connect() as connection:
            assert connection.execute(select(table).where(table.c.tenant_id == 'events-retired')).first() is None
            assert len(list(connection.execute(select(table).where(table.c.tenant_id == 'events-neighbor')))) == expected
    with model.connect() as connection: assert events.total(connection,rm.state(connection),1) == 1
