"""Explicit laboratory installation drains through the real, admitted Root."""
import json
import time
from concurrent.futures import ThreadPoolExecutor
from queue import Queue

import pytest
from sqlalchemy import delete,event,inspect,select,text,update
from sqlalchemy.orm import Session

from app import main,maintenance,console_read_models as rm
from app import console_source_raw_epochs as raw
from app import console_source_raw_replay as replay
from app import console_source_raw_preparation as preparation
from app import console_source_raw_closure as closure
from app import console_generation_context as context
from test_console_report_statistics import report_model
from test_console_cost_adapter import cost_model
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture
def model(report_model):
    if report_model.dialect.name!='postgresql':pytest.skip('Explicit PostgreSQL-only raw kernel')
    with report_model.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        raw.prepare(connection)
        raw.prime_groups(connection,[('wave-objects',1),('wave-objects',2),('wave-objects',3),('queue-segments',1)])
        raw.install(connection)
        raw.enroll(connection,1,[])
    return report_model


def packet(engine,identity=1):
    with engine.connect() as connection:
        current=rm.state(connection)
        value=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type=='objects',rm.ledger.c.entity_id==identity))
        return json.loads(value) if value is not None else None


def mutate_without_generic_wakeup(engine,*,remove=False,identity=1):
    with engine.begin() as connection:
        if remove:connection.execute(delete(main.ObjectRecord).where(main.ObjectRecord.id==identity))
        else:connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==identity).values(
            size_bytes=main.ObjectRecord.size_bytes+7))
        # Deliberately remove only this known wakeup to prove raw input reaches
        # the ordinary pipeline; this is not a production repair command.
        connection.execute(delete(rm.changes).where(rm.changes.c.entity_type=='objects',rm.changes.c.entity_id==identity))


def tick(engine,limit=8):
    result=rm.consume(engine,batch_size=limit,budget_seconds=30)
    assert result['processed']+result['inventory_processed']<=limit,result
    return result


def drain(engine,limit=8):
    total=0
    for _ in range(40):
        total+=tick(engine,limit)['source_raw_processed']
        with engine.connect() as connection:
            if connection.execute(select(raw.changes).limit(1)).first() is None:return total
    pytest.fail('Raw signals did not drain through Root')


def test_explicit_preparation_uses_real_root_budget_atomicity_and_preserves_generic_progress(report_model,monkeypatch):
    if report_model.dialect.name!='postgresql':pytest.skip('PostgreSQL-only raw preparation')
    engine=report_model
    requested=preparation.request(engine)
    assert requested['phase']=='GUARD' and not requested['capture_ready']
    original=rm._payloads
    def fail(*_args,**_kwargs):raise RuntimeError('fault after preparation unit')
    monkeypatch.setattr(rm,'_payloads',fail)
    with pytest.raises(RuntimeError,match='fault after preparation unit'):tick(engine,limit=12)
    with engine.connect() as connection:
        assert preparation.status(connection,rm.state(connection))['phase']=='GUARD'
        assert raw._read_control(connection)['installed']==[]
    monkeypatch.setattr(rm,'_payloads',original)
    initial=packet(engine,2)['b'];turns=0;preparing=0
    for _ in range(100):
        with engine.begin() as connection:
            connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==2)
                .values(size_bytes=main.ObjectRecord.size_bytes+1))
        turns+=1
        result=tick(engine,limit=12)
        preparing+=result['source_raw_state']=='PREPARING'
        if result['source_raw_state']=='PREPARING':assert not result['scan_only']
        with engine.connect() as connection:
            final=preparation.status(connection,rm.state(connection))
        if final['state']=='READY':break
    else:pytest.fail('Real Root did not finish the explicit preparation')
    assert preparing>=10 and final['capture_ready'] and not final['matches'] and not final['readers_enabled']
    assert packet(engine,2)['b']==initial+turns
    before=packet(engine)
    with engine.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        raw.enroll(connection,1,[])
        assert connection.execute(select(rm.routes).where(rm.routes.c.enabled.is_(True))).first() is None
    mutate_without_generic_wakeup(engine)
    assert drain(engine,limit=12)>=1
    assert packet(engine)['b']==before['b']+7


def test_maintenance_suspends_requested_preparation_without_advancing_its_checkpoint(report_model):
    if report_model.dialect.name!='postgresql':pytest.skip('PostgreSQL-only raw preparation')
    preparation.request(report_model)
    with report_model.connect() as connection:
        before=dict(connection.execute(select(preparation.jobs)).mappings().one())
    maintenance.enter(report_model,actor='test-only',reason='raw preparation barrier')
    assert rm.consume(report_model,batch_size=12,budget_seconds=30)==dict(state='PAUSED',processed=0)
    with report_model.connect() as connection:
        assert dict(connection.execute(select(preparation.jobs)).mappings().one())==before
        assert raw._read_control(connection)['installed']==[]
    with pytest.raises(rm.ProjectionUnavailable,match='manutenção'):preparation.request(report_model)


def test_one_entity_raw_preparation_progresses_even_with_continuously_pending_cost_work(report_model,monkeypatch):
    if report_model.dialect.name!='postgresql':pytest.skip('PostgreSQL-only raw preparation')
    preparation.request(report_model)
    # A continuously dirty financial producer is a legitimate independent
    # lane. Its reservation must not consume every one-entity raw turn.
    monkeypatch.setattr(rm.cost_units,'work_pending',lambda *_a:True)
    preparing=0;financial=0;generic=0
    for _ in range(16):
        with report_model.begin() as connection:
            current=rm.state(connection)
            rm.enqueue(connection,current,'objects',2)
        result=tick(report_model,limit=1)
        preparing+=result['source_raw_state']=='PREPARING'
        generic+=result['processed']
        if int(current['version'])%8==3:
            assert result['source_raw_state']=='RESERVED'
            financial+=1
    assert preparing>=2 and financial>=2 and generic>0


def test_one_entity_empty_raw_schema_keeps_both_original_financial_reservations(report_model,monkeypatch):
    if report_model.dialect.name!='postgresql':pytest.skip('PostgreSQL inactive raw installation')
    with report_model.connect() as connection:
        assert inspect(connection).has_table(raw.control.name) and not raw.requested(connection)
    monkeypatch.setattr(rm.cost_units,'work_pending',lambda *_a:True)
    reserved=set();generic=0
    for _ in range(16):
        with report_model.begin() as connection:
            current=rm.state(connection)
            rm.enqueue(connection,current,'objects',2)
        result=tick(report_model,limit=1)
        generic+=result['processed']
        if int(current['version'])%4==3:
            assert result['source_raw_state']=='RESERVED'
            reserved.add(int(current['version'])%8)
    assert reserved=={3,7} and generic>0
    with report_model.connect() as connection:
        assert not raw.requested(connection)
        assert connection.execute(select(preparation.jobs)).first() is None


def test_original_dependency_closure_runs_in_real_root_without_a_second_worker_or_reader_promotion(report_model):
    if report_model.dialect.name!='postgresql':pytest.skip('PostgreSQL-only original closure')
    preparation.request(report_model)
    for _ in range(80):
        tick(report_model,limit=40)
        with report_model.connect() as connection:
            if preparation.ready(connection,rm.state(connection)):break
    else:pytest.fail('Real Root did not prepare original tracking')
    requested=closure.request(report_model,1,max_members=100)
    assert not requested['closure_complete']
    turns=0
    for _ in range(240):
        result=rm.consume(report_model,batch_size=40,budget_seconds=2)
        assert result['processed']+result['inventory_processed']<=40
        turns+=result['source_raw_state']=='CLOSING'
        with report_model.connect() as connection:
            job=closure.status(connection,rm.state(connection),1)
        if job['state'] not in {'WORKING','BACKOFF'}:break
    else:pytest.fail('Real Root did not finish original dependency closure')
    assert turns>20 and job['state']=='COVERED' and job['closure_complete']
    assert not job['matches'] and not job['original_fence_complete'] and not job['readers_enabled']
    with report_model.connect() as connection:
        assert not raw.pending(connection,1)
        assert connection.execute(select(rm.routes).where(rm.routes.c.enabled.is_(True))).first() is None


def test_private_board_uses_only_real_root_residual_budget(report_model):
    from app import console_flight_board_epoch as board, console_flight_board_reference_jobs as jobs
    from app import console_flight_board_requests as board_requests
    model=report_model
    if model.dialect.name!='postgresql':pytest.skip('PostgreSQL-only timeline')
    preparation.request(model)
    for _ in range(80):
        tick(model,limit=40)
        with model.connect() as connection:
            if preparation.ready(connection,rm.state(connection)):break
    else:pytest.fail('Missing tracking')
    with model.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        board.install(connection)
        board.prepare_anchor_storage(connection)
    closure.request(model,1,max_members=100)
    for _ in range(240):
        result=rm.consume(model,batch_size=40,budget_seconds=30)
        assert 'board_reference' not in result
        with model.connect() as connection:
            status=closure.status(connection,rm.state(connection),1)
            if status['closure_complete']:break
            assert status['state'] in {'WORKING','BACKOFF'},status
    else:pytest.fail('Missing closure')
    def turn():
        for _ in range(20):
            result=rm.consume(model,batch_size=40,budget_seconds=30,_board_target=(1,1))
            assert result['processed']+result['inventory_processed']+result.get('board_composition_processed',0)<=40
            if 'board_reference' in result:
                record=result['board_reference']
                assert not record['coverage_verified'] and not record['reader_approved']
                assert record['used']==result['board_composition_processed']
                assert record['used']>0
                if record['phase']=='OBJECTS_COMPARED':
                    assert record['used']==2
                    assert record['comparison']['agreement']
                    assert record['comparison']['not_compared']==['attempts','lane','forecast']
                return record['phase']
        pytest.fail('No residual budget')
    assert turn()=='UNAVAILABLE'
    with model.begin() as connection:
        jobs.metadata.create_all(connection)
    assert turn()=='STARTED'
    for _ in range(10):
        phase=turn()
        if phase=='OBJECTS_DONE':break
        assert phase=='OBJECTS'
    else:pytest.fail('Root did not finish object pages')
    assert turn()=='OBJECTS_COMPARED'
    small=rm.consume(model,batch_size=1,budget_seconds=30,_board_target=(1,1))
    assert 'board_reference' not in small
    assert small['processed']+small['inventory_processed']<=1
    with model.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        board_requests.install(connection)
        current=rm.state(connection)
        requested=board_requests.request(connection,current,1,1)
        assert requested['phase']=='OBJECTS' and requested['state']=='WORKING'
    for _ in range(20):
        durable=rm.consume(model,batch_size=40,budget_seconds=30,_board_requests=True)
        if 'board_request' in durable:break
    else:pytest.fail('Durable request did not receive residual Root budget')
    assert durable['board_composition_processed']==durable['board_request']['used']==2
    assert durable['board_request']['phase']=='OBJECTS_COMPARED'
    assert durable['board_request']['request_phase']=='ATTEMPTS'
    assert durable['processed']+durable['inventory_processed']+durable['board_composition_processed']<=40
    with model.connect() as connection:
        saved=connection.execute(select(board_requests.requests.c.phase,
            board_requests.requests.c.state)).one()
        assert saved==('ATTEMPTS','WORKING')
    with model.connect() as connection:
        assert connection.execute(select(rm.routes).where(rm.routes.c.enabled.is_(True))).first() is None


def test_one_entity_closure_and_raw_debt_share_turns_with_financial_and_generic_work(report_model,monkeypatch):
    if report_model.dialect.name!='postgresql':pytest.skip('PostgreSQL-only original closure')
    preparation.request(report_model)
    for _ in range(80):
        tick(report_model,limit=40)
        with report_model.connect() as connection:
            if preparation.ready(connection,rm.state(connection)):break
    else:pytest.fail('Real Root did not prepare original tracking')
    closure.request(report_model,1,max_members=100)
    monkeypatch.setattr(rm.cost_units,'work_pending',lambda *_a:True)
    closing=raw_applied=financial=generic=0
    for _ in range(48):
        with report_model.begin() as connection:
            current=rm.state(connection)
            rm.enqueue(connection,current,'objects',2)
        result=tick(report_model,limit=1)
        closing+=result['source_raw_state']=='CLOSING'
        raw_applied+=result['source_raw_processed']
        generic+=bool(result['processed'] and not result['source_raw_processed'])
        if current['version']%8==3:
            assert result['source_raw_state']=='RESERVED'
            financial+=1
    assert closing>=3 and raw_applied>=2 and financial>=6 and generic>0


def test_raw_wakeup_without_generic_inbox_runs_full_root_compensation(model):
    before=packet(model)
    with model.connect() as connection:stamp=raw.snapshot(connection,1)
    mutate_without_generic_wakeup(model)
    assert drain(model)==1
    assert packet(model)['b']==before['b']+7
    with model.connect() as connection:
        assert not raw.pending(connection,1) and not raw.unchanged(connection,stamp)
        assert connection.execute(select(rm.routes).where(rm.routes.c.enabled.is_(True))).first() is None


@pytest.mark.parametrize('remove',[False,True])
def test_new_foreign_enrollment_replays_a_pre_subscription_change_through_real_root(model,monkeypatch,remove):
    with Session(model) as session:
        session.add(main.Source(id=2,name='Foreign raw source',s3_bucket='foreign',destination_bucket='foreign',
            aws_region='sa-east-1',aws_connection_id=1,migration_project_id=1))
        session.flush()
        session.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==8).values(source_id=2,wave_id=None))
        session.commit()
    drain(model,limit=12)
    before=packet(model,8)
    with model.connect() as connection:stamp=raw.snapshot(connection,1)
    mutate_without_generic_wakeup(model,remove=remove,identity=8)
    with model.connect() as connection:
        assert raw.unchanged(connection,stamp)  # Exact foreign dependency not enrolled yet.
        assert raw.pending(connection,2) and not raw.pending(connection,1)
    with model.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        result=raw.enroll_and_replay(connection,1,[],[('objects',8)])
        assert result['replayed']==1 and not result['matches']
        assert raw.pending(connection,1)
    if not remove:
        original=raw.acknowledge
        def fail(connection,receipts):
            applied=original(connection,receipts)
            assert applied['acknowledged']>=1
            raise RuntimeError('fault after enrollment replay ACK')
        monkeypatch.setattr(raw,'acknowledge',fail)
        with pytest.raises(RuntimeError,match='after enrollment replay ACK'):tick(model,limit=12)
        assert packet(model,8)==before
        with model.connect() as connection:assert raw.pending(connection,1) and raw.pending(connection,2)
        monkeypatch.setattr(raw,'acknowledge',original)
    assert drain(model,limit=12)==2  # One identity, two independently owed ACKs.
    assert packet(model,8) is None if remove else packet(model,8)['b']==before['b']+7
    with model.connect() as connection:
        assert not raw.pending(connection,1) and not raw.unchanged(connection,stamp)
        assert connection.execute(select(rm.routes).where(rm.routes.c.enabled.is_(True))).first() is None


def test_fanout_receipts_share_apply_and_count_against_one_root_budget(model):
    before=packet(model)
    with model.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        for source in (2,3):raw.enroll(connection,source,[('objects',1)])
    mutate_without_generic_wakeup(model)
    assert drain(model,limit=3)==3
    assert packet(model)['b']==before['b']+7
    with model.connect() as connection:
        current=rm.state(connection)
        # Exactly the same native packet/counters as a repeated generic replay.
        expected=rm.scope_payload(connection,current,'source',1)
    with model.begin() as connection:rm.enqueue(connection,rm.state(connection),'objects',1)
    tick(model,limit=3)
    with model.connect() as connection:
        assert rm.scope_payload(connection,rm.state(connection),'source',1)==expected


def test_raw_deletion_uses_root_tombstone_not_zero_or_stale_packet(model):
    # Object1 is referenced by the fixture's queue FK. Use the independent
    # native object8; do not weaken real FK constraints to manufacture a test.
    assert packet(model,8) is not None
    mutate_without_generic_wakeup(model,remove=True,identity=8)
    assert drain(model)==1
    assert packet(model,8) is None


def test_only_flight_handoff_propagates_capture_timeout(pricing_postgres, monkeypatch):
    monkeypatch.setattr(rm.scopes, 'configuration', lambda _: {'source_ids': None})
    with pricing_postgres.begin() as connection:
        raw.control.create(connection)
        def timeout(conn):
            conn.execute(text('INSERT INTO deadline_probe VALUES (1)'))
            raise raw.Unavailable('RAW_EPOCH_TIME_BUDGET')
        connection.execute(text('CREATE TEMP TABLE deadline_probe (id integer)'))
        monkeypatch.setattr(raw, '_admitted', timeout)
        assert replay._page(connection, {}, 8) == ([], 'INCOMPATIBLE', 0)
        with pytest.raises(raw.Unavailable, match='RAW_EPOCH_TIME_BUDGET'):
            replay._page(connection, {}, 8, flight_handoff=True)
        assert connection.scalar(text('SELECT count(*) FROM deadline_probe')) == 0


def test_timed_out_raw_page_rolls_back_and_replays(model, monkeypatch):
    before = packet(model)
    mutate_without_generic_wakeup(model)
    with model.connect() as connection:
        version = rm.state(connection)['version']
    with monkeypatch.context() as run:
        def timeout(*args):
            raise raw.Unavailable('RAW_EPOCH_TIME_BUDGET')
        run.setattr(replay, '_source_page', timeout)
        with pytest.raises(raw.Unavailable, match='RAW_EPOCH_TIME_BUDGET'):
            rm.consume(model, batch_size=8, budget_seconds=30, _flight_handoff='a' * 32)
    with model.connect() as connection:
        assert rm.state(connection)['version'] == version
        assert raw.pending(connection, 1)
    assert packet(model) == before
    assert drain(model) == 1 and packet(model)['b'] == before['b'] + 7


def test_failure_after_ack_rolls_back_epoch_ledger_and_receipt_together(model,monkeypatch):
    before=packet(model)
    with model.connect() as connection:stamp=raw.snapshot(connection,1)
    mutate_without_generic_wakeup(model)
    original=raw.acknowledge
    def fail(connection,receipts):
        assert original(connection,receipts)['acknowledged']==1
        raise RuntimeError('injected after raw ACK')
    monkeypatch.setattr(raw,'acknowledge',fail)
    with pytest.raises(RuntimeError,match='injected after raw ACK'):tick(model)
    assert packet(model)==before
    with model.connect() as connection:
        assert raw.pending(connection,1)
        assert connection.scalar(select(raw.epochs.c.cookie).where(raw.epochs.c.source_id==1))==stamp['source_cookie']
    monkeypatch.setattr(raw,'acknowledge',original)
    assert drain(model)==1 and packet(model)['b']==before['b']+7


def test_raw_lock_precedes_canonical_inbox_and_writer_finishes_after_root_commit(model,monkeypatch):
    before=packet(model)
    # Keep the real generic wakeup, too: both locks must release at commit.
    with model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==1).values(
            size_bytes=main.ObjectRecord.size_bytes+7))
    original=rm._payloads
    started=Queue();fired=[]
    def writer():
        with model.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout='10s'"))
            started.put(connection.scalar(text('SELECT pg_backend_pid()')))
            connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==1).values(
                size_bytes=main.ObjectRecord.size_bytes+7))
    with ThreadPoolExecutor(max_workers=1) as pool:
        def after_selection(connection,work):
            if not fired and any(row['entity_type']=='objects' and row['entity_id']==1 for row in work):
                fired.append(pool.submit(writer))
                pid=started.get(timeout=2)
                own=connection.scalar(text('SELECT pg_backend_pid()'))
                deadline=time.monotonic()+2
                while time.monotonic()<deadline:
                    blockers=connection.scalar(text('SELECT pg_blocking_pids(:pid)'),dict(pid=pid))
                    if own in blockers:break
                    time.sleep(.01)
                else:pytest.fail('Writer did not wait for the selected per-item Root lock')
                assert not fired[0].done()
            return original(connection,work)
        monkeypatch.setattr(rm,'_payloads',after_selection)
        result=tick(model)
        assert fired and result['source_raw_processed']==1
        assert packet(model)['b']==before['b']+7
        fired[0].result(timeout=10)
    with model.connect() as connection:assert raw.pending(connection,1)
    assert drain(model)==1
    assert packet(model)['b']==before['b']+14


def test_future_aggregate_preserves_signal_but_does_not_rollback_healthy_root_apply(model):
    before=packet(model)
    mutate_without_generic_wakeup(model)
    with model.begin() as connection:
        connection.execute(update(raw.epochs).where(raw.epochs.c.source_id==1).values(protocol=99))
    result=tick(model)
    assert result['source_raw_processed']==0 and packet(model)['b']==before['b']+7
    with model.connect() as connection:
        assert raw.pending(connection,1)
        assert connection.scalar(select(raw.epochs.c.protocol).where(raw.epochs.c.source_id==1))==99


def test_maintenance_prevents_raw_selection_and_ack(model,monkeypatch):
    mutate_without_generic_wakeup(model)
    state=maintenance.enter(model,actor='test-only',reason='raw Root maintenance barrier')
    assert state['active']
    def forbidden(*_args,**_kwargs):raise AssertionError('Paused Root must not select raw inputs')
    monkeypatch.setattr(replay,'fetch',forbidden)
    assert rm.consume(model,batch_size=8,budget_seconds=30)==dict(state='PAUSED',processed=0)
    with model.connect() as connection:assert raw.pending(connection,1)


def test_candidate_context_never_drains_canonical_raw_queue(model):
    mutate_without_generic_wakeup(model)
    with model.begin() as connection,context.candidate():
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        receipts,state,overhead=replay._page(connection,{},8)
        assert receipts==[] and state=='OFF'
    with model.connect() as connection:assert raw.pending(connection,1)


def test_one_entity_turn_eventually_services_raw_under_continuous_generic_wakeups(model):
    before=packet(model)
    mutate_without_generic_wakeup(model)
    for _ in range(40):
        with model.begin() as connection:rm.enqueue(connection,rm.state(connection),'objects',2)
        result=tick(model,limit=1)
        if result['source_raw_processed']:break
    else:pytest.fail('A one-entity Root starved its raw signal')
    assert packet(model)['b']==before['b']+7


def test_raw_wakeup_is_mirrored_before_ack_when_replacement_is_being_prepared(model):
    requested=rm.generation_rebuild.request(model)
    mutate_without_generic_wakeup(model)
    # Explicit already-admitted Root TX, before preparation can enumerate the
    # native object. The wakeup must come from raw replay, not baseline copying.
    with model.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        # The reserved auxiliary lane and the empty source0 directory probe
        # are paid. Leave two input slots so source1 can be mirrored here.
        result=rm._consume(model,batch_size=12,budget_seconds=30,_connection=connection,_scheduled=True)
        assert result['source_raw_processed']==1
        assert connection.execute(select(rm.changes.c.entity_id).where(
            rm.changes.c.tenant_id==requested['candidate_tenant'],rm.changes.c.entity_type=='objects',
            rm.changes.c.entity_id==1)).first() is not None
        assert not raw.pending(connection,1)


@pytest.mark.parametrize('damaged',['control','disabled-trigger','receipt','control-type'])
def test_incompatible_raw_metadata_never_acks_but_keeps_ordinary_root_work_available(model,damaged):
    before=packet(model)
    mutate_without_generic_wakeup(model)
    with model.begin() as connection:
        if damaged=='control':connection.execute(update(raw.control).values(protocol=99))
        elif damaged=='receipt':connection.execute(update(raw.changes).values(protocol=99))
        elif damaged=='control-type':
            connection.execute(text('ALTER TABLE console_source_raw_epoch_control ALTER COLUMN tracking TYPE text'))
            connection.execute(text("UPDATE console_source_raw_epoch_control SET tracking=repeat('x',1000000)"))
        else:connection.execute(text('ALTER TABLE objects DISABLE TRIGGER console_original_epoch_objects'))
        rm.enqueue(connection,rm.state(connection),'objects',1)
    queries=[]
    def record(_c,_cu,statement,*_a):queries.append(' '.join(statement.lower().split()))
    event.listen(model,'before_cursor_execute',record)
    try:result=tick(model)
    finally:event.remove(model,'before_cursor_execute',record)
    assert result['source_raw_processed']==0 and packet(model)['b']==before['b']+7
    if damaged=='control-type':
        assert not any(' from console_source_raw_epoch_control ' in sql for sql in queries)
    with model.connect() as connection:
        assert raw.pending(connection,1)
        with pytest.raises(raw.Unavailable):raw.snapshot(connection,1)


def test_finite_cohort_cannot_ack_foreign_inputs_as_global_coverage(model):
    mutate_without_generic_wakeup(model)
    with model.begin() as connection:
        current=rm.state(connection)
        connection.execute(update(rm.scopes.activation).where(
            rm.scopes.activation.c.tenant_id==current['tenant_id']).values(kind='source',identity=1))
        connection.info.pop('console_activation_scope',None)
        receipts,state,overhead=replay._page(connection,current,8)
        assert receipts==[] and state=='GLOBAL_COVERAGE_REQUIRED'
        assert raw.pending(connection,1)


@pytest.mark.parametrize('problem',['locked','epoch','cookie','future-protocol','unknown-kind','structural-reason'])
def test_real_root_cold_source_advances_despite_unrelated_hot_or_bad_source(model,problem):
    with Session(model) as session:
        session.add(main.Source(id=2,name='Other local source',s3_bucket='other-test-only',destination_bucket='other-test-only',
            aws_region='sa-east-1',aws_connection_id=1,migration_project_id=1,status='DISCOVERED'))
        session.flush()
        # Cross-owner wave membership is intentional and supported; changing
        # this object's size does not mutate source1's own inventory totals.
        session.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==2).values(source_id=2))
        session.commit()
    drain(model)
    before=packet(model)
    mutate_without_generic_wakeup(model,identity=2)  # older hot/bad signal
    mutate_without_generic_wakeup(model,identity=1)  # younger cold signal
    with model.begin() as connection:
        if problem=='epoch':connection.execute(update(raw.epochs).where(raw.epochs.c.source_id==2).values(protocol=99))
        elif problem=='cookie':connection.execute(update(raw.changes).where(raw.changes.c.source_id==2).values(cookie='z'*32))
        elif problem=='future-protocol':connection.execute(update(raw.changes).where(raw.changes.c.source_id==2).values(protocol=99))
        elif problem=='unknown-kind':connection.execute(update(raw.changes).where(raw.changes.c.source_id==2).values(kind='FUTURE_KIND'))
        elif problem=='structural-reason':connection.execute(update(raw.changes).where(raw.changes.c.source_id==2).values(hold_reason='FUTURE_REASON'))
        saved=dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())
    with model.connect() as writer:
        transaction=writer.begin()
        try:
            if problem=='locked':
                writer.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==2).values(size_bytes=main.ObjectRecord.size_bytes+7))
            for _ in range(20):
                tick(model,limit=1 if problem=='locked' else 20)
                with model.connect() as connection:
                    cold_done=not raw.pending(connection,1)
                    quarantine_done=(problem not in {'epoch','cookie','unknown-kind'} or
                        connection.scalar(select(raw.changes.c.schedule_state).where(raw.changes.c.source_id==2))=='HELD')
                    if problem=='structural-reason':
                        quarantine_done=connection.scalar(select(raw.directories.c.state).where(raw.directories.c.source_id==2))=='BLOCKED'
                    if cold_done and quarantine_done:break
            else:pytest.fail('Cold source was hidden by '+problem)
            assert packet(model)['b']==before['b']+7
            with model.connect() as connection:
                assert raw.snapshot(connection,1)['source_id']==1
                assert raw.pending(connection,2)
                other=dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())
                if problem in {'future-protocol','structural-reason'}:assert other==saved
                elif problem!='locked':
                    assert other['schedule_state']=='HELD'
                    assert all(other[key]==value for key,value in saved.items() if key not in {'schedule_state','hold_reason'})
        finally:transaction.rollback()


def test_timeline_handoff_never_treats_locked_raw_input_as_empty(model):
    before = packet(model)
    mutate_without_generic_wakeup(model)
    with model.begin() as writer:
        assert writer.execute(select(raw.changes).where(
            raw.changes.c.source_id == 1).with_for_update()).first()
        version = rm.state(writer)['version']
        turn = rm.consume(model, batch_size=40, _flight_handoff=True)
        assert turn['version'] > version and not turn['source_raw_processed']
        assert raw.pending(writer, 1)
    assert drain(model) == 1
    assert packet(model)['b'] == before['b'] + 7


def test_directory_only_work_does_not_force_projects_or_accelerate_idle_polling(model,monkeypatch):
    from app import console_read_worker as worker
    original=rm._publish_projects
    forced=[]
    def observe(*args,**kwargs):
        forced.append(kwargs.get('force',False))
        return original(*args,**kwargs)
    monkeypatch.setattr(rm,'_publish_projects',observe)
    for _ in range(10):
        forced.clear()
        result=tick(model,limit=8)
        if result['scan_only']:
            assert not any(forced)
            assert worker._poll_delay(result,worker.Budget())==5.
            assert result['processed']==0 and result['source_raw_processed']==0
            return
    pytest.fail('Quiescent raw directories did not reach idle pacing')
