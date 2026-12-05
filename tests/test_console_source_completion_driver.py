"""Explicit source requests finish through the admitted Root, including texts."""
from datetime import timedelta
import importlib.util
import json
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import create_engine,event,select,text,update
from sqlalchemy.orm import Session

from app import main,maintenance,console_read_models as rm
from app import console_source_completion_driver as driver
from app import console_completion_texts as texts
from test_console_completion_geometry import report_model,cost_model,pricing_postgres,prepared_geometry,root,AT
from test_console_read_models import settle


def test_default_empty_queue_does_not_even_load_the_cohort_catalog(monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:')
    current=dict(tenant_id='empty',generation='a'*32,version=1,state='SHADOW',capture_enabled=True,baseline_complete=True)
    def forbidden(*_args,**_kwargs):raise AssertionError('Empty queue must not load cohort sources')
    monkeypatch.setattr(driver,'_eligible',forbidden)
    with engine.begin() as connection:
        driver.metadata.create_all(connection)
        driver.retention.metadata.create_all(connection)
        driver.watch.metadata.create_all(connection)
        assert not driver.work_pending(connection,current)
    engine.dispose()


@pytest.fixture
def model(report_model,monkeypatch):
    monkeypatch.setattr(texts,'LOCK_ID',uuid4().int % 2**63)
    with Session(report_model) as session:
        session.execute(update(main.Source).where(main.Source.id == 1).values(status='DISCOVERED'))
        session.execute(update(main.ObjectRecord).where(main.ObjectRecord.source_id == 1).values(
            state='VERIFIED',delivery_integrity_status='OCI_ACCEPTED'))
        session.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(
            host_capacity_reason='old host 😀 '*1000,autoscale_reason='old decision'))
        session.commit()
    settle(report_model)
    return report_model


def state(engine):
    with engine.connect() as connection:return driver.status(connection,rm.state(connection),1)


def drive(engine,monkeypatch,*,until=None,steps=350):
    with engine.connect() as connection:clock=rm.now()
    for tick in range(steps):
        monkeypatch.setattr(rm,'now',lambda tick=tick:clock+timedelta(seconds=tick+1))
        result=rm.consume(engine,batch_size=20,budget_seconds=30)
        assert result['processed']+result['inventory_processed'] <= 20
        current=state(engine)
        if until(current) if until is not None else current['state'] in {'IDLE','BLOCKED','CANCELLED'}:return current
    pytest.fail('Source Root job did not advance: '+json.dumps(current,default=str))


def test_request_only_enqueues_root_prepares_texts_receipts_and_a_new_complete_point(model,monkeypatch):
    with model.connect() as connection:
        before_tasks=list(connection.execute(select(main.Task)))
        before_routes=list(connection.execute(select(rm.routes)))
        assert connection.execute(select(driver.jobs)).first() is None
    result=driver.request(model,1)
    assert result['phase'] == 'QUEUED' and result['generation'] is None and not result['readers_enabled']
    sql=[]
    def capture(_c,_cu,statement,*_a):sql.append(' '.join(statement.lower().split()))
    event.listen(model,'before_cursor_execute',capture)
    try:
        waiting=drive(model,monkeypatch,until=lambda row:row['phase'] == 'TEXT_RECEIPTS')
        old=waiting['generation']
        assert waiting['normalize_cursor'] == 2
        if model.dialect.name == 'postgresql':model.dispose()
        finished=drive(model,monkeypatch)
    finally:event.remove(model,'before_cursor_execute',capture)
    assert finished['state'] == 'IDLE' and finished['last_generation'] != old,finished
    with model.connect() as connection:
        current=rm.state(connection)
        actual=driver.document.result(connection,current,finished['last_generation'])
        assert actual['statistics']['available'] and len(actual['statistics']['autoscaling']['curve']) == 2
        assert connection.scalar(select(driver.builds.jobs.c.state).where(driver.builds.jobs.c.generation == old)) == 'ABORTED'
        old_packet=json.loads(connection.scalar(select(driver.builds.contexts.copies.c.payload_json).where(
            driver.builds.contexts.copies.c.generation == old,driver.builds.contexts.copies.c.entity_type == driver.builds.curve.KIND,
            driver.builds.contexts.copies.c.entity_id == 1)))
        assert old_packet['completion_text_ref'] is None  # Never repaired using the new canonical text.
        assert connection.scalar(select(driver.retention.retired.c.source_id).where(
            driver.retention.retired.c.generation == old)) == 1
        assert connection.execute(select(driver.retention.retired).where(
            driver.retention.retired.c.generation == finished['last_generation'])).first() is None
        assert list(connection.execute(select(main.Task))) == before_tasks
        assert list(connection.execute(select(rm.routes))) == before_routes
        assert not driver.work_pending(connection,current)
    full=[s for s in sql if s.startswith('select transfer_dispatch_batches.host_capacity_reason, transfer_dispatch_batches.autoscale_reason')]
    assert len(full) == 2  # One admitted physical read per missing sampled decision.


def test_byte_admission_blocks_without_body_read_and_explicit_request_resumes_same_checkpoint(model,monkeypatch):
    driver.request(model,1,max_text_bytes=1)
    blocked=drive(model,monkeypatch)
    assert blocked['state'] == 'BLOCKED' and blocked['error_code'] == 'TEXT_ADMISSION_REQUIRED'
    assert blocked['phase'] == 'TEXT_NORMALIZE' and blocked['normalize_cursor'] == 0
    with model.connect() as connection:
        assert not driver.work_pending(connection,rm.state(connection))
        assert connection.execute(select(texts.documents)).first() is None
        assert driver.builds.contexts._head(connection,rm.state(connection))['capturing_generation'] is None
    resumed=driver.request(model,1,max_text_bytes=texts.DEFAULT_MAX_BYTES)
    assert resumed['generation'] == blocked['generation'] and resumed['phase'] == blocked['phase']
    assert drive(model,monkeypatch)['state'] == 'IDLE'


def test_cancel_releases_capture_and_does_not_change_domain_tasks_or_policies(model,monkeypatch):
    driver.request(model,1)
    row=drive(model,monkeypatch,until=lambda row:row['generation'] is not None)
    with model.connect() as connection:
        assert driver.builds.contexts._head(connection,rm.state(connection))['capturing_generation'] == row['generation']
    assert driver.cancel(model,1)['state'] == 'CANCELLED'
    with model.connect() as connection:
        current=rm.state(connection)
        assert driver.builds.contexts._head(connection,current)['capturing_generation'] is None
        assert not driver.work_pending(connection,current)
        assert connection.scalar(select(driver.retention.retired.c.source_id).where(
            driver.retention.retired.c.generation == row['generation'])) == 1
    assert driver.request(model,1)['phase'] == 'QUEUED'
    assert drive(model,monkeypatch)['state'] == 'IDLE'


@pytest.mark.parametrize('future',[False,True])
def test_corrupt_known_control_quarantines_without_spin_and_future_protocol_is_untouched(model,future):
    driver.request(model,1)
    with model.begin() as connection:
        connection.execute(update(driver.jobs).values(**(dict(protocol=99) if future else dict(pending_json='['))))
        original=dict(connection.execute(select(driver.jobs)).mappings().one())
    rm.consume(model,batch_size=20,budget_seconds=30)
    with model.connect() as connection:
        row=dict(connection.execute(select(driver.jobs)).mappings().one())
        assert not driver.work_pending(connection,rm.state(connection))
        if future:assert row == original
        else:
            assert row['state'] == 'BLOCKED' and row['pending_json'] == '[' and row['error_code'] == 'CONTROL_INCOMPATIBLE'


def test_maintenance_blocks_enqueue_and_holds_an_existing_job(model,monkeypatch):
    driver.request(model,1)
    with model.begin() as connection:
        before=list(connection.execute(select(driver.jobs)))
        connection.execute(update(maintenance.control).where(maintenance.control.c.id == 1).values(active=True,state='QUIESCENT'))
    with pytest.raises(rm.ProjectionUnavailable):driver.request(model,1)
    result=rm.consume(model,batch_size=20,budget_seconds=30)
    assert result['state'] == 'PAUSED'
    with model.connect() as connection:assert list(connection.execute(select(driver.jobs))) == before


def test_one_entity_reserved_turn_keeps_existing_inbox_intact(model):
    driver.request(model,1)
    with model.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=512))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=17))
        before=list(connection.execute(select(rm.changes).order_by(rm.changes.c.entity_type,rm.changes.c.entity_id)))
    result=rm.consume(model,batch_size=1,budget_seconds=30)
    assert result['processed'] == 0 and result['inventory_processed'] == result['source_completion_processed'] == 1
    with model.connect() as connection:
        after=list(connection.execute(select(rm.changes).order_by(rm.changes.c.entity_type,rm.changes.c.entity_id)))
        assert all(item in after for item in before)


def test_replacement_retires_only_old_points_and_root_drains_them_after_grace(model,monkeypatch):
    driver.request(model,1)
    first=drive(model,monkeypatch)['last_generation']
    driver.request(model,1)
    last=drive(model,monkeypatch)['last_generation']
    assert first != last
    with model.connect() as connection:
        current=rm.state(connection)
        assert driver.document.result(connection,current,first)['statistics']['available']
        assert driver.document.result(connection,current,last)['statistics']['available']
        assert connection.execute(select(driver.retention.retired).where(
            driver.retention.retired.c.generation == first)).first() is not None
        after=rm.now()+timedelta(seconds=driver.retention.GRACE_SECONDS+1)
    monkeypatch.setattr(rm,'now',lambda:after)
    for _ in range(100):
        result=rm.consume(model,batch_size=100,budget_seconds=30)
        assert result['processed']+result['inventory_processed'] <= 100
        with model.connect() as connection:
            if connection.execute(select(driver.retention.retired)).first() is None:break
    else:pytest.fail('Retired points were not collected by admitted Root')
    with model.connect() as connection:
        current=rm.state(connection)
        assert driver.document.result(connection,current,last)['statistics']['available']
        assert connection.execute(select(driver.document.documents).where(
            driver.document.documents.c.generation == first)).first() is None
        assert not driver.work_pending(connection,current)


@pytest.mark.parametrize('failure',['crash','deadline'])
def test_canonical_text_receipt_cursor_and_notifications_rollback_together(model,monkeypatch,failure):
    driver.request(model,1)
    drive(model,monkeypatch,until=lambda row:row['phase'] == 'TEXT_NORMALIZE')
    original=driver._save
    def fail(connection,*args,**values):
        original(connection,*args,**values)
        if values.get('normalize_cursor') == 1:
            if failure == 'crash':raise RuntimeError('crash after canonical capture and cursor')
            connection.info['console_projection_budget']=(connection.get_transaction(),0)
    monkeypatch.setattr(driver,'_save',fail)
    with root(model) as (connection,current):
        changes=list(connection.execute(select(rm.changes)))
        if failure == 'crash':
            with pytest.raises(RuntimeError):driver.advance(connection,current,limit=1)
        else:assert driver.advance(connection,current,limit=1) == 1
        assert connection.execute(select(texts.documents)).first() is None
        assert connection.execute(select(texts.fragments)).first() is None
        assert connection.execute(select(driver.receipts)).first() is None
        assert list(connection.execute(select(rm.changes))) == changes
        assert driver.status(connection,current,1)['normalize_cursor'] == 0
    monkeypatch.setattr(driver,'_save',original)
    assert drive(model,monkeypatch)['state'] == 'IDLE'


def test_explicit_cancel_can_release_known_corrupt_control_but_not_a_future_job(model,monkeypatch):
    driver.request(model,1)
    point=drive(model,monkeypatch,until=lambda row:row['generation'] is not None)['generation']
    with model.begin() as connection:connection.execute(update(driver.jobs).values(pending_json='['))
    assert driver.cancel(model,1)['state'] == 'CANCELLED'
    with model.connect() as connection:
        assert driver.builds.contexts._head(connection,rm.state(connection))['capturing_generation'] is None
        assert connection.scalar(select(driver.builds.jobs.c.state).where(driver.builds.jobs.c.generation == point)) == 'ABORTED'
    driver.request(model,1)
    with model.begin() as connection:
        connection.execute(update(driver.jobs).values(protocol=99));before=list(connection.execute(select(driver.jobs)))
    with pytest.raises(rm.ProjectionUnavailable):driver.cancel(model,1)
    with model.connect() as connection:assert list(connection.execute(select(driver.jobs))) == before


def test_later_pending_text_epoch_is_an_application_receipt_not_an_infinite_wait(model,monkeypatch):
    driver.request(model,1)
    drive(model,monkeypatch,until=lambda row:row['phase'] == 'TEXT_NORMALIZE' and row['normalize_cursor'] == 1)
    with model.begin() as connection:
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1)
            .values(autoscale_reason='changed again before Root receipt'))
    waiting=drive(model,monkeypatch,until=lambda row:row['phase'] == 'RESTART')
    with model.connect() as connection:
        current=rm.state(connection)
        raw=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == driver.builds.curve.KIND,rm.ledger.c.entity_id == 1))
        assert json.loads(raw)['completion_text_ref'] is None
        assert waiting['receipt_cursor'] == waiting['waiting_receipts'] == 2
    finished=drive(model,monkeypatch)
    assert finished['state'] == 'IDLE',finished
    with model.connect() as connection:
        current=rm.state(connection)
        body=driver.document.result(connection,current,finished['last_generation'])['statistics']
        ref=body['autoscaling']['curve'][0]['text_reference']
        raw=''.join(texts.part(connection,ref,index)[0] for index in range(ref['parts']))
        assert json.loads(raw)['autoscale_reason'] == 'changed again before Root receipt'


def test_known_auxiliary_fault_does_not_rollback_an_object_applied_in_the_same_root_unit(model,monkeypatch):
    driver.request(model,1)
    with model.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=512))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=17))
    def fail(*_args,**_values):raise rm.ProjectionUnavailable('bounded private failure')
    monkeypatch.setattr(driver,'_advance',fail)
    result=rm.consume(model,batch_size=20,budget_seconds=30)
    assert result['processed'] > 0 and result['source_completion_processed'] == 1
    with model.connect() as connection:
        current=rm.state(connection)
        assert current['consecutive_failures'] == 0
        raw=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'objects',rm.ledger.c.entity_id == 1))
        assert json.loads(raw)['b'] == 17
        assert driver.status(connection,current,1)['failures'] == 1


def test_future_receipt_is_not_reset_or_overwritten_by_root_application(model,monkeypatch):
    driver.request(model,1)
    with model.begin() as connection:
        current=rm.state(connection)
        connection.execute(driver.receipts.insert().values(tenant_id=current['tenant_id'],batch_id=1,
            protocol=99,root_generation=current['generation'],applied_version=999999))
        before=list(connection.execute(select(driver.receipts)))
    blocked=drive(model,monkeypatch)
    assert blocked['state'] == 'BLOCKED'
    with model.connect() as connection:
        assert list(connection.execute(select(driver.receipts))) == before
        assert connection.execute(select(texts.documents)).first() is None


def test_cli_dispatches_only_the_explicit_source_and_byte_admission(monkeypatch):
    path=Path(__file__).resolve().parents[1]/'scripts'/'console-read-models.py'
    spec=importlib.util.spec_from_file_location('source_completion_cli_success',path)
    cli=importlib.util.module_from_spec(spec);spec.loader.exec_module(cli)
    calls=[]
    def request(engine,source_id,*,max_text_bytes):
        calls.append((engine,source_id,max_text_bytes));return dict(state='QUEUED')
    monkeypatch.setattr(cli.models.source_completion_driver,'request',request)
    monkeypatch.setattr('sys.argv',[str(path),'build-source-completion','--source-id','7','--max-text-bytes','24','--confirm'])
    assert cli.main() == 0 and calls == [(cli.engine,7,24)]


def test_root_job_seek_uses_its_natural_protocol_namespace_index_with_many_future_jobs(model):
    if model.dialect.name != 'postgresql':pytest.skip('PostgreSQL EXPLAIN only')
    driver.request(model,1)
    with model.begin() as connection:
        current=rm.state(connection)
        row=dict(connection.execute(select(driver.jobs)).mappings().one())
        connection.execute(driver.jobs.insert(),[dict(row,source_id=identity,protocol=99) for identity in range(1000,11000)])
        connection.execute(text('ANALYZE console_source_completion_jobs'))
        plan='\n'.join(connection.exec_driver_sql('EXPLAIN '+str(driver._next_query(current).compile(connection,
            compile_kwargs={'literal_binds':True}))).scalars())
        assert 'ix_source_completion_job_due' in plan and 'Seq Scan' not in plan
        assert driver._next(connection,current) == 1


def test_repeated_failure_releases_its_capture_in_a_paid_turn_before_blocking(model,monkeypatch):
    driver.request(model,1)
    started=drive(model,monkeypatch,until=lambda row:row['generation'] is not None)
    original=driver._advance
    def fail(*_args,**_values):raise rm.ProjectionUnavailable('known private input fault')
    monkeypatch.setattr(driver,'_advance',fail)
    blocked=drive(model,monkeypatch)
    assert blocked['state'] == 'BLOCKED' and blocked['failures'] == 3
    with model.connect() as connection:
        current=rm.state(connection)
        assert driver.builds.contexts._head(connection,current)['capturing_generation'] is None
        assert driver.builds.frames._head(connection,current)['capturing_generation'] is None
        assert connection.scalar(select(driver.builds.jobs.c.state).where(driver.builds.jobs.c.generation == started['generation'])) == 'ABORTED'
    monkeypatch.setattr(driver,'_advance',original)
    driver.request(model,1)
    assert drive(model,monkeypatch)['state'] == 'IDLE'


@pytest.mark.parametrize('arguments',[[],['--confirm'],['--source-id','1'],['--confirm','--source-id','0'],
    ['--confirm','--source-id','1','--all'],['--confirm','--source-id','1','--project-id','1']])
def test_cli_requires_exact_source_and_confirmation(monkeypatch,arguments):
    path=Path(__file__).resolve().parents[1]/'scripts'/'console-read-models.py'
    spec=importlib.util.spec_from_file_location('source_completion_cli',path)
    cli=importlib.util.module_from_spec(spec);spec.loader.exec_module(cli)
    monkeypatch.setattr('sys.argv',[str(path),'build-source-completion',*arguments])
    with pytest.raises(SystemExit) as error:cli.main()
    assert error.value.code == 2
