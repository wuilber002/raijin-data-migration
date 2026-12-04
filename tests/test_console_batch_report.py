"""Private full diagnostic composition is bounded and keeps operational policy."""

from types import SimpleNamespace

import pytest
from sqlalchemy import delete,event,insert,select,text,update
from sqlalchemy.orm import Session

from app import main,console_read_models as rm,console_read_panels as panels
from app import console_batch_report as report,console_batch_results as results
from app import console_batch_reasons as reasons,console_batch_activation as activation
from app import console_report_page_tokens as tokens
from test_restored_transfer_priority import session
from test_console_batch_activation import production,enable
from test_console_batch_capture import packet
from test_console_batch_driver import isolated_database_advisory_key
from test_console_wave_report_header import prepared,normalized
from test_console_report_statistics import report_model
from test_console_cost_adapter import cost_model,AT
from test_cost_pricing_reads_postgres import pricing_postgres


def finish(value):
    for _ in range(160):
        rm.consume(value.engine,batch_size=40,budget_seconds=30)
        with value.engine.connect() as connection:
            current=rm.state(connection)
            if (current['state']=='SHADOW' and current['baseline_complete'] and rm.facts.ready(connection,value.tenant)
                    and not rm.batch_driver.pending(connection,current)
                    and not rm.capture_namespace.pending(connection,value.tenant)):
                return
    pytest.fail('Root did not settle complete Batch report inputs')


@pytest.fixture
def model(session):
    value=production(session)
    enable(value)
    finish(value)
    return value


def page(value,**options):
    with value.engine.begin() as connection,panels.building(connection,rm.state(connection)['tenant_id']) as view:
        return report.page(view,1,**options)


def test_complete_counter_vector_and_reasons_match_operational_diagnostic_without_scanning_results(model):
    rows=[dict(packet(100),task_status='SUCCEEDED'),dict(packet(101),task_status='FAILED',
        error_code='RestoreAlreadyInProgress'),dict(packet(102),task_status='FAILED',error_code='AccessDenied',
        http_status=403,error_message='denied',object_id=2),dict(packet(103),task_status='PENDING')]
    with model.engine.begin() as connection:connection.execute(insert(main.RestoreObjectResult),rows)
    finish(model)
    with Session(model.engine) as session:expected=main.restore_result_diagnostics(session,1)
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(model.engine,'before_cursor_execute',record)
    try:
        with model.engine.begin() as connection,panels.building(connection,model.tenant) as view:
            actual=main.restore_result_diagnostics(view.session,1)
    finally:event.remove(model.engine,'before_cursor_execute',record)
    pagination=actual.pop('reason_pagination')
    assert actual==expected and pagination['complete'] and pagination['next'] is None
    assert all(sql.startswith('select ') for sql in statements)
    assert not any(' from '+name in sql or ' join '+name in sql for sql in statements
        for name in ('objects','restore_object_results'))
    assert not any(token in sql for sql in statements for token in ('count(', 'sum(', 'group by'))


def test_reason_pages_keep_global_totals_summary_and_full_legacy_order(model):
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult),[dict(packet(i),task_status='FAILED',
            error_code='Denied',error_message='reason-'+str(i)) for i in range(100,221)])
    finish(model)
    with Session(model.engine) as session:expected=main.restore_result_diagnostics(session,1)
    cursor=None
    found=[]
    for _ in range(25):
        result=page(model,after=cursor,limit=7)
        diagnosis=result['diagnosis']
        assert diagnosis['summary']==expected['summary'] and diagnosis['unexpected_failed']==121
        assert diagnosis['reason_pagination']['limit']==7 and len(diagnosis['reasons'])<=7
        found.extend(diagnosis['reasons'])
        cursor=result['next']
        if cursor is None:break
    else:pytest.fail('Reason pagination failed to finish')
    assert found==expected['reasons']


def test_zero_is_allowed_only_with_complete_capture_and_no_applied_members(model):
    assert page(model)['diagnosis']['raw_succeeded']==0
    activation.configure(model.engine,enabled=False,confirmed=True)
    with pytest.raises(rm.ProjectionUnavailable,match='captura e recuperação completas'):page(model)


def test_new_input_pending_does_not_start_a_fold_and_recovery_restores_the_diagnostic(model):
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult),dict(packet(100),task_status='SUCCEEDED'))
    with pytest.raises(rm.ProjectionUnavailable):page(model)
    finish(model)
    assert page(model)['diagnosis']['effective_accepted']==1


def test_missing_counter_with_applied_members_is_unknown_not_a_fabricated_zero(model):
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult),dict(packet(100),task_status='SUCCEEDED'))
    finish(model)
    with model.engine.begin() as connection:
        connection.execute(delete(rm.cells).where(rm.cells.c.tenant_id==model.tenant,rm.cells.c.scope_type==results.SCOPE))
    with pytest.raises(rm.ProjectionUnavailable,match='nenhum recálculo'):page(model)


def test_missing_reason_evidence_and_out_of_cohort_attempt_never_fall_back(model):
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult),dict(packet(100),task_status='FAILED',error_code='AccessDenied'))
    finish(model)
    with model.engine.begin() as connection:
        connection.execute(delete(reasons.groups).where(reasons.groups.c.tenant_id==model.tenant))
    with pytest.raises(rm.ProjectionUnavailable):page(model)
    with model.engine.begin() as connection,panels.building(connection,model.tenant) as view:
        with pytest.raises(rm.ProjectionUnavailable):report.page(view,2)


def test_private_context_is_required_before_any_database_access():
    with pytest.raises(RuntimeError,match='private builder'):
        report.page(SimpleNamespace(session=object()),1)


@pytest.mark.parametrize('limit',[0,True,101])
def test_invalid_page_budget_is_rejected_before_database_access(limit):
    with pytest.raises(ValueError,match='page size'):report.page(None,1,limit=limit)


def test_report_composition_also_runs_on_read_only_postgres(model):
    if model.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL READ ONLY')
    with model.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        with panels.building(connection,model.tenant) as view:
            assert report.page(view,1)['diagnosis']['reason_pagination']['complete']


def test_cursor_survives_live_copy_progress_but_not_changed_batch_samples(model):
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult),[dict(packet(i),task_status='FAILED',
            error_code='Denied',error_message='reason-'+str(i)) for i in range(100,104)])
    finish(model)
    first=page(model,limit=1)
    assert isinstance(first['next'],str)
    with model.engine.begin() as connection:
        connection.execute(update(rm.control).values(version=rm.control.c.version+1000))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==1).values(transfer_progress_bytes=17))
    following=page(model,after=first['next'],limit=1)
    finish(model)
    assert page(model,after=first['next'],limit=1)==following
    with model.engine.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==1).values(object_key='corrected-key'))
    finish(model)
    with pytest.raises(tokens.PageChanged):page(model,after=first['next'],limit=1)
    assert page(model,limit=1)['diagnosis']['reasons'][0]['sample_keys']==['corrected-key']


def test_full_private_wave_report_with_imported_batch_evidence_never_uses_operational_fold(prepared):
    with prepared.begin() as connection:
        for table,columns in (('restore_object_results','attempt_id,id'),('restore_attempts','wave_id,id'),('waves','source_id,id')):
            connection.execute(text('CREATE INDEX report_diagnostic_'+table+' ON '+table+'('+columns+')'))
        tenant=rm.state(connection)['tenant_id']
    enable(SimpleNamespace(engine=prepared))
    with prepared.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id==2).values(
            job_id='job-imported',manifest_key='manifest',report_manifest_key='completion-report'))
        connection.execute(insert(main.RestoreObjectResult),[dict(packet(100,2),object_id=2,task_status='FAILED',
            error_code='RestoreAlreadyInProgress'),dict(packet(101,2),object_id=3,task_status='FAILED',error_code='AccessDenied')])
    finish(SimpleNamespace(engine=prepared,tenant=tenant))
    from test_console_batch_diagnostics import finish as finish_diagnostics
    finish_diagnostics(SimpleNamespace(engine=prepared,tenant=tenant))
    with Session(prepared) as session,panels.at_time(AT):expected=main.wave_report(1,session)
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(prepared,'before_cursor_execute',record)
    try:
        with prepared.begin() as connection,panels.building(connection,tenant) as view,panels.at_time(AT):
            actual=main.wave_report(1,view.session)
    finally:event.remove(prepared,'before_cursor_execute',record)
    assert actual['restore_diagnosis']['reason_pagination']['complete']
    assert actual.pop('object_sample')['total']==expected['objects']
    def without_page(value):
        if isinstance(value,dict):return {key:without_page(item) for key,item in value.items() if key!='reason_pagination'}
        if isinstance(value,list):return [without_page(item) for item in value]
        return value
    assert without_page(normalized(actual))==normalized(expected)
    assert not any(' from '+name in sql or ' join '+name in sql for sql in statements
        for name in ('transfer_queue_items','restore_object_results'))
    points=[sql for sql in statements if ' from objects ' in sql]
    assert points and all('where objects.id =' in sql and 'objects.wave_id =' in sql and 'substr(' in sql
        and not any(token in sql for token in ('count(', 'sum(', 'order by', ' offset ')) for sql in points)
    assert 'wave-report' not in panels.READERS  # Histories/UI/driver still need their full gate.


def test_private_report_pages_ten_attempts_but_every_older_diagnosis_remains_readable(prepared, monkeypatch):
    from app import console_batch_diagnostics as cached, console_report_history_pages as histories
    from test_console_batch_diagnostics import finish as finish_diagnostics
    with prepared.begin() as connection:
        for table,columns in (('restore_object_results','attempt_id,id'),('restore_attempts','wave_id,id'),('waves','source_id,id')):
            connection.execute(text('CREATE INDEX report_history_diagnostic_'+table+' ON '+table+'('+columns+')'))
        tenant=rm.state(connection)['tenant_id']
        connection.execute(insert(main.RestoreAttempt), [dict(id=i,wave_id=1,aws_region='us-east-1',
            report_manifest_key='empty-completion-report-'+str(i)) for i in range(3,16)])
    enable(SimpleNamespace(engine=prepared))
    finish_diagnostics(SimpleNamespace(engine=prepared,tenant=tenant))
    def forbidden(*_,**__):pytest.fail('A report read tried to compose a diagnosis')
    monkeypatch.setattr(report,'page',forbidden)
    with prepared.begin() as connection,panels.building(connection,tenant) as view,panels.at_time(AT):
        first=main.wave_report(1,view.session)
    assert [attempt['id'] for attempt in first['restore_attempts']]==list(range(15,5,-1))
    cursor=first['history_pages']['restore_attempts']['next']
    assert cursor and first['history_pages']['restore_attempts']['limit']==10
    with prepared.connect() as connection:
        current=rm.state(connection)
        older=histories.continuation(connection,current,1,'restore_attempts',cursor,limit=10)
        assert [attempt['id'] for attempt in older['items']]==[5,4,3,2,1] and older['next'] is None
        for attempt in older['items']:
            document=cached.read(connection,current,1,attempt['id'],require_fresh=True)
            assert document['attempt_id']==attempt['id']
            assert document['state']==('READY' if attempt['id']>=3 else 'NO_COMPLETION_REPORT')
