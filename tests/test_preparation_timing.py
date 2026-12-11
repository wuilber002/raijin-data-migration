"""Exclusive phase time, SQL call counts and real Root coverage, without data."""
import json
from threading import Event,Thread
import pytest
from sqlalchemy import create_engine,text,event,select
from app import console_preparation_timing as timing,console_read_models as rm
from app import console_read_worker as worker,console_executive_readiness as ready
from test_executive_preparation_quantum import quantum_db
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime
from test_cost_pricing_reads_postgres import pricing_postgres
from test_maintenance import database


def test_nested_phase_times_are_exclusive_and_snapshot_is_idempotent():
    clock=[0.]
    trace=timing.Trace(clock=lambda:clock[0])
    clock[0]=2;trace.switch('input_fetch')
    clock[0]=5;trace.switch('input_apply')
    clock[0]=9
    result=trace.snapshot()
    assert result['seconds']==dict(root_setup=2,input_fetch=3,input_apply=4)
    clock[0]=20
    assert trace.snapshot()==result


def test_details_are_bounded_subsets_and_propagate_to_telemetry(capsys):
    engine=create_engine('sqlite://')
    with engine.connect() as c, timing.capture() as trace, timing.observe(c):
        timing.phase('input_flush')
        timing.detail_call('flush_cells',c.execute,text('SELECT 1'))
        timing.detail_call('flush_ledger',c.execute,text('SELECT 2'))
        timing.phase('input_indexes')
        timing.detail_call('indexes_facts',c.execute,text('SELECT 3'))
        sample=trace.snapshot()
    assert timing.valid(sample)
    assert sample['sql_calls']==dict(input_flush=2,input_indexes=1)
    assert sample['details']['sql_calls']==dict(flush_cells=1,flush_ledger=1,indexes_facts=1)
    assert sum(sample['details']['seconds'].values()) <= sum(sample['seconds'].values())+.00001
    telemetry=worker.Telemetry('producer')
    telemetry.record(dict(preparation_lane='SHARED',preparation_timing=sample),1)
    telemetry.emit(force=True)
    detail=json.loads(capsys.readouterr().out.split('telemetry: ')[1])['preparation_timing']['lanes']['SHARED']['details']
    assert detail['measured_units']==1 and detail['sql_calls']==sample['details']['sql_calls']
    bad={**sample,'details':{'seconds':{'private-object-key':1},'sql_calls':{}}}
    assert not timing.valid(bad)
    engine.dispose()


def test_sql_observer_is_bounded_nested_and_removed_after_failure():
    engine=create_engine('sqlite://')
    with engine.connect() as c:
        with timing.capture() as trace:
            with pytest.raises(RuntimeError),timing.observe(c),timing.observe(c):
                timing.phase('input_fetch')
                c.execute(text('SELECT :value'),dict(value='PRIVATE-OBJECT-KEY'))
                timing.call('input_flush',c.execute,text('SELECT 2'))
                raise RuntimeError('test rollback')
            result=trace.snapshot()
            c.execute(text('SELECT 3'))
            assert result==trace.snapshot()
        assert result['sql_calls']==dict(input_fetch=1,input_flush=1)
        assert 'PRIVATE' not in json.dumps(result) and not trace.connections
    engine.dispose()


def test_context_is_not_inherited_by_another_worker_thread():
    with timing.capture() as trace:
        thread=Thread(target=lambda:timing.phase('publication'))
        thread.start();thread.join()
        assert trace.current=='root_setup'


@pytest.mark.parametrize('sample',[
    {'protocol':True,'seconds':{},'sql_calls':{}},
    {'protocol':1,'seconds':{'secret-key':1},'sql_calls':{}},
    {'protocol':1,'seconds':{'input_apply':float('nan')},'sql_calls':{}},
    {'protocol':1,'seconds':{'input_apply':-1},'sql_calls':{}},
    {'protocol':1,'seconds':{},'sql_calls':{'input_apply':True}},
    {'protocol':1,'seconds':{},'sql_calls':{'input_apply':1.5}},
    {'protocol':1,'seconds':{'input_apply':10**1000},'sql_calls':{}},
])
def test_telemetry_rejects_unbounded_or_invalid_samples(sample,capsys):
    telemetry=worker.Telemetry('producer')
    telemetry.record(dict(preparation_lane='SHARED',preparation_timing=sample),1)
    telemetry.emit(force=True)
    assert 'preparation_timing' not in json.loads(capsys.readouterr().out.split('telemetry: ')[1])


def test_window_keeps_lane_coverage_and_does_not_invent_zero_for_missing_samples(capsys):
    telemetry=worker.Telemetry('producer')
    telemetry.record(dict(preparation_lane='SHARED',preparation_timing=dict(protocol=1,
        seconds=dict(input_fetch=.2,input_flush=.3),sql_calls=dict(input_fetch=2,input_flush=4))),1)
    telemetry.record(dict(preparation_lane='SHARED'),1)
    telemetry.record(dict(state='ERROR'),1)
    telemetry.emit(force=True)
    data=json.loads(capsys.readouterr().out.split('telemetry: ')[1])['preparation_timing']['lanes']
    assert data['SHARED']==dict(measured_units=1,unmeasured_units=1,
        failed_units=0,
        seconds=dict(input_fetch=.2,input_flush=.3),sql_calls=dict(input_fetch=2,input_flush=4))
    assert data['ERROR']['unmeasured_units']==1 and not telemetry.phase_timings


def test_failed_unit_preserves_original_error_and_reports_only_attempt_time(database,monkeypatch,capsys):
    def fail(*_a,**_k):
        timing.phase('input_flush')
        with rm.projection_transaction(database) as c:
            c.execute(text('SELECT 1'))
            raise RuntimeError('PRIVATE-OBJECT-KEY')
    monkeypatch.setattr(rm,'_consume',fail)
    with pytest.raises(RuntimeError,match='PRIVATE-OBJECT-KEY') as failed:rm.consume(database)
    sample=failed.value.console_preparation_timing
    assert timing.valid(sample) and sample['outcome']=='FAILED'
    assert sample['sql_calls']==dict(input_flush=1)
    telemetry=worker.Telemetry('producer')
    telemetry.record(dict(state='ERROR',processed=0,preparation_timing=sample),1)
    telemetry.emit(force=True)
    output=capsys.readouterr().out
    assert 'PRIVATE' not in output
    data=json.loads(output.split('telemetry: ')[1])
    assert data['preparation_timing']['lanes']['ERROR']['failed_units']==1
    assert data['counters']['processed']==0


def test_worker_keeps_failed_phase_sample_and_retry_boundary(monkeypatch,capsys):
    stop=Event();boundaries=[]
    monkeypatch.setattr(worker.maintenance,'admit',lambda *_a,**_k:'test-token')
    monkeypatch.setattr(worker.maintenance,'finish',lambda *_a,**_k:None)
    monkeypatch.setattr(worker.automation.Admission,'allowed',lambda _self:True)
    monkeypatch.setattr(worker.automation,'prepare',lambda _engine:None)
    def fail(*_a,**_k):
        stop.set()
        error=RuntimeError('PRIVATE-OBJECT-KEY')
        error.console_preparation_timing=dict(protocol=1,outcome='FAILED',
            seconds=dict(input_flush=.3),sql_calls=dict(input_flush=2))
        raise error
    monkeypatch.setattr(rm,'consume_if_enabled',fail)
    worker.start(object(),mode='producer',stop=stop,boundary=boundaries.append,blocking=True)
    output=capsys.readouterr().out
    assert boundaries==['RETRYING'] and 'PRIVATE' not in output
    data=json.loads(output.split('telemetry: ')[1])
    measured=data['preparation_timing']['lanes']['ERROR']
    assert measured['failed_units']==measured['measured_units']==1
    assert measured['sql_calls']==dict(input_flush=2) and data['counters']['processed']==0


def test_real_shared_and_input_units_have_complete_phase_coverage(quantum_db,monkeypatch,record_property):
    db,_=quantum_db;worker.automation.prepare(db)
    measured={}
    for phase in (2,1):
        monkeypatch.setattr(ready,'preparation_turn',lambda *_a:phase)
        observed=[]
        def count(*_a):observed.append(True)
        event.listen(db,'before_cursor_execute',count)
        try:result=rm.consume(db,batch_size=40,budget_seconds=10)
        finally:event.remove(db,'before_cursor_execute',count)
        trace=result['preparation_timing']
        assert timing.valid(trace) and result['input_seconds']>=0
        assert result['publication_seconds']>=0 and result['processed']>0
        assert trace['sql_calls']['input_fetch']>0 and trace['sql_calls']['input_flush']>0
        assert 0<sum(trace['seconds'].values())<=result['processing_seconds']+.001
        # Separate maintenance admission/finish SQL is intentionally excluded.
        assert 0<sum(trace['sql_calls'].values())<len(observed)
        measured[result['preparation_lane']]=trace
    assert set(measured)=={'SHARED','SOURCE_INPUT'}
    record_property('kei_phase_profile',json.dumps(dict(backend=db.dialect.name,lanes=measured)))


@pytest.mark.parametrize('initial,input_turn,scheduled,state,expected',[
    (True,False,False,'BUILDING',True),(True,True,False,'BUILDING',True),
    (True,False,True,'BUILDING',False),(False,False,False,'BUILDING',False),
    (True,False,False,'SHADOW',False),(True,True,False,'SHADOW',False),
])
def test_only_known_initial_active_work_defers_return_checks(initial,input_turn,scheduled,state,expected):
    assert rm._defer_initial_pending_checks(input_turn,initial,scheduled,state) is expected


def test_shared_return_checks_cost_less_sql_with_identical_applied_state(quantum_db,monkeypatch,record_property):
    db,_=quantum_db;worker.automation.prepare(db)
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:2)
    actual=rm._defer_initial_pending_checks
    evidence={};semantics={}
    for label,policy in [('previous',lambda input_turn,_initial,_scheduled,state:input_turn and state!='SHADOW'),
            ('deferred',actual)]:
        monkeypatch.setattr(rm,'_defer_initial_pending_checks',policy)
        with db.connect() as c:
            transaction=c.begin()
            try:
                with timing.capture() as trace,timing.observe(c):
                    assert rm._lock(c)
                    result=rm._consume(db,batch_size=40,budget_seconds=10,_connection=c)
                    measured=trace.snapshot()
                assert result['state']=='BUILDING' and result['preparation_lane']=='SHARED'
                assert result['processed']>0
                semantics[label]={table.name:sorted(tuple(row) for row in c.execute(select(table)))
                    for table in (rm.ledger,rm.cells,rm.inventory.live)}
                semantics[label]['work']=(result['processed'],result['inventory_processed'],result['version'])
                evidence[label]=dict(sql_calls=sum(measured['sql_calls'].values()),phases=measured,
                    deferred=result.get('pending_checks_deferred',False))
            finally:transaction.rollback()
    assert semantics['previous']==semantics['deferred']
    assert evidence['previous']['phases']['sql_calls']['pending_checks']>0
    assert 'pending_checks' not in evidence['deferred']['phases']['sql_calls']
    assert evidence['deferred']['sql_calls']<evidence['previous']['sql_calls']
    assert evidence['deferred']['deferred'] and not evidence['previous']['deferred']
    record_property('kei_shared_check_comparison',json.dumps(dict(backend=db.dialect.name,results=evidence)))
