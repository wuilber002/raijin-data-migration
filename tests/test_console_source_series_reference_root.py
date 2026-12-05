"""Real Root/PG native fence for the entire signed throughput matrix."""
import pytest
import traceback
from sqlalchemy import event,select,update
from sqlalchemy.orm import Session

from app import main,console_read_models as rm,console_source_series_driver as driver
from app import console_source_series_reference as comparison,console_source_completion_reference as native
from app import console_source_series_reader as reader
from app import console_source_completion_watch as watch,console_source_raw_preparation as preparation,console_source_raw_closure as closure
from test_console_source_completion_watch_root import model,report_model,cost_model,pricing_postgres,prepared_geometry,root,until


def consume_until(engine,read,done,*,steps=1600):
    for _ in range(steps):
        output=rm.consume(engine,batch_size=100,budget_seconds=2)
        assert output['processed']+output['inventory_processed']<=100
        with engine.connect() as connection:state=read(connection,rm.state(connection))
        assert not state.get('failures'),state
        if done(state):return state
    pytest.fail('Real Root did not reach its original comparison checkpoint: '+str(state))


def test_real_root_compares_all_resolutions_and_native_write_invalidates_match_before_apply(model,monkeypatch):
    if model.dialect.name!='postgresql':pytest.skip('The actual operational native fence requires PostgreSQL')
    original=native.reference_report.advance
    def report_page(*args,**kwargs):
        try:return original(*args,**kwargs)
        except (ValueError,KeyError,TypeError,OverflowError,RecursionError):
            pytest.fail('Native report page failed before its sanitized retry: '+traceback.format_exc())
    monkeypatch.setattr(native.reference_report,'advance',report_page)
    preparation.request(model)
    consume_until(model,preparation.status,lambda row:row['state']=='READY',steps=100)
    closure.request(model,1,max_members=1000)
    covered=consume_until(model,lambda c,s:closure.status(c,s,1),lambda row:row['state'] not in {'WORKING','BACKOFF'},steps=300)
    assert covered['closure_complete'],covered
    watch.configure(model,1,enable=True)
    until(model,monkeypatch,lambda item:item['subscription']['state']=='CURRENT')
    driver.configure(model,1)
    current=consume_until(model,lambda c,s:driver.status(c,s,1),lambda row:row['state'] in {'CURRENT','BLOCKED'})
    assert current['state']=='CURRENT',current
    native.configure(model,1)
    captured=consume_until(model,lambda c,s:native.status(c,s,1),lambda row:row['state']!='WORKING',steps=600)
    assert captured['state']=='INPUTS_CAPTURED' and captured['original_fence_complete'],captured
    with model.connect() as connection:
        before_routes=list(connection.execute(select(rm.routes)))
        before_tasks=list(connection.execute(select(main.Task)))
    comparison.configure(model,1)
    state=consume_until(model,lambda c,s:comparison.status(c,s,1),lambda row:row['state']!='WORKING')
    assert state['matches'] and state['compared']==337,state
    assert not state['promoted'] and not state['readers_enabled']
    with model.connect() as connection:assert list(connection.execute(select(rm.routes)))==before_routes
    assert reader.configure_reader(model,1,promote=True)['promoted']
    with Session(model) as session:
        opened=main.source_throughput_samples(1,buckets=180,session=session)
        assert opened['read_model']['availability']=='AVAILABLE'
    with model.connect() as connection:promoted_routes=list(connection.execute(select(rm.routes)))
    queries=[]
    def record(_c,_cu,sql,*_a):queries.append(sql.lstrip().lower())
    event.listen(model,'before_cursor_execute',record)
    try:
        with model.connect() as connection:
            transaction=connection.begin()
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            connection.info.pop('console_projection_budget',None)
            assert comparison.status(connection,rm.state(connection),1)['matches']
            assert comparison.require(connection,rm.state(connection),1)['compared']==337
            transaction.rollback()
    finally:event.remove(model,'before_cursor_execute',record)
    assert not any(sql.startswith(('insert ','update ','delete ')) for sql in queries)
    assert not any(' from '+name+' ' in sql for sql in queries for name in (
        'objects','waves','transfer_lane_segments','transfer_lane_measurements'))
    with model.begin() as connection:
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id==1).values(bytes_transferred=12345))
    # No Root apply or driver notification between the native write and this
    # READ ONLY check. The operational epoch/closure must close the old proof.
    with model.connect() as connection:
        transaction=connection.begin();connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        assert comparison.status(connection,rm.state(connection),1)['state']=='STALE'
        with pytest.raises(rm.ProjectionUnavailable):comparison.require(connection,rm.state(connection),1)
        assert list(connection.execute(select(rm.routes)))==promoted_routes
        assert list(connection.execute(select(main.Task)))==before_tasks
        transaction.rollback()
    with Session(model) as session:
        stale=main.source_throughput_samples(1,buckets=180,session=session)
    assert stale['read_model']['availability']=='STALE'
    assert 'SOURCE_ORIGINAL_INPUTS_PENDING' in stale['read_model']['reason_codes']
    assert stale['points']==opened['points']
    assert reader.configure_reader(model,1,demote=True)['enabled'] is False
