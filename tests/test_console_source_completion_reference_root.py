"""The real admitted Root budgets/schedules original reference continuations."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import event, func, select, update
from sqlalchemy.orm import Session

from app import main, maintenance, console_read_models as rm
from app import console_source_completion_reference as reference
from app import console_source_completion_watch as watch
from test_console_source_completion_watch_root import model, report_model, cost_model, pricing_postgres, prepared_geometry, root, until


def test_real_root_resumes_bounded_original_capture_preserves_flags_and_holds_during_maintenance(model, monkeypatch):
    watch.configure(model, 1, enable=True)
    until(model, monkeypatch, lambda item:item['subscription']['state'] == 'CURRENT')
    result = reference.configure(model, 1)
    assert result['phase'] == 'METADATA' and result['state'] == 'WORKING'
    with model.connect() as connection:
        flags = list(connection.execute(select(rm.routes)))
        assert rm.source_completion_driver.work_pending(connection, rm.state(connection))
    maintenance.enter(model, actor='test', reason='source reference hold')
    # These fixtures have no real executor processes. Exercise the normal
    # admission/HELD acknowledgement instead of bypassing the resume gate.
    assert maintenance.admit(model, 'all', worker=True) is None
    with model.connect() as connection: before = reference.status(connection, rm.state(connection), 1)
    assert rm.consume(model, batch_size=5, budget_seconds=30)['state'] == 'PAUSED'
    with model.connect() as connection:
        assert reference.status(connection, rm.state(connection), 1) == before
        execution = connection.scalar(select(maintenance.control.c.execution_id))
    maintenance.resume(model, execution_id=execution)
    statements=[]
    def capture(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(model,'before_cursor_execute',capture)
    restarted=False
    try:
        for tick in range(200):
            # Root keeps receiving irrelevant operational events. Completion
            # reference must make progress without a globally empty inbox.
            with model.begin() as connection:
                connection.execute(main.Event.__table__.insert().values(kind='SOURCE_REFERENCE_TEST_TRAFFIC',
                    source_id=1,message='isolated local test'))
            result = rm.consume(model, batch_size=5, budget_seconds=30)
            assert result['processed']+result['inventory_processed'] <= 5
            with model.connect() as connection:
                status = reference.status(connection, rm.state(connection), 1)
            if status['phase'] == 'TEXTS' and not restarted and model.dialect.name == 'postgresql':
                model.dispose();restarted=True
            if status['state'] != 'WORKING': break
        else:pytest.fail('Root did not finish original reference: '+str(status))
    finally:event.remove(model,'before_cursor_execute',capture)
    assert status['state'] == 'INPUTS_CAPTURED' and not status['matches'] and not status['promoted'],status
    with model.connect() as connection:
        current=rm.state(connection)
        job=reference._decode(reference._row(connection,current,1),current)
        original=main.ObjectRecord.__table__
        count,size=connection.execute(select(func.count(),func.coalesce(func.sum(original.c.size_bytes),0)).where(
            original.c.source_id==1,original.c.is_current_revision.is_(True))).one()
        assert job['summary']['current_objects']==count and job['summary']['current_bytes']==size
        geometry = reference.captured_windows(connection, current, job)
        original_statistics = reference.reference_report.statistics(connection,current,job)
        comparison = reference.captured_report_comparison(connection,current,job)
        classified_idle = reference.captured_idle(connection, current, job)
        batch_metrics = reference.captured_batches(connection, current, job)
        curve_points, after = [], -1
        while True:
            page = reference.captured_curve_page(connection, current, job, after=after, limit=5)
            for point in page['items']:
                item = {key:value for key,value in point.items() if key not in {'ordinal','batch_id'}}
                # Only a bounded fixture comparison assembles strings here.
                # The implementation retains bounded original text fragments.
                for field, output in (('host_capacity_reason','host_reason'),('autoscale_reason','reason')):
                    chunks, offset, value = [], 0, None
                    while True:
                        part = reference.captured_text(connection, current, job, point['batch_id'], field, offset)
                        if part['body'] is not None: chunks.append(part['body']);value=''
                        if part['next_offset'] is None: break
                        offset = part['next_offset']
                    item[output] = ''.join(chunks) if value is not None else None
                curve_points.append(item)
            after = page['next_after']
            if after is None: break
        series_points, after, series_metadata = [], -1, None
        while True:
            page = reference.captured_series_page(connection,current,job,limit=5,after=after)
            if series_metadata is not None: assert page['metadata'] == series_metadata
            series_metadata = page['metadata'];series_points.extend(page['points']);after=page['next_after']
            if after is None:break
        assert list(connection.execute(select(rm.routes)))==flags
        assert reference.next_due(connection,current) is None
    with Session(model) as session:
        native = main.source_completion_statistics(session, session.get(main.Source, 1), completed=True)
        native_series = main.source_throughput_samples(1,buckets=180,session=session)
    assert geometry['restore_expected']['active_seconds'] == native['restore']['estimated_seconds']
    assert geometry['restore_actual']['active_seconds'] == native['restore']['actual_seconds']
    assert geometry['transfer_actual']['active_seconds'] == native['transfer']['actual_seconds']
    assert geometry['restore_actual']['idle_seconds'] == native['idle']['restore_queue_seconds']
    assert geometry['transfer_actual']['idle_seconds'] == native['idle']['transfer_lane_seconds']
    assert geometry['restore_actual']['windows'] == native['evidence']['restore_windows']
    assert geometry['transfer_actual']['windows'] == native['evidence']['transfer_windows']
    assert classified_idle == {name: native['idle'][name] for name in reference.reference_idle.CATEGORIES}
    assert batch_metrics['observed_link_mbps'] == native['transfer']['observed_link_mbps']
    assert {name: batch_metrics[name] for name in ('samples', 'peak_workers', 'average_workers')} == {
        name: native['autoscaling'][name] for name in ('samples', 'peak_workers', 'average_workers')}
    assert curve_points == [dict(item, at=reference.reference_windows._time(item['at'])) for item in native['autoscaling']['curve']]
    original_statistics['autoscaling']['curve'] = curve_points
    assert reference._json(original_statistics) == reference._json(native)
    assert comparison['metadata_equal'] and comparison['series_equal'], comparison
    assert comparison['compared_series_points'] == len(series_points)
    assert comparison['curve_comparison_complete'] and comparison['full_text_comparison_complete']
    assert comparison['curve_equal'] and comparison['full_text_equal']
    assert comparison['compared_curve_points']==comparison['compared_full_texts']==len(curve_points)
    assert not comparison['matches'] and not comparison['original_fence_complete']
    for field in ('started_at','completed_at'):
        if field in native_series:native_series[field]=reference.reference_windows._time(native_series[field])
    native_series['points']=[dict(item,at=reference.reference_windows._time(item['at'])) for item in native_series['points']]
    assert dict(series_metadata,points=series_points) == native_series
    assert any(' from objects ' in statement and 'limit' in statement for statement in statements)
    assert not any(statement.startswith(('update objects ','delete from objects ','insert into objects ',
        'update waves ','insert into tasks ')) for statement in statements)
