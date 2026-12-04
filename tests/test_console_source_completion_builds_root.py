"""Persisted object/restore/lane/idle phases match the actual report's SQL."""
from datetime import timedelta

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_source_completion_builds as builds
from app import console_completion_windows as windows
from test_console_completion_geometry import report_model, cost_model, pricing_postgres, prepared_geometry, root, AT
from test_console_read_models import settle
from test_console_source_completion_builds import drive


def test_real_root_partial_fold_matches_native_source_counts_and_restore_statistics_at_its_point(report_model):
    with Session(report_model) as session:
        session.add(main.Source(id=2, name='Foreign historical owner', s3_bucket='foreign', destination_bucket='dest',
            aws_region='sa-east-1', aws_connection_id=1, migration_project_id=1))
        session.flush()
        session.add_all([
            main.ObjectRecord(id=999, source_id=2, wave_id=1, object_key='foreign-available', size_bytes=10,
                storage_class='GLACIER', state='RESTORED', is_current_revision=False,
                restore_requested_at=None, restored_at=AT+timedelta(hours=1)),
            main.ObjectRecord(id=1000, source_id=2, wave_id=1, object_key='foreign-requested', size_bytes=20,
                storage_class='GLACIER', state='RESTORED', is_current_revision=False,
                restore_requested_at=AT-timedelta(hours=6), restored_at=None)])
        session.execute(update(main.ObjectRecord).where(main.ObjectRecord.source_id == 1,
            main.ObjectRecord.is_current_revision.is_(True)).values(state='VERIFIED', delivery_integrity_status='OCI_ACCEPTED'))
        session.execute(update(main.Source).where(main.Source.id == 1).values(status='DISCOVERED'))
        session.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(transfer_elapsed_seconds=2.5))
        session.execute(update(main.Wave).where(main.Wave.id == 1).values(transfer_observed_completed_at=AT+timedelta(seconds=12)))
        session.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 1).values(
            started_at=AT, completed_at=AT+timedelta(seconds=3), bytes_transferred=17))
        session.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 2).values(
            started_at=AT+timedelta(seconds=5), completed_at=None, bytes_transferred=0))
        session.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(
            started_at=AT+timedelta(seconds=4), worker_target=4, observed_lane_mbps=200.25))
        session.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 2).values(
            started_at=AT+timedelta(seconds=6), worker_target=8, observed_lane_mbps=400.75))
        session.commit()
    settle(report_model)
    with Session(report_model) as session:
        expected = main.source_completion_statistics(session, session.get(main.Source, 1), completed=True)
        expected_series = main.source_throughput_samples(1, buckets=180, session=session)
        expected_objects, expected_bytes = session.execute(select(func.count(main.ObjectRecord.id),
            func.sum(main.ObjectRecord.size_bytes)).where(main.ObjectRecord.source_id == 1,
                main.ObjectRecord.is_current_revision.is_(True))).one()
    with root(report_model) as (connection, current): generation = builds.begin(connection, current, 1)['generation']
    with report_model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 999).values(
            wave_id=2, restored_at=AT+timedelta(days=10)))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(
            state='FAILED', size_bytes=3, transfer_elapsed_seconds=99))
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 1).values(object_id=999))
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 1).values(
            started_at=AT-timedelta(minutes=1), completed_at=AT+timedelta(seconds=100)))
        connection.execute(update(main.TransferDispatchBatch).where(main.TransferDispatchBatch.id == 1).values(
            worker_target=123, observed_lane_mbps=12345.))
    settle(report_model)
    if report_model.dialect.name == 'postgresql': report_model.dispose()
    job = drive(report_model, generation, limit=2)
    summary = job['summary']
    assert summary['current_objects'] == expected_objects
    assert summary['current_bytes'] == expected_bytes
    assert summary['accepted_objects'] == expected['closure']['delivery_accepted_objects']
    assert summary['verified_objects'] == expected['closure']['deep_audited_objects']
    assert summary['waves'] == expected['evidence']['waves']
    actual = windows.result(summary['restore_actual'])
    assert actual['active_seconds'] == expected['restore']['actual_seconds']
    assert actual['idle_seconds'] == expected['idle']['restore_queue_seconds']
    assert actual['windows'] == expected['evidence']['restore_windows']
    assert windows.result(summary['restore_expected'])['active_seconds'] == expected['restore']['estimated_seconds']
    assert windows.result(summary['transfer_actual'])['active_seconds'] == expected['transfer']['actual_seconds']
    assert expected['transfer']['actual_seconds'] == 5
    assert windows.result(summary['transfer_actual'])['idle_seconds'] == expected['idle']['transfer_lane_seconds']
    assert summary['lane_segments'] == expected['telemetry']['lane_segments']
    assert summary['empty_lane_segments'] == expected['telemetry']['empty_lane_segments']
    assert max(0, summary['segment_bytes']-summary['current_bytes']) == expected['telemetry']['repeated_payload_bytes']
    assert summary['items_with_retry'] == expected['telemetry']['items_with_retry']
    assert summary['idle'] == {key:expected['idle'][key] for key in builds.IDLE}
    telemetry = builds.batch_stats.result(summary['batch_stats'])
    assert telemetry['observed_link_mbps'] == expected['transfer']['observed_link_mbps']
    for key in ('samples', 'peak_workers', 'average_workers'):
        assert telemetry[key] == expected['autoscaling'][key]
    with root(report_model) as (connection, current):
        assert builds.series.result(connection, current, generation) == expected_series
    with report_model.connect() as connection:
        gap = connection.execute(select(builds.ranges).where(builds.ranges.c.generation == generation,
            builds.ranges.c.kind == 'actual_lane_gap')).mappings().one()
        assert windows._time(gap['started_at']) == AT+timedelta(seconds=3)
        assert windows._time(gap['completed_at']) == AT+timedelta(seconds=5)
    with root(report_model) as (connection, current): builds.abort(connection, current, generation)


def test_reverse_prepare_is_explicit_maintenance_aware_and_shares_one_entity_root_budget(report_model):
    from app import maintenance
    from sqlalchemy import delete
    links = builds.queue_links
    with report_model.begin() as connection:
        connection.execute(delete(links.replays))
        connection.execute(delete(links.rows))
        connection.execute(update(maintenance.control).where(maintenance.control.c.id == 1).values(active=True, state='QUIESCENT'))
        routes = list(connection.execute(select(rm.routes)))
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'): links.prepare(report_model)
    with report_model.begin() as connection:
        assert rm.status_report(connection)['completion_queue_links']['checkpoint'] is None
        assert connection.execute(select(links.replays)).first() is None
        connection.execute(update(maintenance.control).where(maintenance.control.c.id == 1).values(active=False, state='NORMAL'))
    assert links.prepare(report_model)['readers_enabled'] is False
    with report_model.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=128))
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 1).values(bytes_transferred=17))
        before = list(connection.execute(select(rm.changes).order_by(rm.changes.c.entity_type, rm.changes.c.entity_id)))
    result = rm.consume(report_model, batch_size=1, budget_seconds=30)
    assert result['processed'] == 0
    assert result['completion_queue_processed'] == result['inventory_processed'] == 1
    with report_model.connect() as connection:
        after = list(connection.execute(select(rm.changes).order_by(rm.changes.c.entity_type, rm.changes.c.entity_id)))
        assert all(row in after for row in before)
    for _ in range(60):
        result = rm.consume(report_model, batch_size=3, budget_seconds=30)
        assert result['processed']+result['inventory_processed'] <= 3
        with report_model.connect() as connection:
            if links.ready(connection, rm.state(connection)): break
    else: pytest.fail('Root did not finish explicit reverse replay')
    with report_model.connect() as connection:
        assert list(connection.execute(select(rm.routes))) == routes
