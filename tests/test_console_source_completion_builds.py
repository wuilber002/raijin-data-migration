"""Durable object and restore folds resume without reopening live evidence."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import event, select, text, update

from app import console_source_completion_builds as builds, console_completion_windows as windows
from app import console_read_models as rm, main
from test_console_completion_contexts import context_model, frame_model, receipt_model, pricing_postgres
from test_console_completion_contexts import mutate, payload, root, AT


@pytest.fixture
def model(context_model):
    with root(context_model) as (connection, current):
        builds.metadata.create_all(connection)
        builds.series.metadata.create_all(connection)
        builds.curve.metadata.create_all(connection)
        from app import console_source_completion_document as document
        document.metadata.create_all(connection)
        from app import console_completion_link_snapshots as snapshots
        snapshots.metadata.create_all(connection)
        from app import console_source_completion_replay as replay
        replay.metadata.create_all(connection)
        builds.completion_events.metadata.create_all(connection)
        builds.completion_events.request(connection,current,limit=1)
        mutate(connection, current, 'waves', 1, payload('waves', restore_tier='BULK',
            planned_restore_at=None, predicted_restore_complete_seconds=0))
        mutate(connection, current, 'waves', 2, payload('waves', restore_tier='STANDARD',
            planned_restore_at=AT+timedelta(days=3), predicted_restore_complete_seconds=12.345678))
        mutate(connection, current, 'objects', 1, payload('objects', wave_id=1, size_bytes=2**60+3,
            state='VERIFIED', restore_requested_at=AT, restored_at=None))
        mutate(connection, current, 'objects', 2, payload('objects', wave_id=1,
            is_current_revision=False, restored_at=AT+timedelta(seconds=20)))
        mutate(connection, current, 'objects', 3, payload('objects', wave_id=2, size_bytes=777,
            state='TRANSFERRED', delivery_integrity_status='OCI_ACCEPTED',
            restore_requested_at=AT+timedelta(seconds=5), restored_at=AT+timedelta(seconds=10)))
        mutate(connection, current, 'objects', 1000, payload('objects', 2, wave_id=1,
            is_current_revision=False, restore_requested_at=None, restored_at=AT+timedelta(seconds=30)))
        builds.queue_links.request(connection, current)
        for _ in range(20):
            if builds.queue_links.ready(connection, current): break
            assert builds.queue_links.guarded_advance(connection, current, 100) > 0
        assert builds.queue_links.ready(connection, current)
    return context_model


def begin(engine):
    with root(engine) as (connection, current): return builds.begin(connection, current, 1)['generation']


def drive(engine, generation, target='AUTOSCALE_CURVE', *, limit=1):
    for _ in range(600):
        with root(engine) as (connection, current):
            job = builds._get(connection, current, generation)
            if job['phase'] == target: return job
            assert 1 <= builds.advance(connection, current, generation, limit=limit) <= limit
    pytest.fail('Source completion fold did not reach its next phase')


def test_same_point_fold_retains_large_bytes_independent_extrema_and_historical_foreign_objects(model):
    generation = begin(model)
    with root(model) as (connection, current):
        mutate(connection, current, 'objects', 1, payload('objects', size_bytes=999, wave_id=2))
        mutate(connection, current, 'objects', 1000, payload('objects', 2, wave_id=2,
            restored_at=AT+timedelta(days=100)))
        mutate(connection, current, 'waves', 1, payload('waves', planned_restore_at=AT+timedelta(days=100)))
    if model.dialect.name == 'postgresql': model.dispose()
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(model, 'before_cursor_execute', capture)
    try: job = drive(model, generation)
    finally: event.remove(model, 'before_cursor_execute', capture)
    expected = dict(current_objects=2, current_bytes=2**60+780, accepted_objects=1,
        verified_objects=1, transferred_objects=2, historical_objects=1, waves=2,
        lane_segments=2, empty_lane_segments=1, segment_bytes=2**60+3, lane_gaps=1,
        queue_items=2, items_with_retry=0, lease_recovery_events=0)
    assert {field:job['summary'][field] for field in builds.COUNTERS} == expected
    assert windows.result(job['summary']['restore_actual'])['active_seconds'] == 30
    periods = [(AT, AT+timedelta(seconds=main.restore_service_window_seconds('BULK'))),
        (AT+timedelta(days=3), AT+timedelta(days=3, seconds=12.345678))]
    assert windows.result(job['summary']['restore_expected'])['active_seconds'] == main._completion_window_seconds(main._completion_windows(periods))
    assert windows.result(job['summary']['restore_expected'])['windows'] == 2
    assert windows.result(job['summary']['transfer_actual'])['active_seconds'] == 4
    with root(model) as (connection, current):
        wave = connection.execute(select(builds.wave_folds).where(builds.wave_folds.c.wave_id == 1)).mappings().one()
        assert windows._time(wave['requested_at']) == AT
        assert windows._time(wave['available_at']) == AT+timedelta(seconds=30)
        assert wave['object_count'] == 3
        assert builds.advance(connection, current, generation) == 1  # Starts the private curve only.
        with pytest.raises(rm.ProjectionUnavailable, match='históricos'):
            builds.advance(connection, current, generation)  # Missing text refs are not invented NULLs.
        assert builds._get(connection, current, generation)['state'] == 'BUILDING'  # Not a complete public report.
        builds.abort(connection, current, generation)
        assert builds._get(connection, current, generation)['state'] == 'ABORTED'
        assert builds.contexts._head(connection, current)['capturing_generation'] is None
    assert not any(' from objects ' in statement or ' from waves ' in statement
        or ' from transfer_queue_items ' in statement or 'count(' in statement or 'sum(' in statement for statement in sql)


@pytest.mark.parametrize('failure', ['crash', 'deadline'])
@pytest.mark.parametrize('phase', ['OBJECTS', 'RESTORE_EXPECTED', 'LANE_INTERVALS', 'COMPLETION_TELEMETRY'])
def test_fold_cursor_and_counters_rollback_together_after_write(model, monkeypatch, failure, phase):
    generation = begin(model)
    before = drive(model, generation, phase)
    original = builds._save
    def fail(connection, *args, **kwargs):
        original(connection, *args, **kwargs)
        if failure == 'crash': raise RuntimeError('crash after fold')
        connection.info['console_projection_budget'] = (connection.get_transaction(), 0)
    monkeypatch.setattr(builds, '_save', fail)
    with root(model) as (connection, current):
        with pytest.raises(RuntimeError if failure == 'crash' else rm.ProjectionUnavailable):
            builds.advance(connection, current, generation, limit=1)
        assert builds._get(connection, current, generation) == before


@pytest.mark.parametrize('corruption', ['protocol', 'generation', 'summary', 'phase', 'parent_cursor', 'prefix_cursor'])
def test_future_or_corrupt_jobs_are_preserved_without_partial_result(model, corruption):
    generation = begin(model)
    with root(model) as (connection, current):
        values = (dict(protocol=9) if corruption == 'protocol' else dict(root_generation='b'*32)
            if corruption == 'generation' else dict(phase='RESTORE_ACTUAL') if corruption == 'phase'
            else dict(link_queue_cursor=1, link_parent_complete=True) if corruption == 'parent_cursor'
            else dict(prefix_cursor_id=1) if corruption == 'prefix_cursor'
            else dict(summary_json='['*10000))
        connection.execute(update(builds.jobs).values(**values))
        before = list(connection.execute(select(builds.jobs)))
        with pytest.raises(rm.ProjectionUnavailable): builds.advance(connection, current, generation, limit=1)
        assert list(connection.execute(select(builds.jobs))) == before


def test_failed_wave_creation_rolls_back_membership_counter_and_child_together(model, monkeypatch):
    generation = begin(model)
    before = drive(model, generation, 'WAVES')
    original = builds._save
    def fail(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError('crash after wave child')
    monkeypatch.setattr(builds, '_save', fail)
    with root(model) as (connection, current):
        with pytest.raises(RuntimeError, match='wave child'):
            builds.advance(connection, current, generation, limit=1)
        assert builds._get(connection, current, generation) == before
        assert connection.execute(select(builds.wave_folds)).first() is None
        assert connection.execute(select(builds.ranges)).first() is None


@pytest.mark.parametrize('broken', ['summary', 'numeric_frame', 'future_protocol'])
def test_cancel_releases_known_broken_private_work_but_preserves_future_protocol(model, broken):
    generation = begin(model)
    with root(model) as (connection, current):
        if broken == 'summary': connection.execute(update(builds.jobs).values(summary_json='invalid'))
        elif broken == 'future_protocol': connection.execute(update(builds.jobs).values(protocol=9))
        else:
            frame = builds.frames._get(connection, current, generation)
            builds.frames._abort(connection, current, frame, RuntimeError('numeric before-image lost'))
        with pytest.raises(rm.ProjectionUnavailable): builds.advance(connection, current, generation, limit=1)
        if broken == 'future_protocol':
            with pytest.raises(rm.ProjectionUnavailable): builds.abort(connection, current, generation)
            assert builds.contexts._head(connection, current)['capturing_generation'] == generation
        else:
            builds.abort(connection, current, generation)
            assert builds.contexts._head(connection, current)['capturing_generation'] is None
            assert connection.scalar(select(builds.jobs.c.state)) == 'ABORTED'


def test_restart_pages_have_constant_summary_size_and_refuse_an_unsupported_cohort(model):
    generation = begin(model)
    for _ in range(100):
        if model.dialect.name == 'postgresql': model.dispose()
        with root(model) as (connection, current):
            job = builds._get(connection, current, generation)
            assert len(json.dumps(job['summary'])) < builds.MAX_SUMMARY
            if job['phase'] == 'AUTOSCALE_CURVE':
                builds.abort(connection, current, generation)
                break
            assert builds.advance(connection, current, generation, limit=2) <= 2
    else: pytest.fail('Resumed completion fold did not reach dependency boundary')
    with root(model) as (connection, current):
        rm._upsert(connection, rm.scopes.activation, dict(tenant_id=current['tenant_id'], kind='SOURCE', identity=1),
            ('tenant_id',), ('kind', 'identity'))
        before = list(connection.execute(select(builds.jobs)))
        with pytest.raises(rm.ProjectionUnavailable, match='estrangeiras'):
            builds.begin(connection, current, 1)
        assert list(connection.execute(select(builds.jobs))) == before


@pytest.mark.parametrize('phase', ['WAVES', 'RESTORE_EXPECTED'])
def test_future_child_protocol_is_not_folded_or_replaced(model, phase):
    generation = begin(model)
    drive(model, generation, phase)
    with root(model) as (connection, current):
        if phase == 'WAVES':
            assert builds.advance(connection, current, generation, limit=1) == 1
            table = builds.wave_folds
        else: table = builds.ranges
        connection.execute(update(table).values(protocol=9))
        before = builds._get(connection, current, generation)
        child = list(connection.execute(select(table)))
        with pytest.raises(rm.ProjectionUnavailable): builds.advance(connection, current, generation, limit=1)
        assert builds._get(connection, current, generation) == before
        assert list(connection.execute(select(table))) == child


def test_zero_current_objects_preserve_planned_restore_without_claiming_completion(model):
    with root(model) as (connection, current):
        for identity in (1, 2, 3, 1000): mutate(connection, current, 'objects', identity, None)
    generation = begin(model)
    job = drive(model, generation)
    assert job['summary']['current_objects'] == job['summary']['current_bytes'] == 0
    assert windows.result(job['summary']['restore_actual'])['windows'] == 0
    assert windows.result(job['summary']['restore_expected'])['active_seconds'] == 12
    assert job['state'] == 'BUILDING'
    with root(model) as (connection, current): builds.abort(connection, current, generation)


def test_ordered_dispatch_telemetry_uses_frozen_owner_and_full_history(model):
    with root(model) as (connection, current):
        for identity, owner, seconds, workers, rate in ((1,1,0,5,100.), (2,1,1,0,200.),
                (10,1,2,9,-1.), (11,2,3,99,9999.)):
            mutate(connection, current, 'transfer_dispatch_batches', identity, payload('transfer_dispatch_batches', owner,
                started_at=AT+timedelta(seconds=seconds), worker_target=workers, observed_lane_mbps=rate))
    generation = begin(model)
    with root(model) as (connection, current):
        mutate(connection, current, 'transfer_dispatch_batches', 1, payload('transfer_dispatch_batches', 2,
            started_at=AT+timedelta(days=5), worker_target=123, observed_lane_mbps=12345.))
        mutate(connection, current, 'transfer_dispatch_batches', 2, None)
    job = drive(model, generation, limit=1)
    assert job['protocol'] == builds.JOB_VERSION == 5
    value = job['summary']['batch_stats']
    assert value['batches'] == 3 and value['last_id'] == 10
    assert builds.batch_stats.result(value) == dict(samples=2, peak_workers=9, average_workers=7.,
        observed_link_mbps=dict(minimum=100., average=150., maximum=200., samples=2))
    with root(model) as (connection, current): builds.abort(connection, current, generation)


@pytest.mark.parametrize('protocol', [1, 2, 3, 4])
def test_known_older_private_producer_is_not_reinterpreted_but_can_be_cancelled(model, protocol):
    generation = begin(model)
    with root(model) as (connection, current):
        connection.execute(update(builds.jobs).values(protocol=protocol, summary_json='{"old_private":true}'))
        before = list(connection.execute(select(builds.jobs)))
        with pytest.raises(rm.ProjectionUnavailable): builds.advance(connection, current, generation, limit=1)
        assert list(connection.execute(select(builds.jobs))) == before
        builds.abort(connection, current, generation)
        assert connection.scalar(select(builds.jobs.c.state)) == 'ABORTED'
        assert builds.contexts._head(connection, current)['capturing_generation'] is None


def test_heavy_series_and_telemetry_release_capture_slot_and_cancel_does_not_release_another_source(model):
    generation = begin(model)
    job = drive(model, generation, target='SERIES_INPUTS', limit=1)
    assert job['context']['state'] == 'SEALED'
    with root(model) as (connection, current):
        assert builds.contexts._head(connection, current)['capturing_generation'] is None
        other = builds.begin(connection, current, 2)['generation']
        assert builds.contexts._head(connection, current)['capturing_generation'] == other
        mutate(connection, current, 'transfer_lane_segments', 1, payload('transfer_lane_segments', 1,
            started_at=AT-timedelta(days=10), completed_at=AT+timedelta(days=10), bytes_transferred=99999))
    job = drive(model, generation, limit=1)
    assert job['phase'] == 'AUTOSCALE_CURVE'
    with root(model) as (connection, current):
        assert builds.contexts._head(connection, current)['capturing_generation'] == other
        builds.abort(connection, current, generation)
        assert builds._get(connection, current, generation)['context']['state'] == 'ABORTED'
        assert builds.contexts._head(connection, current)['capturing_generation'] == other
        builds.abort(connection, current, other)


def test_range_page_uses_its_natural_generation_time_index(model):
    if model.dialect.name != 'postgresql': pytest.skip('PostgreSQL planner evidence')
    generation = begin(model)
    with root(model) as (connection, current):
        for start in range(0, 20000, 1000):
            connection.execute(builds.ranges.insert(), [dict(tenant_id=current['tenant_id'], generation='b'*32,
                kind='restore_expected', entity_id=identity+1, protocol=1,
                started_at=AT, completed_at=AT+timedelta(seconds=1)) for identity in range(start, start+1000)])
        connection.execute(builds.ranges.insert(), [dict(tenant_id=current['tenant_id'], generation=generation,
            kind='restore_expected', entity_id=identity+1, protocol=1, started_at=AT+timedelta(seconds=identity),
            completed_at=AT+timedelta(seconds=identity+1)) for identity in range(100)])
        connection.execute(text('ANALYZE console_source_completion_ranges'))
        query = select(builds.ranges).where(builds.ranges.c.tenant_id == current['tenant_id'],
            builds.ranges.c.generation == generation, builds.ranges.c.kind == 'restore_expected')
        query = query.order_by(builds.ranges.c.started_at, builds.ranges.c.completed_at, builds.ranges.c.entity_id).limit(1)
        plan = connection.scalar(text('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+str(query.compile(
            dialect=connection.dialect, compile_kwargs={'literal_binds':True}))))
        encoded = json.dumps(plan)
        assert 'ix_console_source_completion_ranges_time' in encoded and 'Seq Scan' not in encoded
        builds.abort(connection, current, generation)


def test_lane_freezes_foreign_links_and_preserves_inner_joins_zero_bytes_and_open_end_fallback(model):
    with root(model) as (connection, current):
        mutate(connection, current, 'objects', 1000, payload('objects', 2, wave_id=1, transfer_elapsed_seconds=2.5))
        mutate(connection, current, 'waves', 1000, payload('waves', 2, restore_tier='BULK',
            transfer_observed_completed_at=AT+timedelta(seconds=9)))
        mutate(connection, current, 'transfer_lane_segments', 1, payload('transfer_lane_segments',
            queue_item_id=1000, wave_id=1000, started_at=AT, completed_at=None, bytes_transferred=5))
        mutate(connection, current, 'transfer_lane_segments', 2, payload('transfer_lane_segments',
            queue_item_id=1, wave_id=None, started_at=AT+timedelta(seconds=5),
            completed_at=AT+timedelta(seconds=10), bytes_transferred=0))
        mutate(connection, current, 'transfer_lane_segments', 3, payload('transfer_lane_segments',
            queue_item_id=999, wave_id=1, started_at=AT+timedelta(seconds=100),
            completed_at=AT+timedelta(seconds=101), bytes_transferred=7))
    generation = begin(model)
    with root(model) as (connection, current):
        mutate(connection, current, 'transfer_queue_items', 1000, payload('transfer_queue_items', 2, object_id=1))
        mutate(connection, current, 'objects', 1000, payload('objects', 2, transfer_elapsed_seconds=99))
        mutate(connection, current, 'waves', 1000, payload('waves', 2, transfer_observed_completed_at=AT+timedelta(seconds=99)))
    job = drive(model, generation, limit=1)
    summary = job['summary']
    actual = windows.result(summary['transfer_actual'])
    assert actual['active_seconds'] == 2 and actual['windows'] == 1
    assert windows._time(actual['completed_at']) == AT+timedelta(seconds=2.5)
    assert (summary['lane_segments'], summary['empty_lane_segments'], summary['segment_bytes']) == (3, 1, 12)
    with root(model) as (connection, current): builds.abort(connection, current, generation)


@pytest.mark.parametrize('mode,expected', [
    ('awaiting', 'awaiting_restore_seconds'), ('worker', 'worker_unavailable_seconds'),
    ('throttle', 'throttle_retry_seconds'), ('capacity', 'capacity_limited_seconds'),
    ('dispatch', 'dispatch_or_lease_seconds'), ('zero_factor', 'dispatch_or_lease_seconds')])
def test_idle_uses_frozen_reverse_foreign_history_and_exact_scheduler_precedence(model, mode, expected):
    with root(model) as (connection, current):
        mutate(connection, current, 'transfer_queue_items', 1, payload('transfer_queue_items',
            object_id=1, wave_id=1, attempts=2, available_at=AT-timedelta(seconds=1)))
        mutate(connection, current, 'transfer_queue_items', 2, payload('transfer_queue_items',
            object_id=2, wave_id=1, available_at=AT+timedelta(seconds=100)))
        for identity, start in ((1, 0), (2, 5)):
            mutate(connection, current, 'transfer_lane_segments', identity, payload('transfer_lane_segments',
                queue_item_id=identity, wave_id=1, started_at=AT+timedelta(seconds=start),
                completed_at=AT+timedelta(seconds=start+2), bytes_transferred=1))
        mutate(connection, current, 'transfer_lane_segments', 1000, payload('transfer_lane_segments', 2,
            queue_item_id=1, wave_id=None, started_at=AT+timedelta(seconds=-5 if mode == 'awaiting' else 6),
            completed_at=None, bytes_transferred=0))
        mutate(connection, current, 'transfer_dispatch_batches', 1, payload('transfer_dispatch_batches',
            wave_id=None, started_at=AT+timedelta(seconds=5), worker_target=0 if mode == 'worker' else 2,
            host_capacity_factor=.5 if mode == 'capacity' else 0 if mode == 'zero_factor' else 1,
            completion_throttle_retry=mode in {'worker', 'throttle'}, completion_marginal_gain=False))
        mutate(connection, current, 'transfer_dispatch_batches', 2, payload('transfer_dispatch_batches',
            wave_id=None, started_at=AT+timedelta(seconds=100), worker_target=0,
            completion_throttle_retry=True, completion_marginal_gain=True))
    generation = begin(model)
    with root(model) as (connection, current):
        mutate(connection, current, 'transfer_lane_segments', 1000, None)
        mutate(connection, current, 'transfer_dispatch_batches', 1, None)
        mutate(connection, current, 'transfer_queue_items', 1, payload('transfer_queue_items',
            object_id=1, wave_id=1, available_at=AT+timedelta(seconds=100)))
    job = drive(model, generation, limit=2)
    idle = job['summary']['idle']
    assert idle[expected] == 3
    assert sum(value for key, value in idle.items() if key != 'initial_restore_wait_seconds') == 3
    assert idle['initial_restore_wait_seconds'] == 1
    assert job['summary']['items_with_retry'] == 1
    with root(model) as (connection, current): builds.abort(connection, current, generation)


def test_availability_ties_keep_prefix_maximum_across_a_queue_without_segments(model):
    with root(model) as (connection, current):
        for identity in (1, 2, 3):
            mutate(connection, current, 'transfer_queue_items', identity, payload('transfer_queue_items',
                object_id=identity, wave_id=1,
                available_at=AT+timedelta(seconds=100 if identity == 3 else -1)))
        for identity, queue, start in ((1, 1, 0), (2, 3, 5)):
            mutate(connection, current, 'transfer_lane_segments', identity, payload('transfer_lane_segments',
                queue_item_id=queue, wave_id=1, started_at=AT+timedelta(seconds=start),
                completed_at=AT+timedelta(seconds=start+2), bytes_transferred=1))
        mutate(connection, current, 'transfer_lane_segments', 1000, payload('transfer_lane_segments', 2,
            queue_item_id=1, wave_id=None, started_at=AT+timedelta(seconds=6), completed_at=None, bytes_transferred=0))
        mutate(connection, current, 'transfer_dispatch_batches', 1, payload('transfer_dispatch_batches',
            wave_id=None, started_at=AT+timedelta(seconds=5), worker_target=2, host_capacity_factor=1,
            completion_throttle_retry=False, completion_marginal_gain=False))
    generation = begin(model)
    job = drive(model, generation, limit=1)
    assert job['summary']['idle']['dispatch_or_lease_seconds'] == 3
    with root(model) as (connection, current):
        row = connection.execute(select(builds.queues).where(builds.queues.c.queue_id == 2)).mappings().one()
        assert row['max_segment_at'] is None
        assert windows._time(row['prefix_max_segment_at']) == AT+timedelta(seconds=6)
        builds.abort(connection, current, generation)
