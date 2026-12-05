"""Same-point series match the native arithmetic, without a live-history read."""
from datetime import timedelta
from types import SimpleNamespace
import json

import pytest
from sqlalchemy import delete, event, select, text, update

from app import console_source_series as series, console_read_models as rm, main
from app import console_completion_contexts as contexts
from test_console_completion_contexts import (context_model, frame_model, receipt_model, pricing_postgres,
    root, payload, mutate, AT, begin as begin_context)


@pytest.fixture
def model(context_model):
    with root(context_model) as (connection, current):
        series.metadata.create_all(connection)
        for identity in (1, 2): mutate(connection, current, 'transfer_lane_segments', identity, None)
    return context_model


def native(monkeypatch, segments, measurements, resolution=180, *, frozen=None, limit=0):
    source = SimpleNamespace(id=1, completion_estimate_json=json.dumps(frozen or {}))
    monkeypatch.setattr(main, 'source_or_404', lambda *_args: source)
    monkeypatch.setattr(main, 'runtime_settings', lambda *_args: SimpleNamespace(max_throughput_mbps=limit))
    class Session:
        info={'console_projection_validation':True}
        def execute(self, query):
            if 'transfer_lane_measurements' in str(query):
                ordered = sorted(measurements.items(), key=lambda item:(item[1]['observed_at'], item[0]))
                return [(row['observed_at'], row['aggregate_mbps'], row['active_workers'])
                    for _identity, row in ordered if row.get('source_id', 1) == 1
                    and row['aggregate_mbps'] > 0 and row['active_workers'] > 0]
            return sorted([(identity, row['queue_item_id'], row['started_at'], row['completed_at'], row['bytes_transferred'])
                for identity, row in segments.items() if row.get('source_id', 1) == 1
                and row['completed_at'] is not None and row['bytes_transferred'] > 0], key=lambda row:(row[2], row[0]))
    return main.source_throughput_samples(1, buckets=resolution, session=Session())


def seed(engine, segments, measurements, *, frozen=None, limit=0):
    with root(engine) as (connection, current):
        for kind, values in (('transfer_lane_segments', segments), ('transfer_lane_measurements', measurements)):
            for identity, row in values.items():
                values = dict(row)
                owner = values.pop('source_id', 1)
                mutate(connection, current, kind, identity, payload(kind, owner, **values))
        mutate(connection, current, 'sources', 1, payload('sources', completion_estimate_json=json.dumps(frozen or {})))
        mutate(connection, current, 'runtime_settings', 1, payload('runtime_settings', max_throughput_mbps=limit))
    generation = begin_context(engine)
    for _ in range(100):
        with root(engine) as (connection, current):
            if series.frames._get(connection, current, generation)['state'] != 'SEALED':
                series.frames.advance(connection, current, generation, limit=64)
                continue
            if contexts._get(connection, current, generation)['kind_index'] == len(contexts.KINDS):
                contexts.close(connection, current, generation)
                return generation
            contexts.advance(connection, current, generation, limit=64)
    pytest.fail('Source series context did not freeze')


def drive(engine, generation, *, resolution=180, target='DONE', limit=5):
    for _ in range(3000):
        with root(engine) as (connection, current):
            job = series._get(connection, current, generation, resolution)
            if job['phase'] == target: return job
            assert 1 <= series.advance(connection, current, generation, resolution=resolution, limit=limit) <= limit
    pytest.fail('Series did not finish from durable cursors')


def segment(queue=1, start=0, end=10, size=1_000_000, **extra):
    return dict(queue_item_id=queue, started_at=AT+timedelta(seconds=start),
        completed_at=AT+timedelta(seconds=end) if end is not None else None, bytes_transferred=size, **extra)


@pytest.mark.parametrize('resolution', [24, 180, 360])
def test_reconstructed_history_latest_positive_filter_boundaries_large_bytes_and_caps(model, monkeypatch, resolution):
    segments = {1:segment(1, 0, 4, 2**60+3), 2:segment(1, 1, 3, 1234567),
        3:segment(1, 2, None, 100), 4:segment(2, 3, 5), 5:segment(3, 5, 6),
        6:segment(4, 6, 8), 7:segment(4, 9, 8), 8:segment(5, 8, 8, 99),
        9:segment(6, 8, 8.000001, 2**60+3), 10:segment(7, 50, 51, 0),
        11:segment(8, 51, 51, 0), 12:segment(9, 900, 901, source_id=2)}
    generation = seed(model, segments, {}, frozen={'schema':3, 'link_mbps':1500}, limit=9000)
    with root(model) as (connection, current):
        series.begin(connection, current, generation, resolution=resolution)
        with pytest.raises(rm.ProjectionUnavailable): series.result(connection, current, generation, resolution=resolution)
    drive(model, generation, resolution=resolution, limit=1)
    with root(model) as (connection, current):
        result = series.result(connection, current, generation, resolution=resolution)
        assert series.advance(connection, current, generation, resolution=resolution, limit=1) == 0
    assert result == native(monkeypatch, segments, {}, resolution, frozen={'schema':3, 'link_mbps':1500}, limit=9000)
    assert result['samples'] == 4
    assert max(point['maximum_mbps'] for point in result['points']) <= 1500


def test_mixed_whole_history_measured_authority_empty_bins_and_uncapped_zero(model, monkeypatch):
    segments = {1:segment(1, 0, 100), 2:segment(2, 10, 15), 3:segment(3, 15, 20)}
    measurements = {identity:dict(observed_at=AT+timedelta(seconds=identity/10),
        aggregate_mbps=2000.+identity, active_workers=identity%5+1) for identity in range(1, 33)}
    measurements.update({70:dict(observed_at=AT+timedelta(days=9), aggregate_mbps=0., active_workers=1),
        71:dict(observed_at=AT+timedelta(days=10), aggregate_mbps=1., active_workers=0),
        72:dict(observed_at=AT+timedelta(days=7), aggregate_mbps=3000., active_workers=2)})
    generation = seed(model, segments, measurements, frozen={'schema':3, 'link_mbps':0}, limit=100)
    with root(model) as (connection, current): series.begin(connection, current, generation, resolution=24)
    drive(model, generation, resolution=24)
    with root(model) as (connection, current):
        result = series.result(connection, current, generation, resolution=24)
    assert result == native(monkeypatch, segments, measurements, 24, frozen={'schema':3, 'link_mbps':0}, limit=100)
    assert result['completed_at']-result['started_at'] == timedelta(days=7)
    assert result['points'][0]['maximum_mbps'] > 100
    assert len(result['points']) < 24  # Empty slots are not invented as observed zeros.


@pytest.mark.parametrize('mode', ['empty', 'single_measurement', 'adjacent'])
def test_degenerate_and_adjacent_intervals_do_not_invent_peak_workers(model, monkeypatch, mode):
    segments = {1:segment(1, 0, 1), 2:segment(2, 1, 2)} if mode == 'adjacent' else {}
    measurements = {9:dict(observed_at=AT, aggregate_mbps=13., active_workers=2)} if mode == 'single_measurement' else {}
    generation = seed(model, segments, measurements)
    with root(model) as (connection, current): series.begin(connection, current, generation)
    drive(model, generation, limit=1)
    with root(model) as (connection, current): result = series.result(connection, current, generation)
    assert result == native(monkeypatch, segments, measurements)
    if mode == 'adjacent': assert max(point['maximum_active_raijus'] for point in result['points']) == 1
    if mode == 'empty': assert set(result) == {'source_id', 'limit_mbps', 'samples', 'measurement_samples', 'points'}


@pytest.mark.parametrize('phase', ['SEGMENTS', 'MEASUREMENTS', 'BOUNDS', 'INIT', 'INTERVALS', 'MEASURED', 'PEAKS', 'OUTPUT'])
def test_each_phase_rolls_back_its_page_and_cursor_together(model, monkeypatch, phase):
    generation = seed(model, {1:segment(), 2:segment(2, 0, 5)},
        {9:dict(observed_at=AT+timedelta(seconds=3), aggregate_mbps=13., active_workers=2)})
    with root(model) as (connection, current): series.begin(connection, current, generation)
    before = drive(model, generation, target=phase, limit=1)
    original = series._save
    def fail(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError('crash after durable series page')
    monkeypatch.setattr(series, '_save', fail)
    with root(model) as (connection, current):
        children = {table.name:list(connection.execute(select(table))) for table in (series.intervals, series.measurements, series.bins, series.events)}
        with pytest.raises(RuntimeError, match='crash after durable'):
            series.advance(connection, current, generation, limit=1)
        assert series._get(connection, current, generation, 180) == before
        assert children == {table.name:list(connection.execute(select(table))) for table in (series.intervals, series.measurements, series.bins, series.events)}


def test_captured_point_survives_restart_corrections_and_no_live_fallback(model, monkeypatch):
    segments = {1:segment(1, 0, 10), 2:segment(2, 1, 9)}
    generation = seed(model, segments, {})
    with root(model) as (connection, current): series.begin(connection, current, generation)
    drive(model, generation, target='INTERVALS', limit=1)
    with root(model) as (connection, current):
        series.advance(connection, current, generation, limit=1)
        mutate(connection, current, 'transfer_lane_segments', 1, payload('transfer_lane_segments', **segment(1, 90, 99)))
        mutate(connection, current, 'transfer_lane_segments', 2, None)
        mutate(connection, current, 'runtime_settings', 1, payload('runtime_settings', max_throughput_mbps=123456))
    model.dispose() if model.dialect.name == 'postgresql' else None
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(model, 'before_cursor_execute', capture)
    try:
        drive(model, generation, limit=1)
        with root(model) as (connection, current): result = series.result(connection, current, generation)
    finally: event.remove(model, 'before_cursor_execute', capture)
    assert result == native(monkeypatch, segments, {})
    assert not any(' from transfer_lane_segments ' in statement or ' from transfer_lane_measurements ' in statement
        or ' from objects ' in statement or 'count(' in statement or 'sum(' in statement for statement in sql)


@pytest.mark.parametrize('corrupt', ['future_job', 'future_child', 'control', 'missing_output'])
def test_incompatible_work_is_not_repaired_or_exposed_as_zero(model, corrupt):
    generation = seed(model, {1:segment()}, {})
    with root(model) as (connection, current): series.begin(connection, current, generation)
    drive(model, generation, target='INTERVALS')
    with root(model) as (connection, current):
        if corrupt == 'future_job': connection.execute(update(series.jobs).values(protocol=9))
        elif corrupt == 'future_child': connection.execute(update(series.intervals).values(protocol=9))
        elif corrupt == 'control': connection.execute(update(series.jobs).values(control_json='['*5000))
        else:
            connection.execute(update(series.jobs).values(phase='DONE', control_json=rm.dumps(dict(
                series._get(connection, current, generation, 180)['data'], step=1))))
            connection.execute(update(series.bins).values(protocol=9))
        before = list(connection.execute(select(series.jobs)))
        with pytest.raises(rm.ProjectionUnavailable):
            if corrupt == 'missing_output': series.result(connection, current, generation)
            else: series.advance(connection, current, generation, limit=1)
        assert list(connection.execute(select(series.jobs))) == before


@pytest.mark.parametrize('resolution', [0, 23, 361, True, 24.0, '180'])
def test_resolution_is_not_silently_replaced_by_default(resolution):
    with pytest.raises(ValueError): series._resolution(resolution)


def test_multiple_real_resolutions_are_independent_and_preserve_fractional_bucket_edges(model, monkeypatch):
    segments = {1:segment(1, -.000001, 41.000003, 2**60+31), 2:segment(2, 3, 6, 12345678)}
    measured = {identity:dict(observed_at=AT+timedelta(microseconds=identity*100003),
        aggregate_mbps=identity+.125, active_workers=identity%9+1) for identity in range(1, 362)}
    generation = seed(model, segments, measured)
    for resolution in (24, 180, 360):
        with root(model) as (connection, current): series.begin(connection, current, generation, resolution=resolution)
        drive(model, generation, resolution=resolution, limit=64)
        with root(model) as (connection, current):
            job = series._get(connection, current, generation, resolution)
            assert job['data']['count'] == resolution
            result = series.result(connection, current, generation, resolution=resolution)
            assert series.begin(connection, current, generation, resolution=resolution) == job
        assert result == native(monkeypatch, segments, measured, resolution)


def test_expired_budget_rolls_back_accumulator_events_and_overlap_cursor(model, monkeypatch):
    generation = seed(model, {1:segment(), 2:segment(2, 1, 9)}, {})
    with root(model) as (connection, current): series.begin(connection, current, generation)
    before = drive(model, generation, target='INTERVALS', limit=1)
    save = series._save
    def expire(connection, *args, **kwargs):
        save(connection, *args, **kwargs)
        connection.info['console_projection_budget'] = (connection.get_transaction(), 0)
    monkeypatch.setattr(series, '_save', expire)
    with root(model) as (connection, current):
        bins = list(connection.execute(select(series.bins)))
        with pytest.raises(rm.ProjectionUnavailable): series.advance(connection, current, generation, limit=1)
        assert series._get(connection, current, generation, 180) == before
        assert list(connection.execute(select(series.bins))) == bins
        assert connection.execute(select(series.events)).first() is None


def test_sealed_points_are_integrity_checked_and_reads_do_not_start_work(model):
    generation = seed(model, {1:segment()}, {})
    with root(model) as (connection, current): series.begin(connection, current, generation)
    drive(model, generation)
    sql = []
    def capture(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    def read():
        with model.connect() as connection:
            return series.result(connection, rm.state(connection), generation)
    event.listen(model, 'before_cursor_execute', capture)
    try:
        once = read()
        query_count = len(sql)
        for _ in range(10): assert read() == once
    finally: event.remove(model, 'before_cursor_execute', capture)
    assert len(sql) == 11*query_count
    assert all(statement.startswith('select ') for statement in sql)
    with model.begin() as connection:
        connection.execute(update(series.bins).values(point_json='null'))
    with model.connect() as connection:
        with pytest.raises(rm.ProjectionUnavailable, match='incompatível'):
            series.result(connection, rm.state(connection), generation)


def test_postgres_uses_valid_interval_and_event_keyset_indexes_without_history_scan(model):
    if model.dialect.name != 'postgresql': pytest.skip('PostgreSQL planner evidence')
    generation = seed(model, {}, {})
    with root(model) as (connection, current):
        series.begin(connection, current, generation)
        base = series._base(current, generation, 180)
        for first in range(0, 20000, 1000):
            connection.execute(series.intervals.insert(), [dict(**base, queue_id=identity+1, segment_id=identity+1,
                started_at=AT, completed_at=AT-timedelta(seconds=1), size_bytes=1) for identity in range(first, first+1000)])
        connection.execute(series.intervals.insert(), [dict(**base, queue_id=identity+30001, segment_id=identity+30001,
            started_at=AT+timedelta(seconds=identity), completed_at=AT+timedelta(seconds=identity+1), size_bytes=1)
            for identity in range(100)])
        for first in range(0, 20000, 1000):
            connection.execute(series.events.insert(), [dict(**base, bin_id=0, at=AT+timedelta(seconds=identity),
                delta=1, segment_id=identity+1) for identity in range(first, first+1000)])
        connection.execute(text('ANALYZE console_source_series_intervals'))
        connection.execute(text('ANALYZE console_source_series_events'))
        queries = [select(series.intervals).where(*series._key(series.intervals, current, generation, 180),
            series.intervals.c.completed_at > series.intervals.c.started_at,
            series.intervals.c.started_at > AT).order_by(series.intervals.c.started_at, series.intervals.c.segment_id).limit(1),
            select(series.events).where(*series._key(series.events, current, generation, 180), series.events.c.bin_id == 0,
                series.events.c.at > AT+timedelta(seconds=10000)).order_by(series.events.c.at, series.events.c.delta,
                    series.events.c.segment_id).limit(5)]
        for query in queries:
            raw = connection.execute(text('EXPLAIN (FORMAT JSON) '+str(query.compile(
                dialect=connection.dialect, compile_kwargs={'literal_binds':True})))).scalar()
            plan = json.dumps(raw)
            assert 'Seq Scan' not in plan and 'Sort' not in plan
            assert 'Index' in plan


def test_equal_timestamps_preserve_measurement_id_order_and_integer_worker_sum(model, monkeypatch):
    measured = {9:dict(observed_at=AT, aggregate_mbps=1e16, active_workers=2**60+3),
        3:dict(observed_at=AT, aggregate_mbps=1., active_workers=2**60+1),
        5:dict(observed_at=AT, aggregate_mbps=1., active_workers=2**60+5)}
    generation = seed(model, {}, measured)
    with root(model) as (connection, current): series.begin(connection, current, generation)
    drive(model, generation, limit=1)
    with root(model) as (connection, current):
        assert series.result(connection, current, generation) == native(monkeypatch, {}, measured)


@pytest.mark.parametrize('corrupt', ['cursor', 'missing_interval', 'missing_bin'])
def test_lost_partial_work_or_cursor_beyond_point_is_not_skipped(model, corrupt):
    generation = seed(model, {1:segment(), 2:segment(2, 1, 9)}, {})
    with root(model) as (connection, current): series.begin(connection, current, generation)
    drive(model, generation, target='INTERVALS', limit=1)
    with root(model) as (connection, current):
        series.advance(connection, current, generation, limit=1)
        data = series._get(connection, current, generation, 180)['data']
        assert data['partial'] is not None
        if corrupt == 'cursor':
            data.update(partial=None, after=[AT.isoformat(), 2**63-1])
            connection.execute(update(series.jobs).values(control_json=rm.dumps(data)))
        elif corrupt == 'missing_interval': connection.execute(delete(series.intervals))
        else: connection.execute(delete(series.bins))
        before = list(connection.execute(select(series.jobs)))
        with pytest.raises(rm.ProjectionUnavailable): series.advance(connection, current, generation, limit=1)
        assert list(connection.execute(select(series.jobs))) == before


def test_namespace_cleanup_resumes_composite_event_keys_through_json_without_touching_neighbor(model):
    from app import console_generation_cleanup as cleanup
    with model.begin() as connection:
        for tenant in ('series-retired', 'series-neighbor'):
            connection.execute(series.events.insert(), [dict(tenant_id=tenant, generation='c'*32, resolution=180,
                bin_id=0, at=AT+timedelta(microseconds=123456), delta=1 if identity%2 else -1,
                segment_id=identity, protocol=1) for identity in range(1, 8)])
    cursor, removed = [], 0
    for _ in range(10):
        with model.begin() as connection:
            page, after = cleanup._page(connection, cleanup._table(series.events.name), 'series-retired', cursor, 2)
            removed += len(page)
            cursor = json.loads(rm.dumps(after))  # Fresh transaction and persisted JSON, not a Python datetime retained in RAM.
            if len(page) < 2: break
    assert removed == 7
    with model.connect() as connection:
        assert connection.execute(select(series.events).where(series.events.c.tenant_id == 'series-retired')).first() is None
        assert len(list(connection.execute(select(series.events).where(series.events.c.tenant_id == 'series-neighbor')))) == 7
