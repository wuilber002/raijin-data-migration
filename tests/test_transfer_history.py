"""Read-only global telemetry history, isolated from inventory and projections."""
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import event, func, select, text

from app import main
from test_restored_transfer_priority import session, queued


NOW = datetime(2026, 12, 3, 20, tzinfo=timezone.utc)


def sample(at, rate):
    return main.RuntimeLaneMeasurement(observed_at=at, aggregate_mbps=rate, active_workers=5)


def test_window_rotation_and_exact_boundary(session, monkeypatch):
    clock = [0]
    series = main.raiju_throughput.Sampler(lambda: clock[0])
    series.begin('1:1')
    clock[0] = 5
    series.accepted('1:1', 15_000_000)
    assert series.sample() is None
    clock[0] = 10
    series.begin('2:1')
    series.accepted('2:1', 30_000_000)
    clock[0] = 15
    row = series.sample()
    row['observed_at'] = NOW
    session.add_all([sample(NOW - timedelta(seconds=10), 123), sample(NOW, 999)])
    main.raiju_throughput.persist(session, row)
    monkeypatch.setattr(main, 'utcnow', lambda: NOW)
    frame = main.current_transfer_frame(session)
    assert frame['transfer_worker_rates'] == {'1:1': 8, '2:1': 16}
    assert frame['transfer_live_mbps'] == 24
    assert [p['mbps'] for p in main.transfer_throughput_history(session)['points']] == [123, 24]
    assert main.current_lane_rate(session, NOW + timedelta(seconds=15))['transfer_live_mbps'] is None
    series.finish('2:1')
    series.begin('2:2')
    clock[0] = 20
    assert series.sample()['mbps'] == 16
    clock[0] = 25
    assert series.sample()['mbps'] == 0


def test_card_uses_latest_real_history_point_and_expires_without_inventing_zero(session, monkeypatch):
    monkeypatch.setattr(main, 'utcnow', lambda: NOW)
    assert main.current_lane_rate(session,NOW)['transfer_live_mbps'] is None
    at = NOW - timedelta(seconds=20)
    session.add_all([sample(at,0),sample(at,2021.53),sample(NOW,-10),
                     sample(NOW+timedelta(seconds=1),9999)])
    session.commit()
    current = main.current_lane_rate(session,NOW)
    assert current['transfer_live_mbps'] == 2021.53
    assert main.transfer_throughput_history(session)['points'][-1] == {
        'at': current['transfer_sample_at'].isoformat(), 'mbps': current['transfer_live_mbps']}
    assert current['transfer_sample_valid_until'] == at + timedelta(seconds=60)
    session.add(sample(NOW,0))
    session.commit()
    assert main.current_lane_rate(session,NOW)['transfer_live_mbps'] == 0
    assert main.current_lane_rate(session,NOW+timedelta(seconds=61))['transfer_live_mbps'] is None


def test_fixed_six_hour_window_and_read_only_indexed_query(session, monkeypatch):
    monkeypatch.setattr(main, 'utcnow', lambda: NOW)
    session.add_all([
        sample(NOW - timedelta(hours=6, microseconds=1), 9999),
        sample(NOW - timedelta(hours=6), 100),
        sample(NOW - timedelta(seconds=20), 1500.25),
        sample(NOW, 0),
        sample(NOW + timedelta(microseconds=1), 9999),
    ])
    session.commit()
    if session.bind.dialect.name == 'postgresql':
        session.execute(text('SET TRANSACTION READ ONLY'))
    statements = []
    def record(_connection, _cursor, statement, _parameters, _context, _many):
        statements.append(statement)
    with event_listener(session.bind, record):
        data = main.transfer_throughput_history(session)
    assert len(statements) == 2
    assert 'raiju_display_samples' in statements.pop(0)
    assert 'runtime_lane_measurements' in statements[0]
    assert 'ORDER BY' in statements[0] and 'LIMIT' in statements[0]
    assert all(name not in statements[0] for name in ('objects', 'transfer_queue_items', 'runtime_settings'))
    assert data['window_seconds'] == 21600 and data['gap_seconds'] == 60
    assert data['window_start'] == (NOW - timedelta(hours=6)).isoformat()
    assert data['window_end'] == NOW.isoformat()
    assert [p['mbps'] for p in data['points']] == [100, 1500.25, 0]
    assert all(datetime.fromisoformat(p['at']).tzinfo is not None for p in data['points'])
    assert not data['truncated'] and data['invalid_samples'] == 0
    assert session.scalar(select(func.count()).select_from(main.RuntimeSettings)) == 0


class event_listener:
    def __init__(self, engine, callback):
        self.engine, self.callback = engine, callback
    def __enter__(self):
        event.listen(self.engine, 'before_cursor_execute', self.callback)
    def __exit__(self, *_):
        event.remove(self.engine, 'before_cursor_execute', self.callback)


def test_empty_history_does_not_initialize_or_reconstruct_anything(session, monkeypatch):
    monkeypatch.setattr(main, 'utcnow', lambda: NOW)
    result = main.transfer_throughput_history(session)
    assert result['points'] == [] and not result['truncated']
    assert result['measurement'] == 'PERSISTED_SHARED_LANE'
    assert not session.new and not session.dirty and not session.deleted
    assert session.scalar(select(func.count()).select_from(main.RuntimeSettings)) == 0


def test_defensive_cap_is_explicit_and_keeps_newest_points(session, monkeypatch):
    monkeypatch.setattr(main, 'utcnow', lambda: NOW)
    monkeypatch.setattr(main, 'TRANSFER_HISTORY_MAX_SAMPLES', 3)
    session.add_all(sample(NOW - timedelta(seconds=i * 20), i) for i in range(5))
    session.commit()
    data = main.transfer_throughput_history(session)
    assert [p['mbps'] for p in data['points']] == [2, 1, 0]
    assert data['truncated']


def test_invalid_samples_are_not_silently_changed_to_zero(session, monkeypatch):
    monkeypatch.setattr(main, 'utcnow', lambda: NOW)
    session.add_all([sample(NOW, -1), sample(NOW - timedelta(seconds=20), float('inf'))])
    session.commit()
    result = main.transfer_throughput_history(session)
    assert result['points'] == [] and result['invalid_samples'] == 2


def test_hour_chart_aligns_closed_minutes_and_keeps_gaps(session, monkeypatch):
    monkeypatch.setattr(main, 'utcnow', lambda: NOW + timedelta(seconds=30))
    source, _, obj, _ = queued(session, 'hour')
    obj.transferred_at = NOW - timedelta(minutes=1)
    session.add_all([sample(NOW - timedelta(minutes=60), 0),
                     sample(NOW - timedelta(seconds=60), 50),
                     sample(NOW - timedelta(seconds=10), 100), sample(NOW, 999)])
    session.commit()
    points = main.transfer_rate_hour(session)['points']
    assert len(points) == 60 and points[0]['mbps'] == 0
    assert points[1]['mbps'] is None and points[1]['files'] == 0
    assert points[-1]['files'] == 1 and points[-1]['mbps'] == 75
    assert main.auth_route_requirement('/api/transfer-rate-hour', 'GET') == main.ConsoleRole.VIEWER


def test_endpoint_and_assets_require_viewer_access():
    assert main.auth_route_requirement('/api/transfer-throughput-history/current', 'GET') == main.ConsoleRole.VIEWER
    assert main.auth_route_requirement('/api/transfer-file-history', 'GET') == main.ConsoleRole.VIEWER
    assert main.auth_route_requirement('/api/transfer-throughput-history', 'GET') == main.ConsoleRole.VIEWER
    assert main.auth_route_requirement('/static/transfer-history.js', 'GET') == main.ConsoleRole.VIEWER
    routes = [r for r in main.app.routes if r.path == '/api/transfer-throughput-history']
    assert len(routes) == 1 and routes[0].methods == {'GET'}


def test_postgres_history_uses_timestamp_index_not_the_old_history(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL query plan evidence')
    monkeypatch.setattr(main, 'utcnow', lambda: NOW)
    session.execute(main.RuntimeLaneMeasurement.__table__.insert(), [
        {'observed_at': NOW - timedelta(days=2, seconds=i), 'aggregate_mbps': 300, 'active_workers': 3}
        for i in range(20000)
    ] + [
        {'observed_at': NOW - timedelta(seconds=i * 20), 'aggregate_mbps': 1000, 'active_workers': 5}
        for i in range(1080)
    ])
    session.commit()
    session.execute(text('ANALYZE runtime_lane_measurements'))
    recorded = []
    def record(_connection, _cursor, statement, parameters, _context, _many):
        recorded.append((statement, parameters))
    with event_listener(session.bind, record):
        result = main.transfer_throughput_history(session)
    assert len(result['points']) == 1080 and not result['truncated']
    statement, parameters = recorded[1]
    plan = session.connection().exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ' + statement, parameters).scalar()[0]['Plan']
    def nodes(node):
        yield node
        for child in node.get('Plans', []):
            yield from nodes(child)
    scans = [n for n in nodes(plan) if n.get('Relation Name') == 'runtime_lane_measurements']
    assert len(scans) == 1 and scans[0]['Node Type'] in {'Index Scan', 'Index Only Scan', 'Bitmap Heap Scan'}
    assert any('observed' in n.get('Index Name', '') for n in nodes(plan))
    assert scans[0]['Actual Rows'] == 1080
    assert scans[0].get('Rows Removed by Filter', 0) == 0
    assert plan.get('Shared Hit Blocks', 0) + plan.get('Shared Read Blocks', 0) < 200


def test_files_global_boundaries_and_index(session, monkeypatch):
    end = NOW + timedelta(seconds=10)
    start = end - timedelta(hours=6)
    monkeypatch.setattr(main, 'utcnow', lambda: NOW)
    empty = main.transfer_file_history(session)
    assert len(empty['points']) == 360 and empty['total_files'] == 0
    session.rollback()
    a, _, _, _ = queued(session, 'first')
    b, _, _, _ = queued(session, 'second')
    monkeypatch.setattr(main, 'utcnow', lambda: end)
    times = [start - timedelta(microseconds=1), start, start + timedelta(seconds=49, microseconds=999999),
             start + timedelta(seconds=50), end - timedelta(microseconds=1), end, None]
    pg = session.get_bind().dialect.name == 'postgresql'
    if pg:
        times.extend([NOW - timedelta(days=1)] * 10000)
    session.execute(main.ObjectRecord.__table__.insert(), [
        dict(source_id=(a.id if i % 2 else b.id), object_key=f'file-{i}', size_bytes=0,
             state='TRANSFERRED', transferred_at=at) for i, at in enumerate(times)])
    session.commit()
    if pg:
        session.execute(text('ANALYZE objects'))
        session.commit()
        session.execute(text('SET TRANSACTION READ ONLY'))
    recorded = []
    with event_listener(session.bind, lambda _conn, _cur, sql, params, *_: recorded.append((sql, params))):
        data = main.transfer_file_history(session, managed_read=True)
    points = data['points']
    assert len(points) == 361 and data['total_files'] == 4
    assert [p['files'] for p in points[:3]] == [2, 1, 0]
    assert points[-1]['files'] == 1 and points[0]['partial'] and points[-1]['partial']
    assert points[0]['at'] == start.isoformat() and points[-1]['until'] == end.isoformat()
    assert sum(p['files'] for p in points) == 4
    [(sql, params)] = [(sql, params) for sql, params in recorded if 'FROM objects' in sql]
    if pg:
        plan = session.connection().exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS) ' + sql, params)
        assert 'ix_objects_transferred_at' in '\n'.join(plan.scalars())
