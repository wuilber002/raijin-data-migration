from datetime import datetime, timedelta, timezone

from app import restore_risk_display as display

NOW = datetime(2026, 12, 30, tzinfo=timezone.utc)


def bucket(identity, seconds, size):
    return (identity, 'wave', 'source', NOW + timedelta(seconds=seconds), size * 1_000_000, 0)


def test_later_bytes_do_not_inherit_an_earlier_deadline():
    alerts, rows = display.evaluate([bucket(1, 7200, 2000), bucket(1, 3700, 10)], NOW, 8)
    assert alerts['at_risk'] == 0
    assert [r['predicted_remaining_seconds'] for r in rows] == [10, 2010]


def test_cumulative_lane_counts_each_wave_once():
    alerts, rows = display.evaluate([bucket(1, -1, 100), bucket(2, 3750, 50), bucket(1, 3800, 80)], NOW, 8)
    assert alerts['at_risk'] == 1
    assert [r['severity'] for r in alerts['waves']] == ['EXPIRED']
    assert rows[1]['cumulative_bytes'] == 50_000_000
    assert rows[2]['cumulative_bytes'] == 130_000_000
    alerts, rows = display.evaluate([bucket(1,-1,100),bucket(2,3640,50)], NOW, 8)
    assert [r['severity'] for r in alerts['waves']] == ['EXPIRED', 'AT_RISK']


def test_small_files_do_not_set_large_file_capacity():
    from sqlalchemy import create_engine
    from app.main import TransferLaneSegment, RuntimeLaneMeasurement
    lane = RuntimeLaneMeasurement.__table__
    segment = TransferLaneSegment.__table__
    with create_engine('sqlite://').begin() as db:
        lane.create(db)
        segment.create(db)
        def ago(seconds):
            return NOW - timedelta(seconds=seconds)
        db.execute(lane.insert(), [dict(observed_at=ago(i*20), aggregate_mbps=rate)
            for i, rate in enumerate([0.55]*5 + [800]*7 + [20000])])
        def delivery(i, size, start, end):
            db.execute(segment.insert().values(id=i, source_id=1, wave_id=1, queue_item_id=i,
                started_at=ago(start), completed_at=ago(end), bytes_transferred=size))
        for i in range(1,41):
            delivery(i, 10000, i+1, i)
        assert 'capacity_mbps' not in display.estimate(db, NOW, 1100, 0)
        delivery(41, 10**10, 260, 95)
        estimate = display.estimate(db, NOW, 1100, 0)
        assert round(estimate['rate_mbps'],3) == 0.495
        assert estimate['capacity_mbps'] == 640
        assert display.estimate(db, NOW, 1100, 500)['capacity_mbps'] == 500
        small = (*bucket(1,3700,1), 1000000, 40)
        large = (*bucket(2,7000,80000), 0, 0)
        rows = display.forecast_rows([large,small],NOW,estimate)
        assert [r['predicted_remaining_seconds'] for r in rows] == [100,1100]
        delivery(42, 10**9, 90, 2)
        assert 'capacity_mbps' not in display.estimate(db, NOW, 1100, 0)


def test_rate_rejects_spikes_stale_points_and_gaps_and_respects_cap():
    samples = [(NOW - timedelta(seconds=i*20), v) for i, v in enumerate([9000, 800, 800, 780, 0])]
    assert display.measured_rate(samples, NOW, 0) == 720
    assert display.measured_rate(samples, NOW, 600) == 600
    assert display.measured_rate(samples, NOW + timedelta(seconds=61), 0) is None
    assert display.measured_rate([samples[0], samples[-1]], NOW, 0) is None
    assert display.measured_rate([(t, 0) for t, _ in samples], NOW, 0) == 0
    assert display.evaluate([bucket(1, 7200, 1)], NOW, 0)[0]['at_risk'] == 1


def test_recovery_needs_two_minutes_of_new_evidence_and_resets_on_gap():
    def step(t, prior, deadline=6000, missing=False):
        now = NOW + timedelta(seconds=t)
        _, rows = display.evaluate([bucket(1, deadline, 50)], now, 8)
        return display.stabilize(rows, dict(rate_mbps=8, sample_at=None if missing else now), prior, now)
    alerts, state = step(0, {}, 3600)
    assert alerts['waves'][0]['severity'] == 'AT_RISK'
    for t in (10, 60, 60, 130, 180):
        alerts, state = step(t, state)
        assert alerts['waves'][0]['severity'] == 'RECOVERING'
    alerts, state = step(185, state, missing=True)
    assert alerts['at_risk'] == 1 and state['alerts']['1'] is None
    for t in (190, 250, 310):
        alerts, state = step(t, state)
        assert alerts['at_risk'] == int(t < 310)
    assert step(311, state, 3500)[0]['at_risk'] == 1


def test_history_is_bounded_and_records_transitions_without_names():
    import json
    prior = {}
    for i in range(70):
        now = NOW + timedelta(seconds=i)
        estimate = dict(sample_at=now, rate_mbps=8, basis='LANE_MEDIAN_90')
        _, buckets = display.evaluate([bucket(1, 3600 if i%2 else 9000, 100)], now, 8)
        _, state = display.stabilize(buckets, estimate, {}, now)
        display.record(prior, state, buckets, estimate, now)
        prior = state
    assert len(prior['history']) == 64
    assert prior['latest']['buckets'][0]['margin_seconds'] == -169
    assert 'source' not in json.dumps(prior['history'])
    assert 'wave_name' not in json.dumps(prior['history'])
