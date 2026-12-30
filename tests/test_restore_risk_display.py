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
    alerts, _ = display.evaluate([bucket(1, -1, 100), bucket(2, 3750, 50), bucket(1, 3800, 80)], NOW, 8)
    assert alerts['at_risk'] == 2
    assert [r['severity'] for r in alerts['waves']] == ['EXPIRED', 'AT_RISK']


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
