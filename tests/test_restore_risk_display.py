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
