from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace

import pytest

from app import restore_slack as slack

NOW = datetime(2026, 12, 23, tzinfo=timezone.utc)


@pytest.mark.parametrize('cap,active_rate,expected', [
    (0, None, 47.664), (40, None, 36), (40, 30, 27),
])
def test_observed_rate_explains_the_limiting_input_without_changing_budget(cap, active_rate, expected):
    from app.express_sample_contract import limiting_rate_inputs

    rates = [869.81, 728.55, 52.96]
    samples = [SimpleNamespace(observed_at=NOW-timedelta(seconds=20*i), aggregate_mbps=rate)
               for i, rate in enumerate(rates)]
    forecast = dict(waves=[], total_remaining_bytes=0, rate_mbps=active_rate,
                    basis='ACTIVE_AGGREGATE_SNAPSHOT' if active_rate is not None else 'MEASURED')
    observed = slack.observe(forecast, samples, NOW, limit_mbps=cap)
    assert observed['conservative_mbps'] == pytest.approx(expected)
    inputs = limiting_rate_inputs(observed['rate_inputs'], observed['conservative_mbps'])
    assert inputs == dict(lane_samples_mbps=rates, bandwidth_cap_mbps=cap or None,
                          active_forecast_mbps=active_rate)
    assert limiting_rate_inputs(inputs, expected + 1) is None


def test_paired_cadence_profiles_low_rates_without_bridging_missing_or_idle_samples():
    from app.express_calibration import cadence

    values = [(100, 500, 5), (80, 1, 6), (60, 2, 7), (40, 1, None),
              (20, 1, 0), (0, 1, 8)]
    start = NOW - timedelta(seconds=101)
    rows = [dict(observed_at=(NOW-timedelta(seconds=age)).isoformat(),
                 aggregate_mbps=rate, active_workers=workers) for age, rate, workers in reversed(values)]
    report = cadence(dict(available=True, rows=rows, coverage=dict(more=False)), NOW.isoformat(),
                     within=(start.isoformat(), NOW.isoformat()))
    assert report['throughput_profile'] == dict(
        min_mbps=1, median_mbps=1, max_mbps=500, samples_with_worker_count=5,
        low_rate_threshold_mbps=2, low_rate_samples_with_active_workers=3,
        longest_sampled_low_rate_with_active_workers_s=20)


def test_offline_cadence_distinguishes_gaps_duplicates_and_missing_samples():
    from app.express_calibration import cadence
    assert not cadence({}, None)['available']
    def measure(seconds):
        rows = [dict(observed_at=(NOW-timedelta(seconds=s)).isoformat(), aggregate_mbps=100)
                for s in seconds]
        return cadence(dict(available=True, rows=rows, coverage=dict(more=False)), NOW.isoformat())
    report = measure([30, 50, 70, 90, 120, 140, 160])
    assert report['eligible_pairs_upper_bound'] == 3 and report['possible_pairs'] == 4
    assert report['gaps_at_least_ttl'] == 1 and report['gap_p95_s'] == 30
    assert not report['fresh_at_capture']
    assert measure([0, 20, 20, 40])['eligible_pairs_upper_bound'] == 0
    assert measure([0, 20, 81, 101])['eligible_pairs_upper_bound'] == 0
    assert measure([0])['gap_p95_s'] is None
    with pytest.raises(ValueError):
        measure([30, 10])


def test_offline_cadence_only_counts_samples_in_observer_window():
    from app.express_calibration import cadence
    def at(seconds_before_capture):
        return (NOW - timedelta(seconds=seconds_before_capture)).isoformat()
    evidence = dict(available=True, coverage=dict(more=True), rows=[
        dict(observed_at=at(age), aggregate_mbps=100) for age in (0, 10, 30, 50, 70, 130)])
    report = cadence(evidence, at(0), within=(at(70), at(10)))
    assert report['samples'] == 3 and report['gap_p95_s'] == 20
    assert report['possible_pairs'] == report['eligible_pairs_upper_bound'] == 0
    assert report['retention_reaches_window_start'] and report['fresh_at_window_end']
    assert report['first_sample_delay_s'] == report['longest_unobserved_interval_s'] == 20
    tail = cadence(evidence, at(0), within=(at(110), at(75)))
    assert tail['reason'] == 'NO_MEASUREMENTS_IN_WINDOW'
    tail = cadence(evidence, at(0), within=(at(140), at(80)))
    assert tail['first_sample_delay_s'] == 10
    assert tail['longest_unobserved_interval_s'] == 50
    assert 'fresh_at_capture' not in report
    assert not cadence(evidence, at(0), within=(at(140), at(10)))['retention_reaches_window_start']
    missing = cadence(evidence, at(0), within=(at(120), at(110)))
    assert missing['reason'] == 'NO_MEASUREMENTS_IN_WINDOW'
    assert missing['retention_reaches_window_start']
    with pytest.raises(ValueError, match='observation window'):
        cadence(evidence, at(0), within=(at(70), at(-10)))


def sample(seconds, rate=80):
    return SimpleNamespace(observed_at=NOW-timedelta(seconds=seconds), aggregate_mbps=rate)


def forecast(*rows):
    waves = [dict(expires_at=NOW+timedelta(seconds=slack.MARGIN+delay), remaining_bytes=size)
             for delay, size in rows]
    return dict(basis='UNCAPPED_COLD_START_ESTIMATE', waves=waves,
                total_remaining_bytes=sum(size for _, size in rows))


def test_interrupted_receipts_require_bounded_and_consistent_evidence():
    from app import restore_submission_state as store

    def row(families, **overrides):
        data = dict(wave_id=1, receipt_wave=1, protocol=store.VERSION,
                    progress=json.dumps(dict(phase='SUBMIT', families=families)))
        return SimpleNamespace(**{**data, **overrides})

    uncertain = slack.interrupted_restore_uncertain
    untouched = dict(phase='MANIFEST_READY', issue_started=False, applied_cursor=0)
    safe = row({'GLACIER': untouched})
    assert not uncertain([safe] * slack.MAX_INTERRUPTED)
    assert uncertain([safe] * (slack.MAX_INTERRUPTED + 1))
    assert not uncertain([row({'INTELLIGENT_TIERING': dict(phase='AWS_ACCEPTED')})])
    assert not uncertain([row({'GLACIER': dict(phase='PREPARED', applied_cursor=0)})])
    assert uncertain([row({'GLACIER': dict(untouched, accepted_at='unexpected')})])
    assert uncertain([row({'GLACIER': dict(untouched, issue_started=0)})])
    assert uncertain([row({'GLACIER': dict(untouched, applied_cursor=1)})])
    assert uncertain([row({'GLACIER': dict(untouched, applied_cursor=False)})])
    assert uncertain([row({})])
    assert uncertain([row({}, progress='{"families":{}}')])
    assert not uncertain([row({}, progress='{"phase":"DIRECT","families":{}}')])
    assert uncertain([row({'GLACIER': dict(phase='APPLIED'), 'INTELLIGENT_TIERING': untouched})])
    assert uncertain([row({}, receipt_wave=2)])
    assert uncertain([row({}, protocol=store.VERSION+1)])
    assert uncertain([row({}, progress='{')])
    assert uncertain([row({}, progress=' ' * store.MAX_JSON + safe.progress)])


def test_every_restore_deadline_must_reconcile_before_spending_slack():
    data = forecast((10, 45_000_000), (25, 27_000_000))
    samples = [sample(0), sample(20), sample(40)]
    pending = [(data['waves'][1]['expires_at'], 9_000_000)]
    point = dict(slack.observe(data, samples, NOW, pending=pending, occupied_bytes=9_000_000),
                 healthy_samples=2)
    first, last = point['windows']
    assert [first['slack_seconds'], last['slack_seconds']] == [4, 15]
    assert slack.simulate(point, 1, NOW) == 'WOULD_FIT'
    assert slack.simulate(point, 36_000_000, NOW) == 'INSUFFICIENT_SLACK'
    restored_only = dict(slack.observe(data, samples, NOW), healthy_samples=2)
    assert slack.simulate(restored_only, 1, NOW) == 'WOULD_FIT'
    restored_only['windows'].pop()
    assert slack.simulate(restored_only, 1, NOW) == 'UNKNOWN_BUDGET'
    for change in (dict(margin_seconds=0), dict(occupancy={}), dict(occupancy=dict(additional_bytes=0)),
                   dict(pending_restore_bytes=0), dict(restored_bytes=None), dict(windows=[first]),
                   dict(windows=[last, first]),
                   dict(minimum_slack_seconds=8, windows=[dict(first, slack_seconds=8), last]),
                   dict(windows=[], minimum_slack_seconds=None, pending_restore_bytes=0)):
        assert slack.simulate(dict(point, **change), 1, NOW) == 'UNKNOWN_BUDGET'
    for invalid in (dict(slack_seconds=16), dict(expires_at=None), dict(expires_at='bad'),
                    dict(remaining_bytes=-1), dict(cumulative_bytes=81_000_001),
                    dict(cumulative_bytes=True), dict(pending_restore_bytes=45_000_000)):
        assert slack.simulate(dict(point, windows=[first, dict(last, **invalid)]), 1, NOW) == 'UNKNOWN_BUDGET'


def test_later_deadline_exposes_cumulative_shortfall():
    data = forecast((12, 45_000_000), (10, 72_000_000), (12, 9_000_000))
    result = slack.observe(data, [sample(0), sample(20), sample(40)], NOW)
    assert [x['slack_seconds'] for x in result['windows']] == [2, -2]
    assert result['minimum_slack_seconds'] == -2
    assert result['free_mbps'] == 0 and result['reason'] == 'AT_RISK'
    assert slack.risk_window_valid(result)
    assert not slack.observed_window_valid(result)
    assert not slack.risk_window_valid(dict(result, pending_uncertainty='MISSING_REQUEST_TIME'))
    assert not slack.risk_window_valid(dict(result, windows=result['windows'][1:]))
    assert not slack.risk_window_valid(dict(result, restored_bytes=result['restored_bytes'] + 1))
    assert slack.simulate(result, 1, NOW) == 'AT_RISK'


@pytest.mark.parametrize('samples, reason', [
    ([], 'MISSING_SAMPLES'),
    ([sample(30), sample(50), sample(70)], 'STALE_SAMPLES'),
    ([sample(-1), sample(20), sample(40)], 'STALE_SAMPLES'),
    ([sample(0), sample(20, 0), sample(40)], 'NO_MEASURED_CAPACITY'),
])
def test_unknown_capacity_is_not_free(samples, reason):
    result = slack.observe(forecast(), samples, NOW)
    assert result['reason'] == reason and result['free_mbps'] == 0


def test_pending_and_observed_share_deadline_and_capacity():
    data = forecast((10, 45_000_000))
    samples = [sample(0), sample(20), sample(40)]
    deadline = data['waves'][0]['expires_at']
    result = slack.observe(data, samples, NOW, pending=[(deadline, 46_000_000)])
    assert len(result['windows']) == 1
    assert result['windows'][0]['cumulative_bytes'] == 91_000_000
    assert result['reason'] == 'AT_RISK' and result['free_mbps'] == 0
    unknown = slack.observe(data, samples, NOW, pending=None)
    assert unknown['reason'] == 'PENDING_RESTORE_UNCERTAIN' and unknown['free_mbps'] == 0


def test_critical_wave_attribution_reconciles_cumulative_bytes_without_occupancy():
    data = forecast(*([(12, 1_000_000)] * 12), (3600, 100))
    for identity, wave in enumerate(data['waves'], start=1):
        wave['wave_id'] = identity
    deadline = data['waves'][0]['expires_at']
    pending = [(deadline, 2_000_000, 12), (deadline, 100, 101),
               (deadline + timedelta(hours=1), 17, 14)]
    budget = slack.observe(data, [sample(0), sample(20), sample(40)], NOW,
                           pending=pending, occupied_bytes=100_000_000)
    assert budget['reason'] == 'AT_RISK'
    result = slack.attribute_critical_window(budget, data, pending)
    assert result['wave_count'] == 13 and result['other_bytes'] == 2_000_100
    assert result['waves'][0] == dict(wave_id=12, restored_bytes=1_000_000, pending_bytes=2_000_000)
    assert [item['wave_id'] for item in result['waves'][1:]] == list(range(1, 10))
    assert slack.critical_wave_breakdown(dict(result, other_bytes=0), 14_000_100) is None
    assert slack.critical_wave_breakdown(result, 14_000_100) == result


def test_next_50gb_cost_age_and_recovery_after_pressure():
    data = forecast((510, 500_000_000))
    size = 50_000_000_000
    def tick(offset, previous=None, occupied=0):
        samples = [sample(second-offset, 900) for second in (0, 15, 30)]
        result = slack.observe(data, samples, NOW+timedelta(seconds=offset), occupied_bytes=occupied)
        return slack.stabilize(result, previous)
    initial = tick(-15)
    duplicate = tick(-15, initial)
    assert slack.simulate(duplicate, size, NOW) == 'RECOVERING'
    ready = tick(0, duplicate)
    assert slack.simulate(ready, size, NOW) == 'WOULD_FIT'
    margin = slack.remaining_file_slack(ready, size, NOW)
    assert margin == 11
    assert slack.remaining_file_slack(ready, size, NOW+timedelta(seconds=11)) == pytest.approx(margin-11)
    assert slack.remaining_file_slack(ready, size, NOW+timedelta(seconds=12)) == -1
    assert slack.simulate(ready, size, NOW+timedelta(seconds=11)) == 'INSUFFICIENT_SLACK'
    for invalid in (float('nan'), float('inf'), 0, -1, True):
        assert slack.simulate(dict(ready, conservative_mbps=invalid), size, NOW) == 'UNKNOWN_BUDGET'
    for invalid in (float('nan'), float('inf'), True):
        assert slack.simulate(dict(ready, minimum_slack_seconds=invalid), size, NOW) == 'UNKNOWN_BUDGET'
    assert slack.simulate(ready, size, NOW+slack.TTL) == 'STALE_BUDGET'
    assert slack.simulate(tick(0, ready, 2_000_000_000), size, NOW) == 'INSUFFICIENT_SLACK'
    risk = tick(0, ready, 60_000_000_000)
    assert slack.simulate(risk, size, NOW) == 'AT_RISK'
    assert slack.simulate(tick(0, risk), size, NOW) == 'RECOVERING'
    assert slack.simulate(tick(0, ready, None), size, NOW) == 'OCCUPANCY_UNCERTAIN'


@pytest.mark.parametrize('change', [
    dict(valid_until=NOW + timedelta(seconds=25)),
    dict(observed_at=NOW - timedelta(seconds=21)),
    dict(healthy_samples=99),
    dict(healthy_samples=True),
    dict(conservative_mbps=0),
    dict(minimum_slack_seconds=-1, windows=[dict(slack_seconds=-1)]),
])
def test_invalid_history_cannot_supply_a_recovery_measurement(change):
    def measure(age, previous=None):
        samples = [sample(age + offset, 900) for offset in (0, 10, 20)]
        budget = slack.observe(forecast(), samples, NOW-timedelta(seconds=age), limit_mbps=900)
        return slack.stabilize(budget, previous)

    previous = dict(measure(20), **change)
    first = measure(10, previous)
    assert first['healthy_samples'] == 1
    duplicate = measure(10, first)
    assert slack.simulate(duplicate, 50_000_000_000, NOW) == 'RECOVERING'
    assert slack.simulate(measure(0, duplicate), 50_000_000_000, NOW) == 'WOULD_FIT'


def test_recovery_requires_two_measurements_strictly_after_failure():
    def publish(offset, previous=None, *, measured=None):
        at = NOW + timedelta(seconds=offset)
        sample_at = at if measured is None else NOW + timedelta(seconds=measured)
        return slack.stabilize(dict(reason='OBSERVED', schema=3, mode='OBSERVE', observed_at=at,
                                    conservative_mbps=810, minimum_slack_seconds=None, windows=[],
                                    occupancy=dict(additional_bytes=0), pending_restore_bytes=0, restored_bytes=0,
                                    valid_until=sample_at+slack.TTL, sample_at=sample_at),
                               previous, failed_at=NOW)

    assert publish(1, measured=-1)['healthy_samples'] == 0
    at_failure = publish(2, measured=0)
    assert at_failure['healthy_samples'] == 0
    assert publish(3, dict(at_failure, healthy_samples=2))['healthy_samples'] == 1
    first = publish(4, at_failure)
    duplicate = publish(5, first, measured=4)
    assert first['healthy_samples'] == duplicate['healthy_samples'] == 1
    assert publish(6, duplicate)['healthy_samples'] == 2


@pytest.mark.parametrize('advance', [False, True])
def test_corrected_overlap_requires_new_confirmation(advance):
    first = NOW - timedelta(seconds=20)
    def evidence(at, basis, previous=None):
        return slack.stabilize(dict(reason='OBSERVED', schema=3, mode='OBSERVE', observed_at=at,
                                    conservative_mbps=min(row[2] for row in basis) * slack.RATE_SAFETY_FACTOR,
                                    minimum_slack_seconds=None, windows=[], occupancy=dict(additional_bytes=0),
                                    pending_restore_bytes=0, restored_bytes=0,
                                    valid_until=at+slack.TTL, sample_at=at, sample_basis=basis), previous)

    old = [[3, first.isoformat(), 900], [2, 'older', 900], [1, 'oldest', 900]]
    current = [[4, NOW.isoformat(), 900], *old[:2]]
    confirmed = evidence(NOW, current, evidence(first, old))
    assert confirmed['healthy_samples'] == 2
    corrected = [row[:] for row in current]
    corrected[1][2] = 800
    at = NOW + timedelta(seconds=5) if advance else NOW
    if advance:
        corrected = [[5, at.isoformat(), 900], *corrected[:2]]
    held = evidence(at, corrected, confirmed)
    assert held['healthy_samples'] == 1
    assert evidence(at, corrected, held)['healthy_samples'] == 1
    following = at + timedelta(seconds=5)
    assert evidence(following, [[6, following.isoformat(), 900], *corrected[:2]], held)['healthy_samples'] == 2


def test_rate_must_reconcile_with_samples_cap_and_active_forecast():
    samples = [sample(i * 10, 900 + i) for i in range(3)]
    data = dict(forecast(), basis='ACTIVE_AGGREGATE_SNAPSHOT', rate_mbps=500)
    observed = slack.observe(data, samples, NOW, limit_mbps=800)
    basis = [[i, row.observed_at.isoformat(), row.aggregate_mbps] for i, row in enumerate(samples, 1)]
    budget = dict(observed, sample_basis=basis, bandwidth_limit_mbps=800, healthy_samples=2)
    assert budget['conservative_mbps'] == 450
    assert slack.simulate(budget, 1, NOW) == 'WOULD_FIT'
    for change in (dict(conservative_mbps=451), dict(bandwidth_limit_mbps=801),
                   dict(sample_basis=basis[::-1]), dict(sample_basis=[basis[0]]),
                   dict(rate_inputs=None), dict(rate_inputs=dict(budget['rate_inputs'], active_forecast_mbps=499))):
        assert slack.simulate(dict(budget, **change), 1, NOW) == 'UNKNOWN_BUDGET'
    budget.pop('rate_inputs')
    assert slack.simulate(budget, 1, NOW) == 'WOULD_FIT'
    for cap, rate in ((800, 721), (0, 811), (10**400, 450), (0, 10**400)):
        assert slack.simulate(dict(budget, bandwidth_limit_mbps=cap, conservative_mbps=rate), 1, NOW) == 'UNKNOWN_BUDGET'


def test_rate_drop_cap_and_validity():
    data = forecast((10, 45_000_000))
    samples = [sample(5), sample(25), sample(45)]
    result = slack.observe(data, samples, NOW)
    assert result['free_mbps'] == result['protected_mbps'] == 36
    assert result['valid_until'] == NOW + timedelta(seconds=25)
    assert slack.observe(data, samples, NOW, limit_mbps=30)['free_mbps'] == 0
    samples[0] = sample(5, 20)
    assert slack.observe(data, samples, NOW)['reason'] == 'AT_RISK'
