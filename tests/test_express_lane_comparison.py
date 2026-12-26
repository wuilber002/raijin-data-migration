"""Offline comparison uses the three reader contracts, never operator credentials."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json

import pytest

from app import express_lane_comparison as comparison


def scenario(hour, *, size=600_000_000, busy=300, waiting=10):
    start = datetime(2026, 12, 25, hour, tzinfo=timezone.utc)
    end = start + timedelta(minutes=10)
    common = dict(status='OBSERVED', build_revision='a' * 40, boot_id='12345678-1234-1234-1234-123456789abc',
                  pilot_authorized=False, excluded={})
    window = dict(common, start=start.isoformat(), end=end.isoformat(), captured_at=end.isoformat())
    deliveries = dict(window, measurement='LOCAL_DELIVERY_COMPLETIONS', lanes={'RESTORED': dict(
        files=2, bytes=size, completed_mbps=size*8/600/1e6, small_files=1, redispatched_files=1,
        multiple_credit_files=0, missing_credit_files=0, wait_samples=2, min_wait_s=1, p95_wait_s=5, max_wait_s=5)})
    dispatches = dict(window, measurement='LOCAL_DISPATCH_INTERVALS', lanes={'RESTORED': dict(
        dispatches=3, first_dispatches=2, redispatches=1, wait_samples=2, p95_wait_s=8, max_wait_s=8,
        retry_returns=1, checkpoint_holds=0, open_segments=0, unreliable_segments=0,
        busy_seconds=busy, mean_busy_workers=busy/600)})
    backlog = dict(common, measurement='LOCAL_FIRST_DISPATCH_BACKLOG', wave_id=None,
        captured_at=(start+timedelta(minutes=5)).isoformat(), previously_dispatched=3, pending_files=waiting+2,
        lanes={'RESTORED': {'WAITING': dict(files=waiting, bytes=100, max_age_s=120, max_due_s=90, p95_due_s=70),
                            'DRAINING': dict(files=2, bytes=30, max_age_s=200, max_due_s=None, p95_due_s=None)}})
    return deepcopy(deliveries), deepcopy(dispatches), deepcopy(backlog)


def test_compare_backlog_and_first_dispatch_not_receipt_wait():
    baseline = scenario(1)
    pressure = scenario(2, size=300_000_000, busy=600, waiting=15)
    result = comparison.compare(baseline, pressure=pressure)
    assert not result['pilot_authorized'] and result['status'] == 'COMPARED'
    assert 'pilot' not in result['scenarios']
    delta = result['changes_from_baseline']['pressure']['RESTORED']
    assert delta['completed_mbps'] == -4 and delta['mean_busy_workers'] == .5
    assert delta['waiting_files'] == 5
    restored = result['scenarios']['pressure']['lanes']['RESTORED']
    assert restored['first_dispatch_p95_s'] == 8
    assert restored['waiting_due_p95_s'] == 70
    assert restored['waiting_files'] == 15 and restored['other_pending_files'] == 2
    assert restored['small_files'] == 1 and restored['large_files'] == 1
    assert restored['retry_returns'] == 1


def test_pilot_label_is_not_proof_of_express_dispatch():
    result = comparison.compare(scenario(1), pilot=scenario(2))
    assert result['status'] == 'INCOMPLETE' and not result['scenarios']['pilot']['express_dispatched']
    assert result['gaps'] == ['pilot:NO_EXPRESS_DISPATCH']


def test_all_three_scenarios_keep_separate_denominators_and_backlog_expiry():
    pilot = scenario(2)
    for report in pilot:
        report['lanes']['EXPRESS'] = deepcopy(report['lanes']['RESTORED'])
    pilot[2]['pending_files'] *= 2
    pressure = scenario(3)
    pending = pressure[2]['lanes']['RESTORED']
    pending['EXPIRED'] = pending.pop('DRAINING')
    result = comparison.compare(scenario(1), pilot=pilot, pressure=pressure)
    assert result['status'] == 'COMPARED' and result['gaps'] == []
    assert result['scenarios']['pilot']['express_dispatched']
    assert 'pilot:NO_EXPRESS_DISPATCH' not in result['gaps']
    assert result['changes_from_baseline']['pressure']['RESTORED']['expired_pending_files'] == 2
    assert result['changes_from_baseline']['pilot']['EXPRESS']['completed_mbps'] is None
    assert result['changes_from_baseline']['pilot']['RESTORED']['completed_mbps'] == 0
    assert result['scenarios']['pilot']['backlog_offset_s'] == 300


def test_pressure_without_starts_does_not_invent_wait_or_throughput():
    pressure = scenario(2)
    pressure[0].update(status='EMPTY', lanes={})
    pressure[1]['lanes']['RESTORED'].update(dispatches=1, first_dispatches=0, wait_samples=0,
                                           p95_wait_s=None, max_wait_s=None)
    pilot = scenario(3)
    for capture in pilot:
        capture['lanes']['EXPRESS'] = capture['lanes'].pop('RESTORED')
    result = comparison.compare(scenario(1), pressure=pressure, pilot=pilot)
    assert result['status'] == 'INCOMPLETE'
    assert 'pilot:NO_COMMON_DELIVERY_LANE' in result['gaps']
    assert result['scenarios']['pressure']['waiting_without_first_dispatch'] == ['RESTORED']
    delta = result['changes_from_baseline']['pressure']['RESTORED']
    assert delta['completed_mbps'] is None and delta['first_dispatch_p95_s'] is None
    assert result['changes_from_baseline']['pilot']['EXPRESS']['completed_mbps'] is None
    assert result['scenarios']['pilot']['lanes']['EXPRESS']['completed_mbps'] == 8


@pytest.mark.parametrize('index,key,value', [
    (0, 'status', 'PARTIAL'), (1, 'status', 'SEGMENT_LIMIT'), (2, 'status', 'OBJECT_LIMIT'),
    (0, 'measurement', 'LOCAL_DISPATCH_INTERVALS'), (1, 'boot_id', None),
    (0, 'build_revision', 'c'*40), (2, 'wave_id', 8), (2, 'pending_files', 1),
    (2, 'captured_at', '2026-12-25T02:10:00Z'), (1, 'end', '2026-12-25T02:09:00Z'),
    (0, 'captured_at', '2026-12-25T02:09:59Z'), (0, 'pilot_authorized', True),
    (0, 'excluded', {'CONFLICTING_P0': 1}),
])
def test_mismatched_reports_cannot_produce_a_delta(index, key, value):
    changed = scenario(2)
    changed[index][key] = value
    with pytest.raises(ValueError):
        comparison.compare(scenario(1), pressure=changed)


def test_different_runtime_overlap_and_contaminated_baseline():
    baseline = scenario(1)
    changed = scenario(2)
    for report in changed:
        report['build_revision'] = 'f'*40
    with pytest.raises(ValueError):
        comparison.compare(baseline, pressure=changed)
    with pytest.raises(ValueError):
        comparison.compare(baseline, pressure=scenario(1))
    with pytest.raises(ValueError):
        comparison.compare(baseline, pressure=scenario(2), pilot=scenario(2))
    baseline[1]['lanes']['EXPRESS'] = baseline[1]['lanes'].pop('RESTORED')
    with pytest.raises(ValueError):
        comparison.compare(baseline, pressure=scenario(2))


@pytest.mark.parametrize('index,field,value', [
    (0, 'completed_mbps', 4), (0, 'small_files', 3), (0, 'bytes', True),
    (1, 'mean_busy_workers', 99), (1, 'retry_returns', -1), (1, 'open_segments', 1),
    (1, 'p95_wait_s', float('nan')), (1, 'redispatches', 0), (1, 'wait_samples', 1),
])
def test_contradictory_metrics_are_rejected(index, field, value):
    changed = scenario(2)
    changed[index]['lanes']['RESTORED'][field] = value
    with pytest.raises(ValueError):
        comparison.compare(scenario(1), pressure=changed)


def test_cli_reads_only_bounded_json_and_redacts_errors(tmp_path, capsys):
    args = []
    for hour, flag in enumerate(('--baseline', '--pressure'), 1):
        args.append(flag)
        for index, report in enumerate(scenario(hour)):
            path = tmp_path/f'{hour}-{index}.json'
            path.write_text(json.dumps(report))
            args.append(str(path))
    assert comparison.run(args) == 0
    assert json.loads(capsys.readouterr().out)['status'] == 'COMPARED'
    for bad in ['{"private-key":1,"private-key":2}', 'private-key' * 10000]:
        path.write_text(bad)
        assert comparison.run(args) == 2
        error = capsys.readouterr()
        assert 'pressure' in error.err and 'private-key' not in error.err and not error.out
