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


def with_shadow(hour, minimum=30):
    from app import express_shadow

    reports = scenario(hour)
    start = comparison.stamp(reports[0]['start'])
    rows = []
    for i in range(120):
        at = start + timedelta(seconds=5*i)
        rows.append(dict(at=at, point=at, state='STABLE' if minimum is None or minimum > 0 else 'AT_RISK',
                         _restore_slack=minimum, reference_file_result='WOULD_FIT',
                         reference_file_margin_seconds=None))
    report = express_shadow.summarize(rows, explain=True)
    report.update(build_revision=reports[0]['build_revision'], boot_id=reports[0]['boot_id'],
                  poll_read_timing=dict(interval_s=5, samples=120, overruns=0))
    return (*reports, report)


def test_compare_actual_shadow_summaries_and_no_deadline():
    baseline = with_shadow(1)
    # The poll edges of a separate shadow file do not bracket the full
    # dispatch interval. Its metrics are not proof of a control state.
    baseline[3]['express_grants'] = dict(start=None, end=None)
    result = comparison.compare(baseline, pressure=with_shadow(2, -5))
    assert result['control_coverage'] == 'NOT_MEASURED'
    assert result['status'] == 'COMPARED' and result['pilot_authorized'] is False
    assert result['minimum_slack_change_seconds'] == {'pressure': -35}
    assert result['scenarios']['pressure']['restore_slack']['nonpositive_polls'] == 120
    assert comparison.compare(baseline, pressure=with_shadow(2, None))[
        'minimum_slack_change_seconds'] == {'pressure': None}


@pytest.mark.parametrize('issue', ['partial', 'interrupted', 'overrun'])
def test_incomplete_shadow_never_yields_a_slack_delta(issue):
    changed = with_shadow(2)
    report = changed[3]
    if issue == 'partial':
        report['diagnostics']['restore_slack'].update(measured_polls=119, unavailable_polls=1)
        report['states'] = dict(STABLE=119, EXPIRED=1)
    elif issue == 'interrupted':
        report['diagnostics']['interrupted_poll_gaps'] = 1
    else:
        report['poll_read_timing']['overruns'] = 1
    result = comparison.compare(with_shadow(1), pressure=changed)
    assert result['gaps'] == ['pressure:INCOMPLETE_RESTORE_SLACK']
    assert result['minimum_slack_change_seconds'] == {'pressure': None}


@pytest.mark.parametrize('path,invalid', [
    ('mode', 'PILOT'), ('boot_id', 'other'), ('build_revision', 'f'*40),
    ('start', '2026-12-25T02:00:06Z'), ('end', '2026-12-25T02:10:00Z'),
    ('poll_read_timing.interval_s', 4), ('poll_read_timing.samples', 1),
    ('poll_read_timing.overruns', 121), ('states', []),
    ('states.STABLE', 119), ('diagnostics.max_poll_gap_seconds', 0),
    ('diagnostics.restore_slack.measured_polls', True),
    ('diagnostics.restore_slack.minimum_seconds', float('nan')),
    ('diagnostics.restore_slack.minimum_at', '2026-12-25T01:01:00Z'),
    ('diagnostics.restore_slack.nonpositive_polls', 1),
])
def test_bad_shadow_cannot_contribute_to_comparison(path, invalid):
    changed = with_shadow(2)
    group = changed[3]
    *keys, field = path.split('.')
    for key in keys:
        group = group[key]
    group[field] = invalid
    with pytest.raises(ValueError):
        comparison.compare(with_shadow(1), pressure=changed)


def test_cli_accepts_four_files_per_scenario_without_disclosing_private_data(tmp_path, capsys):
    args = []
    for hour, flag in enumerate(('--baseline', '--pressure'), 1):
        args.append(flag)
        for index, report in enumerate(with_shadow(hour, 10-hour)):
            path = tmp_path/f'{hour}-{index}.json'
            path.write_text(json.dumps(dict(report, private='not-for-output')))
            args.append(str(path))
    assert comparison.run(args) == 0
    out = capsys.readouterr().out
    assert 'not-for-output' not in out
    assert json.loads(out)['minimum_slack_change_seconds'] == {'pressure': -1}
    assert comparison.run(args[:-1]) == 2
    assert 'every scenario' in capsys.readouterr().err


def test_retained_restore_events_are_global_not_replayed_per_lane():
    base, pressure = scenario(1), scenario(2)
    pressure[1]['restore_events'] = dict(status='COUNTED', records=3, unmatched=0, express_markers=0,
        counts=dict(batch_submissions=2, other_reapprovals=1))
    with pytest.raises(ValueError, match='different restore event coverage'):
        comparison.compare(base, pressure=pressure)
    base[1]['restore_events'] = dict(status='COUNTED', records=1, unmatched=0, express_markers=0,
        counts=dict(deadline_reapprovals=1))
    changes = comparison.compare(base, pressure=pressure)['restore_event_changes']['pressure']
    assert changes['batch_submissions'] == 2 and changes['deadline_reapprovals'] == -1
    assert changes['other_reapprovals'] == 1 and changes['individual_accepted'] == 0
    for invalid in (dict(status='EVENT_LIMIT'), dict(express_markers=1), dict(unmatched=True),
                    dict(records=4), dict(counts={'unrecognized': 3})):
        bad = deepcopy(pressure)
        bad[1]['restore_events'].update(invalid)
        with pytest.raises(ValueError):
            comparison.compare(base, pressure=bad)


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


def test_assisted_receipt_is_a_subset_of_completion_not_an_extra_dispatch():
    pressure = scenario(2)
    delivery = pressure[0]['lanes']
    delivery['EXPRESS'] = dict(delivery['RESTORED'], assisted_files=1, assisted_bytes=599_999_999)
    result = comparison.compare(scenario(1), pressure=pressure)
    observed = result['scenarios']['pressure']
    assert not observed['express_dispatched']
    assert 'assisted_files' not in observed['lanes']['RESTORED']
    lane = observed['lanes']['EXPRESS']
    assert lane['completed_files'] == 2 and lane['completed_mbps'] == 8
    assert lane['assisted_files'] == 1 and lane['assisted_bytes'] == 599_999_999
    assert result['changes_from_baseline']['pressure']['EXPRESS']['assisted_files'] is None


@pytest.mark.parametrize('lane,files,volume', [
    ('RESTORED', 1, 599_999_999), ('EXPRESS', 0, 1), ('EXPRESS', True, 599_999_999),
    ('EXPRESS', 1, 1), ('EXPRESS', 2, 600_000_000), ('EXPRESS', 1, 600_000_001),
    ('EXPRESS', 1, 100_000_000), ('EXPRESS', 1, None), ('EXPRESS', None, 0)])
def test_assisted_counters_must_describe_only_large_express_deliveries(lane, files, volume):
    pressure = scenario(2)
    lanes = pressure[0]['lanes']
    group = lanes[lane] = lanes.pop('RESTORED')
    if files is not None:
        group['assisted_files'] = files
    if volume is not None:
        group['assisted_bytes'] = volume
    with pytest.raises(ValueError):
        comparison.compare(scenario(1), pressure=pressure)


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
