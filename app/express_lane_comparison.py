"""Compare local delivery, dispatch and backlog evidence offline. Never authorize a pilot."""
import argparse
from datetime import timedelta
import json
from math import isclose, isfinite
import re
import sys
from zipfile import BadZipFile, ZipFile
from zlib import error as CompressionError

from app.express_calibration import stamp
from app.express_sample_contract import MAX_RESTORE_EVENTS, grant_snapshot, previous_dispatch_hold, unique_fields
from app.raiju_multipart import DIRECT_SHA_LIMIT


LANES = ('ORDINARY', 'RESTORED', 'EXPRESS')
MAX_INPUT = 65536
CAPTURE_FORMAT = 'EXPRESS_SCENARIO_V1'
CAPTURE_POLLS = 121
CAPTURE_INTERVAL = 5
TYPES = ('LOCAL_DELIVERY_COMPLETIONS', 'LOCAL_DISPATCH_INTERVALS', 'LOCAL_FIRST_DISPATCH_BACKLOG')
RESTORE_COUNTERS = ('batch_submissions', 'deadline_reapprovals', 'other_reapprovals',
                    'individual_accepted', 'individual_in_progress', 'individual_rejected',
                    'other_individual_results')
BACKLOG_REASONS = {'WAITING', 'LEASED', 'EXPIRED', 'REAPPROVAL_REQUIRED', 'MAINTENANCE_HOLD',
                   'ARCHIVED', 'PAUSED', 'DRAINING', 'RETRY_SCHEDULED', 'NOT_YET_AVAILABLE',
                   'NOT_READY', 'PILOT_HELD', 'OUTSIDE_DISPATCH_WINDOW'}


class IncompatibleEvidence(ValueError):
    """Only fixed diagnostic labels may be copied into CLI errors."""


def _require(condition, message='inconsistent metrics'):
    if not condition:
        raise IncompatibleEvidence(message)


def _number(value):
    _require(type(value) in (float, int) and isfinite(value) and value >= 0)
    return value


def _count(value):
    _require(type(value) is int and 0 <= value < 2**80)
    return value


def _wait(group):
    samples = _count(group['wait_samples'])
    if samples:
        _require(_number(group['p95_wait_s']) <= _number(group['max_wait_s']))
    else:
        _require(group['p95_wait_s'] is None and group['max_wait_s'] is None)
    return samples


def _delivery(group, seconds, lane):
    files = _count(group['files'])
    small = _count(group['small_files'])
    _require(files > 0 and files == _wait(group) and small <= files)
    _require(_count(group['multiple_credit_files']) == _count(group['missing_credit_files']) == 0)
    _require(_count(group['redispatched_files']) <= files)
    _require(_number(group['min_wait_s']) <= group['p95_wait_s'])
    size = _count(group['bytes'])
    _require(size >= (files-small)*(DIRECT_SHA_LIMIT+1) and (small < files or size <= small*DIRECT_SHA_LIMIT))
    rate = size * 8 / seconds / 1e6
    _require(isclose(rate, _number(group['completed_mbps'])))
    result = dict(completed_mbps=rate, completed_files=files, completed_bytes=size,
                  small_files=small, large_files=files-small)
    # Older captures did not measure assisted settlement. Do not invent
    # zeroes or subtract assisted bytes twice from completion throughput.
    if 'assisted_files' in group or 'assisted_bytes' in group:
        assisted = _count(group['assisted_files'])
        volume = _count(group['assisted_bytes'])
        _require((lane == 'EXPRESS' or not assisted) and assisted <= files-small)
        _require(bool(assisted) == bool(volume) and volume >= assisted*(DIRECT_SHA_LIMIT+1))
        other_large = files-small-assisted
        _require(size-volume >= other_large*(DIRECT_SHA_LIMIT+1)
                 and (other_large or size-volume <= small*DIRECT_SHA_LIMIT))
        result.update(assisted_files=assisted, assisted_bytes=volume)
    return result


def _dispatch(group, seconds):
    first = _count(group['first_dispatches'])
    repeats = _count(group['redispatches'])
    _require(first == _wait(group) and first + repeats == _count(group['dispatches']))
    _require(_count(group['open_segments']) == _count(group['unreliable_segments']) == 0)
    busy = _number(group['busy_seconds']) / seconds
    _require(isclose(busy, _number(group['mean_busy_workers'])))
    return dict(dispatches=first + repeats, first_dispatches=first, redispatches=repeats, mean_busy_workers=busy,
                first_dispatch_p95_s=group['p95_wait_s'], first_dispatch_max_s=group['max_wait_s'],
                retry_returns=_count(group['retry_returns']), checkpoint_holds=_count(group['checkpoint_holds']))


def _pending(groups, lane):
    _require(isinstance(groups, dict) and groups and set(groups) <= BACKLOG_REASONS)
    _require(lane == 'EXPRESS' or not {'PILOT_HELD', 'OUTSIDE_DISPATCH_WINDOW'}.intersection(groups))
    total = 0
    for reason, group in groups.items():
        _require(_count(group['files']) > 0)
        total += group['files']
        _count(group['bytes'])
        age = _number(group['max_age_s'])
        if reason == 'WAITING':
            _require(_number(group['p95_due_s']) <= _number(group['max_due_s']) <= age)
        else:
            _require(group['p95_due_s'] is None and group['max_due_s'] is None)
    waiting = groups.get('WAITING', {})
    metrics = dict(waiting_files=waiting.get('files', 0), waiting_bytes=waiting.get('bytes', 0),
                   expired_pending_files=groups.get('EXPIRED', {}).get('files', 0),
                   other_pending_files=total-waiting.get('files', 0),
                   waiting_due_p95_s=waiting.get('p95_due_s'), waiting_due_max_s=waiting.get('max_due_s'))
    if lane == 'EXPRESS':
        metrics['outside_dispatch_window_files'] = groups.get('OUTSIDE_DISPATCH_WINDOW', {}).get('files', 0)
    return metrics


def _restore_evidence(report, identity, start, end):
    """Compare sampled minima, not simulated per-file margins or expiry events."""
    _require(report['mode'] == 'OBSERVE_ONLY' and
             (report['build_revision'], report['boot_id']) == identity, 'different shadow reader')
    timing = report['poll_read_timing']
    interval = _count(timing['interval_s'])
    polls = _count(report['polls'])
    _require(2 <= interval <= 60 and 2 <= polls <= 720 and _count(timing['samples']) == polls)
    first, last = stamp(report['start']), stamp(report['end'])
    _require(start <= first < last < end and (first-start).total_seconds() <= interval
             and (end-last).total_seconds() <= interval, 'shadow does not cover this window')
    states = report['states']
    _require(isinstance(states, dict) and sum(_count(count) for count in states.values()) == polls)
    diagnostics = report['diagnostics']
    observed = diagnostics['restore_slack']
    measured, absent, missing, nonpositive = (_count(observed[key]) for key in (
        'measured_polls', 'no_deadline_polls', 'unavailable_polls', 'nonpositive_polls'))
    healthy = _count(states.get('STABLE', 0)) + _count(states.get('RECOVERING', 0))
    risk = _count(states.get('AT_RISK', 0))
    _require(measured + absent + missing == polls and absent <= healthy
             and measured + absent <= healthy + risk and measured - nonpositive + absent <= healthy
             and nonpositive <= measured)
    value, at = observed['minimum_seconds'], observed['minimum_at']
    if measured:
        _require(type(value) in (int, float) and isfinite(value) and (value <= 0) == bool(nonpositive)
                 and first <= stamp(at) <= last)
    else:
        _require(value is None and at is None)
    gap = _number(diagnostics['max_poll_gap_seconds'])
    span = (last - first).total_seconds()
    _require(0 < gap <= span and span <= (polls-1)*gap + 1e-6, 'inconsistent poll coverage')
    breaks = _count(diagnostics['interrupted_poll_gaps'])
    overruns = _count(timing['overruns'])
    _require(breaks < polls and overruns <= polls)
    interrupted = (breaks > 0 or gap > 2*interval or abs(span - (polls-1)*interval) > 1 or overruns > 0)
    return dict(interval_s=interval, measured_polls=measured, unavailable_polls=missing,
                no_deadline_polls=absent, nonpositive_polls=nonpositive,
                minimum_seconds=value, minimum_at=stamp(at).isoformat() if measured else None,
                interrupted=interrupted)


def reader_identity(revision, boot):
    _require(re.fullmatch('[0-9a-f]{40}', revision)
             and re.fullmatch('[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', boot), 'missing reader identity')
    return revision, boot


def control_coverage(observer, start, end):
    """Check the two shadow samples and the outer edges of the history interval."""
    coverage = observer.get('scenario_controls')
    if coverage is None:
        return dict(state='UNCONFIRMED', gaps=['CONTROL_UNCONFIRMED'])
    _require(isinstance(coverage, dict) and set(coverage) == {'before', 'after', 'before_at', 'after_at'})
    before, after = coverage['before'], coverage['after']
    grants = observer['express_grants']
    pilot, preparation = observer['express_pilot_switch'], observer['express_preparation_switch']
    for pair in (grants, pilot, preparation):
        _require(isinstance(pair, dict) and set(pair) == {'start', 'end'})
    _require(all(type(flag) is bool for switch in (pilot, preparation) for flag in switch.values()))
    for point in (before, after):
        if point is not None:
            _require(isinstance(point, dict) and set(point) == {'grants', 'active_dispatch_revision'})
            active = point['active_dispatch_revision']
            _require(active is None or 0 < _count(active) < 2**63)
    samples = [grant_snapshot(edge and edge['grants']) for edge in (before, after)]
    samples.extend(grant_snapshot(point) for point in grants.values())
    if any(sample is None or 'multipart_reserved' not in sample for sample in samples):
        return dict(state='UNCONFIRMED', gaps=['CONTROL_UNCONFIRMED'])
    gaps = []
    if not (0 <= (start-stamp(coverage['before_at'])).total_seconds() <= CAPTURE_INTERVAL
            and 0 <= (stamp(coverage['after_at'])-end).total_seconds() <= CAPTURE_INTERVAL):
        gaps.append('CONTROL_WINDOW_UNCONFIRMED')
    # Revisions detect a grant issued and revoked between two inactive reads.
    # A reservation, unlike a grant, can normally change during a pilot.
    if (pilot['start'] != pilot['end'] or preparation['start'] != preparation['end']
            or before['active_dispatch_revision'] != after['active_dispatch_revision']
            or any(sample[k] != samples[0][k] for k in ('dispatch', 'preparation') for sample in samples[1:])):
        gaps.append('CONTROL_CHANGED')
    holds = [previous_dispatch_hold(p) for p in samples if p['dispatch']['state'] == 'REVOKED']
    if True in holds:
        gaps.append('PREVIOUS_DISPATCH_HELD')
    if None in holds:
        gaps.append('PREVIOUS_DISPATCH_UNCONFIRMED')
    inactive = ('ABSENT', 'REVOKED')
    if any(preparation.values()) or any(p['preparation']['state'] not in inactive for p in samples):
        gaps.append('PREPARATION_NOT_INACTIVE')
    dispatch = samples[0]['dispatch']
    active = before['active_dispatch_revision']
    if active is None and dispatch['state'] in inactive:
        state = 'INACTIVE'
        if any(p['multipart_reserved'] for p in samples):
            gaps.append('RESERVATION_WITHOUT_DISPATCH')
    elif (pilot['start'] and dispatch['state'] == 'UNREVOKED' and active == dispatch['revision']):
        state = 'ACTIVE'
    else:
        state = 'UNCONFIRMED'
        gaps.append('DISPATCH_UNCONFIRMED')
    return dict(state='UNCONFIRMED' if gaps else state, gaps=gaps)


def scenario(reports):
    deliveries, dispatches, backlog = reports[:3]
    _require(len(reports) in (3, 4))
    start, end = stamp(deliveries['start']), stamp(deliveries['end'])
    seconds = (end-start).total_seconds()
    _require(0 < seconds <= 3600, 'invalid window')
    revision, boot = reader_identity(deliveries['build_revision'], deliveries['boot_id'])
    for index, report in enumerate(reports[:3]):
        _require(report['measurement'] == TYPES[index] and report['pilot_authorized'] is False,
                 'wrong report type or authorization flag')
        _require(report['status'] in ('OBSERVED', 'EMPTY') and report['excluded'] == {},
                 'partial or capped report')
        _require((report['build_revision'], report['boot_id']) == (revision, boot), 'reader changed')
        _require(isinstance(report['lanes'], dict) and set(report['lanes']) <= set(LANES))
        _require(bool(report['lanes']) == (report['status'] == 'OBSERVED'))
        captured = stamp(report['captured_at'])
        if index < 2:
            _require(stamp(report['start']) == start and stamp(report['end']) == end and captured >= end,
                     'window mismatch or unfinished interval')
        else:
            _require(report['wave_id'] is None and start <= captured < end,
                     'expected a global backlog snapshot inside the window')
    lanes = {}
    for lane in LANES:
        metrics = {}
        if lane in deliveries['lanes']:
            metrics.update(_delivery(deliveries['lanes'][lane], seconds, lane))
        if lane in dispatches['lanes']:
            metrics.update(_dispatch(dispatches['lanes'][lane], seconds))
        if lane in backlog['lanes']:
            metrics.update(_pending(backlog['lanes'][lane], lane))
        if metrics:
            lanes[lane] = metrics
    _require(sum(row.get('waiting_files', 0) + row.get('other_pending_files', 0)
                 for row in lanes.values()) == _count(backlog['pending_files']))
    _count(backlog['previously_dispatched'])
    summary = dict(start=start.isoformat(), end=end.isoformat(), backlog_at=captured.isoformat(), lanes=lanes,
                   backlog_offset_s=(captured-start).total_seconds(),
                   express_dispatched=bool(lanes.get('EXPRESS', {}).get('dispatches')),
                   empty_reports=[TYPES[i] for i, r in enumerate(reports[:3]) if r['status'] == 'EMPTY'],
                   waiting_without_first_dispatch=[lane for lane, row in lanes.items()
                       if row.get('waiting_files') and not row.get('first_dispatches')])
    if len(reports) == 4:
        summary['restore_slack'] = _restore_evidence(reports[3], (revision, boot), start, end)
        if 'scenario_controls' in reports[3]:
            summary['controls'] = control_coverage(reports[3], start, end)
    if 'restore_events' in dispatches:
        events = dispatches['restore_events']
        _require(events['status'] == 'COUNTED' and _count(events['unmatched']) == 0
                 and _count(events['express_markers']) == 0, 'restore events require review')
        counters = events['counts']
        _require(isinstance(counters, dict) and set(counters) <= set(RESTORE_COUNTERS))
        _require(sum(_count(v) for v in counters.values()) == _count(events['records']) <= MAX_RESTORE_EVENTS)
        summary['restore_events'] = {name: counters.get(name, 0) for name in RESTORE_COUNTERS}
    return (revision, boot), (start, end), summary


def _delta(baseline, current):
    changes = {}
    for lane in LANES:
        before, after = baseline.get(lane, {}), current.get(lane, {})
        if before or after:
            changes[lane] = {key: after[key] - before[key] if before.get(key) is not None
                             and after.get(key) is not None else None for key in sorted(before.keys() | after.keys())}
    return changes


def _panel_window(path, identity, start, end):
    """Recompute per-panel P95 from retained GETs in exactly [start, end)."""
    from scripts.compare_ui_reads import global_evidence

    with open(path, 'rb') as stream:
        with ZipFile(stream) as archive:
            runtime = [info for info in archive.infolist() if info.filename == 'runtime.json']
            _require(len(runtime) == 1 and runtime[0].file_size <= 1024**2, 'invalid bundle runtime')
            meta = json.loads(archive.read(runtime[0]), object_pairs_hook=unique_fields)
            _require((meta['build_revision'], meta['boot_id']) == identity, 'different bundle build or boot')
        evidence = global_evidence(stream, 60, within=(start, end), half_open=True)
    _require((stamp(evidence['start']), stamp(evidence['end'])) == (start, end),
             'bundle predates the end of this window')
    gaps = []
    if (end-start).total_seconds() < 600:
        gaps.append('SHORT_HTTP_WINDOW')
    if not evidence.get('timing_started_at') or stamp(evidence['timing_started_at']) > start:
        gaps.append('HTTP_PROCESS_COVERAGE_UNCONFIRMED')
    if not evidence['ring_state_known'] or evidence['ring_may_have_truncated']:
        gaps.append('HTTP_RETENTION_UNCONFIRMED')
    control = evidence['control']
    if (not control['available'] or not control['capture_enabled'] or not control['baseline_complete']
            or control['consecutive_failures'] != 0 or control['last_error_in_http_window']
            or stamp(control['observed_at']) < end):
        gaps.append('CONSOLIDATOR_HEALTH_UNCONFIRMED')
    panels = {}
    for panel in evidence['panels']:
        verification = panel['route_verification']
        issues = list(panel['gaps'])
        if verification['state'] != 'RECORDED' or stamp(verification['verified_at']) > start:
            issues.append('ROUTE_NOT_VERIFIED_BEFORE_WINDOW')
        reads, persisted = panel['all_reads'], panel['persisted']
        # Slow results are evidence too. Never suppress a regression just
        # because the measured percentile crossed the 500 ms target.
        comparable = not gaps and not (set(issues) - {'PERSISTED_P95_AT_LEAST_500MS'})
        panels[panel['family']] = dict(p95_ms=persisted['p95_ms'], persisted_200=persisted['ok'],
            persisted_304=persisted['unchanged'], errors=reads['errors'], waiting=reads['waiting'],
            max_gap_s=panel['max_persisted_sample_gap_seconds'], comparable=comparable, gaps=issues)
    return dict(gaps=gaps, panels=panels)


def compare(baseline, *, pressure=None, pilot=None, bundles=None):
    """Scenario labels are supplied by the operator, not inferred from traffic."""
    _require(pressure is not None or pilot is not None, 'supply a pilot or pressure scenario')
    windows, scenarios, changes, gaps = [], {}, {}, []
    slack_changes = {}
    event_changes = {}
    panel_changes = {}
    if bundles is not None:
        _require(set(bundles) == {'baseline'} | ({'pilot'} if pilot is not None else set())
                 | ({'pressure'} if pressure is not None else set()), 'supply one bundle per scenario')
    _require(baseline is not None, 'baseline: missing evidence')
    for label, reports in [('baseline', baseline), ('pilot', pilot), ('pressure', pressure)]:
        if reports is None:
            continue
        try:
            identity, (start, end), summary = scenario(reports)
            controls = summary.get('controls')
            if label != 'baseline':
                _require(('controls' in scenarios['baseline']) == (controls is not None), 'different control coverage')
            if controls:
                if label == 'baseline' and controls['state'] == 'ACTIVE':
                    controls['gaps'].append('ACTIVE_DISPATCH')
                if controls['state'] == 'INACTIVE' and (label == 'pilot' or any(
                        'EXPRESS' in report['lanes'] for report in reports[:2])
                        or {'WAITING', 'LEASED', 'OUTSIDE_DISPATCH_WINDOW'}.intersection(
                            reports[2]['lanes'].get('EXPRESS', {}))):
                    controls['gaps'].append('NO_ACTIVE_DISPATCH')
                gaps.extend(f'{label}:{gap}' for gap in controls['gaps'])
            if bundles is not None:
                http = _panel_window(bundles[label], identity, start, end)
                summary['http'] = http
                if http['gaps'] or any(p['gaps'] for p in http['panels'].values()):
                    gaps.append(f'{label}:HTTP_REVIEW_REQUIRED')
            if label == 'baseline':
                reader, duration = identity, end-start
                original = summary.get('restore_slack')
                original_events = summary.get('restore_events')
                _require('EXPRESS' not in reports[0]['lanes'] and 'EXPRESS' not in reports[1]['lanes'],
                         'baseline includes Express work')
            else:
                current = summary.get('restore_slack')
                current_events = summary.get('restore_events')
                _require((current_events is None) == (original_events is None), 'different restore event coverage')
                if current_events:
                    event_changes[label] = {k: current_events[k] - original_events[k] for k in RESTORE_COUNTERS}
                _require((current is None) == (original is None), 'supply shadow for every scenario or none')
                if current:
                    _require(current['interval_s'] == original['interval_s'], 'different shadow cadence')
                    comparable = all(not r['interrupted'] and not r['unavailable_polls'] and r['measured_polls']
                                     for r in (original, current))
                    delta = current['minimum_seconds'] - original['minimum_seconds'] if comparable else None
                    _require(delta is None or isfinite(delta))
                    slack_changes[label] = delta
                _require(identity == reader, 'different reader build or boot')
                _require(end-start == duration and all(end <= a or start >= b for a, b in windows),
                         'overlapping or unequal windows')
                changes[label] = _delta(scenarios['baseline']['lanes'], summary['lanes'])
                if bundles is not None:
                    before = scenarios['baseline']['http']['panels']
                    panel_changes[label] = {
                        family: row['p95_ms'] - before[family]['p95_ms']
                        if row['comparable'] and before[family]['comparable'] else None
                        for family, row in http['panels'].items()}
                if not any(delta.get('completed_mbps') is not None for delta in changes[label].values()):
                    gaps.append(f'{label}:NO_COMMON_DELIVERY_LANE')
                if label == 'pilot' and not summary['express_dispatched']:
                    gaps.append('pilot:NO_EXPRESS_DISPATCH')
            gaps.extend(f'{label}:EMPTY_{kind}' for kind in summary['empty_reports'])
            if (reserve := summary.get('restore_slack')) and (reserve['interrupted'] or reserve['unavailable_polls']):
                gaps.append(f'{label}:INCOMPLETE_RESTORE_SLACK')
            windows.append((start, end))
            scenarios[label] = summary
            # Keep raw measurements for investigation. A contaminated baseline
            # invalidates every delta; a bad sibling only invalidates its own.
            if label != 'baseline' and controls and (controls['gaps'] or scenarios['baseline']['controls']['gaps']):
                for deltas in (changes, slack_changes, event_changes, panel_changes):
                    deltas.pop(label, None)
        except IncompatibleEvidence as error:
            raise ValueError(f'{label}: {error}') from None
        except (TypeError, AttributeError, KeyError, OverflowError, ValueError, OSError,
                BadZipFile, CompressionError, RuntimeError, EOFError):
            raise ValueError(f'{label}: invalid, incomplete or incompatible evidence') from None
    return dict(status='INCOMPLETE' if gaps else 'COMPARED', pilot_authorized=False, gaps=gaps,
                control_coverage='SCENARIO_EDGES' if 'controls' in scenarios['baseline'] else 'NOT_MEASURED',
                minimum_slack_change_seconds=slack_changes,
                restore_event_changes=event_changes,
                panel_p95_change_ms=panel_changes,
                build_revision=reader[0], boot_id=reader[1], scenarios=scenarios, changes_from_baseline=changes)


def capture_window(observer):
    # Center the two edge polls within their five-second slots. Never
    # extend the interval to conceal late or interrupted reads.
    start = stamp(observer['start']) - timedelta(seconds=CAPTURE_INTERVAL / 2)
    return start, start + timedelta(seconds=CAPTURE_INTERVAL * CAPTURE_POLLS)


def capture_reports(data, *, refresh=False):
    """Never silently downgrade an integrated capture to three-file evidence."""
    _require(data['format'] == CAPTURE_FORMAT and data['pilot_authorized'] is False)
    backlog, observer = data['backlog'], data['shadow']
    identity = reader_identity(observer['build_revision'], observer['boot_id'])
    start, end = stamp(data['start']), stamp(data['end'])
    _require((start, end) == capture_window(observer))
    _require(observer['polls'] == CAPTURE_POLLS and observer['poll_read_timing']['interval_s'] == CAPTURE_INTERVAL)
    _restore_evidence(observer, identity, start, end)
    # Old integrated captures lack the two outer snapshots. Their metrics
    # remain readable, but must never imply an inactive or active pilot.
    control_coverage(observer, start, end)
    observer = dict(observer, scenario_controls=observer.get('scenario_controls'))
    captured = stamp(backlog['captured_at'])
    _require(backlog['measurement'] == TYPES[2] and backlog['pilot_authorized'] is False
             and backlog['wave_id'] is None and start <= captured < end
             and abs((captured - (start + (end-start)/2)).total_seconds()) <= CAPTURE_INTERVAL
             and (backlog['build_revision'], backlog['boot_id']) == identity)
    for index, key in enumerate(('delivery', 'dispatch')):
        report = data[key]
        if report is None and refresh:
            continue
        _require(isinstance(report, dict) and report['measurement'] == TYPES[index]
                 and report['pilot_authorized'] is False
                 and (report['build_revision'], report['boot_id']) == identity
                 and stamp(report['start']) == start and stamp(report['end']) == end
                 and stamp(report['captured_at']) >= end)
    if not refresh:
        _require('restore_events' in data['dispatch'])
    return data['delivery'], data['dispatch'], backlog, observer


def _load(path):
    with open(path, 'rb') as handle:
        raw = handle.read(MAX_INPUT + 1)
    _require(len(raw) <= MAX_INPUT)
    return json.loads(raw, object_pairs_hook=unique_fields)


def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    labels = ('baseline', 'pilot', 'pressure')
    for name in labels:
        parser.add_argument('--'+name+'-bundle', metavar='ZIP',
                            help='Optional local diagnostic bundle. Supply for all scenarios or none.')
        parser.add_argument('--'+name, nargs='+', required=name == 'baseline', metavar='REPORT',
                            help='One scenario capture, or delivery, dispatch and backlog reports plus optional shadow.')
    args = parser.parse_args(argv)
    inputs = {}
    bundles = {}
    for label in labels:
        paths = getattr(args, label)
        if bundle := getattr(args, label+'_bundle'):
            bundles[label] = bundle
        if paths:
            if len(paths) not in (1, 3, 4):
                parser.error('Expected one capture or three or four reports per scenario.')
            try:
                inputs[label] = (capture_reports(_load(paths[0])) if len(paths) == 1
                                 else tuple(_load(path) for path in paths))
            except (OSError, ValueError, RecursionError, TypeError, KeyError, AttributeError, OverflowError):
                print(f'{label}: cannot read evidence files', file=sys.stderr)
                return 2
    try:
        result = compare(**inputs, bundles=bundles or None)
    except ValueError as error:
        print(error, file=sys.stderr)
        return 2
    print(json.dumps(result, allow_nan=False))
    return 0 if result['status'] == 'COMPARED' else 1


if __name__ == '__main__':
    raise SystemExit(run())
