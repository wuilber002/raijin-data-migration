"""Compare local delivery, dispatch and backlog evidence offline. Never authorize a pilot."""
import argparse
import json
from math import isclose, isfinite
import re
import sys

from app.express_calibration import stamp
from app.express_sample_contract import MAX_RESTORE_EVENTS, unique_fields
from app.raiju_multipart import DIRECT_SHA_LIMIT


LANES = ('ORDINARY', 'RESTORED', 'EXPRESS')
MAX_INPUT = 65536
TYPES = ('LOCAL_DELIVERY_COMPLETIONS', 'LOCAL_DISPATCH_INTERVALS', 'LOCAL_FIRST_DISPATCH_BACKLOG')
RESTORE_COUNTERS = ('batch_submissions', 'deadline_reapprovals', 'other_reapprovals',
                    'individual_accepted', 'individual_in_progress', 'individual_rejected',
                    'other_individual_results')
BACKLOG_REASONS = {'WAITING', 'LEASED', 'EXPIRED', 'REAPPROVAL_REQUIRED', 'MAINTENANCE_HOLD',
                   'ARCHIVED', 'PAUSED', 'DRAINING', 'RETRY_SCHEDULED', 'NOT_YET_AVAILABLE',
                   'NOT_READY', 'PILOT_HELD'}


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


def _delivery(group, seconds):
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
    return dict(completed_mbps=rate, completed_files=files, completed_bytes=size,
                small_files=small, large_files=files-small)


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


def _pending(groups):
    _require(isinstance(groups, dict) and groups and set(groups) <= BACKLOG_REASONS)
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
    return dict(waiting_files=waiting.get('files', 0), waiting_bytes=waiting.get('bytes', 0),
                expired_pending_files=groups.get('EXPIRED', {}).get('files', 0),
                other_pending_files=total-waiting.get('files', 0),
                waiting_due_p95_s=waiting.get('p95_due_s'), waiting_due_max_s=waiting.get('max_due_s'))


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


def scenario(reports):
    deliveries, dispatches, backlog = reports[:3]
    _require(len(reports) in (3, 4))
    start, end = stamp(deliveries['start']), stamp(deliveries['end'])
    seconds = (end-start).total_seconds()
    _require(0 < seconds <= 3600, 'invalid window')
    revision, boot = deliveries['build_revision'], deliveries['boot_id']
    _require(re.fullmatch('[0-9a-f]{40}', revision)
             and re.fullmatch('[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', boot), 'missing reader identity')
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
            metrics.update(_delivery(deliveries['lanes'][lane], seconds))
        if lane in dispatches['lanes']:
            metrics.update(_dispatch(dispatches['lanes'][lane], seconds))
        if lane in backlog['lanes']:
            metrics.update(_pending(backlog['lanes'][lane]))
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


def compare(baseline, *, pressure=None, pilot=None):
    """Scenario labels are supplied by the operator, not inferred from traffic."""
    _require(pressure is not None or pilot is not None, 'supply a pilot or pressure scenario')
    windows, scenarios, changes, gaps = [], {}, {}, []
    slack_changes = {}
    event_changes = {}
    _require(baseline is not None, 'baseline: missing evidence')
    for label, reports in [('baseline', baseline), ('pilot', pilot), ('pressure', pressure)]:
        if reports is None:
            continue
        try:
            identity, (start, end), summary = scenario(reports)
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
                if not any(delta.get('completed_mbps') is not None for delta in changes[label].values()):
                    gaps.append(f'{label}:NO_COMMON_DELIVERY_LANE')
                if label == 'pilot' and not summary['express_dispatched']:
                    gaps.append('pilot:NO_EXPRESS_DISPATCH')
            gaps.extend(f'{label}:EMPTY_{kind}' for kind in summary['empty_reports'])
            if (reserve := summary.get('restore_slack')) and (reserve['interrupted'] or reserve['unavailable_polls']):
                gaps.append(f'{label}:INCOMPLETE_RESTORE_SLACK')
            windows.append((start, end))
            scenarios[label] = summary
        except IncompatibleEvidence as error:
            raise ValueError(f'{label}: {error}') from None
        except (TypeError, AttributeError, KeyError, OverflowError, ValueError):
            raise ValueError(f'{label}: invalid, incomplete or incompatible evidence') from None
    return dict(status='INCOMPLETE' if gaps else 'COMPARED', pilot_authorized=False, gaps=gaps,
                minimum_slack_change_seconds=slack_changes,
                restore_event_changes=event_changes,
                build_revision=reader[0], boot_id=reader[1], scenarios=scenarios, changes_from_baseline=changes)


def _load(path):
    with open(path, 'rb') as handle:
        raw = handle.read(MAX_INPUT + 1)
    _require(len(raw) <= MAX_INPUT)
    return json.loads(raw, object_pairs_hook=unique_fields)


def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('baseline', 'pilot', 'pressure'):
        parser.add_argument('--'+name, nargs='+', required=name == 'baseline', metavar='REPORT',
                            help='Delivery, dispatch and backlog JSON files, optionally followed by shadow JSON.')
    args = parser.parse_args(argv)
    inputs = {}
    for label, paths in vars(args).items():
        if paths:
            if len(paths) not in (3, 4):
                parser.error('Expected three or four reports per scenario.')
            try:
                inputs[label] = tuple(_load(path) for path in paths)
            except (OSError, ValueError, RecursionError):
                print(f'{label}: cannot read evidence files', file=sys.stderr)
                return 2
    try:
        result = compare(**inputs)
    except ValueError as error:
        print(error, file=sys.stderr)
        return 2
    print(json.dumps(result, allow_nan=False))
    return 0 if result['status'] == 'COMPARED' else 1


if __name__ == '__main__':
    raise SystemExit(run())
