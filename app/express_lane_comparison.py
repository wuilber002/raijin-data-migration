"""Compare local delivery, dispatch and backlog evidence offline. Never authorize a pilot."""
import argparse
import json
from math import isclose, isfinite
import re
import sys

from app.express_calibration import stamp
from app.express_sample_contract import unique_fields
from app.raiju_multipart import DIRECT_SHA_LIMIT


LANES = ('ORDINARY', 'RESTORED', 'EXPRESS')
MAX_INPUT = 65536
TYPES = ('LOCAL_DELIVERY_COMPLETIONS', 'LOCAL_DISPATCH_INTERVALS', 'LOCAL_FIRST_DISPATCH_BACKLOG')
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


def scenario(reports):
    deliveries, dispatches, backlog = reports
    start, end = stamp(deliveries['start']), stamp(deliveries['end'])
    seconds = (end-start).total_seconds()
    _require(0 < seconds <= 3600, 'invalid window')
    revision, boot = deliveries['build_revision'], deliveries['boot_id']
    _require(re.fullmatch('[0-9a-f]{40}', revision)
             and re.fullmatch('[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', boot), 'missing reader identity')
    for index, report in enumerate(reports):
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
                   empty_reports=[TYPES[i] for i, r in enumerate(reports) if r['status'] == 'EMPTY'],
                   waiting_without_first_dispatch=[lane for lane, row in lanes.items()
                       if row.get('waiting_files') and not row.get('first_dispatches')])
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
    _require(baseline is not None, 'baseline: missing evidence')
    for label, reports in [('baseline', baseline), ('pilot', pilot), ('pressure', pressure)]:
        if reports is None:
            continue
        try:
            identity, (start, end), summary = scenario(reports)
            if label == 'baseline':
                reader, duration = identity, end-start
                _require('EXPRESS' not in reports[0]['lanes'] and 'EXPRESS' not in reports[1]['lanes'],
                         'baseline includes Express work')
            else:
                _require(identity == reader, 'different reader build or boot')
                _require(end-start == duration and all(end <= a or start >= b for a, b in windows),
                         'overlapping or unequal windows')
                changes[label] = _delta(scenarios['baseline']['lanes'], summary['lanes'])
                if not any(delta.get('completed_mbps') is not None for delta in changes[label].values()):
                    gaps.append(f'{label}:NO_COMMON_DELIVERY_LANE')
                if label == 'pilot' and not summary['express_dispatched']:
                    gaps.append('pilot:NO_EXPRESS_DISPATCH')
            gaps.extend(f'{label}:EMPTY_{kind}' for kind in summary['empty_reports'])
            windows.append((start, end))
            scenarios[label] = summary
        except IncompatibleEvidence as error:
            raise ValueError(f'{label}: {error}') from None
        except (TypeError, AttributeError, KeyError, OverflowError, ValueError):
            raise ValueError(f'{label}: invalid, incomplete or incompatible evidence') from None
    return dict(status='INCOMPLETE' if gaps else 'COMPARED', pilot_authorized=False, gaps=gaps,
                build_revision=reader[0], boot_id=reader[1], scenarios=scenarios, changes_from_baseline=changes)


def _load(path):
    with open(path, 'rb') as handle:
        raw = handle.read(MAX_INPUT + 1)
    _require(len(raw) <= MAX_INPUT)
    return json.loads(raw, object_pairs_hook=unique_fields)


def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('baseline', 'pilot', 'pressure'):
        parser.add_argument('--'+name, nargs=3, required=name == 'baseline',
                            metavar=('DELIVERIES', 'DISPATCHES', 'BACKLOG'))
    args = parser.parse_args(argv)
    inputs = {}
    for label, paths in vars(args).items():
        if paths:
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
