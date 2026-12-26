"""Summarize sampled Raiju multipart batches from a diagnostic ZIP offline."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from math import ceil, isfinite
import re
from zipfile import ZipFile

MEMBER = 'telemetry/transfer.log'
MAX_MEMBER_BYTES = 32 * 1024 * 1024
MAX_LINE_BYTES = 64 * 1024
MAX_METADATA_BYTES = 64 * 1024
TIMING_MARKER = b'RAIJU_TRANSFER_TIMING '
JOURNAL_PREFIX = re.compile(rb'^\S+\s+\S+\s+raijin-transfer-worker\[\d+\]:\s*$')


class IncompleteObservation(ValueError):
    """The bundle cannot establish timing coverage for the observer window."""


def timestamp(value):
    # Podman includes nanosecond fractions; Python 3.10 accepts microseconds.
    value = re.sub(r'(\.\d{6})\d+(?=Z|[+-])', r'\1', value)
    value = re.sub(r'([+-]\d{2})(\d{2})$', r'\1:\2', value)
    result = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if result.tzinfo is None:
        raise ValueError('Missing time zone')
    return result.astimezone(timezone.utc)


def observation_window(archive, observation):
    if observation.get('mode') != 'OBSERVE_ONLY':
        raise ValueError('Expected observe-only evidence')
    start, end = (timestamp(observation[key]) for key in ('start', 'end'))
    if not start < end:
        raise ValueError('Invalid observation window')

    def read(name):
        matches = [entry for entry in archive.infolist() if entry.filename == name]
        if len(matches) != 1 or matches[0].file_size > MAX_METADATA_BYTES:
            raise IncompleteObservation('Missing or oversized bundle metadata')
        return json.loads(archive.read(matches[0]))

    runtime, collection = read('runtime.json'), read('application-log-collection.json')
    if any(not observation.get(key) or observation[key] != runtime.get(key)
           for key in ('boot_id', 'build_revision')):
        raise IncompleteObservation('Observer and bundle runtime do not match')
    if (timestamp(collection['from']) > start or timestamp(collection['until']) < end
            or collection.get('status') != 'SUCCEEDED' or collection.get('full_export') is not True
            or collection.get('truncated') is not False):
        raise IncompleteObservation('Bundle does not cover the observer window')
    return start, end


def valid_number(value, low, high):
    return type(value) in (int, float) and low <= value <= high and isfinite(value)


def distribution(values):
    values = sorted(values)
    return {'p50': values[ceil(.50 * len(values)) - 1],
            'p95': values[ceil(.95 * len(values)) - 1], 'max': values[-1]}


def commit_phases(groups):
    """Keep unlike paths and missing SDK responses out of each other's percentiles."""
    result = []
    for (lane, outcome, responded), rows in sorted(groups.items()):
        summary = dict(lane=lane, outcome=outcome, response_observed=responded,
                       samples=len(rows), suppressed_windows_reported=sum(row[3] for row in rows),
                       elapsed_ms=distribution([row[0] for row in rows]),
                       before_call_ms=distribution([row[1] for row in rows]))
        if responded:
            summary['provider_response_ms'] = distribution([row[2] for row in rows])
            summary['after_response_ms'] = distribution([
                max(0, round(total - before - provider, 2)) for total, before, provider, _ in rows])
        else:
            summary['until_call_failed_ms'] = distribution([
                round(total - before, 2) for total, before, _, _ in rows])
        result.append(summary)
    return result


def mirror_key(prefix, payload):
    try:
        stamp = timestamp(prefix.split(None, 1)[0].decode('ascii'))
    except (IndexError, ValueError, UnicodeError):
        return None
    return stamp.replace(microsecond=0), payload.rstrip(b'\r\n')


def summarize(archive, *, observation=None):
    interval = observation_window(archive, observation) if observation is not None else None
    entries = [entry for entry in archive.infolist() if entry.filename == MEMBER]
    if not entries:
        return {'available': False, 'reason': 'TELEMETRY_MISSING', 'pilot_authorized': False}
    if len(entries) != 1 or entries[0].file_size > MAX_MEMBER_BYTES:
        return {'available': False, 'reason': 'TELEMETRY_UNSAFE_OR_OVERSIZED', 'pilot_authorized': False}
    groups = defaultdict(list)
    incomplete = defaultdict(list)
    crossing_batches = crossing_reservations = unknown_reservations = 0
    # A completion inside the window can reveal activity even if the
    # operation began too early to use its duration for calibration.
    express_events = Counter()
    unconfirmed_commits = 0
    commits = defaultdict(list)
    provider_commits = defaultdict(list)
    phased_commits = defaultdict(list)
    crossing_commits = 0
    reservations = defaultdict(list)
    reservation_suppressed = 0
    captured = skipped = suppressed = 0
    shared_windows = shared_starts = 0
    refill_check_windows = refill_checks = 0
    mirrored = 0
    # The diagnostic collector may include both direct container stdout and
    # its journal copy. Prefer the higher-resolution timestamp and match
    # copies one-for-one, even if the two logs appear in different order.
    stdout_samples = Counter()
    with archive.open(entries[0]) as stream:
        while (line := stream.readline(MAX_LINE_BYTES + 1)):
            if len(line) > MAX_LINE_BYTES:
                return {'available': False, 'reason': 'TELEMETRY_LINE_OVERSIZED', 'pilot_authorized': False}
            prefix, marker, payload = line.partition(TIMING_MARKER)
            if marker and len(prefix.split()) == 1 and (key := mirror_key(prefix, payload)):
                stdout_samples[key] += 1
    with archive.open(entries[0]) as stream:
        while (line := stream.readline(MAX_LINE_BYTES + 1)):
            if len(line) > MAX_LINE_BYTES:
                return {'available': False, 'reason': 'TELEMETRY_LINE_OVERSIZED', 'pilot_authorized': False}
            prefix, marker, payload = line.partition(TIMING_MARKER)
            if not marker:
                continue
            try:
                if JOURNAL_PREFIX.fullmatch(prefix) and (key := mirror_key(prefix, payload)):
                    if stdout_samples[key]:
                        stdout_samples[key] -= 1
                        mirrored += 1
                        continue
                if interval is not None:
                    stamp = timestamp(line.split(None, 1)[0].decode('ascii'))
                    if not interval[0] <= stamp <= interval[1]:
                        continue
                row = json.loads(payload)
                if isinstance(row, dict) and 'shared_slot_starts' in row:
                    starts = row['shared_slot_starts']
                    if row.get('protocol') != 1 or type(starts) is not int or not 0 <= starts <= 2**31:
                        raise ValueError('Invalid shared-slot sample')
                    # Window counters are attributed by publication time. A
                    # window crossing the start would mix two experiments.
                    duration = row['window_seconds']
                    if not valid_number(duration, 0, 86400):
                        raise ValueError('Invalid dispatcher sample duration')
                    checks = row.get('shared_slot_refill_checks')
                    if 'shared_slot_refill_checks' in row and (type(checks) is not int or not 0 <= checks <= 2**31):
                        raise ValueError('Invalid shared-slot refill count')
                    if interval is None or (stamp - interval[0]).total_seconds() >= duration:
                        shared_windows += 1
                        shared_starts += starts
                        if checks is not None:
                            refill_check_windows += 1
                            refill_checks += checks
                    continue
                if isinstance(row, dict) and 'multipart_reservation' in row:
                    point = row['multipart_reservation']
                    parts = point['parts']
                    admission, settlement = point['admission_ms'], point['settlement_ms']
                    omitted = row.get('suppressed_windows', 0)
                    if (type(row.get('protocol')) is not int or row['protocol'] != 1
                            or type(parts) is not int or not 1 <= parts <= 64
                            or not all(valid_number(value, 0, 86_400_000) for value in (admission, settlement))
                            or type(omitted) is not int or not 0 <= omitted <= 2**31):
                        raise ValueError('Invalid reservation sample')
                    # Admission and settlement omit the actual copy. Their
                    # sum alone cannot prove containment in the observation.
                    elapsed = point.get('elapsed_ms')
                    if 'elapsed_ms' in point:
                        if (not valid_number(elapsed, 0, 86_400_000)
                                or round(admission + settlement - elapsed, 2) > .01):
                            raise ValueError('Invalid reservation duration')
                    express_events['reservation'] += 1
                    if interval and elapsed is None:
                        unknown_reservations += 1
                        continue
                    if interval and (stamp - interval[0]).total_seconds() * 1000 < elapsed:
                        crossing_reservations += 1
                        continue
                    reservations[parts].append((admission, settlement, elapsed))
                    reservation_suppressed += omitted
                    continue
                if isinstance(row, dict) and 'multipart_commit' in row:
                    point = row['multipart_commit']
                    outcome, elapsed = point['outcome'], point['elapsed_ms']
                    omitted = row.get('suppressed_windows', 0)
                    if (type(row.get('protocol')) is not int or row['protocol'] != 1
                            or outcome not in ('recorded', 'unconfirmed')
                            or not valid_number(elapsed, 0, 86_400_000)
                            or type(omitted) is not int or not 0 <= omitted <= 2**31):
                        raise ValueError('Invalid commit sample')
                    provider = point.get('provider_ms')
                    if 'provider_ms' in point and not valid_number(provider, 0, elapsed):
                        raise ValueError('Invalid provider span')
                    phased = 'express' in point or 'before_call_ms' in point
                    if phased:
                        before = point.get('before_call_ms')
                        if (type(point.get('express')) is not bool or not valid_number(before, 0, elapsed)
                                or (provider is None and outcome == 'recorded')
                                or (provider is not None and round(provider + before - elapsed, 2) > .01)):
                            raise ValueError('Invalid commit boundaries')
                        if point['express']:
                            express_events['commit'] += 1
                    if outcome == 'unconfirmed':
                        unconfirmed_commits += 1
                    if interval and (stamp - interval[0]).total_seconds() * 1000 < elapsed:
                        crossing_commits += 1
                        continue
                    if phased:
                        lane = 'express' if point['express'] else 'ordinary'
                        phased_commits[lane, outcome, provider is not None].append(
                            (elapsed, before, provider, omitted))
                        continue
                    if 'provider_ms' in point:
                        provider_commits[outcome].append((provider, round(elapsed - provider, 2)))
                    commits[outcome].append(elapsed)
                    continue
                if not isinstance(row, dict) or 'multipart' not in row:
                    continue
                point = row['multipart']
                parts, size, duration = point['parallel_parts'], point['bytes'], point['window_ms']
                outcome = point.get('outcome', 'success')
                phases = point['phase_total_ms']
                checkpoint = phases.get('checkpoint', 0 if outcome == 'incomplete' else None)
                omitted = row.get('suppressed_windows', 0)
                if (type(row.get('protocol')) is not int or row['protocol'] != 1
                        or type(parts) is not int or not 1 <= parts <= 64
                        or ('express' in point and type(point['express']) is not bool)
                        or outcome not in ('success', 'incomplete')
                        or type(size) is not int or not (1 if outcome == 'success' else 0) <= size <= 2**50
                        or not valid_number(duration, .001, 86_400_000)
                        or not valid_number(checkpoint, 0, duration)
                        or type(omitted) is not int or not 0 <= omitted <= 2**31):
                    raise ValueError('Invalid sample')
                split = None
                lane = 'legacy' if 'express' not in point else 'express' if point['express'] else 'ordinary'
                if 'express_guard' in phases:
                    if lane == 'ordinary':
                        raise ValueError('Ordinary batch with an Express guard')
                    lane = 'express'
                    split = {key: phases.get(key) for key in ('client', 'express_guard', 'upload')}
                    if not all(valid_number(value, 0, duration * parts + .01) for value in split.values()):
                        raise ValueError('Invalid Express phase timing')
                if lane == 'express':
                    express_events['batch'] += 1
                if interval and (stamp - interval[0]).total_seconds() * 1000 < duration:
                    crossing_batches += 1
                    continue
            except (AttributeError, KeyError, TypeError, ValueError, UnicodeError):
                skipped += 1
                continue
            suppressed += omitted
            if outcome == 'incomplete':
                incomplete[lane].append(duration)
                continue
            captured += 1
            band = (size - 1).bit_length()
            groups[lane, parts, band].append((duration, checkpoint, split))
    return {
        'available': bool(captured or incomplete or commits or phased_commits or reservations),
        'successful_samples': captured, 'invalid_lines': skipped,
        'express_timing_events': dict(express_events),
        'unconfirmed_commit_events': unconfirmed_commits,
        'mirrored_journal_lines_skipped': mirrored,
        'shared_slot_admissions': {'sampled_windows': shared_windows, 'starts': shared_starts}
            if shared_windows else None,
        'shared_slot_refill_checks': {'sampled_windows': refill_check_windows, 'checks': refill_checks}
            if refill_check_windows else None,
        'reservation_groups': [
            {'parts': parts, 'samples': len(values), 'admission_ms': distribution([v[0] for v in values]),
             'settlement_ms': distribution([v[1] for v in values]),
             **({'elapsed_ms': distribution([v[2] for v in values])}
                if all(v[2] is not None for v in values) else {})}
            for parts, values in sorted(reservations.items())
        ],
        'reservation_suppressed_windows_reported': reservation_suppressed,
        'reservation_samples_crossing_start': crossing_reservations,
        'reservation_duration_unknown': unknown_reservations,
        'commit_phases': commit_phases(phased_commits),
        'commit_samples_crossing_start': crossing_commits,
        # Legacy provider_ms may include the local Express veto check.
        'commit_outcomes': {name: {'samples': len(values), 'elapsed_ms': distribution(values),
                            **({'provider_response_samples': len(provider_commits[name]),
                                'provider_response_ms': distribution([p[0] for p in provider_commits[name]]),
                                'after_response_ms': distribution([p[1] for p in provider_commits[name]])}
                               if provider_commits[name] else {})}
                            for name, values in sorted(commits.items())},
        'batch_samples_crossing_start': crossing_batches,
        'incomplete_samples': sum(map(len, incomplete.values())),
        'incomplete_groups': [
            {'lane': lane, 'samples': len(values), 'batch_wall_ms': distribution(values)}
            for lane, values in sorted(incomplete.items())],
        'incomplete_batch_wall_ms': distribution(next(iter(incomplete.values()))) if len(incomplete) == 1 else None,
        'suppressed_windows_reported': suppressed, 'pilot_authorized': False,
        'guard_seconds': None, 'coverage': 'SAMPLED_BATCHES',
        **({'observation_window': {'start': interval[0].isoformat(), 'end': interval[1].isoformat(),
            'runtime_matches': True}} if interval is not None else {}),
        'groups': [
            {'lane': lane, 'parts': parts, 'byte_upper_bound': 1 << band, 'samples': len(rows),
             'batch_wall_ms': distribution([row[0] for row in rows]),
             'checkpoint_total_ms': distribution([row[1] for row in rows]),
             **express_phase_distributions([row[2] for row in rows if row[2] is not None])}
            for (lane, parts, band), rows in sorted(groups.items())
        ],
    }


def express_phase_distributions(rows):
    if not rows:
        return {}
    return {'express_timing_samples': len(rows),
            'express_phase_total_ms': {name: distribution([row[name] for row in rows]) for name in rows[0]}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bundle')
    parser.add_argument('--observer-json')
    args = parser.parse_args()
    try:
        observation = None
        if args.observer_json:
            with open(args.observer_json, 'rb') as source:
                raw = source.read(MAX_METADATA_BYTES + 1)
            if len(raw) > MAX_METADATA_BYTES:
                raise ValueError('Oversized observer metadata')
            observation = json.loads(raw)
        with ZipFile(args.bundle) as archive:
            print(json.dumps(summarize(archive, observation=observation), allow_nan=False))
    except (AttributeError, TypeError, ValueError, KeyError) as error:
        parser.error(str(error))


if __name__ == '__main__':
    main()
