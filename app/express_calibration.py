"""Offline evidence of lane sample cadence, not an admission decision."""
from datetime import datetime, timezone
import json
from math import ceil, isfinite
import re
from statistics import median

from app.express_sample_contract import TTL, SAMPLES, MAX_SAMPLE_GAP


def stamp(value):
    at = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if at.tzinfo is None:
        raise ValueError('timestamp without timezone')
    return at.astimezone(timezone.utc)


def read_dataset(archive, name):
    matches = [entry for entry in archive.infolist() if entry.filename == name]
    if not matches:
        return {}
    if len(matches) != 1 or matches[0].file_size > 1024**2:
        raise ValueError('invalid diagnostic dataset')
    data = json.loads(archive.read(matches[0]))
    if not isinstance(data, dict):
        raise ValueError('invalid diagnostic dataset')
    return data


def paired_window(archive, observer):
    if observer.get('mode') != 'OBSERVE_ONLY':
        raise ValueError('invalid observer mode')
    runtime = read_dataset(archive, 'runtime.json')
    for key, pattern in (
        ('build_revision', r'[0-9a-f]{40}'),
        ('boot_id', r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}'),
    ):
        value = observer.get(key)
        if not isinstance(value, str) or not re.fullmatch(pattern, value) or runtime.get(key) != value:
            return None
    return observer['start'], observer['end']


def throughput_profile(samples):
    """Describe sampled low byte rates; worker counts do not prove slot usage."""
    rates = [rate for _, rate, _ in samples]
    low_active = 0
    known_workers = 0
    longest = 0.0
    first = previous = None
    for at, rate, workers in reversed(samples):
        known = type(workers) is int and workers >= 0
        known_workers += known
        low = known and workers > 0 and rate <= 2
        if not low:
            first = previous = None
            continue
        low_active += 1
        if previous is None or not 0 < (at - previous).total_seconds() < TTL.total_seconds():
            first = at
        longest = max(longest, (at - first).total_seconds())
        previous = at
    return dict(min_mbps=min(rates), median_mbps=median(rates), max_mbps=max(rates),
                samples_with_worker_count=known_workers, low_rate_threshold_mbps=2,
                low_rate_samples_with_active_workers=low_active,
                longest_sampled_low_rate_with_active_workers_s=longest)


def cadence(evidence, captured_at, *, within=None):
    if evidence.get('available') is not True or not evidence.get('rows'):
        return {'available': False, 'reason': 'NO_MEASUREMENTS'}
    rows = evidence['rows']
    if len(rows) > 1000:
        raise ValueError('oversized lane sample set')
    times = [stamp(row['observed_at']) for row in rows]
    rates = [row['aggregate_mbps'] for row in rows]
    if any(type(rate) not in (int, float) or not isfinite(rate) or rate < 0 for rate in rates):
        raise ValueError('invalid lane rate')
    gaps = [(a-b).total_seconds() for a, b in zip(times, times[1:])]
    if any(gap < 0 for gap in gaps):
        raise ValueError('expected newest sample first')
    more = evidence['coverage']['more']
    window = {}
    reference = stamp(captured_at)
    if times[0] > reference:
        raise ValueError('sample after bundle capture')
    if within is not None:
        start, end = map(stamp, within)
        if not start < end <= reference:
            raise ValueError('invalid observation window')
        window = dict(window_start=start.isoformat(), window_end=end.isoformat(),
                      retention_reaches_window_start=not more or times[-1] <= start)
        selected = [(at, rate, row.get('active_workers')) for at, rate, row in zip(times, rates, rows)
                    if start < at <= end]
        if not selected:
            return dict(available=False, reason='NO_MEASUREMENTS_IN_WINDOW', **window)
        times, rates, _ = zip(*selected)
        gaps = [(a-b).total_seconds() for a, b in zip(times, times[1:])]
        reference = end
        # Include both edges: a tight cluster of samples at one end does
        # not establish cadence for the entire observation.
        head_gap = (times[-1] - start).total_seconds()
        tail_gap = (end - times[0]).total_seconds()
        window.update(first_sample_delay_s=head_gap, throughput_profile=throughput_profile(selected),
                      longest_unobserved_interval_s=max([head_gap, tail_gap, *gaps]))
    ttl = TTL.total_seconds()
    age = (reference-times[0]).total_seconds()
    valid = [all(rate > 0 for rate in rates[i:i+SAMPLES])
             and all(0 < gap <= MAX_SAMPLE_GAP for gap in gaps[i:i+SAMPLES-1])
             for i in range(len(times)-SAMPLES+1)]
    # Only an upper bound: assumes a publication at each measurement,
    # no restore pressure, no backlog, no failures and no throughput cap.
    pairs = sum(current and prior and 0 < gap < ttl
                for current, prior, gap in zip(valid, valid[1:], gaps))
    freshness_key = 'fresh_at_capture' if within is None else 'fresh_at_window_end'
    return dict(available=True, samples=len(times), truncated=more,
                newest_age_s=age,
                gap_p95_s=sorted(gaps)[ceil(.95*len(gaps))-1] if gaps else None,
                gaps_at_least_ttl=sum(gap >= ttl for gap in gaps),
                duplicate_times=gaps.count(0), ttl_s=ttl,
                eligible_pairs_upper_bound=pairs, possible_pairs=max(0, len(valid)-1),
                **{freshness_key: 0 <= age < ttl}, **window)


def bundle_measurements(archive):
    evidence = read_dataset(archive, 'runtime-lane-measurements.json')
    return evidence, read_dataset(archive, 'manifest.json').get('capture_finished_at') if evidence else None


def review_cadence(archive, observer=None):
    within = paired_window(archive, observer) if observer is not None else None
    if observer is not None and within is None:
        return dict(available=False, reason='RUNTIME_NOT_MATCHED')
    evidence, captured_at = bundle_measurements(archive)
    if evidence.get('available') is not True or not evidence.get('rows'):
        return dict(available=False, reason='NO_MEASUREMENTS')
    if not captured_at:
        return dict(available=False, reason='BUNDLE_CAPTURE_TIME_MISSING')
    if within is not None:
        if stamp(captured_at) < stamp(within[1]):
            return dict(available=False, reason='BUNDLE_BEFORE_OBSERVER_END')
        if stamp(within[0]) == stamp(within[1]):
            return dict(available=False, reason='EMPTY_OBSERVATION_WINDOW')
    return cadence(evidence, captured_at, within=within)


def main():
    import argparse
    from zipfile import ZipFile

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bundle')
    parser.add_argument('--observer-json', help='Restrict lane measurements to the observer collection window.')
    args = parser.parse_args()
    observer = None
    if args.observer_json:
        with open(args.observer_json, 'rb') as handle:
            raw = handle.read(65537)
        if len(raw) > 65536:
            raise ValueError('oversized observer evidence')
        observer = json.loads(raw)
    with ZipFile(args.bundle) as bundle:
        report = review_cadence(bundle, observer)
    print(json.dumps(report, allow_nan=False))


if __name__ == '__main__':
    main()
