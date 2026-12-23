"""Offline evidence of lane sample cadence, not an admission decision."""
from datetime import datetime, timezone
from math import ceil, isfinite

from app.restore_slack import TTL, SAMPLES, MAX_SAMPLE_GAP


def cadence(evidence, captured_at):
    if evidence.get('available') is not True or not evidence.get('rows'):
        return {'available': False, 'reason': 'NO_MEASUREMENTS'}
    rows = evidence['rows']
    def stamp(value):
        at = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if at.tzinfo is None:
            raise ValueError('timestamp without timezone')
        return at.astimezone(timezone.utc)
    times = [stamp(row['observed_at']) for row in rows]
    rates = [row['aggregate_mbps'] for row in rows]
    if any(type(rate) not in (int, float) or not isfinite(rate) or rate < 0 for rate in rates):
        raise ValueError('invalid lane rate')
    gaps = [(a-b).total_seconds() for a, b in zip(times, times[1:])]
    if any(gap < 0 for gap in gaps):
        raise ValueError('expected newest sample first')
    ttl = TTL.total_seconds()
    age = (stamp(captured_at)-times[0]).total_seconds()
    valid = [all(rate > 0 for rate in rates[i:i+SAMPLES])
             and all(0 < gap <= MAX_SAMPLE_GAP for gap in gaps[i:i+SAMPLES-1])
             for i in range(len(rows)-SAMPLES+1)]
    # Only an upper bound: assumes a publication at each measurement,
    # no restore pressure, no backlog, no failures and no throughput cap.
    pairs = sum(current and prior and 0 < gap < ttl
                for current, prior, gap in zip(valid, valid[1:], gaps))
    return dict(available=True, samples=len(rows), truncated=evidence['coverage']['more'],
                newest_age_s=age, fresh_at_capture=0 <= age < ttl,
                gap_p95_s=sorted(gaps)[ceil(.95*len(gaps))-1] if gaps else None,
                gaps_at_least_ttl=sum(gap >= ttl for gap in gaps),
                duplicate_times=gaps.count(0), ttl_s=ttl,
                eligible_pairs_upper_bound=pairs, possible_pairs=max(0, len(valid)-1))


def main():
    import argparse
    import json
    from zipfile import ZipFile

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bundle')
    args = parser.parse_args()
    with ZipFile(args.bundle) as bundle:
        def read(name):
            if name not in bundle.namelist():
                return {}
            if bundle.getinfo(name).file_size > 1024 * 1024:
                raise ValueError('oversized diagnostic dataset')
            return json.loads(bundle.read(name))
        report = cadence(read('runtime-lane-measurements.json'),
                         read('manifest.json').get('capture_finished_at'))
    print(json.dumps(report, allow_nan=False))


if __name__ == '__main__':
    main()
