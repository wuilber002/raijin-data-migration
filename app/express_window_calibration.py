"""Summarize sampled Raiju multipart batches from a diagnostic ZIP offline."""
import argparse
from collections import defaultdict
import json
from math import ceil, isfinite
from zipfile import ZipFile

MEMBER = 'telemetry/transfer.log'
MAX_MEMBER_BYTES = 32 * 1024 * 1024
MAX_LINE_BYTES = 64 * 1024


def valid_number(value, low, high):
    return type(value) in (int, float) and low <= value <= high and isfinite(value)


def distribution(values):
    values = sorted(values)
    return {'p50': values[ceil(.50 * len(values)) - 1],
            'p95': values[ceil(.95 * len(values)) - 1], 'max': values[-1]}


def summarize(archive):
    entries = [entry for entry in archive.infolist() if entry.filename == MEMBER]
    if not entries:
        return {'available': False, 'reason': 'TELEMETRY_MISSING', 'pilot_authorized': False}
    if len(entries) != 1 or entries[0].file_size > MAX_MEMBER_BYTES:
        return {'available': False, 'reason': 'TELEMETRY_UNSAFE_OR_OVERSIZED', 'pilot_authorized': False}
    groups = defaultdict(list)
    incomplete = []
    commits = defaultdict(list)
    captured = skipped = suppressed = 0
    with archive.open(entries[0]) as stream:
        while (line := stream.readline(MAX_LINE_BYTES + 1)):
            if len(line) > MAX_LINE_BYTES:
                return {'available': False, 'reason': 'TELEMETRY_LINE_OVERSIZED', 'pilot_authorized': False}
            marker = b'RAIJU_TRANSFER_TIMING '
            if marker not in line:
                continue
            try:
                row = json.loads(line.split(marker, 1)[1])
                if isinstance(row, dict) and 'multipart_commit' in row:
                    point = row['multipart_commit']
                    outcome, elapsed = point['outcome'], point['elapsed_ms']
                    if (row.get('protocol') != 1 or outcome not in ('recorded', 'unconfirmed')
                            or not valid_number(elapsed, 0, 86_400_000)):
                        raise ValueError('Invalid commit sample')
                    commits[outcome].append(elapsed)
                    continue
                if not isinstance(row, dict) or 'multipart' not in row:
                    continue
                point = row['multipart']
                parts, size, duration = point['parallel_parts'], point['bytes'], point['window_ms']
                outcome = point.get('outcome', 'success')
                checkpoint = point['phase_total_ms'].get('checkpoint', 0 if outcome == 'incomplete' else None)
                omitted = row.get('suppressed_windows', 0)
                if (row.get('protocol') != 1 or type(parts) is not int or not 1 <= parts <= 64
                        or outcome not in ('success', 'incomplete')
                        or type(size) is not int or not (1 if outcome == 'success' else 0) <= size <= 2**50
                        or not valid_number(duration, .001, 86_400_000)
                        or not valid_number(checkpoint, 0, duration)
                        or type(omitted) is not int or not 0 <= omitted <= 2**31):
                    raise ValueError('Invalid sample')
            except (AttributeError, KeyError, TypeError, ValueError, UnicodeError):
                skipped += 1
                continue
            suppressed += omitted
            if outcome == 'incomplete':
                incomplete.append(duration)
                continue
            captured += 1
            band = (size - 1).bit_length()
            groups[parts, band].append((duration, checkpoint))
    return {
        'available': bool(captured or incomplete or commits), 'successful_samples': captured, 'invalid_lines': skipped,
        'commit_outcomes': {name: {'samples': len(values), 'elapsed_ms': distribution(values)}
                            for name, values in sorted(commits.items())},
        'incomplete_samples': len(incomplete),
        'incomplete_batch_wall_ms': distribution(incomplete) if incomplete else None,
        'suppressed_windows_reported': suppressed, 'pilot_authorized': False,
        'guard_seconds': None, 'coverage': 'SAMPLED_BATCHES',
        'groups': [
            {'parts': parts, 'byte_upper_bound': 1 << band, 'samples': len(rows),
             'batch_wall_ms': distribution([row[0] for row in rows]),
             'checkpoint_total_ms': distribution([row[1] for row in rows])}
            for (parts, band), rows in sorted(groups.items())
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('bundle')
    args = parser.parse_args()
    with ZipFile(args.bundle) as archive:
        print(json.dumps(summarize(archive), allow_nan=False))


if __name__ == '__main__':
    main()
