"""Offline report for one browser capture, not a bundle or a server latency report."""
import argparse
import json
from pathlib import Path

PANELS = ('waves/heads', 'waves', 'pipeline-history', 'flight-board')
MODES = ('LEGACY', 'PERSISTED', 'OPERATIONAL', 'PROJECTED_ON_DEMAND')
OUTCOMES = ('ok', 'error', 'cancelled', 'totals_skipped')
TIMES = ('queueMs', 'requestMs', 'backoffMs', 'totalMs')
WAVE_STATES = ('CURRENT', 'STALE', 'PENDING', 'HISTORICAL', 'UNAVAILABLE', 'UNKNOWN')


def count(value):
    if type(value) is not int or not 0 <= value < 2**53:
        raise ValueError('invalid count')
    return value


def percentiles(rows, keys=TIMES):
    return {key: sorted(r[key] for r in rows)[len(rows) - len(rows)//20 - 1] for key in keys}


def summarize(data):
    samples = data['samples']
    if not isinstance(samples, list) or len(samples) > 200:
        raise ValueError('invalid sample list')
    discarded = count(data['discarded'])
    if discarded and len(samples) != 200:
        raise ValueError('invalid retention')
    coverage = {'started', 'pending', 'durationMs'}
    measured = bool(coverage.intersection(data))
    pending = data['pending'] if measured else {}
    if not isinstance(pending, dict) or set(pending).difference(PANELS):
        raise ValueError('invalid pending panels')
    started = count(data['started']) if measured else None
    duration = count(data['durationMs']) if measured else None
    if measured and started != len(samples) + discarded + sum(map(count, pending.values())):
        raise ValueError('inconsistent sample counts')
    for row in samples:
        if row['panel'] not in PANELS or row['outcome'] not in OUTCOMES:
            raise ValueError('invalid panel or outcome')
        if 'mode' in row and (row['mode'] not in MODES or row['outcome'] != 'ok'):
            raise ValueError('invalid reader')
        if row['outcome'] == 'totals_skipped' and row['panel'] != 'waves':
            raise ValueError('invalid skipped totals')
        attempts, waits = count(row['attempts']), count(row['waits'])
        queue, request, backoff, total = map(count, (row[k] for k in TIMES))
        if 'status' in row or 'endMs' in row:
            if (not measured or row['outcome'] != 'ok' or count(row.get('status')) not in (200, 304)
                    or not total <= count(row.get('endMs')) <= duration):
                raise ValueError('invalid response metadata')
        if 'displayMs' in row:
            display = count(row['displayMs'])
            if (not measured or row['outcome'] != 'ok' or not total <= display <= duration
                    or row.get('endMs', total) + display - total > duration + 1):
                raise ValueError('invalid presentation time')
        if 'waveStates' in row:
            states = row['waveStates']
            if (row['panel'] != 'waves/heads' or 'displayMs' not in row
                    or not isinstance(states, dict) or set(states).difference(WAVE_STATES)
                    or sum(map(count, states.values())) > 100):
                raise ValueError('invalid wave state counts')
        if (waits > attempts or (row['outcome'] == 'ok' and waits == attempts)
                or queue + request + backoff > total + 1
                or (measured and total > duration)):
            raise ValueError('inconsistent timing')

    panels = {}
    for panel in PANELS:
        rows = [r for r in samples if r['panel'] == panel]
        active = pending.get(panel, 0) if measured else None
        modes = {}
        for mode in (*MODES, 'UNKNOWN'):
            ok = [r for r in rows if r['outcome'] == 'ok' and r.get('mode', 'UNKNOWN') == mode]
            if not ok:
                continue
            # Nearest rank. Never certify an old capture without end-of-window counters.
            eligible = (measured and duration >= 600000 and not discarded and not active
                        and len(ok) >= 20 and mode != 'UNKNOWN')
            fresh = [r for r in ok if r.get('status') == 200]
            cached = sum(r.get('status') == 304 for r in ok)
            gap = None
            if fresh:
                times = [0, *sorted(r['endMs'] for r in fresh), duration]
                gap = max(b-a for a, b in zip(times, times[1:]))
            covered = eligible and len(fresh) >= 20 and gap <= 60000
            displayed = sum('displayMs' in r for r in fresh)
            modes[mode] = dict(ok=len(ok), p95_ms=percentiles(ok) if eligible else None,
                               http200=len(fresh), revalidated304=cached,
                               displayed200=displayed,
                               p95_display_200_ms=percentiles(fresh, ('displayMs',))['displayMs']
                               if covered and displayed == len(fresh) else None,
                               unknown_status=len(ok)-len(fresh)-cached,
                               max_gap_200_ms=gap, p95_200_ms=percentiles(fresh) if covered else None)
        panels[panel] = dict(pending=active, attempts=sum(r['attempts'] for r in rows),
                             waits=sum(r['waits'] for r in rows), by_mode=modes,
                             outcomes={key: sum(r['outcome'] == key for r in rows) for key in OUTCOMES})
        if panel == 'waves/heads':
            pages = [r['waveStates'] for r in rows if 'waveStates' in r]
            panels[panel].update(embedded_pages=len(pages), empty_pages=pages.count({}),
                                 wave_observations={s: sum(p.get(s, 0) for p in pages) for s in WAVE_STATES})
    return dict(durationMs=duration, started=started, discarded=discarded, panels=panels)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Resume uma coleta sourceTimings da aba do Raijin.')
    parser.add_argument('capture', type=Path)
    args = parser.parse_args()
    try:
        with args.capture.open('rb') as stream:
            raw = stream.read(131073)
        if len(raw) > 131072:
            raise ValueError('oversized capture')
        report = summarize(json.loads(raw))
    except (OSError, TypeError, ValueError, KeyError, RecursionError):
        parser.error('Coleta inválida ou inconsistente. Use o JSON de sourceTimings.stop().')
    print(json.dumps(report, indent=2))
