"""Offline, bounded comparison of console requests; never extract the bundle."""
import argparse
import json
import math
import zipfile
from collections import defaultdict
from datetime import datetime, timedelta, timezone

ROUTES = {
    '/api/sources/:id/waves/heads', '/api/migration-projects/:id/waves',
    '/api/operations', '/api/transfer-queue', '/api/sources/:id/waves',
    '/api/sources/:id/pipeline-history', '/api/sources/:id/waves/preview',
    '/api/sources/:id/waves/dynamic-preview', '/api/flight-board',
}
MODES = {'PERSISTED', 'LEGACY', 'OPERATIONAL', 'PROJECTED_ON_DEMAND', 'MANAGED_PREVIEW', 'WAITING', 'TOTALS_SKIPPED'}
SCOPES = {'SOURCE', 'GLOBAL', 'PROJECT'}


def instant(value):
    stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('timestamp without zone')
    return stamp.astimezone(timezone.utc)


def load(path, minutes):
    with zipfile.ZipFile(path) as archive:
        entries = [info for info in archive.infolist() if info.filename == 'api-latency.json']
        if len(entries) != 1 or entries[0].file_size > 4 * 1024**2:
            raise ValueError('missing, duplicated or oversized timing file')
        data = json.loads(archive.read(entries[0]))
    end = instant(data['captured_at'])
    start = end - timedelta(minutes=minutes)
    samples = data['samples']
    if not isinstance(samples, list) or not 0 < len(samples) <= 2000:
        raise ValueError('invalid timing samples')
    oldest = end
    groups = defaultdict(list)
    for sample in samples:
        at = instant(sample['at'])
        oldest = min(oldest, at)
        route = sample['path']
        if not start < at <= end or sample['method'] != 'GET' or route not in ROUTES:
            continue
        code, elapsed = sample['status_code'], sample['elapsed_ms']
        if (type(code) is not int or not 100 <= code <= 599 or
                type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed < 0):
            raise ValueError('invalid HTTP sample')
        mode = sample.get('reader_mode')
        scope = sample.get('reader_scope')
        if mode == 'TOTALS_SKIPPED' and (route not in {
                '/api/sources/:id/waves', '/api/sources/:id/waves/dynamic-preview'
        } or scope != 'SOURCE' or code != 409):
            mode = 'UNCLASSIFIED'
        modes = MODES
        if route.startswith('/api/sources/'):
            scopes = {'SOURCE'}
        elif route.startswith('/api/migration-projects/'):
            scopes = {'PROJECT'}
        else:
            scopes = {'GLOBAL', 'PROJECT'}
        if route == '/api/flight-board':
            scopes = SCOPES | {'RUN', 'SOURCE_RUN'}
            modes = {'LEGACY', 'WAITING'}
            if scope != 'SOURCE_RUN':
                modes.add('PERSISTED')
            if code == 409:
                modes.add('DISABLED')
        key = (route, scope if scope in scopes else 'UNKNOWN')
        groups[key].append((code, elapsed, mode if mode in modes else 'UNCLASSIFIED'))
    return start, end, oldest, groups


def stats(samples):
    ok = sorted(ms for code, ms, _ in samples if code == 200)
    modes = sorted({mode for _, _, mode in samples})
    return dict(requests=len(samples), ok=len(ok),
                waiting=sum(code == 202 for code, _, _ in samples),
                unchanged=sum(code == 304 for code, _, _ in samples),
                errors=sum(code >= 400 for code, _, _ in samples),
                p95_ms=ok[math.ceil(.95 * len(ok))-1] if ok else None,
                modes=modes)


def compare(windows):
    comparable = len(windows) == 2 and windows[0][1] <= windows[1][0]
    comparable = comparable and all(oldest <= start for start, _, oldest, _ in windows)
    result = {'windows': [dict(start=start.isoformat(), end=end.isoformat(),
                               oldest_sample=oldest.isoformat(), spans_window=oldest <= start)
                          for start, end, oldest, _ in windows], 'routes': []}
    for route, scope in sorted(set().union(*(set(w[3]) for w in windows))):
        groups = [w[3].get((route, scope), []) for w in windows]

        def summary(groups):
            values = [stats(group) if group else None for group in groups]
            # Only successful responses contribute to p95. WAITING and
            # errors stay visible but must not disqualify a known reader.
            modes = {mode for group in groups for code, _, mode in group if code == 200}
            delta = None
            if (comparable and scope != 'UNKNOWN' and len(modes) == 1 and modes <= MODES - {'WAITING'}
                    and all(v and v['ok'] >= 20 for v in values)):
                delta = round(values[1]['p95_ms'] - values[0]['p95_ms'], 2)
            return dict(samples=values, delta_p95_ms=delta)

        modes = sorted({mode for group in groups for _, _, mode in group})
        by_mode = [dict(mode=mode, **summary([[row for row in group if row[2] == mode] for group in groups]))
                   for mode in modes]
        result['routes'].append(dict(route=route, scope=scope, by_mode=by_mode, **summary(groups)))
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Latência HTTP da console em um ou dois bundles, em ordem cronológica.')
    parser.add_argument('before')
    parser.add_argument('after', nargs='?')
    parser.add_argument('--minutes', type=int, choices=range(1, 61), default=10, metavar='1..60')
    args = parser.parse_args()
    try:
        report = compare([load(path, args.minutes) for path in (args.before, args.after) if path])
    except (OSError, zipfile.BadZipFile, RuntimeError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
        parser.error('Bundle inválido ou sem amostras utilizáveis de api-latency.json.')
    print(json.dumps(report, indent=2, ensure_ascii=False))
