"""Offline, bounded comparison of console requests; never extract the bundle."""
import argparse
import json
import math
import zipfile
from collections import defaultdict
from datetime import datetime, timedelta, timezone

GLOBAL_PANELS = ('operations', 'transfer-queue', 'active-operations',
                 'discovery-queue', 'deep-audits', 'observability')
GLOBAL_PATHS = {'/api/' + family for family in GLOBAL_PANELS}
COST_PATHS = {'/api/sources/:id/cost-estimate', '/api/waves/:id/cost-estimate'}
ROUTES = GLOBAL_PATHS | COST_PATHS | {
    '/api/sources/:id/report', '/api/waves/:id/report', '/api/migration-projects/:id/closure-preview',
    '/api/sources/:id/waves/heads', '/api/migration-projects/:id/waves',
    '/api/sources/:id/waves',
    '/api/sources/:id/pipeline-history', '/api/sources/:id/waves/preview',
    '/api/sources/:id/waves/dynamic-preview', '/api/flight-board',
}
MODES = {'PERSISTED', 'LEGACY', 'OPERATIONAL', 'PROJECTED_ON_DEMAND', 'MANAGED_PREVIEW', 'WAITING', 'TOTALS_SKIPPED'}
SCOPES = {'SOURCE', 'GLOBAL', 'PROJECT'}


def _unique_fields(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError('Repeated diagnostic field')
    return result


def instant(value):
    stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('timestamp without zone')
    return stamp.astimezone(timezone.utc)


def unavailable_timing(archive):
    """Use capture time only when the bundle explicitly recorded a collection failure."""
    entries = [info for info in archive.infolist() if info.filename == 'manifest.json']
    if len(entries) != 1 or entries[0].file_size > 1024**2:
        raise ValueError('invalid timing collection manifest')
    manifest = json.loads(archive.read(entries[0]), object_pairs_hook=_unique_fields)
    unavailable = manifest.get('unavailable_datasets')
    if (manifest.get('format') != 'raijin-diagnostic-bundle/v1'
            or manifest.get('partial') is not True or not isinstance(unavailable, list)
            or 'api-latency.json' not in unavailable):
        raise ValueError('timing collection failure not recorded')
    return dict(captured_at=manifest['capture_finished_at'], samples=[])


def load(path, minutes, *, within=None, global_panels=False, timing_metadata=None, persisted_times=None,
         half_open=False):
    with zipfile.ZipFile(path) as archive:
        entries = [info for info in archive.infolist() if info.filename == 'api-latency.json']
        if len(entries) > 1 or (entries and entries[0].file_size > 4 * 1024**2):
            raise ValueError('missing, duplicated or oversized timing file')
        data = json.loads(archive.read(entries[0]), object_pairs_hook=_unique_fields) if entries else None
        if global_panels and (not entries or (isinstance(data, dict) and data.get('available') is False)):
            data = unavailable_timing(archive)
        elif not entries or (isinstance(data, dict) and data.get('available') is False):
            raise ValueError('timing collection unavailable')
    end = instant(data['captured_at'])
    if timing_metadata is not None and half_open:
        timing_metadata['ring_state_known'] = type(data.get('sample_ring_full')) is bool
    if timing_metadata is not None and data.get('timing_started_at') is not None:
        started = instant(data['timing_started_at'])
        if started > end:
            raise ValueError('timing history started after capture')
        timing_metadata['timing_started_at'] = started.isoformat()
    if timing_metadata is not None and data.get('sample_ring_full') is True:
        oldest_retained = instant(data['oldest_retained_at'])
        if oldest_retained > end:
            raise ValueError('retained timing history starts after capture')
        timing_metadata['oldest_retained_at'] = oldest_retained.isoformat()
    if within is not None:
        end = min(end, within[1])
    start = end - timedelta(minutes=minutes)
    if within is not None:
        start = max(start, within[0])
        if start >= end:
            raise ValueError('Timing evidence windows do not overlap')
    samples = data.get('global_panel_samples', data['samples']) if global_panels else data['samples']
    # The global slice can be empty even when the general timing ring has
    # requests. Preserve the absence as missing panel evidence downstream.
    if global_panels and samples == [] and data.get('global_panel_samples') == []:
        samples = data['samples']
    if not isinstance(samples, list) or len(samples) > 2000 or (not samples and not global_panels):
        raise ValueError('invalid timing samples')
    oldest = end if samples else None
    groups = defaultdict(list)
    for sample in samples:
        at = instant(sample['at'])
        oldest = min(oldest, at)
        route = sample['path']
        included = start <= at < end if half_open else start < at <= end
        if not included or sample['method'] != 'GET' or route not in ROUTES:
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
        if route in COST_PATHS and code == 200:
            modes = modes | {'SUMMARY_MISS'}
        if route.startswith('/api/sources/'):
            scopes = {'SOURCE'}
        elif route.startswith('/api/waves/'):
            scopes = {'WAVE'}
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
        if persisted_times is not None and key[1] == 'GLOBAL' and code in (200, 304) and mode == 'PERSISTED':
            persisted_times[key[0]].append(at)
    return start, end, oldest, groups


def stats(samples):
    ok = sorted(ms for code, ms, mode in samples if code == 200 and mode != 'SUMMARY_MISS')
    modes = sorted({mode for _, _, mode in samples})
    return dict(requests=len(samples), ok=len(ok),
                **({'summary_misses': sum(mode == 'SUMMARY_MISS' for _, _, mode in samples)}
                   if 'SUMMARY_MISS' in modes else {}),
                waiting=sum(code == 202 for code, _, _ in samples),
                unchanged=sum(code == 304 for code, _, _ in samples),
                errors=sum(code >= 400 for code, _, _ in samples),
                p95_ms=ok[math.ceil(.95 * len(ok))-1] if ok else None,
                modes=modes)


def compare_bundles(paths, minutes):
    """Use the longer global slice without extending unrelated route coverage."""
    paths = tuple(paths)
    recent = compare([load(path, minutes) for path in paths])
    globals_only = compare([load(path, minutes, global_panels=True) for path in paths])
    def is_global(row):
        return row['scope'] == 'GLOBAL' and row['route'] in GLOBAL_PATHS

    # The two slices overlap. Never add or deduplicate individual requests:
    # even identical timestamps and durations can be distinct reads.
    recent['global_windows'] = globals_only['windows']
    recent['routes'] = sorted(
        [dict(row, coverage='windows') for row in recent['routes'] if not is_global(row)]
        + [dict(row, coverage='global_windows') for row in globals_only['routes'] if is_global(row)],
        key=lambda row: (row['route'], row['scope']))
    return recent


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
            modes = {mode for group in groups for code, _, mode in group
                     if code == 200 and mode != 'SUMMARY_MISS'}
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


def control_evidence(data, start, end, *, half_open=False):
    """The control stores only its last error, not an event stream."""
    control = data.get('control') if data.get('available') is True else None
    if not control:
        return dict(available=False)
    failures = control.get('consecutive_failures')
    if failures is not None and (type(failures) is not int or failures < 0):
        raise ValueError('invalid failure count')
    at = instant(control['last_error_at']) if control.get('last_error_at') else None
    observed = instant(data['observed_at'])
    if at and at > observed:
        raise ValueError('inconsistent control timestamp')
    canceled = control.get('last_error_code') == 'STATEMENT_CANCELED'
    return dict(available=True, observed_at=observed.isoformat(), consecutive_failures=failures,
                capture_enabled=control.get('capture_enabled') is True,
                baseline_complete=control.get('baseline_complete') is True,
                last_error_at=at.isoformat() if at else None,
                last_error_is_cancellation=canceled if control.get('last_error_code') else None,
                last_error_in_http_window=(start <= at < end if half_open else start < at <= end) if at else None)


def _metadata(archive, name, limit):
    entries = [item for item in archive.infolist() if item.filename == name]
    if not entries:
        return None
    if len(entries) != 1 or entries[0].file_size > limit:
        raise ValueError('invalid metadata file')
    data = json.loads(archive.read(entries[0]), object_pairs_hook=_unique_fields)
    if name != 'projects.json' and not isinstance(data, dict):
        raise ValueError('invalid metadata object')
    return data


def project_impact(path):
    """List scope inheritance, not effective reads or authorization to promote."""
    with zipfile.ZipFile(path) as archive:
        data = _metadata(archive, 'async-read-metadata.json', 1024**2) or {}
        coverage = _metadata(archive, 'dataset-coverage.json', 1024**2) or {}
        projects = _metadata(archive, 'projects.json', 16*1024**2)
    catalog = coverage.get('tables', {}).get('migration_projects', {})
    if (not isinstance(projects, list) or len(projects) > 1000 or catalog.get('more') is not False
            or type(catalog.get('returned')) is not int or catalog['returned'] != len(projects)):
        return dict(state='INCOMPLETE_PROJECT_CATALOG')
    ids = [row['id'] for row in projects]
    if any(type(i) is not int or not 0 < i < 2**63 for i in ids) or len(set(ids)) != len(ids):
        raise ValueError('invalid project identifiers')
    overrides = data.get('project_route_overrides') or {}
    monitor = data.get('monitor_route_policy')
    if (data.get('available') is not True or overrides.get('truncated') is not False
            or not isinstance(overrides.get('items'), list) or len(overrides['items']) > 300
            or monitor not in ('ON', 'OFF', 'UNSET')):
        return dict(state='INCOMPLETE_ROUTE_POLICIES', projects_to_check=sorted(ids))
    policies = {}
    for row in overrides['items']:
        key = (row['project_id'], row['family'])
        if (type(key[0]) is not int or not 0 < key[0] < 2**63 or key in policies
                or key[1] not in (*GLOBAL_PANELS, 'restore-monitor') or key[1] == 'observability'
                or row['policy'] not in ('ON', 'OFF')):
            raise ValueError('invalid project override')
        policies[key] = row['policy']
    panels = {}
    for family in GLOBAL_PANELS:
        if family == 'observability':  # global only
            continue
        groups = {'inherits_global': [], 'explicit_on': [], 'explicit_off': []}
        for project in sorted(ids):
            flag = policies.get((project, family))
            groups[{None:'inherits_global', 'ON':'explicit_on', 'OFF':'explicit_off'}[flag]].append(project)
        panels[family] = groups
    # A project or global restore-monitor policy takes precedence over the
    # queue, including an explicit OFF. A separate generation proof is needed.
    affected = [p for p in panels['transfer-queue']['inherits_global']
                if policies.get((p, 'restore-monitor'), monitor) == 'UNSET']
    return dict(state='OBSERVED', panels=panels, global_monitor_follows_queue=monitor == 'UNSET',
                project_monitors_following_global_queue=affected,
                overrides_outside_catalog=sorted({project for project, _ in policies}.difference(ids)))


def global_reports(paths, minutes):
    paths = tuple(paths)
    reports = [global_evidence(path, minutes) for path in paths]
    seen = set()
    previous = None
    for path, report in zip(paths, reports):
        report['project_impact'] = project_impact(path)
        control = report['control']
        if not control['available']:
            continue
        observed = instant(control['observed_at'])
        if previous and observed < previous:
            raise ValueError('expected chronological controls')
        previous = observed
        at = control['last_error_at']
        if control['last_error_is_cancellation'] and at:
            control['repeated_cancellation_timestamp'] = at in seen
            seen.add(at)
        control['distinct_cancellation_timestamps_seen'] = len(seen)
    return reports


def route_verification(row, observed_at):
    """Describe recorded promotion evidence, not current semantic parity."""
    version = row.get('route_verified_version')
    saved_version = row.get('snapshot_version')
    checked_at = instant(row['route_verified_at']) if row.get('route_verified_at') else None
    if (row.get('route_policy') != 'ON' or type(version) is not int or version <= 0
            or checked_at is None or observed_at is None):
        state = 'UNCONFIRMED'
    elif checked_at > observed_at:
        state = 'AFTER_METADATA_CAPTURE'
    elif type(saved_version) is not int or saved_version < version:
        state = 'SNAPSHOT_BEHIND_VERIFICATION'
    else:
        state = 'RECORDED'
    return dict(state=state, verified_at=checked_at.isoformat() if checked_at else None,
                verified_version=version, snapshot_version=saved_version)


def global_evidence(path, minutes, *, within=None, half_open=False):
    """Report missing evidence, never authorize a rollout from one ZIP."""
    timing_metadata = {}
    persisted_times = defaultdict(list)
    start, end, oldest, groups = load(path, minutes, within=within, global_panels=True,
                                     timing_metadata=timing_metadata, persisted_times=persisted_times,
                                     half_open=half_open)
    with zipfile.ZipFile(path) as archive:
        data = _metadata(archive, 'async-read-metadata.json', 1024**2) or {}
    observed_at = instant(data['observed_at']) if data.get('observed_at') else None
    retained_at = timing_metadata.get('oldest_retained_at')
    ring_may_have_truncated = retained_at is not None and instant(retained_at) > start
    # For a fixed scenario, the first request can legitimately be after
    # the window starts. Require process and retention evidence plus the
    # per-panel gap check below before relying on that shorter sample span.
    covers_start = (half_open and timing_metadata.get('ring_state_known') and not ring_may_have_truncated
                    and 'timing_started_at' in timing_metadata and instant(timing_metadata['timing_started_at']) <= start)
    rows = {}
    if data.get('available') is True:
        for row in data['panels']:
            family = row['family']
            if family in GLOBAL_PANELS and row['scope'] == 'global':
                if family in rows:
                    raise ValueError('duplicate panel')
                rows[family] = row
    panels = []
    for family in GLOBAL_PANELS:
        row = rows.get(family, {})
        samples = groups.get(('/api/' + family, 'GLOBAL'), [])
        persisted = stats([s for s in samples if s[2] == 'PERSISTED'])
        legacy = stats([s for s in samples if s[2] == 'LEGACY'])
        gaps = []
        if oldest is None or (oldest > start and not covers_start):
            gaps.append('SHORT_WINDOW')
        if row.get('route_policy') != 'ON':
            gaps.append('GLOBAL_ROUTE_NOT_CONFIRMED')
        if not all(row.get(key) is True for key in (
                'snapshot_present', 'snapshot_generation_matches', 'snapshot_contract_matches')):
            gaps.append('SNAPSHOT_NOT_CONFIRMED')
        pending = row.get('pending_seconds')
        if pending is not None and (type(pending) is not int or pending < 0):
            raise ValueError('invalid pending time')
        if pending is not None and pending > 30:
            gaps.append('PENDING_OVER_30S')
        if (row.get('pending_job') or {}).get('error_code'):
            gaps.append('JOB_ERROR')
        if not samples:
            gaps.append('GLOBAL_PANEL_HISTORY_POSSIBLY_TRUNCATED' if ring_may_have_truncated
                        else 'GLOBAL_PANEL_NOT_EXERCISED')
        if any(code == 202 for code, _, _ in samples):
            gaps.append('HTTP_WAITING_FOR_PUBLICATION')
        if persisted['ok'] < 20:
            gaps.append('INSUFFICIENT_PERSISTED_200')
        points = sorted(persisted_times['/api/' + family])
        max_gap = max((right - left).total_seconds()
                      for left, right in zip([start, *points], [*points, end])) if points else None
        if persisted['ok'] >= 20 and max_gap > 60:
            gaps.append('PERSISTED_SAMPLES_NOT_SPREAD_ACROSS_WINDOW')
        if persisted['ok'] and persisted['p95_ms'] >= 500:
            gaps.append('PERSISTED_P95_AT_LEAST_500MS')
        if any(code == 200 and mode != 'PERSISTED' for code, _, mode in samples):
            gaps.append('OTHER_READER_200')
        if any(code >= 400 for code, _, _ in samples):
            gaps.append('HTTP_ERRORS')
        panels.append(dict(family=family, pending_seconds=pending, gaps=gaps,
                           max_persisted_sample_gap_seconds=max_gap,
                           route_verification=route_verification(row, observed_at),
                           all_reads=stats(samples), persisted=persisted, legacy=legacy))
    return dict(start=start.isoformat(), end=end.isoformat(), **timing_metadata,
                ring_may_have_truncated=ring_may_have_truncated,
                oldest_sample=oldest.isoformat() if oldest is not None else None, panels=panels,
                timing_history_available=oldest is not None,
                control=control_evidence(data, start, end, half_open=half_open),
                note='Amostra global do processo; políticas e snapshots refletem a captura do bundle, '
                     'não todo o intervalo. Não atesta equivalência, simultaneidade, '
                     'tempo entre mudança e publicação ou ausência de timeouts recorrentes. '
                     'Só o último erro do controle é visível. Cancelamento não prova timeout. '
                     'Não autoriza promoção nem piloto.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Latência HTTP da console em um ou dois bundles, em ordem cronológica.')
    parser.add_argument('before')
    parser.add_argument('after', nargs='?')
    parser.add_argument('--global-panels', action='store_true',
                        help='Evidências dos seis painéis globais por bundle, sem promoção.')
    parser.add_argument('--minutes', type=int, choices=range(1, 61), default=10, metavar='1..60')
    args = parser.parse_args()
    try:
        paths = [path for path in (args.before, args.after) if path]
        report = (global_reports(paths, args.minutes) if args.global_panels
                  else compare_bundles(paths, args.minutes))
    except (OSError, zipfile.BadZipFile, RuntimeError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
        parser.error('Bundle inválido ou sem amostras utilizáveis para este relatório.')
    print(json.dumps(report, indent=2, ensure_ascii=False))
