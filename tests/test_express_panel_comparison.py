"""Compare bounded diagnostic ZIPs against the actual lane windows offline."""
from datetime import timedelta
import json
from zipfile import ZipFile

import pytest

from app import express_lane_comparison as comparison
from scripts.compare_ui_reads import GLOBAL_PANELS
from test_express_lane_comparison import scenario, with_shadow


def bundle(tmp_path, hour, *, queue_ms=100, issue=None):
    report = scenario(hour)[0]
    start, end = (comparison.stamp(report[key]) for key in ('start', 'end'))
    at = lambda offset: (start + timedelta(seconds=offset)).isoformat()
    samples, panels = [], []
    for family in GLOBAL_PANELS:
        row = dict(family=family, scope='global', route_policy='ON', snapshot_present=True,
                   snapshot_generation_matches=True, snapshot_contract_matches=True,
                   route_verified_version=1, snapshot_version=2, route_verified_at=at(-20))
        panels.append(row)
        example = dict(method='GET', path='/api/'+family, status_code=200,
                       reader_scope='GLOBAL', reader_mode='PERSISTED', elapsed_ms=100)
        if family == 'transfer-queue':
            if issue == 'late':
                row['route_verified_at'] = at(1)
            if issue == 'pending':
                row['pending_seconds'] = 31
            if issue == 'missing':
                continue
            example['elapsed_ms'] = queue_ms
            samples.extend([dict(example, at=at(-1), status_code=500),
                            dict(example, at=at(600), status_code=500),
                            dict(example, at=at(123), reader_scope='PROJECT', elapsed_ms=5000),
                            dict(example, at=at(333), status_code=304, elapsed_ms=9999)])
            if issue == 'legacy':
                samples.append(dict(example, at=at(123), reader_mode='LEGACY'))
            if issue == 'error':
                samples.append(dict(example, at=at(123), status_code=503))
            if issue == 'waiting':
                samples.append(dict(example, at=at(123), status_code=202, reader_mode='WAITING'))
        for n in range(20):
            if issue == 'sparse' and family == 'transfer-queue' and n == 1:
                continue
            samples.append(dict(example, at=at(n*30), elapsed_ms=9999 if n == 1 else example['elapsed_ms']))
    control = dict(capture_enabled=True, baseline_complete=True, consecutive_failures=0)
    if issue in ('failure', 'outside'):
        control['last_error_at'] = at(0 if issue == 'failure' else 600)
    runtime = dict(build_revision=report['build_revision'], boot_id=report['boot_id'],
                   settings={'private': 'do-not-export'})
    if issue == 'boot':
        runtime['boot_id'] = '00000000-0000-0000-0000-000000000000'
    if issue == 'revision':
        runtime['build_revision'] = 'b'*40
    timing = dict(captured_at=at(599 if issue == 'short' else 620), samples=[],
                  global_panel_samples=samples, sample_ring_full=issue == 'truncated',
                  oldest_retained_at=at(5 if issue == 'truncated' else -1),
                  timing_started_at=at(1 if issue == 'restart' else -10))
    metadata = dict(available=True, observed_at=at(599 if issue == 'early' else 620),
                    control=control, panels=panels)
    path = tmp_path/f'private-{hour}.zip'
    with ZipFile(path, 'w') as archive:
        for name, data in [('runtime', runtime), ('api-latency', timing), ('async-read-metadata', metadata)]:
            archive.writestr(name+'.json', json.dumps(data))
    return path


def test_window_uses_real_timing_snapshot_even_when_first_poll_is_later(tmp_path, monkeypatch):
    from collections import deque
    from app import main

    reports = scenario(1)
    start = comparison.stamp(reports[0]['start'])
    samples = deque(maxlen=2000)
    for n in range(20):
        for family in GLOBAL_PANELS:
            samples.append(dict(at=(start+timedelta(seconds=7+n*30)).isoformat(), method='GET',
                                path='/api/'+family, reader_scope='GLOBAL', reader_mode='PERSISTED',
                                elapsed_ms=25, status_code=200))
    monkeypatch.setattr(main, 'API_TIMING_SAMPLES', samples)
    monkeypatch.setattr(main, 'API_TIMING_STARTED_AT', start-timedelta(minutes=10))
    monkeypatch.setattr(main, 'utcnow', lambda: start+timedelta(minutes=11))
    timing = main.api_latency_snapshot(limit=1)
    assert len(timing['samples']) == 1 and len(timing['global_panel_samples']) == 120
    path = tmp_path/'real-timing.zip'
    with ZipFile(bundle(tmp_path, 1)) as original, ZipFile(path, 'w') as archive:
        for name in ('runtime.json', 'async-read-metadata.json'):
            archive.writestr(name, original.read(name))
        archive.writestr('api-latency.json', json.dumps(timing, default=lambda value: value.isoformat()))
    result = comparison.compare(reports, pressure=scenario(2),
                                bundles=dict(baseline=path, pressure=bundle(tmp_path, 2)))
    assert result['status'] == 'COMPARED'
    assert set(result['panel_p95_change_ms']['pressure'].values()) == {75}


def test_exact_window_and_all_three_scenarios(tmp_path):
    pilot = with_shadow(2)
    pilot[1]['lanes']['EXPRESS'] = pilot[1]['lanes']['RESTORED'].copy()
    paths = dict(baseline=bundle(tmp_path, 1), pilot=bundle(tmp_path, 2, queue_ms=499, issue='outside'),
                 pressure=bundle(tmp_path, 3, queue_ms=80))
    report = comparison.compare(with_shadow(1), pilot=pilot, pressure=with_shadow(3), bundles=paths)
    assert report['status'] == 'COMPARED' and not report['pilot_authorized']
    assert report['panel_p95_change_ms']['pressure']['transfer-queue'] == -20
    assert report['panel_p95_change_ms']['pilot']['transfer-queue'] == 399
    assert set(report['panel_p95_change_ms']['pilot']) == set(GLOBAL_PANELS)
    queue = report['scenarios']['pilot']['http']['panels']['transfer-queue']
    assert queue['persisted_200'] == 20 and queue['persisted_304'] == 1
    assert not queue['errors'] and queue['p95_ms'] == 499
    assert 'do-not-export' not in json.dumps(report)


@pytest.mark.parametrize('issue', ['sparse', 'error', 'waiting', 'legacy', 'missing', 'pending', 'late',
                                    'truncated', 'restart', 'early', 'failure'])
def test_incomplete_panel_is_not_used_as_a_baseline(tmp_path, issue):
    paths = dict(baseline=bundle(tmp_path, 1, issue=issue), pressure=bundle(tmp_path, 2))
    report = comparison.compare(scenario(1), pressure=scenario(2), bundles=paths)
    assert report['gaps'] == ['baseline:HTTP_REVIEW_REQUIRED']
    delta = report['panel_p95_change_ms']['pressure']
    assert delta['transfer-queue'] is None
    assert delta['operations'] == (None if issue in ('truncated', 'restart', 'early', 'failure') else 0)
    assert report['changes_from_baseline']['pressure']['RESTORED']['completed_mbps'] == 0


@pytest.mark.parametrize('issue', ['boot', 'revision', 'short'])
def test_mismatched_zip_cannot_be_used(tmp_path, issue):
    paths = dict(baseline=bundle(tmp_path, 1), pressure=bundle(tmp_path, 2, issue=issue))
    with pytest.raises(ValueError, match='pressure:'):
        comparison.compare(scenario(1), pressure=scenario(2), bundles=paths)


def test_cli_preserves_slow_p95_without_approving_a_pilot(tmp_path, capsys):
    args = []
    for hour, flag in enumerate(('--baseline', '--pressure'), 1):
        args.append(flag)
        for n, report in enumerate(scenario(hour)):
            path = tmp_path/f'{hour}-{n}.json'
            path.write_text(json.dumps(report))
            args.append(str(path))
        args.extend([flag+'-bundle', str(bundle(tmp_path, hour, queue_ms=hour*250))])
    assert comparison.run(args) == 1
    result = json.loads(capsys.readouterr().out)
    assert result['status'] == 'INCOMPLETE' and result['gaps'] == ['pressure:HTTP_REVIEW_REQUIRED']
    assert result['panel_p95_change_ms']['pressure']['transfer-queue'] == 250
    assert result['scenarios']['pressure']['http']['panels']['transfer-queue']['gaps'] == [
        'PERSISTED_P95_AT_LEAST_500MS']
    assert comparison.run(args[:-2]) == 2
    assert 'one bundle per scenario' in capsys.readouterr().err
    assert comparison.run(args[:-1] + [str(tmp_path/'private-malformed.zip')]) == 2
    output = capsys.readouterr()
    assert 'private' not in output.err and not output.out
