import json
from datetime import datetime, timedelta, timezone
from zipfile import ZipFile

import pytest

from scripts.compare_ui_reads import GLOBAL_PANELS, compare, compare_bundles, global_evidence, load, project_impact


def impact_bundle(tmp_path, *, more=False, truncated=False, monitor='UNSET'):
    path = tmp_path/'impact.zip'
    projects = [dict(id=i, name='private project') for i in (5, 4, 3, 2, 1)]
    flags = [dict(project_id=i, family=name, policy=flag) for i, name, flag in [
        (1, 'transfer-queue', 'ON'), (2, 'transfer-queue', 'OFF'),
        (3, 'restore-monitor', 'OFF'), (4, 'restore-monitor', 'ON'),
        (6, 'operations', 'ON')]]
    data = dict(available=True, monitor_route_policy=monitor,
                project_route_overrides=dict(truncated=truncated, items=flags))
    with ZipFile(path, 'w') as archive:
        archive.writestr('projects.json', json.dumps(projects))
        archive.writestr('dataset-coverage.json', json.dumps(dict(
            tables=dict(migration_projects=dict(more=more, returned=len(projects))))))
        archive.writestr('async-read-metadata.json', json.dumps(data))
    return path


@pytest.mark.parametrize('monitor', ['ON', 'OFF', 'UNSET'])
def test_project_impact_keeps_independent_monitor_and_queue_overrides(tmp_path, monitor):
    result = project_impact(impact_bundle(tmp_path, monitor=monitor))
    assert result['state'] == 'OBSERVED'
    assert result['panels']['transfer-queue'] == dict(inherits_global=[3,4,5], explicit_on=[1], explicit_off=[2])
    assert result['global_monitor_follows_queue'] is (monitor == 'UNSET')
    assert result['project_monitors_following_global_queue'] == ([5] if monitor == 'UNSET' else [])
    assert result['overrides_outside_catalog'] == [6]
    assert 'observability' not in result['panels']
    assert 'private project' not in str(result)


def test_project_impact_never_infers_inheritance_from_incomplete_metadata(tmp_path):
    assert project_impact(impact_bundle(tmp_path, more=True)) == dict(state='INCOMPLETE_PROJECT_CATALOG')
    for options in [dict(truncated=True), dict(monitor=None)]:
        assert project_impact(impact_bundle(tmp_path, **options)) == dict(
            state='INCOMPLETE_ROUTE_POLICIES', projects_to_check=[1,2,3,4,5])


def test_global_evidence_separates_readers_and_metadata(tmp_path):
    path = tmp_path/'panels.zip'
    end = datetime(2026, 12, 20, tzinfo=timezone.utc)
    rows, samples = [], []
    for i, family in enumerate(GLOBAL_PANELS):
        rows.append(dict(family=family, scope='global', route_policy='ON',
                         snapshot_present=True, snapshot_generation_matches=True,
                         snapshot_contract_matches=True, pending_seconds=30+i,
                         snapshot_computed_at=(end-timedelta(days=1)).isoformat()))
        for n in range(20):
            samples.append(dict(at=(end-timedelta(seconds=n)).isoformat(), method='GET',
                path='/api/'+family, reader_scope='GLOBAL', reader_mode='PERSISTED',
                status_code=200, elapsed_ms=499+i))
    last = samples[-1]
    samples.extend([dict(last, at=(end-timedelta(minutes=11)).isoformat()),
                    dict(last, status_code=503, elapsed_ms=9999),
                    dict(last, status_code=202, reader_mode='WAITING'),
                    dict(last, reader_scope='PROJECT', elapsed_ms=9999),
                    dict(last, reader_mode='LEGACY', elapsed_ms=12)])
    rows[-1]['pending_job'] = dict(error_code='STATEMENT_CANCELED')
    with ZipFile(path, 'w') as archive:
        archive.writestr('async-read-metadata.json', json.dumps(dict(available=True, panels=rows)))
        archive.writestr('api-latency.json', json.dumps(dict(captured_at=end.isoformat(), samples=samples)))
    panels = global_evidence(path, 10)['panels']
    assert len(panels) == 6
    assert panels[0]['gaps'] == ['PERSISTED_SAMPLES_NOT_SPREAD_ACROSS_WINDOW']
    assert panels[0]['max_persisted_sample_gap_seconds'] == 581
    assert panels[1]['gaps'] == ['PENDING_OVER_30S', 'PERSISTED_SAMPLES_NOT_SPREAD_ACROSS_WINDOW',
                                 'PERSISTED_P95_AT_LEAST_500MS']
    assert panels[-1]['persisted']['ok'] == 20 and panels[-1]['persisted']['p95_ms'] == 504
    assert panels[-1]['legacy']['ok'] == 1
    assert panels[-1]['all_reads']['waiting'] == 1
    assert 'HTTP_WAITING_FOR_PUBLICATION' in panels[-1]['gaps']
    assert {'JOB_ERROR', 'HTTP_ERRORS', 'OTHER_READER_200'} <= set(panels[-1]['gaps'])


def test_global_evidence_never_infers_missing_panels(tmp_path):
    bundle(tmp_path, 0, truncated=True, scope='PROJECT')
    panels = global_evidence(tmp_path/'0.zip', 10)['panels']
    assert all(row['all_reads']['requests'] == 0 and row['persisted']['p95_ms'] is None
               and set(row['gaps']) == {'SHORT_WINDOW', 'GLOBAL_ROUTE_NOT_CONFIRMED',
                   'SNAPSHOT_NOT_CONFIRMED', 'GLOBAL_PANEL_NOT_EXERCISED',
                   'INSUFFICIENT_PERSISTED_200'} for row in panels)


def test_persisted_304_fills_coverage_without_counting_toward_latency(tmp_path):
    end = datetime(2026, 12, 20, tzinfo=timezone.utc)
    path = tmp_path / 'conditional.zip'
    samples = [dict(at=(end-timedelta(seconds=age)).isoformat(), method='GET', path='/api/operations',
                    reader_scope='GLOBAL', reader_mode='PERSISTED', status_code=200, elapsed_ms=499)
               for age in range(20)]
    baseline = samples[-1]
    samples += [dict(baseline, at=(end-timedelta(seconds=age)).isoformat(),
                     status_code=304, elapsed_ms=1200) for age in range(30, 601, 30)]
    with ZipFile(path, 'w') as archive:
        archive.writestr('api-latency.json', json.dumps(dict(captured_at=end.isoformat(), samples=samples)))
    row = global_evidence(path, 10)['panels'][0]
    assert row['max_persisted_sample_gap_seconds'] == 30
    assert row['persisted']['ok'] == 20 and row['persisted']['unchanged'] == 19
    assert row['persisted']['p95_ms'] == 499
    assert 'PERSISTED_SAMPLES_NOT_SPREAD_ACROSS_WINDOW' not in row['gaps']


def test_full_ring_with_missing_panel_does_not_claim_panel_was_unused(tmp_path):
    end = datetime(2026, 12, 20, tzinfo=timezone.utc)
    oldest = end - timedelta(minutes=3)
    sample = dict(at=oldest.isoformat(), method='GET', path='/api/operations',
                  reader_scope='GLOBAL', reader_mode='PERSISTED', status_code=200, elapsed_ms=1)
    path = tmp_path / 'full-ring.zip'
    with ZipFile(path, 'w') as archive:
        archive.writestr('api-latency.json', json.dumps(dict(captured_at=end.isoformat(),
            sample_ring_full=True, oldest_retained_at=oldest.isoformat(), samples=[sample])))
    report = global_evidence(path, 10)
    assert report['ring_may_have_truncated']
    assert all('GLOBAL_PANEL_HISTORY_POSSIBLY_TRUNCATED' in panel['gaps']
               for panel in report['panels'][1:])
    assert not global_evidence(path, 3)['ring_may_have_truncated']


def bundle(tmp_path, offset, *, truncated=False, scope='GLOBAL', n=20):
    path=tmp_path/f'{offset}.zip'
    end=datetime(2026,12,20,tzinfo=timezone.utc)+timedelta(minutes=offset)
    def row(age, code, elapsed):
        return dict(at=(end-timedelta(seconds=age)).isoformat(),method='GET',path='/api/operations',
                    reader_scope=scope, reader_mode='LEGACY', elapsed_ms=elapsed,status_code=code)
    samples=[row(i,200,i+offset) for i in range(1,n+1)]
    samples.extend(row(5,code,50000) for code in (202,304,503))
    samples.append(dict(row(2,200,9999),path='/api/private-data'))
    if not truncated:
        samples.append(row(600,200,9999))
    with ZipFile(path,'w') as z:
        z.writestr('api-latency.json',json.dumps(dict(samples=samples,captured_at=end.isoformat())))
    return load(path,10)


@pytest.mark.parametrize('same', [True, False])
def test_control_distinguishes_repeated_timestamp_from_new_cancellation(tmp_path, same):
    from scripts.compare_ui_reads import global_reports
    start = datetime(2026, 12, 20, tzinfo=timezone.utc)
    paths = []
    for offset in (0, 15):
        bundle(tmp_path, offset)
        path = tmp_path/f'{offset}.zip'
        paths.append(path)
        observed = start + timedelta(minutes=offset)
        error = (start if same else observed) - timedelta(seconds=1)
        control = dict(last_error_code='STATEMENT_CANCELED', last_error_at=error.isoformat(),
                       capture_enabled=True, baseline_complete=True, consecutive_failures=0)
        with ZipFile(path, 'a') as archive:
            archive.writestr('async-read-metadata.json', json.dumps(dict(available=True,
                observed_at=observed.isoformat(), panels=[], control=control)))
    first, second = global_reports(paths, 10)
    assert first['control']['distinct_cancellation_timestamps_seen'] == 1
    assert second['control']['repeated_cancellation_timestamp'] is same
    assert second['control']['last_error_in_http_window'] is not same
    assert second['control']['distinct_cancellation_timestamps_seen'] == (1 if same else 2)
    with pytest.raises(ValueError, match='chronological'):
        global_reports(paths[::-1], 10)


def test_compare_uses_longer_slice_only_for_the_six_global_routes(tmp_path):
    paths = []
    for offset in (0, 10):
        end = datetime(2026, 12, 20, tzinfo=timezone.utc) + timedelta(minutes=offset)
        def point(age):
            return dict(at=(end-timedelta(seconds=age)).isoformat(), method='GET',
                        path='/api/transfer-queue', reader_scope='GLOBAL',
                        reader_mode='LEGACY', elapsed_ms=100+offset, status_code=200)
        full = [point(601)] + [point(i*30) for i in range(20, 0, -1)] + [point(30)]
        recent = full[-4:] + [dict(point(30), reader_scope='PROJECT')]*20
        recent += [dict(point(30), path='/api/flight-board')]*20
        paths.append(tmp_path/f'{offset}.zip')
        with ZipFile(paths[-1], 'w') as archive:
            archive.writestr('api-latency.json', json.dumps(dict(
                captured_at=end.isoformat(), samples=recent, global_panel_samples=full)))
    report = compare_bundles(iter(paths), 10)
    assert all(not w['spans_window'] for w in report['windows'])
    assert all(w['spans_window'] for w in report['global_windows'])
    board, queue, project = report['routes']
    assert queue['coverage'] == 'global_windows' and queue['delta_p95_ms'] == 10
    assert queue['samples'][0]['ok'] == 20
    for row in board, project:
        assert row['coverage'] == 'windows' and row['delta_p95_ms'] is None
        assert row['samples'][0]['ok'] == 20


def test_compare_legacy_bundle_keeps_its_only_global_slice(tmp_path):
    bundle(tmp_path, 0)
    result = compare_bundles([tmp_path/'0.zip'], 10)
    assert result['windows'] == result['global_windows']
    assert result['routes'][0]['samples'][0]['ok'] == 20


def test_latency_windows_distinguish_non_200_and_ignore_private_paths(tmp_path):
    report=compare([bundle(tmp_path,0),bundle(tmp_path,10)])
    row,=report['routes']
    assert row['samples'][0]==dict(requests=23,ok=20,waiting=1,unchanged=1,errors=1,
                                   p95_ms=19,modes=['LEGACY'])
    assert row['delta_p95_ms']==10
    assert 'private-data' not in json.dumps(report)


@pytest.mark.parametrize('offset,options',[(9,{}),(10,{'n':19}),(10,{'truncated':True}),
                                           (10,{'scope':'PROJECT'}),(10,{'scope':'private-name'})])
def test_no_comparison_with_weak_or_different_evidence(tmp_path,offset,options):
    report=compare([bundle(tmp_path,0),bundle(tmp_path,offset,**options)])
    assert all(r['delta_p95_ms'] is None for r in report['routes'])
    assert 'private-name' not in json.dumps(report)


def test_timeline_paths_are_route_specific(tmp_path):
    end = datetime(2026, 12, 20, tzinfo=timezone.utc)
    def row(scope, mode, code, path='/api/flight-board'):
        return dict(at=end.isoformat(), method='GET', path=path, reader_scope=scope,
                    reader_mode=mode, status_code=code, elapsed_ms=12)
    samples = [row('RUN','WAITING',202), row('RUN','PERSISTED',503),
               row('SOURCE_RUN','DISABLED',409), row('SOURCE_RUN','PERSISTED',200),
               row('GLOBAL','DISABLED',200), row('RUN','DISABLED',409,'/api/operations')]
    path = tmp_path/'timeline.zip'
    with ZipFile(path,'w') as z:
        z.writestr('api-latency.json', json.dumps(dict(samples=samples, captured_at=end.isoformat())))
    rows = {r['scope']: r['samples'][0] for r in compare([load(path,10)])['routes']}
    assert rows['RUN']['modes'] == ['PERSISTED','WAITING']
    assert rows['RUN']['p95_ms'] is None
    assert rows['SOURCE_RUN']['modes'] == ['DISABLED','UNCLASSIFIED']
    assert rows['UNKNOWN']['modes'] == rows['GLOBAL']['modes'] == ['UNCLASSIFIED']


def test_missing_cost_summaries_do_not_count_as_fast_successes(tmp_path):
    path = tmp_path/'costs.zip'
    end = datetime(2026, 12, 20, tzinfo=timezone.utc).isoformat()
    miss = dict(at=end, method='GET', path='/api/waves/:id/cost-estimate', reader_scope='WAVE',
                reader_mode='SUMMARY_MISS', status_code=200, elapsed_ms=1)
    samples = [miss] * 40 + [dict(miss, reader_mode='LEGACY', elapsed_ms=850),
                              dict(miss, path='/api/sources/:id/cost-estimate', reader_scope='SOURCE'),
                              dict(miss, path='/api/waves/:id/report', reader_mode='PERSISTED'),
                              dict(miss, path='/api/migration-projects/:id/closure-preview',
                                   reader_scope='PROJECT', reader_mode='WAITING', status_code=202)]
    with ZipFile(path, 'w') as archive:
        archive.writestr('api-latency.json', json.dumps(dict(samples=samples, captured_at=end)))
    rows = {(r['route'], r['scope']): r['samples'][0] for r in compare([load(path, 10)])['routes']}
    wave = rows[miss['path'], 'WAVE']
    assert wave['ok'] == 1 and wave['summary_misses'] == 40 and wave['p95_ms'] == 850
    assert rows['/api/sources/:id/cost-estimate', 'SOURCE']['p95_ms'] is None
    assert rows['/api/waves/:id/report', 'WAVE']['ok'] == 1
    assert rows['/api/migration-projects/:id/closure-preview', 'PROJECT']['waiting'] == 1


def test_wave_modes_are_compared_only_like_for_like(tmp_path):
    windows = []
    for offset in (0, 10):
        end = datetime(2026,12,20,tzinfo=timezone.utc)+timedelta(minutes=offset)
        def row(mode, ms, status=200, age=1):
            return dict(at=(end-timedelta(seconds=age)).isoformat(), method='GET',
                        path='/api/sources/:id/waves/heads', reader_scope='SOURCE',
                        reader_mode=mode, elapsed_ms=ms, status_code=status)
        samples = [row('OPERATIONAL', 2+offset)]*20 + [row('WAITING', 5, 202), row('LEGACY', 0, age=600)]
        if offset:
            samples += [row('LEGACY', 500)]*20
        samples += [dict(row('private-label', 10), path='/api/migration-projects/:id/waves',
                         reader_scope='PROJECT')]*20
        path = tmp_path/f'waves-{offset}.zip'
        with ZipFile(path,'w') as z:
            z.writestr('api-latency.json',json.dumps(dict(samples=samples,captured_at=end.isoformat())))
        windows.append(load(path,10))
    project, source = compare(windows)['routes']
    assert project['by_mode'][0]['mode'] == 'UNCLASSIFIED'
    assert project['delta_p95_ms'] is None and source['delta_p95_ms'] is None
    modes = {row['mode']: row for row in source['by_mode']}
    assert modes['LEGACY']['samples'][0] is None
    assert modes['OPERATIONAL']['delta_p95_ms'] == 10
    assert modes['WAITING']['samples'][0]['waiting'] == 1
    assert modes['WAITING']['delta_p95_ms'] is None


def test_skipped_totals_keep_http_status_and_never_enter_success_latency(tmp_path):
    end=datetime(2026,12,20,tzinfo=timezone.utc)
    sample=dict(at=end.isoformat(),method='GET',path='/api/sources/:id/waves',
                reader_scope='SOURCE',reader_mode='TOTALS_SKIPPED',elapsed_ms=10,status_code=409)
    path=tmp_path/'skipped.zip'
    with ZipFile(path,'w') as archive:
        archive.writestr('api-latency.json',json.dumps(dict(captured_at=end.isoformat(),
            samples=[sample,dict(sample,status_code=200),dict(sample,reader_mode='LEGACY',elapsed_ms=450,status_code=200)])))
    route,=compare([load(path,10)])['routes']
    modes={row['mode']:row['samples'][0] for row in route['by_mode']}
    assert modes['TOTALS_SKIPPED']['errors']==1 and modes['TOTALS_SKIPPED']['p95_ms'] is None
    assert modes['UNCLASSIFIED']['ok']==1 and modes['LEGACY']['p95_ms']==450


def test_dynamic_preview_refusal_is_classified_only_for_source_conflict(tmp_path):
    end = datetime(2026, 12, 20, tzinfo=timezone.utc).isoformat()
    sample = dict(at=end, method='GET', path='/api/sources/:id/waves/dynamic-preview',
                  reader_scope='SOURCE', reader_mode='TOTALS_SKIPPED', elapsed_ms=9, status_code=409)
    path = tmp_path/'dynamic.zip'
    with ZipFile(path, 'w') as archive:
        archive.writestr('api-latency.json', json.dumps(dict(captured_at=end, samples=[
            sample, dict(sample, status_code=200), dict(sample, reader_scope='GLOBAL'),
            dict(sample, path='/api/sources/:id/waves/preview')])))
    rows = {(r['route'], r['scope']): r['samples'][0] for r in compare([load(path, 10)])['routes']}
    assert rows[sample['path'], 'SOURCE']['modes'] == ['TOTALS_SKIPPED', 'UNCLASSIFIED']
    assert rows[sample['path'], 'UNKNOWN']['modes'] == ['UNCLASSIFIED']
    assert rows['/api/sources/:id/waves/preview', 'SOURCE']['modes'] == ['UNCLASSIFIED']


@pytest.mark.parametrize('payload', ['null', '[]', '{"available":true,"available":false}'])
def test_reject_malformed_policy_evidence(tmp_path, payload):
    path = tmp_path/'invalid-policy.zip'
    with ZipFile(path, 'w') as archive:
        archive.writestr('async-read-metadata.json', payload)
    with pytest.raises(ValueError):
        project_impact(path)


def test_reject_missing_timing_capture(tmp_path):
    path=tmp_path/'missing.zip'
    with ZipFile(path,'w') as z:
        z.writestr('other.json','{}')
    with pytest.raises(ValueError):
        load(path,10)


@pytest.mark.parametrize('declared', [False, True])
def test_unavailable_timing_is_only_allowed_for_documented_global_evidence(tmp_path, declared):
    path = tmp_path/'unavailable.zip'
    end = datetime(2026, 12, 20, tzinfo=timezone.utc)
    with ZipFile(path, 'w') as archive:
        archive.writestr('api-latency.json', json.dumps(dict(available=False)))
        archive.writestr('manifest.json', json.dumps(dict(
            format='raijin-diagnostic-bundle/v1', partial=True, capture_finished_at=end.isoformat(),
            unavailable_datasets=['api-latency.json' if declared else 'http-errors.json'])))
    with pytest.raises(ValueError):
        load(path, 10)
    if declared:
        assert load(path, 10, global_panels=True)[1:] == (end, None, {})
    else:
        with pytest.raises(ValueError):
            load(path, 10, global_panels=True)
