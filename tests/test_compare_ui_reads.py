import json
from datetime import datetime, timedelta, timezone
from zipfile import ZipFile

import pytest

from scripts.compare_ui_reads import compare, load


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


def test_reject_missing_timing_capture(tmp_path):
    path=tmp_path/'missing.zip'
    with ZipFile(path,'w') as z:
        z.writestr('other.json','{}')
    with pytest.raises(ValueError):
        load(path,10)
