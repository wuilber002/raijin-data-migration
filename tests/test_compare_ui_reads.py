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


def test_reject_missing_timing_capture(tmp_path):
    path=tmp_path/'missing.zip'
    with ZipFile(path,'w') as z:
        z.writestr('other.json','{}')
    with pytest.raises(ValueError):
        load(path,10)
