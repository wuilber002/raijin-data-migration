import pytest

from scripts.summarize_source_timings import summarize


def capture(n=20):
    return dict(started=n, durationMs=600000, discarded=0, pending={}, samples=[
        dict(panel='waves', outcome='ok', mode='PERSISTED', attempts=2, waits=1,
             queueMs=i, requestMs=5, backoffMs=1000, totalMs=1005+i)
        for i in range(1, n+1)])


def test_by_reader_and_phase():
    data = capture()
    data['samples'].append(dict(data['samples'][0], mode='LEGACY', totalMs=80000))
    data['started'] += 1
    panel = summarize(data)['panels']['waves']
    assert panel['by_mode']['PERSISTED']['p95_ms'] == dict(
        queueMs=19, requestMs=5, backoffMs=1000, totalMs=1024)
    assert panel['by_mode']['LEGACY']['p95_ms'] is None
    assert (panel['attempts'], panel['waits']) == (42, 21)
    assert panel['by_mode']['PERSISTED']['unknown_status'] == 20
    assert panel['by_mode']['PERSISTED']['p95_200_ms'] is None


def test_200_percentiles_require_spread_and_ignore_revalidations():
    data = capture()
    rows = data['samples']
    for n, row in enumerate(rows, 1):
        row.update(status=200, endMs=n*30000)
    def report():
        return summarize(data)['panels']['waves']['by_mode']['PERSISTED']
    assert report()['p95_200_ms']['totalMs'] == 1024
    rows[-1].update(status=304)
    assert report()['revalidated304'] == 1
    assert report()['p95_200_ms'] is None
    rows[-1].update(status=200)
    for row in rows:
        row['endMs'] = 30000
    assert report()['max_gap_200_ms'] == 570000
    assert report()['p95_200_ms'] is None


def test_presentation_requires_complete_coverage_and_counts_visible_wave_states():
    data = capture()
    for n, row in enumerate(data['samples']):
        row.update(panel='waves/heads', status=200, endMs=n*30000+5000,
                   displayMs=row['totalMs']+17, waveStates={'STALE':1, 'CURRENT':4})
    data['samples'][0]['waveStates'] = {}
    panel = summarize(data)['panels']['waves/heads']
    assert (panel['embedded_pages'], panel['empty_pages']) == (20, 1)
    assert panel['wave_observations']['STALE'] == 19
    assert panel['by_mode']['PERSISTED']['p95_display_200_ms'] == 1041
    row.pop('displayMs')
    row.pop('waveStates')
    mode = summarize(data)['panels']['waves/heads']['by_mode']['PERSISTED']
    assert mode['displayed200'] == 19 and mode['p95_display_200_ms'] is None


@pytest.mark.parametrize('kind', ['short', 'old', 'pending', 'overflow', 'few', 'unknown'])
def test_insufficient_coverage(kind):
    data = capture(200 if kind == 'overflow' else 20)
    if kind == 'short':
        data['durationMs'] -= 1
    elif kind == 'old':
        data = dict(samples=data['samples'], discarded=0)
    elif kind == 'pending':
        data.update(started=21, pending={'waves': 1})
    elif kind == 'overflow':
        data.update(started=201, discarded=1)
    elif kind == 'few':
        data['samples'][0].pop('mode')
        data['samples'][0]['outcome'] = 'totals_skipped'
    else:
        for r in data['samples']:
            r.pop('mode')
    modes = summarize(data)['panels']['waves']['by_mode']
    assert modes and all(v['p95_ms'] is None for v in modes.values())


@pytest.mark.parametrize('bad', [dict(started=True), dict(started=19), dict(pending={'private':0}),
                                 dict(durationMs=-1), dict(discarded=1), dict(samples=None)])
def test_reject_inconsistent_capture(bad):
    with pytest.raises(ValueError):
        summarize({**capture(), **bad})


@pytest.mark.parametrize('bad', [dict(status=200), dict(status=200, endMs=5),
                                 dict(displayMs=10), dict(displayMs=1100, waveStates={}),
                                 dict(panel='waves/heads', displayMs=1200, waveStates={'private':1}),
                                 dict(panel='waves/heads', displayMs=1200, waveStates={'CURRENT':101}),
                                 dict(status=200, endMs=599999, displayMs=2000),
                                 dict(endMs=1007), dict(status=202, endMs=1100),
                                 dict(mode='private'), dict(queueMs=-1), dict(totalMs=5),
                                 dict(panel='/private'), dict(waits=3), dict(outcome='secret')])
def test_reject_inconsistent_sample(bad):
    data = capture()
    data['samples'][0].update(bad)
    with pytest.raises(ValueError):
        summarize(data)
