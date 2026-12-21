"""Execute the documented optional VDI snippet, not a copy."""
import json
import os
from pathlib import Path

import pytest

from test_console_panel_reads_browser import page

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')
SCRIPT = Path('docs/ui-async-inventory.md').read_text().split(
    '<!-- source24-resource-observer -->')[1].split('```js')[1].split('```')[0]


def test_source24_reference_is_scoped_and_passive(page):
    page.route('http://raijin.local/**', lambda route: route.fulfill(status=200, body='ok'))
    page.goto('http://raijin.local/')
    page.evaluate("async()=>{window.original=fetch;await fetch('/api/sources/24/waves')}")
    page.evaluate(SCRIPT)
    assert page.evaluate('fetch===original')
    page.evaluate("""async()=>{for(const path of [
      '/api/sources/240/waves','/api/sources/24/waves/preview','/api/flight-board',
      '/api/flight-board?source_id=24&run_id=1','/api/flight-board?source_id=24&source_id=2',
      '/api/sources/24/waves','/api/sources/24/waves/heads?limit=100',
      '/api/sources/24/pipeline-history?after=private','/api/flight-board?source_id=24&managed_read=true'
    ])await (await fetch(path)).text()}""")
    result=json.loads(page.evaluate('raijinStop24()'))
    assert page.evaluate("!('raijinStop24' in window) && fetch===original")
    assert sorted(row['panel'] for row in result['samples'])==['flight-board','pipeline-history','waves','waves/heads']
    assert all(set(row)=={'panel','ms','status'} for row in result['samples'])
    assert 'private' not in str(result)
    assert result['discarded']==0


def test_source24_reference_limits_samples_and_rejects_other_origins(page):
    page.route('http://raijin.local/**', lambda route: route.fulfill(status=200, body='ok'))
    page.goto('http://raijin.local/')
    page.evaluate("""()=>{window.PerformanceObserver=class {
      constructor(callback){window.emit=rows=>callback({getEntries:()=>rows})}
      observe(){}
      takeRecords(){return []}
      disconnect(){}
    }}""")
    page.evaluate(SCRIPT)
    page.evaluate("""()=>{
      const row={name:location.origin+'/api/sources/24/waves',initiatorType:'fetch',
                 startTime:performance.now(),duration:7};
      emit([{...row,name:'http://other.local/api/sources/24/waves'},...Array(201).fill(row)]);
    }""")
    result=json.loads(page.evaluate('raijinStop24()'))
    assert result['discarded']==1
    assert result['samples']==[dict(panel='waves',ms=7,status=None)]*200
