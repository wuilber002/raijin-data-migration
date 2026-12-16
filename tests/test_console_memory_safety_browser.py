"""Execute the actual console refresh without any server/provider requests."""
from pathlib import Path
import os

import pytest
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')
ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize('count,heavy', [(0, True), (12, True), (999999, True),
    (1000000, False), (7654322, False), (None, False), ('12', False), (-1, False)])
def test_refresh_requires_exact_small_inventory_count_not_newly_inserted_count(browser, count, heavy):
    shell = (ROOT / 'app/static/index.html').read_text()
    start = shell.index('async function loadWaves(){')
    page = browser.new_page()
    page.route('**/*', lambda route: route.abort())
    page.set_content('<div id="view-migrations" class="active"></div><div id="waves"></div>')
    page.add_script_tag(content='''
      const $=s=>document.querySelector(s);
      let selectedSource=34,sources=[],waveListRequestController=null;
      let waveRenderedKey='',waveRenderedRows=null;
      window.calls=[];
      const cancelWaveListRead=()=>waveListRequestController?.abort();
      const renderWaveHeads=()=>{};
      const apiReadCache=new Map(),projectScopedPath=x=>x;
      const api=async path=>{window.calls.push(path);return []};
    ''')
    page.add_script_tag(content=(ROOT / 'app/static/console-panel-reads.js').read_text())
    page.add_script_tag(content=shell[start:shell.index('\nasync function verifyWave(', start)])
    # Matches the source's rediscovery checkpoint from the incident: zero new
    # objects must not be interpreted as an empty inventory.
    page.evaluate('n=>{sources=[{id:34,inventory_objects:n,discovery_objects_inserted:0,discovery_generation:2}]}', count)
    for _ in range(3):
        page.evaluate('loadWaves()')
    calls = page.evaluate('window.calls')
    assert calls.count('/api/sources/34/waves') == (3 if heavy else 0)
    assert '/api/sources/34/waves/heads' in calls
    if not heavy:
        assert calls == ['/api/sources/34/waves/heads'] * 3
    page.close()


def test_old_or_incomplete_source_payload_also_uses_lightweight_reads(browser):
    # The type check rejects undefined just like null; keep this contract explicit.
    shell = (ROOT / 'app/static/index.html').read_text()
    assert "typeof inventoryCount!=='number'" in shell
    assert "Number.isFinite(inventoryCount)" in shell


def test_wave_refresh_coalesces_notifications_and_fences_source_changes(browser):
    shell = (ROOT / 'app/static/index.html').read_text()
    start = shell.index('  const loadWavesUncoalesced=loadWaves;')
    page = browser.new_page()
    page.set_content('<section id="view-migrations" class="active"></section>')
    page.add_script_tag(content='''
      let selectedSource=1, waveListRequestController=null;
      window.raijinSelectedProjectId=2; const $=s=>document.querySelector(s);
      window.calls=[]; window.resolvers=[];
      let loadWaves=()=>{waveListRequestController=new AbortController();
        calls.push(selectedSource);return new Promise(resolve=>resolvers.push(resolve))};
      document.addEventListener('raijin:source-changed',()=>waveListRequestController?.abort());
    ''')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate('() => { loadWaves();loadWaves();loadWaves(); }')
    assert page.evaluate('calls') == [1]
    page.evaluate('resolvers.shift()(true)')
    page.wait_for_function('calls.length===2')
    page.evaluate('''() => {
      loadWaves(); selectedSource=2;
      document.dispatchEvent(new Event('raijin:source-changed')); loadWaves();
      resolvers.shift()(true);
    }''')
    page.wait_for_timeout(50)
    assert page.evaluate('calls') == [1, 1, 2]
    page.evaluate('resolvers.shift()(true)')
    page.close()
