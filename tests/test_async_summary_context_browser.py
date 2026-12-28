"""Presentation wrappers must not query or render after a context change."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.mark.parametrize('prefix', ['const loadSummaryBeforeRediscovery=', 'const loadSummaryWithStorageClassOptions='])
@pytest.mark.parametrize('changed', ['source', 'project'])
def test_summary_wrapper_drops_changed_context(prefix, changed):
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    start = html.index(prefix)
    line = html[start:html.index('\n};',start)+3] if prefix.startswith('const loadSummaryBeforeRediscovery') else html[start:].splitlines()[0]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.evaluate('''() => {
          window.selectedSource='7';window.raijinSelectedProjectId='1';window.calls=0;
          window.loadSummary=()=>new Promise(resolve=>window.finish=resolve);
          window.api=async()=>{calls++;return {discovery:{changes:{}}}};
          window.populateWaveStorageClasses=()=>{throw Error('stale rendering')};
        }''')
        page.add_script_tag(content=line)
        page.evaluate('() => {window.result=loadSummary()}')
        page.evaluate("selectedSource='8'" if changed == 'source' else "raijinSelectedProjectId='2'")
        page.evaluate('finish();result')
        assert page.evaluate('calls') == 0
        browser.close()
