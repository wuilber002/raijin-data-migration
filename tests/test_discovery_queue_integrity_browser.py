"""An incomplete queue cannot replace the last reliable discovery view."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


@pytest.fixture
def page():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="view-queue" class="active"><section><div id="discovery-queue">Initial</div></section></div>')
        page.evaluate('''()=>{
          window.focusedDiscoveryJobId=0;window.discoveryQueueRows=[];
          window.raijinLocale=()=> 'pt-BR';window.escape=x=>String(x??'');window.duration=String;
          window.discoveryModeLabel=String;window.discoveryCheckpoint=()=>'';window.discoveryMessages=()=>'';
          window.data=[{id:7,source_id:31,source_name:'origem',mode:'REMOTE_LIST',state:'RUNNING',attempts:1}];
          window.api=async()=>data;
        }''')
        for name in ('console-panel-reads.js', 'console-discovery-panel.js'):
            page.add_script_tag(content=Path('app/static', name).read_text())
        yield page
        browser.close()


@pytest.mark.parametrize('bad', [None, {}, 'invalid', [None], [{'id': 0, 'source_id': 31}],
                                  [{'id': '7', 'source_id': 31}], [{'id': 7, 'source_id': 0}],
                                  [{'id': 1, 'source_id': 1}] * 6])
def test_incomplete_response_preserves_previous_queue(page, bad):
    assert page.evaluate('raijinRefreshDiscoveryQueuePanel()')
    assert page.locator('#discovery-job-7').count() == 1
    page.evaluate('value=>window.data=value', bad)
    assert not page.evaluate('raijinRefreshDiscoveryQueuePanel()')
    assert page.locator('#discovery-job-7').count() == 1
    assert page.evaluate('discoveryQueueRows[0].id') == 7
    assert 'dados anteriores preservados' in page.locator('[data-panel-read-error="#discovery-queue"]').inner_text()
    page.evaluate('window.data=[]')
    assert page.evaluate('raijinRefreshDiscoveryQueuePanel()')
    assert 'Nenhum discovery remoto' in page.locator('#discovery-queue').inner_text()


def test_missing_catalog_preserves_focused_queue_and_relocalizes(page):
    page.evaluate("window.focusedDiscoveryJobId=7;window.t=key=>key;window.raijinLocale=()=> 'en-US'")
    assert page.evaluate('raijinRefreshDiscoveryQueuePanel()')
    assert 'Discovery #7' in page.inner_text('#discovery-queue')
    assert 'discoveryQueue.' not in page.inner_text('#discovery-queue')
    page.evaluate("window.raijinLocale=()=> 'pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Pesquisa #7' in page.inner_text('#discovery-queue')


def test_five_jobs_are_accepted(page):
    page.evaluate('''()=>window.data=Array.from({length:5},(_,i)=>({id:i+1,source_id:i+1,
       source_name:'origem',mode:'REMOTE_LIST',state:'RUNNING',attempts:1}))''')
    assert page.evaluate('raijinRefreshDiscoveryQueuePanel()')
    assert page.locator('#discovery-queue tbody tr').count() == 5


def test_invalid_focused_response_does_not_report_job_missing(page):
    page.evaluate('window.focusedDiscoveryJobId=7')
    assert page.evaluate('raijinRefreshDiscoveryQueuePanel()')
    page.evaluate('window.data=[{id:0,source_id:31}]')
    assert not page.evaluate('raijinRefreshDiscoveryQueuePanel()')
    assert page.locator('#discovery-job-7').count() == 1
    assert 'não foi encontrado' not in page.locator('#discovery-queue').inner_text()
