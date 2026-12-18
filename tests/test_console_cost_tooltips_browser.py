"""Cost hints use the shared read admission and reject stale contexts."""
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
        page.set_content('<button id="wave" class="cost-action">Wave</button><button id="source" class="cost-action">Source</button>')
        page.evaluate('''() => {
          window.selectedSource='1'; window.calls=[];
          window.costTooltip=data=>`cost:${data.total}`;
          window.api=(path,options)=>new Promise((resolve,reject)=>{
            calls.push({path,options,resolve});
            options.signal.addEventListener('abort',()=>reject(new DOMException('cancelled','AbortError')));
          });
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        html = Path('app/static/index.html').read_text()
        helper = html.split('const costTooltipFlights=new Map();', 1)[1].split('function addWaveCostButtons()', 1)[0]
        source = html.split('async function loadSourceCostTooltip(button)', 1)[1].split('\nfunction addSourceCostButton()', 1)[0]
        page.add_script_tag(content='const costTooltipFlights=new Map();' + helper +
                            '\nasync function loadSourceCostTooltip(button)' + source)
        yield page
        browser.close()


def test_tooltip_coalesces_and_uses_managed_read(page):
    page.evaluate('''()=>{const b=document.querySelector('#wave');
      void loadWaveCostTooltip(b,42);void loadWaveCostTooltip(b,42)}''')
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].options.managedRead') is True
    assert page.evaluate('calls[0].path') == '/api/waves/42/cost-estimate'
    page.evaluate('calls[0].resolve({total:12})')
    page.wait_for_function("document.querySelector('#wave').dataset.costLoaded==='true'")
    assert page.locator('#wave').get_attribute('data-cost-help') == 'cost:12'


def test_source_change_aborts_and_does_not_apply_old_result(page):
    page.evaluate("void loadSourceCostTooltip(document.querySelector('#source'))")
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{selectedSource='2';document.dispatchEvent(new CustomEvent('raijin:source-changed'));
      calls[0].resolve({total:1});void loadSourceCostTooltip(document.querySelector('#source'))}''')
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[0].options.signal.aborted') is True
    assert page.evaluate('calls[1].path') == '/api/sources/2/cost-estimate?summary_only=true'
    page.evaluate('calls[1].resolve({total:2})')
    page.wait_for_function("document.querySelector('#source').dataset.costLoaded==='true'")
    assert page.locator('#source').get_attribute('data-cost-help') == 'cost:2'


def test_waiting_response_is_retried_and_cancellation_clears_pending(page):
    page.evaluate('''()=>{const timer=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000&&ms<7000?(window.retryHint=fn,timer(()=>{},ms)):timer(fn,ms,...args);
      void loadWaveCostTooltip(document.querySelector('#wave'),42)}''')
    page.wait_for_function('calls.length===1')
    page.evaluate("calls[0].resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:5}})")
    page.wait_for_function('typeof retryHint==="function"')
    page.evaluate('retryHint()')
    page.wait_for_function('calls.length===2')
    page.evaluate("cancelCostTooltip(document.querySelector('#wave'))")
    assert page.evaluate('calls[1].options.signal.aborted') is True
    assert 'Posicione' in page.locator('#wave').get_attribute('data-cost-help')
    page.evaluate("void loadWaveCostTooltip(document.querySelector('#wave'),42)")
    page.wait_for_function('calls.length===3')
    page.evaluate('calls[2].resolve({total:3})')
    page.wait_for_function("document.querySelector('#wave').dataset.costLoaded==='true'")
    assert page.locator('#wave').get_attribute('data-cost-help') == 'cost:3'


def test_leaving_tooltip_aborts_inflight_read(page):
    page.evaluate("void loadWaveCostTooltip(document.querySelector('#wave'),42)")
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>document.querySelector('#wave').dispatchEvent(
      new MouseEvent('mouseout',{bubbles:true,relatedTarget:document.body}))''')
    assert page.evaluate('calls[0].options.signal.aborted') is True


def test_hiding_tab_aborts_inflight_read(page):
    page.evaluate("void loadWaveCostTooltip(document.querySelector('#wave'),42)")
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{Object.defineProperty(document,'hidden',{configurable:true,value:true});
      document.dispatchEvent(new Event('visibilitychange'))}''')
    assert page.evaluate('calls[0].options.signal.aborted') is True


def test_clicking_detail_aborts_redundant_hint(page):
    page.evaluate("void loadWaveCostTooltip(document.querySelector('#wave'),42)")
    page.wait_for_function('calls.length===1')
    page.locator('#wave').click()
    assert page.evaluate('calls[0].options.signal.aborted') is True
