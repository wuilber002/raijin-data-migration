"""Real pricing form and coordinator; simulated HTTP and no cloud actions."""
import os
from pathlib import Path

import pytest
from test_console_panel_reads_browser import page

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium")


@pytest.fixture
def prices(page):
    html = Path("app/static/index.html").read_text()
    page.set_content(next(line for line in html.splitlines() if 'id="public-pricing-modal"' in line)
                     + '<div id="settings-topic-modal"><div id="global-pricing-status"></div></div>')
    page.evaluate("""()=>{
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.costRateLabels={aws_one:'First',aws_two:'Second'};
      window.tierLabelMarkup=window.escape=String;
      window.costEstimationEnabled=true;
      window.prices=[{aws_region:'east',rates:{},display_rates:{aws_one:0},currency:'USD',
         fetched_at:'2026-12-18T00:00:00Z'},{aws_region:'west'}];
      window.toggle=$('#public-pricing-include-outbound');
      window.rates=$('#public-pricing-content');
      window.get=path=>calls.find(c=>c.path===path);
    }""")
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.add_script_tag(content=html[html.index('async function confirmLocalizedAction('):html.index('function openAwsSecretTemplateModal(')])
    for prefix in ['const modalStack=[];', 'function closePublicPricingModal()']:
        page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith(prefix)))
    page.add_script_tag(content=html[html.index('let collectedPublicPricing='):html.index('async function saveCostPricing(')])
    page.add_script_tag(content=html[html.index('function formatPricingRefresh('):html.index('function syncAwsPricingActions(')])
    return page


def test_modal_shared_prices_independent_settings_and_retained_region(prices):
    p = prices
    p.evaluate('()=>{void loadGlobalAwsPricing();void showCollectedPublicPricing();void showCollectedPublicPricing()}')
    p.wait_for_function('calls.length===2')
    assert p.evaluate("!$('#public-pricing-modal').classList.contains('hidden') && toggle.indeterminate && toggle.disabled")
    p.evaluate("get('/api/global-aws-pricing').resolve(prices)")
    p.wait_for_function("rates.textContent.includes('confirmada como zero')")
    assert '—' in p.inner_text('#public-pricing-content')
    assert 'east' in p.inner_text('#global-pricing-status')
    p.evaluate("get('/api/settings').reject(new Error('offline'))")
    p.wait_for_function("$('#public-pricing-outbound-status').textContent.includes('indisponível')")
    assert p.evaluate('toggle.disabled && toggle.indeterminate && calls.length===2')
    p.select_option('#public-pricing-region','west')
    p.evaluate("()=>{closePublicPricingModal();calls.length=0;void showCollectedPublicPricing()}")
    p.wait_for_function('calls.length===2')
    p.evaluate("get('/api/settings').resolve({cost_include_aws_transfer_out:false})")
    p.evaluate("get('/api/global-aws-pricing').reject(new Error('offline'))")
    p.wait_for_function("$('#public-pricing-read-status').textContent.includes('Confira sua conexão')")
    assert p.evaluate("!toggle.disabled && !toggle.checked && $('#public-pricing-region').value==='west'")
    assert 'Última leitura' in p.inner_text('#public-pricing-read-status')


@pytest.mark.parametrize('shared', [True,False])
def test_close_cancels_only_unshared_transports(prices, shared):
    p = prices
    p.evaluate('shared=>{if(shared)void loadGlobalAwsPricing();void showCollectedPublicPricing()}', shared)
    p.wait_for_function('calls.length===2')
    p.evaluate('closePublicPricingModal()')
    assert p.evaluate("get('/api/settings').options.signal.aborted")
    assert p.evaluate("get('/api/global-aws-pricing').options.signal.aborted") is not shared
    p.evaluate("get('/api/global-aws-pricing').resolve(prices)")
    if shared:
        p.wait_for_function("$('#global-pricing-status').textContent.includes('east')")
    assert p.evaluate("!rates.textContent && $('#public-pricing-modal').classList.contains('hidden')")


def test_shared_settings_and_reopen_during_uncertain_write(prices):
    p = prices
    p.evaluate("""()=>{
      $('#settings-topic-modal').classList.add('hidden');
      void loadGlobalAwsPricing();
      void readRuntimeSettings(new AbortController().signal);
      void showCollectedPublicPricing();
    }""")
    p.wait_for_function('calls.length===2')
    assert p.evaluate('priceStatusRead===null')
    p.evaluate("get('/api/settings').resolve({cost_include_aws_transfer_out:true})")
    p.evaluate("get('/api/global-aws-pricing').resolve(prices)")
    p.wait_for_function('!toggle.disabled && toggle.checked')
    p.evaluate("""()=>{
      calls.length=0;
      void saveGlobalOutboundCostOption(false);
      closePublicPricingModal();
      void showCollectedPublicPricing();
    }""")
    p.wait_for_function("calls.length===2")
    assert p.evaluate("toggle.disabled && !get('/api/settings')")
    p.evaluate("get('/api/global-aws-pricing/outbound').reject(new Error('offline'))")
    p.wait_for_function("calls.length===3")
    p.evaluate("get('/api/settings').resolve({cost_include_aws_transfer_out:false})")
    p.wait_for_function('!toggle.disabled && !toggle.checked')


def test_refresh_supersedes_modal_read(prices):
    p = prices
    p.evaluate("""()=>{
      window.ask=async()=>true;
      window.say=()=>{};
      document.body.insertAdjacentHTML('beforeend','<div id="global-pricing-settings"><button></button></div>');
      void showCollectedPublicPricing();
      void refreshGlobalAwsPricing();
    }""")
    p.wait_for_function('calls.length===3')
    p.evaluate("get('/api/global-aws-pricing/refresh').resolve({refreshed:1})")
    p.wait_for_function("$('#public-pricing-read-status').textContent.includes('Reabra')")
    p.evaluate("get('/api/global-aws-pricing').resolve(prices)")
    p.wait_for_function('calls.length===4')
    p.evaluate("calls[3].resolve([{aws_region:'new'}])")
    p.wait_for_function("$('#global-pricing-status').textContent.includes('new')")
    assert p.evaluate("!rates.textContent && $('#public-pricing-read-status').textContent.includes('Reabra')")
