"""Context-safe discovery changes reads and authorization prompts."""
import os
from pathlib import Path

import pytest
from test_async_inventory_browser import install_inventory_locale

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


@pytest.fixture
def page():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    start=html.index('let discoveryChangesController=null,discoveryChangesEpoch=0;')
    script=html[start:html.index('const loadSummaryBeforeRediscovery=loadSummary;',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="discovery-changes-modal" class="hidden"><div id="discovery-changes-content"></div></div>')
        page.clock.install()
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.selectedSource='7';window.raijinSelectedProjectId='1';window.escape=String;window.bytes=String;window.fmt=String;window.raijinLocale=()=> 'pt-BR';
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.apiCalls=[];window.api=(path,options={})=>{if(options.method==='POST'){apiCalls.push(path);return Promise.resolve({created:1})}
            return new Promise((resolve,reject)=>apiCalls.push({path,options,resolve,reject}))};
          window.ask=()=>new Promise(resolve=>window.finishApproval=resolve);window.say=()=>{};window.resetInventoryCursor=()=>{};
          window.loadSummary=window.loadInventory=window.loadWaves=window.loadEvents=async()=>{};
          window.row={object_key:'original',type:'MODIFIED',previous_size_bytes:1,current_size_bytes:2,detected_at:'2026-01-01T00:00:00Z',reprocessed_object_id:null};
          window.summary={source_id:7,destination_validation:{current_for_modified_changes:true}}}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        install_inventory_locale(page)
        confirmation=html.index('async function confirmLocalizedAction(')
        page.add_script_tag(content=html[confirmation:html.index('\n}',confirmation)+2])
        page.add_script_tag(content=html[html.index('function discoveryErrorText('):html.index('async function submitDiscovery(')])
        page.add_script_tag(content=script)
        yield page
        browser.close()


def test_waiting_modal_and_two_scoped_reads(page):
    page.evaluate('()=>{window.read=showDiscoveryChanges()}');page.wait_for_function('apiCalls.length===2')
    assert not page.locator('#discovery-changes-modal').evaluate("e=>e.classList.contains('hidden')")
    assert 'Carregando' in page.locator('#discovery-changes-content').inner_text()
    page.clock.fast_forward(120001)
    assert 'demorando' in page.locator('#discovery-changes-content').inner_text()
    page.clock.fast_forward(180000)
    assert 'continua pendente' in page.locator('#discovery-changes-content').inner_text()
    assert page.evaluate('apiCalls.every(call=>call.options.managedRead)')
    page.evaluate('apiCalls[0].resolve([row]);apiCalls[1].resolve(summary);read')
    assert 'original' in page.locator('#discovery-changes-content').inner_text()
    assert page.get_by_role('button',name='Preparar nova transferência').count()==1


def test_failed_changes_notice_switches_language_without_repeating_reads(page):
    page.evaluate('()=>{window.read=showDiscoveryChanges()}')
    page.wait_for_function('apiCalls.length===2')
    page.evaluate("apiCalls[0].reject(Error('S3 response'));apiCalls[1].resolve(summary);read")
    assert 'Não foi possível carregar as alterações' in page.locator('#discovery-changes-content').inner_text()
    page.evaluate("inventoryLocale='en-US';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
    assert 'Could not load changes: S3 response' in page.locator('#discovery-changes-content').inner_text()
    assert page.evaluate('apiCalls.length')==2


def test_closing_cancels_both_reads_and_discards_late_results(page):
    page.evaluate('()=>{window.old=showDiscoveryChanges()}');page.wait_for_function('apiCalls.length===2')
    page.evaluate('closeDiscoveryChangesModal()')
    assert page.evaluate('apiCalls.every(call=>call.options.signal.aborted)')
    page.evaluate('()=>{window.current=showDiscoveryChanges()}');page.wait_for_function('apiCalls.length===4')
    page.evaluate("apiCalls[2].resolve([{...row,object_key:'current'}]);apiCalls[3].resolve(summary);current")
    page.evaluate('apiCalls[0].resolve([row]);apiCalls[1].resolve(summary);old')
    assert 'current' in page.locator('#discovery-changes-content').inner_text()
    assert 'original' not in page.locator('#discovery-changes-content').inner_text()


def test_context_change_during_approval_never_reprocesses_other_source(page):
    page.evaluate('()=>{window.read=showDiscoveryChanges()}');page.wait_for_function('apiCalls.length===2')
    page.evaluate('apiCalls[0].resolve([row]);apiCalls[1].resolve(summary);read')
    page.evaluate('()=>{window.action=reprocessModifiedDiscoveryObjects()}');page.wait_for_function('typeof finishApproval === "function"')
    page.evaluate("selectedSource='8';document.dispatchEvent(new Event('raijin:source-changed'));finishApproval(true);action")
    assert page.evaluate("apiCalls.filter(call=>typeof call==='string').length")==0
    assert page.locator('#discovery-changes-modal').evaluate("e=>e.classList.contains('hidden')")


def test_confirmed_action_uses_reviewed_source(page):
    page.evaluate('()=>{window.read=showDiscoveryChanges()}');page.wait_for_function('apiCalls.length===2')
    page.evaluate('apiCalls[0].resolve([row]);apiCalls[1].resolve(summary);read')
    page.evaluate('()=>{window.action=reprocessModifiedDiscoveryObjects()}');page.wait_for_function('typeof finishApproval === "function"')
    page.evaluate('finishApproval(true);action')
    assert page.evaluate("apiCalls.filter(call=>typeof call==='string')")==['/api/sources/7/discovery-changes/reprocess-modified']
    assert page.locator('#discovery-changes-modal').evaluate("e=>e.classList.contains('hidden')")


def test_invalid_or_failed_response_never_enables_reprocess(page):
    page.evaluate('()=>{window.read=showDiscoveryChanges()}');page.wait_for_function('apiCalls.length===2')
    page.evaluate('apiCalls[0].resolve([row]);apiCalls[1].resolve({...summary,source_id:8});read')
    assert 'incompatível' in page.locator('#discovery-changes-content').inner_text()
    assert page.get_by_role('button',name='Preparar nova transferência').count()==0


def test_unknown_validation_is_not_reported_as_confirmed_failure(page):
    page.evaluate('()=>{window.read=showDiscoveryChanges()}');page.wait_for_function('apiCalls.length===2')
    page.evaluate('apiCalls[0].resolve([row]);apiCalls[1].resolve({source_id:7});read')
    assert 'Estado da validação OCI indisponível' in page.locator('#discovery-changes-content').inner_text()
    assert page.get_by_role('button',name='Preparar nova transferência').count()==0
