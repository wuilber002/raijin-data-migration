"""Object detail keeps identity and releases its local read on close."""
import os
from pathlib import Path

import pytest
from test_async_inventory_browser import install_inventory_locale

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


@pytest.fixture
def page():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    helper=html[html.index('let objectDetailController=null;'):html.index('async function loadWaves',html.index('let objectDetailController=null;'))]
    close=next(line for line in html.splitlines() if line.startswith('function closeObjectDetailModal()'))
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="object-detail-modal" class="hidden"><h2 id="object-detail-title"></h2><div id="object-detail-content"></div></div>')
        page.clock.install()
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.selectedSource='7';window.raijinSelectedProjectId='1';
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.bytes=String;window.escape=String;window.raijinLocale=()=> 'pt-BR';window.calls=[];
          window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
          window.detail=id=>({id,source_id:7,key:'key-'+id,state:'DISCOVERED',size_bytes:10,integrity:{},metadata:{},tags:{}})}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        install_inventory_locale(page)
        page.add_script_tag(content=close+'\n'+helper)
        yield page
        browser.close()


@pytest.mark.parametrize('integrity,english,portuguese', [
    ({},'Pending','Pendente'),
    ({'verified_at':'2026-12-15T18:00:00Z'},'Verified on 12/15/2026','Verificado em 15/12/2026'),
    ({'error':'Mismatch #17'},'Failed: Mismatch #17','Falha: Mismatch #17'),
])
def test_open_object_details_switch_languages_from_the_same_response(page,integrity,english,portuguese):
    page.evaluate("""()=>{
      window.raijinLocale=()=>inventoryLocale;
      window.change=value=>{inventoryLocale=value;document.dispatchEvent(new Event('raijin:language-changed'))};
      window.read=showObject(11)
    }""")
    page.wait_for_function('calls.length===1')
    page.evaluate("change('en-US')")
    assert 'Loading details' in page.locator('#object-detail-content').inner_text()
    page.evaluate("""integrity=>calls[0].resolve({...detail(11),key:'Concluído',integrity,
      metadata:{name:'Concluído'},storage_class:'STANDARD'})""",integrity)
    page.evaluate('read')
    body=page.locator('#object-detail-content')
    assert english in body.inner_text()
    assert 'Storage class: STANDARD' in body.inner_text()
    assert body.locator('h3').all_text_contents()==['Integrity','Metadata','Tags']
    assert page.locator('#object-detail-title').inner_text()=='Object detail: Concluído'
    page.evaluate("change('pt-BR')")
    assert portuguese in body.inner_text()
    assert 'Classe de armazenamento: STANDARD' in body.inner_text()
    assert 'Concluído' in body.locator('pre').first.inner_text()
    assert page.evaluate('calls.length')==1


def test_detail_opens_immediately_and_distinguishes_wait_from_failure(page):
    page.evaluate('()=>{window.read=showObject(11)}')
    page.wait_for_function('calls.length===1')
    assert not page.locator('#object-detail-modal').evaluate("e=>e.classList.contains('hidden')")
    assert 'Carregando' in page.locator('#object-detail-content').inner_text()
    assert page.evaluate("calls[0].options.readTimeoutMs") == 0
    page.clock.fast_forward(120001)
    assert 'demorando' in page.locator('#object-detail-content').inner_text()
    page.clock.fast_forward(180000)
    assert 'continua pendente' in page.locator('#object-detail-content').inner_text()
    page.evaluate('calls[0].resolve(detail(11));read')
    assert 'key-11' in page.locator('#object-detail-content').inner_text()
    page.evaluate('()=>{window.read=showObject(12)}')
    page.wait_for_function('calls.length===2')
    page.evaluate("calls[1].reject(Error('falha real'));read")
    assert 'falha real' in page.locator('#object-detail-content').inner_text()


def test_detail_close_or_context_change_discards_late_response(page):
    page.evaluate('()=>{window.first=showObject(11)}');page.wait_for_function('calls.length===1')
    page.evaluate('closeObjectDetailModal()')
    assert page.evaluate('calls[0].options.signal.aborted')
    page.evaluate('()=>{window.second=showObject(12)}');page.wait_for_function('calls.length===2')
    page.evaluate('calls[1].resolve(detail(12));second')
    page.evaluate('calls[0].resolve(detail(11));first')
    assert 'key-12' in page.locator('#object-detail-content').inner_text()
    assert 'key-11' not in page.locator('#object-detail-content').inner_text()
    page.evaluate("selectedSource='8';document.dispatchEvent(new Event('raijin:source-changed'))")
    assert page.locator('#object-detail-modal').evaluate("e=>e.classList.contains('hidden')")


def test_wrong_object_or_source_is_never_rendered(page):
    page.evaluate('()=>{window.read=showObject(11)}');page.wait_for_function('calls.length===1')
    page.evaluate('calls[0].resolve({...detail(11),source_id:8});read')
    assert 'incompatível' in page.locator('#object-detail-content').inner_text()
    page.evaluate("inventoryLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Invalid object response.' in page.locator('#object-detail-content').inner_text()
    assert 'key-11' not in page.locator('#object-detail-content').inner_text()
