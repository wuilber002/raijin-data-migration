"""Inventory pages remain visible and safe while a new read is pending."""
import json
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_inventory_locale(page):
    catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
              for locale in ('en-US','pt-BR')}
    page.evaluate("""catalogs=>{
      window.inventoryLocale='pt-BR';
      window.t=(key,values={})=>(catalogs[inventoryLocale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      window.uiText=key=>catalogs[inventoryLocale][key]||key;
    }""",catalogs)
    page.add_script_tag(content="function inventoryText(key,values){return window.t('migrationInventory.'+key,values)}")


@pytest.fixture
def inventory():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    helper = html[html.index('let inventoryRequestController=null;'):html.index("document.addEventListener('raijin:source-changed',cancelInventoryRead)")]
    start = html.index('async function loadInventory(){')
    function = html[start:html.index('async function openDiscoveredObjectsModal()', start)]
    filter_fn = next(line for line in html.splitlines() if line.startswith('async function applyInventoryFilter()'))
    page_fn = next(line for line in html.splitlines() if line.startswith('async function changeInventoryPage('))
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        fields = ''.join(f'<input id="inventory-{name}" value="{value}">' for name,value in [
            ('page-size','10'),('search',''),('prefix',''),('storage-class',''),('state',''),
            ('archive-status',''),('oci-status',''),('min-size',''),('max-size','')])
        page.set_content('<div id="discovered-objects-modal">'+fields+'<div id="inventory">Preparando…</div></div>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.selectedSource='7';window.raijinSelectedProjectId='1';
          window.inventoryCursor=null;window.inventoryCursorHistory=[];window.inventoryNextCursor=null;window.inventoryPage=0;
          window.resetInventoryCursor=()=>{inventoryCursor=null;inventoryCursorHistory=[];inventoryNextCursor=null;inventoryPage=0};
          window.apiReadCache=new Map();window.projectScopedPath=p=>p;window.bytes=String;window.fmt=String;window.escape=String;
          window.calls=[];window.api=(path,options)=>new Promise((resolve,reject)=>{calls.push({path,options,resolve,reject});
            options.signal.addEventListener('abort',()=>reject(new DOMException('cancelled','AbortError')))});
          window.result={items:[{id:1,key:'objeto-antigo',size_bytes:1,storage_class:'STANDARD',state:'DISCOVERED'}],
            next_cursor:{object_key:'objeto-antigo',id:1},search:'',prefix:'',storage_class:'',state:'',archive_status:'',oci_status:'',min_size_bytes:0,max_size_bytes:0};
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        install_inventory_locale(page)
        page.add_script_tag(content=helper+'\n'+function+'\n'+filter_fn+'\n'+page_fn)
        yield page
        browser.close()


def test_inventory_waits_for_late_first_page_without_count(inventory):
    inventory.clock.install()
    inventory.evaluate('() => {window.read=loadInventory()}')
    inventory.wait_for_function('calls.length===1')
    assert 'include_total=false' in inventory.evaluate('calls[0].path')
    assert inventory.evaluate('calls[0].options.managedRead')
    assert inventory.evaluate('calls[0].options.readTimeoutMs') == 0
    inventory.clock.fast_forward(120001)
    assert 'ainda' in inventory.get_by_role('status').inner_text()
    assert not inventory.evaluate('calls[0].options.signal.aborted')
    inventory.clock.fast_forward(180000)
    assert 'pendente' in inventory.get_by_role('status').inner_text()
    inventory.evaluate('calls[0].resolve(result);read')
    assert 'objeto-antigo' in inventory.locator('#inventory').inner_text()
    assert inventory.get_by_role('status').count() == 0


def test_inventory_relocalizes_current_page_with_no_new_queries(inventory):
    inventory.add_script_tag(path='app/static/button-tooltips.js')
    inventory.evaluate("""()=>{
      window.literal=new WeakSet();window.raijinExplicitLocale=node=>literal.add(node);
      result.items[0].key='Concluído';
      result.items[0].oci_status='PROVENANCE_MISMATCH';
      $('#inventory').style='max-height:40px;overflow:auto';
    }""")
    inventory.evaluate('()=>{window.read=loadInventory()}')
    inventory.wait_for_function('calls.length===1')
    inventory.evaluate('calls[0].resolve(result);read')
    assert 'Exibindo 1–1' in inventory.locator('#inventory').inner_text()
    button=inventory.locator('#inventory button[onclick="showObject(1)"]')
    button.focus()
    assert not button.get_attribute('title')
    assert button.get_attribute('aria-describedby')=='raijin-button-tooltip'
    assert 'Ver detalhes do objeto' in inventory.locator('#raijin-button-tooltip').inner_text()
    inventory.evaluate("$('#inventory').scrollTop=12")
    inventory.evaluate("inventoryLocale='en-US';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
    assert 'Showing objects 1–1' in inventory.locator('#inventory').inner_text()
    assert 'Provenance mismatch' in inventory.locator('#inventory').inner_text()
    assert button.inner_text() == 'Concluído'
    assert button.evaluate('node=>literal.has(node)')
    assert inventory.evaluate("$('#inventory').scrollTop")==12
    assert 'View object details' in inventory.locator('#raijin-button-tooltip').inner_text()
    assert button.evaluate('node=>node===document.activeElement')
    assert inventory.evaluate('calls.length') == 1


def test_invalid_size_is_local_and_retranslated_without_a_request(inventory):
    inventory.fill('#inventory-min-size','5')
    inventory.fill('#inventory-max-size','2')
    inventory.evaluate('applyInventoryFilter()')
    assert 'faixa válida' in inventory.get_by_role('status').inner_text()
    assert inventory.evaluate('inventoryRequestController===null')
    inventory.evaluate("inventoryLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Enter a valid size range in MiB.' in inventory.get_by_role('status').inner_text()
    assert inventory.input_value('#inventory-min-size')=='5'
    assert inventory.evaluate('calls.length')==0


def test_hidden_inventory_does_not_start_read_and_reopening_loads_page(inventory):
    inventory.evaluate("document.querySelector('#discovered-objects-modal').classList.add('hidden')")
    inventory.evaluate('loadInventory()')
    assert inventory.evaluate('calls.length')==0
    inventory.evaluate("document.querySelector('#discovered-objects-modal').classList.remove('hidden')")
    inventory.evaluate('()=>{window.read=loadInventory()}')
    inventory.wait_for_function('calls.length===1')
    inventory.evaluate('calls[0].resolve(result);read')
    assert 'objeto-antigo' in inventory.locator('#inventory').inner_text()


def test_failed_new_filter_keeps_previous_page_and_disables_old_navigation(inventory):
    inventory.evaluate('() => {window.read=loadInventory()}')
    inventory.wait_for_function('calls.length===1')
    inventory.evaluate('calls[0].resolve(result);read')
    inventory.fill('#inventory-search','novo')
    inventory.evaluate('() => {window.read=applyInventoryFilter()}')
    inventory.wait_for_function('calls.length===2')
    assert 'resultados anteriores' in inventory.get_by_role('status').inner_text()
    assert inventory.locator('#inventory button[onclick^="changeInventoryPage"]').last.is_disabled()
    inventory.evaluate("calls[1].reject(Object.assign(Error('Invalid archive status filter'),{status:422}));read")
    assert 'objeto-antigo' in inventory.locator('#inventory').inner_text()
    assert 'Resultados anteriores preservados' in inventory.get_by_role('status').inner_text()
    assert 'Filtro de subtier arquivado inválido.' in inventory.get_by_role('status').inner_text()
    inventory.evaluate("inventoryLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Invalid archive status filter.' in inventory.get_by_role('status').inner_text()
    assert inventory.locator('#inventory button[onclick^="changeInventoryPage"]').last.is_disabled()


def test_cancelled_source_cannot_paint_late_inventory(inventory):
    inventory.evaluate('() => {window.read=loadInventory()}')
    inventory.wait_for_function('calls.length===1')
    inventory.evaluate("selectedSource='8';cancelInventoryRead()")
    assert inventory.evaluate('calls[0].options.signal.aborted')
    inventory.evaluate('calls[0].resolve(result);read')
    assert 'objeto-antigo' not in inventory.locator('#inventory').inner_text()


def test_failed_page_can_be_retried_without_losing_previous_page(inventory):
    inventory.evaluate('() => {window.read=loadInventory()}')
    inventory.wait_for_function('calls.length===1')
    inventory.evaluate('calls[0].resolve(result);read')
    inventory.evaluate('() => {window.read=changeInventoryPage(1)}')
    inventory.wait_for_function('calls.length===2')
    inventory.evaluate("calls[1].reject(Error('falha real'));read")
    assert 'objeto-antigo' in inventory.locator('#inventory').inner_text()
    assert inventory.evaluate('inventoryPage') == 0
    assert inventory.locator('#inventory button[onclick^="changeInventoryPage"]').last.is_enabled()
    inventory.evaluate('() => {window.read=changeInventoryPage(1)}')
    inventory.wait_for_function('calls.length===3')
    assert 'after_id=1' in inventory.evaluate('calls[2].path')


@pytest.mark.parametrize('bad',[{'items':None,'next_cursor':None},
    {'items':[{'id':'1);alert(1)','key':'invalid'}],'next_cursor':None},
    {'items':[{'id':2,'key':'invalid','wave_id':'<img>'}],'next_cursor':None},
    {'items':[],'next_cursor':{'object_key':'x','id':'invalid'}}])
def test_invalid_page_preserves_table_and_retry_cursor(inventory,bad):
    inventory.evaluate('()=>{window.read=loadInventory()}');inventory.wait_for_function('calls.length===1')
    inventory.evaluate('calls[0].resolve(result);read')
    inventory.evaluate('()=>{window.read=changeInventoryPage(1)}');inventory.wait_for_function('calls.length===2')
    inventory.evaluate('(bad)=>{calls[1].resolve(bad)}',bad);inventory.evaluate('read')
    assert 'objeto-antigo' in inventory.locator('#inventory').inner_text()
    assert 'incompatível' in inventory.get_by_role('status').inner_text()
    inventory.evaluate("inventoryLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Invalid inventory page response.' in inventory.get_by_role('status').inner_text()
    assert 'Previous results retained.' in inventory.get_by_role('status').inner_text()
    assert inventory.evaluate('calls.length')==2
    assert inventory.evaluate('inventoryPage')==0
    assert inventory.evaluate('inventoryNextCursor.id')==1
    assert inventory.locator('#inventory button[onclick^="changeInventoryPage"]').last.is_enabled()
    inventory.evaluate('()=>{window.read=changeInventoryPage(1)}');inventory.wait_for_function('calls.length===3')
    assert 'after_id=1' in inventory.evaluate('calls[2].path')


def test_inventory_storage_class_read_is_managed_and_old_context_is_cancelled():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    helper=html[html.index('let inventorySummaryController=null;'):html.index('let inventoryRenderedData=null')]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="discovered-objects-modal"><select id="inventory-storage-class"><option value="">Todas</option></select></div>')
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.escape=String;window.selectedSource='7';window.raijinSelectedProjectId='1';
          window.calls=[];window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}))}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        install_inventory_locale(page)
        page.add_script_tag(content=helper)
        page.evaluate("loadInventoryStorageClasses('7')")
        page.wait_for_function('calls.length===1')
        assert page.evaluate('calls[0].options.managedRead')
        page.evaluate("raijinSelectedProjectId='2';document.dispatchEvent(new Event('raijin:project-changed'));loadInventoryStorageClasses('7')")
        page.wait_for_function('calls.length===2')
        assert page.evaluate('calls[0].options.signal.aborted')
        page.evaluate("calls[1].resolve({storage_classes:['STANDARD']})")
        page.wait_for_function("document.querySelector('#inventory-storage-class').textContent.includes('STANDARD')")
        page.evaluate("calls[0].resolve({storage_classes:['STALE']})")
        page.wait_for_timeout(100)
        assert 'STALE' not in page.locator('#inventory-storage-class').inner_text()
        page.evaluate("loadInventoryStorageClasses('7')")
        page.wait_for_function('calls.length===3')
        page.evaluate("cancelInventorySummaryRead();document.querySelector('#discovered-objects-modal').classList.add('hidden')")
        assert page.evaluate('calls[2].options.signal.aborted')
        browser.close()


def test_inventory_storage_class_read_retries_managed_wait():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    helper=html[html.index('let inventorySummaryController=null;'):html.index('let inventoryRenderedData=null')]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="discovered-objects-modal"><select id="inventory-storage-class"><option value="">Todas</option></select></div>')
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.escape=String;window.selectedSource='7';window.raijinSelectedProjectId='1';
          const timer=window.setTimeout;window.setTimeout=(fn,ms,...args)=>{if(ms===5000){window.resumeClasses=fn;return timer(()=>{},ms)}return timer(fn,ms,...args)};Math.random=()=>0;
          window.reads=0;window.api=async()=>++reads===1?{raijin_async_read:{state:'WAITING',retry_after_seconds:5}}:{storage_classes:['DEEP_ARCHIVE']}}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        install_inventory_locale(page)
        page.add_script_tag(content=helper)
        page.evaluate("loadInventoryStorageClasses('7')")
        page.wait_for_function('typeof resumeClasses === "function"')
        assert page.evaluate('reads')==1
        page.evaluate('resumeClasses()')
        page.wait_for_function("document.querySelector('#inventory-storage-class').textContent.includes('DEEP_ARCHIVE')")
        assert page.evaluate('reads')==2
        browser.close()


def test_inventory_class_feedback_distinguishes_wait_and_failure():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    helper=html[html.index('let inventorySummaryController=null;'):html.index('let inventoryRenderedData=null')]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="discovered-objects-modal"><select id="inventory-storage-class"><option value="">Todas</option></select><div id="inventory">Objeto existente</div></div>')
        page.clock.install()
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.escape=String;window.selectedSource='7';window.raijinSelectedProjectId='1';
          window.api=()=>new Promise((resolve,reject)=>window.failClasses=reject)}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        install_inventory_locale(page)
        page.add_script_tag(content=helper)
        page.evaluate("loadInventoryStorageClasses('7')")
        page.wait_for_function('typeof failClasses === "function"')
        assert 'Carregando classes' in page.locator('[data-inventory-classes-status]').inner_text()
        page.clock.fast_forward(120001)
        assert 'demorando' in page.locator('[data-inventory-classes-status]').inner_text()
        page.clock.fast_forward(180000)
        assert 'continua pendente' in page.locator('[data-inventory-classes-status]').inner_text()
        page.evaluate("failClasses(Error('unavailable'))")
        page.wait_for_function("document.querySelector('[data-inventory-classes-status]').textContent.includes('Não foi possível')")
        assert page.locator('#inventory').inner_text()=='Objeto existente'
        page.evaluate('cancelInventorySummaryRead()')
        assert page.locator('[data-inventory-classes-status]').count()==0
        browser.close()
