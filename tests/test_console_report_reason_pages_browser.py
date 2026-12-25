"""Real diagnostic renderer + bounded page navigation in local Chromium."""

import os
import json
from pathlib import Path

import pytest

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in local Chromium')


@pytest.fixture
def page():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/index.html').read_text()
    helpers='\n'.join(line for line in source.splitlines() if line.startswith(
        ('function restoreDiagnosisMessage(', 'function renderRestoreDiagnosis(', 'function waveReportText(')))
    asset=Path('app/static/wave-report-reason-pages.js').read_text()
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        current=browser.new_page()
        current.set_content('<div id="wave-report-modal"><div id="wave-report-content">'
            '<a download="wave-64-report.json">Baixar relatório JSON</a></div></div>')
        catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                  for locale in ('en-US','pt-BR')}
        current.evaluate(r"""catalogs=>{
          window.t=(key,values={})=>(catalogs[raijinLocale()][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
        }""",catalogs)
        current.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.escape=v=>String(v).replaceAll('<','&lt;');
          window.fmt=String;window.raijinLocale=()=> 'pt-BR';window.calls=[];window.reopens=[];
          window.report=async id=>reopens.push(id);
          window.reason=code=>({code,http_status:403,count:1,message:'message-'+code,sample_keys:['key-'+code]});
          window.data={wave_id:64,objects:4,restore_diagnosis:{action_required:true,summary:'Batch diagnosis',
            recommended_action:'Review',effective_accepted:0,unexpected_failed:4,pending_evidence:0,
            reasons:[reason('A'),reason('B')],reason_pagination:{attempt_id:15,limit:2,next:'cursor-1',complete:false}}};
          window.api=async (path,options)=>{calls.push({path,signal:!!options?.signal});
            return {items:[reason('C'),reason('D')],next:null}};
        }''')
        current.add_script_tag(content=helpers)
        current.add_script_tag(content=asset)
        current.evaluate('renderRestoreDiagnosis(data)')
        yield current
        browser.close()


def test_opening_does_not_fetch_pages_and_navigation_keeps_totals_and_bounded_rows(page):
    assert page.evaluate('calls.length')==0
    assert page.locator('.restore-diagnosis tbody tr').count()==2
    assert page.locator('.restore-diagnosis tbody td:first-child code').count()==2
    page.get_by_role('button',name='Próxima página de motivos').click()
    page.wait_for_function("document.querySelector('.wave-report-reason-page-status').textContent.includes('Página 2')")
    assert page.locator('.restore-diagnosis tbody tr').count()==2
    assert 'message-C' in page.locator('.restore-diagnosis tbody').inner_text()
    assert '4 falhas' in page.locator('.restore-diagnosis').inner_text()
    assert page.get_by_role('button',name='Próxima página de motivos').is_disabled()
    assert page.evaluate('calls[0].path')=='/api/waves/64/restore-attempts/15/reasons?cursor=cursor-1&limit=2'
    assert page.evaluate('calls[0].signal')
    page.get_by_role('button',name='Anterior',exact=True).click()
    assert page.evaluate('calls.length')==1
    assert 'message-A' in page.locator('.restore-diagnosis tbody').inner_text()
    assert 'página inicial' in page.locator('a[download="wave-64-report.json"]').inner_text()


def test_reason_page_waits_for_admission_and_preserves_rows(page):
    page.evaluate('''()=>{window.attempts=0;window.retry=null;const originalApi=api,set=window.setTimeout;Math.random=()=>0;
      window.setTimeout=(fn,ms,...args)=>ms===5000?(retry=fn,set(()=>{},ms)):set(fn,ms,...args);
      window.api=(path,options)=>{attempts++;window.optionsSeen=options;return attempts===1
        ?Promise.resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:5}}):originalApi(path,options)}}''')
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.get_by_role('button',name='Próxima página de motivos').click()
    page.wait_for_function('typeof retry === "function"')
    assert page.evaluate('optionsSeen.managedRead') is True
    assert 'message-A' in page.locator('.restore-diagnosis tbody').inner_text()
    page.evaluate('retry()')
    page.wait_for_function("document.querySelector('.wave-report-reason-page-status').textContent.includes('Página 2')")
    assert 'message-C' in page.locator('.restore-diagnosis tbody').inner_text()


def test_forward_and_previous_pages_use_cursors_not_automatic_history_downloads(page):
    page.evaluate('''() => {api=async path=>{calls.push(path);const second=path.includes('cursor-2');
      return {items:[reason(second?'E':'C'),reason(second?'F':'D')],next:second?null:'cursor-2'}}}''')
    page.get_by_role('button',name='Próxima página de motivos').click()
    page.wait_for_function("document.querySelector('.wave-report-reason-page-status').textContent.includes('Página 2')")
    page.get_by_role('button',name='Próxima página de motivos').click()
    page.wait_for_function("document.querySelector('.wave-report-reason-page-status').textContent.includes('Página 3')")
    assert page.locator('.restore-diagnosis tbody tr').count()==2
    page.get_by_role('button',name='Anterior',exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-reason-page-status').textContent.includes('Página 2')")
    assert page.evaluate('calls.length')==3
    page.get_by_role('button',name='Início',exact=True).click()
    assert 'message-A' in page.locator('.restore-diagnosis tbody').inner_text()
    assert page.evaluate('calls.length')==3


def test_conflict_preserves_current_rows_and_offers_a_readonly_report_reopen(page):
    page.evaluate("() => {api=async()=>{const error=Error('A evidência mudou');error.status=409;throw error}}")
    page.get_by_role('button',name='Próxima página de motivos').click()
    page.wait_for_function("document.querySelector('.wave-report-reason-page-status').textContent.includes('evidência mudou')")
    assert 'message-A' in page.locator('.restore-diagnosis tbody').inner_text()
    assert page.get_by_role('button',name='Próxima página de motivos').is_disabled()
    page.get_by_role('button',name='Reabrir relatório').click()
    assert page.evaluate('reopens')==[64]


@pytest.mark.parametrize('failure',["throw Object.assign(Error('Temporariamente indisponível'),{status:503})",
    "return {items:[null],next:null}"])
def test_transient_error_or_invalid_page_keeps_the_existing_page_and_cursor(page,failure):
    page.evaluate('() => {api=async()=>{'+failure+'}}')
    page.get_by_role('button',name='Próxima página de motivos').click()
    page.wait_for_function("!document.querySelector('.wave-report-reason-pages button:nth-child(3)').disabled")
    assert 'message-A' in page.locator('.restore-diagnosis tbody').inner_text()
    page.evaluate("() => {api=async()=>({items:[reason('C')],next:null})}")
    page.get_by_role('button',name='Próxima página de motivos').click()
    page.wait_for_function("document.querySelector('.wave-report-reason-page-status').textContent.includes('Página 2')")
    assert 'message-C' in page.locator('.restore-diagnosis tbody').inner_text()


def test_replaced_report_aborts_its_read_and_ignores_late_results(page):
    page.evaluate('''() => {api=(path,options)=>new Promise(resolve=>{window.resolvePage=resolve;window.signal=options.signal})}''')
    page.get_by_role('button',name='Próxima página de motivos').click()
    page.evaluate("document.querySelector('#wave-report-content').textContent='Another wave'")
    page.wait_for_function('signal.aborted')
    page.evaluate("resolvePage({items:[reason('late')],next:null})")
    assert page.locator('#wave-report-content').inner_text()=='Another wave'


def test_provider_messages_and_keys_are_inserted_as_text_not_html(page):
    page.evaluate('''() => {api=async()=>({items:[{...reason('C'),message:'<img id="unsafe-message" src=x>',
      sample_keys:['<img id="unsafe-key" src=x>']}],next:null})}''')
    page.get_by_role('button',name='Próxima página de motivos').click()
    page.wait_for_function("document.querySelector('.wave-report-reason-page-status').textContent.includes('Página 2')")
    assert page.locator('#unsafe-message,#unsafe-key').count()==0
    assert '<img id="unsafe-message"' in page.locator('.restore-diagnosis tbody').inner_text()


def test_visible_rows_and_back_history_remain_bounded_with_many_pages(page):
    page.evaluate('''() => {api=async path=>{calls.push(path);
      const n=Number(new URL(path,'http://test').searchParams.get('cursor').split('-')[1]);
      return {items:[reason('page-'+n)],next:'cursor-'+(n+1)}}}''')
    for number in range(2,27):
        page.get_by_role('button',name='Próxima página de motivos').click()
        page.wait_for_function("n=>document.querySelector('.wave-report-reason-page-status').textContent.startsWith('Página '+n+' ·')",arg=number)
        assert page.locator('.restore-diagnosis tbody tr').count()<=2
    for number in range(25,5,-1):
        page.get_by_role('button',name='Anterior',exact=True).click()
        page.wait_for_function("n=>document.querySelector('.wave-report-reason-page-status').textContent.startsWith('Página '+n+' ·')",arg=number)
    assert page.get_by_role('button',name='Anterior',exact=True).is_disabled()
    page.get_by_role('button',name='Início',exact=True).click()
    assert page.evaluate('calls.length')==45 and 'message-A' in page.locator('.restore-diagnosis tbody').inner_text()


def test_page_download_contains_only_the_loaded_page_and_its_explicit_continuation(page):
    page.get_by_role('button',name='Próxima página de motivos').click()
    page.wait_for_function("document.querySelector('.wave-report-reason-page-status').textContent.includes('Página 2')")
    with page.expect_download() as pending:page.get_by_role('button',name='Baixar página JSON').click()
    download=pending.value
    assert download.suggested_filename=='wave-64-attempt-15-reasons-page-2.json'
    value=json.loads(Path(download.path()).read_text())
    assert value['wave_id']==64 and value['attempt_id']==15 and value['page']==2
    assert [item['code'] for item in value['items']]==['C','D'] and value['next'] is None
    assert page.evaluate('calls.length')==1


def test_explicit_reopen_bypasses_only_its_report_cache_and_blocks_duplicate_clicks(page):
    page.evaluate('''() => {
      window.apiReadCache=new Map([['/api/waves/64/report','old'],['/api/sources','keep']]);
      window.report=id=>{reopens.push(id);return new Promise(resolve=>window.finishReopen=resolve)};
    }''')
    page.get_by_role('button',name='Reabrir relatório').click()
    assert page.get_by_role('button',name='Reabrir relatório').is_disabled()
    assert page.evaluate("!apiReadCache.has('/api/waves/64/report') && apiReadCache.get('/api/sources')==='keep'")
    assert page.evaluate('reopens')==[64]
    page.evaluate('finishReopen()')
    page.get_by_role('button',name='Reabrir relatório').wait_for(state='visible')
