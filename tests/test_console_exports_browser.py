"""Real Chromium component UX; all network/API responses are local fixtures."""
import os
from pathlib import Path
import re

import pytest

from console_freshness_browser import install_freshness

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in local Chromium')


@pytest.fixture
def page():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.route('**/*',lambda route:route.fulfill(content_type='text/html',body='''
          <style>.hidden{display:none!important}</style><div id="settings-menu-options"></div>
          <a id="export" href="/api/sources/11/report.csv">Exportar relatório consolidado CSV</a>
          <a id="inventory" href="/api/sources/11/inventory.csv">Inventário</a>'''))
        page.goto('https://raijin.test/')
        install_freshness(page)
        page.add_style_tag(content=re.search(r'<style>(.*?)</style>',Path('app/static/index.html').read_text(),re.S).group(1))
        page.add_style_tag(content=Path('app/static/console-exports.css').read_text())
        page.evaluate('''() => {
          window.raijinConsoleRole='OPERATOR';
          window.calls=[];window.rows=[];window.nextCursor=null;window.nextRows=[];
          window.cap={protocol:1,configured:true,accepting:true,kinds:['source-report'],ownership_mode:'USER'};
          window.item=(state='PREPARING',id='a'.repeat(32))=>({job_id:id,kind:'source-report',scope_id:'11',state,
            revision:'1',size_bytes:'9007199254740993',requested_at:'2026-12-05T12:00:00Z',expires_at:'2026-12-06T12:00:00Z',
            data_as_of:'2026-12-05T11:00:00Z',data_version:'9007199254740993',error_code:null});
          window.confirmations=[];window.confirmLocalizedAction=async render=>{confirmations.push(render());return true};
          window.api=async(path,options={})=>{
            const method=options.method||'GET';calls.push({path,method,body:options.body,headers:options.headers,signal:options.signal});
            if(path.endsWith('/capabilities'))return cap;
            if(path==='/api/console-exports'&&method==='POST'){
              if(window.deferCreate)return new Promise(resolve=>window.finishCreate=()=>{rows=[item()];resolve(rows[0])});
              rows=[item()];if(window.failCreate){window.failCreate=false;throw Error('Resposta de rede perdida')};return rows[0];
            }
            if(method==='POST'&&path.endsWith('/cancel')){rows=rows.map(row=>({...row,state:'CANCELLED'}));return {cancelled:true}};
            if(method==='DELETE'){rows=rows.map(row=>({...row,state:'EXPIRED'}));return {retiring:true}};
            if(path.includes('?'))return {protocol:1,items:path.includes('&after=')?nextRows:rows,next:path.includes('&after=')?null:nextCursor};
            return {...rows[0],wait_code:null};
          };
        }''')
        page.add_script_tag(content=Path('app/static/console-exports.js').read_text())
        yield page
        browser.close()


def modal(page):return page.locator('#console-exports-modal')
def state(page):return modal(page).locator('[role=status]')
def mutations(page):return page.evaluate("calls.filter(call=>call.method!=='GET')")


def test_escape_closes_only_exports_and_cancels_its_pending_read(page):
    handler=next(line for line in Path('app/static/index.html').read_text().splitlines()
                 if line.startswith("document.addEventListener('keydown',event=>{if(event.key!=='Escape')"))
    page.add_script_tag(content='''const modalStack=['#underlying-modal'];
      const underlying=document.createElement('div');underlying.id='underlying-modal';document.body.append(underlying);
      window.closeModal=id=>{document.querySelector(id).classList.add('hidden');modalStack.pop()};''')
    page.add_script_tag(content=handler)
    page.evaluate('''()=>{const original=window.api;window.api=(path,options={})=>{
      if(path.endsWith('/capabilities'))return new Promise(resolve=>window.pendingCapability={resolve,signal:options.signal});
      return original(path,options)};void RaijinConsoleExports.open();}''')
    page.wait_for_function('window.pendingCapability')
    page.keyboard.press('Escape')
    assert modal(page).evaluate("element=>element.classList.contains('hidden')")
    assert page.evaluate('pendingCapability.signal.aborted')
    assert not page.locator('#underlying-modal').evaluate("element=>element.classList.contains('hidden')")
    assert mutations(page)==[]


def test_export_reads_retry_without_creating_jobs_and_close_cancels(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{
      const original=window.api,timer=window.setTimeout;window.readAttempts={cap:0,list:0};
      window.setTimeout=(fn,ms,...args)=>timer(fn,ms>=5000&&ms<7000?40:ms,...args);
      window.api=async(path,options={})=>{
        const name=path.endsWith('/capabilities')?'cap':path.includes('?')?'list':null;
        if(name){if(!options.managedRead)throw Error('admissão não solicitada');
          if(++readAttempts[name]===1)return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
          if(readAttempts[name]===2){const e=Error('temporário');e.status=503;throw e}}
        return original(path,options);
      };
      rows=[item('READY')];RaijinConsoleExports.open();
    }''')
    page.wait_for_selector('#console-exports-modal tbody')
    assert page.evaluate('readAttempts')=={'cap':3,'list':3}
    assert mutations(page)==[]
    page.evaluate('''()=>{const original=window.api;window.oldAttempts=0;window.api=async(path,options={})=>{
      if(path.includes('?')){oldAttempts++;const e=Error('temporário');e.status=503;throw e}
      return original(path,options)} }''')
    modal(page).get_by_role('button',name='Atualizar estado').click()
    page.wait_for_function('oldAttempts>=1')
    modal(page).get_by_role('button',name='Fechar').click()
    page.wait_for_timeout(100)
    count=page.evaluate('oldAttempts')
    page.wait_for_timeout(120)
    assert page.evaluate('oldAttempts')==count
    assert mutations(page)==[]


def test_export_waiting_response_pauses_while_tab_hidden(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{
      window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      const original=window.api,timer=window.setTimeout;window.attempts=0;
      window.setTimeout=(fn,ms,...args)=>{if(ms>=5000&&ms<7000){window.resumeExport=fn;return timer(()=>{},ms)}return timer(fn,ms,...args)};
      window.api=async(path,options={})=>{
        if(path.endsWith('/capabilities')&&++attempts===1)return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
        return original(path,options);
      };rows=[item('READY')];RaijinConsoleExports.open();
    }''')
    page.wait_for_function('typeof resumeExport === "function"')
    page.evaluate("hiddenState=true;document.dispatchEvent(new Event('visibilitychange'));resumeExport()")
    page.wait_for_timeout(100)
    assert page.evaluate('attempts')==1
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_selector('#console-exports-modal tbody')
    assert page.evaluate('attempts')==2
    assert mutations(page)==[]


def test_export_read_waits_and_displays_late_result_without_cancelling(page):
    page.evaluate('''() => {
      window.deferredReads=[]; window.progressTimers={};
      const originalApi=window.api, originalTimer=window.setTimeout;
      window.setTimeout=(fn,delay,...args)=>{
        if(delay===120000||delay===300000){progressTimers[delay]=fn;return originalTimer(()=>{},delay)}
        return originalTimer(fn,delay,...args);
      };
      window.api=(path,options={})=>{
        if(path.endsWith('/capabilities')){
          window.capabilityOptions=options;
          return new Promise(resolve=>window.finishCapability=()=>resolve(cap));
        }
        if(path.includes('?')){
          window.listOptions=options;
          return new Promise(resolve=>window.finishList=()=>resolve({protocol:1,items:[item('READY')],next:null}));
        }
        return originalApi(path,options);
      };
      RaijinConsoleExports.open();
    }''')
    page.wait_for_function('window.finishCapability !== undefined')
    assert page.evaluate('capabilityOptions.readTimeoutMs') == 0
    page.evaluate('progressTimers[120000]()')
    assert 'demorando' in modal(page).locator('[data-export-read-progress]').inner_text()
    page.evaluate('progressTimers[300000]()')
    assert 'pendente' in modal(page).locator('[data-export-read-progress]').inner_text()
    page.evaluate('finishCapability()')
    page.wait_for_function('window.finishList !== undefined')
    assert page.evaluate('listOptions.readTimeoutMs') == 0
    page.evaluate('finishList()')
    page.wait_for_selector('#console-exports-modal tbody')
    assert 'Pronto para baixar' in modal(page).inner_text()
    assert modal(page).locator('[data-export-read-progress]').count() == 0


def test_export_refresh_keeps_previous_data_and_ignores_response_after_close(page):
    page.evaluate("rows=[item('READY')]; RaijinConsoleExports.open()")
    page.wait_for_selector('#console-exports-modal tbody')
    page.evaluate('''() => {
      const originalApi=window.api;
      window.api=(path,options={})=>path.includes('?')
        ?new Promise(resolve=>window.finishLate=()=>resolve({protocol:1,items:[item('FAILED')],next:null}))
        :originalApi(path,options);
    }''')
    modal(page).get_by_role('button',name='Atualizar estado').click()
    page.wait_for_function('window.finishLate !== undefined')
    assert 'Pronto para baixar' in modal(page).inner_text()
    modal(page).get_by_role('button',name='Fechar').click()
    page.evaluate('finishLate()')
    assert 'Pronto para baixar' in modal(page).inner_text()


def test_export_old_response_does_not_replace_reopened_modal(page):
    page.evaluate('''() => {
      const originalApi=window.api;let listReads=0;
      window.api=(path,options={})=>{
        if(path.includes('?')){
          if(++listReads===1)return new Promise(resolve=>window.finishOld=()=>resolve({protocol:1,items:[item('FAILED')],next:null}));
          return Promise.resolve({protocol:1,items:[item('READY')],next:null});
        }
        return originalApi(path,options);
      };
      RaijinConsoleExports.open();
    }''')
    page.wait_for_function('window.finishOld !== undefined')
    modal(page).get_by_role('button',name='Fechar').click()
    page.evaluate('void RaijinConsoleExports.open()')
    page.wait_for_selector('#console-exports-modal tbody')
    page.evaluate('finishOld()')
    assert 'Pronto para baixar' in modal(page).inner_text()
    assert 'Falha' not in modal(page).inner_text()


def test_export_duplicate_refresh_shares_pending_read(page):
    page.evaluate("rows=[item('READY')]; RaijinConsoleExports.open()")
    page.wait_for_selector('#console-exports-modal tbody')
    page.evaluate('''() => {
      const originalApi=window.api;window.listCalls=0;
      window.api=(path,options={})=>{
        if(path.includes('?')){listCalls++;return new Promise(resolve=>window.finishShared=()=>resolve({protocol:1,items:[item('READY')],next:null}))}
        return originalApi(path,options);
      };
    }''')
    refresh=modal(page).get_by_role('button',name='Atualizar estado')
    refresh.click()
    refresh.click()
    assert page.evaluate('listCalls') == 1
    page.evaluate('finishShared()')
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('Estado consultado')")


def test_export_page_change_does_not_share_or_publish_old_read(page):
    page.evaluate("rows=[item('READY')]; nextCursor='next-token'; RaijinConsoleExports.open()")
    page.wait_for_selector('#console-exports-modal tbody')
    page.evaluate('''() => {
      const originalApi=window.api;
      window.api=(path,options={})=>{
        if(path.includes('?')&&!path.includes('&after='))
          return new Promise(resolve=>window.finishOldPage=()=>resolve({protocol:1,items:[item('FAILED')],next:null}));
        if(path.includes('&after='))return Promise.resolve({protocol:1,items:[item('CANCELLED')],next:null});
        return originalApi(path,options);
      };
    }''')
    modal(page).get_by_role('button',name='Atualizar estado').click()
    page.wait_for_function('window.finishOldPage !== undefined')
    modal(page).get_by_role('button',name='Próxima página').click()
    page.wait_for_function("document.querySelector('#console-exports-modal tbody').textContent.includes('Cancelado')")
    page.evaluate('finishOldPage()')
    assert 'Cancelado' in modal(page).inner_text()
    assert 'Falha' not in modal(page).inner_text()


def test_export_slow_read_does_not_replace_persistent_failure_notice(page):
    page.evaluate("cap.native_error='EXPORT_NATIVE_SERVICE_UNAVAILABLE'; RaijinConsoleExports.open()")
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('EXPORT_NATIVE_SERVICE_UNAVAILABLE')")
    page.evaluate('''() => {
      const originalApi=window.api,originalTimer=window.setTimeout;
      window.setTimeout=(fn,delay,...args)=>{
        if(delay===120000){window.showSlow=fn;return originalTimer(()=>{},delay)}
        return originalTimer(fn,delay,...args);
      };
      window.api=(path,options={})=>path.includes('?')
        ?new Promise(resolve=>window.finishSlow=()=>resolve({protocol:1,items:[],next:null}))
        :originalApi(path,options);
    }''')
    # Reopening recreates the server-reported notice before the deferred list.
    page.evaluate('void RaijinConsoleExports.open()')
    page.wait_for_function('window.finishSlow !== undefined && window.showSlow !== undefined')
    page.evaluate('showSlow()')
    assert 'EXPORT_NATIVE_SERVICE_UNAVAILABLE' in modal(page).locator('p.error').inner_text()
    assert 'demorando' in modal(page).locator('[data-export-read-progress]').inner_text()
    page.evaluate('finishSlow()')


def test_initial_page_has_no_export_read_or_job_until_user_clicks(page):
    assert page.evaluate('calls.length')==0
    assert page.locator('#console-exports-menu').count()==1
    page.locator('#export').click()
    page.wait_for_function("rows.length===1&&document.querySelector('#console-exports-modal tbody')")
    assert len(mutations(page))==1
    request=mutations(page)[0]
    assert request['headers']=={'content-type':'application/json'}
    import json
    body=json.loads(request['body'])
    assert body['kind']=='source-report' and body['scope_id']==11 and len(body['request_key'])==32
    assert modal(page).get_by_role('link',name='Baixar CSV').count()==0
    assert 'Pedido registrado' in state(page).inner_text()
    assert 'Gerando' not in state(page).inner_text()  # Admission is not falsely shown as completion.


def test_read_only_refresh_and_exact_ready_link_with_large_integers(page):
    page.evaluate("rows=[item('READY')];RaijinConsoleExports.open()")
    page.wait_for_selector('#console-exports-modal tbody')
    assert '9.007.199.254.740.993 bytes' in modal(page).inner_text()
    assert 'versão 9007199254740993' in modal(page).inner_text()
    link=modal(page).get_by_role('link',name='Baixar CSV')
    assert link.get_attribute('href')=='/api/console-exports/'+'a'*32+'/download'
    modal(page).get_by_role('button',name='Atualizar estado',exact=True).click()
    assert mutations(page)==[]


def test_native_snapshot_is_not_labelled_root_version_or_advertised_before_public_adapter(page):
    page.evaluate("rows=[{...item('READY'),kind:'source-inventory',data_origin:'POSTGRESQL_SNAPSHOT',data_version:null,download_url:null}];RaijinConsoleExports.open()")
    page.wait_for_selector('#console-exports-modal tbody')
    assert 'snapshot PostgreSQL' in modal(page).inner_text()
    assert 'versão null' not in modal(page).inner_text()
    assert modal(page).get_by_role('link',name='Baixar CSV').count()==0
    assert mutations(page)==[]


def test_uncertain_post_retry_reuses_intent_and_keeps_error_visible(page):
    page.evaluate('window.failCreate=true')
    page.locator('#export').click()
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('mesmo pedido')")
    first=mutations(page)[0]['body']
    modal(page).get_by_role('button',name='Fechar',exact=True).click()
    page.locator('#export').click()
    page.wait_for_function("calls.filter(call=>call.method==='POST').length===2")
    assert mutations(page)[1]['body']==first


def test_cancel_and_remove_have_confirmation_and_never_call_domain_routes(page):
    page.evaluate('rows=[item()];RaijinConsoleExports.open()')
    page.wait_for_selector('#console-exports-modal tbody')
    modal(page).get_by_role('button',name='Cancelar',exact=True).click()
    page.wait_for_function("rows[0].state==='CANCELLED'&&document.querySelector('#console-exports-modal tbody').textContent.includes('Cancelado')")
    modal(page).get_by_role('button',name='Remover arquivo',exact=True).click()
    page.wait_for_function("rows[0].state==='EXPIRED'")
    assert [call['method'] for call in mutations(page)]==['POST','DELETE']
    assert all(call['path'].startswith('/api/console-exports/') for call in mutations(page))
    assert page.evaluate('confirmations.length')==2


def test_close_aborts_read_and_never_creates_a_late_job(page):
    page.evaluate("() => {api=(path,options)=>new Promise(resolve=>{window.finish=resolve;window.readSignal=options.signal})}")
    page.locator('#export').click()
    page.wait_for_function('window.finish!==undefined')
    modal(page).get_by_role('button',name='Fechar',exact=True).click()
    assert page.evaluate('readSignal.aborted')
    page.evaluate('finish(cap)')
    assert modal(page).is_hidden() and mutations(page)==[]


def test_close_during_post_does_not_cancel_job_or_render_late_body(page):
    page.evaluate('window.deferCreate=true')
    page.locator('#export').click()
    page.wait_for_function('window.finishCreate!==undefined')
    modal(page).get_by_role('button',name='Fechar',exact=True).click()
    page.evaluate('finishCreate()')
    page.wait_for_function('rows.length===1')
    assert modal(page).is_hidden() and len(mutations(page))==1
    page.evaluate('RaijinConsoleExports.open()')
    page.wait_for_selector('#console-exports-modal tbody')
    assert len(mutations(page))==1


def test_bigint_scope_is_sent_without_javascript_rounding(page):
    page.locator('#export').evaluate("node=>node.href='/api/sources/9223372036854775807/report.csv'")
    page.locator('#export').click()
    page.wait_for_function("calls.some(call=>call.method==='POST')")
    assert '"scope_id":9223372036854775807,' in mutations(page)[0]['body']


def test_unknown_producer_or_capability_error_never_falls_back_to_heavy_get(page):
    page.evaluate('cap.accepting=false;cap.kinds=[]')
    page.locator('#export').click()
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('Nenhum cálculo pesado')")
    assert mutations(page)==[] and page.url=='https://raijin.test/'


def test_job_text_is_safe_shared_console_is_explicit_and_paging_is_metadata_only(page):
    page.evaluate('''() => {
      cap.ownership_mode='SHARED_LOCAL';rows=[{...item('READY'),kind:'<img id="injected" src=x>',error_code:'<script>unsafe</script>'}];
      nextCursor='opaque/p?cursor';nextRows=[item('FAILED','b'.repeat(32))];return RaijinConsoleExports.open();
    }''')
    assert 'compartilhados' in modal(page).inner_text()
    assert page.locator('#injected').count()==0 and '<script>unsafe</script>' in modal(page).inner_text()
    modal(page).get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("document.querySelector('#console-exports-modal tbody').textContent.includes('Falha')")
    assert page.evaluate("calls.some(call=>call.path.includes('&after=opaque%2Fp%3Fcursor'))")
    modal(page).get_by_role('button',name='Página anterior',exact=True).click()
    page.wait_for_function("document.querySelector('#console-exports-modal tbody').textContent.includes('Pronto para baixar')")
    assert mutations(page)==[]


def test_polling_is_read_only_and_stops_on_hidden_document_or_close(page):
    page.clock.install()
    page.evaluate('rows=[item()];RaijinConsoleExports.open()')
    page.wait_for_selector('#console-exports-modal tbody')
    before=page.evaluate('calls.length')
    page.clock.fast_forward(5001)
    page.wait_for_function(f'calls.length>{before}')
    assert mutations(page)==[]
    page.evaluate("Object.defineProperty(document,'hidden',{configurable:true,get:()=>true});document.dispatchEvent(new Event('visibilitychange'))")
    before=page.evaluate('calls.length');page.clock.fast_forward(30000)
    assert page.evaluate('calls.length')==before
    page.evaluate("Object.defineProperty(document,'hidden',{configurable:true,get:()=>false});document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function(f'calls.length>{before}')
    page.evaluate('RaijinConsoleExports.close()')
    before=page.evaluate('calls.length');page.clock.fast_forward(30000)
    assert page.evaluate('calls.length')==before and mutations(page)==[]


def test_explicit_off_mode_preserves_existing_native_browser_download(page):
    page.evaluate('cap.configured=false;cap.accepting=false;cap.kinds=[]')
    page.route('**/api/sources/11/report.csv',lambda route:route.fulfill(content_type='text/csv',
        headers={'Content-Disposition':'attachment; filename="legacy.csv"'},body='unchanged,csv\r\n'))
    with page.expect_download() as downloaded:
        page.locator('#export').click()
    assert downloaded.value.suggested_filename=='legacy.csv'
    assert mutations(page)==[]


@pytest.mark.parametrize('width',[1440,720,390])
def test_modal_and_actions_fit_viewport_with_twenty_rows_using_console_styles(page,width):
    page.set_viewport_size(dict(width=width,height=900))
    page.evaluate("rows=Array.from({length:20},(_,index)=>item('READY',index.toString(16).padStart(32,'a')));RaijinConsoleExports.open()")
    page.wait_for_selector('#console-exports-modal tbody')
    rectangle=modal(page).locator('.modal-panel').bounding_box()
    assert rectangle['x']>=0 and rectangle['x']+rectangle['width']<=width+1
    assert rectangle['y']>=0 and rectangle['y']+rectangle['height']<=901
    assert modal(page).locator('tbody tr').count()==20
    if width==1440:
        page.screenshot(path='/tmp/prm-export-modal-desktop.png')


def test_retry_confirms_old_expired_intent_even_if_root_is_paused_then_requires_new_click(page):
    page.evaluate('window.failCreate=true')
    page.locator('#export').click()
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('mesmo pedido')")
    body=mutations(page)[0]['body']
    page.evaluate('''() => {const original=api;cap.accepting=false;cap.kinds=[];
      api=async(path,options={})=>{if(path==='/api/console-exports'&&options.method==='POST'){
        calls.push({path,method:'POST',body:options.body});rows=[item('EXPIRED')];return rows[0]};return original(path,options)};
    }''')
    modal(page).get_by_role('button',name='Fechar',exact=True).click();page.locator('#export').click()
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('já expirou')")
    assert mutations(page)[1]['body']==body
    assert modal(page).get_by_role('link',name='Baixar CSV').count()==0
    assert len(mutations(page))==2


def test_pending_uncertain_intent_never_falls_back_to_legacy_when_configuration_disappears(page):
    page.evaluate('window.failCreate=true')
    page.locator('#export').click()
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('mesmo pedido')")
    modal(page).get_by_role('button',name='Fechar',exact=True).click()
    page.evaluate('cap.configured=false')
    page.locator('#export').click()
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('pendente de confirmação')")
    assert page.url=='https://raijin.test/' and len(mutations(page))==1


def enter_direct_csv(page,query='?export=source-report&scope_id=11'):
    page.evaluate('query=>history.replaceState(null,"",query)',query)
    page.evaluate('window.raijinConsoleRole="VIEWER";document.dispatchEvent(new Event("raijin:auth-ready"))')


def test_direct_csv_entry_waits_for_auth_and_requires_explicit_generation(page):
    page.evaluate('history.replaceState(null,"","?export=source-report&scope_id=11")')
    page.evaluate('document.dispatchEvent(new Event("DOMContentLoaded"))')
    assert page.evaluate('calls.length')==0
    enter_direct_csv(page)
    assert page.locator('#console-exports-menu').is_hidden()
    button=page.locator('#console-exports-prepare')
    button.wait_for(state='visible')
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('abrir esta página não gera')")
    assert 'source #11' in button.inner_text()
    assert mutations(page)==[] and 'abrir esta página não gera' in state(page).inner_text()
    page.evaluate('document.dispatchEvent(new Event("raijin:auth-ready"))')
    assert mutations(page)==[]
    button.click()
    page.wait_for_function("rows.length===1&&document.querySelector('#console-exports-modal tbody')")
    assert len(mutations(page))==1
    assert '"scope_id":11,' in mutations(page)[0]['body']
    assert button.is_visible()  # A failed/uncertain request can be retried here.


def test_direct_csv_entry_without_storage_never_redirects_back_to_sync_get(page):
    page.evaluate('cap.configured=false;cap.accepting=false;cap.kinds=[]')
    enter_direct_csv(page)
    button=page.locator('#console-exports-prepare');button.wait_for(state='visible')
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('não inicia um download legado')")
    button.click()
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('Nenhum download legado')")
    assert mutations(page)==[] and page.url=='https://raijin.test/?export=source-report&scope_id=11'
    assert button.is_visible() and button.is_enabled()


def test_direct_csv_entry_keeps_explicit_retry_when_capability_read_fails(page):
    page.evaluate('''() => {const original=api;window.failCapability=true;
      api=async(path,options={})=>{if(path.endsWith('/capabilities')&&failCapability){
        calls.push({path,method:'GET'});throw Error('Configuração temporariamente indisponível')};return original(path,options)};
    }''')
    enter_direct_csv(page)
    button=page.locator('#console-exports-prepare');button.wait_for(state='visible')
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('temporariamente indisponível')")
    assert mutations(page)==[] and button.is_enabled()
    page.evaluate('window.failCapability=false');button.click()
    page.wait_for_function('rows.length===1')
    assert len(mutations(page))==1


def test_closed_direct_entry_cannot_replace_message_in_reopened_menu(page):
    page.evaluate('''() => {const original=api;window.holdFirstList=true;rows=[item('READY')];
      api=async(path,options={})=>{if(path.startsWith('/api/console-exports?')&&holdFirstList){
        holdFirstList=false;return new Promise(resolve=>window.finishFirstList=()=>resolve({protocol:1,items:rows,next:null}))};return original(path,options)};
    }''')
    enter_direct_csv(page)
    page.wait_for_function('window.finishFirstList!==undefined')
    modal(page).get_by_role('button',name='Fechar',exact=True).click()
    page.evaluate("window.raijinConsoleRole='OPERATOR';document.dispatchEvent(new Event('raijin:auth-ready'))")
    page.locator('#console-exports-menu').click()
    page.wait_for_selector('#console-exports-modal tbody')
    page.evaluate('''async()=>{finishFirstList();await new Promise(requestAnimationFrame)}''')
    assert page.locator('#console-exports-prepare').is_hidden()
    assert 'Este CSV usa geração assíncrona' not in state(page).inner_text()
    assert mutations(page)==[]


def test_direct_csv_entry_retries_uncertain_intent_without_duplicate_request_key(page):
    page.evaluate('window.failCreate=true')
    enter_direct_csv(page)
    button=page.locator('#console-exports-prepare');button.wait_for(state='visible');button.click()
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('mesmo pedido')")
    first=mutations(page)[0]['body'];button.click()
    page.wait_for_function("calls.filter(call=>call.method==='POST').length===2")
    assert mutations(page)[1]['body']==first


@pytest.mark.parametrize('query',[
    '?export=source-report&scope_id=0','?export=source-report&scope_id=-1',
    '?export=source-report&scope_id=9223372036854775808',
    '?export=source-report&scope_id=11&scope_id=12',
    '?export=source-report&export=tasks&scope_id=11','?export=tasks&scope_id=11',
    '?export=source-report&scope_id=11%22%3E%3Cscript%3E',
])
def test_invalid_direct_csv_entry_is_not_an_export_intent(page,query):
    enter_direct_csv(page,query)
    assert page.evaluate('calls.length')==0
    assert page.locator('#console-exports-modal').count()==0


def test_direct_csv_entry_preserves_bigint_scope_exactly(page):
    enter_direct_csv(page,'?export=source-report&scope_id=9223372036854775807')
    button=page.locator('#console-exports-prepare');button.wait_for(state='visible');button.click()
    page.wait_for_function("calls.some(call=>call.method==='POST')")
    assert '"scope_id":9223372036854775807,' in mutations(page)[0]['body']


@pytest.mark.parametrize('width',[1440,720,390])
def test_direct_entry_confirmation_fits_viewport_without_hiding_actions(page,width):
    page.set_viewport_size(dict(width=width,height=900))
    page.evaluate("rows=Array.from({length:20},(_,index)=>item('READY',index.toString(16).padStart(32,'a')))")
    enter_direct_csv(page,'?export=source-report&scope_id=9223372036854775807')
    button=page.locator('#console-exports-prepare');button.wait_for(state='visible')
    rectangle=modal(page).locator('.modal-panel').bounding_box()
    for box in (rectangle,button.bounding_box()):
        assert box['x']>=0 and box['x']+box['width']<=width+1
        assert box['y']>=0 and box['y']+box['height']<=901
    assert mutations(page)==[] and modal(page).locator('tbody tr').count()==20
    if width==390:page.screenshot(path='/tmp/prm-export-direct-entry-mobile.png')


DETAILED=[('source-inventory','9223372036854775807','/api/sources/9223372036854775807/inventory.csv'),
    ('project-inventory','9223372036854775807','/api/migration-projects/9223372036854775807/inventory.csv'),
    ('wave-manifest','9223372036854775807','/api/waves/9223372036854775807/manifest.csv'),
    ('tasks','0','/api/tasks.csv'),('events','0','/api/events.csv')]


@pytest.mark.parametrize('kind,scope,path',DETAILED)
def test_each_detailed_link_registers_only_its_exact_kind_and_scope_and_retries_same_intent(page,kind,scope,path):
    page.evaluate('''({kind,path})=>{
      cap.kinds=[kind];cap.native_max_output_bytes='4294967296';
      document.querySelector('#inventory').href=path;window.failCreate=true;
    }''',dict(kind=kind,path=path))
    page.locator('#inventory').click()
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('mesmo pedido')")
    first=mutations(page)[0]['body']
    assert f'"kind":"{kind}"' in first and f'"scope_id":{scope},' in first
    assert '4.294.967.296 bytes' in modal(page).inner_text()
    modal(page).get_by_role('button',name='Fechar',exact=True).click()
    page.locator('#inventory').click()
    page.wait_for_function("calls.filter(call=>call.method==='POST').length===2")
    assert mutations(page)[1]['body']==first
    assert page.url=='https://raijin.test/'


@pytest.mark.parametrize('kind,scope,path',DETAILED)
def test_each_detailed_bookmark_is_navigation_until_explicit_generate_and_ready_is_downloadable(page,kind,scope,path):
    page.evaluate('kind=>cap.kinds=[kind]',kind)
    enter_direct_csv(page,f'?export={kind}&scope_id={scope}')
    button=page.locator('#console-exports-prepare');button.wait_for(state='visible')
    assert mutations(page)==[]
    button.click()
    page.wait_for_function("calls.some(call=>call.method==='POST')")
    assert f'"scope_id":{scope},' in mutations(page)[0]['body']
    page.evaluate('''kind=>{rows=[{...item('READY'),kind,data_origin:'POSTGRESQL_SNAPSHOT',
      data_version:null,download_url:'/api/console-exports/'+('a'.repeat(32))+'/download'}];RaijinConsoleExports.open()}''',kind)
    page.wait_for_selector('#console-exports-modal tbody')
    assert 'snapshot PostgreSQL' in modal(page).inner_text()
    assert 'versão null' not in modal(page).inner_text()
    assert modal(page).get_by_role('link',name='Baixar CSV').get_attribute('href')=='/api/console-exports/'+'a'*32+'/download'


@pytest.mark.parametrize('kind,scope,path',DETAILED)
def test_required_native_service_without_storage_never_navigates_to_a_synchronous_get(page,kind,scope,path):
    page.evaluate('''path=>{cap.configured=false;cap.async_required=true;cap.kinds=[];
      document.querySelector('#inventory').href=path;}''',path)
    page.locator('#inventory').click()
    page.wait_for_function("document.querySelector('#console-exports-modal [role=status]').textContent.includes('Nenhum download legado')")
    assert page.url=='https://raijin.test/' and mutations(page)==[]


def test_unavailable_native_service_keeps_completed_artifacts_and_never_admits_a_new_job(page):
    page.evaluate('''()=>{cap.accepting=false;cap.kinds=[];cap.native_error='EXPORT_NATIVE_SERVICE_UNAVAILABLE';
      rows=[{...item('READY'),kind:'source-inventory',data_origin:'POSTGRESQL_SNAPSHOT',
        download_url:'/api/console-exports/'+('a'.repeat(32))+'/download'}];}''')
    page.locator('#inventory').click()
    page.wait_for_selector('#console-exports-modal tbody')
    assert 'EXPORT_NATIVE_SERVICE_UNAVAILABLE' in state(page).inner_text()
    assert modal(page).get_by_role('link',name='Baixar CSV').count()==1
    assert mutations(page)==[]


def test_exports_menu_shows_native_service_failure_but_keeps_ready_downloads(page):
    page.evaluate('''()=>{cap.native_error='EXPORT_NATIVE_SCHEMA_UNAVAILABLE';cap.kinds=[];cap.accepting=false;
      rows=[{...item('READY'),kind:'events',data_origin:'POSTGRESQL_SNAPSHOT',
        download_url:'/api/console-exports/'+('a'.repeat(32))+'/download'}];RaijinConsoleExports.open()}''')
    page.wait_for_selector('#console-exports-modal tbody')
    assert 'EXPORT_NATIVE_SCHEMA_UNAVAILABLE' in state(page).inner_text()
    assert 'Arquivos prontos continuam disponíveis' in state(page).inner_text()
    assert modal(page).get_by_role('link',name='Baixar CSV').count()==1 and mutations(page)==[]
