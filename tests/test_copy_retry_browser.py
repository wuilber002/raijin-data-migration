"""Opt-in real Chromium verification of copy recovery/menu without cloud access."""
import os
import json
from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests")

def install_locale(page):
    catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                for locale in ('en-US', 'pt-BR')}
    page.evaluate(r"""catalogs => {
      window.locale='pt-BR';
      window.raijinLocale=()=>locale;
      window.uiText=text=>catalogs[locale][text]||text;
      window.t=(key,values={})=>uiText(key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
    }""", catalogs)

def test_language_switch_during_bulk_confirmation_preserves_selection_without_requests():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        install_locale(page)
        page.set_content('''<div id="copy-retry-modal" class="hidden"><div id="copy-retry-content"></div></div>
          <p id="confirm-modal-message"></p><button id="confirm-modal-submit"></button>''')
        page.evaluate("""() => {
          window.calls=[];
          window.bytes=n=>n+' B';window.report=async()=>null;
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.ask=(message,options)=>new Promise(resolve=>{
            document.querySelector('#confirm-modal-message').textContent=message;
            document.querySelector('#confirm-modal-submit').textContent=options.confirmLabel;
            window.finish=resolve;
          });
          window.api=async(path,options)=>{
            calls.push({path,method:options.method});
            return {page_size:100,items:[
              {queue_item_id:71,object_id:18,size_bytes:15,eligible:true},
              {queue_item_id:72,object_id:19,size_bytes:15,eligible:false,
                blocked_reason:'Cópia restaurada expirada; esta ação não solicita novo restore.'}]};
          };
        }""")
        for script in ('console-panel-reads.js','copy-retry.js'):
            page.add_script_tag(path=f'app/static/{script}')
        page.evaluate('openCopyRetry(67)')
        page.get_by_label('Selecionar item de fila 71').check()
        page.get_by_label('Corrigi a causa',exact=False).check()
        page.get_by_role('button',name='Desbloquear todos os elegíveis').click()
        page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert page.get_by_label('Select queue item 71').is_checked()
        assert page.get_by_label('Select queue item 72').is_disabled()
        assert 'The restored copy expired' in page.locator('#copy-retry-content').inner_text()
        assert 'Unblock all eligible copy items in wave #67?' in page.locator('#confirm-modal-message').inner_text()
        assert page.locator('#confirm-modal-submit').inner_text() == 'Confirm all'
        page.evaluate('finish(false)')
        assert page.get_by_role('button',name='Unblock and retry copy').is_enabled()
        assert page.evaluate('calls') == [{'path':'/api/waves/67/copy-retry-preview?after_id=0','method':None}]
        browser.close()


def test_late_preview_is_scoped_and_does_not_start_retry():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        install_locale(page)
        page.set_content('<div id="copy-retry-modal" class="hidden"><div id="copy-retry-content"></div></div><div id="wave-report-content"></div>')
        page.evaluate('''() => {
          window.report=async()=>({});window.bytes=String;window.calls=[];window.timers={};
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          const timer=window.setTimeout;
          window.setTimeout=(fn,delay,...args)=>{
            if(delay===120000||delay===300000){timers[delay]=fn;return timer(()=>{},delay)}
            return timer(fn,delay,...args);
          };
          window.api=(path,options)=>{calls.push({path,options});return new Promise(resolve=>window.finish=()=>resolve({page_size:100,items:[]}))};
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/copy-retry.js').read_text())
        page.evaluate('void openCopyRetry(67)')
        page.wait_for_function('window.finish !== undefined')
        page.evaluate('timers[120000]()')
        assert 'demorando' in page.locator('#copy-retry-content').inner_text()
        page.evaluate('timers[300000]()')
        assert 'pendente' in page.locator('#copy-retry-content').inner_text()
        page.evaluate('finish()')
        page.wait_for_function("document.querySelector('#copy-retry-content').textContent.includes('Wave #67')")
        assert page.evaluate("calls.length===1 && calls[0].options.readTimeoutMs===0 && !calls[0].options.method")
        page.evaluate('void openCopyRetry(67)')
        page.wait_for_function('calls.length===2')
        assert 'Wave #67' in page.locator('#copy-retry-content').inner_text()
        assert page.locator('#copy-retry-content button').first.is_disabled()
        page.evaluate('finish()')
        page.wait_for_function("!document.querySelector('[data-copy-preview-progress]')")
        page.evaluate('''()=>{const previous=window.api;window.previousPreviewApi=previous;
          window.api=async(path,options)=>{calls.push({path,options});const error=Error('sem permissão');error.status=403;throw error};
          void openCopyRetry(67)}''')
        page.wait_for_function("document.querySelector('[data-copy-preview-progress]')?.textContent.includes('sem permissão')")
        assert 'Wave #67' in page.locator('#copy-retry-content').inner_text()
        assert page.get_by_role('button',name='Desbloquear e retentar cópia').is_disabled()
        page.evaluate('()=>{window.api=previousPreviewApi}')
        page.get_by_role('button',name='Tentar novamente').click()
        page.wait_for_function('calls.length===4')
        page.evaluate('finish()')
        page.wait_for_function("!document.querySelector('[data-copy-preview-progress]')")
        page.evaluate('void openCopyRetry(68)')
        page.wait_for_function('calls.length===5')
        page.evaluate("document.querySelector('#copy-retry-modal').classList.add('hidden')")
        page.evaluate('finish()')
        page.wait_for_timeout(50)
        assert 'Wave #68' not in page.locator('#copy-retry-content').inner_text()
        assert page.evaluate("calls.every(call=>!call.options.method)")
        page.evaluate('''() => {
          const timer=window.setTimeout;window.attempts=0;
          window.setTimeout=(fn,delay,...args)=>{
            if(delay>=5000&&delay<=6000){window.resume=fn;return timer(()=>{},delay)}
            return timer(fn,delay,...args);
          };
          window.api=async(_path,options)=>{
            if(++attempts===1)return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
            return {page_size:100,items:[]};
          };
          void openCopyRetry(69);
        }''')
        page.wait_for_function('window.resume !== undefined')
        assert 'Carregando' in page.locator('#copy-retry-content').inner_text()
        page.evaluate('''()=>{window.hiddenState=true;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
          document.dispatchEvent(new Event('visibilitychange'));resume()}''')
        page.wait_for_timeout(80)
        assert page.evaluate('attempts')==1
        page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
        page.wait_for_function("document.querySelector('#copy-retry-content').textContent.includes('Wave #69')")
        assert page.evaluate('attempts')==2
        page.evaluate('''()=>{
          window.attempts=0;window.resume=undefined;window.previewPaths=[];
          window.api=async(path,options)=>{previewPaths.push({path,method:options.method});
            if(path.includes('/70/')){const error=Error('temporário');error.status=503;throw error}
            return {page_size:100,items:[]}};
          void openCopyRetry(70);
        }''')
        page.wait_for_function('typeof resume === "function"')
        page.evaluate('void openCopyRetry(71)')
        page.wait_for_function("document.querySelector('#copy-retry-content').textContent.includes('Wave #71')")
        page.evaluate('resume()')
        page.wait_for_timeout(80)
        assert page.evaluate("previewPaths.filter(item=>item.path.includes('/70/')).length")==1
        assert page.evaluate('previewPaths.every(item=>!item.method)')
        page.evaluate('''()=>{window.attempts=0;window.resume=undefined;
          window.api=async(_path,options)=>{if(options.method)throw Error('mutação inesperada');
            if(++attempts===1){const error=Error('temporário');error.status=503;throw error}
            return {page_size:100,items:[]}};void openCopyRetry(72)}''')
        page.wait_for_function('typeof resume === "function"')
        page.evaluate('resume()')
        page.wait_for_function("document.querySelector('#copy-retry-content').textContent.includes('Wave #72')")
        assert page.evaluate('attempts')==2
        browser.close()


def test_bulk_retry_requires_confirmation_and_processes_all_pages_in_bounded_batches():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        install_locale(page)
        page.set_content('<div id="copy-retry-modal" class="hidden"><div id="copy-retry-content"></div></div><div id="wave-report-content"></div>')
        page.evaluate('''()=>{
          window.report=async()=>({});window.bytes=String;window.calls=[];window.approved=false;
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.ask=async()=>approved;
          window.api=async(path,options)=>{
            if(options?.method==='POST'){const body=JSON.parse(options.body);calls.push(body);return {requeued:body.items.length}}
            const url=new URL(path,'http://test');const after=Number(url.searchParams.get('after_id')||0);
            const upper=Number(url.searchParams.get('until_id')||1101);
            const items=Array.from({length:Math.min(100,upper-after)},(_,n)=>{const id=after+n+1;
              return {queue_item_id:id,object_id:id,size_bytes:1,storage_class:'STANDARD',eligible:id!==42,fingerprint:'a'.repeat(64)}});
            return {items,page_size:100,upper_bound_id:upper,next_after_id:after+items.length<upper?after+items.length:null};
          };
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/copy-retry.js').read_text())
        page.evaluate('void openCopyRetry(67)')
        button=page.get_by_role('button',name='Desbloquear todos os elegíveis')
        button.wait_for();assert button.is_disabled()
        page.get_by_label('Corrigi a causa',exact=False).check()
        button.click();assert page.evaluate('calls.length')==0
        page.evaluate('approved=true');button.click()
        page.get_by_text('Concluído: 1.100 item(ns)',exact=False).wait_for(timeout=15000)
        assert page.evaluate('calls.length')==12
        assert page.evaluate('calls.every(call=>call.confirmed && call.items.length<=100)')
        assert page.evaluate('calls.flatMap(call=>call.items).some(item=>item.queue_item_id===42)') is False
        assert '1 inelegível' in page.locator('#copy-retry-content').inner_text()
        browser.close()


@pytest.mark.parametrize('mode', ['stop', 'error'])
def test_bulk_retry_reports_confirmed_partial_work_and_never_retries_ambiguous_post(mode):
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        install_locale(page)
        page.set_content('<div id="copy-retry-modal" class="hidden"><div id="copy-retry-content"></div></div><div id="wave-report-content"></div>')
        page.evaluate('''mode=>{
          window.report=async()=>({});window.bytes=String;window.calls=[];window.ask=async()=>true;window.mode=mode;
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.api=async(path,options)=>{
            if(options?.method==='POST'){
              const body=JSON.parse(options.body);calls.push(body);
              if(mode==='stop' && calls.length===1)return new Promise(resolve=>window.finishPost=()=>resolve({requeued:body.items.length}));
              if(mode==='error' && calls.length===2)throw Error('resposta perdida');
              return {requeued:body.items.length};
            }
            const url=new URL(path,'http://test'),after=Number(url.searchParams.get('after_id')||0),upper=250;
            const items=Array.from({length:Math.min(100,upper-after)},(_,n)=>({queue_item_id:after+n+1,
              object_id:after+n+1,size_bytes:1,eligible:true,fingerprint:'a'.repeat(64)}));
            return {items,page_size:100,upper_bound_id:upper,next_after_id:after+items.length<upper?after+items.length:null};
          };
        }''',mode)
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/copy-retry.js').read_text())
        page.evaluate('void openCopyRetry(67)')
        page.get_by_label('Corrigi a causa',exact=False).check()
        page.get_by_role('button',name='Desbloquear todos os elegíveis').click()
        if mode=='stop':
            page.wait_for_function('typeof finishPost==="function"')
            page.get_by_role('button',name='Interromper após o lote atual').click()
            page.evaluate('finishPost()')
            page.get_by_text('Interrompido: 100 item(ns)',exact=False).wait_for()
            assert page.evaluate('calls.length')==1
        else:
            page.get_by_text('Operação interrompida após 100 item(ns)',exact=False).wait_for()
            assert page.evaluate('calls.length')==2
            assert 'resposta foi perdida' in page.locator('#copy-retry-content').inner_text()
        browser.close()


def production_styles(shell):
    """Preserve stylesheet order, including the global label column layout."""
    parts = []
    for match in re.finditer(r'<style[^>]*>(.*?)</style>|<link\b[^>]*rel="stylesheet"[^>]*>', shell, re.S):
        if match.group(1) is not None:
            parts.append(match.group(1))
        else:
            href = re.search(r'href="([^"]+)"', match.group()).group(1)
            parts.append(Path('app' + href.split('?', 1)[0]).read_text())
    return '\n'.join(parts)


def test_menu_selection_confirmation_and_stale_retry(tmp_path):
    playwright = pytest.importorskip("playwright.sync_api")
    shell = Path("app/static/index.html").read_text()
    controls = shell[shell.index("function waveActionButtons("):shell.index("function renderWaveHeads(")]
    normalizer = shell[shell.index("  function normalizeWaveActions(){"):shell.index("  const loadWavesWithNormalizedActions")]
    modal = shell[shell.index('<div id="copy-retry-modal"'):shell.index('<script src="/static/copy-retry.js"')]
    styles = production_styles(shell)
    source = Path("app/static/copy-retry.js").read_text()
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width":1200,"height":900})
        install_locale(page)
        errors = []; page.on("pageerror", lambda error: errors.append(str(error)))
        page.set_content(f'<html><head><style>{styles}</style></head><body><div id="waves"><table><tbody><tr data-wave-status="TRANSFER_DRAINING"><td>#67</td><td class="actions"></td></tr></tbody></table></div><div id="wave-report-content"></div>{modal}</body></html>')
        page.evaluate('''() => {
          window.escape=String; window.bytes=n=>n+' B'; window.calls=[];
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.closeModal=id=>document.querySelector(id).classList.add('hidden');
          window.report=async()=>({wave_id:67});
          window.api=async(path,options)=>{
            window.calls.push({path,options});
            if(options?.method==='POST'){
              if(window.failPost)throw new Error('Seleção mudou');
              return {requeued:1};
            }
            return {page_size:100,items:[
              {queue_item_id:611237,object_id:133624,size_bytes:722,storage_class:'STANDARD',eligible:true,fingerprint:'a'.repeat(64),oci_401_failures:4},
              {queue_item_id:9,object_id:10,size_bytes:1,eligible:false,blocked_reason:'Restore expirado <script>bad</script>'}]};
          };
        }''')
        page.add_script_tag(path='app/static/action-menu.js')
        page.add_script_tag(content=controls + normalizer)
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=source)
        page.evaluate("document.querySelector('.actions').innerHTML=waveActionButtons({id:67,status:'TRANSFER_DRAINING'}); normalizeWaveActions(); normalizeWaveActions()")
        assert page.locator('.wave-copy-retry-action').count() == 1
        page.locator('summary.wave-more-trigger').click()
        menu = page.locator('.raijin-actions-panel')
        assert menu.locator('button').last.get_attribute('aria-label') == 'Excluir'
        widths = menu.locator('button:visible').evaluate_all('items=>items.map(b=>b.offsetWidth)')
        assert len(widths) > 1 and len(set(widths)) == 1
        page.get_by_role('button', name='Retentar cópia com falha', exact=True).click()
        submit = page.get_by_role('button', name='Desbloquear e retentar cópia', exact=True)
        assert submit.is_disabled()
        assert page.get_by_label('Selecionar item de fila 9', exact=True).is_disabled()
        assert page.locator('#copy-retry-content script').count() == 0
        page.get_by_label('Selecionar item de fila 611237', exact=True).check()
        assert submit.is_disabled()
        page.get_by_label('Corrigi a causa', exact=False).check()
        assert submit.is_enabled()
        for width in (1200, 390):
            page.set_viewport_size({"width":width, "height":900})
            layout = page.locator('.copy-retry-confirmation').evaluate('''label => {
              const box=label.getBoundingClientRect(), input=label.querySelector('input').getBoundingClientRect(),
                text=label.querySelector('span').getBoundingClientRect(), table=label.previousElementSibling.getBoundingClientRect(),
                content=label.parentElement.getBoundingClientRect();
              return {left:box.left,inputLeft:input.left,inputRight:input.right,textLeft:text.left,
                textRight:text.right,right:box.right,top:box.top,tableBottom:table.bottom,contentLeft:content.left,
                inputTop:input.top,textTop:text.top,inputBottom:input.bottom,
                direction:getComputedStyle(label).flexDirection,textAlign:getComputedStyle(label).textAlign};
            }''')
            page.screenshot(path=str(tmp_path/f'copy-retry-confirmation-{width}.png'))
            assert layout['top'] > layout['tableBottom']
            assert abs(layout['left']-layout['contentLeft']) <= 1
            assert abs(layout['inputLeft']-layout['left']) <= 1
            assert layout['textLeft'] >= layout['inputRight']+6
            assert layout['direction'] == 'row'
            assert layout['textTop'] < layout['inputBottom']
            assert abs(layout['textTop']-layout['inputTop']) <= 6
            assert layout['textRight'] <= layout['right']+1
            assert layout['textAlign'] == 'left'
        page.set_viewport_size({"width":1200, "height":900})
        page.screenshot(path=str(tmp_path/'copy-retry-confirmation.png'))
        submit.click()
        page.get_by_text('1 item(ns) devolvido(s)', exact=False).wait_for()
        posts = page.evaluate("window.calls.filter(call=>call.options?.method==='POST')")
        assert len(posts) == 1 and posts[0]['path'] == '/api/waves/67/retry-copy'
        assert '611237' in posts[0]['options']['body'] and '133624' not in posts[0]['options']['body']
        page.get_by_role('button', name='Atualizar prévia').click()
        page.get_by_label('Selecionar item de fila 611237', exact=True).check()
        page.get_by_label('Corrigi a causa', exact=False).check()
        page.evaluate('window.failPost=true')
        page.get_by_role('button', name='Desbloquear e retentar cópia', exact=True).click()
        page.get_by_text('Não foi possível confirmar', exact=False).wait_for()
        assert not errors
        assert all('restore' not in call['path'] for call in posts)
        browser.close()


def test_copy_retry_json_over_fetch_with_real_api_helper():
    """Exercise the real API helper, not the window.api mock used above."""
    playwright = pytest.importorskip("playwright.sync_api")
    shell = Path("app/static/index.html").read_text()
    helper = shell[shell.index("function apiErrorMessage("):shell.index("const consolePresenceStorageKey=")]
    modal = shell[shell.index('<div id="copy-retry-modal"'):shell.index('<script src="/static/copy-retry.js"')]
    source = Path("app/static/copy-retry.js").read_text()
    styles = production_styles(shell)
    posts = []

    def respond(route):
        request = route.request
        if request.url == "http://raijin.test/":
            route.fulfill(content_type="text/html", body=f"<html><head><style>{styles}</style></head><body>{modal}</body></html>")
        elif request.method == "GET" and "/copy-retry-preview?" in request.url:
            route.fulfill(json={"page_size":100, "items":[
                {"queue_item_id":611237, "object_id":133624, "size_bytes":722,
                 "eligible":True, "fingerprint":"a"*64},
                {"queue_item_id":611240, "object_id":133627, "size_bytes":722,
                 "eligible":True, "fingerprint":"b"*64}]})
        elif request.method == "POST" and request.url == "http://raijin.test/api/waves/67/retry-copy":
            posts.append({"headers":request.all_headers(), "body":json.loads(request.post_data)})
            if len(posts) == 1:
                route.fulfill(json={"requeued":1, "restore_submitted":False})
            else:
                route.fulfill(status=409, json={"detail":"Seleção mudou"})
        else:
            raise AssertionError(f"Unexpected request: {request.method} {request.url}")

    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.route("**/*", respond)
        page.goto("http://raijin.test/")
        install_locale(page)
        page.evaluate('''() => {
          window.projectScopedPath=path=>path;
          window.say=()=>{};
          window.bytes=n=>n+' B';
          window.openModal=id=>document.querySelector(id).classList.remove('hidden');
          window.report=async()=>({wave_id:67});
          sessionStorage.setItem('raijin_csrf','test-csrf');
        }''')
        page.add_script_tag(content=helper)
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=source)
        page.evaluate("openCopyRetry(67)")
        for attempt in range(2):
            if attempt:
                page.get_by_role('button', name='Atualizar prévia', exact=True).click()
            page.get_by_label('Selecionar item de fila 611237', exact=True).check()
            page.get_by_label('Corrigi a causa', exact=False).check()
            page.get_by_role('button', name='Desbloquear e retentar cópia', exact=True).click()
            page.get_by_text('1 item(ns) devolvido(s)' if not attempt else
                             'Não foi possível confirmar o desbloqueio: Seleção mudou', exact=False).wait_for()
        assert len(posts) == 2
        for post in posts:
            assert post['headers']['content-type'] == 'application/json'
            assert post['headers']['x-raijin-csrf-token'] == 'test-csrf'
            assert post['body'] == {"confirmed":True, "items":[
                {"queue_item_id":611237, "fingerprint":"a"*64}]}
        assert not errors
        browser.close()
