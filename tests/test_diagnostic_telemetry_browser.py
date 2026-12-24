import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from app.diagnostic_telemetry import processes
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.mark.parametrize('mode', ['inactive', 'default', 'exclude', 'none', 'cancel', 'parent_closed', 'par', 'reopen_in_flight'])
def test_bundle_telemetry_choice(browser, mode):
    page = browser.new_page()
    source = Path('app/static/console-auth-ui.js').read_text()
    section = source[source.index('    const diagnosticStatus = query('):source.index('    createUserModal.querySelector("#console-create-user").addEventListener')]
    page.set_content("""<div id="settings-topic-modal"></div>
        <button id="console-diagnostic-bundle">Gerar</button>
        <button id="console-diagnostic-par-replace">PAR</button>
        <span id="console-diagnostic-bundle-status"></span>
        <input id="console-diagnostic-period" value="6">
        <form id="console-diagnostic-par-form"><input id="console-diagnostic-par">
        <input id="console-diagnostic-par-prefix"><button type="submit">Salvar</button></form>""")
    html = Path('app/static/index.html').read_text()
    byte_formatter = next(line for line in html.splitlines() if line.startswith('const bytes ='))
    page.add_style_tag(path='app/static/operational-shell.css')
    page.add_style_tag(content='.row{display:flex}\n' + '\n'.join(
        line for line in html.splitlines() if line.strip().startswith('#console-diagnostic-telemetry')))
    page.add_script_tag(path='app/static/button-tooltips.js')
    catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                for locale in ('en-US', 'pt-BR')}
    page.evaluate(r"""catalogs=>{
        window.locale='pt-BR';
        window.raijinLocale=()=>locale;
        window.uiText=(key,params={})=>(catalogs[locale][key]||key)
          .replace(/{{(\w+)}}/g,(_,name)=>params[name]??'');
        window.applyAuthTranslations=root=>root.querySelectorAll('[data-console-i18n]').forEach(node=>{
          node.textContent=uiText(node.dataset.consoleI18n);
        });
        Object.defineProperty(navigator,'clipboard',{configurable:true,value:{
          writeText:async value=>{
            if(window.denyCopy)throw new Error('Denied');
            window.copiedBundle=value;
          },
        }});
    }""", catalogs)
    page.evaluate("""state=>{
        window.calls=[];window.setTimeout=fn=>queueMicrotask(fn);
        window.query=s=>document.querySelector(s);
        window.apiCall=async(path,o={})=>{
          const body=JSON.parse(o.body||'{}');
          if(!o.method && !path.includes('?'))return state;
          if(path.includes('?'))return {status:'SUCCEEDED',full_export:true,from:logs.start_at,until:logs.end_at};
          calls.push({path,body});
          if(path.endsWith('application-logs'))window.logs=body;
          if(path.endsWith('diagnostic-bundle')&&window.holdUpload)
            await new Promise(resolve=>{window.finishUpload=resolve});
          return {object_name:'bundles/test.zip',size_bytes:1234,application_log_bytes:12582912,
                  generated_at:'2026-12-24T14:41:37Z',
                  sha256:'digest',telemetry_samples:{transfer:1},partial:true,unavailable_datasets:['sample']};
        };
    }""", dict(configured=mode!='par',telemetry_processes=processes(
        SimpleNamespace(raiju_transfer_timing_enabled=mode not in ('inactive','reopen_in_flight')))))
    page.add_script_tag(content='(()=>{'+byte_formatter+'\n'+section+'''
        window.resetBundleView = resetDiagnosticBundleResult;
        document.addEventListener("raijin:language-changed",()=>{
          localizeUploadedBundle?.();
          applyAuthTranslations(diagnosticParModal);
          applyAuthTranslations(replaceParModal);
          const telemetryDialog = query("#console-diagnostic-telemetry");
          if (telemetryDialog) applyAuthTranslations(telemetryDialog);
          localizeDiagnosticMessages();
        });
    })();''')
    if mode == 'reopen_in_flight':
        page.evaluate('window.holdUpload=true')
    button = page.locator('#console-diagnostic-bundle')
    button.click()
    if mode == 'reopen_in_flight':
        page.wait_for_function('typeof window.finishUpload==="function"')
        page.evaluate('resetBundleView();finishUpload()')
        button.wait_for()
        page.wait_for_function('!document.querySelector("#console-diagnostic-bundle").disabled')
        assert page.locator('#console-diagnostic-bundle-status').inner_text() == ''
        assert page.evaluate('calls.length') == 2
        page.close()
        return
    dialog=page.locator('#console-diagnostic-telemetry')
    if mode!='inactive':
        assert dialog.is_visible() and page.evaluate('calls.length')==0
        assert dialog.locator('input:disabled:not(:checked)').count()==6
        assert dialog.locator('input:enabled:checked').count()==2
        assert dialog.locator('label > input:first-child').count()==8
        assert dialog.locator('label').evaluate_all("""labels=>labels.every(label=>{
          const text=document.createRange();
          text.selectNodeContents(label.lastChild);
          const box=label.querySelector('input').getBoundingClientRect(), name=text.getBoundingClientRect();
          return box.right < name.left && box.bottom > name.top && box.top < name.bottom;
        })""")
        assert dialog.locator('[data-processes]').evaluate('el=>el.scrollHeight<=el.clientHeight')
        if mode=='default':
            dialog.locator('[value=controller]').uncheck()
            page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
            assert dialog.get_by_role('heading', name='Bundle telemetry').is_visible()
            assert dialog.get_by_label('Raikō::Shin — Controller').is_checked() is False
            assert dialog.get_by_label('Raiju — Transfer').is_checked()
            page.evaluate("locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
            dialog.locator('[value=controller]').check()
            page.set_viewport_size(dict(width=360,height=480))
            assert dialog.locator('[data-processes]').evaluate('el=>el.scrollHeight>el.clientHeight')
            assert dialog.evaluate('el=>el.scrollWidth<=el.clientWidth')
        if mode in ('cancel', 'parent_closed'):
            if mode == 'parent_closed':
                page.locator('#settings-topic-modal').dispatch_event('raijin:modal-closed')
            else:
                page.keyboard.press('Escape')
            dialog.wait_for(state='detached')
            assert page.locator('#console-diagnostic-bundle').is_enabled()
            assert page.evaluate('calls.length')==0
            page.close()
            return
        if mode in ('exclude','none','par'):
            dialog.locator('[value=controller]').uncheck()
        if mode=='none':
            dialog.locator('[value=transfer]').uncheck()
        dialog.get_by_text('Continuar').click()
    if mode=='par':
        page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert page.get_by_role('heading', name='Renew the diagnostic bundle PAR').is_visible()
        assert 'Saving starts collection' in page.locator('#console-diagnostic-par-reason').inner_text()
        page.evaluate("locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
        page.locator('#console-diagnostic-par-form button').click()
    page.get_by_text('Bundle enviado:',exact=False).wait_for()
    assert not dialog.count()
    calls=page.evaluate('calls')
    assert len([c for c in calls if c['path'].endswith('application-logs')])==1
    expected={'default':['controller','transfer'],'exclude':['transfer'],'par':['transfer']}
    assert calls[-1]['body']['telemetry_processes']==expected.get(mode,[])
    if mode == 'inactive':
        name = page.get_by_role('button', name='bundles/test.zip')
        name.hover()
        tooltip = page.get_by_role('tooltip')
        assert 'Clique para copiar o nome do bundle.' in tooltip.inner_text()
        assert not name.get_attribute('title')
        name.click()
        assert page.evaluate('copiedBundle') == 'bundles/test.zip'
        status = page.locator('#console-diagnostic-bundle-status')
        assert 'Nome do bundle copiado.' in status.inner_text()
        assert 'Tamanho: 1,21 KB · Logs completos: 12 MB' in status.inner_text()
        assert 'Período dos logs:' in status.inner_text()
        assert 'Criado em:' in status.inner_text()
        page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'Bundle name copied.' in status.inner_text()
        assert 'Size: 1.21 KB · Full logs: 12 MB' in status.inner_text()
        start, end, created = page.evaluate("""()=>{
          const date = new Intl.DateTimeFormat('en-US',{dateStyle:'short',timeStyle:'medium'});
          return [logs.start_at,logs.end_at,'2026-12-24T14:41:37Z'].map(value=>date.format(new Date(value)));
        }""")
        summary = status.inner_text()
        assert f'Log period: {start} to {end} · Created: {created}' in summary
        assert all(text not in summary for text in ('SHA-256', 'digest', 'Telemetry lines'))
        assert 'data unavailable for sample' in status.inner_text()
        page.mouse.move(0, 0)
        name.blur()
        name.focus()
        assert 'Click to copy the bundle name.' in tooltip.inner_text()
        name.press('Enter')
        assert page.evaluate('copiedBundle') == 'bundles/test.zip'
        page.evaluate('window.denyCopy=true')
        name.press('Space')
        assert 'Could not copy automatically.' in status.inner_text()
        assert page.evaluate('getSelection().toString()') == 'bundles/test.zip'
        assert page.evaluate('calls.length') == len(calls)
        page.evaluate("resetBundleView();locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert status.inner_text() == ''
    page.close()


def test_log_status_relocalizes_without_refetch_or_modifying_log_contents(browser):
    page = browser.new_page()
    source = Path('app/static/console-auth-ui.js').read_text()
    logs = source[source.index('    const loadApplicationLogs ='):source.index('    const diagnosticStatus = query(')]
    messages = source[source.index('    const diagnosticMessages ='):source.index('    let localizeUploadedBundle,')]
    page.set_content('''
        <p id="console-log-status"></p><pre id="console-log-content"></pre>
        <button id="console-log-download"></button><button id="console-log-collect"></button>
        <select id="console-log-period"><option value="1"></option></select>
    ''')
    catalogs = {locale: json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                for locale in ('en-US', 'pt-BR')}
    page.evaluate("""catalogs=>{
      window.locale='pt-BR';window.fetches=0;
      window.uiText=key=>catalogs[locale][key]||key;
      window.query=s=>document.querySelector(s);
      window.raijinStopApplicationLogs=()=>{};
      window.resetDiagnosticBundleResult=()=>{};
      window.apiCall=async()=>{fetches++;return {pending:false,status:window.logState||'SUCCEEDED',available:true,
        message:'Application logs collected.',content:'Raw log line: restart pending'};};
    }""", catalogs)
    page.add_script_tag(content='(()=>{let logRead;'+messages+logs+'''
      document.addEventListener("raijin:language-changed",localizeDiagnosticMessages);
    })();''')
    page.evaluate('raijinLoadApplicationLogs()')
    status = page.locator('#console-log-status')
    assert status.inner_text() == ''
    page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert status.inner_text() == ''
    assert page.locator('#console-log-content').inner_text() == 'Raw log line: restart pending'
    assert page.evaluate('fetches') == 1
    page.evaluate("window.logState='FAILED';raijinLoadApplicationLogs()")
    assert status.inner_text() == catalogs['en-US']['diagnosticUi.logsFailed']
    page.evaluate("locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert status.inner_text() == catalogs['pt-BR']['diagnosticUi.logsFailed']
    assert page.evaluate('fetches') == 2
    page.close()
