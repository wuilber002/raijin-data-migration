import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from app.diagnostic_telemetry import processes
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.mark.parametrize('mode', ['inactive', 'default', 'exclude', 'none', 'cancel', 'parent_closed', 'par'])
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
          return {object_name:'bundles/test.zip',size_bytes:1234,application_log_bytes:5600,
                  sha256:'digest',telemetry_samples:{transfer:1},partial:true,unavailable_datasets:['sample']};
        };
    }""", dict(configured=mode!='par',telemetry_processes=processes(
        SimpleNamespace(raiju_transfer_timing_enabled=mode!='inactive'))))
    page.add_script_tag(content='(()=>{'+section+'''
        document.addEventListener("raijin:language-changed",()=>localizeUploadedBundle?.());
    })();''')
    page.locator('#console-diagnostic-bundle').click()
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
        assert '1.234 bytes' in status.inner_text()
        page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'Bundle name copied.' in status.inner_text()
        assert '1,234 bytes' in status.inner_text()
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
    page.close()
