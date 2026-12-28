"""Assisted maintenance never releases or applies from stale observations."""
import os
from pathlib import Path

import pytest
from test_aws_auth_blocker_browser import setup_console

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def setup(browser):
    page = browser.new_page()
    setup_console(page, '<main id="app"><button id="under">Ação de fundo</button></main>')
    page.add_script_tag(content=Path('app/static/maintenance-ui.js').read_text())
    page.add_style_tag(content=Path('app/static/button-tooltips.css').read_text())
    page.add_script_tag(content=Path('app/static/button-tooltips.js').read_text())
    page.evaluate('''()=>{
      window.calls=[];window.approved=true;window.applied=0;window.messages=[];
      window.ask=async()=>approved;window.say=(message,severity)=>{
        window.readMessage=()=>typeof message==='function'?message():message;
        messages.push([readMessage(),severity]);
      };
      window.raijinMaintenance.refresh=async()=>{};
      window.current={active:false,state:'NORMAL',workers:[]};
      window.api=async(path,options={})=>{calls.push({path,method:options.method||'GET'});
        if(options.method==='POST')return {active:true,state:'DRAINING',execution_id:'execution-1',generation:1,workers:[]};
        return current};
    }''')
    page.add_script_tag(content=Path('app/static/regional-maintenance.js').read_text())
    return page


def test_language_switch_preserves_worker_focus_and_never_repeats_maintenance():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser=runtime.chromium.launch(headless=True)
        page=setup(browser)
        page.set_default_timeout(5000)
        page.evaluate("""()=>{
          window.current={active:true,state:'DRAINING',protocol:1,generation:9,execution_id:'id',
            blockers:['Execução local: HTTP GET /api/example'],
            workers:[{component:'raikou-shin',state:'HELD',generation:9,protocol:1},
                     {component:'raiju',state:'HELD',generation:8,protocol:1}]};
          window.result=RaijinRegionalMaintenance.run(async()=>applied++);
        }""")
        panel=page.get_by_role('dialog')
        panel.get_by_text('Execução local: HTTP GET /api/example').wait_for()
        info=panel.locator('.regional-worker-info').first
        info.focus()
        page.evaluate("setLanguage('en')")
        assert panel.get_by_role('heading',name='Preparing for maintenance').is_visible()
        assert panel.locator('.held').all_inner_texts()==['Held']
        assert panel.locator('.waiting').all_inner_texts()==['Waiting']*5
        assert 'Local operation: HTTP GET /api/example' in panel.inner_text()
        assert info.evaluate('el=>el===document.activeElement')
        assert not info.get_attribute('title')
        assert 'Coordinates planning' in info.get_attribute('data-popup-text')
        page.evaluate("setLanguage('pt')")
        assert 'Coordena o planejamento' in info.get_attribute('aria-label')
        assert panel.locator('.held').inner_text()=='Retido'
        assert page.evaluate("calls")==[{'path':'/api/maintenance','method':'GET'}]
        page.evaluate("setLanguage('en')")
        stop=panel.get_by_role('button',name='Stop monitoring')
        stop.focus()
        hint=page.locator('#raijin-button-tooltip')
        hint.wait_for(state='visible')
        assert 'does not release maintenance' in hint.inner_text()
        page.evaluate("setLanguage('pt')")
        assert 'sem liberar a manutenção' in hint.inner_text()
        page.evaluate("setLanguage('en')")
        stop.click()
        assert page.evaluate('result') is False
        assert 'Maintenance may still be active' in page.evaluate('messages[0][0]')
        page.evaluate("setLanguage('pt')")
        assert 'manutenção pode continuar ativa' in page.evaluate('readMessage()')
        assert page.evaluate("applied===0 && calls.every(item=>item.method==='GET')")
        browser.close()


def test_regional_rejections_translate_only_known_details_without_retrying():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch(headless=True)
        page = setup(browser)
        page.evaluate("""()=>{
          window.rejections = [
            Error('AWS connection region not found'),
            Error('A configuração mudou; atualize a prévia.'),
            Error('O endpoint STS informado é público; informe um endpoint privado.'),
            Object.assign(Error('internal body'),{status:409}),
            Error('internal body'),
            TypeError('Failed to fetch')
          ];
        }""")
        for language, expected in (
            ('en', ['AWS connection region not found', 'Refresh the preview', 'STS endpoint is public',
                    'Request failed (HTTP 409)', 'Unexpected response', 'Cannot reach the console']),
            ('pt', ['Região da conexão AWS não encontrada', 'atualize a prévia', 'endpoint STS informado é público',
                    'Falha na solicitação (HTTP 409)', 'Resposta inesperada', 'Não foi possível acessar o console']),
        ):
            page.evaluate('setLanguage', language)
            messages = page.evaluate('rejections.map(RaijinRegionalMaintenance.errorText)')
            for text, message in zip(expected, messages, strict=True):
                assert text in message and 'internal body' not in message
        assert page.evaluate('calls') == []
        browser.close()


def test_enters_only_with_consent_and_applies_after_safe_checkpoint():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser=runtime.chromium.launch(headless=True);page=setup(browser)
        page.evaluate('''()=>{approved=false;window.first=RaijinRegionalMaintenance.run(async()=>applied++)}''')
        page.wait_for_function('first !== undefined')
        assert page.evaluate('first') is False
        assert page.evaluate("calls.filter(item=>item.method==='POST').length") == 0
        page.evaluate('''()=>{approved=true;window.second=RaijinRegionalMaintenance.run(async()=>applied++)}''')
        page.get_by_role('dialog',name='Preparando manutenção').wait_for()
        assert page.locator('#app').evaluate('(element)=>element.inert') is True
        assert page.evaluate('applied') == 0
        page.evaluate('''()=>{current={active:true,state:'QUIESCENT',quiescent:true,
          execution_id:'execution-1',generation:1,workers:[]}}''')
        page.wait_for_function('applied===1',timeout=10000)
        page.wait_for_function("!document.querySelector('#regional-maintenance-session')")
        assert page.locator('#app').evaluate('(element)=>element.inert') is False
        assert page.evaluate("calls.filter(item=>item.method==='POST').map(item=>item.path)") == ['/api/admin/maintenance/enter']
        browser.close()


def test_cancel_keeps_maintenance_and_does_not_apply():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser=runtime.chromium.launch(headless=True);page=setup(browser)
        page.evaluate('''()=>{window.result=RaijinRegionalMaintenance.run(async()=>applied++)}''')
        page.get_by_role('button',name='Cancelar acompanhamento').click()
        page.wait_for_function("!document.querySelector('#regional-maintenance-session')")
        assert page.evaluate('applied') == 0
        assert page.evaluate("calls.every(item=>!item.path.endsWith('/resume'))")
        assert 'manutenção pode continuar ativa' in page.evaluate('messages[0][0]')
        browser.close()


def test_changed_maintenance_execution_never_applies():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser=runtime.chromium.launch(headless=True);page=setup(browser)
        page.evaluate('''()=>{window.result=RaijinRegionalMaintenance.run(async()=>applied++).catch(error=>window.failure=error.message)}''')
        page.get_by_role('dialog',name='Preparando manutenção').wait_for()
        page.evaluate('''()=>{current={active:true,state:'QUIESCENT',quiescent:true,
          execution_id:'different-execution',generation:2,workers:[]}}''')
        page.wait_for_function('typeof failure === "string"',timeout=10000)
        assert 'mudou ou foi encerrada' in page.evaluate('failure')
        assert page.evaluate('applied') == 0
        browser.close()


def test_already_quiescent_maintenance_is_reused_and_not_reentered():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser=runtime.chromium.launch(headless=True);page=setup(browser)
        page.evaluate('''()=>{current={active:true,state:'QUIESCENT',quiescent:true,
          execution_id:'existing',generation:9,workers:[]};window.result=RaijinRegionalMaintenance.run(async()=>applied++)}''')
        page.wait_for_function('applied===1')
        assert page.evaluate("calls.every(item=>item.method==='GET')")
        assert page.locator('#app').evaluate('(element)=>element.inert') is False
        browser.close()


def test_platform_update_in_progress_blocks_the_rollout():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser=runtime.chromium.launch(headless=True);page=setup(browser)
        page.evaluate('''()=>{current={active:true,state:'UPDATING',quiescent:true,
          execution_id:'existing',generation:9,workers:[]};window.result=RaijinRegionalMaintenance.run(async()=>applied++).catch(e=>window.failure=e.message)}''')
        page.wait_for_function('typeof failure === "string"')
        assert 'outro processo' in page.evaluate('failure') and page.evaluate('applied') == 0
        assert page.evaluate("calls.every(item=>item.method==='GET')")
        browser.close()


def test_held_workers_do_not_override_other_maintenance_blockers():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser=runtime.chromium.launch(headless=True);page=setup(browser)
        page.evaluate('''()=>{current={active:true,state:'DRAINING',quiescent:false,protocol:1,
          execution_id:'existing',generation:9,blockers:['Operação local em execução'],
          workers:['raikou-shin','raikou-sei','raikou-ko','raikou-kai','raikou-kei','raiju'].map(component=>({component,state:'HELD',generation:9,protocol:1}))};
          window.result=RaijinRegionalMaintenance.run(async()=>applied++)}''')
        page.get_by_text('Operação local em execução').wait_for()
        assert page.locator('#regional-maintenance-session .held').count() == 6
        assert page.evaluate('applied') == 0
        page.get_by_role('button',name='Cancelar acompanhamento').click()
        page.wait_for_function("!document.querySelector('#regional-maintenance-session')")
        browser.close()


def test_failed_apply_never_ends_maintenance():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser=runtime.chromium.launch(headless=True);page=setup(browser)
        page.evaluate('''()=>{current={active:true,state:'QUIESCENT',quiescent:true,
          execution_id:'existing',generation:9,workers:[]};window.result=RaijinRegionalMaintenance.run(async()=>{throw Error('perfil divergente')}).catch(e=>window.failure=e.message)}''')
        page.wait_for_function("failure==='perfil divergente'")
        assert page.evaluate("calls.every(item=>!item.path.endsWith('/resume'))")
        assert page.locator('#app').evaluate('(element)=>element.inert') is False
        browser.close()


def test_closed_edit_during_confirmation_never_enters_maintenance():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser=runtime.chromium.launch(headless=True);page=setup(browser)
        page.evaluate('''()=>{window.valid=true;window.ask=()=>new Promise(resolve=>window.answer=resolve);
          window.result=RaijinRegionalMaintenance.run(async()=>applied++,{canContinue:()=>valid})}''')
        page.wait_for_function('typeof answer === "function"')
        page.evaluate('valid=false;answer(true)')
        assert page.evaluate('result') is False
        assert page.evaluate("calls.every(item=>item.method==='GET')")
        assert page.evaluate('applied') == 0
        browser.close()


def test_lost_connection_does_not_show_stale_worker_as_held():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser=runtime.chromium.launch(headless=True);page=setup(browser)
        page.evaluate('''()=>{const original=setTimeout;window.setTimeout=(fn,ms,...args)=>original(fn,ms===3000?40:ms,...args);
          let n=0;window.api=async(path,options={})=>{if(options.method==='POST')return {active:true,state:'DRAINING',
            execution_id:'x',generation:1,protocol:1,workers:[{component:'raikou-shin',state:'HELD',generation:1,protocol:1}]};
            if(n++===0)return {active:false,state:'NORMAL'};throw Error('offline')};
          window.result=RaijinRegionalMaintenance.run(async()=>applied++)}''')
        page.get_by_text('Não foi possível atualizar o estado; tentando reconectar.').wait_for()
        assert page.locator('#regional-maintenance-session .held').count() == 0
        assert page.evaluate('applied') == 0
        page.get_by_role('button',name='Cancelar acompanhamento').click()
        page.wait_for_function("!document.querySelector('#regional-maintenance-session')")
        browser.close()


def test_reloaded_tab_restores_wait_without_reapplying_profile():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runtime:
        browser=runtime.chromium.launch(headless=True);page=setup(browser)
        page.evaluate('''()=>{sessionStorage.setItem('raijin-regional-maintenance-wait','execution-1');
          current={active:true,state:'DRAINING',quiescent:false,execution_id:'execution-1',generation:1,workers:[]};
          document.dispatchEvent(new Event('raijin:auth-ready'))}''')
        page.get_by_role('dialog',name='Preparando manutenção').wait_for()
        assert page.locator('#app').evaluate('(element)=>element.inert') is True
        page.evaluate('''()=>{current={active:true,state:'QUIESCENT',quiescent:true,
          execution_id:'execution-1',generation:1,workers:[]}}''')
        page.wait_for_function("!document.querySelector('#regional-maintenance-session')",timeout=10000)
        assert page.evaluate('applied') == 0
        assert page.evaluate("calls.every(item=>item.method==='GET')")
        assert 'revise e confirme novamente' in page.evaluate('messages[0][0]')
        assert page.evaluate("sessionStorage.getItem('raijin-regional-maintenance-wait')") is None
        browser.close()
