"""Opt-in real Chromium tests; install Playwright separately, not in runtime."""

import json
import os
from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in isolated Chromium UI tests")


def test_manual_progress_and_blockers():
    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_default_timeout(5000)
        page.set_content('<main class="active" id="view-settings"></main>')
        page.evaluate("""() => {
          window.raijinConsoleRole='ADMIN'; window.ask=async()=>true;
          window.data={active:false,state:'NORMAL'};
          window.api=async path=>{
            if(window.offline)throw Error('offline');
            if(path.endsWith('/enter'))window.data={
              active:true,state:'DRAINING',generation:1,execution_id:'test',quiescent:false,
              blockers:['Transferência atribuída ainda não liberada'],
              execution:{created_at:'2026-12-21T14:00:00Z'},observed_at:'2026-12-21T14:00:07Z',
              checkpoints:['raikou-shin','raikou-sei','raikou-ko','raikou-kai','raiju','raikou-kei']
                .map((component,i)=>({component,state:i<4?'HELD':i===4?'WORKING':'WAITING'}))
            };
            return {...data,categories:{transfer_leases:{count_lower_bound:1,more:false,items:[{multipart:true}]}}};
          };
        }""")
        page.add_script_tag(content=Path("app/static/maintenance-ui.js").read_text())
        page.locator('#maintenance-enter').click()
        side=page.locator('.maintenance-checklist')
        side.get_by_text('Aguardando checkpoint multipart').wait_for()
        assert '4/6' in side.inner_text()
        assert side.locator('tbody tr').count()==6
        page.evaluate("data.observed_at='2026-12-21T14:00:21Z';data.checkpoints.forEach(c=>c.state='HELD');raijinMaintenance.refresh()")
        assert '6/6' in side.inner_text()
        assert '7s' in side.inner_text() and '21s' in side.inner_text()
        assert page.locator('#maintenance-resume').is_disabled()
        assert 'Manutenção confirmada' not in page.locator('#raijin-maintenance-banner').inner_text()
        page.evaluate("Object.assign(data,{state:'QUIESCENT',quiescent:true,blockers:[]});raijinMaintenance.refresh()")
        assert 'Manutenção confirmada' in page.locator('#raijin-maintenance-banner').inner_text()
        page.evaluate("window.offline=true;raijinMaintenance.refresh()")
        assert 'indisponível' in page.locator('#raijin-maintenance-banner').inner_text()
        assert page.locator('#maintenance-resume').is_disabled()
        browser.close()


def test_maintenance_language_switch_reuses_snapshot_and_localizes_error_popup():
    playwright = pytest.importorskip("playwright.sync_api")
    catalogs = {locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text()) for locale in ('en-US','pt-BR')}
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<main class="active" id="view-settings"></main>')
        page.evaluate("""catalogs=>{
          window.raijinConsoleRole='ADMIN';window.locale='pt-BR';window.calls=0;
          window.raijinLocale=()=>locale;
          window.t=(key,args={})=>(catalogs[locale][key]||key).replace(/{{([a-z]+)}}/gi,(_,name)=>args[name]??'');
          window.uiText=key=>catalogs[locale][key]||key;
          window.api=async()=>{calls++;if(window.offline)throw Error('offline');
            return {active:true,state:'DRAINING',generation:1,execution_id:'run',quiescent:false,
              blockers:['Aguardando confirmação de repouso: raiju'],
              categories:{transfer_leases:{count_lower_bound:0,more:false,items:[]}}};
          };
        }""", catalogs)
        page.add_script_tag(content=Path('app/static/maintenance-ui.js').read_text())
        panel=page.locator('#console-maintenance-section')
        panel.get_by_role('heading',name='Bloqueios atuais').wait_for()
        before=page.evaluate('calls')
        page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        panel.get_by_role('heading',name='Current blockers').wait_for()
        assert 'Waiting for checkpoint confirmation: raiju' in panel.inner_text()
        assert panel.get_by_role('progressbar',name='Workers at rest').count()==1
        assert page.evaluate('calls')==before
        page.evaluate('window.offline=true;raijinMaintenance.refresh()')
        banner=page.locator('#raijin-maintenance-banner')
        assert 'Could not refresh maintenance status' in banner.get_attribute('data-popup-text')
        assert banner.get_attribute('title') is None
        page.evaluate("locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'Não foi possível atualizar a manutenção' in banner.get_attribute('data-popup-text')
        browser.close()


@pytest.mark.parametrize('active', [True, False])
def test_language_change_preserves_pending_maintenance_action_and_conflict(active):
    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_default_timeout(5000)
        check_pending_maintenance_action(page, active)
        browser.close()


def check_pending_maintenance_action(page, active):
    catalogs = {locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text()) for locale in ('en-US','pt-BR')}
    page.set_content('<main class="active" id="view-settings"></main>')
    page.evaluate("""({catalogs,active})=>{
      window.raijinConsoleRole='ADMIN';window.locale='pt-BR';window.posts=0;
      window.raijinLocale=()=>locale;
      window.t=(key,args={})=>(catalogs[locale][key]||key).replace(/{{([a-z]+)}}/gi,(_,name)=>args[name]??'');
      window.uiText=key=>catalogs[locale][key]||key;
      window.ask=async()=>true;
      window.api=async(path,options)=>{
        if(options?.method==='POST'){
          posts++;
          return new Promise((_,reject)=>window.deny=()=>reject(Object.assign(
            Error('O estado da manutenção mudou; atualize a prévia.'), {status:409})));
        }
        return {active,state:active?'QUIESCENT':'NORMAL',generation:1,execution_id:'run',quiescent:active,
          blockers:[],categories:{transfer_leases:{count_lower_bound:0,more:false,items:[]}}};
      };
    }""", {'catalogs':catalogs,'active':active})
    page.add_script_tag(path='app/static/button-tooltips.js')
    page.add_script_tag(path='app/static/maintenance-ui.js')
    control=page.locator('#maintenance-resume' if active else '#maintenance-enter')
    control.click()
    page.wait_for_function('window.posts===1')
    page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert control.is_disabled()
    assert ('maintenance' if active else 'checkpoints') in control.get_attribute('data-tooltip-description')
    page.evaluate('deny()')
    message=page.locator('#maintenance-action-message')
    page.get_by_text('Maintenance status changed. Refresh the preview.').wait_for()
    page.evaluate("locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'O estado da manutenção mudou' in message.inner_text()
    assert control.is_enabled()
    assert page.evaluate('posts')==1


def test_paused_banner_manual_resume_and_reload(tmp_path):
    playwright = pytest.importorskip("playwright.sync_api")
    source = Path("app/static/maintenance-ui.js").read_text()
    shell = Path("app/static/index.html").read_text()
    settings_functions = shell[shell.index("let activeSettingsTopic=[];"):shell.index("function showView(")]
    document = '''<html><head><style>#view-settings{display:none}.hidden{display:none}</style></head><body>
      <div id="settings-menu-options"></div><main id="view-settings"></main>
      <section id="settings-topic-modal" class="hidden"><h2 id="settings-topic-modal-title"></h2>
      <div id="settings-topic-modal-content"></div></section></body></html>'''
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width":1440,"height":1000})
        page.set_content(document)
        page.evaluate("() => {window.$=selector=>document.querySelector(selector);window.openModal=selector=>$(selector).classList.remove('hidden');window.closeModal=selector=>$(selector).classList.add('hidden')}")
        page.add_script_tag(content=settings_functions)
        page.evaluate('''() => {
          window.calls=[]; window.confirmed=false;
          window.ask=async()=>window.confirmed;
          window.data={active:true,state:'PAUSED_AFTER_UPDATE',execution_id:'a'.repeat(32),quiescent:true,
            capability_ready:true,blockers:[],previous_policy:{continuous_transfer_drain_requested:true},
            execution:{actor:'admin',reason:'<script>unsafe</script>',created_at:'2026-12-01T17:00:00Z'}};
          window.api=async(path,options)=>{
            window.calls.push({path,options});
            if(options?.method==='POST'){window.data.active=false;window.data.state='NORMAL'}
            return JSON.parse(JSON.stringify(window.data));
          };
        }''')
        page.add_script_tag(content=source)
        banner = page.locator("#raijin-maintenance-banner")
        banner.wait_for(state="visible")
        # Authentication may become known after the first maintenance response.
        page.evaluate("window.raijinConsoleRole='ADMIN';document.dispatchEvent(new Event('raijin:auth-ready'))")
        page.locator("#maintenance-open-settings").wait_for()
        page.locator("#maintenance-settings-menu").click()
        page.locator("#settings-topic-modal-content #maintenance-resume").wait_for(state="visible")
        page.locator("#maintenance-resume").click()
        assert page.evaluate("window.calls.filter(c=>c.options?.method==='POST').length") == 0
        assert "drenagem global já estava ativada" in page.locator("#console-maintenance-section").inner_text()
        assert page.locator("#console-maintenance-section script").count() == 0
        page.screenshot(path=str(tmp_path / "maintenance-paused.png"))
        page.evaluate("window.confirmed=true")
        page.locator("#maintenance-resume").click()
        banner.wait_for(state="hidden")
        posted = page.evaluate("window.calls.filter(c=>c.options?.method==='POST')")
        assert len(posted) == 1 and posted[0]["path"] == "/api/admin/maintenance/resume"
        assert '"confirmed":true' in posted[0]["options"]["body"]
        # A fresh document reads the server hold again; it never posts resume.
        page.set_content(document)
        page.evaluate("window.data.active=true;window.data.state='ERROR_PAUSED';window.calls=[]")
        page.add_script_tag(content=source)
        page.locator("#raijin-maintenance-banner").wait_for(state="visible")
        assert page.evaluate("window.calls.every(c=>!c.options?.method)")
        browser.close()


@pytest.mark.parametrize("width,height", [(1920, 1080), (1024, 768), (390, 844), (320, 568)])
def test_banner_has_own_space_and_never_covers_dialog_or_footer(width, height, tmp_path):
    playwright = pytest.importorskip("playwright.sync_api")
    shell = Path("app/static/index.html").read_text()
    styles = "\n".join(re.findall(r"<style>(.*?)</style>", shell, re.S))
    styles += Path("app/static/operational-shell.css").read_text()
    document = '''<html><head></head><body>
      <header class="app-banner"><strong>RAIJIN</strong></header>
      <main id="view-dashboard" class="view active"><section class="card">
        <button id="first-control">Controle da página</button>
        <div style="height:1600px"></div><p id="last-content">Última informação</p>
      </section></main>
      <main id="view-queue" class="view"><section class="card">
        <button>Outra tela</button><div style="height:1600px"></div>
      </section></main>
      <main id="view-settings" class="view"></main>
      <footer class="operational-statusbar"><div class="operational-statusbar-inner">
        <div class="statusbar-ticker idle">Outra mensagem operacional</div>
      </div></footer>
      <section id="settings-topic-modal" class="modal hidden"><div class="modal-panel">
        <h2>Manutenção</h2><button id="dialog-action">Encerrar manutenção</button>
      </div></section></body></html>'''
    with playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": width, "height": height})
        page.set_content(document)
        page.add_style_tag(content=styles)
        page.evaluate('''() => {
          window.raijinConsoleRole='ADMIN';
          window.data={active:true,state:'QUIESCENT',quiescent:true,blockers:[]};
          window.api=async()=>structuredClone(window.data);
        }''')
        page.add_script_tag(content=Path("app/static/maintenance-ui.js").read_text())
        banner = page.locator("#raijin-maintenance-banner")
        banner.wait_for(state="visible")
        bounds = banner.bounding_box()
        header = page.locator("header").bounding_box()
        control = page.locator("#first-control").bounding_box()
        assert bounds["y"] >= header["y"] + header["height"]
        assert control["y"] >= bounds["y"] + bounds["height"]
        assert bounds["x"] >= 0 and bounds["x"] + bounds["width"] <= width
        assert page.evaluate("getComputedStyle(document.querySelector('#raijin-maintenance-banner')).position") == "static"
        # Scroll real content, not just the document: the reserved banner row
        # stays at its original position and no content runs behind it.
        main = page.locator("#view-dashboard")
        page.mouse.move(width / 2, main.bounding_box()["y"] + 25)
        page.mouse.wheel(0, 700)
        page.wait_for_function("document.querySelector('#view-dashboard').scrollTop > 300")
        assert banner.bounding_box() == bounds
        main_bounds = main.bounding_box()
        assert main_bounds["y"] >= bounds["y"] + bounds["height"]
        page.screenshot(path=str(tmp_path / f"maintenance-scroll-{width}.png"))
        main.evaluate("node=>node.scrollTop=node.scrollHeight")
        last = page.locator("#last-content").bounding_box()
        footer = page.locator("footer").bounding_box()
        assert last["y"] + last["height"] <= footer["y"]
        assert main_bounds["y"] + main_bounds["height"] <= footer["y"]
        assert page.evaluate("window.scrollY") == 0
        page.evaluate("document.body.classList.add('modal-open');document.querySelector('#settings-topic-modal').classList.remove('hidden')")
        assert page.locator("#dialog-action").is_visible()
        assert page.evaluate('''() => {
          const box=document.querySelector('#raijin-maintenance-banner').getBoundingClientRect();
          return Boolean(document.elementFromPoint(box.x+8,box.y+8).closest('#settings-topic-modal'));
        }''')
        assert main.evaluate("node=>getComputedStyle(node).overflowY") == "hidden"
        page.screenshot(path=str(tmp_path / f"maintenance-layout-{width}.png"))
        page.evaluate("document.body.classList.remove('modal-open');document.querySelector('#settings-topic-modal').classList.add('hidden')")
        # Real navigation still resets the selected view's scroll position.
        page.evaluate("window.$=selector=>document.querySelector(selector);window.syncStatusbarContext=()=>{}")
        page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith("function showView(")))
        page.evaluate("showView('queue',{persist:false,load:false})")
        queue = page.locator("#view-queue")
        queue.evaluate("node=>node.scrollTop=500")
        page.evaluate("showView('dashboard',{persist:false,load:false});showView('queue',{persist:false,load:false})")
        page.wait_for_function("document.querySelector('#view-queue').scrollTop === 0")
        assert banner.bounding_box() == bounds
        page.evaluate("showView('dashboard',{persist:false,load:false});window.data.active=false;window.data.state='NORMAL'")
        page.evaluate("window.raijinMaintenance.refresh()")
        banner.wait_for(state="hidden")
        assert page.locator("#first-control").bounding_box()["y"] < control["y"]
        assert page.evaluate("getComputedStyle(document.body).display") != "flex"
        assert main.evaluate("node=>getComputedStyle(node).overflowY") == "visible"
        browser.close()
