"""Opt-in real Chromium tests; install Playwright separately, not in runtime."""

import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in isolated Chromium UI tests")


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
