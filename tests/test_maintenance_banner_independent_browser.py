"""Maintenance status must not wait for the administrative work preview."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


def test_banner_is_visible_while_preview_is_pending_or_fails():
    playwright = pytest.importorskip('playwright.sync_api')
    source = Path('app/static/maintenance-ui.js').read_text()
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<main id="view-settings" class="active"></main><div id="settings-menu-options"></div>')
        page.evaluate('''() => {
          window.raijinConsoleRole='ADMIN';window.calls=[];window.failPreview=null;
          window.api=(path,options)=>{
            calls.push({path,method:options?.method||'GET'});
            if(path==='/api/maintenance')return Promise.resolve({active:true,state:'DRAINING',execution_id:'a'.repeat(32)});
            if(path==='/api/admin/maintenance/preview')return new Promise((_resolve,reject)=>{failPreview=reject});
            throw Error('unexpected operation');
          };
        }''')
        page.add_script_tag(content=source)
        page.wait_for_function('failPreview !== null')
        banner = page.locator('#raijin-maintenance-banner')
        assert banner.is_visible()
        assert 'entrando em manutenção' in banner.inner_text()
        assert page.locator('#maintenance-resume').count() == 0
        page.evaluate("failPreview(Error('preview unavailable'))")
        page.wait_for_function("document.querySelector('#raijin-maintenance-banner').title.includes('preview unavailable')")
        assert banner.is_visible()
        assert page.evaluate("calls.every(call=>call.method==='GET')")
        browser.close()
