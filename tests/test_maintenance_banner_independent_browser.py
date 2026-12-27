"""Maintenance status must not wait for the administrative work preview."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


def test_closing_settings_releases_only_the_preview_and_keeps_the_hold():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    close=next(line for line in shell.splitlines() if line.startswith('function closeSettingsTopicModal('))
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<main id="view-settings"></main><div id="settings-menu-options"></div>'
                         '<section id="settings-topic-modal"><div id="settings-topic-modal-content"></div></section>')
        page.add_script_tag(content='let activeSettingsTopic=[];const $=s=>document.querySelector(s);'+close)
        page.evaluate("""()=>{
          window.raijinConsoleRole='ADMIN';window.samples=[];window.statusCalls=0;
          window.api=(path,opts)=>path==='/api/maintenance'
            ? (++statusCalls,Promise.resolve({active:true,state:'DRAINING',execution_id:'a'.repeat(32),generation:1}))
            : new Promise(resolve=>samples.push({resolve,signal:opts.signal}));
        }""")
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/maintenance-ui.js').read_text())
        page.wait_for_selector('#console-maintenance-section',state='attached')
        page.evaluate("""()=>{
          activeSettingsTopic=[$('#console-maintenance-section')];
          $('#settings-topic-modal-content').append(...activeSettingsTopic);
          return raijinMaintenance.refresh();
        }""")
        page.wait_for_function('samples.length===1')
        page.evaluate('closeSettingsTopicModal()')
        assert page.evaluate('samples[0].signal.aborted')
        page.evaluate("samples[0].resolve({});void raijinMaintenance.refresh()")
        page.wait_for_function('statusCalls>=3')
        assert page.evaluate('samples.length')==1
        assert page.locator('#raijin-maintenance-banner').is_visible()
        browser.close()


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
        assert page.locator('#maintenance-resume').is_disabled()
        page.evaluate("failPreview(Error('preview unavailable'))")
        page.wait_for_function("document.querySelector('#raijin-maintenance-banner').dataset.popupText?.includes('Resposta inesperada')")
        assert 'preview unavailable' not in page.locator('#raijin-maintenance-banner').get_attribute('data-popup-text')
        assert banner.get_attribute('title') is None
        assert banner.is_visible()
        assert page.evaluate("calls.every(call=>call.method==='GET')")
        browser.close()


def test_slow_preview_does_not_block_status_or_restore_an_old_hold():
    playwright = pytest.importorskip('playwright.sync_api')
    source = Path('app/static/maintenance-ui.js').read_text()
    coordinator = Path('app/static/console-panel-reads.js').read_text()
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<main id="view-settings" class="active"></main><div id="settings-menu-options"></div>')
        page.evaluate('''() => {
          window.raijinConsoleRole='ADMIN';window.calls=[];window.finishPreview=null;
          window.state={active:true,state:'DRAINING',execution_id:'a'.repeat(32),generation:1,quiescent:false,blockers:[]};
          window.api=(path,options)=>{
            calls.push({path,method:options?.method||'GET'});
            if(path==='/api/maintenance')return Promise.resolve(structuredClone(state));
            if(path==='/api/admin/maintenance/preview')return new Promise(resolve=>{finishPreview=resolve});
            throw Error('unexpected operation');
          };
        }''')
        page.add_script_tag(content=coordinator)
        page.add_script_tag(content=source)
        page.wait_for_function('finishPreview !== null')
        assert page.locator('#raijin-maintenance-banner').is_visible()
        page.evaluate("state={active:false,state:'NORMAL',execution_id:null,generation:2,quiescent:false,blockers:[]};raijinMaintenance.refresh()")
        page.locator('#raijin-maintenance-banner').wait_for(state='hidden')
        page.evaluate("finishPreview({active:true,state:'DRAINING',execution_id:'a'.repeat(32),generation:1,categories:{pending_tasks:{count_lower_bound:999,items:[]}}})")
        page.wait_for_timeout(100)
        assert not page.locator('#raijin-maintenance-banner').is_visible()
        assert '999' not in page.locator('#console-maintenance-section').inner_text()
        assert page.evaluate("calls.filter(call=>call.path==='/api/maintenance').length") == 2
        assert page.evaluate("calls.every(call=>call.method==='GET')")
        browser.close()


def test_inflight_status_before_resume_cannot_restore_old_maintenance():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/maintenance-ui.js').read_text()
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<main id="view-settings" class="active"></main><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{
          window.raijinConsoleRole='ADMIN';window.ask=async()=>true;window.calls=[];window.finishOld=null;
          window.old={active:true,state:'QUIESCENT',execution_id:'a'.repeat(32),generation:1,quiescent:true,blockers:[]};
          window.api=(path,options)=>{
            calls.push({path,method:options?.method||'GET'});
            if(path==='/api/admin/maintenance/preview')return Promise.resolve({...old,categories:{pending_tasks:{count_lower_bound:0,items:[],more:false}}});
            if(path==='/api/admin/maintenance/resume')return Promise.resolve({ok:true});
            if(path==='/api/maintenance'){
              const count=calls.filter(call=>call.path===path).length;
              if(count===1)return Promise.resolve({...old});
              if(count===2)return new Promise(resolve=>finishOld=resolve);
              return Promise.resolve({active:false,state:'NORMAL',execution_id:null,generation:1,quiescent:false,blockers:[]});
            }
            throw Error('unexpected operation');
          };
        }''')
        page.add_script_tag(content=source)
        page.locator('#maintenance-resume').wait_for()
        page.evaluate('void raijinMaintenance.refresh()')
        page.wait_for_function('finishOld !== null')
        page.locator('#maintenance-resume').click()
        page.wait_for_function("calls.some(call=>call.method==='POST')")
        page.evaluate('finishOld({...old})')
        page.locator('#raijin-maintenance-banner').wait_for(state='hidden')
        assert page.evaluate("calls.filter(call=>call.method==='POST').length")==1
        assert page.evaluate("calls.filter(call=>call.path==='/api/maintenance').length")==3
        browser.close()


def test_same_preview_keeps_focus_and_open_details_during_background_refresh():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/maintenance-ui.js').read_text()
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<main id="view-settings" class="active"></main><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{
          window.raijinConsoleRole='ADMIN';window.ask=async()=>false;window.previewCalls=0;
          window.state={active:true,state:'QUIESCENT',execution_id:'a'.repeat(32),generation:1,quiescent:true,blockers:[]};
          window.api=(path)=>path==='/api/admin/maintenance/preview'?
            (++previewCalls===1?Promise.resolve({...state,categories:{pending_tasks:{count_lower_bound:1,items:[],more:false}}}):new Promise(resolve=>window.finishPreview=resolve)):
            Promise.resolve({...state});
        }''')
        page.add_script_tag(content=source)
        detail=page.locator('.maintenance-preview details').first
        detail.wait_for()
        detail.locator('summary').click()
        page.locator('#maintenance-resume').focus()
        page.evaluate('raijinMaintenance.refresh()')
        page.wait_for_function('typeof finishPreview === "function"')
        assert detail.get_attribute('open') is not None
        assert page.locator('#maintenance-resume:focus').count()==1
        page.evaluate("finishPreview({...state,categories:{pending_tasks:{count_lower_bound:1,items:[],more:false}}})")
        page.wait_for_function("!document.querySelector('[data-maintenance-preview-status]').textContent")
        assert detail.get_attribute('open') is not None
        assert page.locator('#maintenance-resume:focus').count()==1
        browser.close()


def test_preview_timeout_releases_slot_even_if_transport_ignores_abort():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/maintenance-ui.js').read_text()
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<main id="view-settings" class="active"></main><div id="settings-menu-options"></div>')
        page.clock.install()
        page.evaluate('''()=>{
          window.raijinConsoleRole='ADMIN';window.previewCalls=0;window.statusCalls=0;
          window.api=(path)=>path==='/api/admin/maintenance/preview'?
            (++previewCalls,new Promise(()=>{})):
            (++statusCalls,Promise.resolve({active:true,state:'DRAINING',execution_id:'a'.repeat(32),generation:1,quiescent:false,blockers:[]}));
        }''')
        page.add_script_tag(content=source)
        page.wait_for_function('previewCalls===1')
        page.clock.fast_forward(31000)
        page.wait_for_function("document.querySelector('[data-maintenance-preview-status]').textContent.includes('demorou')")
        assert page.evaluate('previewCalls')==1
        page.clock.fast_forward(5000)
        page.evaluate('raijinMaintenance.refresh()')
        page.wait_for_function('previewCalls===2')
        assert page.evaluate('statusCalls')>=2
        browser.close()


def test_invalid_preview_preserves_last_successful_sample():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/maintenance-ui.js').read_text()
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<main id="view-settings" class="active"></main><div id="settings-menu-options"></div>')
        page.evaluate('''()=>{
          window.raijinConsoleRole='ADMIN';window.previewCalls=0;
          window.state={active:true,state:'QUIESCENT',execution_id:'a'.repeat(32),generation:1,quiescent:true,blockers:[]};
          window.api=(path)=>path==='/api/admin/maintenance/preview'?
            Promise.resolve({...state,categories:++previewCalls===1?
              {pending_tasks:{count_lower_bound:1,items:[{id:123}],more:false}}:
              {pending_tasks:{count_lower_bound:0,items:'invalid',more:false}}}):Promise.resolve({...state});
        }''')
        page.add_script_tag(content=source)
        page.get_by_text('#123',exact=False).wait_for(state='attached')
        page.evaluate('raijinMaintenance.refresh()')
        page.wait_for_function("document.querySelector('[data-maintenance-preview-status]').textContent.includes('Não foi possível')")
        assert page.get_by_text('#123',exact=False).count()==1
        assert page.locator('#raijin-maintenance-banner').is_visible()
        assert page.locator('#maintenance-resume').is_enabled()
        browser.close()


def test_invalid_status_cannot_clear_a_known_maintenance_hold():
    playwright=pytest.importorskip('playwright.sync_api')
    source=Path('app/static/maintenance-ui.js').read_text()
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<main id="view-settings" class="active"></main>')
        page.evaluate('''()=>{
          window.raijinConsoleRole='VIEWER';
          window.maintenanceStatus={active:true,state:'DRAINING'};
          window.api=()=>Promise.resolve({...maintenanceStatus});
        }''')
        page.add_script_tag(content=source)
        banner=page.locator('#raijin-maintenance-banner')
        banner.wait_for(state='visible')
        page.evaluate("maintenanceStatus={active:false,state:'UPDATING'};raijinMaintenance.refresh()")
        page.wait_for_function("document.querySelector('#raijin-maintenance-banner').dataset.popupText?.includes('inválido')")
        assert banner.is_visible()
        page.evaluate("maintenanceStatus={active:false,state:'NORMAL'};raijinMaintenance.refresh()")
        banner.wait_for(state='hidden')
        browser.close()
