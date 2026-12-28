"""Automation component in Chromium; all transport is mocked locally."""
import os
from pathlib import Path
import pytest

from console_freshness_browser import install_freshness

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


@pytest.fixture
def page():
    pw=pytest.importorskip('playwright.sync_api')
    with pw.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True,args=['--no-sandbox'])
        page=browser.new_page()
        page.route('**/*',lambda route:route.fulfill(content_type='text/html',body='<style>.hidden{display:none}</style><div id="settings-menu-options"></div>'))
        page.goto('https://raijin.test/')
        page.clock.install()
        install_freshness(page)
        page.evaluate("""()=>{
          window.raijinConsoleRole='ADMIN';window.calls=[];window.items=[];window.approved=true;
          window.ask=async()=>approved;window.raijinLocale=()=> 'pt-BR';
          window.fail=false;window.defer=false;window.pendingReads=[];
          window.cfg={revision:1,enabled:false,cron:'0 * * * *',timezone:'America/Sao_Paulo',
            prefix:'raijin',include_archived:true,par_configured:false,effective_enabled:false,
            next_occurrences:['2026-12-08T03:00:00Z']};
          window.api=async(path,options={})=>{
            const method=options.method||'GET',body=options.body?JSON.parse(options.body):null;
            calls.push({path,method,body});
            if(method==='POST'){
              if(window.lose){lose=false;throw Error('resposta perdida')}
              if(path.endsWith('/settings')){cfg={...cfg,...body,revision:cfg.revision+1};return cfg}
              if(path.endsWith('/par/remove')){cfg.par_configured=false;cfg.effective_enabled=false;cfg.revision++;return cfg}
              if(path.endsWith('/par')){cfg.par_configured=true;cfg.revision++;return cfg}
              return {id:'a'.repeat(32),state:'ENUMERATING'};
            }
            if(fail)throw Error('temporário');
            if(path.includes('/preview?')){if(window.previewFail)throw Error('intervalo mínimo de 15 minutos');return {timezone:new URL(path,location.origin).searchParams.get('timezone'),next_occurrences:cfg.next_occurrences}}
            if(defer)return new Promise(resolve=>pendingReads.push(resolve));
            return {config:{...cfg},items,next_cursor:null,cycle:null};
          };
        }""")
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/executive-automation.js').read_text())
        yield page
        browser.close()


def modal(page):return page.locator('#executive-automation-modal')
def posts(page):return page.evaluate("calls.filter(c=>c.method==='POST')")
def open(page):page.evaluate('RaijinExecutiveAutomation.open()')
def attach(page):page.evaluate('cfg.par_configured=true');open(page)


def test_open_is_readonly_disabled_by_default_and_no_par_blocks_actions(page):
    open(page)
    assert modal(page).is_visible()
    assert 'Agenda desativada' in modal(page).inner_text()
    assert modal(page).locator('[name=cron]').input_value()=='0 * * * *'
    assert modal(page).locator('[name=timezone]').input_value()=='America/Sao_Paulo'
    assert modal(page).locator('[data-action=run]').is_disabled()
    assert modal(page).locator('[name=enabled]').is_disabled()
    page.clock.run_for(10_001)
    assert posts(page)==[]


def test_only_admin_can_open(page):
    page.evaluate("raijinConsoleRole='VIEWER';RaijinExecutiveAutomation.open()")
    assert page.evaluate('calls.length')==0 and modal(page).count()==0


def test_par_is_password_not_returned_and_cleared_after_save_or_close(page):
    open(page)
    field=modal(page).locator('[name=par_url]')
    assert field.get_attribute('type')=='password'
    field.fill('https://objectstorage.sa-saopaulo-1.oraclecloud.com/p/TEST_ONLY/n/test/b/b/o/')
    modal(page).get_by_role('button',name='Salvar/substituir PAR').click()
    page.wait_for_function("calls.some(c=>c.path.endsWith('/par')&&c.method==='POST')")
    page.wait_for_function("document.querySelector('[name=par_url]').value===''")
    assert posts(page)[0]['body']['confirm_replace'] is False
    assert 'TEST_ONLY' not in page.content()
    field.fill('secret-new')
    modal(page).get_by_role('button',name='Fechar',exact=True).click()
    assert field.input_value()==''
    page.clock.run_for(30_000)
    assert len(posts(page))==1


def test_save_schedule_and_probe_are_explicit_not_triggered_by_refresh(page):
    attach(page)
    modal(page).locator('[name=cron]').fill('*/15 * * * *')
    modal(page).locator('[name=enabled]').check()
    page.clock.run_for(351)
    page.wait_for_function("!document.querySelector('#executive-automation-settings button').disabled")
    modal(page).get_by_role('button',name='Salvar agenda',exact=True).click()
    page.wait_for_function("calls.some(c=>c.path.endsWith('/settings')&&c.method==='POST')")
    assert posts(page)[0]['body']['enabled'] is True
    page.evaluate('approved=false')
    modal(page).locator('[data-action=test]').click()
    assert len(posts(page))==1
    page.evaluate('approved=true')
    modal(page).locator('[data-action=test]').click()
    page.wait_for_function("calls.some(c=>c.path.endsWith('/test')&&c.method==='POST')")
    assert posts(page)[1]['body']['confirm_write'] is True
    page.clock.run_for(30_001)
    assert len(posts(page))==2


def test_lost_run_response_reuses_request_key_and_remove_requires_confirmation(page):
    attach(page);page.evaluate('window.lose=true')
    modal(page).locator('[data-action=run]').click()
    page.wait_for_function("document.querySelector('#executive-automation-message').textContent.includes('Não confirmado')")
    modal(page).locator('[data-action=run]').click()
    page.wait_for_function("calls.filter(c=>c.method==='POST').length===2")
    assert posts(page)[0]['body']['request_key']==posts(page)[1]['body']['request_key']
    page.evaluate('approved=false')
    modal(page).locator('[data-action=remove]').click()
    assert len(posts(page))==2
    page.evaluate('approved=true')
    modal(page).locator('[data-action=remove]').click()
    page.wait_for_function("calls.some(c=>c.path.endsWith('/par/remove')&&c.method==='POST')")
    assert posts(page)[2]['body']['confirm'] is True


def test_remote_configuration_change_does_not_overwrite_unsaved_fields(page):
    attach(page)
    modal(page).locator('[name=cron]').fill('0 3 * * *')
    page.evaluate('cfg.revision=2;cfg.cron="0 4 * * *"')
    page.clock.run_for(10_001)
    assert modal(page).locator('[name=cron]').input_value()=='0 3 * * *'
    assert modal(page).get_by_role('button',name='Salvar agenda',exact=True).is_disabled()
    modal(page).locator('[data-action=refresh]').click()
    page.wait_for_function("document.querySelector('[name=cron]').value==='0 4 * * *'")
    assert posts(page)==[]


def test_failed_initial_status_keeps_mutations_disabled_and_allows_retry(page):
    page.evaluate('fail=true');open(page)
    assert modal(page).get_by_role('button',name='Salvar agenda',exact=True).is_disabled()
    assert not modal(page).locator('[data-action=refresh]').is_disabled()
    page.evaluate('fail=false')
    modal(page).locator('[data-action=refresh]').click()
    page.wait_for_function("!document.querySelector('#executive-automation-settings button').disabled")
    assert posts(page)==[]


def test_late_read_after_close_does_not_reopen_or_keep_polling(page):
    page.evaluate("()=>{defer=true;window.opening=RaijinExecutiveAutomation.open()}")
    modal(page).get_by_role('button',name='Fechar',exact=True).click()
    page.evaluate("pendingReads[0]({config:cfg,items:[],next_cursor:null});opening")
    assert not modal(page).is_visible()
    page.clock.run_for(30_000)
    assert page.evaluate('calls.length')==1


def test_draft_preview_before_save_invalid_draft_blocks_submission(page):
    attach(page)
    page.evaluate('window.previewFail=true')
    modal(page).locator('[name=cron]').fill('*/5 * * * *')
    assert modal(page).get_by_role('button',name='Salvar agenda',exact=True).is_disabled()
    page.clock.run_for(351)
    page.wait_for_function("document.querySelector('#executive-automation-preview').textContent.includes('15 minutos')")
    assert posts(page)==[]
    page.evaluate('window.previewFail=false')
    modal(page).locator('[name=cron]').fill('0 3 * * *')
    page.clock.run_for(351)
    page.wait_for_function("!document.querySelector('#executive-automation-settings button').disabled")
    assert 'ainda não salvo' in modal(page).locator('#executive-automation-preview').inner_text()
    assert posts(page)==[]


def test_par_save_preserves_unsaved_schedule_and_does_not_send_to_unsaved_prefix(page):
    open(page)
    modal(page).locator('[name=prefix]').fill('cliente-novo')
    modal(page).locator('[name=par_url]').fill('https://objectstorage.sa-saopaulo-1.oraclecloud.com/p/TEST_ONLY/n/test/b/b/o/')
    modal(page).get_by_role('button',name='Salvar/substituir PAR').click()
    page.wait_for_function("cfg.par_configured && !document.querySelector('#executive-automation-settings button').disabled")
    assert modal(page).locator('[name=prefix]').input_value()=='cliente-novo'
    assert modal(page).locator('[data-action=run]').is_disabled()
    assert modal(page).locator('[data-action=test]').is_disabled()
    modal(page).get_by_role('button',name='Salvar agenda',exact=True).click()
    page.wait_for_function("calls.some(c=>c.path.endsWith('/settings')&&c.method==='POST')")
    assert posts(page)[1]['body']['prefix']=='cliente-novo' and posts(page)[1]['body']['revision']==2
