"""Automation configuration interactions in Chromium, transport mocked locally."""
import os
from pathlib import Path
import pytest

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


@pytest.fixture
def page():
    pw=pytest.importorskip('playwright.sync_api')
    with pw.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True,args=['--no-sandbox']);page=browser.new_page()
        page.route('**/*',lambda route:route.fulfill(content_type='text/html',body='<style>.hidden{display:none}</style><div id="settings-menu-options"></div>'))
        page.goto('https://raijin.test/');page.clock.install()
        page.evaluate("""()=>{
          window.raijinConsoleRole='ADMIN';window.calls=[];window.items=[];window.approved=true;window.fail=false;
          window.ask=async()=>approved;
          window.api=async(path,options={})=>{
            const method=options.method||'GET',body=options.body?JSON.parse(options.body):null;calls.push({path,method,body});
            if(path.includes('/preview?'))return {cron:'0 * * * *',next_occurrences:['2026-12-08T15:00:00Z']};
            if(path.endsWith('/projects'))return {items:[{id:7,name:'Projeto A'},{id:8,name:'Projeto <B>',archived_at:'2026-01-01'}]};
            if(method!=='GET'){
              if(fail)throw Object.assign(Error('Bloqueio temporário'),{code:'REPORT_TEMPORARILY_UNAVAILABLE'});
              if(method==='DELETE'){items=[];return {deleted:true}}
              if(path.endsWith('/export'))return {id:'b'.repeat(32),state:'BUILDING',sequence:12};
              if(path.endsWith('/enabled')){items[0]={...items[0],enabled:body.enabled,revision:items[0].revision+1};return items[0]}
              if(path.endsWith('/par/remove')){items[0]={...items[0],enabled:false,par_configured:false,revision:items[0].revision+1};return items[0]}
              const row={...body,id:'a'.repeat(32),filename:body.export_filename,revision:(body.revision||0)+1,par_configured:!!body.par_url};delete row.par_url;items=[row];return row;
            }
            return {items,legacy_enabled:false};
          };
        }""")
        for name in ('executive-automation.js','executive-report-configurations.js'):page.add_script_tag(content=Path('app/static/'+name).read_text())
        yield page
        browser.close()


def open(page):page.locator('[data-executive-automation]').click()
def editor(page):return page.locator('#executive-report-editor')
def root(page):return page.locator('#executive-reports-modal')
def new(page):open(page);root(page).get_by_role('button',name='Adicionar configuração').click()


def test_entry_section_project_combobox_roundtrip_and_cron_fields(page):
    new(page)
    assert root(page).get_by_role('heading',name='Report Executivo - Export').is_visible() and editor(page).locator('[aria-label="Desativado"]').count()==1
    combo=editor(page).locator('#executive-report-project');assert combo.locator('option').count()==2
    combo.select_option('8');editor(page).get_by_role('button',name='Adicionar projeto').click()
    assert combo.locator('option').count()==1 and 'Projeto <B>' in editor(page).locator('ul').inner_text()
    assert editor(page).locator('ul img').count()==0
    editor(page).get_by_role('button',name='Remover',exact=True).click();assert combo.locator('option').count()==2
    for name in ['minute','hour','day','month','weekday']:assert editor(page).locator('[name='+name+']').count()==1
    editor(page).locator('[name=enabled]').check();assert editor(page).locator('[aria-label="Ativado"]').count()==1
    assert not [c for c in page.evaluate('calls') if c['method']!='GET']


def test_save_error_keeps_draft_edit_delete_and_secret_clear(page):
    new(page);editor(page).locator('[name=name]').fill('Config clínica');editor(page).locator('[name=export_filename]').fill('clinica.csv')
    editor(page).get_by_role('button',name='Adicionar projeto').click();editor(page).locator('[name=par_url]').fill('SECRET_TEST_ONLY');editor(page).locator('[name=enabled]').check()
    page.evaluate('fail=true');editor(page).get_by_role('button',name='Salvar configuração').click()
    assert 'formulário foi preservado' in editor(page).inner_text() and editor(page).locator('[name=name]').input_value()=='Config clínica'
    assert editor(page).locator('ul li').count()==1
    page.evaluate('fail=false');editor(page).get_by_role('button',name='Salvar configuração').click()
    page.wait_for_function("document.querySelector('#executive-report-editor').classList.contains('hidden')")
    assert editor(page).locator('[name=par_url]').input_value()=='' and 'Config clínica' in root(page).inner_text()
    root(page).locator('summary').click();page.clock.run_for(5001)
    assert root(page).locator('details').get_attribute('open') is not None
    root(page).get_by_role('button',name='Editar',exact=True).click()
    assert editor(page).locator('[name=par_url]').input_value()=='' and editor(page).locator('[name=name]').input_value()=='Config clínica'
    assert editor(page).locator('ul li').count()==1
    editor(page).locator('[name=par_url]').fill('other-secret');page.keyboard.press('Escape')
    assert editor(page).is_hidden() and editor(page).locator('[name=par_url]').input_value()==''
    root(page).locator('summary').click();root(page).get_by_role('button',name='Deletar',exact=True).click()
    page.wait_for_function('items.length===0');assert 'Nenhuma configuração' in root(page).inner_text()


def test_enable_requires_par_and_export_request_key_survives_lost_response(page):
    new(page);editor(page).locator('[name=name]').fill('Local');editor(page).get_by_role('button',name='Adicionar projeto').click()
    editor(page).locator('[name=enabled]').check();editor(page).get_by_role('button',name='Salvar configuração').click();assert 'Configure uma PAR' in editor(page).inner_text()
    editor(page).locator('[name=enabled]').uncheck();editor(page).get_by_role('button',name='Salvar configuração').click()
    page.wait_for_function("document.querySelector('#executive-report-editor').classList.contains('hidden')")
    for fail in (True,False):
        page.evaluate('fail='+str(fail).lower());root(page).locator('summary').click();root(page).get_by_role('button',name='Export',exact=True).click()
        page.wait_for_function("!document.querySelector('#executive-reports-modal button').disabled")
    calls=[c for c in page.evaluate('calls') if c['path'].endswith('/export')]
    assert len(calls)==2 and calls[0]['body']['request_key']==calls[1]['body']['request_key']


def test_viewer_blocked_and_legacy_automation_remains_accessible(page):
    page.evaluate("raijinConsoleRole='VIEWER';RaijinExecutiveReports.open()");assert root(page).count()==0
    page.evaluate("raijinConsoleRole='ADMIN'");open(page);root(page).get_by_role('button',name='Revisar automação anterior').click()
    assert page.locator('#executive-automation-modal').is_visible()


def test_revoke_par_preserves_draft_and_new_par_can_be_saved(page):
    new(page);editor(page).locator('[name=name]').fill('PAR config');editor(page).get_by_role('button',name='Adicionar projeto').click()
    editor(page).locator('[name=par_url]').fill('OLD_SECRET');editor(page).locator('[name=enabled]').check()
    editor(page).get_by_role('button',name='Salvar configuração').click()
    page.wait_for_function("document.querySelector('#executive-report-editor').classList.contains('hidden')")
    root(page).locator('summary').click();root(page).get_by_role('button',name='Editar',exact=True).click()
    editor(page).locator('[name=name]').fill('Nome ainda não salvo')
    editor(page).get_by_role('button',name='Revogar/remover PAR do Raijin').click()
    page.wait_for_function('items[0].revision===2')
    assert editor(page).locator('[name=name]').input_value()=='Nome ainda não salvo'
    assert editor(page).locator('[name=enabled]').is_checked() is False
    assert editor(page).locator('[aria-label="Desativado"]').count()==1
    editor(page).locator('[name=par_url]').fill('NEW_SECRET');editor(page).locator('[name=enabled]').check()
    editor(page).get_by_role('button',name='Salvar configuração').click()
    page.wait_for_function('items[0].revision===3')
    body=[c['body'] for c in page.evaluate('calls') if c['method']=='POST'][-1]
    assert body['par_url']=='NEW_SECRET' and body['confirm_replace'] is False and body['revision']==2


def test_command_timeout_unblocks_controls_and_preserves_form(page):
    new(page);editor(page).locator('[name=name]').fill('Não perder');editor(page).get_by_role('button',name='Adicionar projeto').click()
    page.evaluate("""()=>{const original=window.api;window.api=(path,options={})=>options.method==='POST'?
      new Promise((resolve,reject)=>options.signal.addEventListener('abort',()=>reject(new DOMException('Timeout','AbortError')))):original(path,options)}""")
    editor(page).get_by_role('button',name='Salvar configuração').click()
    assert editor(page).get_by_role('button',name='Salvar configuração').is_disabled()
    page.clock.run_for(30001)
    page.wait_for_function("!document.querySelector('#executive-report-form button[type=submit]').disabled")
    assert 'Tempo limite de comunicação' in editor(page).inner_text() and 'formulário foi preservado' in editor(page).inner_text()
    assert editor(page).locator('[name=name]').input_value()=='Não perder' and editor(page).locator('ul li').count()==1
