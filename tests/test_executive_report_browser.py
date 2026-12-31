"""Automation configuration interactions in Chromium, transport mocked locally."""
import os
from pathlib import Path
import pytest

from console_freshness_browser import install_freshness

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


@pytest.fixture
def page():
    pw=pytest.importorskip('playwright.sync_api')
    with pw.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True,args=['--no-sandbox']);page=browser.new_page()
        page.route('**/*',lambda route:route.fulfill(content_type='text/html',body='<style>.hidden{display:none}</style><div id="settings-menu-options"></div>'))
        page.goto('https://raijin.test/');page.clock.install()
        install_freshness(page)
        page.evaluate("""()=>{
          window.raijinConsoleRole='ADMIN';window.calls=[];window.items=[];window.approved=true;window.fail=false;
          window.ask=async()=>approved;
          window.api=async(path,options={})=>{
            const method=options.method||'GET',body=options.body?JSON.parse(options.body):null;calls.push({path,method,body});
            if(path.includes('/preview?'))return {timezone:new URL('https://raijin.test'+path).searchParams.get('timezone'),cron:new URL('https://raijin.test'+path).searchParams.get('cron'),next_occurrences:['2026-12-14T04:00:00Z','2026-12-21T04:00:00Z','2026-12-28T04:00:00Z','2027-01-04T04:00:00Z','2027-01-11T04:00:00Z']};
            if(path.endsWith('/projects'))return {items:[{id:7,name:'Projeto A'},{id:8,name:'Projeto <B>',archived_at:'2026-01-01'}]};
            if(method!=='GET'){
              if(fail)throw Object.assign(Error('Bloqueio temporário'),{code:'REPORT_TEMPORARILY_UNAVAILABLE'});
              if(method==='DELETE'){items=[];return {deleted:true}}
              if(path.endsWith('/export'))return {id:'b'.repeat(32),state:'BUILDING',sequence:12};
              if(path.endsWith('/enabled')){items[0]={...items[0],enabled:body.enabled,revision:items[0].revision+1};return items[0]}
              if(path.endsWith('/par/remove')){items[0]={...items[0],enabled:false,par_configured:false,revision:items[0].revision+1};return items[0]}
              const row={...body,id:'a'.repeat(32),filename:body.export_filename,revision:(body.revision||0)+1,par_configured:!!body.par_url};delete row.par_url;items=[row];return row;
            }
            return {items:structuredClone(items),legacy_enabled:false};
          };
        }""")
        page.add_script_tag(content=Path('app/static/schedule-editor.js').read_text())
        for name in ('action-menu.js','status-led.js','console-panel-reads.js','executive-automation.js','executive-report-configurations.js'):page.add_script_tag(content=Path('app/static/'+name).read_text())
        yield page
        browser.close()


def open(page):page.locator('[data-executive-automation]').click()
def editor(page):return page.locator('#executive-report-editor')
def root(page):return page.locator('#executive-reports-modal')
def new(page):open(page);root(page).get_by_role('button',name='Adicionar configuração').click()


def test_schedule_waits_for_tab_capacity_and_close_removes_queued_read(page):
    new(page)
    page.evaluate("""()=>{
      const original=window.api;
      window.holds=[];
      window.api=(path,options)=>path==='/hold'
        ?new Promise(resolve=>holds.push(resolve)):original(path,options);
      for(let i=0;i<2;i++)void RaijinPanelReads.fetchLong('/hold',{signal:new AbortController().signal});
    }""")
    page.wait_for_function('holds.length===2')
    editor(page).locator('[name=timezone]').fill('UTC')
    page.clock.run_for(500)
    assert not page.evaluate("calls.some(c=>c.path.includes('timezone=UTC'))")
    page.keyboard.press('Escape')
    page.evaluate("holds.forEach(resolve=>resolve({}))")
    page.evaluate("RaijinPanelReads.fetchLong('/probe',{signal:new AbortController().signal})")
    assert not page.evaluate("calls.some(c=>c.path.includes('timezone=UTC'))")


def test_schedule_preview_is_scoped_and_distinguishes_failures(page):
    page.evaluate("""()=>{
      const original=window.api;
      window.previews=[];
      window.api=(path,options)=>path.includes('/preview?')
        ?new Promise((resolve,reject)=>previews.push({resolve,reject,options}))
        :original(path,options);
    }""")
    new(page)
    zone=editor(page).locator('[name=timezone]')
    status=editor(page).locator('.report-editor-preview')
    page.wait_for_function('previews.length===1')
    assert page.evaluate('previews[0].options.readTimeoutMs===0')
    zone.fill('UTC')
    page.wait_for_function('previews.length===2')
    assert page.evaluate('previews[0].options.signal.aborted')
    page.evaluate("previews[1].reject(new Error('offline'))")
    page.evaluate("previews[0].reject(Object.assign(new Error('old'),{status:422}))")
    assert 'Prévia indisponível: Sem conexão.' in status.inner_text()
    zone.fill('invalid')
    page.wait_for_function('previews.length===3')
    page.evaluate("previews[2].reject(Object.assign(new Error('timezone'),{status:422}))")
    assert 'Agenda inválida' in status.inner_text()
    zone.fill('UTC')
    page.wait_for_function('previews.length===4')
    page.keyboard.press('Escape')
    assert page.evaluate('previews[3].options.signal.aborted')


def test_configuration_list_does_not_wait_for_project_catalog(page):
    page.evaluate('''()=>{
      const original=window.api,timer=window.setTimeout;window.optionsSeen=[];window.progressTimers={};
      window.setTimeout=(fn,delay,...args)=>{
        if(delay===120000||delay===300000){(progressTimers[delay]??=[]).push(fn);return timer(()=>{},delay)}
        return timer(fn,delay,...args);
      };
      window.api=(path,options={})=>{
        optionsSeen.push({path,readTimeoutMs:options.readTimeoutMs});
        if(path.endsWith('/projects'))return new Promise(resolve=>window.finishProjects=()=>resolve({items:[{id:7,name:'Projeto A'}]}));
        return original(path,options);
      };
    }''')
    open(page)
    page.wait_for_function("document.querySelector('#executive-reports-modal').textContent.includes('Nenhuma configuração')")
    assert page.evaluate("optionsSeen.filter(item=>item.path.includes('executive-report-configurations')).every(item=>item.readTimeoutMs===0)")
    page.evaluate('progressTimers[120000][0]()')
    assert 'demorando' in root(page).locator('[data-report-read-progress]').inner_text()
    assert 'Carregando configurações' not in root(page).inner_text()
    assert 'Última resposta recebida em' in root(page).inner_text()
    page.evaluate('progressTimers[300000][0]()')
    assert 'pendente' in root(page).locator('[data-report-read-progress]').inner_text()
    root(page).get_by_role('button',name='Adicionar configuração').click()
    page.evaluate('finishProjects()')
    page.wait_for_function("document.querySelector('#executive-report-project').options.length===1")
    assert editor(page).locator('#executive-report-project option').inner_text()=='Projeto A'
    assert root(page).locator('[data-report-read-progress]').count()==0


def test_configuration_list_remains_available_when_project_catalog_fails(page):
    page.evaluate('''()=>{const original=window.api;window.api=(path,options={})=>
      path.endsWith('/projects')?Promise.reject(Error('catálogo indisponível')):original(path,options)}''')
    open(page)
    page.wait_for_function("document.querySelector('#executive-reports-modal').textContent.includes('Nenhuma configuração')")
    assert 'Projetos indisponíveis' in root(page).inner_text()


def test_old_project_catalog_cannot_override_reopened_modal(page):
    page.evaluate('''()=>{
      const original=window.api;window.projectReads=0;
      window.api=(path,options={})=>{
        if(path.endsWith('/projects')){
          if(++projectReads===1)return new Promise(resolve=>window.finishOld=()=>resolve({items:[{id:1,name:'Projeto antigo'}]}));
          return Promise.resolve({items:[{id:7,name:'Projeto atual'}]});
        }
        return original(path,options);
      };
    }''')
    open(page)
    page.wait_for_function('window.finishOld !== undefined')
    root(page).get_by_role('button',name='Fechar',exact=True).click()
    open(page)
    root(page).get_by_role('button',name='Adicionar configuração').click()
    page.wait_for_function("document.querySelector('#executive-report-project').textContent.includes('Projeto atual')")
    page.evaluate('finishOld()')
    assert editor(page).locator('#executive-report-project').inner_text()=='Projeto atual'


def test_busy_project_catalog_retries_without_blocking_list_or_starting_mutation(page):
    page.evaluate('''()=>{
      const original=window.api;window.projectAttempts=0;window.managedFlags=[];
      window.api=async(path,options={})=>{
        if(path.endsWith('/projects')){
          managedFlags.push(options.managedRead);
          if(++projectAttempts===1)return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
        }
        return original(path,options);
      };
    }''')
    open(page)
    page.wait_for_function("document.querySelector('#executive-reports-modal').textContent.includes('Nenhuma configuração')")
    assert page.evaluate('projectAttempts')==1
    assert not [c for c in page.evaluate('calls') if c['method']!='GET']
    root(page).get_by_role('button',name='Adicionar configuração').click()
    page.clock.run_for(6100)
    page.wait_for_function("document.querySelector('#executive-report-project').textContent.includes('Projeto A')")
    assert page.evaluate('projectAttempts')==2
    assert page.evaluate('managedFlags.every(Boolean)')
    assert not [c for c in page.evaluate('calls') if c['method']!='GET']


def test_project_catalog_recovers_transient_error_without_reloading_list(page):
    page.evaluate('''()=>{
      const original=window.api;window.projectAttempts=0;window.listAttempts=0;
      window.api=async(path,options={})=>{
        if(path.endsWith('/projects')&&++projectAttempts===1){const error=Error('temporário');error.status=503;throw error}
        if(path.endsWith('/executive-report-configurations'))listAttempts++;
        return original(path,options);
      };
    }''')
    open(page)
    page.wait_for_function("document.querySelector('#executive-reports-modal').textContent.includes('Nenhuma configuração')")
    assert page.evaluate('listAttempts')==1
    root(page).get_by_role('button',name='Adicionar configuração').click()
    page.clock.run_for(6100)
    page.wait_for_function("document.querySelector('#executive-report-project').textContent.includes('Projeto A')")
    assert page.evaluate('projectAttempts')==2
    assert page.evaluate('listAttempts')==1  # No five-second polling when there is no active job.
    assert not [call for call in page.evaluate('calls') if call['method']!='GET']


def test_entry_section_project_combobox_roundtrip_and_cron_fields(page):
    new(page)
    assert root(page).get_by_role('heading',name='Exportação do relatório executivo').is_visible() and editor(page).locator('[aria-label="Desativado"]').count()==1
    combo=editor(page).locator('#executive-report-project');assert combo.locator('option').count()==2
    combo.select_option('8');editor(page).get_by_role('button',name='Adicionar projeto').click()
    assert combo.locator('option').count()==1 and 'Projeto <B>' in editor(page).locator('.report-export-projects').inner_text()
    assert editor(page).locator('.report-export-projects img').count()==0
    editor(page).get_by_role('button',name='Remover projeto Projeto <B> (arquivado)',exact=True).click();assert combo.locator('option').count()==2
    for name in ['minute','hour','day','month','weekday']:assert editor(page).locator('[name='+name+']').count()==1
    editor(page).locator('[name=enabled]').check();assert editor(page).locator('[aria-label="Ativado"]').count()==1
    assert not [c for c in page.evaluate('calls') if c['method']!='GET']


def test_save_error_keeps_draft_edit_delete_and_secret_clear(page):
    new(page);editor(page).locator('[name=name]').fill('Config clínica');editor(page).locator('[name=export_filename]').fill('clinica.csv')
    editor(page).get_by_role('button',name='Adicionar projeto').click();editor(page).locator('[name=par_url]').fill('SECRET_TEST_ONLY');editor(page).locator('[name=enabled]').check()
    page.evaluate('fail=true');editor(page).get_by_role('button',name='Salvar configuração').click()
    assert 'formulário foi preservado' in editor(page).inner_text() and editor(page).locator('[name=name]').input_value()=='Config clínica'
    assert editor(page).locator('.report-export-projects li').count()==1
    page.evaluate('fail=false');editor(page).get_by_role('button',name='Salvar configuração').click()
    page.wait_for_function("document.querySelector('#executive-report-editor').classList.contains('hidden')")
    assert editor(page).locator('[name=par_url]').input_value()=='' and 'Config clínica' in root(page).inner_text()
    root(page).locator('summary').click();page.clock.run_for(5001)
    assert root(page).locator('details').get_attribute('open') is not None
    root(page).get_by_role('button',name='Editar',exact=True).click()
    assert editor(page).locator('[name=par_url]').input_value()=='' and editor(page).locator('[name=name]').input_value()=='Config clínica'
    assert editor(page).locator('.report-export-projects li').count()==1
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
        page.evaluate('fail='+str(fail).lower());root(page).locator('summary').click();root(page).get_by_role('button',name='Exportar',exact=True).click()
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
    editor(page).get_by_role('button',name='Remover PAR do Raijin').click()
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
    assert editor(page).locator('[name=enabled]').is_disabled()
    page.clock.run_for(30001)
    page.wait_for_function("!document.querySelector('#executive-report-form button[type=submit]').disabled")
    assert 'Tempo limite de comunicação' in editor(page).inner_text() and 'formulário foi preservado' in editor(page).inner_text()
    assert editor(page).locator('[name=name]').input_value()=='Não perder' and editor(page).locator('.report-export-projects li').count()==1


def seed_report(page,**values):
    row=dict(id='a'*32,name='HIAE-Report',filename='hiae-resumo-executivo.csv',revision=1,
        enabled=True,cron='0 1 * * *',schedule_description='Executar todos os dias à 01:00',
        timezone='America/Sao_Paulo',next_due_at='2026-12-10T04:00:00Z',par_configured=True)
    page.evaluate('(row)=>items=[row]',row|values)


@pytest.mark.parametrize('bad',[None,{}, {'items':[None]}, {'items':[{}]*17}])
def test_incompatible_list_preserves_prior_report_and_recovers(page,bad):
    seed_report(page);open(page)
    page.wait_for_function("document.querySelector('#executive-reports-modal').textContent.includes('HIAE-Report')")
    page.evaluate('''bad=>{const original=window.api;window.badList=bad;window.rejectList=true;
      window.api=(path,options={})=>path.endsWith('/executive-report-configurations')&&(options.method||'GET')==='GET'&&rejectList
        ?Promise.resolve(badList):original(path,options)}''',bad)
    root(page).get_by_role('button',name='Atualizar lista').click()
    page.wait_for_function("document.querySelector('#executive-reports-notice').textContent.includes('incompatível')")
    assert 'HIAE-Report' in root(page).inner_text()
    page.evaluate('rejectList=false')
    root(page).get_by_role('button',name='Atualizar lista').click()
    page.wait_for_function("!document.querySelector('#executive-reports-notice').textContent.includes('Erro ao atualizar')")
    assert 'HIAE-Report' in root(page).inner_text()


def test_unrenderable_item_preserves_list_and_prior_internal_state(page):
    seed_report(page);open(page)
    page.wait_for_function("document.querySelector('#executive-reports-modal').textContent.includes('HIAE-Report')")
    page.evaluate('''()=>{const original=window.api;window.badItem=true;
      window.api=(path,options={})=>path.endsWith('/executive-report-configurations')&&(options.method||'GET')==='GET'&&badItem
        ?Promise.resolve({items:[{...items[0],name:'Inválido',job:{state:'BUILDING',error_code:12}}],legacy_enabled:false}):original(path,options)}''')
    root(page).get_by_role('button',name='Atualizar lista').click()
    page.wait_for_function("document.querySelector('#executive-reports-notice').textContent.includes('Erro ao atualizar')")
    assert 'HIAE-Report' in root(page).inner_text() and 'Inválido' not in root(page).inner_text()
    page.evaluate('badItem=false')
    root(page).get_by_role('button',name='Atualizar lista').click()
    page.wait_for_function("!document.querySelector('#executive-reports-notice').textContent.includes('Erro ao atualizar')")
    assert 'HIAE-Report' in root(page).inner_text()
    assert root(page).get_by_role('button',name='Atualizar lista').is_enabled()


def test_changed_report_poll_keeps_focus_by_id_and_horizontal_scroll(page):
    seed_report(page,job=dict(state='BUILDING',projects_done=0,projects_total=2))
    open(page)
    area=root(page).locator('.report-export-scroll')
    area.locator('summary').click()
    action=area.get_by_role('button',name='Exportar',exact=True)
    action.focus()
    left=area.evaluate("el=>{el.style.width='300px';el.scrollLeft=140;return el.scrollLeft}")
    assert left>0
    page.evaluate("items[0].job.projects_done=1;items.unshift({...items[0],id:'b'.repeat(32),name:'Other'})")
    page.clock.run_for(5100)
    page.wait_for_function("document.querySelectorAll('.report-export-scroll tbody tr').length===2")
    assert action.evaluate("el=>document.activeElement===el&&el.closest('details').dataset.configuration==='a'.repeat(32)")
    assert area.evaluate("el=>el.scrollLeft")==left
    page.evaluate("items.splice(1,1)")
    page.clock.run_for(5100)
    page.wait_for_function("document.querySelectorAll('.report-export-scroll tbody tr').length===1")
    assert not area.evaluate("el=>el.contains(document.activeElement)")


def test_report_polling_is_slower_when_idle_and_pauses_when_hidden(page):
    page.evaluate('''()=>{window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState})}''')
    seed_report(page)
    open(page)
    page.wait_for_function("document.querySelector('#executive-reports-modal tbody')")
    count=lambda:len([c for c in page.evaluate('calls') if c['method']=='GET' and c['path'].endswith('/executive-report-configurations')])
    assert count()==1
    page.clock.run_for(10000)
    assert count()==1
    page.clock.run_for(50000)
    assert count()==2
    page.evaluate("items[0].job={state:'BUILDING',projects_done:0,projects_total:1}")
    root(page).get_by_role('button',name='Atualizar lista').click()
    page.wait_for_function("document.querySelector('#executive-reports-modal').textContent.includes('Preparando o CSV')")
    assert count()==3
    page.clock.run_for(5001)
    assert count()==4
    page.evaluate("hiddenState=true;document.dispatchEvent(new Event('visibilitychange'))")
    page.clock.run_for(30000)
    assert count()==4
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function("calls.filter(c=>c.method==='GET'&&c.path.endsWith('/executive-report-configurations')).length===5")


def test_report_list_permission_error_does_not_schedule_periodic_reads(page):
    page.evaluate('''()=>{const original=window.api;window.deniedReads=0;
      window.api=async(path,options={})=>{if(path.endsWith('/executive-report-configurations')){
        deniedReads++;const error=Error('sem permissão');error.status=403;throw error}return original(path,options)};
    }''')
    open(page)
    page.wait_for_function("document.querySelector('#executive-reports-modal').textContent.includes('sem permissão')")
    page.clock.run_for(120000)
    assert page.evaluate('deniedReads')==1


def test_execution_column_friendly_schedule_alignment_and_refresh(page,tmp_path):
    from playwright.sync_api import expect
    from test_copy_retry_browser import production_styles
    page.add_style_tag(content=production_styles(Path('app/static/index.html').read_text()))
    page.set_viewport_size(dict(width=1100,height=850))
    seed_report(page,job=dict(state='FAILED',revision=1,projects_done=2,projects_total=2,
        updated_at='2026-12-09T12:00:00Z',created_at='2026-12-09T11:59:00Z',
        error_code='REPORT_PUBLICATION_TIMEOUT',http_status=403,request_id='oci-test-request'))
    open(page)
    assert root(page).locator('th').all_text_contents()==['Status','Nome da configuração','Agendamento','Última execução','Ações']
    cells=root(page).locator('tbody tr').first.locator('td')
    assert 'Export:' not in cells.nth(1).inner_text()
    assert cells.nth(2).inner_text().startswith('Executar todos os dias à 01:00')
    assert '0 1 * * *' not in root(page).inner_text()
    assert 'Não foi possível concluir a exportação.' in cells.nth(3).inner_text()
    assert 'O prazo para enviar o CSV foi excedido.' in cells.nth(3).inner_text()
    assert 'HTTP 403 · ID da solicitação: oci-test-request' in cells.nth(3).inner_text()
    assert '09/12/2026, 09:00:00' in cells.nth(3).inner_text()
    assert root(page).locator('th,td').evaluate_all("nodes=>nodes.every(n=>getComputedStyle(n).textAlign==='left'&&getComputedStyle(n).verticalAlign==='middle')")
    page.screenshot(path=str(tmp_path/'automation-last-execution.png'))
    page.evaluate("items[0].job={...items[0].job,state:'SUCCEEDED',http_status:200,error_code:null}")
    root(page).get_by_role('button',name='Atualizar lista').click()
    expect(cells.nth(3)).to_contain_text('CSV enviado à OCI com sucesso.')
    root(page).locator('summary').click()
    assert root(page).get_by_role('button',name='Editar',exact=True).is_visible()
    page.set_viewport_size(dict(width=390,height=850))
    assert root(page).locator('.report-export-scroll').evaluate('n=>n.scrollWidth>n.clientWidth')
    assert root(page).locator('.modal-panel').evaluate('n=>n.getBoundingClientRect().right')<=391


def test_latest_execution_distinguishes_local_success_pending_retry_and_never_run(page):
    from playwright.sync_api import expect
    seed_report(page);open(page)
    cell=root(page).locator('.report-export-last-run')
    assert cell.inner_text()=='Nenhuma execução realizada.'
    cases=[
        (dict(state='BUILDING',projects_done=1,projects_total=2,error_code='REPORT_SUMMARY_PENDING'),'Aguardando a atualização dos resumos dos projetos.'),
        (dict(state='READY',attempts=2,available_at='2026-12-09T12:00:00Z'),'Tentativas: 2/3'),
        (dict(state='UPLOADING'),'Enviando o CSV à OCI…'),
        (dict(state='SUCCEEDED',http_status=None),'CSV gerado com sucesso.'),
        (dict(state='SUCCEEDED',http_status=200),'CSV enviado à OCI com sucesso.'),
        (dict(state='FAILED',error_code='REPORT_PREPARATION_TIMEOUT'),'O prazo para preparar o CSV foi excedido.'),
        (dict(state='SUPERSEDED',revision=0),'A configuração foi alterada desde esta execução.'),
    ]
    for job,expected in cases:
        page.evaluate('(job)=>items[0].job=job',job)
        root(page).get_by_role('button',name='Atualizar lista').click()
        expect(cell).to_contain_text(expected)
        if job['state']=='SUCCEEDED' and not job.get('http_status'):
            assert 'enviado à OCI' not in cell.inner_text()


def test_editor_reference_layout_named_months_simple_options_and_responsive_led(page,tmp_path):
    from playwright.sync_api import expect
    from test_copy_retry_browser import production_styles
    page.add_style_tag(content=production_styles(Path('app/static/index.html').read_text()))
    page.set_viewport_size(dict(width=1065,height=900))
    errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
    page.evaluate('''()=>{const original=window.api;window.api=(path,options={})=>path.endsWith('/projects')?
      Promise.resolve({items:['HIAE-Biobanco','HIAE-Bioinfo','HIAE-Multiomics','HIAE-Varstation'].map((name,i)=>({id:i+1,name}))}):original(path,options)}''')
    seed_report(page,cron='0 1 * * 1',project_ids=[1,2,3,4],prefix='report')
    open(page);root(page).locator('summary').click();root(page).get_by_role('button',name='Editar',exact=True).click()
    modal=editor(page);page.clock.run_for(301)
    expect(modal.locator('.report-editor-preview li')).to_have_count(5)
    assert '14/12/2026, 01:00:00' in modal.locator('.report-editor-preview').inner_text()
    assert modal.locator('[name=month] option').all_text_contents()==['Todos os meses','01 - Janeiro','02 - Fevereiro','03 - Março','04 - Abril','05 - Maio','06 - Junho','07 - Julho','08 - Agosto','09 - Setembro','10 - Outubro','11 - Novembro','12 - Dezembro']
    assert modal.locator('[name=minute] option').count()==60
    assert modal.locator('[name=hour] option').count()==25
    assert modal.locator('[name=weekday] option').count()==8
    assert modal.locator('select[name] option').evaluate_all("nodes=>nodes.every(n=>n.value==='*'||/^\\d+$/.test(n.value))")
    assert modal.locator('.report-export-projects li').count()==4
    assert modal.locator('.report-editor-heading [name=enabled]').is_checked()
    assert modal.locator('[aria-label=Ativado]').count()==1
    page.screenshot(path=str(tmp_path/'executive-report-editor-desktop.png'))
    layout=modal.evaluate('''node=>{const box=node.querySelector('.modal-panel').getBoundingClientRect(),
      title=node.querySelector('h2').getBoundingClientRect(),led=node.querySelector('.report-editor-status').getBoundingClientRect(),
      general=[...node.querySelectorAll('.report-editor-general input')].map(n=>n.getBoundingClientRect()),
      projects=node.querySelector('.report-editor-project-section').getBoundingClientRect(),
      cron=node.querySelector('.report-editor-schedule').getBoundingClientRect(),
      preview=node.querySelector('.report-editor-preview').getBoundingClientRect(),
      secret=node.querySelector('[name=par_url]').getBoundingClientRect(),revoke=node.querySelector('[data-revoke]').getBoundingClientRect();
      return {centeredTitle:Math.abs((title.left+title.right)/2-(box.left+box.right)/2)<2,
        sameGeneralRow:Math.max(...general.map(n=>n.top))-Math.min(...general.map(n=>n.top))<1,
        topRightLed:led.right>box.right-55&&led.top<general[0].top,
        columns:projects.right<cron.left&&cron.right<preview.left,
        parRow:Math.abs(secret.top-revoke.top)<1&&secret.right<revoke.left};}''')
    assert all(layout.values()),layout
    modal.locator('[name=enabled]').uncheck();assert modal.locator('[aria-label=Desativado]').count()==1
    modal.locator('[name=enabled]').check();assert modal.locator('[aria-label=Ativado]').count()==1
    page.set_viewport_size(dict(width=390,height=850))
    assert modal.locator('.modal-panel').evaluate('n=>n.getBoundingClientRect().right')<=391
    assert modal.locator('form').evaluate('n=>n.scrollWidth<=n.clientWidth+1')
    page.screenshot(path=str(tmp_path/'executive-report-editor-mobile.png'))
    assert not errors,errors


def test_edit_preserves_existing_custom_cron_without_offering_presets_on_new_drafts(page):
    from playwright.sync_api import expect
    original='*/15 */2 * 1,7 1-5'
    seed_report(page,cron=original,project_ids=[7],enabled=False)
    open(page);root(page).locator('summary').click();root(page).get_by_role('button',name='Editar',exact=True).click()
    assert editor(page).locator('[data-current-only]').count()==4
    assert editor(page).locator('[data-current-only]').evaluate_all('nodes=>nodes.every(n=>n.disabled&&n.selected)')
    editor(page).get_by_role('button',name='Salvar configuração').click()
    expect(editor(page)).to_be_hidden()
    writes=[c for c in page.evaluate('calls') if c['method']=='POST']
    assert writes[-1]['body']['cron']==original
    root(page).get_by_role('button',name='Adicionar configuração').click()
    assert editor(page).get_by_role('heading',name='Nova configuração').is_visible()
    assert editor(page).locator('[data-current-only]').count()==0
    assert editor(page).locator('select[name] option').evaluate_all("nodes=>nodes.every(n=>n.value==='*'||/^\\d+$/.test(n.value))")
    assert editor(page).locator('[name=hour]').input_value()=='*'
    editor(page).locator('[name=name]').fill('Agenda em dezembro')
    editor(page).get_by_role('button',name='Adicionar projeto').click()
    for name,value in [('minute','30'),('hour','0'),('day','15'),('month','12')]:
        editor(page).locator('[name='+name+']').select_option(value)
    editor(page).get_by_role('button',name='Salvar configuração').click()
    expect(editor(page)).to_be_hidden()
    assert [c for c in page.evaluate('calls') if c['method']=='POST'][-1]['body']['cron']=='30 0 15 12 *'
