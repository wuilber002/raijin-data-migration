"""Actual manual CSV component in Chromium; all API responses are local."""
import json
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
        page.route('**/*',lambda route:route.fulfill(content_type='text/html',body='''
          <style>.hidden{display:none!important}</style>
          <button id="project-executive-summary-export" data-project-id="7" onclick="exportProjectExecutiveSummaryCsv()">Exportar CSV</button>'''))
        page.goto('https://raijin.test/')
        install_freshness(page)
        page.evaluate('''()=>{
          window.calls=[];window.items=[];window.lost=false;window.failStatus=false;
          window.policy={minimum_age_minutes:120,automatic_summaries:true};
          window.job=(state='QUEUED')=>({id:'a'.repeat(32),project_id:7,state,data_version:'42',data_as_of:state==='READY'?'2026-12-07T03:40:11Z':null,
            rows:state==='READY'?1:null,size_bytes:state==='READY'?123:null,download_url:state==='READY'?'/ready':null});
          window.api=async(path,options={})=>{
            const method=options.method||'GET';calls.push({path,method,body:options.body});
            if(path==='/api/executive-export-settings'){
              if(method==='POST')window.policy=JSON.parse(options.body);
              return window.policy;
            }
            if(method==='POST'&&!path.endsWith('/cancel')){
              items=[job()];if(lost){lost=false;throw Error('Resposta perdida')};
              if(window.defer)return new Promise(resolve=>window.finish=()=>resolve(job()));return job();
            }
            if(path.endsWith('/cancel')){items=[job('CANCELLED')];return items[0]}
            if(failStatus)throw Error('temporário');return {items};
          };
        }''')
        page.add_script_tag(content=Path('app/static/executive-exports.js').read_text())
        yield page
        browser.close()


def modal(page):return page.locator('#executive-exports-modal')
def posts(page):return page.evaluate("calls.filter(call=>call.method==='POST')")


def test_pending_reads_end_on_escape_without_cancelling_the_csv(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate("""()=>{
      window.reads=[]; window.api=(path,options)=>new Promise(resolve=>reads.push({path,options,resolve}));
      RaijinExecutiveExports.open(7,false);
    }""")
    page.wait_for_function('reads.length===2')
    assert page.evaluate('reads.every(r=>r.options.readTimeoutMs===0)')
    page.keyboard.press('Escape')
    assert not modal(page).is_visible()
    assert page.evaluate('reads.every(r=>r.options.signal.aborted)')
    page.evaluate("""()=>{
      reads.forEach(r=>r.resolve({items:[job('READY')]}));
      RaijinExecutiveExports.open(8,false);
    }""")
    page.wait_for_function('reads.length===4')
    assert not modal(page).locator('a').count()
    assert page.evaluate('reads.every(r=>!r.options.method)')


def test_status_refresh_keeps_focused_action_and_scroll(page):
    page.evaluate("items=[job('WAITING')];RaijinExecutiveExports.open(7,false)")
    action=modal(page).get_by_role('button',name='Cancelar pedido')
    action.focus()
    page.evaluate("""()=>{
      const content=document.querySelector('#executive-exports-modal .report-content');
      content.style.width='60px';content.scrollLeft=18;
      document.dispatchEvent(new Event('visibilitychange'));
    }""")
    page.wait_for_function("calls.filter(c=>c.path.endsWith('/executive-exports')).length===2")
    assert action.evaluate('b=>b===document.activeElement')
    assert modal(page).locator('.report-content').evaluate('c=>c.scrollLeft')==18
    assert not posts(page)


def test_only_click_creates_job_then_ready_link_and_refresh_are_readonly(page):
    assert page.evaluate('calls.length')==0
    page.locator('#project-executive-summary-export').click()
    page.wait_for_selector('#executive-exports-modal tbody tr')
    assert len(posts(page))==1 and modal(page).get_by_role('link',name='Baixar CSV').count()==0
    assert 'Pedido registrado' in modal(page).inner_text()
    page.evaluate("items=[job('READY')]")
    modal(page).get_by_role('button',name='Atualizar estado').click()
    page.wait_for_selector('#executive-exports-modal a')
    assert modal(page).get_by_role('link',name='Baixar CSV').get_attribute('href')=='/api/executive-exports/'+'a'*32+'/download'
    date = page.evaluate("new Date('2026-12-07T03:40:11Z').toLocaleString('pt-BR')")
    assert date + ' · versão 42' in modal(page).inner_text()
    assert len(posts(page))==1


def test_uncertain_post_can_retry_only_same_request_until_confirmed(page):
    page.evaluate('lost=true')
    page.locator('#project-executive-summary-export').click()
    page.wait_for_function("document.querySelector('#executive-exports-modal [role=status]').textContent.includes('Não foi possível confirmar o pedido')")
    first=posts(page)[0]['body']
    modal(page).get_by_role('button',name='Tentar mesmo pedido').click()
    page.wait_for_function("calls.filter(c=>c.method==='POST').length===2")
    assert posts(page)[1]['body']==first


def test_close_during_request_and_switch_project_cannot_apply_old_response(page):
    page.evaluate('window.defer=true')
    page.locator('#project-executive-summary-export').click()
    assert modal(page).get_by_role('button',name='Tentar mesmo pedido').is_disabled()
    modal(page).get_by_role('button',name='Fechar',exact=True).click()
    page.evaluate('RaijinExecutiveExports.open(8,false)')
    page.evaluate('finish()')
    page.wait_for_timeout(50)
    assert 'Pedido registrado.' not in modal(page).locator('[role=status]').inner_text()
    assert len(posts(page))==1


def test_refresh_failure_keeps_ready_file_and_does_not_create_another_job(page):
    page.evaluate("items=[job('READY')];RaijinExecutiveExports.open(7,false)")
    page.wait_for_selector('#executive-exports-modal a')
    page.evaluate('failStatus=true')
    modal(page).get_by_role('button',name='Atualizar estado').click()
    page.wait_for_function("document.querySelector('#executive-exports-modal [role=status]').textContent.includes('Não foi possível atualizar')")
    assert modal(page).get_by_role('link',name='Baixar CSV').count()==1 and not posts(page)


def test_waiting_is_explicit_and_never_offers_download_or_recalculates(page):
    page.evaluate("items=[{...job('WAITING'),error_code:'EXECUTIVE_MODEL_NOT_PROMOTED'}];RaijinExecutiveExports.open(7,false)")
    page.wait_for_selector('#executive-exports-modal tbody tr')
    assert 'preparação automática está pausada' in modal(page).inner_text()
    assert modal(page).get_by_role('link',name='Baixar CSV').count()==0 and not posts(page)


def test_waiting_poll_pauses_in_hidden_tab_and_resumes_without_new_job(page):
    page.evaluate('''()=>{
      window.fakeHidden=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>fakeHidden});
      const originalSetTimeout=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>{if(ms===3000){window.pollTick=fn;return originalSetTimeout(()=>{},ms)}return originalSetTimeout(fn,ms,...args)};
      items=[job('WAITING')];RaijinExecutiveExports.open(7,false);
    }''')
    page.wait_for_function('typeof pollTick === "function"')
    assert page.evaluate("calls.filter(c=>c.path.endsWith('/executive-exports')&&c.method==='GET').length")==1
    page.evaluate("fakeHidden=true;document.dispatchEvent(new Event('visibilitychange'));pollTick()")
    page.wait_for_timeout(100)
    assert page.evaluate("calls.filter(c=>c.path.endsWith('/executive-exports')&&c.method==='GET').length")==1
    assert 'Preparando ou atualizando resumo' in modal(page).inner_text()
    page.evaluate("items=[job('READY')];fakeHidden=false;document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_selector('#executive-exports-modal a')
    assert page.evaluate("calls.filter(c=>c.path.endsWith('/executive-exports')&&c.method==='GET').length")==2
    assert not posts(page)


def test_manual_modal_uses_real_shared_stack_above_the_project_summary(page):
    shell=Path('app/static/index.html').read_text()
    helpers=shell[shell.index('const modalStack=[];'):shell.index('let sourceMutationInFlight=')]
    page.evaluate('''()=>{
      window.$=selector=>document.querySelector(selector);
      const parent=document.createElement('div');parent.id='project-summary';parent.className='modal hidden';
      parent.append(document.querySelector('#project-executive-summary-export'));document.body.append(parent);
    }''')
    page.add_script_tag(content=helpers)
    page.evaluate("openModal('#project-summary')")
    page.locator('#project-executive-summary-export').click()
    page.wait_for_selector('#executive-exports-modal tbody tr')
    assert page.evaluate("Number(document.querySelector('#executive-exports-modal').style.zIndex)>Number(document.querySelector('#project-summary').style.zIndex)")
    modal(page).get_by_role('button',name='Fechar',exact=True).click()
    assert not modal(page).is_visible() and page.locator('#project-summary').is_visible()
    assert page.evaluate("document.body.classList.contains('modal-open')")
    assert len(posts(page))==1


def test_project_change_closes_old_pending_view_without_creating_another_job(page):
    page.evaluate('window.defer=true')
    page.locator('#project-executive-summary-export').click()
    page.wait_for_function('Boolean(window.finish)')
    page.evaluate("document.dispatchEvent(new CustomEvent('raijin:project-changed',{detail:{projectId:8}}));finish()")
    page.wait_for_timeout(50)
    assert not modal(page).is_visible() and len(posts(page))==1


@pytest.mark.parametrize('role', ['OPERATOR', 'ADMIN'])
def test_editor_configures_lifetime_without_creating_a_csv_job(page, role):
    page.evaluate("window.raijinConsoleRole='VIEWER';RaijinExecutiveExports.open(7,false)")
    assert not page.locator('#executive-export-policy').is_visible()
    page.wait_for_function("document.querySelector('#executive-exports-modal').textContent.includes('120 minutos')")
    page.evaluate("role=>{window.raijinConsoleRole=role;document.dispatchEvent(new Event('raijin:auth-ready'))}", role)
    form = page.locator('#executive-export-policy')
    assert form.is_visible()
    form.get_by_label('Validade mínima do CSV (minutos)').fill('60')
    form.get_by_role('button',name='Salvar política').click()
    page.wait_for_function("document.querySelector('#executive-exports-modal').textContent.includes('Política salva')")
    assert posts(page)==[{'path':'/api/executive-export-settings','method':'POST',
        'body':'{"minimum_age_minutes":60,"automatic_summaries":true}'}]


@pytest.mark.parametrize('minutes',[10,120])
def test_ten_minute_default_and_preserved_custom_policy_come_from_api(page,minutes):
    page.evaluate('''minutes=>{
      window.policy.minimum_age_minutes=minutes;
      window.raijinConsoleRole='ADMIN';RaijinExecutiveExports.open(7,false);
    }''',minutes)
    page.wait_for_function('minutes=>document.querySelector("#executive-exports-modal").textContent.includes(`${minutes} minutos`)',arg=minutes)
    assert page.get_by_label('Validade mínima do CSV (minutos)').input_value()==str(minutes)
    assert posts(page)==[]


def test_cached_file_displays_reference_and_reuse_window(page):
    page.evaluate("""()=>{
      items=[{...job('READY'),generated_at:'2026-12-07T14:00:00Z',reuse_until:'2026-12-07T16:00:00Z',reused:true}];
      RaijinExecutiveExports.open(7,false);
    }""")
    page.wait_for_selector('#executive-exports-modal a')
    assert 'cópia atual reutilizada' in modal(page).inner_text()
    assert 'Reutilizável até:' in modal(page).inner_text()
    assert not posts(page)


def test_policy_read_failure_never_allows_saving_unread_defaults(page):
    page.evaluate("""()=>{
      const original=window.api;
      window.api=(path,options)=>path==='/api/executive-export-settings'?Promise.reject(Error('indisponível')):original(path,options);
      window.raijinConsoleRole='ADMIN';RaijinExecutiveExports.open(7,false);
    }""")
    page.wait_for_function("document.querySelector('#executive-exports-modal').textContent.includes('Não foi possível consultar a validade')")
    assert page.locator('#executive-export-policy').get_by_role('button',name='Salvar política').is_disabled()
    assert not posts(page)
