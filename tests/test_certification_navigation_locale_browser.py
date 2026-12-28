"""Certification links use live locale without replaying reads or changing scope."""
import os
from pathlib import Path
import pytest
from test_console_locale_audit_browser import shell
from test_restore_certification_locale_browser import install_certification
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_navigation(page,language):
    install_certification(page,language)
    page.evaluate("""()=>{
      window.sources=[{id:2,migration_project_id:7}];window.selectedSource='9';window.selectionCalls=[];
      const select=$('#source-select');
      select.replaceChildren(new Option('Previous','9'),new Option('Salvar','2'));select.value='9';
      window.selectSource=()=>new Promise((resolve,reject)=>{
        selectionCalls.push({source:selectedSource,project:projectId,resolve,reject});
      });
      window.openAwsPermissionReport=report=>{
        const content=$('#project-aws-permissions-content');content.replaceChildren();
        report.connections.forEach((connection,index)=>{
          const heading=document.createElement('h3');heading.dataset.permissionConnectionIndex=String(index);
          const chain=document.createElement('section');chain.className='permission-operational-chain';
          chain.innerHTML='<p class="hint"></p>';content.append(heading,chain);
        });
      };
      window.navigationReport={project_id:7,connections:[{checks:[],restore_test:{
        existing_wave_id:'9007199254740993',source_id:2,source_name:'Salvar',wave_name:'Salvar',status:'RESTORING'}}]};
    }""")
    html=Path('app/static/index.html').read_text()
    start=html.index('    const openAwsPermissionReportWithPermanentWaveLink=')
    page.add_script_tag(content=html[start:html.index('\n',start)])
    start=html.index('    const certificationNavigationDefaults=')
    page.add_script_tag(content=html[start:html.index('    awsPermissionReportCsv=report=>',start)])
    page.evaluate('openAwsPermissionReport(navigationReport)')
    return page


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_link_keeps_literal_name_exact_id_focus_and_live_popup(shell,initial,target):
    page=install_navigation(shell,initial);page.set_viewport_size({'width':390,'height':900})
    link=page.locator('[data-permission-certification-wave]');link.focus()
    popup=page.locator('#raijin-context-tooltip');popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert link.inner_text()=='Salvar' and link.evaluate('node=>node===document.activeElement')
    assert link.get_attribute('aria-label')==page.evaluate(
        "certificationNavigationText('linkLabel',{name:'Salvar',id:'9007199254740993'})")
    assert popup.inner_text()==page.evaluate("certificationNavigationText('linkHelp',{id:'9007199254740993'})")
    assert page.locator('#project-aws-permissions-content [title]:not([title=""])').count()==0
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=390
    assert page.evaluate('[selectionCalls.length,calls.length,streams.length,reportReads.length]')==[0,0,0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('failure',['source','option','foreign-source','foreign-report','wave'])
def test_unavailable_navigation_stays_in_report_and_translates(shell,initial,target,failure):
    page=install_navigation(shell,initial)
    page.evaluate("""failure=>{
      if(failure==='source')sources=[];
      if(failure==='option')$('#source-select').options[1].remove();
      if(failure==='foreign-source')sources[0].migration_project_id=8;
      if(failure==='foreign-report')navigationReport.project_id=8;
      if(failure==='wave')navigationReport.connections[0].restore_test.existing_wave_id='0';
      openAwsPermissionReport(navigationReport);
    }""",failure)
    page.locator('[data-permission-certification-wave]').click()
    message=page.locator('.notification-message');message.wait_for()
    page.evaluate('(language)=>setLanguage(language)',target)
    key='contextChanged' if failure=='foreign-report' else 'waveUnavailable' if failure=='wave' else 'sourceUnavailable'
    assert message.inner_text()==page.evaluate("key=>certificationNavigationText(key)",key)
    assert page.locator('#project-aws-permissions-modal').is_visible()
    assert page.evaluate('[selectionCalls.length,selectedSource,calls.length,reportReads.length]')==[0,'9',0,0]


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('outcome',['success','failure','changed-source','changed-project'])
def test_handoff_relocalizes_without_replaying_or_claiming_stale_success(shell,initial,target,outcome):
    page=install_navigation(shell,initial)
    page.locator('[data-permission-certification-wave]').click()
    page.wait_for_function('selectionCalls.length===1')
    page.evaluate('(language)=>setLanguage(language)',target)
    note=page.locator('[data-certification-source-loading]')
    assert note.inner_text()==page.evaluate("certificationNavigationText('opening',{id:'9007199254740993'})")
    assert page.evaluate('[selectionCalls[0].source,selectionCalls[0].project]')==['2',7]
    assert page.locator('#project-aws-permissions-modal').is_hidden()
    page.evaluate("""outcome=>{
      if(outcome==='changed-source')selectedSource='77';
      if(outcome==='changed-project')projectId=8;
      if(outcome==='success')selectionCalls[0].resolve();
      else selectionCalls[0].reject(Error('Falhou'));
    }""",outcome)
    note.wait_for(state='detached')
    if outcome in ('changed-source','changed-project'):
        assert page.locator('.notification-message').count()==0
    else:
        page.evaluate('(language)=>setLanguage(language)',initial)
        key='failed' if outcome=='failure' else 'opened'
        assert page.locator('.notification-message').inner_text()==page.evaluate(
            "key=>certificationNavigationText(key,{id:'9007199254740993',details:'Falhou'})",key)
        assert page.locator('.notification.error').count()==(1 if outcome=='failure' else 0)
    assert page.evaluate('[selectionCalls.length,calls.length,reportReads.length]')==[1,0,0]


@pytest.mark.parametrize('language',['en','pt'])
def test_duplicate_programmatic_click_does_not_restart_loading(shell,language):
    page=install_navigation(shell,language)
    page.locator('[data-permission-certification-wave]').click()
    page.evaluate("$('#project-aws-permissions-content [data-permission-certification-wave]').click()")
    assert page.evaluate('selectionCalls.length')==1
    page.evaluate('selectionCalls[0].resolve()')
    page.locator('[data-certification-source-loading]').wait_for(state='detached')


@pytest.mark.parametrize('language',['en','pt'])
@pytest.mark.parametrize('kind',['source','project'])
def test_leave_and_return_does_not_revive_old_navigation_feedback(shell,language,kind):
    page=install_navigation(shell,language)
    page.locator('[data-permission-certification-wave]').click()
    page.evaluate("""kind=>{
      if(kind==='source')selectedSource='9';else projectId=8;
      document.dispatchEvent(new CustomEvent('raijin:'+kind+'-changed'));
      selectedSource='2';projectId=7;
    }""",kind)
    assert page.locator('[data-certification-source-loading]').count()==0
    page.evaluate('selectionCalls[0].resolve()')
    page.wait_for_function("!document.querySelector('[data-permission-certification-wave]').certificationNavigationPending")
    assert page.locator('.notification-message').count()==0
    assert page.evaluate('[selectionCalls.length,calls.length,reportReads.length]')==[1,0,0]
