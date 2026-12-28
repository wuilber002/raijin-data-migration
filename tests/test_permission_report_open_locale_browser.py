"""Permission-report opening localizes presentation without starting AWS checks."""
import os
from pathlib import Path
import pytest
from test_console_locale_audit_browser import shell
from test_permission_probe_locale_browser import install_probe
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_open(page,language):
    install_probe(page,language)
    html=Path('app/static/index.html').read_text()
    page.evaluate("""()=>{
      window.awsPermissionsButton=document.createElement('button');awsPermissionsButton.type='button';
      awsPermissionsButton.id='migration-project-aws-permissions';awsPermissionsButton.className='secondary';
      document.body.prepend(awsPermissionsButton);
      window.summary=document.createElement('section');document.body.append(summary);
      $('#project-aws-permissions-modal').classList.add('hidden');
      window.opened=[];window.openAwsPermissionReport=report=>opened.push(report);
      window.admissions=[];const fetchLong=RaijinPanelReads.fetchLong;
      RaijinPanelReads.fetchLong=(path,options,...args)=>{
        admissions.push({path,options});return fetchLong(path,options,...args);
      };
    }""")
    start=html.index('    let permissionReportFlight=null;')
    end=html.index("    document.addEventListener('click',async event=>{const button=event.target.closest?.('[data-connection-restore-test]')",start)
    page.add_script_tag(content=html[start:end])
    start=html.index('    const permissionReportReadDefaults=')
    page.add_script_tag(content=html[start:html.index('    const openAwsPermissionReportWithValidationTimes=',start)])
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('    new MutationObserver(()=>{awsPermissionsButton')))
    return page


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('failure',[False,True])
def test_opening_label_help_and_result_follow_locale_without_another_read(shell,initial,target,failure):
    page=install_open(shell,initial)
    button=page.locator('#migration-project-aws-permissions')
    button.click();page.wait_for_function('calls.length===1')
    page.evaluate('summary.textContent="changed"')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.inner_text()==page.evaluate("t('permissionReportRead.opening')")
    assert button.is_disabled() and button.get_attribute('aria-busy')=='true'
    page.evaluate('awsPermissionsButton.onclick()')
    assert page.evaluate('calls.length')==1
    assert page.evaluate('calls[0].options.managedRead && admissions[0].options.priority===2')
    assert page.evaluate('calls[0].path')=='/api/migration-projects/7/aws-permissions-report'
    if failure:
        page.evaluate("calls[0].reject(Error('Falhou'))")
        page.locator('.notification-message').wait_for()
        page.evaluate('(language)=>setLanguage(language)',initial)
        assert page.locator('.notification-message').inner_text()==page.evaluate("t('permissionReportRead.error',{details:'Falhou'})")
        assert page.evaluate('opened.length')==0
    else:
        page.evaluate("calls[0].resolve({project_id:7,scope_changed_since_validation:false,note:'Falhou'})")
        page.wait_for_function('opened.length===1')
        assert page.evaluate('opened[0].note')=='Falhou'
    assert button.is_enabled() and button.get_attribute('aria-busy')=='false'
    assert button.inner_text()==page.evaluate("t('Validar permissões AWS')")
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_404_preview_uses_the_same_pending_owner_and_no_permission_operation(shell,initial,target):
    page=install_open(shell,initial)
    page.locator('#migration-project-aws-permissions').click()
    page.wait_for_function('calls.length===1')
    page.evaluate('calls[0].reject(Object.assign(Error("missing"),{status:404}))')
    page.wait_for_function('calls.length===2')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('#migration-project-aws-permissions').is_disabled()
    assert page.evaluate('calls[1].path')=='/api/migration-projects/7/aws-permissions-preview'
    page.evaluate('calls[1].resolve({project_id:7,no_history:true})')
    page.wait_for_function('opened.length===1')
    assert page.evaluate('calls.length')==2 and page.evaluate('calls.every(call=>!call.options.method)')


@pytest.mark.parametrize('language',['en','pt'])
@pytest.mark.parametrize('exit',['project','leave_return','hidden'])
def test_cancelled_open_cannot_replace_the_new_context_or_reset_its_button(shell,language,exit):
    page=install_open(shell,language)
    button=page.locator('#migration-project-aws-permissions');button.click()
    page.wait_for_function('calls.length===1')
    page.evaluate("""exit=>{
      if(exit==='hidden'){
        Object.defineProperty(document,'hidden',{configurable:true,value:true});
        document.dispatchEvent(new Event('visibilitychange'));
        Object.defineProperty(document,'hidden',{configurable:true,value:false});
        document.dispatchEvent(new Event('visibilitychange'));
      }else{
        projectId=8;document.dispatchEvent(new Event('raijin:project-changed'));
        if(exit==='leave_return'){projectId=7;document.dispatchEvent(new Event('raijin:project-changed'));}
      }
    }""",exit)
    assert page.evaluate('calls[0].options.signal.aborted')
    button.click();page.wait_for_function('calls.length===2')
    page.evaluate('calls[0].resolve({project_id:7,scope_changed_since_validation:false})')
    page.wait_for_function('calls[0].options.signal.aborted')
    page.evaluate('(language)=>setLanguage(language)','pt' if language=='en' else 'en')
    assert button.is_disabled() and page.evaluate('opened.length')==0
    page.evaluate('calls[1].resolve({project_id:projectId,scope_changed_since_validation:false})')
    page.wait_for_function('opened.length===1')
    assert page.evaluate('String(opened[0].project_id)===String(projectId)')
    assert button.is_enabled() and page.locator('.notification-message').count()==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_open_control_needs_a_project_and_has_live_keyboard_help(shell,initial,target):
    page=install_open(shell,initial);page.set_viewport_size({'width':390,'height':900})
    button=page.locator('#migration-project-aws-permissions');button.focus()
    popup=page.locator('#raijin-button-tooltip');popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.evaluate("t('permissionReportRead.help')") in ' '.join(popup.inner_text().split())
    assert button.evaluate('node=>node===document.activeElement') and not button.get_attribute('title')
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=390
    page.evaluate("projectId='';document.dispatchEvent(new Event('raijin:project-changed'))")
    assert button.is_disabled()
    page.evaluate('awsPermissionsButton.onclick()')
    assert page.evaluate('calls.length')==0
    page.evaluate("projectId=7;document.dispatchEvent(new Event('raijin:project-changed'))")
    assert button.is_enabled() and page.evaluate('calls.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('closed',[False,True])
def test_automatic_certification_refresh_error_is_live_only_in_its_open_context(shell,initial,target,closed):
    page=install_open(shell,initial)
    html=Path('app/static/index.html').read_text()
    page.evaluate("""()=>{
      $('#project-aws-permissions-modal').classList.remove('hidden');
      window.activePermissionModalReport={project_id:7,connections:[{restore_test:{existing_wave_id:55}}]};
      window.permissionModalRefreshTimer=null;
      const timer=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>ms===1200?(window.runRefresh=fn,0):timer(fn,ms,...args);
    }""")
    start=html.index("    document.addEventListener('raijin:operation-change',event=>{",html.index('    let activePermissionModalReport='))
    page.add_script_tag(content=html[start:html.index('    new MutationObserver(()=>{awsPermissionsButton',start)])
    page.evaluate("document.dispatchEvent(new CustomEvent('raijin:operation-change',{detail:{topics:['waves']}}))")
    page.evaluate('()=>{void runRefresh()}')
    page.wait_for_function('calls.length===1')
    page.evaluate('(language)=>setLanguage(language)',target)
    if closed:page.evaluate("closeModal('#project-aws-permissions-modal')")
    page.evaluate("calls[0].reject(Error('Falhou'))")
    if closed:
        page.wait_for_function('permissionReportFlight===null')
        assert page.locator('.notification-message').count()==0
    else:
        page.locator('.notification-message').wait_for()
        page.evaluate('(language)=>setLanguage(language)',initial)
        assert page.locator('.notification-message').inner_text()==page.evaluate("t('permissionReportRead.refreshError',{details:'Falhou'})")
    assert page.evaluate('calls.length')==1 and page.evaluate('calls.every(call=>!call.options.method)')
