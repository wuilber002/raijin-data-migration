"""Transfer admission controls retain their scope and live locale."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def install_controls(page,language,*,global_state='RUNNING',source_state='RUNNING',blocked=None,failed=0,render_queue=True):
    page.evaluate('(language)=>setLanguage(language)',language)
    html=Path('app/static/index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.selectedSource='17';window.sources=[{id:17,migration_project_id:2}];
      window.calls=[];window.reads=[];window.renders=0;
      window.renderTransferQueue=()=>{renders++};
      window.api=(path,options={})=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      for(const name of ['loadHealth','loadTasks','loadEvents'])window[name]=async()=>{
        reads.push(name);if(window.refreshFailure&&name==='loadTasks')throw Error('Falhou');
      };
      const source=document.querySelector('.source-transfer-drain-action');
      document.body.append(source);
    }""")
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const fmt =')))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const modalStack=')))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('let confirmationResolver=')))
    start=html.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=html[start:html.index('function openAwsSecretTemplateModal(',start)])
    start=html.index('function dismissNotification(')
    page.add_script_tag(content=html[start:html.index('function sayProjectMoveComplete(',start)])
    global_button=next(line for line in html.splitlines() if "const drainButton=document.createElement('button')" in line)
    page.add_script_tag(content=global_button+"document.body.append(drainButton);")
    page.add_style_tag(path='app/static/button-tooltips.css')
    page.add_script_tag(path='app/static/button-tooltips.js')
    start=html.index('  // Continuous-transfer admission controls')
    page.add_script_tag(content=html[start:html.index('</script>',start)])
    page.evaluate("""({global_state,source_state,blocked,failed,render_queue})=>{
      window.drainQueue={transfer_controls:{global:{state:global_state},
        sources:{17:{state:source_state,failed_items:failed,
          blocked_by_global:blocked==='global',blocked_by_project:blocked==='project'}}}};
      if(render_queue)renderTransferQueue(drainQueue);
    }""",dict(global_state=global_state,source_state=source_state,blocked=blocked,failed=failed,render_queue=render_queue))
    return page


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('scope',['global','source','project'])
@pytest.mark.parametrize('accepted',[False,True])
def test_drain_confirmation_and_result_follow_locale_without_replay(shell,initial,target,scope,accepted):
    page=install_controls(shell,initial,blocked='project' if scope=='project' else None)
    button=page.locator('#global-transfer-drain-button' if scope=='global' else '.source-transfer-drain-action')
    button.click()
    page.locator('#confirm-modal').wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)',target)
    key='confirmProject' if scope=='project' else 'confirmDrain'
    values={} if scope=='project' else {'scope':page.evaluate(
        "key=>t('transferDrain.'+key)",'scopeGlobal' if scope=='global' else 'scopeSource')}
    assert page.locator('#confirm-modal-message').inner_text()==page.evaluate(
        "({key,values})=>t('transferDrain.'+key,values)",dict(key=key,values=values))
    assert page.locator('#confirm-modal').evaluate('node=>node.contains(document.activeElement)')
    assert page.evaluate('calls.length')==0 and page.evaluate('reads.length')==0
    page.evaluate('(accepted)=>finishConfirmation(accepted)',accepted)
    if not accepted:
        assert page.evaluate('calls.length')==0
        assert button.evaluate('node=>node===document.activeElement')
        return
    page.wait_for_function('calls.length===1')
    path={'global':'/api/transfer-queue/drain','source':'/api/sources/17/transfer/drain',
          'project':'/api/migration-projects/2/transfer/resume'}[scope]
    assert page.evaluate('calls[0].path')==path
    assert page.evaluate('calls[0].options.method')=='POST'
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert page.evaluate('calls.length')==1
    page.evaluate("calls[0].resolve({state:'DRAINING',resumed:1234})")
    page.wait_for_function('reads.length===3')
    message=page.locator('#notification-stack .notification-message').last
    key='resumedCount' if scope=='project' else 'requested'
    for language in [target,initial]:
        page.evaluate('(language)=>setLanguage(language)',language)
        expected=page.evaluate("key=>t('transferDrain.'+key,{count:fmt(1234)})",key)
        assert message.inner_text()==expected
    assert page.evaluate('calls.length')==1 and page.evaluate('reads.length')==3


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('outcome',['request-failed','refresh-failed','drained','resumed'])
def test_control_outcomes_distinguish_write_and_refresh_errors(shell,initial,target,outcome):
    page=install_controls(shell,initial,global_state='DRAINED' if outcome=='resumed' else 'RUNNING')
    page.locator('#global-transfer-drain-button').click()
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function('calls.length===1')
    page.evaluate("""outcome=>{
      if(outcome==='request-failed')calls[0].reject(Error('Falhou'));
      else{
        refreshFailure=outcome==='refresh-failed';
        calls[0].resolve({state:outcome==='drained'?'DRAINED':'DRAINING'});
      }
    }""",outcome)
    notice=page.locator('#notification-stack .notification-message').last
    notice.wait_for()
    if outcome=='refresh-failed':
        page.wait_for_function("document.querySelectorAll('#notification-stack .notification').length===2")
    page.evaluate('(language)=>setLanguage(language)',target)
    key={'request-failed':'controlError','refresh-failed':'refreshFailed','drained':'drained','resumed':'resumed'}[outcome]
    assert notice.inner_text()==page.evaluate("key=>t('transferDrain.'+key,{details:'Falhou'})",key)
    if outcome=='refresh-failed':
        assert page.locator('#notification-stack .notification-message').first.inner_text()==page.evaluate(
            "t('transferDrain.requested')")
    assert page.evaluate('calls.length')==1
    assert page.evaluate('reads.length')==(0 if outcome=='request-failed' else 3)


@pytest.mark.parametrize('language',['en','pt'])
@pytest.mark.parametrize('blocked',[None,'global','project','source'])
def test_control_labels_and_keyboard_help_relocalize_in_place(shell,language,blocked):
    page=install_controls(shell,language,source_state='DRAINED' if blocked=='source' else 'RUNNING',blocked=blocked)
    page.set_viewport_size({'width':390,'height':850})
    source=page.locator('.source-transfer-drain-action')
    source.focus()
    page.evaluate("window.controlOwner=document.querySelector('.source-transfer-drain-action')")
    target='pt' if language=='en' else 'en'
    page.evaluate('(language)=>setLanguage(language)',target)
    assert source.evaluate('node=>node===controlOwner&&node===document.activeElement')
    key={'global':'resumeGlobal','project':'resumeProject','source':'resumeSource'}.get(blocked)
    expected=page.evaluate("key=>key?t('transferDrain.'+key):t('Parar e drenar transfers')",key)
    assert source.inner_text()==expected and source.get_attribute('aria-label')==expected
    popup=page.locator('#raijin-button-tooltip')
    popup.wait_for(state='visible')
    help_key={'global':'sourceGlobalHelp','project':'sourceProjectHelp','source':'sourceStoppedHelp'}.get(blocked,'sourceRunningHelp')
    assert page.evaluate("key=>t('transferDrain.'+key)",help_key) in ' '.join(popup.inner_text().split())
    assert not source.get_attribute('title')
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=390
    assert page.evaluate('calls.length')==0 and page.evaluate('reads.length')==0 and page.evaluate('renders')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('failed',[0,1234])
def test_completion_notification_relocalizes_without_reannouncing(shell,initial,target,failed):
    page=install_controls(shell,initial,source_state='DRAINED',failed=failed)
    assert page.locator('#notification-stack .notification').count()==1
    page.evaluate('(language)=>setLanguage(language)',target)
    key='completedWarning' if failed else 'completedClean'
    assert page.locator('.notification-message').inner_text()==page.evaluate(
        "({key,failed})=>t('transferDrain.'+key,{scope:t('transferDrain.labelSource'),count:fmt(failed)})",
        dict(key=key,failed=failed))
    page.evaluate('renderTransferQueue(drainQueue)')
    assert page.locator('#notification-stack .notification').count()==1
    assert page.evaluate('calls.length')==0 and page.evaluate('reads.length')==0


@pytest.mark.parametrize('blocked',[None,'project'])
def test_source_change_before_confirmation_cannot_submit_old_scope(shell,blocked):
    page=install_controls(shell,'en',blocked=blocked)
    page.locator('.source-transfer-drain-action').click()
    page.evaluate("selectedSource='18'")
    page.evaluate('(language)=>setLanguage(language)','pt')
    page.evaluate('finishConfirmation(true)')
    assert page.evaluate('calls.length')==0 and page.evaluate('reads.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('count',[None,0])
def test_project_resume_retains_unknown_vs_zero_task_counts(shell,initial,target,count):
    page=install_controls(shell,initial,blocked='project')
    page.locator('.source-transfer-drain-action').click()
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function('calls.length===1')
    page.evaluate('count=>calls[0].resolve(count==null?{}:{resumed:count})',count)
    page.wait_for_function('reads.length===3')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('.notification-message').inner_text()==page.evaluate(
        "count=>t('transferDrain.resumedCount',{count:count==null?t('transferDrain.unknown'):fmt(count)})",count)
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_source_project_missing_notice_relocalizes_without_writes(shell,initial,target):
    page=install_controls(shell,initial,blocked='project')
    page.evaluate('delete sources[0].migration_project_id')
    # Reuse the same server-derived control while recomputing its UI closure.
    page.evaluate('addSourceTransferDrainButton()')
    page.locator('.source-transfer-drain-action').click()
    page.locator('.notification-message').wait_for()
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('.notification-message').inner_text()==page.evaluate(
        "t('Não foi possível identificar o projeto desta source.')")
    assert page.evaluate('calls.length')==0 and page.evaluate('reads.length')==0


def test_project_change_before_confirmation_keeps_original_target_unsubmitted(shell):
    page=install_controls(shell,'en',blocked='project')
    page.locator('.source-transfer-drain-action').click()
    page.evaluate('sources[0].migration_project_id=3')
    page.evaluate('finishConfirmation(true)')
    assert page.evaluate('calls.length')==0 and page.evaluate('reads.length')==0


def test_global_confirmation_is_not_retargeted_by_source_selection(shell):
    page=install_controls(shell,'en')
    page.locator('#global-transfer-drain-button').click()
    page.evaluate("selectedSource='18'")
    page.evaluate('(language)=>setLanguage(language)','pt')
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].path')=='/api/transfer-queue/drain'
    page.evaluate("calls[0].resolve({state:'DRAINING'})")
    page.wait_for_function('reads.length===3')


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('message,key',[('Source not found','sourceMissing'),('Migration project not found','projectMissing')])
def test_known_scope_errors_follow_locale_without_translating_provider_details(shell,initial,target,message,key):
    page=install_controls(shell,initial)
    page.locator('.source-transfer-drain-action').click()
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function('calls.length===1')
    page.evaluate('message=>calls[0].reject(Error(message))',message)
    page.locator('.notification-message').wait_for()
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('.notification-message').inner_text()==page.evaluate(
        "key=>t('transferDrain.controlError',{details:t('transferDrain.'+key)})",key)
    assert page.evaluate('calls.length')==1 and page.evaluate('reads.length')==0


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('scope',['source','project'])
@pytest.mark.parametrize('blocked',['global','project'])
def test_resume_reports_remaining_admission_block_as_warning(shell,initial,target,scope,blocked):
    page=install_controls(shell,initial,source_state='DRAINED',blocked='project' if scope=='project' else None)
    page.locator('.source-transfer-drain-action').click()
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function('calls.length===1')
    page.evaluate("blocked=>calls[0].resolve({resumed:0,['blocked_by_'+blocked]:true})",blocked)
    page.wait_for_function('reads.length===3')
    page.evaluate('(language)=>setLanguage(language)',target)
    key='blockedGlobal' if blocked=='global' else 'blockedProject'
    assert page.locator('.notification-message').last.inner_text()==page.evaluate(
        "key=>t('transferDrain.'+key)",key)
    assert 'warning' in page.locator('.notification').last.get_attribute('class')
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_locale_change_before_lane_snapshot_keeps_global_action_hidden(shell,initial,target):
    page=install_controls(shell,initial,render_queue=False)
    button=page.locator('#global-transfer-drain-button')
    assert not button.is_visible()
    page.evaluate('(language)=>setLanguage(language)',target)
    assert not button.is_visible()
    assert page.evaluate('calls.length')==0 and page.evaluate('reads.length')==0 and page.evaluate('renders')==0
    page.evaluate('renderTransferQueue(drainQueue)')
    assert button.is_visible()
    assert button.inner_text()==page.evaluate("t('transferDrain.globalStop')")


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
@pytest.mark.parametrize('state',['RUNNING','DRAINED'])
def test_global_control_help_keeps_focus_and_state_after_locale_change(shell,initial,target,state):
    page=install_controls(shell,initial,global_state=state)
    page.set_viewport_size({'width':390,'height':850})
    button=page.locator('#global-transfer-drain-button')
    button.focus()
    page.evaluate("window.globalOwner=document.querySelector('#global-transfer-drain-button')")
    page.evaluate('(language)=>setLanguage(language)',target)
    assert button.evaluate('node=>node===globalOwner&&node===document.activeElement')
    key='globalRunningHelp' if state=='RUNNING' else 'globalStoppedHelp'
    popup=page.locator('#raijin-button-tooltip');popup.wait_for(state='visible')
    assert page.evaluate("key=>t('transferDrain.'+key)",key) in ' '.join(popup.inner_text().split())
    label=page.evaluate("key=>t('transferDrain.'+key)",'globalStop' if state=='RUNNING' else 'resume')
    assert button.inner_text()==label and button.get_attribute('aria-label')==label
    assert not button.get_attribute('title')
    assert ('transfer-drain-resume-attention' in button.get_attribute('class'))==(state!='RUNNING')
    assert page.evaluate('calls.length')==0 and page.evaluate('reads.length')==0
