"""Real catalog and confirmation coverage for list-only monitor removal."""
import os
from pathlib import Path

import pytest

from test_restore_monitor_popup_locale_browser import install_monitor
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_feedback(page, language):
    page.evaluate('(language)=>setLanguage(language)', language)
    install_monitor(page)
    html=Path('app/static/index.html').read_text()
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const modalStack=')))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('let confirmationResolver=')))
    start=html.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=html[start:html.index('function openAwsSecretTemplateModal(',start)])
    page.evaluate("""()=>{
      window.ask=ask;window.confirmLocalizedAction=confirmLocalizedAction;
      monitorItems[0].status='COMPLETED';monitorItems[0].can_dismiss=true;
      const read=window.api;
      window.api=async(path,options={})=>{
        if(options.method==='POST'){
          calls.push({path,options});
          await new Promise((resolve,reject)=>{
            window.finishRemoval=resolve;window.failRemoval=()=>reject(Error('Provider detail'));
          });
          monitorItems=monitorItems.filter(wave=>wave.wave_id!==109);monitorTotal--;
          return {dismissed:true};
        }
        return read(path,options);
      };
      raijinRefreshRestoreMonitor();
    }""")
    page.locator('[data-restore-monitor-dismiss="109"]').wait_for()
    page.wait_for_function("document.querySelector('.restore-operation')?.getAttribute('aria-busy')==='false'")
    page.evaluate('window.feedbackReads=calls.length')
    return page


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
@pytest.mark.parametrize('accepted', [False,True])
def test_removal_confirmation_relocalizes_without_replay(shell, initial, target, accepted):
    page=install_feedback(shell,initial)
    button=page.locator('[data-restore-monitor-dismiss="109"]')
    button.focus()
    button.click()
    dialog=page.locator('#confirm-modal')
    dialog.wait_for(state='visible')
    assert button.is_disabled()
    assert page.evaluate('calls.length===feedbackReads')
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('#confirm-modal-message').inner_text()==page.evaluate(
        "()=>t('restoreMonitor.confirm',{id:109})")
    assert page.locator('#confirm-modal-submit').inner_text()==page.evaluate("t('restoreMonitor.remove')")
    assert page.evaluate('calls.length===feedbackReads')
    page.evaluate('(accepted)=>finishConfirmation(accepted)',accepted)
    if not accepted:
        assert button.is_enabled()
        assert button.evaluate('(node)=>node===document.activeElement')
        assert page.evaluate('calls.length===feedbackReads')
        return
    page.wait_for_function("typeof finishRemoval==='function'")
    assert button.is_disabled()
    assert page.evaluate("calls.filter(call=>call.options.method==='POST').length")==1
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert page.evaluate("calls.filter(call=>call.options.method==='POST').length")==1
    page.evaluate('finishRemoval()')
    button.wait_for(state='detached')
    page.wait_for_function('calls.length===feedbackReads+2')
    assert page.evaluate("calls.find(call=>call.options.method==='POST').path")=='/api/waves/109/restore-monitor/dismiss'
    assert page.evaluate("JSON.parse(calls.find(call=>call.options.method==='POST').options.body)")=={'confirmed':True}


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
def test_failed_removal_retains_wave_and_localized_warning(shell,initial,target):
    page=install_feedback(shell,initial)
    page.locator('[data-restore-monitor-dismiss="109"]').click()
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function("typeof failRemoval==='function'")
    page.evaluate('failRemoval()')
    warning=page.locator('.restore-operation [role=alert]')
    warning.wait_for()
    page.evaluate('(language)=>setLanguage(language)',target)
    assert warning.inner_text()==page.evaluate("t('restoreMonitor.removalFailed')")
    assert page.locator('[data-restore-monitor-dismiss="109"]').is_enabled()
    assert page.evaluate('calls.length===feedbackReads+1')


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
def test_revoked_role_during_confirmation_cannot_submit(shell,initial,target):
    page=install_feedback(shell,initial)
    page.locator('[data-restore-monitor-dismiss="109"]').click()
    page.evaluate("raijinConsoleRole='VIEWER'")
    page.evaluate('(language)=>setLanguage(language)',target)
    page.evaluate('finishConfirmation(true)')
    assert page.locator('[data-restore-monitor-dismiss="109"]').is_disabled()
    assert page.evaluate('calls.length===feedbackReads')


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
@pytest.mark.parametrize('message,key', [
    ('Acompanhamento histórico persistido em preparação ou incompatível; nenhum cálculo foi iniciado pela leitura.','snapshotPreparing'),
    ('Acompanhamento histórico persistido incompatível; necessária revisão administrativa.','snapshotIncompatible'),
    ('Falhou',None),
])
def test_snapshot_feedback_translates_only_known_owned_messages(shell,initial,target,message,key):
    page=install_feedback(shell,initial)
    page.evaluate("""message=>{
      window.api=async(path,options={})=>{
        calls.push({path,options});
        throw Object.assign(Error(message),{status:503});
      };
      raijinRefreshRestoreMonitor();
    }""",message)
    warning=page.locator('.restore-operation [role=alert]')
    warning.wait_for()
    page.evaluate('window.failedReadCount=calls.length')
    page.evaluate('(language)=>setLanguage(language)',target)
    expected=page.evaluate("key=>t('restoreMonitor.'+key)",key) if key else message
    assert warning.inner_text()==expected
    assert page.locator('[data-restore-monitor-dismiss="109"]').count()==1
    assert page.evaluate('calls.length===failedReadCount')
    # Cancel scheduled retries after verifying locale-only work.
    page.evaluate("document.querySelector('#view-queue').classList.remove('active')")


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
def test_confirmation_rejection_is_localized_and_does_not_write(shell,initial,target):
    page=install_feedback(shell,initial)
    page.evaluate("()=>{window.ask=async()=>{throw Error('Unavailable confirmation')}}")
    page.locator('[data-restore-monitor-dismiss="109"]').click()
    page.locator('.restore-operation [role=alert]').wait_for()
    page.evaluate('(language)=>setLanguage(language)',target)
    assert page.locator('.restore-operation [role=alert]').inner_text()==page.evaluate(
        "t('restoreMonitor.removalFailed')")
    assert page.evaluate('calls.length===feedbackReads')


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
@pytest.mark.parametrize('failed', [False,True])
def test_independent_lane_notice_localizes_without_new_reads(shell,initial,target,failed):
    page=shell
    page.evaluate('(language)=>setLanguage(language)',initial)
    install_monitor(page,queue_ready=False)
    if failed:
        page.evaluate("""()=>{
          const warning=document.createElement('p');
          warning.dataset.panelReadError='#transfer-queue';document.body.append(warning);
          raijinRestoreLaneUnavailable();
        }""")
    page.evaluate('window.laneReads=calls.length')
    page.evaluate('(language)=>setLanguage(language)',target)
    key='laneUnavailable' if failed else 'laneWaiting'
    assert page.locator('#transfer-queue .lane-operation [role=status]').inner_text()==page.evaluate(
        "key=>t('restoreMonitor.'+key)",key)
    assert page.evaluate('calls.length===laneReads')


@pytest.mark.parametrize('language', ['en','pt'])
def test_removal_help_respects_existing_permission_and_pending_states(shell,language):
    page=install_feedback(shell,language)
    page.set_viewport_size({'width':390,'height':850})
    page.add_style_tag(path='app/static/button-tooltips.css')
    page.add_script_tag(path='app/static/button-tooltips.js')
    page.evaluate("document.dispatchEvent(new Event('raijin:language-changed'))")
    button=page.locator('[data-restore-monitor-dismiss="109"]')
    button.focus()
    popup=page.locator('.raijin-button-tooltip:visible')
    popup.wait_for()
    assert page.evaluate("t('restoreMonitor.removalHelp')") in ' '.join(popup.inner_text().split())
    assert not button.get_attribute('title')
    bounds=popup.bounding_box()
    assert bounds and bounds['x']>=0 and bounds['x']+bounds['width']<=390
    button.click()
    assert page.locator('#confirm-modal').is_visible()
    assert page.locator('#confirm-modal').evaluate('node=>node.contains(document.activeElement)')
    page.evaluate("document.dispatchEvent(new Event('raijin:language-changed'))")
    assert page.locator('#confirm-modal').evaluate('node=>node.contains(document.activeElement)')
    page.evaluate('finishConfirmation(false)')
    page.evaluate("raijinConsoleRole='VIEWER';document.dispatchEvent(new Event('raijin:auth-ready'))")
    assert button.is_disabled()
    assert page.evaluate('calls.length===feedbackReads')
