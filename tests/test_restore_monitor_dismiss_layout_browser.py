"""Compact list-only actions must not participate in restore-table layout."""
import os
import pytest
from test_console_locale_audit_browser import shell
from test_restore_monitor_popup_locale_browser import install_monitor
from test_restore_monitor_feedback_locale_browser import install_feedback
from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium')


def layout(page):
    return page.evaluate("""()=>{
      const rect=node=>{const r=node.getBoundingClientRect();return [r.x,r.y,r.width,r.height]};
      const panel=document.querySelector('.restore-operation');
      return [...panel.querySelectorAll('h3,.monitor-wave-count,th,tbody tr,tbody td,.queue-wave-link,.queue-state,.queue-cell-line,.raijin-list-pagination')].map(rect);
    }""")


@pytest.mark.parametrize('width',[390,709,1440])
@pytest.mark.parametrize('language',['en','pt'])
@pytest.mark.parametrize('role',['OPERATOR','VIEWER'])
def test_icon_does_not_move_existing_monitor_elements(shell,width,language,role):
    page=shell;page.set_viewport_size({'width':width,'height':1000})
    page.evaluate('(language)=>setLanguage(language)',language)
    install_monitor(page)
    page.evaluate("""role=>{
      raijinConsoleRole=role;monitorItems[4].status='COMPLETED';
      monitorItems[4].can_dismiss=false;raijinRefreshRestoreMonitor();
    }""",role)
    page.wait_for_function("document.querySelector('.restore-operation')?.getAttribute('aria-busy')==='false'")
    before=layout(page)
    page.evaluate('monitorItems[4].can_dismiss=true;raijinRefreshRestoreMonitor()')
    button=page.locator('[data-restore-monitor-dismiss="113"]');button.wait_for()
    after=layout(page)
    assert len(before)==len(after)
    for original,current in zip(before,after):
        assert current==pytest.approx(original,abs=.1)
    bounds=button.bounding_box()
    assert bounds and bounds['width']==24 and bounds['height']==24
    link=button.locator('xpath=..').locator('.queue-wave-link').bounding_box()
    cell=button.locator('xpath=ancestor::td').bounding_box()
    assert link and cell and bounds['x']==pytest.approx(link['x']+link['width']+4,abs=.1)
    assert bounds['y']+12==pytest.approx(link['y']+link['height']/2,abs=.1)
    assert bounds['x']+24<=cell['x']+cell['width']
    assert button.inner_text()=='' and button.locator('svg').count()==1
    assert button.locator('svg').get_attribute('aria-hidden')=='true'
    assert not button.get_attribute('title')
    assert button.is_disabled()==(role=='VIEWER')
    assert page.evaluate('calls.every(call=>!call.options.method)')


@pytest.mark.parametrize('initial,target',[('en','pt'),('pt','en')])
def test_compact_action_keeps_live_keyboard_help_and_never_navigates_the_wave(shell,initial,target):
    page=install_feedback(shell,initial)
    page.add_style_tag(path='app/static/button-tooltips.css')
    page.add_script_tag(path='app/static/button-tooltips.js')
    page.evaluate("document.dispatchEvent(new Event('raijin:auth-ready'))")
    button=page.locator('[data-restore-monitor-dismiss="109"]')
    button.focus()
    page.evaluate("window.dispatchEvent(new Event('scroll'))")
    popup=page.locator('#raijin-button-tooltip');popup.wait_for(state='visible',timeout=8000)
    page.evaluate('(language)=>setLanguage(language)',target)
    button=page.locator('[data-restore-monitor-dismiss="109"]')
    assert button.evaluate('node=>node===document.activeElement')
    assert button.get_attribute('aria-label')==page.evaluate("t('restoreMonitor.removeWave',{id:109})")
    # Switching language replaces the focused action and restarts its five-second delay.
    popup.wait_for(state='visible',timeout=8000)
    assert page.evaluate("t('restoreMonitor.remove')") in popup.inner_text()
    assert page.evaluate("t('restoreMonitor.removalHelp')") in ' '.join(popup.inner_text().split())
    assert button.bounding_box()['width']==24 and button.bounding_box()['height']==24
    assert page.evaluate('calls.length===feedbackReads')
    button.press('Enter');page.locator('#confirm-modal').wait_for(state='visible')
    assert not page.evaluate('window.openedMonitorWave')
    page.evaluate('finishConfirmation(false)')
    assert page.evaluate('calls.length===feedbackReads')
    page.locator('[data-restore-monitor-dismiss="109"]').click()
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function("typeof finishRemoval==='function'")
    button=page.locator('[data-restore-monitor-dismiss="109"]')
    assert button.is_disabled() and button.get_attribute('aria-busy')=='true'
    assert button.bounding_box()['width']==24 and button.bounding_box()['height']==24
    page.evaluate('(language)=>setLanguage(language)',initial)
    assert page.evaluate("calls.filter(call=>call.options.method==='POST').length")==1
    page.evaluate('finishRemoval()')
    page.locator('[data-restore-monitor-dismiss="109"]').wait_for(state='detached')
