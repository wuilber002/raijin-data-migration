"""Real restore table with persistent monitoring, controlled local responses."""
from pathlib import Path
import os
import pytest

from test_restore_statistics_browser import browser, render, wave

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


def setup(browser,role='OPERATOR'):
    page=render(browser)
    page.evaluate('''role=>{
      window.raijinConsoleRole=role;window.calls=[];window.confirmed=true;
      window.items=[
        {wave_id:109,status:'RESTORING',wave_name:'active',total_files:4,restored_files:2,transferred_files:1},
        {wave_id:110,status:'COMPLETED',wave_name:'finished',total_files:4,restored_files:4,transferred_files:4,can_dismiss:true},
        {wave_id:111,status:'PAUSED',wave_name:'paused',total_files:4}];
      window.ask=async()=>confirmed;
      window.api=async(path,options={})=>{
        calls.push({path,options});
        if(options.method==='POST'){
          if(window.failRemoval)throw new Error('network failed');
          items=items.filter(wave=>wave.wave_id!==110);return {dismissed:true};
        }
        if(window.failRead)throw new Error('network failed');
        if(window.deferRead)return new Promise(resolve=>window.finishRead=()=>resolve({items:[...items],next_after_id:null}));
        const after=Number(new URL('http://local'+path).searchParams.get('after_id'));
        return after?{items:[{wave_id:150,status:'PLANNED',wave_name:'next page'}],next_after_id:null}
          :{items:[...items],next_after_id:149};
      };
    }''',role)
    page.add_script_tag(content=Path('app/static/restore-monitor.js').read_text())
    page.evaluate("renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})")
    page.wait_for_function("Boolean(document.querySelector('.restore-monitor-dismiss'))")
    return page


def test_completed_and_paused_waves_remain_and_only_completed_gets_remove_button(browser):
    page=setup(browser)
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#109','#110','#111']
    assert page.locator('.restore-monitor-dismiss').count()==1
    completed=page.locator('.restore-monitor-dismiss').locator('xpath=ancestor::tr')
    assert 'COMPLETED' in completed.inner_text() and '100%' in completed.inner_text()
    assert page.get_by_role('button',name='Próxima página',exact=True).is_enabled()
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#150'")
    assert page.locator('.restore-monitor-dismiss').count()==0
    page.get_by_role('button',name='Página anterior',exact=True).click()
    page.wait_for_function("Boolean(document.querySelector('.restore-monitor-dismiss'))")
    assert '#110' in page.locator('.restore-operation').inner_text()
    page.close()


def test_dismiss_requires_confirmation_and_json_ack_then_stays_removed_on_refresh(browser):
    page=setup(browser)
    page.evaluate('confirmed=false')
    page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).click()
    assert not page.evaluate("calls.some(call=>call.options.method==='POST')")
    page.evaluate('confirmed=true')
    page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).click()
    page.wait_for_function("!document.querySelector('.restore-monitor-dismiss')")
    posted=page.evaluate("calls.find(call=>call.options.method==='POST')")
    assert posted['options']['headers']['content-type']=='application/json'
    assert posted['options']['body']=='{"confirmed":true}'
    page.evaluate('renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})')
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#109'")
    assert '#110' not in page.locator('.restore-operation').inner_text()
    page.close()


def test_failed_removal_preserves_wave_and_viewer_cannot_mutate(browser):
    page=setup(browser)
    page.evaluate('failRemoval=true')
    page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).click()
    page.get_by_role('alert').wait_for()
    assert '#110' in page.locator('.restore-operation').inner_text()
    assert page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).is_enabled()
    page.close()
    viewer=setup(browser,'VIEWER')
    assert viewer.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).is_disabled()
    assert not viewer.evaluate("calls.some(call=>call.options.method==='POST')")
    viewer.close()


def test_old_project_read_cannot_replace_new_context_or_reappear_after_dismissal(browser):
    page=setup(browser)
    page.evaluate("deferRead=true;renderTransferQueue({project_id:1,waves:[],continuous_lane:{}})")
    page.wait_for_function('Boolean(window.finishRead)')
    page.evaluate("window.oldFinish=finishRead;deferRead=false;items=[{wave_id:200,status:'PAUSED',wave_name:'new'}];renderTransferQueue({project_id:2,waves:[],continuous_lane:{}})")
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#200'")
    page.evaluate('oldFinish()')
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#200']
    page.close()


def test_live_restore_clock_is_preserved_but_completed_clock_never_keeps_running(browser):
    page=setup(browser)
    page.evaluate('''renderTransferQueue({project_id:null,continuous_lane:{},waves:[
      {wave_id:109,status:'RESTORING',operational_state:'RESTORING',
        restore:{requested_at:'2026-12-05T00:00:00Z'}},
      {wave_id:110,status:'TRANSFER_DRAINING',operational_state:'TRANSFER DRAINING',
        operational_state_since:'2026-12-05T00:00:00Z'}
    ]})''')
    page.wait_for_function("document.querySelector('.restore-operation [data-clock-at=\"2026-12-05T00:00:00Z\"]')")
    finished=page.locator('.restore-monitor-dismiss').locator('xpath=ancestor::tr')
    assert 'COMPLETED' in finished.inner_text()
    assert finished.locator('[data-restore-clock]').get_attribute('data-clock-at')==''
    page.close()


def test_persisted_monitor_shows_its_asof_and_staleness_and_preserves_rows_on_preparing(browser):
    page=setup(browser)
    page.evaluate('''window.api=async()=>({items:[...items],next_after_id:null,
      read_model:{availability:'STALE',computed_at:'2026-12-06T12:00:00Z'}});
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})''')
    page.wait_for_function("document.querySelector('.restore-monitor-publication')?.textContent.includes('Consolidação desatualizada')")
    assert '2026' in page.locator('.restore-monitor-publication').inner_text()
    page.evaluate('''window.api=async()=>{const failure=new Error('Informações persistidas em preparação');failure.status=503;throw failure;};
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})''')
    page.get_by_role('alert').wait_for()
    assert 'Informações persistidas em preparação' in page.get_by_role('alert').inner_text()
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#109','#110','#111']
    page.close()
