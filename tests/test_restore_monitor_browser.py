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
        {wave_id:111,status:'RESTORE_SCHEDULED',wave_name:'scheduled',total_files:4},
        {wave_id:112,status:'PAUSED',wave_name:'paused after processing',total_files:4},
        {wave_id:113,status:'FAILED',wave_name:'failed after processing',total_files:4},
        {wave_id:110,status:'COMPLETED',wave_name:'finished',total_files:4,restored_files:4,transferred_files:4,can_dismiss:true}];
      window.ask=async()=>confirmed;
      window.api=async(path,options={})=>{
        calls.push({path,options});
        if(options.method==='POST'){
          if(window.failRemoval)throw new Error('network failed');
          items=items.filter(wave=>wave.wave_id!==110);return {dismissed:true};
        }
        if(window.failRead)throw new Error('network failed');
        const number=Number(new URL('http://local'+path).searchParams.get('page'));
        const result=number===2?{items:[{wave_id:150,status:'COMPLETED',wave_name:'next page'}],page:2,total_pages:2,total_items:6}
          :{items:[...items],page:1,total_pages:2,total_items:items.length+1};
        if(window.deferRead)return new Promise(resolve=>window.finishRead=()=>resolve(result));
        return result;
      };
    }''',role)
    page.add_script_tag(content=Path('app/static/restore-monitor.js').read_text())
    page.evaluate("renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})")
    page.wait_for_function("Boolean(document.querySelector('.restore-monitor-dismiss'))")
    return page


def test_completed_and_paused_waves_remain_and_only_completed_gets_remove_button(browser):
    page=setup(browser)
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#109','#111','#112','#113','#110']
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
    page.evaluate('''window.api=async()=>({items:[...items],page:1,total_pages:1,total_items:items.length,
      read_model:{availability:'STALE',computed_at:'2026-12-06T12:00:00Z'}});
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})''')
    page.wait_for_function("document.querySelector('.restore-monitor-publication')?.textContent.includes('Consolidação desatualizada')")
    assert '2026' in page.locator('.restore-monitor-publication').inner_text()
    page.evaluate('''window.api=async()=>{const failure=new Error('Informações persistidas em preparação');failure.status=503;throw failure;};
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})''')
    page.get_by_role('alert').wait_for()
    assert 'Informações persistidas em preparação' in page.get_by_role('alert').inner_text()
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#109','#111','#112','#113','#110']
    page.close()


def test_api_order_is_not_resorted_by_volatile_queue_progress_or_schedules(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      items=[
        {wave_id:900,status:'TRANSFERRING'},
        {wave_id:100,status:'RESTORING'},
        {wave_id:101,status:'RESTORING'},
        {wave_id:50,status:'RESTORE_SCHEDULED'},
        {wave_id:1,status:'COMPLETED',can_dismiss:true}];
      renderTransferQueue({project_id:null,continuous_lane:{},waves:[
        {wave_id:101,status:'RESTORING',restore:{available_objects:999999,earliest_expiry_at:'2026-12-06'}},
        {wave_id:100,status:'RESTORING',restore:{available_objects:1}},
        {wave_id:1,status:'COMPLETED',restore:{available_objects:99999999}}]});
    }''')
    page.wait_for_function("document.querySelector('.restore-operation .queue-wave-link')?.textContent==='#900'")
    expected=['#900','#100','#101','#50','#1']
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==expected
    page.evaluate('''renderTransferQueue({project_id:null,continuous_lane:{},waves:[
      {wave_id:101,status:'RESTORING',restore:{available_objects:0}},
      {wave_id:100,status:'RESTORING',restore:{available_objects:1000000}}]})''')
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==expected
    assert len(page.locator('.restore-operation tbody tr').all())==5
    assert page.evaluate("calls.filter(c=>!c.options.method).every(c=>c.path.includes('limit=5')&&!c.path.includes('after_id'))")
    page.close()


def test_paging_and_refresh_keep_last_good_rows_until_success_or_on_failure(browser):
    page=setup(browser)
    before=page.locator('.restore-operation .queue-wave-link').all_text_contents()
    page.evaluate('deferRead=true')
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function('Boolean(window.finishRead)')
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==before
    assert page.locator('.restore-monitor-page').inner_text()=='1/2'
    assert page.get_by_role('button',name='Próxima página',exact=True).is_disabled()
    page.evaluate('finishRead()')
    page.wait_for_function("document.querySelector('.restore-monitor-page').textContent==='2/2'")
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#150']
    page.evaluate('deferRead=false;failRead=true')
    page.get_by_role('button',name='Página anterior',exact=True).click()
    page.get_by_role('alert').wait_for()
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#150']
    assert page.locator('.restore-monitor-page').inner_text()=='2/2'
    page.evaluate('renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})')
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==['#150']
    page.close()


@pytest.mark.parametrize('width',[1440,390])
def test_page_controls_are_centered_and_accessible(browser,width):
    page=setup(browser);page.set_viewport_size({'width':width,'height':900})
    nav=page.get_by_role('navigation',name='Páginas do acompanhamento de waves')
    assert nav.locator('button').all_text_contents()==['<','>']
    assert nav.locator('.restore-monitor-page').inner_text()=='1/2'
    box=nav.bounding_box();label=nav.locator('span').bounding_box()
    assert abs((box['x']+box['width']/2)-(label['x']+label['width']/2))<2
    assert page.get_by_role('button',name='Página anterior',exact=True).is_disabled()
    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
    page.close()


def test_global_queue_fetch_failure_does_not_erase_restore_rows(browser):
    page=setup(browser)
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{window.queuePanelReader=RaijinPanelReads.create({path:'/api/transfer-queue',
      target:'#transfer-queue',render:renderTransferQueue});
      window.queueRead=api;window.api=async()=>{throw new Error('network failed')};}''')
    before=page.locator('.restore-operation .queue-wave-link').all_text_contents()
    page.evaluate('async()=>{await queuePanelReader.load();await queuePanelReader.load()}')
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==before
    assert page.locator('[data-panel-read-error]').count()==1
    assert 'dados anteriores preservados' in page.get_by_role('status').inner_text()
    page.evaluate('''async()=>{
      window.api=async(path,options)=>path==='/api/transfer-queue'
        ? {project_id:null,waves:[],continuous_lane:{}} : queueRead(path,options);
      await queuePanelReader.load();
    }''')
    assert page.locator('[data-panel-read-error]').count()==0
    assert page.locator('.restore-operation .queue-wave-link').all_text_contents()==before
    page.close()


def test_read_started_before_dismissal_cannot_resurrect_completed_wave(browser):
    page=setup(browser)
    page.evaluate('deferRead=true;renderTransferQueue({project_id:null,waves:[],continuous_lane:{}})')
    page.wait_for_function('Boolean(window.finishRead)')
    page.evaluate('window.oldRead=finishRead;deferRead=false')
    page.get_by_role('button',name='Remover wave #110 somente desta lista',exact=True).click()
    page.wait_for_function("!document.querySelector('.restore-monitor-dismiss')")
    page.evaluate('oldRead()')
    assert '#110' not in page.locator('.restore-operation').inner_text()
    page.close()


def test_large_statistics_and_dismiss_button_do_not_overlap_adjacent_columns(browser):
    page=setup(browser)
    page.evaluate('''()=>{
      items[0]={...items[0],total_files:7654322,total_bytes:1.27*1024**5,
        restored_files:6543210,restored_bytes:900*1024**4,
        transferred_files:1234567,transferred_bytes:80*1024**4};
      renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
    }''')
    page.wait_for_function("document.querySelector('.restore-operation').textContent.includes('1,27 PB')")
    assert page.locator('.restore-operation .queue-metric-line>span').evaluate_all('''items=>items.every(item=>{
      const box=item.getBoundingClientRect(),cell=item.closest('td').getBoundingClientRect();
      return box.left>=cell.left && box.right<=cell.right;
    })''')
    page.close()
