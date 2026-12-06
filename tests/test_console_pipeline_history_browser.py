"""Real Chromium, production panel coordinator and history/actions component."""
import os
from pathlib import Path

import pytest

from test_console_panel_reads_browser import page, script

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


def install(page):
    page.evaluate('''() => {
      document.body.innerHTML='<section id="pipeline-history-card" class="hidden"><h3>Histórico</h3><div id="pipeline-history"></div></section>';
      window.escape=value=>String(value??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
      window.fmt=value=>String(value??0);window.bytes=value=>`${value} B`;
      window.duration=value=>`${value}s`;window.flightBoardDate=value=>value??'—';
      window.pipelineHistoryStatus=value=>`<span class="queue-state">${escape(value)}</span>`;
      window.showPipelineHistoryFlightBoard=id=>window.action=['flight',id];
      window.recoverImportPipeline=id=>window.action=['recover',id];
      window.releasePipelineRestoreValidation=(id,wave)=>window.action=['release',id,wave];
      window.run=(id,extra={})=>({id,status:'IN_PROGRESS',planner_version:'v5-import-list',
        completed_waves:2,waves:5,target_max_bytes:1024,target_transfer_seconds:3600,max_objects:100,
        restore_tier:'BULK',restore_days:3,scheduled_restores:true,transfer_strategy:'AS_OBJECTS_AVAILABLE',
        created_at:'2026-12-01',completed_at:null,...extra});
      window.value=[run(17)];window.api=async(path,options)=>{calls.push({path,signal:options.signal});return value};
    }''')
    script(page, 'console-panel-reads.js')
    script(page, 'console-pipeline-history.js')


def test_one_response_renders_counts_parameters_recovery_and_validation_actions(page):
    install(page)
    page.evaluate('''() => {
      value=[run(17,{recovered_from_run_id:6,restore_validation_wave_id:109,restore_validation_can_release:true}),
        run(6,{status:'HISTORICAL',successor_run_id:17}),run(20),
        run(21,{restore_validation_wave_id:111,restore_validation_can_release:false})];
      return raijinRefreshPipelineHistory();
    }''')
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('calls[0].path') == '/api/sources/64/pipeline-history?limit=20'
    assert page.locator('tbody tr').count() == 4
    first = page.locator('tbody tr').first
    assert '2 / 5' in first.inner_text() and '1024 B' in first.inner_text()
    assert '3600s' in first.inner_text() and '259200s' in first.inner_text()
    assert 'BULK' in first.inner_text() and 'Assim que disponível' in first.inner_text()
    assert first.locator('[data-pipeline-recovered-from]').inner_text() == 'Recuperação da execução #6'
    assert page.locator('[data-pipeline-successor]').inner_text() == 'Reassimilada na execução #17'
    assert first.locator('[data-pipeline-validation-run-id]').get_attribute('data-required-role') == 'OPERATOR'
    first.get_by_role('button', name='Liberar próximas waves').click()
    assert page.evaluate('action') == ['release',17,109]
    page.locator('[data-pipeline-recovery-run-id="20"]').click()
    assert page.evaluate('action') == ['recover',20]
    first.get_by_role('button', name='Ver bordo').click()
    assert page.evaluate('action') == ['flight',17]
    assert page.locator('[data-pipeline-validation-run-id="21"]').is_disabled()
    assert page.locator('[data-pipeline-run-id="6"] button').count() == 1
    assert page.evaluate('calls.length') == 1  # Decorations never refetch or invoke an action.


def test_concurrent_refreshes_share_one_request_and_equal_data_preserves_dom(page):
    install(page)
    page.evaluate('''() => {
      window.api=(path,options)=>{calls.push({path});return new Promise(resolve=>window.finish=()=>resolve(value))};
      window.reads=Promise.all(Array.from({length:30},()=>raijinRefreshPipelineHistory()));
    }''')
    assert page.evaluate('calls.length') == 1
    page.evaluate('async()=>{finish();await reads}')
    page.locator('tbody tr').evaluate("node=>node.dataset.sentinel='keep'")
    page.evaluate('''async()=>{const read=raijinRefreshPipelineHistory();finish();await read}''')
    assert page.evaluate('calls.length') == 2
    assert page.locator('tbody tr[data-sentinel="keep"]').count() == 1


@pytest.mark.parametrize('event,selection', [
    ('raijin:source-changed', "selectedSource='65'"),
    ('raijin:project-changed', "raijinSelectedProjectId='3'"),
])
def test_scope_change_cancels_old_read_and_never_paints_old_actions(page,event,selection):
    install(page)
    page.evaluate('''()=>{window.api=(path,options)=>{window.oldSignal=options.signal;
      return new Promise(resolve=>window.finishOld=()=>resolve([run(6)]))};
      window.oldRead=raijinRefreshPipelineHistory();}''')
    page.evaluate(f"()=>{{{selection};document.dispatchEvent(new Event('{event}'))}}")
    assert page.evaluate('oldSignal.aborted')
    assert page.locator('#pipeline-history-card').get_attribute('class') == 'hidden'
    page.evaluate('''async()=>{window.api=async()=>[run(20)];await raijinRefreshPipelineHistory();
      finishOld();await oldRead;}''')
    assert page.locator('tbody tr').get_attribute('data-pipeline-run-id') == '20'
    assert page.locator('[data-pipeline-recovery-run-id="6"]').count() == 0


def test_leave_and_return_to_same_source_rejects_previous_visit_response(page):
    install(page)
    page.evaluate('''()=>{window.api=()=>new Promise(resolve=>window.finishOld=()=>resolve([run(6)]));
      window.oldRead=raijinRefreshPipelineHistory();
      for(const source of ['65','64']){selectedSource=source;document.dispatchEvent(new Event('raijin:source-changed'))}}''')
    page.evaluate('''async()=>{window.api=async()=>[run(20)];await raijinRefreshPipelineHistory();
      finishOld();await oldRead;}''')
    assert page.locator('tbody tr').get_attribute('data-pipeline-run-id') == '20'


def test_failure_preserves_confirmed_table_and_recovery_needs_only_one_read(page):
    install(page)
    page.evaluate('raijinRefreshPipelineHistory()')
    page.evaluate('''async()=>{window.api=async()=>{calls.push({});throw Error('timeout')};
      await raijinRefreshPipelineHistory();await raijinRefreshPipelineHistory({background:true});}''')
    assert page.evaluate('calls.length') == 2  # Backoff prevents automatic hammering.
    assert page.locator('tbody tr').get_attribute('data-pipeline-run-id') == '17'
    assert page.locator('#pipeline-history-card').get_attribute('class') == ''
    assert 'dados anteriores preservados' in page.get_by_role('status').inner_text()
    page.evaluate('''async()=>{window.api=async()=>{calls.push({});return [run(20)]};await raijinRefreshPipelineHistory()}''')
    assert page.locator('[data-panel-read-error]').count() == 0
    assert page.locator('tbody tr').get_attribute('data-pipeline-run-id') == '20'
    assert page.evaluate('calls.length') == 3


def test_failed_initial_read_is_visible_without_refetch_and_empty_success_hides_card(page):
    install(page)
    page.evaluate('''async()=>{window.api=async()=>{calls.push({});throw Error('503 preparação')};await raijinRefreshPipelineHistory()}''')
    assert page.evaluate('calls.length') == 1
    assert page.locator('#pipeline-history-card').get_attribute('class') == ''
    assert '503 preparação' in page.get_by_role('status').inner_text()
    page.evaluate('''async()=>{window.api=async()=>[];await raijinRefreshPipelineHistory()}''')
    assert page.locator('#pipeline-history-card').get_attribute('class') == 'hidden'
    assert page.locator('tbody tr').count() == 0


@pytest.mark.parametrize('damage',['null','{}','[run(1),run(1)]','[run(-1)]','[{id:"17"}]'])
def test_invalid_history_response_does_not_replace_confirmed_table(page,damage):
    install(page)
    page.evaluate('raijinRefreshPipelineHistory()')
    page.evaluate(f'async()=>{{window.api=async()=>({damage});await raijinRefreshPipelineHistory()}}')
    assert page.locator('tbody tr').get_attribute('data-pipeline-run-id') == '17'
    assert 'incompatível' in page.get_by_role('status').inner_text()


def test_no_source_never_calls_api_and_scope_clear_discards_previous_table(page):
    install(page)
    page.evaluate('raijinRefreshPipelineHistory()')
    page.evaluate('''async()=>{selectedSource='';document.dispatchEvent(new Event('raijin:source-changed'));
      await raijinRefreshPipelineHistory()}''')
    assert page.evaluate('calls.length') == 1
    assert page.locator('#pipeline-history-card').get_attribute('class') == 'hidden'
    assert page.locator('tbody tr').count() == 0


def test_inline_entry_point_is_wired_to_single_component_not_old_decorators():
    html=Path('app/static/index.html').read_text()
    component=Path('app/static/console-pipeline-history.js').read_text()
    assert 'function loadPipelineHistory(){return window.raijinRefreshPipelineHistory?.()' in html
    assert '<script src="/static/console-pipeline-history.js"></script>' in html
    assert 'loadPipelineHistoryWithoutRecovery' not in html
    assert 'loadPipelineHistoryWithRecovery' not in html
    assert component.count('/pipeline-history?limit=20') == 1


def test_paged_history_keeps_confirmed_page_on_failed_navigation_and_shows_publication(page):
    install(page)
    page.evaluate('''()=>{
      window.api=async(path)=>{calls.push({path});const second=path.includes('after=');
        if(window.failPage)throw Error('503 consolidação em preparação');
        return {source_id:64,items:second?[run(1)]:Array.from({length:20},(_,index)=>run(30-index)),
          next_cursor:second?null:'cursor-a',has_more:!second,page_size:20,total_runs:21,
          read_model:{availability:'STALE',computed_at:'2026-12-06T12:00:00Z'}}};
      return raijinRefreshPipelineHistory();
    }''')
    assert page.locator('tbody tr').count()==20
    assert 'Histórico desatualizado' in page.locator('#pipeline-history').inner_text()
    assert page.get_by_role('button',name='Pipelines anteriores',exact=True).is_disabled()
    page.get_by_role('button',name='Próximos pipelines',exact=True).click()
    page.wait_for_function("document.querySelector('[data-pipeline-run-id]')?.dataset.pipelineRunId==='1'")
    assert 'Página 2' in page.locator('.pipeline-history-navigation').inner_text()
    assert page.evaluate('calls.at(-1).path')=='/api/sources/64/pipeline-history?limit=20&after=cursor-a'
    page.evaluate('failPage=true')
    page.get_by_role('button',name='Pipelines anteriores',exact=True).click()
    page.get_by_role('status').wait_for()
    assert page.locator('tbody tr').get_attribute('data-pipeline-run-id')=='1'
    assert 'Página 2' in page.locator('.pipeline-history-navigation').inner_text()
    page.evaluate('failPage=false')
    page.get_by_role('button',name='Pipelines anteriores',exact=True).click()
    page.wait_for_function("document.querySelectorAll('tbody tr').length===20")
    assert 'Página 1' in page.locator('.pipeline-history-navigation').inner_text()
    assert page.locator('[data-panel-read-error]').count()==0


def test_source_change_resets_page_cursor_before_reopening_history(page):
    install(page)
    page.evaluate('''()=>{window.api=async(path)=>{calls.push({path});return {
      source_id:Number(selectedSource),items:[run(17)],next_cursor:path.includes('after=')?null:'cursor-a',
      has_more:!path.includes('after='),page_size:20}};return raijinRefreshPipelineHistory()}''')
    page.get_by_role('button',name='Próximos pipelines',exact=True).click()
    page.wait_for_function("document.querySelector('.pipeline-history-navigation').textContent.includes('Página 2')")
    page.evaluate('''()=>{selectedSource='65';document.dispatchEvent(new Event('raijin:source-changed'));
      return raijinRefreshPipelineHistory()}''')
    assert page.evaluate('calls.at(-1).path')=='/api/sources/65/pipeline-history?limit=20'
    assert 'Página 1' in page.locator('.pipeline-history-navigation').inner_text()
