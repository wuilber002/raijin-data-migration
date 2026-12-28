"""Real Chromium, production panel coordinator and history/actions component."""
import json
import os
from pathlib import Path

import pytest

from test_console_panel_reads_browser import page, script

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


def install(page):
    catalogs = {locale: json.loads((Path(__file__).resolve().parents[1] /
                                   f'app/static/locales/{locale}.json').read_text())
                for locale in ('pt-BR', 'en-US')}
    page.evaluate("""catalogs => {
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\\w+)}}/g,(_,name)=>values[name]??'');
    }""", catalogs)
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
      window.value=[run(17)];window.api=async(path,options)=>{calls.push({path,signal:options.signal,managed:options.managedRead});return value};
    }''')
    script(page, 'console-panel-reads.js')
    script(page, 'console-pipeline-history.js')


def test_history_locale_switch_preserves_page_focus_and_tooltip_without_a_read(page):
    install(page)
    page.evaluate('''() => {
      const runWithValidation=run(17,{restore_validation_wave_id:7,restore_validation_can_release:true});
      api=async path=>{
        calls.push({path});
        const after=path.includes('&after=');
        return {source_id:64,items:[runWithValidation],next_cursor:after?null:'page-two',
          has_more:!after,page_size:20,read_model:{availability:'STALE',computed_at:'2026-12-10T02:30:00Z'}};
      };
      return raijinRefreshPipelineHistory();
    }''')
    page.locator('[data-pipeline-next]').click()
    page.wait_for_function('calls.length===2 && document.querySelector("[data-pipeline-next]").disabled')
    page.locator('[data-pipeline-previous]').focus()
    page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Page 2' in page.get_by_role('navigation', name='Pipeline history pages').inner_text()
    assert 'Outdated data; previous version retained.' in page.locator('#pipeline-history').inner_text()
    assert 'Persistent record' in page.locator('#pipeline-history p.hint').inner_text()
    assert page.locator('[data-pipeline-flight-board]').inner_text() == 'View board'
    assert page.locator('thead th').all_text_contents()[5:] == ['Strategy', 'Created', 'Completed', 'Actions']
    assert page.locator('[data-pipeline-validation-run-id]').get_attribute('data-help').startswith('After reviewing')
    assert page.get_by_role('button', name='Previous pipelines').evaluate('node=>node===document.activeElement')
    assert page.evaluate('calls.length') == 2
    page.evaluate("locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Página 2' in page.get_by_role('navigation', name='Páginas do histórico de pipelines').inner_text()
    assert page.locator('[data-pipeline-flight-board]').inner_text() == 'Ver bordo'
    assert page.locator('thead th').all_text_contents()[5:] == ['Estratégia', 'Criada', 'Concluída', 'Ações']
    assert page.evaluate('calls.length') == 2


def test_invalid_history_page_changes_language_without_a_new_read(page):
    install(page)
    page.evaluate("value={source_id:300,items:[]};raijinRefreshPipelineHistory()")
    note=page.locator('[data-panel-read-error]')
    assert page.evaluate("t('migrationPipelineHistory.invalidPage')") in note.inner_text()
    page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Invalid pipeline history page.' in note.inner_text()
    assert 'Information unavailable.' in note.inner_text()
    assert page.evaluate('calls.length') == 1


def test_history_publication_during_read_gets_one_fresh_page(page):
    install(page)
    script(page,'console-publication-refresh.js')
    page.evaluate('''()=>{
      window.api=(path,options)=>new Promise(resolve=>calls.push({path,resolve}));
      window.first=raijinRefreshPipelineHistory();
    }''')
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{
      window.notifications=Promise.all(Array.from({length:10},()=>RaijinPublicationRefresh.refresh(
        [{kind:'CONSOLE_PROJECTION_PUBLISHED',family:'pipeline-history',source_id:64,migration_project_id:2}],
        {view:'migrations',sourceId:64,projectId:2})));
    }''')
    assert page.evaluate('calls.length')==1
    page.evaluate('calls[0].resolve([run(17)])')
    page.wait_for_function('calls.length===2',timeout=2000)
    assert page.locator('#pipeline-history-card').get_attribute('aria-busy')=='true'
    assert '2 / 5' in page.locator('tbody tr').inner_text()
    page.evaluate('calls[1].resolve([run(17,{completed_waves:4})])')
    page.evaluate('notifications')
    assert '4 / 5' in page.locator('tbody tr').inner_text()
    assert page.evaluate('calls.length')==2
    assert page.locator('#pipeline-history-card').get_attribute('aria-busy')=='false'


def test_history_resume_restores_busy_navigation_until_read_finishes(page):
    install(page)
    page.evaluate('''() => {
      window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      value={source_id:64,items:[run(17)],next_cursor:'cursor-a',has_more:true,page_size:20};
      return raijinRefreshPipelineHistory();
    }''')
    page.evaluate('''() => {
      window.pending=[];window.api=(_path,options)=>new Promise(resolve=>pending.push({resolve,signal:options.signal}));
      window.oldRead=raijinRefreshPipelineHistory();
    }''')
    page.wait_for_function('pending.length===1')
    page.evaluate("""() => {hiddenState=true;document.dispatchEvent(new Event('visibilitychange'));
      hiddenState=false;document.dispatchEvent(new Event('visibilitychange'));} """)
    page.wait_for_function('pending.length===2')
    page.evaluate('oldRead')
    assert page.locator('#pipeline-history-card').get_attribute('aria-busy') == 'true'
    assert page.locator('[data-pipeline-next]').is_disabled()
    page.evaluate("pending[1].resolve({source_id:64,items:[run(17)],next_cursor:'cursor-a',has_more:true,page_size:20})")
    page.wait_for_function("document.querySelector('#pipeline-history-card').getAttribute('aria-busy')==='false'")
    assert not page.locator('[data-pipeline-next]').is_disabled()


def test_failed_history_recovers_automatically_without_blank_screen(page):
    install(page)
    page.evaluate('raijinRefreshPipelineHistory()')
    page.evaluate('''() => {
      window.failOnce=true;
      window.api=async(path,options)=>{calls.push({path});
        if(failOnce){failOnce=false;throw TypeError('Falha temporária')}
        return [run(17,{waves:9,completed_waves:7})]};
      return raijinRefreshPipelineHistory();
    }''')
    assert '2 / 5' in page.locator('tbody tr').inner_text()
    assert page.locator('[data-panel-read-error]').count()==1
    page.wait_for_function("document.querySelector('tbody tr')?.textContent.includes('7 / 9')",timeout=12000)
    assert page.locator('[data-panel-read-error]').count()==0


def test_first_history_failure_recovers_without_manual_refresh(page):
    install(page)
    page.evaluate('''() => {
      window.api=async(path)=>{calls.push({path});
        if(calls.length===1)throw TypeError('Falha temporária');return [run(17)]};
      return raijinRefreshPipelineHistory();
    }''')
    assert page.locator('[data-panel-read-error]').count()==1
    assert page.locator('#pipeline-history-card').get_attribute('class') == ''
    page.wait_for_function("calls.length===2 && document.querySelector('tbody tr')",timeout=12000)
    assert page.locator('[data-panel-read-error]').count()==0


@pytest.mark.parametrize('failure',['permission','invalid','projection'])
def test_permanent_history_failure_does_not_schedule_retry(page,failure):
    install(page)
    page.evaluate('''failure=>{
      const original=window.setTimeout;window.historyRetries=0;
      window.setTimeout=(fn,ms,...args)=>{if(ms===5050)historyRetries++;return original(fn,ms,...args)};
      window.api=async()=>{calls.push({});if(failure==='permission'){const e=Error('Acesso negado');e.status=403;throw e}
        if(failure==='projection')throw Object.assign(Error('Consolidador indisponível'),
          {status:503,code:'PROJECTION_PREPARATION_UNAVAILABLE'});
        return {source_id:64,items:'inválido'}};
      return raijinRefreshPipelineHistory();
    }''',failure)
    assert page.evaluate('historyRetries')==0
    assert page.evaluate('calls.length')==1
    assert 'Verifique o erro' in page.locator('#pipeline-history').inner_text()
    assert page.locator('[data-panel-read-error]').count()==1


def test_failure_backoff_is_scoped_to_source_and_cancelled_on_change(page):
    install(page)
    page.evaluate('''() => {
      const original=window.setTimeout,clear=window.clearTimeout,now=Date.now();
      window.testTime=now;Date.now=()=>testTime;window.retryTimers=new Map();let next=1000000;
      window.setTimeout=(fn,ms,...args)=>ms===5050||ms===10050?(retryTimers.set(++next,{fn,ms}),next):original(fn,ms,...args);
      window.clearTimeout=id=>retryTimers.has(id)?retryTimers.delete(id):clear(id);
      window.api=async(path)=>{calls.push({path});throw TypeError('Falha temporária')};
      return raijinRefreshPipelineHistory();
    }''')
    assert page.evaluate('[...retryTimers.values()].map(item=>item.ms)') == [5050]
    page.evaluate('''() => {testTime+=5050;const [id,item]=[...retryTimers.entries()][0];retryTimers.delete(id);item.fn()}''')
    page.wait_for_function('calls.length===2 && retryTimers.size===1')
    assert page.evaluate('[...retryTimers.values()].map(item=>item.ms)') == [10050]
    page.evaluate('''() => {selectedSource='65';document.dispatchEvent(new CustomEvent('raijin:source-changed'))}''')
    assert page.evaluate('retryTimers.size') == 0
    assert page.evaluate('calls.length') == 2


def test_failure_retry_waits_until_history_view_is_visible(page):
    install(page)
    page.evaluate('''() => {
      const view=document.createElement('div');view.id='view-migrations';view.classList.add('active');document.body.append(view);
      const original=window.setTimeout,clear=window.clearTimeout,now=Date.now();
      window.testTime=now;Date.now=()=>testTime;window.retryTimers=new Map();let next=1000000;
      window.setTimeout=(fn,ms,...args)=>ms===5050?(retryTimers.set(++next,{fn,ms}),next):original(fn,ms,...args);
      window.clearTimeout=id=>retryTimers.has(id)?retryTimers.delete(id):clear(id);
      window.api=async(path)=>{calls.push({path});if(calls.length===1)throw TypeError('temporária');return [run(17)]};
      return raijinRefreshPipelineHistory();
    }''')
    page.evaluate("""() => {
      document.querySelector('#view-migrations').classList.remove('active');
      document.dispatchEvent(new Event('raijin:view-changed'));
      testTime+=5050;const [id,item]=[...retryTimers.entries()][0];retryTimers.delete(id);item.fn()
    }""")
    assert page.evaluate('raijinRefreshPipelineHistory()') is False
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('retryTimers.size') == 1
    page.evaluate('''() => {document.querySelector('#view-migrations').classList.add('active');
      testTime+=5050;const [id,item]=[...retryTimers.entries()][0];retryTimers.delete(id);item.fn()}''')
    page.wait_for_function("calls.length===2 && document.querySelector('tbody tr')")
    assert page.evaluate('retryTimers.size') == 0


def test_one_response_renders_counts_parameters_recovery_and_validation_actions(page):
    install(page)
    page.evaluate('''() => {
      value=[run(17,{recovered_from_run_id:6,restore_validation_wave_id:109,restore_validation_can_release:true}),
        run(6,{status:'HISTORICAL',successor_run_id:17}),run(20),
        run(21,{restore_validation_wave_id:111,restore_validation_can_release:false})];
      return raijinRefreshPipelineHistory();
    }''')
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('calls[0].path') == '/api/sources/64/pipeline-history?limit=20&operational=true'
    assert page.evaluate('calls[0].managed') is True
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
    page.evaluate('''()=>{window.read=raijinRefreshPipelineHistory()}''')
    page.wait_for_function('calls.length===2')
    page.evaluate('''async()=>{finish();await read}''')
    assert page.evaluate('calls.length') == 2
    assert page.locator('tbody tr[data-sentinel="keep"]').count() == 1


def test_partial_history_shows_unknown_counts_and_preserves_actions(page):
    install(page)
    page.evaluate('''() => {
      value={source_id:64,items:[run(17,{waves:null,completed_waves:null})],
        next_cursor:null,has_more:false,page_size:20,partial:true};
      return raijinRefreshPipelineHistory();
    }''')
    assert 'Dados parciais' in page.locator('#pipeline-history').inner_text()
    assert '— / —' in page.locator('tbody tr').inner_text()
    page.get_by_role('button',name='Ver bordo').click()
    assert page.evaluate('action') == ['flight',17]


def test_partial_refresh_retains_last_complete_counts_only_in_same_context(page):
    install(page)
    page.evaluate('raijinRefreshPipelineHistory()')
    assert '2 / 5' in page.locator('tbody tr').inner_text()
    page.evaluate('''() => {
      value={source_id:64,items:[run(17,{waves:null,completed_waves:null})],
        next_cursor:null,has_more:false,page_size:20,partial:true};
      return raijinRefreshPipelineHistory();
    }''')
    assert '2 / 5' in page.locator('tbody tr').inner_text()
    assert 'podem estar desatualizadas' in page.locator('#pipeline-history').inner_text()
    page.evaluate('''() => {
      selectedSource='65';document.dispatchEvent(new CustomEvent('raijin:source-changed'));
      value={...value,source_id:65};return raijinRefreshPipelineHistory();
    }''')
    assert '— / —' in page.locator('tbody tr').inner_text()
    assert '2 / 5' not in page.locator('tbody tr').inner_text()


def test_retained_history_dates_each_run_and_drops_missing_rows(page):
    install(page)
    page.evaluate("""async()=>{
      window.tick=1000000000000;Date.now=()=>tick;
      window.refreshRows=items=>{
        value={source_id:64,items,next_cursor:null,has_more:false,page_size:20,partial:true};
        return raijinRefreshPipelineHistory();
      };
      window.missing=id=>run(id,{waves:null,completed_waves:null});
      await refreshRows([run(17),run(18),run(19)]);
      window.row=document.querySelector('tbody tr');
      tick+=1000;await refreshRows(value.items);
    }""")
    assert page.evaluate("row===document.querySelector('tbody tr')")
    page.evaluate("tick+=1000;refreshRows([missing(17),run(18,{waves:0,completed_waves:0})])")
    assert page.locator('[data-pipeline-counts-observed]').count()==1
    page.evaluate("tick+=1000;refreshRows([missing(17),missing(18),missing(19)])")
    stamps=page.locator('[data-pipeline-counts-observed]')
    assert stamps.evaluate_all('nodes=>nodes.map(n=>Date.parse(n.dataset.pipelineCountsObserved))')==[
        1000000001000,1000000002000]
    assert 'Última leitura' in stamps.first.inner_text()
    assert '0 / 0' in page.locator('tbody tr').nth(1).inner_text()
    assert '— / —' in page.locator('tbody tr').nth(2).inner_text()
    assert page.evaluate('calls.length')==4


def test_partial_retry_belongs_to_the_page_and_coverage_reason(page):
    install(page)
    page.evaluate("""async()=>{
      const later=setTimeout,clear=clearTimeout;
      window.retries=new Map();let id=100000;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(retries.set(++id,{fn,ms}),id):later(fn,ms,...args);
      window.clearTimeout=id=>retries.delete(id)||clear(id);
      value={source_id:64,items:[run(17)],next_cursor:'second',has_more:true,page_size:20,
        partial:true,partial_reason:'NOT_PROMOTED'};
      await raijinRefreshPipelineHistory();
    }""")
    delays='[...retries.values()].map(t=>t.ms)'
    assert page.evaluate(delays)==[300000]
    page.evaluate("value={...value,partial_reason:'PREPARING'}")
    page.evaluate("raijinRefreshPipelineHistory()")
    assert page.evaluate(delays)==[60000]
    page.evaluate("""()=>{
      const [id,t]=[...retries][0];retries.delete(id);t.fn();
    }""")
    page.wait_for_function("calls.length===3 && [...retries.values()].some(t=>t.ms===120000)")
    page.evaluate("value={...value,items:[run(18)],next_cursor:null,has_more:false}")
    page.locator('[data-pipeline-next]').click()
    page.wait_for_function("document.querySelector('[data-pipeline-run-id=\"18\"]')!==null")
    assert page.evaluate(delays)==[60000]
    assert page.evaluate('calls.length')==4


def test_partial_page_never_borrows_counts_from_another_cursor(page):
    install(page)
    page.evaluate("""async()=>{
      value={source_id:64,items:[run(17)],next_cursor:'second',has_more:true,page_size:20};
      await raijinRefreshPipelineHistory();
      value={...value,items:[run(17,{waves:null,completed_waves:null})],
        next_cursor:null,has_more:false,partial:true};
    }""")
    page.locator('[data-pipeline-next]').click()
    page.wait_for_function("document.querySelector('.pipeline-history-navigation').textContent.includes('Página 2')")
    assert '— / —' in page.locator('tbody tr').inner_text()
    assert page.locator('[data-pipeline-counts-observed]').count()==0
    assert page.evaluate('calls.length')==2


def test_partial_current_wave_counts_take_priority_over_old_complete_counts(page):
    install(page)
    page.evaluate('raijinRefreshPipelineHistory()')
    page.evaluate('''() => {
      value={source_id:64,items:[run(17,{waves:8,completed_waves:4})],
        next_cursor:null,has_more:false,page_size:20,partial:true,
        partial_reason:'NOT_PROMOTED',partial_counts:'CURRENT'};
      return raijinRefreshPipelineHistory();
    }''')
    assert '4 / 8' in page.locator('tbody tr').inner_text()
    assert '2 / 5' not in page.locator('tbody tr').inner_text()
    assert 'Contagens de waves obtidas na consulta atual' in page.locator('#pipeline-history').inner_text()
    page.evaluate('''() => {
      value={...value,items:[run(17,{waves:null,completed_waves:null})],partial_counts:'UNAVAILABLE'};
      return raijinRefreshPipelineHistory();
    }''')
    assert '4 / 8' in page.locator('tbody tr').inner_text()
    assert 'podem estar desatualizadas' in page.locator('#pipeline-history').inner_text()


def test_partial_history_retries_light_read_and_stops_when_publication_is_available(page):
    install(page)
    page.evaluate('''() => {
      const original=window.setTimeout, clear=window.clearTimeout;
      window.retryTimers=new Map();let next=1000000;
      window.setTimeout=(fn,ms,...args)=>ms>=60000?(retryTimers.set(++next,{fn,ms}),next):original(fn,ms,...args);
      window.clearTimeout=id=>retryTimers.has(id)?retryTimers.delete(id):clear(id);
      value={source_id:64,items:[run(17,{waves:null,completed_waves:null})],
        next_cursor:null,has_more:false,page_size:20,partial:true};
      return raijinRefreshPipelineHistory();
    }''')
    assert page.evaluate('[...retryTimers.values()].map(item=>item.ms)') == [60000]
    assert page.evaluate('calls.length') == 1
    page.evaluate('''() => {
      value={source_id:64,items:[run(17)],next_cursor:null,has_more:false,page_size:20};
      const [id,item]=[...retryTimers.entries()][0];retryTimers.delete(id);item.fn();
    }''')
    page.wait_for_function('calls.length===2 && document.querySelector("tbody tr")?.textContent.includes("2 / 5")')
    assert 'Dados parciais' not in page.locator('#pipeline-history').inner_text()
    assert page.evaluate('retryTimers.size') == 0


def test_busy_managed_history_keeps_last_page_and_applies_later_response(page):
    install(page)
    page.evaluate('raijinRefreshPipelineHistory()')
    assert '2 / 5' in page.locator('tbody tr').inner_text()
    page.evaluate('''() => {
      calls.length=0;const original=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000&&ms<6000?(window.resumeAdmission=fn,999999):original(fn,ms,...args);
      window.api=async(path,options)=>{calls.push({path,managed:options.managedRead});
        return calls.length===1?{raijin_async_read:{state:'WAITING',retry_after_seconds:5}}:[run(17,{waves:9,completed_waves:7})]};
      window.first=raijinRefreshPipelineHistory();window.second=raijinRefreshPipelineHistory();
    }''')
    page.wait_for_function('typeof resumeAdmission === "function"')
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('calls[0].managed') is True
    assert '2 / 5' in page.locator('tbody tr').inner_text()
    assert page.locator('[data-panel-read-error]').count() == 0
    page.evaluate('resumeAdmission()')
    page.wait_for_function("document.querySelector('tbody tr')?.textContent.includes('7 / 9')")
    assert page.evaluate('calls.length') == 2
    assert page.locator('[data-panel-read-error]').count() == 0


def test_history_rejects_counts_claimed_as_unavailable(page):
    install(page)
    page.evaluate('raijinRefreshPipelineHistory()')
    assert '2 / 5' in page.locator('tbody tr').inner_text()
    page.evaluate('''() => {
      value={source_id:64,items:[run(17,{waves:88,completed_waves:77})],next_cursor:null,
        has_more:false,page_size:20,partial:true,partial_counts:'UNAVAILABLE'};
      return raijinRefreshPipelineHistory();
    }''')
    assert '2 / 5' in page.locator('tbody tr').inner_text()
    assert '77 / 88' not in page.locator('tbody tr').inner_text()
    assert 'Contagens de histórico incompatíveis' in page.locator('[data-panel-read-error]').inner_text()


@pytest.mark.parametrize('failure,delays', [('timeout', []), ('invalid', []), ('transient', [5050])])
@pytest.mark.parametrize('trigger', ['manual', 'timer'])
def test_partial_history_replaces_retry_policy_on_failure(page, failure, delays, trigger):
    install(page)
    page.evaluate("""async failure=>{
      const later=window.setTimeout,clear=window.clearTimeout;
      let id=100000;window.retries=new Map();
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(retries.set(++id,{fn,ms}),id):later(fn,ms,...args);
      window.clearTimeout=id=>retries.delete(id)||clear(id);
      value={source_id:64,items:[run(17)],next_cursor:null,has_more:false,page_size:20,
        partial:true,partial_counts:'CURRENT'};
      await raijinRefreshPipelineHistory();
      window.api=async()=>{calls.push({});throw Object.assign(Error('failure'),{status:503},
        failure==='timeout'?{code:'DATABASE_READ_TIMEOUT',retryable:false}:
        failure==='invalid'?{code:'PROJECTION_PREPARATION_UNAVAILABLE'}:{})};
    }""", failure)
    assert page.evaluate('[...retries.values()].map(t=>t.ms)') == [60000]
    if trigger == 'timer':
        page.evaluate("()=>{const [id,t]=[...retries][0];retries.delete(id);t.fn()}")
    else:
        page.evaluate('raijinRefreshPipelineHistory()')
    page.wait_for_function("document.querySelector('[data-panel-read-error]')!==null")
    assert page.evaluate('[...retries.values()].map(t=>t.ms)') == delays
    assert '2 / 5' in page.locator('tbody tr').inner_text()
    assert page.evaluate('calls.length') == 2


def test_partial_history_cancels_retry_when_source_changes(page):
    install(page)
    page.evaluate('''() => {
      const original=window.setTimeout, clear=window.clearTimeout;
      window.retryTimers=new Map();let next=1000000;
      window.setTimeout=(fn,ms,...args)=>ms>=60000?(retryTimers.set(++next,{fn,ms}),next):original(fn,ms,...args);
      window.clearTimeout=id=>retryTimers.has(id)?retryTimers.delete(id):clear(id);
      value={source_id:64,items:[run(17,{waves:null,completed_waves:null})],
        next_cursor:null,has_more:false,page_size:20,partial:true};
      return raijinRefreshPipelineHistory();
    }''')
    assert page.evaluate('retryTimers.size') == 1
    page.evaluate("selectedSource='65';document.dispatchEvent(new Event('raijin:source-changed'))")
    assert page.evaluate('retryTimers.size') == 0
    assert page.evaluate('calls.length') == 1


def test_partial_retry_backs_off_and_does_not_poll_an_inactive_view(page):
    install(page)
    page.evaluate('''() => {
      const original=window.setTimeout, clear=window.clearTimeout;
      window.retryTimers=new Map();let next=1000000;
      window.setTimeout=(fn,ms,...args)=>ms>=60000?(retryTimers.set(++next,{fn,ms}),next):original(fn,ms,...args);
      window.clearTimeout=id=>retryTimers.has(id)?retryTimers.delete(id):clear(id);
      value={source_id:64,items:[run(17,{waves:null,completed_waves:null})],
        next_cursor:null,has_more:false,page_size:20,partial:true};
      return raijinRefreshPipelineHistory();
    }''')
    page.evaluate('''() => {const [id,item]=[...retryTimers.entries()][0];retryTimers.delete(id);item.fn()}''')
    page.wait_for_function('calls.length===2 && [...retryTimers.values()].some(item=>item.ms===120000)')
    page.evaluate('''() => {
      const view=document.createElement('div');view.id='view-migrations';document.body.append(view);
      const [id,item]=[...retryTimers.entries()][0];retryTimers.delete(id);item.fn();
    }''')
    assert page.evaluate('calls.length') == 2
    assert page.evaluate('[...retryTimers.values()].map(item=>item.ms)') == [120000]


def test_unpromoted_history_shows_unverified_coverage_and_rechecks_infrequently(page):
    install(page)
    page.evaluate('''() => {
      const original=window.setTimeout, clear=window.clearTimeout;
      window.retryTimers=new Map();let next=1000000;
      window.setTimeout=(fn,ms,...args)=>ms>=60000?(retryTimers.set(++next,{fn,ms}),next):original(fn,ms,...args);
      window.clearTimeout=id=>retryTimers.has(id)?retryTimers.delete(id):clear(id);
      value={source_id:64,items:[run(17,{waves:null,completed_waves:null})],
        next_cursor:null,has_more:false,page_size:20,partial:true,partial_reason:'NOT_PROMOTED'};
      return raijinRefreshPipelineHistory();
    }''')
    assert 'sem cobertura consolidada validada' in page.locator('#pipeline-history').inner_text()
    assert '— / —' in page.locator('tbody tr').inner_text()
    assert page.evaluate('[...retryTimers.values()].map(item=>item.ms)') == [300000]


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
      window.oldRead=raijinRefreshPipelineHistory()}''')
    page.wait_for_function('typeof finishOld === "function"')
    page.evaluate('''()=>{for(const source of ['65','64']){selectedSource=source;document.dispatchEvent(new Event('raijin:source-changed'))}}''')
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


@pytest.mark.parametrize('damage',['null','{}','[run(1),run(1)]','[run(-1)]','[{id:"17"}]',
    '[run(19,{waves:null})]','[run(19,{completed_waves:6})]','[run(19,{waves:null,completed_waves:null})]'])
def test_invalid_history_response_does_not_replace_confirmed_table(page,damage):
    install(page)
    page.evaluate('raijinRefreshPipelineHistory()')
    page.evaluate(f'async()=>{{window.api=async()=>({damage});await raijinRefreshPipelineHistory()}}')
    assert page.locator('tbody tr').get_attribute('data-pipeline-run-id') == '17'
    status = page.get_by_role('status').inner_text()
    assert 'dados anteriores preservados' in status
    if 'waves' in damage:
        assert 'Contagens de histórico incompatíveis.' in status
    else:
        assert 'incompatível' in status


@pytest.mark.parametrize('cursor,more', [('',False), ('   ',True), ('second',True), ('third',True)])
def test_history_rejects_empty_and_cyclic_cursors_without_losing_position(page,cursor,more):
    install(page)
    page.evaluate("""()=>{
      value={source_id:64,items:[run(17)],page_size:20,next_cursor:'second',has_more:true};
      return raijinRefreshPipelineHistory();
    }""")
    page.evaluate("value={...value,items:[run(16)],next_cursor:'third'}")
    page.locator('[data-pipeline-next]').click()
    page.wait_for_function("document.querySelector('tbody tr').dataset.pipelineRunId==='16'")
    page.evaluate("([next,more])=>{value={...value,items:[run(15)],next_cursor:next,has_more:more}}",
                  [cursor,more])
    page.locator('[data-pipeline-next]').click()
    page.wait_for_function("document.querySelector('#pipeline-history-card').getAttribute('aria-busy')==='false'")
    assert page.locator('tbody tr').get_attribute('data-pipeline-run-id') == '16'
    assert 'Página 2' in page.locator('.pipeline-history-navigation').inner_text()
    assert 'incompatível' in page.get_by_role('status').inner_text()
    page.evaluate("value={...value,next_cursor:null,has_more:false}")
    page.locator('[data-pipeline-next]').click()
    page.wait_for_function("document.querySelector('tbody tr').dataset.pipelineRunId==='15'")
    assert page.evaluate('calls.at(-1).path').endswith('&after=third')
    assert page.locator('[data-pipeline-next]').is_disabled()


def test_history_render_error_keeps_confirmed_cursor_and_actions(page):
    install(page)
    page.evaluate("""()=>{
      value={source_id:64,items:[run(17)],page_size:20,next_cursor:'second',has_more:true};
      return raijinRefreshPipelineHistory();
    }""")
    page.evaluate("""()=>{
      window.savedBytes=bytes;window.bytes=()=>{throw Error('broken format')};
      window.savedPage=value;value={...value,items:[run(19)],next_cursor:null,has_more:false};
    }""")
    page.locator('[data-pipeline-next]').click()
    page.get_by_role('status').wait_for()
    assert page.locator('[data-pipeline-next]').is_enabled()
    page.locator('[data-pipeline-flight-board]').click()
    assert page.evaluate('action') == ['flight',17]
    page.evaluate('()=>{bytes=savedBytes;value=savedPage;return raijinRefreshPipelineHistory()}')
    assert 'after=' not in page.evaluate('calls.at(-1).path')
    assert 'Página 1' in page.locator('.pipeline-history-navigation').inner_text()


@pytest.mark.parametrize('attribute',['flight-board','recovery-run-id'])
def test_history_refresh_preserves_focus_on_matching_run(page, attribute):
    install(page)
    page.evaluate('()=>{value=[run(17),run(18)];return raijinRefreshPipelineHistory()}')
    control=page.locator(f'[data-pipeline-{attribute}="18"]')
    control.focus()
    page.evaluate('()=>{value=[run(18),run(17)];return raijinRefreshPipelineHistory()}')
    assert control.evaluate('node=>node===document.activeElement')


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


@pytest.mark.parametrize('result',['unchanged','changed','failed','moved'])
def test_background_history_keeps_pagination_focus_without_allowing_navigation(page,result):
    install(page)
    page.evaluate("""()=>{
      value={source_id:64,items:[run(17)],next_cursor:'cursor-a',has_more:true,page_size:20};
      return raijinRefreshPipelineHistory();
    }""")
    button=page.locator('[data-pipeline-next]')
    button.focus()
    page.evaluate("""()=>{
      window.api=path=>new Promise((resolve,reject)=>calls.push({path,resolve,reject}));
      window.refresh=raijinRefreshPipelineHistory({background:true});
    }""")
    page.wait_for_function('calls.length===2')
    assert button.is_disabled()
    assert button.evaluate('node=>document.activeElement===node')
    page.keyboard.press('Enter')
    assert page.evaluate('calls.length')==2
    if result=='moved':
        page.locator('[data-pipeline-flight-board]').focus()
    page.evaluate("""result=>{
      if(result==='failed')calls[1].reject(Error('failed'));
      else calls[1].resolve(result==='unchanged'?value:{...value,items:[run(17,{waves:8})]});
      return refresh;
    }""",result)
    assert button.is_enabled()
    focused=page.locator('[data-pipeline-flight-board]') if result=='moved' else button
    assert focused.evaluate('node=>document.activeElement===node')
    assert page.evaluate('calls.length')==2
    assert 'Página 1' in page.locator('.pipeline-history-navigation').inner_text()


def test_paged_history_keeps_confirmed_page_on_failed_navigation_and_shows_publication(page):
    install(page)
    page.evaluate('''()=>{
      window.api=async(path)=>{calls.push({path});const second=path.includes('after=');
        if(window.failPage)throw Error('503 consolidação em preparação');
        return {source_id:64,items:second?[run(1)]:Array.from({length:20},(_,index)=>run(30-index)),
          next_cursor:second?null:'cursor-a',has_more:!second,page_size:20,total_runs:21,
          read_model:{availability:'STALE',computed_at:'2026-12-06T12:00:00Z',
            reason_codes:[second?'PANEL_BUILD_ERROR':'PIPELINE_INPUT_PENDING']}}};
      return raijinRefreshPipelineHistory();
    }''')
    assert page.locator('tbody tr').count()==20
    assert 'Dados desatualizados' in page.locator('#pipeline-history').inner_text()
    assert 'Falha na atualização' not in page.locator('#pipeline-history').inner_text()
    assert page.get_by_role('button',name='Pipelines anteriores',exact=True).is_disabled()
    page.get_by_role('button',name='Próximos pipelines',exact=True).click()
    page.wait_for_function("document.querySelector('[data-pipeline-run-id]')?.dataset.pipelineRunId==='1'")
    assert 'Página 2' in page.locator('.pipeline-history-navigation').inner_text()
    assert page.evaluate('calls.at(-1).path')=='/api/sources/64/pipeline-history?limit=20&operational=true&after=cursor-a'
    assert 'Falha na atualização' in page.locator('#pipeline-history').inner_text()
    page.evaluate('failPage=true')
    page.get_by_role('button',name='Pipelines anteriores',exact=True).click()
    page.locator('[data-panel-read-error]').wait_for()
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
    assert page.evaluate('calls.at(-1).path')=='/api/sources/65/pipeline-history?limit=20&operational=true'
    assert 'Página 1' in page.locator('.pipeline-history-navigation').inner_text()
