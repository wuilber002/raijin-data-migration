"""Real coordinator/Chromium: one scoped evidence response, no provider I/O."""
import os
from pathlib import Path

import pytest
from test_console_panel_reads_browser import page,script

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')
INDICATORS=('failed_tasks','retrying_tasks','repeated_failures','restore_expiry','restore_deadlines',
    'multipart_checkpoints','stalled_transfers','failures_24h','disk_space')


def install(page):
    shell=Path('app/static/index.html').read_text()
    start=shell.index('const observabilityTitles=');end=shell.index('const renderObservabilityWithClickableHints=',start)
    page.evaluate('''()=>{
      document.body.innerHTML='<button id="opener">Abrir</button><div id="observability-details" class="hidden"></div>';
      window.escape=value=>String(value??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
      window.fmt=String;window.bytes=value=>`${value} B`;window.report=id=>window.reported=id;
      window.rows=[{occurred_at:'2026-12-06T10:00:00Z',source:'source',wave:'wave',
        type:'TRANSFER_CONTINUOUS',state:'FAILED',message:'evidence <img src=x onerror=alert(1)>',
        task_id:17,attempts:2,failure_count:4}];
      window.api=async(path,options)=>{
        calls.push({path,signal:options.signal,method:options.method});
        if(path.startsWith('/api/task-details/'))return {id:Number(path.split('/').at(-1)),wave_id:109,
          source_name:'source',wave_name:'wave',kind:'TRANSFER_CONTINUOUS',state:'FAILED',attempts:2,failure_count:4,
          error:'task evidence',worker_id:'worker',created_at:'2026-12-06T10:00:00Z'};
        return {indicator:path.split('/').at(-1),generated_at:'2026-12-06T10:00:00Z',rows:[...rows],truncated:false};
      };
    }''')
    page.add_style_tag(content='.hidden{display:none}')
    page.add_script_tag(content=shell[start:end])
    script(page,'console-panel-reads.js');script(page,'console-observability-details.js')


@pytest.mark.parametrize('indicator',INDICATORS)
def test_each_indicator_uses_one_response_preserving_all_columns_and_task_links(page,indicator):
    install(page)
    page.evaluate('indicator=>showObservabilityDetails(indicator)',indicator)
    assert page.evaluate('calls.length')==1
    assert page.evaluate('calls[0].path')==f'/api/observability/details/{indicator}'
    assert page.locator('thead th').all_text_contents()==['Momento','Source','Wave','Tipo','Situação atual','Evidência']
    assert 'evidence <img' in page.locator('tbody').inner_text()
    assert page.locator('tbody img').count()==0
    assert page.locator('[data-task-id]').count()==int(indicator in INDICATORS[:3])
    assert not page.evaluate('calls.some(call=>call.method)')


def test_task_links_are_bound_to_the_same_row_without_a_second_read(page):
    install(page)
    page.evaluate('''()=>{rows=[...rows,{...rows[0],task_id:19,source:'another',attempts:7}];
      return showObservabilityDetails('repeated_failures')}''')
    assert page.evaluate('calls.length')==1
    page.locator('[data-task-id="19"]').click()
    page.wait_for_function("document.querySelector('#observability-details-title').textContent==='Tarefa #19'")
    page.get_by_role('button',name='Abrir relatório da wave',exact=True).click()
    assert page.evaluate('reported')==109
    assert page.evaluate('calls.map(item=>item.path)')==['/api/observability/details/repeated_failures','/api/task-details/19']
    page.get_by_role('button',name='Voltar',exact=True).click()
    page.wait_for_function("Boolean(document.querySelector('[data-task-id=\"17\"]'))")
    assert '4 falha(s)' in page.locator('[data-task-id="17"]').inner_text()


def test_fast_indicator_change_aborts_and_rejects_old_rows_and_links(page):
    install(page)
    page.evaluate('''()=>{window.api=(path,options)=>{calls.push(path);window.signal=options.signal;
      return new Promise(resolve=>window.finishOld=()=>resolve({indicator:'failed_tasks',rows,truncated:false}))};
      window.oldRead=showObservabilityDetails('failed_tasks')}''')
    page.evaluate('''async()=>{const oldSignal=signal;window.api=async()=>({indicator:'disk_space',rows:[{type:'DISK_SPACE',message:'disk',free_bytes:5,total_bytes:10}],truncated:false});
      await showObservabilityDetails('disk_space');window.aborted=oldSignal.aborted;finishOld();await oldRead}''')
    assert page.evaluate('aborted')
    assert 'disk' in page.locator('tbody').inner_text()
    assert page.locator('[data-task-id]').count()==0
    assert 'Tarefas com falha' not in page.locator('#observability-details').inner_text()


def test_close_and_reopen_same_indicator_rejects_prior_visit_and_restores_focus(page):
    install(page)
    page.focus('#opener')
    page.evaluate('''()=>{window.api=(_path,options)=>{window.signal=options.signal;
      return new Promise(resolve=>window.finishOld=()=>resolve({indicator:'failed_tasks',rows,truncated:false}))};
      window.oldRead=showObservabilityDetails('failed_tasks')}''')
    page.get_by_role('button',name='Fechar',exact=True).click()
    assert page.evaluate('signal.aborted')
    assert page.locator('#opener:focus').count()==1
    page.evaluate('''async()=>{window.api=async()=>({indicator:'failed_tasks',rows:[{...rows[0],task_id:99,message:'new visit'}],truncated:false});
      await showObservabilityDetails('failed_tasks');finishOld();await oldRead}''')
    assert page.locator('[data-task-id="99"]').count()==1
    assert page.locator('[data-task-id="17"]').count()==0


def test_refresh_failure_keeps_confirmed_evidence_and_global_project_change_does_not_refetch(page):
    install(page)
    page.evaluate("showObservabilityDetails('failed_tasks')")
    page.evaluate('''async()=>{window.api=async()=>{calls.push({});throw Error('503 preparing')};
      await showObservabilityDetails('failed_tasks');raijinSelectedProjectId='3';
      document.dispatchEvent(new Event('raijin:project-changed'))}''')
    assert page.locator('[data-task-id="17"]').count()==1
    assert '503 preparing' in page.get_by_role('status').inner_text()
    assert page.evaluate('calls.length')==2
    page.get_by_role('button',name='Fechar',exact=True).click()
    assert not page.locator('#observability-details').inner_text()


@pytest.mark.parametrize('damage',['null','{}','{indicator:"disk_space",rows:[],truncated:false}',
    '{indicator:"failed_tasks",rows:{},truncated:false}','{indicator:"failed_tasks",rows:[null],truncated:false}'])
def test_invalid_response_does_not_replace_confirmed_table(page,damage):
    install(page);page.evaluate("showObservabilityDetails('failed_tasks')")
    page.evaluate(f'''async()=>{{window.api=async()=>({damage});await showObservabilityDetails('failed_tasks')}}''')
    assert page.locator('[data-task-id="17"]').count()==1
    assert 'incompatível' in page.get_by_role('status').inner_text()


def test_task_failure_keeps_back_close_controls_and_task_response_cannot_reopen_closed_panel(page):
    install(page);page.evaluate("showObservabilityDetails('failed_tasks')")
    page.evaluate('''async()=>{window.api=async()=>{throw Error('task unavailable')};await openTaskEvidence(17,'failed_tasks')}''')
    assert page.get_by_role('button',name='Voltar',exact=True).count()==1
    assert 'task unavailable' in page.get_by_role('status').inner_text()
    page.evaluate('''()=>{window.api=()=>new Promise(resolve=>window.finishTask=()=>resolve({id:19,wave_id:109}));
      window.pendingTask=openTaskEvidence(19,'failed_tasks')}''')
    page.get_by_role('button',name='Fechar',exact=True).click()
    page.evaluate('finishTask();pendingTask')
    assert page.locator('#observability-details').get_attribute('class')=='hidden'
    assert not page.locator('#observability-details').inner_text()


def test_disk_object_recovery_truncation_and_publication_fields_are_preserved(page):
    install(page)
    page.evaluate('''()=>{window.api=async()=>({indicator:'failures_24h',truncated:true,
      rows:[{message:'event',status:'RECOVERED',recovered_at:'2026-12-06T10:00:00Z'},
        {message:'object',progress_bytes:5,size_bytes:10},{message:'disk',free_bytes:20,total_bytes:30}],
      read_model:{availability:'STALE',computed_at:'2026-12-06T10:00:00Z'}});
      return showObservabilityDetails('failures_24h')}''')
    content=page.locator('#observability-details').inner_text()
    assert all(value in content for value in ('RECOVERED','5 B / 10 B','20 B livres de 30 B',
        'Exibindo as 3 evidências','Evidências desatualizadas'))


def test_unknown_indicator_and_invalid_task_never_issue_a_read(page):
    install(page)
    page.evaluate("showObservabilityDetails('__proto__');openTaskEvidence(-1,'failed_tasks')")
    assert page.evaluate('calls')==[]


def test_initial_failure_is_not_left_loading_and_retry_uses_one_explicit_read(page):
    install(page)
    page.evaluate('''async()=>{window.api=async()=>{calls.push({});throw Error('503 preparing')};
      await showObservabilityDetails('failed_tasks')}''')
    assert 'indisponíveis no momento' in page.locator('#observability-details-body').inner_text()
    assert 'Carregando' not in page.locator('#observability-details-body').inner_text()
    assert page.locator('#observability-details').get_attribute('aria-busy')=='false'
    page.evaluate('''()=>{window.api=async()=>{calls.push({});return {
      indicator:'failed_tasks',rows,truncated:false}}}''')
    page.get_by_role('button',name='Atualizar',exact=True).click()
    page.wait_for_function("Boolean(document.querySelector('[data-task-id=\"17\"]'))")
    assert page.evaluate('calls.length')==2
    assert page.locator('[data-panel-read-error]').count()==0


def test_concurrent_same_indicator_intents_coalesce_and_noop_response_preserves_table_focus(page):
    install(page)
    page.evaluate('''()=>{window.api=(_path,options)=>{calls.push({});window.signal=options.signal;
      return new Promise(resolve=>window.finish=()=>resolve({indicator:'failed_tasks',rows,truncated:false}))};
      window.first=showObservabilityDetails('failed_tasks');window.second=showObservabilityDetails('failed_tasks')}''')
    assert page.evaluate('calls.length')==1
    assert page.get_by_role('button',name='Atualizar',exact=True).is_disabled()
    page.evaluate('finish();Promise.all([first,second])')
    page.locator('[data-task-id="17"]').focus()
    page.locator('[data-task-id="17"]').evaluate("node=>node.dataset.keep='yes'")
    page.evaluate('''async()=>{window.api=async()=>({indicator:'failed_tasks',rows,truncated:false,generated_at:'new request clock'});
      await showObservabilityDetails('failed_tasks')}''')
    assert page.locator('[data-task-id="17"][data-keep="yes"]:focus').count()==1


def test_incomplete_task_metadata_is_not_shown_as_zero_attempts_or_a_working_report_action(page):
    install(page)
    page.evaluate('''async()=>{window.api=async()=>({id:17,wave_id:109});
      await openTaskEvidence(17,'failed_tasks')}''')
    assert 'incompatível' in page.get_by_role('status').inner_text()
    assert page.get_by_role('button',name='Abrir relatório da wave',exact=True).count()==0
    assert page.get_by_role('button',name='Voltar',exact=True).count()==1
