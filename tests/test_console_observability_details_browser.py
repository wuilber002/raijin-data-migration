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


@pytest.mark.parametrize('locale,expected', [('pt-BR','Contador histórico:'),('en-US','Historical counter:')])
def test_poll_history_preserves_counter_without_claiming_aws_failure(page,locale,expected):
    import json
    install(page)
    labels=json.loads(Path(f'app/static/locales/{locale}.json').read_text())
    page.evaluate('''labels=>{
        window.t=k=>labels[k];
        const read=window.api;
        window.api=async(...args)=>({...await read(...args),kind:'POLL_RESTORE',
            state:'READY',failure_count:107,error:null});
        return RaijinObservabilityDetails.task(17,'retrying_tasks');
    }''',labels)
    body=page.locator('#observability-details-body').inner_text()
    assert expected+' 107' in body and labels['pollEvidence.explanation'] in body
    assert labels['pollEvidence.next'] in body


def test_capacity_and_margin_switch_language_without_new_reads(page):
    install(page)
    page.evaluate("""()=>{
      rows=[{type:'RESTORE_EXPIRY',state:'RECOVERING',rate_mbps:0.495,capacity_mbps:480,
             workload:'SMALL',margin_seconds:7200}];
      return showObservabilityDetails('restore_expiry');
    }""")
    body=page.locator('tbody')
    assert '480 Mbps' in body.inner_text() and '120 min' in body.inner_text()
    page.evaluate("""()=>{window.raijinLocale=()=>'en-US';
        document.dispatchEvent(new CustomEvent('raijin:language-changed'))}""")
    assert 'large files' in body.inner_text() and '0.495 Mbps' in body.inner_text()
    assert page.evaluate('calls.length')==1


def test_open_evidence_switches_languages_without_replaying_reads(page):
    install(page)
    page.evaluate("""()=>{window.switchTo=locale=>{
        window.raijinLocale=()=>locale;
        document.dispatchEvent(new CustomEvent('raijin:language-changed'));
    };return showObservabilityDetails('failed_tasks')}""")
    page.locator('[data-task-id]').focus()
    page.evaluate("switchTo('en-US')")
    assert page.locator('h3').inner_text()=='Failed tasks'
    assert page.locator('thead th').all_text_contents()==['Time','Source','Wave','Type','Current status','Evidence']
    assert page.evaluate('document.activeElement.textContent')=='Open task #17 · 2 attempt(s)'
    page.locator('[data-task-id]').click()
    page.wait_for_function("document.querySelector('h3').textContent==='Task #17' && document.body.innerText.includes('Recorded failures:')")
    for locale,label in [('pt-BR','Falhas registradas:'),('en-US','Recorded failures:')]:
        page.evaluate('locale=>switchTo(locale)',locale)
        assert label in page.locator('#observability-details-body').inner_text()
        assert 'task evidence' in page.locator('#observability-details-body').inner_text()
    assert page.evaluate('calls.length')==2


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
        'Exibindo as 3 evidências','Dados desatualizados'))


def test_unknown_indicator_and_invalid_task_never_issue_a_read(page):
    install(page)
    page.evaluate("showObservabilityDetails('__proto__');openTaskEvidence(-1,'failed_tasks')")
    assert page.evaluate('calls')==[]


def install_pages(page):
    install(page)
    page.evaluate('''()=>{window.api=async(path,options)=>{
      calls.push({path,signal:options.signal});
      if(path.startsWith('/api/observability/text/')){
        const offset=Number(new URL(path,'http://dummy').searchParams.get('offset'));
        return {entity_type:'tasks',entity_id:17,offset,text:offset?'second <script>':'first <img>',
          more:!offset,next_offset:offset?null:8192,reference:'CURRENT_OPERATIONAL_TEXT',
          consistency:'CURRENT_CHUNK_ONLY',observed_at:'2026-12-06T10:00:00Z'};
      }
      if(path.startsWith('/api/task-details/'))return {id:17,wave_id:109,source_name:'source',wave_name:'wave',
        kind:'TRANSFER',state:'FAILED',attempts:2,failure_count:4,error:'preview',error_truncated:true,
        text_url:'/api/observability/text/tasks/17'};
      const next=path.includes('?after=');
      return {indicator:'failed_tasks',rows:[{...rows[0],message:next?'second page':'first page',
        message_truncated:true,text_url:'/api/observability/text/tasks/17'}],
        truncated:!next,has_more:!next,next_cursor:next?null:'bound-cursor'};
    }}''')


def test_persisted_pages_use_same_coordinator_and_back_from_task_keeps_page(page):
    install_pages(page);page.evaluate("showObservabilityDetails('failed_tasks')")
    assert page.get_by_role('button',name='Anterior',exact=True).is_disabled()
    page.get_by_role('button',name='Próxima',exact=True).click()
    page.wait_for_function("document.querySelector('tbody').textContent.includes('second page')")
    assert 'Página 2' in page.locator('[data-evidence-pages]').inner_text()
    assert page.get_by_role('button',name='Próxima',exact=True).is_disabled()
    page.locator('[data-task-id="17"]').click()
    page.wait_for_function("document.querySelector('#observability-details-title').textContent==='Tarefa #17'")
    page.get_by_role('button',name='Voltar',exact=True).click()
    page.wait_for_function("document.querySelector('tbody').textContent.includes('second page')")
    page.get_by_role('button',name='Anterior',exact=True).click()
    page.wait_for_function("document.querySelector('tbody').textContent.includes('first page')")
    assert page.evaluate('calls.map(call=>call.path)')==[
        '/api/observability/details/failed_tasks','/api/observability/details/failed_tasks?after=bound-cursor',
        '/api/task-details/17','/api/observability/details/failed_tasks?after=bound-cursor','/api/observability/details/failed_tasks']


def test_english_initial_paging_and_chunk_language_switch_keep_cursor(page):
    install_pages(page)
    page.set_viewport_size({'width':390,'height':844})
    page.evaluate("""()=>{window.switchTo=locale=>{
        window.raijinLocale=()=>locale;
        document.dispatchEvent(new CustomEvent('raijin:language-changed'));
    };switchTo('en-US');return showObservabilityDetails('failed_tasks')}""")
    page.get_by_role('button',name='Next',exact=True).click()
    page.wait_for_function("document.body.innerText.includes('Page 2')")
    page.get_by_role('button',name='Read full text').click()
    page.wait_for_selector('pre')
    page.get_by_role('button',name='Next section').click()
    page.wait_for_function("document.querySelector('pre').textContent==='second <script>'")
    for lang,title in [('pt-BR','Texto da evidência'),('en-US','Evidence text')]:
        page.evaluate('lang=>switchTo(lang)',lang)
        assert page.locator('h3').inner_text()==title
        assert page.locator('pre').inner_text()=='second <script>'
    assert page.evaluate('calls.length')==4
    page.get_by_role('button',name='Back').click()
    page.wait_for_function("document.body.innerText.includes('Page 2')")
    assert page.evaluate('calls.length')==5


def test_complete_text_chunks_escape_content_disclose_current_reference_and_restore_table(page):
    install_pages(page);page.evaluate("showObservabilityDetails('failed_tasks')")
    page.get_by_role('button',name='Ler texto completo',exact=True).click()
    page.wait_for_selector('pre')
    assert page.locator('pre').inner_text()=='first <img>' and page.locator('pre img').count()==0
    assert 'não é um snapshot' in page.locator('#observability-details-body').inner_text()
    page.get_by_role('button',name='Próximo trecho',exact=True).click()
    page.wait_for_function("document.querySelector('pre').textContent==='second <script>'")
    assert page.get_by_role('button',name='Próximo trecho',exact=True).is_disabled()
    page.get_by_role('button',name='Trecho anterior',exact=True).click()
    page.wait_for_function("document.querySelector('pre').textContent==='first <img>'")
    page.get_by_role('button',name='Voltar',exact=True).click()
    page.wait_for_selector('tbody')
    assert page.locator('[data-task-id="17"]').count()==1
    assert page.evaluate('calls.length')==5


def test_page_error_or_expired_generation_cursor_can_restart_without_closing(page):
    install_pages(page);page.evaluate("showObservabilityDetails('failed_tasks')")
    page.evaluate('''()=>{const original=api;window.api=async(path,...rest)=>{
      if(path.includes('?after='))throw Error('Cursor incompatível com nova geração');
      return original(path,...rest)}}''')
    page.get_by_role('button',name='Próxima',exact=True).click()
    page.wait_for_function("document.querySelector('#observability-details').getAttribute('aria-busy')==='false'")
    page.get_by_role('button',name='Primeira página',exact=True).click()
    page.wait_for_function("document.querySelector('tbody')?.textContent.includes('first page')")
    assert 'Página 1' in page.locator('[data-evidence-pages]').inner_text()


def test_task_error_chunk_returns_to_task_and_close_discards_chunk_response(page):
    install_pages(page);page.evaluate("openTaskEvidence(17,'failed_tasks')")
    page.get_by_role('button',name='Ler erro completo',exact=True).click();page.wait_for_selector('pre')
    page.get_by_role('button',name='Voltar',exact=True).click()
    page.wait_for_function("document.querySelector('#observability-details-title').textContent==='Tarefa #17'")
    page.evaluate('''()=>{window.api=(_path,options)=>{window.signal=options.signal;
      return new Promise(resolve=>window.finishChunk=()=>resolve({entity_type:'tasks',entity_id:17,offset:0,
        text:'old',more:false,next_offset:null,consistency:'CURRENT_CHUNK_ONLY',reference:'CURRENT_OPERATIONAL_TEXT'}))}}''')
    page.get_by_role('button',name='Ler erro completo',exact=True).click()
    page.get_by_role('button',name='Fechar',exact=True).click()
    assert page.evaluate('signal.aborted')
    page.evaluate('finishChunk()')
    assert page.locator('#observability-details').inner_text()==''


@pytest.mark.parametrize('damage',["{...data,next_cursor:3}","{...data,has_more:false}",
    "{...data,rows:[{...data.rows[0],text_url:'https://outside.invalid'}]}"])
def test_bad_page_or_text_link_never_replaces_good_response(page,damage):
    install_pages(page);page.evaluate("showObservabilityDetails('failed_tasks')")
    page.evaluate(f'''async()=>{{const original=api;window.api=async(...args)=>{{const data=await original(...args);return {damage}}};
      await showObservabilityDetails('failed_tasks')}}''')
    assert 'first page' in page.locator('tbody').inner_text()
    assert 'incompatível' in page.get_by_role('status').inner_text()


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
