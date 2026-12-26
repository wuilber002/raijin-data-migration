"""Bounded metadata/text navigation in real local Chromium; no cloud calls."""

import json
import os
import re
from pathlib import Path

import pytest

from console_freshness_browser import install_freshness

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in local Chromium')


@pytest.fixture
def page():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        current = browser.new_page()
        current.set_content('<div id="wave-report-modal"><div id="wave-report-content"><p id="totals">63 falhas</p>'
            '<a download="wave-64-report.json">Baixar relatório JSON</a></div></div>')
        current.evaluate('''() => {
          window.calls=[];window.reopens=[];window.report=async id=>{reopens.push(id);return data};
          window.data={wave_id:64,tasks:[{id:1,kind:'POLL_RESTORE',state:'READY',attempts:1,error:null},
            {id:2,kind:'OTHER',state:'FAILED',attempts:1,error:'preview'}],
            restore_attempts:[{id:15,job_id:'job',region:'us-east-1',status:'Complete',expected:2402,succeeded:2402,failed:0}],
            history_pages:{tasks:{limit:2,next:'cursor-1',text_previews:{2:{error:5000},90:{error:10000}}},
              restore_attempts:{limit:2,next:null,text_previews:{}}}};
          window.api=async (path,options)=>{calls.push({path,signal:options.signal});return {items:[{id:3,kind:'OLD',state:'FAILED',attempts:1,error:null}],next:null}};
        }''')
        install_freshness(current)
        current.add_script_tag(content=Path('app/static/wave-report-history-pages.js').read_text())
        current.evaluate('RaijinWaveReportHistoryPages.attach(data)')
        current.locator('.wave-report-history-pages > summary').click()
        yield current
        browser.close()


def status(page): return page.locator('.wave-report-history-pages [role="status"]')


def diagnostic_fixture(page, *, stale=False):
    page.add_script_tag(content=Path('app/static/wave-report-reason-pages.js').read_text())
    page.evaluate('''stale => {
      window.reason = code => ({code,http_status:403,count:1,message:'<img id="unsafe-diagnostic" src=x>',sample_keys:['<script>key</script>']});
      window.diagnostic = {attempt_id:15,wave_id:64,state:'READY',freshness:{state:stale?'STALE':'READY'},
        publication:{computed_at:'2026-12-03T12:00:00Z'},diagnosis:{summary:'Historical summary',recommended_action:'Review only',
          effective_accepted:3,unexpected_failed:4,pending_evidence:0,reasons:[reason('Denied')],
          reason_pagination:{attempt_id:15,limit:1,next:'reason-1',complete:false}}};
      api=async(path,options)=>{calls.push({path,signal:options.signal});
        return path.endsWith('/diagnosis')?diagnostic:{items:[reason('Later')],next:null}};
    }''', stale)
    page.get_by_role('button', name='Tentativas de restore', exact=True).click()


def test_historical_diagnostic_is_explicit_dated_readonly_safe_and_reason_pages_are_bounded(page):
    diagnostic_fixture(page)
    assert page.evaluate('calls.length') == 0
    page.get_by_role('button', name='Diagnóstico persistido', exact=True).click()
    section = page.locator('.wave-report-historical-diagnosis')
    section.wait_for()
    assert 'Tentativa #15' in section.inner_text() and '2026' not in section.inner_text()
    expected = page.evaluate("new Date(diagnostic.publication.computed_at).toLocaleString('pt-BR')")
    stamp = section.locator('[data-freshness]')
    assert stamp.inner_text() == 'i'
    assert stamp.get_attribute('data-popup-text') == f'Diagnóstico do restore: Consolidado em {expected}'
    assert 'Somente consulta' in section.inner_text() and 'Historical summary' in section.inner_text()
    assert page.locator('#unsafe-diagnostic').count() == 0
    assert '<img' in section.locator('tbody').inner_text()
    assert page.evaluate('calls[0].path') == '/api/waves/64/restore-attempts/15/diagnosis'
    assert section.locator('button').filter(has_text='Reprocessar').count() == 0
    section.get_by_role('button', name='Próxima página de motivos').click()
    page.wait_for_function("document.querySelector('.wave-report-reason-page-status').textContent.includes('Página 2')")
    assert section.locator('tbody tr').count() == 1 and 'Later' in section.locator('tbody').inner_text()
    assert section.get_by_role('button', name='Próxima página de motivos').is_disabled()
    assert page.locator('#totals').inner_text() == '63 falhas'


def test_stale_historical_diagnosis_keeps_date_but_never_pages_an_old_cursor(page):
    diagnostic_fixture(page, stale=True)
    page.get_by_role('button', name='Diagnóstico persistido', exact=True).click()
    section = page.locator('.wave-report-historical-diagnosis')
    section.wait_for()
    warning = section.locator('.warning[data-freshness]')
    expected = page.evaluate("new Date(diagnostic.publication.computed_at).toLocaleString('pt-BR')")
    assert 'Dados desatualizados' in warning.inner_text() and expected in warning.inner_text()
    assert 'Motivos adicionais aguardam consolidação' in section.inner_text()
    page.evaluate("""() => {window.raijinLocale=()=> 'en-US';
        document.dispatchEvent(new Event('raijin:language-changed'))}""")
    assert 'Restore diagnosis: Outdated data' in warning.inner_text()
    assert section.get_by_role('button', name='Próxima página de motivos').count() == 0
    assert page.evaluate('calls.length') == 1


def test_collapse_aborts_diagnosis_and_late_response_does_not_fill_reopened_history(page):
    diagnostic_fixture(page)
    page.evaluate('''() => {api=(path,options)=>new Promise(resolve=>{window.finish=resolve;window.signal=options.signal})}''')
    page.get_by_role('button', name='Diagnóstico persistido', exact=True).click()
    page.locator('.wave-report-history-pages > summary').click()
    page.wait_for_function('signal.aborted')
    page.locator('.wave-report-history-pages > summary').click()
    page.evaluate('finish(diagnostic)')
    assert page.locator('.wave-report-historical-diagnosis').count() == 0


def test_historical_reason_request_aborts_and_ignores_late_response_after_tab_switch(page):
    diagnostic_fixture(page)
    page.get_by_role('button', name='Diagnóstico persistido', exact=True).click()
    page.locator('.wave-report-historical-diagnosis').wait_for()
    page.evaluate('''() => {api=(path,options)=>new Promise(resolve=>{window.finish=resolve;window.signal=options.signal})}''')
    page.get_by_role('button', name='Próxima página de motivos').click()
    page.get_by_role('button', name='Tarefas', exact=True).click()
    page.wait_for_function('signal.aborted')
    page.evaluate("finish({items:[reason('obsolete')],next:null})")
    assert page.locator('.wave-report-historical-diagnosis').count() == 0
    assert 'obsolete' not in page.locator('.wave-report-history-pages').inner_text()


def test_history_page_waits_for_tab_budget_and_cancels_when_collapsed(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{
      window.calls=[];window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
      window.holders=[new AbortController(),new AbortController()];
      holders.forEach((holder,i)=>RaijinPanelReads.fetchLong('/hold/'+i,{signal:holder.signal}));
    }''')
    page.wait_for_function('calls.length===2')
    page.get_by_role('button', name='Próxima página', exact=True).click()
    assert page.locator('.wave-report-history-pages tbody tr').count() == 2
    assert 'Aguardando detalhes' in status(page).inner_text()
    page.locator('.wave-report-history-pages > summary').click()
    page.evaluate('calls[0].resolve({})')
    page.wait_for_timeout(100)
    assert page.evaluate('calls.length') == 2
    page.locator('.wave-report-history-pages > summary').click()
    assert 'Página 1' in status(page).inner_text()
    page.get_by_role('button', name='Próxima página', exact=True).click()
    page.wait_for_function('calls.length===3')
    assert page.evaluate('calls[2].options.readTimeoutMs') == 0
    assert page.evaluate('calls[2].options.managedRead') is None
    page.evaluate("calls[2].resolve({items:[{id:3,kind:'OLD',state:'FAILED',attempts:1,error:null}],next:null})")
    page.wait_for_function("document.querySelector('.wave-report-history-pages [role=status]').textContent.includes('Página 2')")
    page.evaluate('calls[1].resolve({})')


def test_queued_history_read_waits_until_tab_is_visible(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate('''()=>{
      window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      window.calls=[];window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
      window.holders=[new AbortController(),new AbortController()];
      holders.forEach((holder,i)=>RaijinPanelReads.fetchLong('/hold/'+i,{signal:holder.signal}));
    }''')
    page.wait_for_function('calls.length===2')
    page.get_by_role('button', name='Próxima página', exact=True).click()
    page.evaluate('hiddenState=true;calls[0].resolve({})')
    page.wait_for_timeout(100)
    assert page.evaluate('calls.length') == 2
    assert page.locator('.wave-report-history-pages tbody tr').count() == 2
    assert 'Aguardando detalhes' in status(page).inner_text()
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function('calls.length===3')
    page.evaluate("calls[2].resolve({items:[{id:3,kind:'OLD',state:'FAILED',attempts:1,error:null}],next:null})")
    page.wait_for_function("document.querySelector('.wave-report-history-pages [role=status]').textContent.includes('Página 2')")
    page.evaluate('calls[1].resolve({})')


def test_opening_fetches_nothing_and_paging_keeps_summary_and_cached_first_page(page):
    assert page.evaluate('calls.length') == 0
    assert page.locator('.wave-report-history-pages tbody tr').count() == 2
    page.get_by_role('button', name='Próxima página', exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-history-pages [role=status]').textContent.includes('Página 2')")
    assert page.locator('.wave-report-history-pages tbody tr').count() == 1
    assert page.locator('#totals').inner_text() == '63 falhas'
    assert 'páginas iniciais' in page.locator('a[download="wave-64-report.json"]').inner_text()
    assert page.evaluate("calls[0].path==='/api/waves/64/report/history/tasks?cursor=cursor-1&limit=2' && !!calls[0].signal")
    page.get_by_role('button', name='Página anterior', exact=True).click()
    assert page.evaluate('calls.length') == 1
    assert page.locator('.wave-report-history-pages tbody tr').count() == 2


def test_conflict_preserves_rows_and_requires_explicit_readonly_reopen(page):
    page.evaluate("() => {api=async()=>{throw Object.assign(Error('Revisão mudou'),{status:409})}}")
    page.get_by_role('button', name='Próxima página', exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-history-pages [role=status]').textContent.includes('Revisão mudou')")
    assert page.locator('.wave-report-history-pages tbody tr').count() == 2
    assert page.get_by_role('button', name='Próxima página', exact=True).is_disabled()
    page.get_by_role('button', name='Reabrir relatório', exact=True).click()
    assert page.evaluate('reopens') == [64]


def test_tab_change_aborts_and_ignores_old_collection_response(page):
    page.evaluate('''() => {api=(path,options)=>new Promise(resolve=>{window.finish=resolve;window.signal=options.signal})}''')
    page.get_by_role('button', name='Próxima página', exact=True).click()
    page.get_by_role('button', name='Tentativas de restore', exact=True).click()
    assert page.evaluate('signal.aborted')
    page.evaluate("finish({items:[{id:999,kind:'obsolete'}],next:null})")
    assert 'Tentativas de restore' in status(page).inner_text()
    assert '999' not in page.locator('.wave-report-history-pages tbody').inner_text()
    assert 'job' in page.locator('.wave-report-history-pages tbody').inner_text()


def test_text_outside_visible_task_page_is_explicit_current_bounded_and_not_html(page):
    page.evaluate('''() => {api=async (path,options)=>{calls.push({path,signal:options.signal});
      const offset=Number(new URL(path,'http://test').searchParams.get('offset'));
      return {wave_id:64,entity_type:'tasks',entity_id:90,field:'error',offset,text:offset?'last chunk':'<img id="unsafe-text" src=x>',next_offset:offset?null:8192,
        reference:'CURRENT_OPERATIONAL_TEXT',consistency:'CURRENT_CHUNK_ONLY',observed_at:'2026-12-03T12:00:00Z'}}}''')
    page.get_by_role('button', name='Texto completo: #90 · error', exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-text-chunk pre')!==null")
    assert page.locator('#unsafe-text').count() == 0
    assert '<img' in page.locator('.wave-report-text-chunk pre').inner_text()
    assert 'não um arquivo imutável' in page.locator('.wave-report-text-chunk').inner_text()
    page.get_by_role('button', name='Próximo trecho', exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-text-chunk pre').textContent==='last chunk'")
    assert page.locator('.wave-report-text-chunk pre').count() == 1
    assert page.evaluate("calls[1].path.endsWith('offset=8192&limit=8192')")
    assert page.locator('#totals').inner_text() == '63 falhas'


@pytest.mark.parametrize('back', ['Página inicial', 'Página anterior'])
def test_cached_navigation_removes_other_page_text(page, back):
    page.evaluate("""() => {api=async path=>path.includes('/history/') ?
      {items:[{id:3,error:'preview',report_text_lengths:{error:9000}}],next:null} :
      {wave_id:64,entity_type:'tasks',entity_id:3,field:'error',offset:0,text:'second page',next_offset:null,
        reference:'CURRENT_OPERATIONAL_TEXT',consistency:'CURRENT_CHUNK_ONLY'}}""")
    page.get_by_role('button', name='Próxima página', exact=True).click()
    page.get_by_role('button', name='Texto completo: #3 · error').click()
    page.locator('.wave-report-text-chunk pre').wait_for()
    page.get_by_role('button', name=back, exact=True).click()
    assert 'Página 1' in status(page).inner_text()
    assert page.locator('.wave-report-text-chunk').inner_text() == ''


def test_failed_text_switch_preserves_previous_cursor_and_cleans_progress(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate("""() => {
      const timer=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>timer(fn,ms===120000?1:ms,...args);
      api=async path=>{
        calls.push(path);
        if(path.includes('/90/')) return new Promise((resolve,reject)=>window.fail=()=>reject(Error('offline')));
        const offset=Number(new URL(path,'http://test').searchParams.get('offset'));
        return {wave_id:64,entity_type:'tasks',entity_id:2,field:'error',offset,text:'part '+offset,
          next_offset:offset?null:8192,reference:'CURRENT_OPERATIONAL_TEXT',consistency:'CURRENT_CHUNK_ONLY'};
      };
    }""")
    page.get_by_role('button', name='Texto completo: #2 · error').click()
    other = page.get_by_role('button', name='Texto completo: #90 · error')
    other.click()
    page.locator('[data-panel-read-progress]').wait_for()
    other.click()
    assert page.evaluate('calls.length') == 2
    page.evaluate('fail()')
    page.locator('[data-panel-read-progress]').wait_for(state='detached')
    assert 'offline' in status(page).inner_text()
    page.get_by_role('button', name='Próximo trecho').click()
    assert '/tasks/2/error?offset=8192' in page.evaluate('calls.at(-1)')
    assert page.locator('.wave-report-text-chunk pre').inner_text() == 'part 8192'


def wave_text_fixture(page):
    page.evaluate('''() => {
      document.querySelector('.wave-report-history-pages').remove(); calls=[];
      data={wave_id:64,restore_reapproval:{required:true,reason:'<img id="unsafe-wave-preview" src=x>prévia'},
        history_pages:{waves:{limit:1,next:null,text_previews:{64:{restore_reapproval_reason:{truncated:true,preview_chars:2048}}}}}};
      api=async (path,options)=>{calls.push({path,signal:options.signal});
        const offset=Number(new URL(path,'http://test').searchParams.get('offset'));
        return {wave_id:64,entity_type:'waves',entity_id:64,field:'restore_reapproval_reason',offset,
          text:offset?'final do motivo':'<img id="unsafe-wave-text" src=x>motivo atual',next_offset:offset?null:8192,
          reference:'CURRENT_OPERATIONAL_TEXT',consistency:'CURRENT_CHUNK_ONLY',observed_at:'2026-12-04T03:00:00Z'}};
      RaijinWaveReportHistoryPages.attach(data);
    }''')
    page.locator('.wave-report-history-pages > summary').click()


def test_wave_only_text_preview_has_explicit_chunks_no_history_fetch_and_partial_download_label(page):
    wave_text_fixture(page)
    assert page.evaluate('calls.length') == 0
    assert page.get_by_role('button', name='Texto da wave', exact=True).is_visible()
    assert 'Prévia' in page.locator('.wave-report-history-viewport').inner_text()
    assert page.locator('#unsafe-wave-preview').count() == 0
    assert 'páginas iniciais' in page.locator('a[download="wave-64-report.json"]').inner_text()
    assert page.get_by_role('button', name='Próxima página', exact=True).is_disabled()
    page.get_by_role('button', name='Texto completo: #64 · restore_reapproval_reason', exact=True).click()
    page.locator('.wave-report-text-chunk pre').wait_for()
    assert page.locator('#unsafe-wave-text').count() == 0
    assert 'não um arquivo imutável' in page.locator('.wave-report-text-chunk').inner_text()
    assert page.evaluate('calls[0].path') == '/api/waves/64/report/text/waves/64/restore_reapproval_reason?offset=0&limit=8192'
    page.get_by_role('button', name='Próximo trecho', exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-text-chunk pre').textContent==='final do motivo'")
    assert page.locator('.wave-report-text-chunk pre').count() == 1 and page.evaluate('calls.length') == 2
    assert page.get_by_role('button', name='Próximo trecho', exact=True).count() == 0


@pytest.mark.parametrize('field,value', [('wave_id', 65), ('entity_type', 'tasks'), ('entity_id', 65), ('field', 'error')])
def test_wave_text_other_identity_is_not_rendered_as_the_selected_reason(page, field, value):
    wave_text_fixture(page)
    page.evaluate('''([field,value]) => {const original=api;api=async (...args)=>({...await original(...args),[field]:value})}''', [field, value])
    page.get_by_role('button', name='Texto completo: #64 · restore_reapproval_reason', exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-history-pages [role=status]').textContent.includes('Trecho inválido')")
    assert page.locator('.wave-report-text-chunk pre').count() == 0
    assert 'prévia' in page.locator('.wave-report-history-viewport').inner_text()


def test_wave_text_close_aborts_and_ignores_late_current_chunk(page):
    wave_text_fixture(page)
    page.evaluate('''() => {api=(path,options)=>new Promise(resolve=>{window.finish=resolve;window.signal=options.signal})}''')
    page.get_by_role('button', name='Texto completo: #64 · restore_reapproval_reason', exact=True).click()
    page.locator('#wave-report-modal').evaluate("node=>node.classList.add('hidden')")
    page.wait_for_function('signal.aborted')
    page.evaluate("finish({text:'late other reason'})")
    assert page.locator('.wave-report-text-chunk pre').count() == 0


def test_close_aborts_read_and_late_response_cannot_change_another_report(page):
    page.evaluate('''() => {api=(path,options)=>new Promise(resolve=>{window.finish=resolve;window.signal=options.signal})}''')
    page.get_by_role('button', name='Próxima página', exact=True).click()
    page.evaluate("document.querySelector('#wave-report-content').textContent='Another report'")
    page.wait_for_function('signal.aborted')
    page.evaluate("finish({items:[{id:999}],next:null})")
    assert page.locator('#wave-report-content').inner_text() == 'Another report'


def test_many_pages_keep_only_bounded_rows_and_backtrail(page):
    page.evaluate('''() => {api=async path=>{calls.push({path});const n=Number(new URL(path,'http://test').searchParams.get('cursor').split('-')[1]);
      return {items:[{id:100+n,kind:'OLD',state:'FAILED'}],next:'cursor-'+(n+1)}}}''')
    for number in range(2, 27):
        page.get_by_role('button', name='Próxima página', exact=True).click()
        page.wait_for_function("n=>document.querySelector('.wave-report-history-pages [role=status]').textContent.includes('Página '+n+' ·')", arg=number)
        assert page.locator('.wave-report-history-pages tbody tr').count() <= 2
    for number in range(25, 5, -1):
        page.get_by_role('button', name='Página anterior', exact=True).click()
        page.wait_for_function("n=>document.querySelector('.wave-report-history-pages [role=status]').textContent.includes('Página '+n+' ·')", arg=number)
    assert page.get_by_role('button', name='Página anterior', exact=True).is_disabled()
    page.get_by_role('button', name='Página inicial', exact=True).click()
    assert page.evaluate('calls.length') == 45
    assert page.locator('.wave-report-history-pages tbody tr').count() == 2


def test_explicit_download_is_current_metadata_page_not_all_history(page):
    page.get_by_role('button', name='Próxima página', exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-history-pages [role=status]').textContent.includes('Página 2')")
    with page.expect_download() as pending: page.get_by_role('button', name='Baixar metadados desta página', exact=True).click()
    download = pending.value
    assert download.suggested_filename == 'wave-64-tasks-page-2.json'
    value = json.loads(Path(download.path()).read_text())
    assert value['collection'] == 'tasks' and value['page'] == 2
    assert len(value['items']) == 1 and value['next'] is None
    assert page.evaluate('calls.length') == 1


def test_english_controls_follow_the_console_locale_without_fetching(page):
    page.evaluate("() => {document.querySelector('.wave-report-history-pages').remove();window.raijinLocale=()=> 'en-US'}")
    page.add_script_tag(content=Path('app/static/wave-report-history-pages.js').read_text())
    page.evaluate('RaijinWaveReportHistoryPages.attach(data)')
    page.locator('.wave-report-history-pages > summary').click()
    assert page.get_by_role('button', name='Next page', exact=True).is_visible()
    assert page.get_by_role('button', name='Restore attempts', exact=True).is_visible()
    assert page.evaluate('calls.length') == 0


def apply_theme(page, width, height):
    styles = '\n'.join(re.findall(r'<style[^>]*>(.*?)</style>', Path('app/static/index.html').read_text(), re.S))
    page.add_style_tag(content=styles)
    page.set_viewport_size({'width': width, 'height': height})
    page.evaluate('''() => {
      const modal=document.querySelector('#wave-report-modal'),content=document.querySelector('#wave-report-content');
      modal.className='modal';content.className='report-content';
      const panel=document.createElement('div');panel.className='modal-panel wide';
      const header=document.createElement('div');header.className='modal-header';
      header.innerHTML='<h2>Relatório da onda #64</h2><button class="secondary modal-close">Fechar</button>';
      panel.append(header,content);modal.append(panel);
    }''')


@pytest.mark.parametrize('width,height,name', [(1460, 960, 'desktop'), (390, 844, 'mobile')])
def test_wave_reason_preview_and_current_text_fit_the_real_report_modal(page, width, height, name):
    apply_theme(page, width, height)
    wave_text_fixture(page)
    page.get_by_role('button', name='Texto completo: #64 · restore_reapproval_reason', exact=True).click()
    page.locator('.wave-report-text-chunk pre').wait_for()
    assert page.locator('.wave-report-history-viewport').evaluate('node=>node.scrollWidth<=node.clientWidth+1')
    assert page.locator('.wave-report-history-viewport table').evaluate("node=>getComputedStyle(node).display==='table' && node.scrollWidth<=node.clientWidth+1")
    content = page.locator('#wave-report-content').bounding_box()
    for node in page.locator('.wave-report-history-pages button').all():
        if node.evaluate("node=>!!node.closest('table')"): continue
        box = node.bounding_box()
        assert box is not None and content['x']-1 <= box['x'] and box['x']+box['width'] <= content['x']+content['width']+1
    page.screenshot(path=f'/tmp/raijin-wave-reason-{name}.png')
    assert page.evaluate('calls.length') == 1


def test_wave_reason_controls_are_localized_without_initial_detail_reads(page):
    page.evaluate("window.raijinLocale=()=> 'en-US'")
    page.add_script_tag(content=Path('app/static/wave-report-history-pages.js').read_text())
    wave_text_fixture(page)
    assert page.get_by_role('button', name='Wave text', exact=True).is_visible()
    assert page.get_by_role('button', name='Full text: #64 · restore_reapproval_reason', exact=True).is_visible()
    assert 'initial pages' in page.locator('a[download="wave-64-report.json"]').inner_text()
    assert page.evaluate('calls.length') == 0


@pytest.mark.parametrize('width,height,name', [(1460, 960, 'desktop'), (390, 844, 'mobile')])
def test_pager_controls_fit_real_console_modal_theme_without_horizontal_clipping(page, width, height, name):
    apply_theme(page, width, height)
    content = page.locator('#wave-report-content').bounding_box()
    for button in page.locator('.wave-report-history-pages button').all():
        if button.evaluate("node=>!!node.closest('table')"):
            continue  # Wide metadata tables deliberately have their own horizontal scroll.
        box = button.bounding_box()
        assert box is not None and content['x']-1 <= box['x'] and box['x']+box['width'] <= content['x']+content['width']+1
    viewport = page.locator('.wave-report-history-viewport').bounding_box()
    assert viewport['x']+viewport['width'] <= content['x']+content['width']+1
    page.screenshot(path=f'/tmp/raijin-history-pager-{name}.png')
    assert page.evaluate('calls.length') == 0


@pytest.mark.parametrize('width,height,name', [(1460, 960, 'desktop'), (390, 844, 'mobile')])
def test_historical_diagnosis_and_reason_controls_fit_real_modal_theme(page, width, height, name):
    apply_theme(page, width, height)
    diagnostic_fixture(page)
    page.evaluate("diagnostic.diagnosis.summary='LongReasonWithoutSpaces'.repeat(18)")
    page.get_by_role('button', name='Diagnóstico persistido', exact=True).click()
    section = page.locator('.wave-report-historical-diagnosis')
    section.wait_for(); section.scroll_into_view_if_needed()
    content = page.locator('#wave-report-content').bounding_box()
    for node in [section, *section.locator('button').all()]:
        box = node.bounding_box()
        assert box is not None and content['x']-1 <= box['x'] and box['x']+box['width'] <= content['x']+content['width']+1
    assert section.evaluate('node=>node.scrollWidth<=node.clientWidth+1')
    page.screenshot(path=f'/tmp/raijin-historical-diagnosis-{name}.png')


def test_historical_reason_collapse_and_reopen_discards_old_pending_response(page):
    diagnostic_fixture(page)
    page.get_by_role('button', name='Diagnóstico persistido', exact=True).click()
    section = page.locator('.wave-report-historical-diagnosis'); section.wait_for()
    page.evaluate('''() => {api=(path,options)=>new Promise(resolve=>{window.finish=resolve;window.signal=options.signal})}''')
    page.get_by_role('button', name='Próxima página de motivos').click()
    page.locator('.wave-report-history-pages > summary').click()
    page.wait_for_function('signal.aborted')
    page.locator('.wave-report-history-pages > summary').click()
    page.evaluate("finish({items:[reason('obsolete')],next:null})")
    assert 'Denied' in section.locator('tbody').inner_text()
    assert 'obsolete' not in section.inner_text()


def test_preserved_diagnosis_keeps_its_cancellation_handle_after_a_refresh_failure(page):
    diagnostic_fixture(page)
    page.get_by_role('button', name='Diagnóstico persistido', exact=True).click()
    page.locator('.wave-report-historical-diagnosis').wait_for()
    page.evaluate("() => {api=async()=>{throw Object.assign(Error('offline'),{status:503})}}")
    page.get_by_role('button', name='Diagnóstico persistido', exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-history-pages [role=status]').textContent.includes('offline')")
    page.evaluate('''() => {window.pending=[];api=(path,options)=>new Promise(resolve=>pending.push({path,signal:options.signal,resolve}))}''')
    page.get_by_role('button', name='Próxima página de motivos').click()
    page.get_by_role('button', name='Diagnóstico persistido', exact=True).click()
    assert page.evaluate('pending[0].signal.aborted')
    page.evaluate("pending[0].resolve({items:[reason('obsolete')],next:null})")
    assert 'obsolete' not in page.locator('.wave-report-historical-diagnosis').inner_text()
