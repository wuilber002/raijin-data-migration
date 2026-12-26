"""Saved evidence UX in local Chromium; no current-task or cloud requests."""

import json
import os
from pathlib import Path

import pytest

from console_freshness_browser import install_freshness
from test_console_report_history_pages_browser import apply_theme

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in local Chromium')


@pytest.fixture
def page():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright()as runner:
        browser=runner.chromium.launch(headless=True)
        current=browser.new_page()
        current.set_content('<div id="wave-report-modal"><div id="wave-report-content"><p id="totals">2402 objetos</p>'
            '<a download="wave-64-report.json">Baixar relatório JSON</a></div></div>')
        current.evaluate('''() => {
          window.calls=[];window.reopens=[];window.report=async id=>{reopens.push(id);return data};
          window.publication={generation:'g'.repeat(32),source_version:12,computed_at:'2026-12-04T00:00:00Z'};
          window.data={wave_id:64,tasks:Array.from({length:10},(_,id)=>({id:id+1,kind:'POLL_RESTORE',error:id?'saved-'+id:'<start>'})),
            archive_pages:{protocol:1,wave_id:64,...publication,
              collections:[{field:'report_json',path:['tasks'],node_id:2,kind:'array',total:31,returned:10,seen:10,cursor:'tasks-10'}],
              texts:[{field:'report_json',path:['tasks',0,'error'],node_id:3,total_chars:10000,returned_chars:7,cursor:'text-7'}]}};
          data.archive_pages.texts[0].total_chars=7+Array.from('<img id="unsafe-archive" src=x>').length;
          window.textPage=(text,next=null)=>({kind:'text',field:'report_json',node_id:3,text,
            total_chars:data.archive_pages.texts[0].total_chars,read_chars:7+Array.from(text).length,next,publication});
          window.api=async(path,options)=>{calls.push({path,signal:options.signal});
            const cursor=new URL(path,'http://test').searchParams.get('cursor');
            if(cursor.startsWith('text-'))return textPage('<img id="unsafe-archive" src=x>');
            const offset=Number(cursor.split('-')[1]),total=data.archive_pages.collections[0].total,seen=Math.min(total,offset+10);
            return {kind:'children',field:'report_json',node_id:2,container:'array',total,seen,returned:seen-offset,
              items:Array.from({length:seen-offset},(_,index)=>({node_id:100+offset+index,kind:'object',index:offset+index,key:null,
                value:{id:offset+index+1,error:'frozen-'+(offset+index+1)}})),details:{collections:[],texts:[]},
              next:seen<total?'tasks-'+seen:null,publication};};
        }''')
        install_freshness(current)
        current.add_script_tag(content=Path('app/static/wave-report-archive-pages.js').read_text())
        current.evaluate('RaijinWaveReportArchivePages.attach(data)')
        current.locator('.wave-report-archive-pages > summary').click()
        yield current
        browser.close()


def choose_tasks(page):page.get_by_role('button',name='Coleção: ["tasks"]',exact=True).click()
def status(page):return page.locator('.wave-report-archive-pages [role="status"]')
def value(page):return page.locator('.wave-report-archive-value')


def test_archive_stamp_is_localized_without_fetching_or_hiding_preview_warning(page):
    panel = page.locator('.wave-report-archive-pages')
    stamp = panel.locator('summary [data-freshness]')
    assert 'Consolidado em' not in panel.inner_text()
    assert 'As prévias não são o relatório completo' in panel.inner_text()
    assert stamp.inner_text() == 'i'
    assert 'Evidência histórica: Consolidado em' in stamp.get_attribute('data-popup-text')
    assert stamp.get_attribute('tabindex') == '0'
    assert page.locator('a[download]').get_attribute('title') is None
    page.evaluate("""() => {window.raijinLocale=()=> 'en-US';
        document.dispatchEvent(new Event('raijin:language-changed'))}""")
    expected = page.evaluate("new Date(publication.computed_at).toLocaleString('en-US')")
    assert stamp.get_attribute('aria-label') == f'Saved evidence: Consolidated at {expected} · Version 12'
    assert page.evaluate('calls.length') == 0


def test_opening_and_selecting_preview_fetch_nothing_then_explicit_pages_keep_totals(page):
    assert page.evaluate('calls.length')==0
    choose_tasks(page)
    assert page.evaluate('calls.length')==0 and len(json.loads(value(page).inner_text()))==10
    assert '10/31 registros' in status(page).inner_text()
    assert 'não é o relatório completo' in page.locator('a[download]').inner_text()
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-archive-pages [role=status]').textContent.includes('Página 2')")
    assert json.loads(value(page).inner_text())[0]['id']==11
    assert page.evaluate("calls[0].path==='/api/waves/64/report/archive/page?cursor=tasks-10'")
    assert page.locator('#totals').inner_text()=='2402 objetos'
    page.get_by_role('button',name='Página anterior',exact=True).click()
    assert page.evaluate('calls.length')==1 and json.loads(value(page).inner_text())[0]['id']==1


def test_archive_page_waits_for_admission_without_losing_preview(page):
    page.evaluate('''()=>{window.raijinLocale=()=> 'pt-BR';window.attempts=0;window.retry=null;
      const originalApi=api,set=window.setTimeout;Math.random=()=>0;
      window.setTimeout=(fn,ms,...args)=>ms===5000?(retry=fn,set(()=>{},ms)):set(fn,ms,...args);
      window.api=(path,options)=>{attempts++;window.optionsSeen=options;return attempts===1
        ?Promise.resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:5}}):originalApi(path,options)}}''')
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    choose_tasks(page);page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function('typeof retry === "function"')
    assert page.evaluate('optionsSeen.managedRead') is True
    assert json.loads(value(page).inner_text())[0]['id']==1
    page.evaluate('retry()')
    page.wait_for_function("document.querySelector('.wave-report-archive-pages [role=status]').textContent.includes('Página 2')")
    assert json.loads(value(page).inner_text())[0]['id']==11


def test_text_is_immutable_explicit_not_interpreted_as_html_and_not_live_task_text(page):
    page.get_by_role('button',name='Texto: ["tasks",0,"error"]',exact=True).click()
    assert value(page).inner_text()=='<start>' and page.evaluate('calls.length')==0
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-archive-value').textContent.includes('<img')")
    assert page.locator('#unsafe-archive').count()==0
    assert page.get_by_role('button',name='Próxima página',exact=True).is_disabled()
    assert page.evaluate("calls.length===1 && !calls[0].path.includes('/report/text/')")


def test_nested_text_after_first_ten_saved_tasks_is_reachable_without_current_history(page):
    page.evaluate('''() => {const original=api;api=async(path,options)=>{
      const token=new URL(path,'http://test').searchParams.get('cursor');
      if(token==='nested-text'){calls.push({path,signal:options.signal});return {...textPage('tail'),node_id:123,total_chars:12,read_chars:12}};
      const result=await original(path,options);result.items[0].value.error='<nested>';
      result.details.texts=[{field:'report_json',path:['items',0,'value','error'],node_id:123,total_chars:12,returned_chars:8,cursor:'nested-text'}];
      return result;}}''')
    choose_tasks(page);page.get_by_role('button',name='Próxima página',exact=True).click()
    nested=page.get_by_role('button',name='Texto: ["items",0,"value","error"]',exact=True);nested.wait_for();nested.click()
    assert value(page).inner_text()=='<nested>'
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-archive-value').textContent==='tail'")
    assert page.evaluate('calls.length')==2
    page.get_by_role('button',name='Lista inicial de detalhes',exact=True).click()
    assert page.get_by_role('button',name='Coleção: ["tasks"]',exact=True).is_visible()


@pytest.mark.parametrize('action',['collapse','close','replace','switch'])
def test_cancellation_ignores_late_response_after_collapse_close_replace_or_selection(page,action):
    choose_tasks(page)
    page.evaluate('''() => {window.original=api;api=(path,options)=>new Promise(resolve=>{window.finish=resolve;window.signal=options.signal})}''')
    page.get_by_role('button',name='Próxima página',exact=True).click()
    if action=='collapse':page.locator('.wave-report-archive-pages > summary').click()
    elif action=='close':page.evaluate("document.querySelector('#wave-report-modal').classList.add('hidden')")
    elif action=='replace':page.evaluate("document.querySelector('#wave-report-content').textContent='Another report'")
    else:page.get_by_role('button',name='Texto: ["tasks",0,"error"]',exact=True).click()
    page.wait_for_function('signal.aborted')
    if action=='collapse':page.locator('.wave-report-archive-pages > summary').click()
    page.evaluate("async()=>finish(await original('/api/waves/64/report/archive/page?cursor=tasks-10',{signal}))")
    if action=='replace':assert page.locator('#wave-report-content').inner_text()=='Another report'
    elif action=='switch':assert value(page).inner_text()=='<start>'
    else:assert json.loads(value(page).inner_text())[0]['id']==1


@pytest.mark.parametrize('failure',['conflict','wrong-publication','malformed','offline'])
def test_conflict_and_invalid_page_keep_previous_evidence_with_no_automatic_retry(page,failure):
    choose_tasks(page)
    page.evaluate('''failure=>{const original=api;api=async(path,options)=>{
      if(failure==='conflict'||failure==='offline'){calls.push({path});throw Object.assign(Error('test failure'),{status:failure==='conflict'?409:503})};
      const result=await original(path,options);
      if(failure==='wrong-publication')result.publication={...publication,source_version:13};else result.items=Array(11).fill({value:{id:999}});
      return result;}}''',failure)
    page.get_by_role('button',name='Próxima página',exact=True).click()
    page.wait_for_function("document.querySelector('.wave-report-archive-pages [role=status]').textContent.includes('preservada')")
    assert json.loads(value(page).inner_text())[0]['id']==1 and page.evaluate('calls.length')==1
    assert page.get_by_role('button',name='Próxima página',exact=True).is_disabled()==(failure in{'conflict','wrong-publication'})
    if failure=='conflict':
        page.get_by_role('button',name='Reabrir relatório',exact=True).click()
        assert page.evaluate('reopens')==[64]


def test_many_pages_keep_one_small_view_and_twenty_cursor_backtrail(page):
    page.evaluate('''() => {data.archive_pages.collections[0].total=10000;document.querySelector('.wave-report-archive-pages').remove();
      RaijinWaveReportArchivePages.attach(data);}''')
    page.locator('.wave-report-archive-pages > summary').click()
    choose_tasks(page)
    for number in range(2,27):
        page.get_by_role('button',name='Próxima página',exact=True).click()
        page.wait_for_function("n=>document.querySelector('.wave-report-archive-pages [role=status]').textContent.includes('Página '+n+' ·')",arg=number)
        assert len(json.loads(value(page).inner_text()))==10
    for number in range(25,5,-1):
        page.get_by_role('button',name='Página anterior',exact=True).click()
        page.wait_for_function("n=>document.querySelector('.wave-report-archive-pages [role=status]').textContent.includes('Página '+n+' ·')",arg=number)
    assert page.get_by_role('button',name='Página anterior',exact=True).is_disabled()
    page.get_by_role('button',name='Primeira prévia',exact=True).click()
    assert page.evaluate('calls.length')==45 and json.loads(value(page).inner_text())[0]['id']==1


def test_download_explicitly_contains_only_the_selected_page_not_full_report(page):
    choose_tasks(page)
    with page.expect_download()as pending:page.get_by_role('button',name='Baixar somente esta página',exact=True).click()
    download=pending.value
    assert download.suggested_filename=='wave-64-saved-page-1.json'
    saved=json.loads(Path(download.path()).read_text())
    assert saved['reference']=='ARCHIVED_REPORT_PAGE'and saved['complete_report']is False
    assert len(saved['data'])==10 and page.evaluate('calls.length')==0


@pytest.mark.parametrize('invalid',[False,True])
def test_complete_saved_file_links_are_explicit_and_use_only_valid_signed_references(page,invalid):
    page.evaluate('''invalid=>{
      document.querySelector('.wave-report-archive-pages').remove();
      data.archive_pages.files=[['report_json','saved-report.json','application/json'],['objects_json','saved-objects.json','application/json'],
        ['manifest_csv','saved-manifest.csv','text/csv']].map(([field,suffix,media_type])=>({field,filename:'wave-64-'+suffix,
          media_type,size_bytes:'1234567890123456789',cursor:'signed-'+field}));
      if(invalid)data.archive_pages.files[0].cursor='x'.repeat(2049);
      RaijinWaveReportArchivePages.attach(data);
    }''',invalid)
    page.locator('.wave-report-archive-pages > summary').click()
    links=page.locator('.wave-report-archive-files a')
    if invalid:
        assert links.count()==0 and 'indisponíveis' in page.locator('.wave-report-archive-files').inner_text()
    else:
        assert links.count()==3
        assert 'status interno pode ser anterior' in page.locator('.wave-report-archive-files').inner_text()
        for link in links.all():
            assert link.get_attribute('href').startswith('/api/waves/64/report/archive/file?cursor=signed-')
            assert link.get_attribute('target')=='_blank'and 'noreferrer'in link.get_attribute('rel')
        assert '1234567890123456789 bytes' in links.first.inner_text()
    assert 'não é o relatório completo' in page.locator('a[download="wave-64-report.json"]').inner_text()
    choose_tasks(page)
    assert page.evaluate('calls.length')==0


def test_initial_catalog_is_paged_and_prototype_paths_never_read_inherited_values(page):
    page.evaluate('''() => {
      document.querySelector('.wave-report-archive-pages').remove();
      data.extra=Array.from({length:45},()=>'<start>');
      data.archive_pages.collections=[];data.archive_pages.texts=data.extra.map((_,i)=>({field:'report_json',path:['extra',i],
        node_id:100+i,total_chars:100,returned_chars:7,cursor:'extra-'+i}));RaijinWaveReportArchivePages.attach(data);
    }''')
    page.locator('.wave-report-archive-pages > summary').click()
    assert page.locator('.wave-report-archive-catalog button').count()==20
    page.get_by_role('button',name='Mais referências',exact=True).click()
    assert page.locator('.wave-report-archive-catalog button').count()==20
    page.get_by_role('button',name='Mais referências',exact=True).click()
    assert page.locator('.wave-report-archive-catalog button').count()==5 and page.evaluate('calls.length')==0
    page.evaluate('''() => {document.querySelector('.wave-report-archive-pages').remove();
      data.archive_pages.texts[0].path=['__proto__','polluted'];Object.prototype.polluted='<start>';
      RaijinWaveReportArchivePages.attach(data);delete Object.prototype.polluted;}''')
    page.locator('.wave-report-archive-pages > summary').click()
    assert 'incompatível' in status(page).inner_text() and page.locator('.wave-report-archive-catalog button').count()==0


@pytest.mark.parametrize('width,height,name',[(1460,960,'desktop'),(390,844,'mobile')])
def test_saved_page_controls_and_long_unbroken_values_fit_real_modal(page,width,height,name):
    page.evaluate("data.tasks[1].kind='LongSavedValueWithoutSpaces'.repeat(80)")
    choose_tasks(page);apply_theme(page,width,height)
    bounds=page.locator('#wave-report-content').bounding_box()
    root=page.locator('.wave-report-archive-pages')
    for node in [root,*root.locator('button').all()]:
        box=node.bounding_box()
        assert box is not None and bounds['x']-1<=box['x']and box['x']+box['width']<=bounds['x']+bounds['width']+1
    assert root.evaluate('node=>node.scrollWidth<=node.clientWidth+1')
    page.screenshot(path=f'/tmp/raijin-saved-archive-pages-{name}.png')


def test_english_archive_controls_match_console_locale_without_fetch(page):
    page.evaluate('''() => {document.querySelector('.wave-report-archive-pages').remove();window.raijinLocale=()=> 'en-US';
      RaijinWaveReportArchivePages.attach(data);}''')
    page.locator('.wave-report-archive-pages > summary').click()
    page.get_by_role('button',name='Collection: ["tasks"]',exact=True).click()
    assert page.get_by_role('button',name='Next page',exact=True).is_visible()
    assert 'Saved evidence' in page.locator('.wave-report-archive-pages > summary').inner_text()
    assert page.evaluate('calls.length')==0
