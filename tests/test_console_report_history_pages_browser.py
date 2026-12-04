"""Bounded metadata/text navigation in real local Chromium; no cloud calls."""

import json
import os
import re
from pathlib import Path

import pytest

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
        current.add_script_tag(content=Path('app/static/wave-report-history-pages.js').read_text())
        current.evaluate('RaijinWaveReportHistoryPages.attach(data)')
        current.locator('.wave-report-history-pages > summary').click()
        yield current
        browser.close()


def status(page): return page.locator('.wave-report-history-pages [role="status"]')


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
      return {offset,text:offset?'last chunk':'<img id="unsafe-text" src=x>',next_offset:offset?null:8192,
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


@pytest.mark.parametrize('width,height,name', [(1460, 960, 'desktop'), (390, 844, 'mobile')])
def test_pager_controls_fit_real_console_modal_theme_without_horizontal_clipping(page, width, height, name):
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
