"""Frozen failure previews in Chromium; no automatic query or cloud access."""

import os
from pathlib import Path
import re

import pytest

from console_freshness_browser import install_freshness

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in local Chromium')


@pytest.fixture
def page():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="wave-report-modal"><div id="wave-report-content"><p id="totals">63 falhas</p>'
            '<section class="transfer-failure-evidence">legacy preview</section></div></div>')
        source = Path('app/static/index.html').read_text()
        page.add_style_tag(content=re.search(r'<style>(.*?)</style>', source, re.S).group(1))
        page.evaluate('''() => {
          window.calls=[]; window.reopens=[]; window.report=async id=>{reopens.push(id);return data};
          window.ref=n=>'reference-'+n+'.'+'a'.repeat(64);
          window.group=n=>({representative_id:n,objects:2,sample_queue_item_ids:[n],signature:'b'.repeat(64),complete:false,
            evidence:{message:'<img id="unsafe-failure" src=x>',tail:'preview'},
            evidence_file:{cursor:ref(n),filename:`wave-64-failure-${n}.json`,size_bytes:'150000000000000001',media_type:'application/json'}});
          window.point={protocol:2,wave_id:64,generation:'c'.repeat(32),source_version:44,sampled_at:'2026-12-04T03:00:00+00:00',
            sample_size:30,group_count:15,limit:2,next:ref('next')};
          window.data={wave_id:64,transfer_failure_evidence:[group(30),group(29)],failure_pages:point};
          window.more={...point,items:[group(28),group(27)],next:null};
          window.api=async(path,options)=>{calls.push({path,signal:options.signal});return more};
        }''')
        install_freshness(page)
        page.add_script_tag(content=Path('app/static/wave-report-failure-pages.js').read_text())
        page.evaluate('RaijinWaveReportFailurePages.attach(data)')
        yield page
        browser.close()


def panel(page): return page.locator('.wave-report-failure-pages')
def status(page): return panel(page).locator('[role="status"]')
def next_button(page): return panel(page).get_by_role('button', name='Próxima página de falhas', exact=True)


def test_initial_page_has_dated_partial_evidence_safe_text_and_exact_complete_file_links(page):
    assert page.evaluate('calls.length') == 0
    assert panel(page).locator('.wave-report-failure-group').count() == 2
    assert 'Últimos 30' in panel(page).inner_text() and 'Não representa todo o inventário' in panel(page).inner_text()
    expected = page.evaluate("new Date(point.sampled_at).toLocaleString('pt-BR')")
    assert expected not in panel(page).inner_text()
    assert f'Consolidado em {expected}' in panel(page).locator('[data-freshness]').get_attribute('data-popup-text')
    assert 'Prévia parcial' in panel(page).inner_text() and '150.000.000.000.000.001 bytes' in panel(page).inner_text()
    assert page.locator('#unsafe-failure').count() == 0
    assert '<img' in panel(page).locator('pre').first.inner_text()
    link = panel(page).get_by_role('link').first
    assert link.get_attribute('href').startswith('/api/waves/64/report/failures/file?cursor=reference-30.')
    assert link.get_attribute('download') == 'wave-64-failure-30.json'
    assert page.locator('.transfer-failure-evidence').count() == 0
    assert page.locator('#totals').inner_text() == '63 falhas'


def test_grouped_preview_keeps_both_downloads(page):
    page.add_script_tag(path='app/static/s3-tier-chart.js')
    page.add_script_tag(path='app/static/wave-report-tiers.js')
    page.evaluate("""() => {
      document.querySelector('.wave-report-failure-pages').remove();
      RaijinWaveReportFailurePages.attach(data);
    }""")
    assert panel(page).locator('.wave-report-failure-group').count() == 1
    assert '4 objeto' in panel(page).locator('h4').inner_text()
    assert panel(page).locator('a[download]').count() == 2


def test_hidden_tab_does_not_start_failure_page_and_collapse_restores_status(page):
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.evaluate("""() => {
      window.hiddenState=true;
      Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
    }""")
    prior = status(page).inner_text()
    next_button(page).click()
    assert 'Carregando' in status(page).inner_text()
    assert page.evaluate('calls.length') == 0
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function('calls.length===1')
    panel(page).locator('summary').first.click()
    page.wait_for_function('calls[0].options.signal.aborted')
    panel(page).locator('summary').first.click()
    assert status(page).inner_text() == prior
    assert next_button(page).is_enabled()


def test_explicit_next_and_cached_previous_keep_parent_summary_without_refetch(page):
    next_button(page).click()
    page.wait_for_function("document.querySelector('.wave-report-failure-pages [role=status]').textContent.includes('Página 2')")
    assert page.evaluate("calls[0].path.startsWith('/api/waves/64/report/failures/page?cursor=reference-next.') && calls[0].path.endsWith('&limit=2')")
    assert '28' in panel(page).inner_text() and next_button(page).is_disabled()
    panel(page).get_by_role('button', name='Página anterior de falhas', exact=True).click()
    assert 'Página 1' in status(page).inner_text() and '30' in panel(page).inner_text()
    assert page.evaluate('calls.length') == 1
    assert page.locator('#totals').inner_text() == '63 falhas'


def test_failure_page_uses_coordinated_read_and_accepts_late_response(page):
    page.evaluate('''()=>{window.raijinLocale=()=> 'pt-BR';window.timers={};const original=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>[120000,300000].includes(ms)?(timers[ms]=fn,ms):original(fn,ms,...args);
      window.api=(path,options)=>new Promise(resolve=>{window.finish=resolve;window.readOptions=options})}''')
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    next_button(page).click()
    page.wait_for_function('typeof finish === "function"')
    assert page.evaluate('readOptions.readTimeoutMs')==0
    assert page.evaluate('readOptions.managedRead') is True
    assert page.locator('[data-panel-read-progress]').count()==0
    page.evaluate('timers[120000]()')
    assert 'demorando' in page.locator('[data-panel-read-progress]').inner_text()
    page.evaluate('timers[300000]()')
    assert 'continua pendente' in page.locator('[data-panel-read-progress]').inner_text()
    page.evaluate('finish(more)')
    page.wait_for_function("document.querySelector('.wave-report-failure-pages [role=status]').textContent.includes('Página 2')")
    assert page.locator('[data-panel-read-progress]').count()==0


def test_failure_page_keeps_rows_while_waiting_for_server_admission(page):
    page.evaluate('''()=>{window.raijinLocale=()=> 'pt-BR';window.attempts=0;window.retry=null;
      const set=window.setTimeout;Math.random=()=>0;
      window.setTimeout=(fn,ms,...args)=>ms===5000?(retry=fn,set(()=>{},ms)):set(fn,ms,...args);
      window.api=async(path,options)=>{attempts++;window.optionsSeen=options;
        return attempts===1?{raijin_async_read:{state:'WAITING',retry_after_seconds:5}}:more}}''')
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    next_button(page).click()
    page.wait_for_function('typeof retry === "function"')
    assert page.evaluate('optionsSeen.managedRead') is True
    assert '30' in panel(page).inner_text()
    assert next_button(page).is_disabled()
    page.evaluate('retry()')
    page.wait_for_function("document.querySelector('.wave-report-failure-pages [role=status]').textContent.includes('Página 2')")
    assert page.evaluate('attempts')==2


@pytest.mark.parametrize('mode', ['collapse', 'close', 'replace'])
def test_late_response_is_aborted_and_never_renders_into_closed_or_replaced_report(page, mode):
    page.evaluate('''() => {api=(path,options)=>new Promise(resolve=>{window.finish=resolve;window.signal=options.signal})}''')
    next_button(page).click()
    if mode == 'collapse': panel(page).locator('summary').click()
    elif mode == 'close': page.evaluate("document.querySelector('#wave-report-modal').classList.add('hidden')")
    else: page.evaluate("document.querySelector('#wave-report-content').innerHTML='<p>another wave</p>'")
    page.wait_for_function('signal.aborted')
    page.evaluate('finish(more)')
    assert 'Página 2' not in page.locator('#wave-report-content').inner_text()
    if mode == 'collapse':
        panel(page).locator('summary').click()
        assert not next_button(page).is_disabled()


@pytest.mark.parametrize('reason', ['409', 'generation', 'version', 'date', 'wave', 'counts'])
def test_changed_point_keeps_previous_rows_and_requires_explicit_reopen(page, reason):
    page.evaluate('''reason => {
      if(reason==='409')api=async()=>{throw Object.assign(Error('Referência alterada'),{status:409})};
      else {if(reason==='generation')more.generation='d'.repeat(32);if(reason==='version')more.source_version++;
        if(reason==='date')more.sampled_at='2026-12-05T03:00:00+00:00';if(reason==='wave')more.wave_id=65;
        if(reason==='counts')more.group_count++;}
    }''', reason)
    next_button(page).click()
    page.wait_for_function("document.querySelector('.wave-report-failure-pages [role=status]').textContent.toLowerCase().includes('referência') || document.querySelector('.wave-report-failure-pages [role=status]').textContent.includes('ponto')")
    assert next_button(page).is_disabled()
    assert panel(page).locator('.wave-report-failure-group').count() == 2 and '30' in panel(page).inner_text()
    panel(page).get_by_role('button', name='Reabrir relatório', exact=True).click()
    assert page.evaluate('reopens') == [64]


def test_transient_failure_allows_explicit_retry_without_automatic_poll(page):
    page.evaluate("() => {api=async()=>{calls.push('failed');throw Object.assign(Error('Temporariamente indisponível'),{status:503})}}")
    next_button(page).click()
    page.wait_for_function("document.querySelector('.wave-report-failure-pages [role=status]').textContent.includes('Temporariamente')")
    assert not next_button(page).is_disabled() and page.evaluate('calls.length') == 1
    assert panel(page).locator('.wave-report-failure-group').count() == 2


def test_invalid_file_reference_never_becomes_an_arbitrary_download(page):
    page.evaluate("more.items[0].evidence_file.cursor='https://evil.test/download'")
    next_button(page).click()
    page.wait_for_function("document.querySelector('.wave-report-failure-pages [role=status]').textContent.includes('incompatível')")
    assert panel(page).locator('a[href*="evil.test"]').count() == 0
    assert '28' not in panel(page).locator('.wave-report-failure-groups').inner_text()


def test_page_cache_is_bounded_and_first_page_is_always_available(page):
    page.evaluate('''() => {window.sequence=0;api=async(path,options)=>{
      calls.push(path);sequence++;return {...point,items:[group(30-2*sequence),group(29-2*sequence)],next:ref('page-'+sequence)};
    }}''')
    for number in range(2, 8):
        next_button(page).click()
        page.wait_for_function("number=>document.querySelector('.wave-report-failure-pages [role=status]').textContent.startsWith('Página '+number+' ·')", arg=number)
    previous = panel(page).get_by_role('button', name='Página anterior de falhas', exact=True)
    for _ in range(3): previous.click()
    assert previous.is_disabled() and 'Página 4' in status(page).inner_text()
    panel(page).get_by_role('button', name='Primeira página de falhas', exact=True).click()
    assert 'Página 1' in status(page).inner_text() and '30' in panel(page).inner_text()
    assert page.evaluate('calls.length') == 6


def test_legacy_report_keeps_original_evidence_and_wrapper_does_not_duplicate_panel(page):
    page.evaluate('RaijinWaveReportFailurePages.attach(data)')
    assert panel(page).count() == 1
    page.evaluate('''() => {document.querySelector('#wave-report-content').innerHTML='<section class="transfer-failure-evidence">old evidence</section>';
      RaijinWaveReportFailurePages.attach({wave_id:64,transfer_failure_evidence:[group(30)]});}''')
    assert panel(page).count() == 0
    assert page.locator('.transfer-failure-evidence').inner_text() == 'old evidence'


def test_english_small_viewport_and_screenshots(page):
    page.evaluate('''() => {document.querySelector('.wave-report-failure-pages').remove();raijinLocale=()=> 'en-US';
      RaijinWaveReportFailurePages.attach(data);document.body.style.background='#192438';document.body.style.color='#e7eefb';}''')
    assert 'Transfer failures' in panel(page).inner_text() and 'Partial preview' in panel(page).inner_text()
    page.set_viewport_size({'width': 1280, 'height': 900})
    page.screenshot(path='/tmp/raijin-failure-pages-desktop.png', full_page=True)
    page.set_viewport_size({'width': 390, 'height': 844})
    assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
    page.screenshot(path='/tmp/raijin-failure-pages-mobile.png', full_page=True)
