"""Static report origin/freshness, with no polling or recomputation hooks."""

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
        page.set_content('<div id="wave-report-content"><p id="totals">2.402 objetos · 5 TB</p></div>')
        page.add_style_tag(content=re.search(r'<style>(.*?)</style>', Path('app/static/index.html').read_text(), re.S).group(1))
        page.evaluate('''() => {
          window.calls=[];window.report=async id=>{calls.push(id);
            if(window.replaceReport)document.querySelector('#wave-report-content').replaceChildren();return data};
          window.data={wave_id:64,report_publication:{protocol:1,wave_id:64,kind:'CURRENT',source_version:44,
            sampled_at:'2026-12-04T03:00:00+00:00'},read_model:{availability:'AVAILABLE',reason_codes:[],
              version:44,generation:'a'.repeat(32)}};
          window.api=()=>{throw Error('Notice must not fetch')};
        }''')
        install_freshness(page)
        page.add_script_tag(content=Path('app/static/wave-report-publication.js').read_text())
        yield page
        browser.close()


def test_current_notice_has_persisted_point_and_no_query_or_duplicate(page):
    page.evaluate('RaijinWaveReportPublication.attach(data)')
    page.evaluate('RaijinWaveReportPublication.attach(data)')
    note = page.locator('.wave-report-publication-note')
    assert note.count() == 1 and 'Relatório persistido' not in note.inner_text()
    details = note.locator('.help').get_attribute('data-popup-text')
    assert note.locator('[data-sampled-at]').get_attribute('data-sampled-at') == '2026-12-04T03:00:00+00:00'
    assert 'Versão de origem: 44' in details
    assert 'não os recalcula' in details and page.evaluate('calls.length') == 0
    assert page.locator('#totals').inner_text() == '2.402 objetos · 5 TB'
    assert note.evaluate('node=>getComputedStyle(node).position') == 'static'


def test_saved_report_keeps_historical_context_but_moves_timestamp_to_help(page):
    page.evaluate("data.report_publication.kind='SAVED';RaijinWaveReportPublication.attach(data)")
    note = page.locator('.wave-report-publication-note')
    assert 'não representa o processamento atual' in note.inner_text()
    assert 'Consolidado em' not in note.inner_text()
    assert 'Versão de origem: 44' in note.locator('.help').get_attribute('data-popup-text')
    page.evaluate("""() => {window.raijinLocale=()=> 'en-US';
        document.dispatchEvent(new Event('raijin:language-changed'))}""")
    assert 'not current processing' in note.inner_text() and '2026' not in note.inner_text()
    assert 'Consolidated at' in note.locator('.help').get_attribute('aria-label')
    assert page.evaluate('calls.length') == 0


def test_stale_historical_notice_is_explicit_and_reason_is_not_html(page):
    page.evaluate('''() => {data.report_publication.kind='SAVED';data.read_model={availability:'STALE',
      reason_codes:['<img id="unsafe-provenance" src=x>']};RaijinWaveReportPublication.attach(data)}''')
    note = page.locator('.wave-report-publication-note')
    assert 'histórico preservado' in note.inner_text() and 'não representa o processamento atual' in note.inner_text()
    assert 'última publicação válida' in note.inner_text()
    assert page.locator('#unsafe-provenance').count() == 0
    assert '<img' in note.locator('.warning').get_attribute('data-popup-text')
    assert note.locator('.warning').get_attribute('title') is None


def test_language_change_updates_stale_notice_without_reading_again(page):
    page.evaluate("""() => {
      data.read_model.availability='STALE';
      RaijinWaveReportPublication.attach(data);
      RaijinWaveReportPublication.publication({kind:'RESYNC'});
      window.raijinLocale=()=> 'en-US';
      document.dispatchEvent(new CustomEvent('raijin:language-changed'));
    }""")
    note=page.locator('.wave-report-publication-note')
    assert 'showing the last valid publication' in note.inner_text()
    assert 'may have changed' in note.inner_text()
    assert note.get_by_role('button',name='Refresh report').is_visible()
    assert page.evaluate('calls.length') == 0


def test_wrapper_uses_the_same_response_and_legacy_has_no_added_notice(page):
    page.evaluate('report(64)')
    assert page.evaluate('calls') == [64]
    assert page.locator('.wave-report-publication-note').count() == 1
    page.evaluate('''() => {document.querySelector('.wave-report-publication-note').remove();
      RaijinWaveReportPublication.attach({wave_id:64})}''')
    assert page.locator('.wave-report-publication-note').count() == 0


def test_english_mobile_notice_remains_in_layout_and_visible_with_long_reason(page):
    page.evaluate('''() => {raijinLocale=()=> 'en-US';data.read_model.availability='STALE';
      RaijinWaveReportPublication.attach(data)}''')
    page.set_viewport_size({'width': 390, 'height': 844})
    assert 'last valid publication' in page.locator('.wave-report-publication-note').inner_text()
    assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
    page.screenshot(path='/tmp/raijin-report-publication-mobile.png', full_page=True)


def test_new_publication_offers_explicit_reread_without_losing_opened_details(page):
    page.evaluate('RaijinWaveReportPublication.attach(data)')
    page.evaluate('''() => {
      for(const change of [
        {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'wave-report',wave_id:65,version:50},
        {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'wave-cost',wave_id:64,version:50},
        {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'wave-report',wave_id:64,version:44}
      ])RaijinWaveReportPublication.publication(change);
    }''')
    assert 'mais nova' not in page.locator('.wave-report-publication-note').inner_text()
    page.evaluate('''() => {for(let i=0;i<10;i++)RaijinWaveReportPublication.publication({
      kind:'CONSOLE_PROJECTION_PUBLISHED',family:'wave-report',wave_id:64,version:45,generation:'a'.repeat(32)})}''')
    assert 'mais nova' in page.locator('.wave-report-publication-note').inner_text()
    assert page.locator('.wave-report-publication-note').count() == 1
    assert page.evaluate('calls.length') == 0
    assert page.locator('#totals').inner_text() == '2.402 objetos · 5 TB'
    page.evaluate('''() => {window.replaceReport=true;data.read_model.version=45;data.report_publication.source_version=45}''')
    page.get_by_role('button', name='Atualizar relatório').click()
    assert page.evaluate('calls') == [64]
    assert 'Versão de origem: 45' in page.locator('.wave-report-publication-note .help').get_attribute('data-popup-text')
    assert 'mais nova' not in page.locator('.wave-report-publication-note').inner_text()


def test_generation_resync_offers_reread_even_with_lower_version_and_hidden_is_silent(page):
    page.evaluate('''() => {const modal=document.createElement('div');modal.id='wave-report-modal';
      document.body.append(modal);modal.append(document.querySelector('#wave-report-content'));
      RaijinWaveReportPublication.attach(data);
      RaijinWaveReportPublication.publication({kind:'RESYNC',generation:'a'.repeat(32)});
    }''')
    assert 'mais nova' not in page.locator('.wave-report-publication-note').inner_text()
    page.evaluate("document.querySelector('#wave-report-modal').classList.add('hidden')")
    page.evaluate("RaijinWaveReportPublication.publication({kind:'RESYNC',generation:'b'.repeat(32)})")
    assert 'mais nova' not in page.locator('.wave-report-publication-note').inner_text()
    page.evaluate("document.querySelector('#wave-report-modal').classList.remove('hidden')")
    page.evaluate("RaijinWaveReportPublication.publication({kind:'RESYNC',generation:'b'.repeat(32),version:1})")
    assert 'mais nova' in page.locator('.wave-report-publication-note').inner_text()
    assert page.evaluate('calls.length') == 0


@pytest.mark.parametrize('version,expected', [(44, False), (45, True)])
def test_wave_notice_during_initial_read(page, version, expected):
    page.add_script_tag(content=Path('app/static/console-publication-refresh.js').read_text())
    page.evaluate("""version=>{
      window.result=report(64);
      RaijinPublicationRefresh.refresh([64,65].map(wave_id=>({kind:'CONSOLE_PROJECTION_PUBLISHED',
        family:'wave-report',wave_id,version:wave_id===64?version:99,generation:'a'.repeat(32)})),{view:'queue'});
    }""", version)
    assert page.evaluate('result')
    assert ('mais nova' in page.locator('.wave-report-publication-note').inner_text()) == expected
    assert page.evaluate('calls') == [64]


def test_unknown_resync_offers_check_without_asserting_new_version(page):
    page.evaluate("RaijinWaveReportPublication.attach(data);RaijinWaveReportPublication.publication({kind:'RESYNC'})")
    text = page.locator('.wave-report-publication-note').inner_text()
    assert 'pode ter mudado' in text
    assert 'Há uma publicação mais nova' not in text
    assert page.evaluate('calls.length') == 0


def test_sse_dispatch_only_notifies_the_report_without_background_fetch(page):
    page.evaluate('''() => {RaijinWaveReportPublication.attach(data);window.apiReadCache=new Map();
      window.context={view:'migrations',projectId:3,sourceId:34};}''')
    page.add_script_tag(content=Path('app/static/console-publication-refresh.js').read_text())
    count = page.evaluate('''() => RaijinPublicationRefresh.refresh([{
      kind:'CONSOLE_PROJECTION_PUBLISHED',family:'wave-report',wave_id:64,source_id:34,
      migration_project_id:3,version:45,generation:'a'.repeat(32)}],context)''')
    assert count == 0 and page.evaluate('calls.length') == 0
    assert 'mais nova' in page.locator('.wave-report-publication-note').inner_text()


def test_failed_manual_reread_keeps_the_previous_document_and_can_retry(page):
    page.evaluate('''() => {RaijinWaveReportPublication.attach(data);
      window.report=async()=>{throw Error('local test failure')};}''')
    page.get_by_role('button', name='Atualizar relatório').click()
    assert 'versão aberta preservada' in page.locator('.wave-report-publication-note').inner_text()
    assert page.get_by_role('button', name='Atualizar relatório').is_enabled()
    assert page.locator('#totals').inner_text() == '2.402 objetos · 5 TB'
