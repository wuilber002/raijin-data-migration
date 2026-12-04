"""Static report origin/freshness, with no polling or recomputation hooks."""

import os
from pathlib import Path
import re

import pytest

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
          window.calls=[];window.report=async id=>{calls.push(id);return data};
          window.data={wave_id:64,report_publication:{protocol:1,wave_id:64,kind:'CURRENT',source_version:44,
            sampled_at:'2026-12-04T03:00:00+00:00'},read_model:{availability:'AVAILABLE',reason_codes:[]}};
          window.api=()=>{throw Error('Notice must not fetch')};
        }''')
        page.add_script_tag(content=Path('app/static/wave-report-publication.js').read_text())
        yield page
        browser.close()


def test_current_notice_has_persisted_point_and_no_query_or_duplicate(page):
    page.evaluate('RaijinWaveReportPublication.attach(data)')
    page.evaluate('RaijinWaveReportPublication.attach(data)')
    note = page.locator('.wave-report-publication-note')
    assert note.count() == 1 and 'Relatório persistido' in note.inner_text()
    assert '2026-12-04T03:00:00+00:00' in note.inner_text() and 'Versão de origem: 44' in note.inner_text()
    assert 'não os recalcula' in note.inner_text() and page.evaluate('calls.length') == 0
    assert page.locator('#totals').inner_text() == '2.402 objetos · 5 TB'
    assert note.evaluate('node=>getComputedStyle(node).position') == 'static'


def test_stale_historical_notice_is_explicit_and_reason_is_not_html(page):
    page.evaluate('''() => {data.report_publication.kind='SAVED';data.read_model={availability:'STALE',
      reason_codes:['<img id="unsafe-provenance" src=x>']};RaijinWaveReportPublication.attach(data)}''')
    note = page.locator('.wave-report-publication-note')
    assert 'histórico preservado' in note.inner_text() and 'não representa o processamento atual' in note.inner_text()
    assert 'última publicação válida' in note.inner_text()
    assert page.locator('#unsafe-provenance').count() == 0
    assert '<img' in note.locator('.warning').get_attribute('title')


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
