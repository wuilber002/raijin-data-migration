"""Persisted operational timing is formatted live, never recomputed by locale."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser
from test_wave_report_metadata_locale_browser import metadata, open_report, install_metadata

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_summary(page):
    html = Path('app/static/index.html').read_text()
    date = next(line for line in html.splitlines() if line.startswith('function reportDate('))
    start = html.index('function renderWaveReportSummary(reportData)')
    page.add_script_tag(content=date+'\n'+html[start:html.index('\nfunction restoreDiagnosisMessage(',start)])
    page.evaluate("""() => {
      payload.summary={transfer_time_basis:'VIRTUAL_LANE',transfer_elapsed_seconds:3600,
        transfer_started_at:'2026-12-04T04:00:00Z',transfer_completed_at:'2026-12-04T05:00:00Z',
        worker_effort_seconds:7200,transferred_files:1233,transferred_bytes:1234567890};
      Object.assign(payload.restore_timing,{requested_at:'2026-12-04T03:00:00Z',
        first_available_at:'2026-12-04T04:00:00Z',last_available_at:'2026-12-04T05:00:00Z',
        restore_elapsed_seconds:7200,available_objects:1234,requested_objects:1234});
      payload.continuous_lane={bytes_transferred:1234567890,segments:[1,2].map(slot=>({
        worker_slot:slot,started_at:'2026-12-04T04:00:00Z',completed_at:'2026-12-04T05:00:00Z',
        bytes_transferred:617283945}))};
      const original=window.report;
      window.report=async id=>{const data=await original(id);if(data)renderWaveReportSummary(data);return data};
    }""")
    return page


@pytest.fixture
def operational(metadata):
    return install_summary(metadata)


def summary(page):
    return page.locator('.wave-report-operational-summary')


@pytest.mark.parametrize('width', [390,1440])
@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('basis', ['VIRTUAL_LANE','FILE_CALENDAR'])
def test_timing_values_and_expanded_segments_switch_in_place(operational, width, initial, target, basis):
    page = operational
    page.set_viewport_size({'width':width,'height':900})
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    page.evaluate('(basis)=>payload.summary.transfer_time_basis=basis',basis)
    open_report(page)
    root = summary(page)
    details = root.locator('details')
    details.locator('summary').click()
    before = page.evaluate('JSON.stringify(payload)')
    export = page.locator('#wave-report-content a[download="wave-64-report.json"]').get_attribute('href')
    page.evaluate("""()=>{window.retainedSummaryNodes=[
      document.querySelector('.wave-report-operational-summary'),
      document.querySelector('.wave-report-operational-summary table'),
      document.querySelector('.wave-report-operational-summary details'),
      document.querySelector('.wave-report-operational-summary .help')]}""")
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert page.evaluate("""()=>retainedSummaryNodes.every((node,index)=>node===[
      document.querySelector('.wave-report-operational-summary'),
      document.querySelector('.wave-report-operational-summary table'),
      document.querySelector('.wave-report-operational-summary details'),
      document.querySelector('.wave-report-operational-summary .help')][index])""")
    assert details.locator('summary').evaluate('(node)=>node===document.activeElement&&node.parentElement.open')
    assert root.locator('h3').inner_text() == page.evaluate("t('waveOperationalSummary.title')")
    key = 'virtualDuration' if basis == 'VIRTUAL_LANE' else 'operationalDuration'
    assert page.evaluate("(key)=>t('waveOperationalSummary.'+key)",key) in root.locator('th').first.inner_text()
    rows = root.locator('tr')
    assert rows.nth(0).locator('td').all_text_contents() == page.evaluate('[duration(3600),duration(7200)]')
    assert rows.nth(2).locator('td').first.inner_text() == page.evaluate('duration(7200)')
    assert rows.nth(2).locator('td').last.inner_text() == ('1,233 / 1,234' if target=='en' else '1.233 / 1.234')
    assert rows.nth(3).locator('td').first.inner_text() == ('1.15 GB / 1.15 GB' if target=='en' else '1,15 GB / 1,15 GB')
    assert rows.nth(3).locator('td').last.inner_text() == ('1,234 / 1,234' if target=='en' else '1.234 / 1.234')
    assert page.evaluate("new Date(payload.summary.transfer_started_at).toLocaleString(raijinLocale())") in rows.nth(1).inner_text()
    assert ('588.69 MB' if target=='en' else '588,69 MB') in details.locator('li').first.inner_text()
    assert details.locator('li').count() == 2
    assert page.locator('#wave-report-content a[download="wave-64-report.json"]').get_attribute('href') == export
    assert page.evaluate('JSON.stringify(payload)') == before
    assert page.evaluate('calls.length') == 1
    assert root.locator('[title]:not([title=""])').count() == 0
    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('basis', ['VIRTUAL_LANE','FILE_CALENDAR'])
@pytest.mark.parametrize('index', [0,1,2])
def test_open_timing_help_relocalizes_without_losing_its_owner(operational, initial, target, basis, index):
    page = operational
    page.set_viewport_size({'width':390,'height':900})
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    page.evaluate('(basis)=>payload.summary.transfer_time_basis=basis',basis)
    open_report(page)
    icon = summary(page).locator('.help').nth(index)
    icon.focus()
    page.locator('#raijin-context-tooltip').wait_for(state='visible')
    page.evaluate('(locale)=>setLanguage(locale)',target)
    key = ['virtualHelp' if basis=='VIRTUAL_LANE' else 'calendarHelp','restoreHelp','effortHelp'][index]
    expected = page.evaluate("(key)=>t('waveOperationalSummary.'+key)",key)
    assert icon.evaluate('(node)=>node===document.activeElement')
    assert icon.get_attribute('data-help') == expected
    assert icon.get_attribute('aria-description') == expected
    tooltip = page.locator('#raijin-context-tooltip')
    assert expected in ' '.join(tooltip.inner_text().split())
    box = tooltip.bounding_box()
    assert box and box['x']>=0 and box['x']+box['width']<=390
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('restore,effort', [(None,0),(0,0),(7200,7200)])
def test_empty_intervals_and_zero_values_keep_existing_meaning(operational, initial, target, restore, effort):
    page = operational
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    page.evaluate("""([restore,effort])=>{
      payload.restore_timing.restore_elapsed_seconds=restore;
      payload.summary.worker_effort_seconds=effort;
      payload.summary.transfer_elapsed_seconds=restore===0?0:3600;
      payload.continuous_lane.segments=[];
    }""",[restore,effort])
    open_report(page)
    page.evaluate('(locale)=>setLanguage(locale)',target)
    root = summary(page)
    assert root.locator('details').count() == 0
    assert page.evaluate("t('waveOperationalSummary.empty')") in root.inner_text()
    expected = page.evaluate("value=>value===null?t('waveOperationalSummary.inProgress'):duration(value)",restore)
    assert root.locator('tr').first.locator('td').last.inner_text() == expected
    assert root.locator('tr').first.locator('td').first.inner_text() == page.evaluate('(value)=>duration(value)',0 if restore==0 else 3600)
    assert root.locator('tr').nth(2).locator('td').first.inner_text() == (page.evaluate('duration(7200)') if effort else '—')
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_failed_refresh_keeps_operational_context_and_localizes_cached_values(operational, initial, target):
    page = operational
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    open_report(page)
    root = summary(page)
    root.locator('details > summary').click()
    page.evaluate('()=>{window.refresh=report(64).catch(()=>null)}')
    page.wait_for_function('calls.length===2')
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert root.locator('details').evaluate('(node)=>node.open')
    assert root.locator('h3').inner_text() == page.evaluate("t('waveOperationalSummary.title')")
    page.evaluate("calls[1].reject(new Error('Private read detail'))")
    page.wait_for_function("document.querySelector('[data-report-status]').classList.contains('warning')")
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    assert root.locator('h3').inner_text() == page.evaluate("t('waveOperationalSummary.title')")
    assert root.locator('details').evaluate('(node)=>node.open')
    assert summary(page).count() == 1
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_incompatible_summary_does_not_replace_the_valid_view(operational, initial, target):
    page = operational
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    open_report(page)
    page.evaluate("""()=>{
      window.retainedTiming=document.querySelector('.wave-report-operational-summary');
      try{renderWaveReportSummary({...payload,continuous_lane:{segments:'invalid'}})}catch(error){window.summaryFailure=error.message}
    }""")
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert summary(page).evaluate('(node)=>node===retainedTiming')
    assert page.evaluate('Boolean(summaryFailure)')
    assert summary(page).locator('h3').inner_text() == page.evaluate("t('waveOperationalSummary.title')")
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('locale', ['en','pt'])
def test_late_catalog_localizes_the_retained_summary_without_reading_again(shell, locale):
    page = shell
    page.evaluate('(locale)=>setLanguage(locale)',locale)
    install_metadata(page,delayed=True)
    install_summary(page)
    open_report(page)
    root = summary(page)
    assert 'waveOperationalSummary.' not in root.inner_text()
    root.locator('details > summary').click()
    page.evaluate('resolveReportCatalog()')
    assert root.locator('h3').inner_text() == page.evaluate("t('waveOperationalSummary.title')")
    assert root.locator('details > summary').evaluate('(node)=>node===document.activeElement&&node.parentElement.open')
    assert page.evaluate('calls.length') == 1
