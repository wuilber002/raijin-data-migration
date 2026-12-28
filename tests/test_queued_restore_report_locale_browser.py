"""Queued restore history repaints labels without replacing report evidence."""
import os
from pathlib import Path
import pytest
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser
from test_wave_report_metadata_locale_browser import metadata, install_metadata

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_queued(page):
    html = Path('app/static/index.html').read_text()
    start = html.index('function restoreAvailabilityMarkup(')
    page.add_script_tag(content=html[start:html.index('function renderWaveReportSummary(', start)])
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('function closeWaveRestoreModal(')))
    for asset in ['s3-tier-icon.js','s3-tier-chart.js','wave-report-tiers.js']:
        page.add_script_tag(path='app/static/'+asset)
    page.evaluate("""()=>{
      window.raijinConsoleRole='OPERATOR';
      window.restorePayload={wave_id:64,objects:1234,restore_requirement:{required:true,archive_objects:1234},
        storage_tiers:[{storage_class:'GLACIER',objects:1234,bytes:1234567890,transferred_objects:621}],
        restore_timing:{requested_at:'2026-12-24T00:00:00Z',first_available_at:'2026-12-25T01:00:00Z',
          last_available_at:'2026-12-25T02:00:00Z',requested_objects:1234,available_objects:1234,
          restore_elapsed_seconds:93600,earliest_expiry_at:'2026-12-28T00:00:00Z',
          latest_expiry_at:'2026-12-29T00:00:00Z'},
        polling:{state:'FAILED',error:'Falhou',method:'Carregando…',head_requests:1234,last_checked_objects:1233,
          last_elapsed_seconds:60,elapsed_seconds:3600,throttle_retries:2},
        restore_attempts:[{id:1234,submission:'Salvar',status:'Carregando…',job_id:'<img id="queued-injection">',
          succeeded:1233,expected:1234,failed:1,failure_summary:'Falhou'},
          {id:1235,submission:'AWS_ACCEPTED',status:'Complete',succeeded:1,expected:1,failed:0}]};
      window.livePayload={waves:[{wave_id:64,source_id:34,status:'RESTORING',total_files:1234,
        transferred_files:621,total_bytes:1234567890,transferred_bytes:617283945,restore:{}}]};
    }""")
    page.add_script_tag(path='app/static/queued-restore.js')
    return page


def open_queued(page):
    page.evaluate('()=>{window.queuedOpen=raijinQueuedRestore.open(64)}')
    page.wait_for_function('calls.length===2')
    page.evaluate("""()=>{
      calls.find(call=>call.path.includes('/transfer-queue')).resolve(livePayload);
      calls.find(call=>call.path.includes('/waves/64/report')).resolve(restorePayload);
    }""")
    page.evaluate('()=>queuedOpen')
    page.locator('#queued-restore-attempts').wait_for()


@pytest.mark.parametrize('width', [390,1440])
@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
def test_history_keeps_nodes_focus_selection_and_technical_data(metadata, width, initial, target):
    page = install_queued(metadata)
    page.set_viewport_size({'width':width,'height':900})
    page.evaluate('(language)=>setLanguage(language)', initial)
    open_queued(page)
    root = page.locator('#queued-restore-report')
    summary = root.locator('summary')
    summary.click()
    summary.focus()
    page.evaluate("""()=>{
      window.historyNodes=[...document.querySelectorAll('#queued-restore-attempts,#queued-restore-attempts *')];
      window.historyProvider=document.querySelector('#queued-restore-attempts code').firstChild;
      const range=document.createRange();range.selectNodeContents(historyProvider);
      const selection=getSelection();selection.removeAllRanges();selection.addRange(range);
      window.queuedBefore=JSON.stringify(restorePayload);
      window.retainedQueuedTiers=document.querySelector('#queued-restore-report .wave-tiers');
    }""")
    page.evaluate('(language)=>setLanguage(language)', target)
    assert page.evaluate('historyNodes.every(node=>node.isConnected)')
    assert summary.evaluate('(node)=>node===document.activeElement&&node.parentElement.open')
    assert page.evaluate('historyProvider===document.querySelector("#queued-restore-attempts code").firstChild')
    assert page.evaluate('getSelection().toString()') == '<img id="queued-injection">'
    assert page.locator('#queued-injection').count() == 0
    assert 'Salvar' in root.inner_text() and 'Carregando…' in root.inner_text() and 'Falhou' in root.inner_text()
    assert summary.inner_text() == page.evaluate("t('queuedRestore.attemptHistory',{count:fmt(2)})")
    assert page.evaluate("t('queuedRestore.attemptCounts',{accepted:fmt(1233),expected:fmt(1234),failed:fmt(1)})") in root.inner_text()
    assert page.evaluate("new Date(restorePayload.restore_timing.requested_at).toLocaleString(raijinLocale())") in root.inner_text()
    assert page.evaluate("t('queuedRestore.throttleRetries')") in root.inner_text()
    assert page.evaluate("t('queuedRestore.totalRequests',{count:fmt(1234),duration:duration(3600)})") in root.inner_text()
    assert page.evaluate('retainedQueuedTiers===document.querySelector("#queued-restore-report .wave-tiers")')
    assert page.evaluate('JSON.stringify(restorePayload)===queuedBefore&&calls.length===2')


@pytest.mark.parametrize('target', ['en','pt'])
@pytest.mark.parametrize('mode', ['partial','complete','standard','empty'])
def test_restore_facts_keep_completion_and_empty_state_rules(metadata, target, mode):
    page = install_queued(metadata)
    page.evaluate("""mode=>{
      if(mode==='partial')restorePayload.restore_timing.available_objects=1000;
      if(mode==='standard')restorePayload.restore_requirement.required=false;
      if(mode==='empty'){
        restorePayload.restore_requirement={};restorePayload.restore_timing={};
        restorePayload.restore_attempts=[];restorePayload.polling=null;
      }
    }""", mode)
    page.evaluate('()=>{window.queuedOpen=raijinQueuedRestore.open(64)}')
    page.wait_for_function('calls.length===2')
    page.evaluate("""()=>{
      calls.find(call=>call.path.includes('/transfer-queue')).resolve(livePayload);
      calls.find(call=>call.path.includes('/waves/64/report')).resolve(restorePayload);
    }""")
    page.evaluate('()=>queuedOpen')
    page.evaluate('(language)=>setLanguage(language)', target)
    root = page.locator('#queued-restore-report')
    key = {'partial':'unconfirmed','complete':'restoreTime','standard':'restoreNotRequired','empty':'noEvidence'}[mode]
    assert page.evaluate("key=>t('queuedRestore.'+key)", key) in root.inner_text()
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('result', ['resolve','reject'])
def test_report_history_has_readable_fallbacks_before_catalog_readiness(shell, result):
    install_metadata(shell, delayed=True)
    page = install_queued(shell)
    open_queued(page)
    summary = page.locator('#queued-restore-attempts summary')
    assert summary.inner_text() == 'Restore attempt history (2)'
    page.evaluate("()=>"+('resolveReportCatalog()' if result == 'resolve' else 'rejectReportCatalog()'))
    expected = page.evaluate("t('queuedRestore.attemptHistory',{count:fmt(2)})") if result == 'resolve' else 'Restore attempt history (2)'
    assert summary.inner_text() == expected
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('target', ['en','pt'])
@pytest.mark.parametrize('failure', ['reject','invalid-attempt'])
def test_failed_report_refresh_keeps_valid_history_and_locale(metadata, target, failure):
    page = install_queued(metadata)
    open_queued(page)
    page.evaluate("""()=>{
      window.priorQueuedHistory=document.querySelector('#queued-restore-attempts');
      window.queuedRefresh=raijinQueuedRestore.open(64);
    }""")
    page.wait_for_function('calls.length===4')
    page.evaluate("""()=>{
      calls.slice(2).find(call=>call.path.includes('/transfer-queue')).resolve(livePayload);
    }""")
    if failure == 'reject':
        page.evaluate("""()=>{
          calls.slice(2).find(call=>call.path.includes('/waves/64/report')).reject(
            Object.assign(Error('provider failure'),{status:403}));
        }""")
    else:
        page.evaluate("""()=>{
          calls.slice(2).find(call=>call.path.includes('/waves/64/report')).resolve(
            {...restorePayload,restore_attempts:[null]});
        }""")
    page.evaluate('()=>queuedRefresh')
    page.evaluate('(language)=>setLanguage(language)', target)
    assert page.evaluate('priorQueuedHistory===document.querySelector("#queued-restore-attempts")')
    assert page.locator('#queued-restore-attempts summary').inner_text() == page.evaluate(
        "t('queuedRestore.attemptHistory',{count:fmt(2)})")
    assert page.evaluate('calls.length') == 4


@pytest.mark.parametrize('target', ['en','pt'])
def test_long_provider_identifiers_wrap_without_truncation(metadata, target):
    page = install_queued(metadata)
    page.set_viewport_size({'width':390,'height':900})
    identifier = 'private-job-' + 'a' * 500
    page.evaluate("""value=>{
      restorePayload.restore_attempts[0].job_id=value;
      restorePayload.restore_attempts[0].failure_summary=value;
    }""", identifier)
    open_queued(page)
    page.locator('#queued-restore-attempts summary').click()
    page.evaluate('(language)=>setLanguage(language)', target)
    root = page.locator('#queued-restore-report')
    assert root.locator('code').first.text_content() == identifier
    assert root.locator('small').first.text_content() == identifier
    assert root.evaluate('(node)=>node.scrollWidth<=node.clientWidth+1')
    assert page.evaluate('calls.length') == 2
