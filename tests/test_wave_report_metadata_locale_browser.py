"""Retained report metadata and object samples follow the current locale."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_metadata(page, delayed=False):
    html = Path('app/static/index.html').read_text()
    page.evaluate("""() => {
      window.$=selector=>document.querySelector(selector);
      window.selectedWave='';window.selectedSource=34;window.raijinSelectedProjectId=2;
      window.calls=[];window.openModal=id=>$(id).classList.remove('hidden');
      window.closeModal=id=>$(id).classList.add('hidden');
      window.payload={wave_id:64,status:'TRANSFER_DRAINING',objects:1234,bytes:1234567890,
        object_states:{RESTORED:1234},polling:{state:'RUNNING'},
        tasks:[{id:'9007199254740993',kind:'POLL_RESTORE',state:'READY',attempts:1234,error:'Falhou'},
          {id:408,kind:'POLL_RESTORE',state:'READY',attempts:1,error:'Falhou'}],
        restore_attempts:[{id:'9007199254740993',submission:'Carregando…',job_id:'private-job',
          status:'Active',succeeded:1233,expected:1234,failed:1,completion_evidence:'COMPLETE',
          manifest_key:'Salvar',report_manifest_key:'Carregando…'}],
        restore_timing:{requested_at:'2026-12-04T03:00:00Z',first_available_at:'2026-12-05T06:00:00Z',
          last_available_at:'2026-12-05T12:00:00Z',earliest_expiry_at:'2026-12-07T00:00:00Z',
          latest_expiry_at:'2026-12-08T00:00:00Z',expired_objects:1234},
        integrity:{verified:1233,failed:1,pending:0},
        object_sample:{reference:'APPLIED_REPORT_SAMPLE',order:'OBJECT_ID_ASC',total:1234,
          offset:0,limit:20,items:[{id:1,key:'Salvar',size_bytes:1234567890,state:'Carregando…'}]}};
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
    }""")
    if delayed:
        page.evaluate("""() => {
          window.actualReportTranslator=window.t;window.t=key=>key;
          window.raijinI18nReady=new Promise((resolve,reject)=>{
            window.resolveReportCatalog=()=>{window.t=actualReportTranslator;resolve()};
            window.rejectReportCatalog=()=>reject(new Error('Catalog unavailable'));
          });
        }""")
    for name in ('fmt','bytes'):
        formatter = next(line for line in html.splitlines() if line.startswith('const '+name+' ='))
        page.add_script_tag(content=formatter.replace('const '+name+' =','window.'+name+' =',1))
    page.add_script_tag(path='app/static/duration-format.js')
    page.evaluate('window.duration=RaijinDuration.format')
    page.add_script_tag(path='app/static/console-panel-reads.js')
    start = html.index('function reportContext(id)')
    page.add_script_tag(content=html[start:html.index('function restoreAvailabilityMarkup(',start)])
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('function closeWaveReportModal(')))
    return page


@pytest.fixture
def metadata(shell):
    return install_metadata(shell)


def open_report(page):
    page.evaluate('()=>{window.pendingReport=report(64).catch(()=>null)}')
    page.wait_for_function('calls.length===1')
    page.evaluate('calls[0].resolve(payload)')
    page.locator('.wave-report-metadata-attempts').wait_for()


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('timing', ['in-progress','finished','none'])
def test_report_metadata_updates_in_place_and_preserves_download(metadata, initial, target, timing):
    page = metadata
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    page.evaluate("""timing=>{
      if(timing==='finished')payload.restore_timing.restore_elapsed_seconds=0;
      if(timing==='none')payload.restore_timing={};
    }""",timing)
    open_report(page)
    content = page.locator('#wave-report-content')
    link = content.get_by_role('link')
    link.focus()
    before = link.get_attribute('href')
    snapshot = page.evaluate('JSON.stringify(payload)')
    page.evaluate("""()=>{window.retainedReportNodes=[
      document.querySelector('.wave-report-metadata-attempts'),
      document.querySelector('.wave-report-metadata-tasks'),
      document.querySelector('#wave-object-sample'),
      document.querySelector('#wave-report-content a'),
      document.querySelector('.wave-error-history')]}""")
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert page.evaluate("""()=>retainedReportNodes.every((node,index)=>node===[
      document.querySelector('.wave-report-metadata-attempts'),
      document.querySelector('.wave-report-metadata-tasks'),
      document.querySelector('#wave-object-sample'),
      document.querySelector('#wave-report-content a'),
      document.querySelector('.wave-error-history')][index])""")
    assert link.evaluate('(node)=>node===document.activeElement')
    assert link.get_attribute('href') == before
    assert page.evaluate("JSON.stringify(JSON.parse(decodeURIComponent(document.querySelector('#wave-report-content a').getAttribute('href').split(',')[1])))") == snapshot
    assert link.inner_text() == page.evaluate("t('waveReportMetadata.download')")
    attempts = content.locator('.wave-report-metadata-attempts')
    assert attempts.locator('code').all_text_contents() == ['private-job','Salvar','Carregando…']
    assert '9007199254740993' in attempts.inner_text()
    assert 'Carregando…' in attempts.inner_text()
    for key in ('submission','execution','completion'):
        assert page.evaluate("(key)=>t('waveReportMetadata.'+key)",key) in attempts.inner_text()
    assert ('1,233/1,234 accepted' if target == 'en' else '1.233/1.234 aceitos') in attempts.inner_text()
    assert ('attempts: 1,234' if target == 'en' else 'tentativas: 1.234') in content.locator('.wave-report-metadata-tasks').inner_text()
    assert content.locator('.wave-error-history li').text_content() == 'Falhou × 2'
    assert 'Falhou' not in content.inner_text()
    assert ('RESTORED: 1,234' if target == 'en' else 'RESTORED: 1.234') == content.locator('.wave-report-metadata-states').inner_text()
    sample = content.locator('#wave-object-sample')
    assert sample.locator('li').inner_text() == ('Salvar — 1.15 GB — Carregando…' if target == 'en' else 'Salvar — 1,15 GB — Carregando…')
    if timing == 'none':
        assert content.locator('.wave-report-metadata-restore').count() == 0
    else:
        restore = content.locator('.wave-report-metadata-restore')
        assert page.evaluate("new Date(payload.restore_timing.requested_at).toLocaleString(raijinLocale())") in restore.inner_text()
        assert ('1,234' if target == 'en' else '1.234') in restore.inner_text()
        if timing == 'in-progress':
            assert page.evaluate("t('waveReportMetadata.inProgress')") in restore.inner_text()
        else:
            assert page.evaluate("t('waveReportMetadata.inProgress')") not in restore.inner_text()
            assert page.evaluate('duration(0)') in restore.inner_text()
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('JSON.stringify(payload)') == snapshot


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_refresh_wait_and_failure_keep_cached_metadata_localizable(metadata, initial, target):
    page = metadata
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    open_report(page)
    link = page.locator('#wave-report-content a')
    before = link.get_attribute('href')
    page.locator('.wave-error-history > summary').click()
    page.evaluate('()=>{window.refreshReport=report(64).catch(()=>null)}')
    page.wait_for_function('calls.length===2')
    link.focus()
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert link.evaluate('(node)=>node===document.activeElement')
    assert link.inner_text() == page.evaluate("t('waveReportMetadata.download')")
    assert page.locator('.wave-error-history').evaluate('(node)=>node.open')
    page.evaluate("calls[1].reject(new Error('Private read detail'))")
    page.wait_for_function("document.querySelector('[data-report-status]').textContent.includes('Private read detail')")
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    assert link.inner_text() == page.evaluate("t('waveReportMetadata.download')")
    assert link.get_attribute('href') == before
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('outcome', ['pending','ready','failed','interrupted'])
def test_legacy_sample_states_follow_locale_without_another_read(metadata, initial, target, outcome):
    page = metadata
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    page.evaluate('window.sample=payload.object_sample;delete payload.object_sample')
    open_report(page)
    page.wait_for_function('calls.length===2')
    if outcome == 'ready':
        page.evaluate('calls[1].resolve(sample)')
        page.locator('#wave-object-sample li').wait_for()
    elif outcome == 'failed':
        page.evaluate("calls[1].reject(new Error('Private detail'))")
        page.wait_for_function("document.querySelector('#wave-object-sample').classList.contains('warning')")
    elif outcome == 'interrupted':
        page.evaluate('raijinWaveReportRead.controller.abort()')
        page.wait_for_function('calls[1].options.signal.aborted')
    page.evaluate('(locale)=>setLanguage(locale)',target)
    sample = page.locator('#wave-object-sample')
    if outcome == 'ready':
        assert sample.locator('li').inner_text() == ('Salvar — 1.15 GB — Carregando…' if target == 'en' else 'Salvar — 1,15 GB — Carregando…')
    else:
        key={'pending':'sampleLoading','failed':'sampleUnavailable','interrupted':'sampleInterrupted'}[outcome]
        assert page.evaluate("(key)=>t('waveReportMetadata.'+key)",key) in sample.inner_text()
    assert page.evaluate('calls.length') == 2
    if outcome == 'pending':
        page.evaluate('calls[1].resolve(sample)')


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_empty_report_lists_and_samples_use_current_catalog(metadata, initial, target):
    page = metadata
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    page.evaluate("payload.tasks=[];payload.restore_attempts=[];payload.object_states={};payload.object_sample.items=[]")
    open_report(page)
    page.evaluate('(locale)=>setLanguage(locale)',target)
    for selector,key in [
        ('.wave-report-metadata-tasks','noTasks'),('.wave-report-metadata-attempts','noAttempts'),
        ('.wave-report-metadata-states','noStates'),('#wave-object-sample li','sampleEmpty'),
    ]:
        assert page.locator(selector).inner_text() == page.evaluate("(key)=>t('waveReportMetadata.'+key)",key)
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_incompatible_refresh_cannot_erase_the_valid_report(metadata, initial, target):
    page = metadata
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    open_report(page)
    link = page.locator('#wave-report-content a')
    before = link.get_attribute('href')
    page.evaluate('()=>{window.invalidRefresh=report(64).catch(()=>null)}')
    page.wait_for_function('calls.length===2')
    page.evaluate('calls[1].resolve({...payload,integrity:null})')
    page.wait_for_function("document.querySelector('[data-report-status]').classList.contains('warning')")
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert link.get_attribute('href') == before
    assert link.inner_text() == page.evaluate("t('waveReportMetadata.download')")
    assert ('1,233/1,234 accepted' if target == 'en' else '1.233/1.234 aceitos') in page.locator('.wave-report-metadata-attempts').inner_text()
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_new_report_context_clears_old_locale_bindings(metadata, initial, target):
    page = metadata
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    open_report(page)
    page.evaluate('()=>{selectedSource=99;window.nextReport=report(65).catch(()=>null)}')
    page.wait_for_function('calls.length===2')
    assert page.locator('#wave-report-content a').count() == 0
    assert page.locator('#wave-report-content').get_attribute('data-wave-report-locale') is None
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert '#65' in page.locator('#wave-report-title').inner_text()
    assert page.locator('.wave-report-metadata-attempts').count() == 0
    page.evaluate('()=>{void report(65).catch(()=>null)}')
    assert page.evaluate('calls.length') == 2
    page.evaluate('calls[1].resolve({...payload,wave_id:65})')
    page.locator('.wave-report-metadata-attempts').wait_for()
    assert page.locator('#wave-report-content a').get_attribute('download') == 'wave-65-report.json'
    page.evaluate('closeWaveReportModal()')
    assert page.locator('#wave-report-content').get_attribute('data-wave-report-locale') is None
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('locale', ['en','pt'])
@pytest.mark.parametrize('outcome', ['resolve','reject'])
def test_catalog_readiness_retains_readable_cached_report(shell, locale, outcome):
    page = shell
    page.evaluate('(locale)=>setLanguage(locale)',locale)
    install_metadata(page,delayed=True)
    open_report(page)
    content = page.locator('#wave-report-content')
    assert 'waveReportMetadata.' not in content.inner_text()
    assert 'migrationWaveReport.' not in content.inner_text()
    link = content.get_by_role('link')
    link.focus()
    before = link.get_attribute('href')
    page.evaluate('resolveReportCatalog()' if outcome == 'resolve' else 'rejectReportCatalog()')
    if outcome == 'resolve':
        assert link.inner_text() == page.evaluate("t('waveReportMetadata.download')")
        assert page.locator('#wave-report-title').inner_text() == page.evaluate("t('migrationWaveReport.title',{id:64})")
    else:
        assert link.inner_text() == 'Download JSON report'
    assert link.evaluate('(node)=>node===document.activeElement')
    assert link.get_attribute('href') == before
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_long_sample_identity_wraps_without_changing_its_contents(metadata, initial, target):
    page = metadata
    page.set_viewport_size({'width':390,'height':900})
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    key='folder/'+'x'*300+'<img id="sample-injection">.bin'
    page.evaluate('(key)=>payload.object_sample.items[0].key=key',key)
    open_report(page)
    page.evaluate('(locale)=>setLanguage(locale)',target)
    sample = page.locator('#wave-object-sample')
    assert key in sample.inner_text()
    assert page.locator('#sample-injection').count() == 0
    assert sample.evaluate('(node)=>node.scrollWidth<=node.clientWidth+1')
    assert page.evaluate('calls.length') == 1
