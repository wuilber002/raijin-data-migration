"""Wave status and restore requirements keep evidence and state on locale changes."""
import os
from pathlib import Path
import pytest
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser
from test_wave_report_metadata_locale_browser import metadata, open_report, install_metadata

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_status(page):
    html = Path('app/static/index.html').read_text()
    start = html.index('function reportDate(')
    page.add_script_tag(content=html[start:html.index('async function retryRestoreEvidence(', start)])
    start = html.index('function renderRestoreRequirement(')
    page.add_script_tag(content=html[start:html.index('const waveTimelineDefaults =', start)])
    page.evaluate("""()=>{
      const original=window.report;
      window.report=async id=>{const data=await original(id);if(data){
        renderWaveReportOverall(data);renderRestoreRequirement(data)}return data};
    }""")
    return page


CASES = [
    ('FAILED','error','task'), ('FAILED','error','created'),
    ('FAILED','error','mismatch'), ('FAILED','error','diagnosis'),
    ('FAILED','error','empty'), ('RESTORE_REQUEST_FAILED','error','task'),
    ('RESTORE_REAPPROVAL_REQUIRED','error','reapproval'),
    ('TRANSFERRED_WITH_ERRORS','error','task'), ('VERIFICATION_FAILED','error','task'),
    ('VERIFIED','success','empty'), ('COMPLETED','success','empty'),
    ('RESTORE_PERMISSION_VALIDATED','success','empty'), ('PAUSED','warning','empty'),
    ('RESTORE_SCHEDULED','warning','empty'), ('RESTORE_REQUESTED','warning','empty'),
    ('RESTORING','warning','empty'), ('TRANSFERRING','warning','empty'),
    ('TRANSFER_DRAINING','','empty'), ('CUSTOM','','empty'),
    ('FAILED','error','standard'), ('FAILED','error','prepare'),
]


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
@pytest.mark.parametrize('status,severity,mode', CASES)
def test_status_and_requirement_relocalize_in_place(metadata, initial, target, status, severity, mode):
    page = install_status(metadata)
    page.evaluate('(language)=>setLanguage(language)', initial)
    page.evaluate("""({status,mode})=>{
      payload.status=status;payload.polling=null;
      payload.restore_requirement={required:!['standard','prepare'].includes(mode),
        archive_objects:1234,archive_bytes:1234567890};
      payload.tasks=[];
      if(['task','created','mismatch','standard','prepare'].includes(mode)){
        payload.tasks=[{id:1,kind:'POLL_RESTORE',state:'FAILED',attempts:1,error:'old failure'},
          {id:2,kind:mode==='standard'?'SUBMIT_BATCH_RESTORE':mode==='prepare'?'PREPARE_STANDARD':'POLL_RESTORE',
            state:'FAILED',attempts:1,error:'Falhou <img id="status-injection">'}];
        payload.failure_time={task_id:mode==='mismatch'?1:2,
          [mode==='created'?'created_at':'failed_at']:'2026-12-21T13:18:32Z'};
      }
      if(mode==='reapproval')payload.restore_reapproval={required:true};
      if(mode==='diagnosis')payload.restore_diagnosis={action_required:true,summary:'1234 object(s) reported AccessDenied'};
    }""", {'status':status,'mode':mode})
    open_report(page)
    root = page.locator('.wave-report-overall')
    requirement = page.locator('[data-restore-requirement]')
    page.evaluate("""()=>{
      window.statusNodes=[document.querySelector('.wave-report-overall'),
        ...document.querySelectorAll('.wave-report-overall *'),document.querySelector('[data-restore-requirement]')];
      const root=statusNodes[0];root.tabIndex=0;root.focus();
      window.beforeStatus=JSON.stringify(payload);
      window.statusExport=document.querySelector('#wave-report-content a[download]').href;
    }""")
    if mode in ('task','created','standard','prepare','mismatch'):
        page.evaluate("""()=>{
          window.statusProvider=document.querySelector('.wave-report-overall .detail').lastChild.firstChild;
          const selection=getSelection(),range=document.createRange();
          range.selectNodeContents(statusProvider);selection.removeAllRanges();selection.addRange(range);
        }""")
    page.evaluate('(language)=>setLanguage(language)', target)
    assert page.evaluate('statusNodes.every(node=>node.isConnected)&&statusNodes[0]===document.activeElement')
    assert (' '+severity in root.get_attribute('class')) if severity else root.get_attribute('class').strip() == 'wave-report-overall'
    assert root.locator('strong').inner_text() == page.evaluate("t('migrationWaveReport.overall',{state:payload.status})")
    if mode in ('task','created','standard','prepare','mismatch'):
        assert page.evaluate('statusProvider===document.querySelector(".wave-report-overall .detail").lastChild.firstChild')
        assert 'Falhou <img id="status-injection">' in page.evaluate('getSelection().toString()')
        assert 'Falhou <img id="status-injection">' in root.inner_text()
        assert 'old failure' not in root.inner_text()
        if mode in ('standard','prepare'):
            assert page.evaluate("t('migrationWaveReport.prepare')") in root.inner_text()
        assert root.locator('time').count() == (0 if mode == 'mismatch' else 1)
        if mode != 'mismatch':
            key = 'taskCreated' if mode == 'created' else 'failureRecorded'
            assert page.evaluate("key=>t('waveReportStatusUI.'+key)", key) in root.inner_text()
            assert page.evaluate("new Date(payload.failure_time.failed_at||payload.failure_time.created_at).toLocaleString(raijinLocale())") in root.inner_text()
    if mode in ('standard','prepare'):
        assert requirement.inner_text() == page.evaluate("t('migrationWaveReport.notRequired')")
    else:
        assert requirement.inner_text() == page.evaluate(
            "t('migrationWaveReport.required',{count:fmt(1234),size:bytes(1234567890)})")
    assert page.locator('#status-injection').count() == 0
    assert page.evaluate('JSON.stringify(payload)===beforeStatus')
    assert page.locator('#wave-report-content a[download]').get_attribute('href') == page.evaluate('statusExport')
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('target', ['en','pt'])
def test_failed_refresh_keeps_status_translatable(metadata, target):
    page = install_status(metadata)
    open_report(page)
    page.evaluate('()=>{window.retryStatus=report(64).catch(()=>null)}')
    page.wait_for_function('calls.length===2')
    page.evaluate("()=>calls[1].reject(Error('Falhou'))")
    page.evaluate('()=>retryStatus')
    page.evaluate('(language)=>setLanguage(language)', target)
    assert page.locator('.wave-report-overall strong').inner_text() == page.evaluate(
        "t('migrationWaveReport.overall',{state:payload.status})")
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('result', ['resolve','reject'])
def test_status_remains_readable_without_ready_catalogs(shell, result):
    page = shell
    install_metadata(page, delayed=True)
    install_status(page)
    open_report(page)
    assert 'Overall status:' in page.locator('.wave-report-overall').inner_text()
    assert 'migrationWaveReport.' not in page.locator('.wave-report-overall').inner_text()
    page.evaluate("()=>"+('resolveReportCatalog()' if result == 'resolve' else 'rejectReportCatalog()'))
    assert 'migrationWaveReport.' not in page.locator('.wave-report-overall').inner_text()
