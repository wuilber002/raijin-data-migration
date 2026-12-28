"""Resume-monitoring confirmation and receipts localize without replay."""
import os
import pytest
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser
from test_wave_report_metadata_locale_browser import metadata, open_report, install_metadata
from test_restore_observation_locale_browser import install_observations

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def prepare(page, role='OPERATOR'):
    install_observations(page, role)
    page.evaluate("""()=>{
      delete payload.restore_observations;delete payload.restore_observations_truncated;
      payload.status='RESTORING';payload.polling={state:'FAILED'};
      Object.assign(payload.restore_attempts[0],{id:42,job_id:'private-job',status:'Complete',
        failure_summary:'1 object(s) reported PENDING_EVIDENCE; inspect existing evidence'});
    }""")
    return page


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
@pytest.mark.parametrize('outcome', ['cancel','success','already-queued','failure','context-change'])
def test_resume_monitoring_preserves_context_and_dispatches_once(metadata, initial, target, outcome):
    page = prepare(metadata)
    page.evaluate('(language)=>setLanguage(language)', initial)
    open_report(page)
    button = page.locator('[data-restore-evidence-resume]')
    page.evaluate("""()=>{
      window.retainedResume=[document.querySelector('[data-restore-evidence-resume]'),
        document.querySelector('.restore-evidence-resume [role=status]')];
      window.resumePayload=JSON.stringify(payload);
    }""")
    button.click()
    assert button.is_disabled()
    confirmation = page.locator('#confirm-modal-submit')
    confirmation.focus()
    page.evaluate('(language)=>setLanguage(language)', target)
    assert confirmation.evaluate('(node)=>node===document.activeElement')
    assert button.is_disabled()
    assert button.get_attribute('data-tooltip-description') == page.evaluate("t('restoreEvidenceResume.busy')")
    assert page.locator('#confirm-modal-message').inner_text() == page.evaluate("t('restoreEvidenceResume.confirm',{id:42})")
    assert page.locator('#confirm-modal-submit').inner_text() == page.evaluate("t('restoreEvidenceResume.action')")
    assert page.evaluate('calls.length') == 1
    if outcome == 'cancel':
        page.evaluate('finishConfirmation(false)')
        page.wait_for_function("!document.querySelector('[data-restore-evidence-resume]').disabled")
        assert page.evaluate('calls.length') == 1
        return
    if outcome == 'context-change':
        page.evaluate('raijinWaveReportRead.controller.abort();finishConfirmation(true)')
        assert button.is_disabled()
        assert page.evaluate('calls.length') == 1
        return
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function('calls.length===2')
    page.evaluate('(language)=>setLanguage(language)', initial)
    assert button.is_disabled()
    assert page.evaluate('calls[1].path') == '/api/waves/64/restore-attempts/42/resume-poll'
    assert page.evaluate('calls[1].options.method') == 'POST'
    if outcome == 'success':
        page.evaluate("()=>calls[1].resolve({state:'QUEUED'})")
        message = 'queued'
    elif outcome == 'already-queued':
        page.evaluate("()=>calls[1].reject(Object.assign(Error('Falhou'),{code:'RESTORE_POLL_ALREADY_QUEUED'}))")
        message = 'alreadyQueued'
    else:
        page.evaluate("()=>calls[1].reject(Error('provider failure'))")
        message = 'unavailable'
    page.wait_for_function("document.querySelector('.restore-evidence-resume [role=status]').textContent.length>0")
    page.evaluate('(language)=>setLanguage(language)', target)
    assert page.locator('.restore-evidence-resume [role=status]').inner_text() == page.evaluate(
        "key=>t('restoreEvidenceResume.'+key)", message)
    assert button.is_disabled() == (outcome != 'failure')
    assert page.evaluate('retainedResume.every(node=>node.isConnected)')
    assert page.evaluate('JSON.stringify(payload)===resumePayload&&calls.length===2')


@pytest.mark.parametrize('change', [
    "raijinConsoleRole='VIEWER'", "payload.polling.state='RUNNING'",
    "payload.status='COMPLETED'", "payload.restore_reapproval={required:true}",
    "payload.restore_attempts[0].job_id=null", "payload.restore_attempts[0].status='Active'",
    "payload.restore_attempts[0].id='42'", "payload.restore_attempts[0].failure_summary='No evidence'",
])
def test_resume_keeps_existing_eligibility_guards(metadata, change):
    page = prepare(metadata)
    page.evaluate('()=>{'+change+'}')
    open_report(page)
    assert page.locator('[data-restore-evidence-resume]').count() == 0
    page.evaluate("()=>setLanguage('en')")
    assert page.locator('[data-restore-evidence-resume]').count() == 0
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('target', ['en','pt'])
def test_retained_resume_button_is_read_only_after_failed_refresh(metadata, target):
    page = prepare(metadata)
    open_report(page)
    page.evaluate('()=>{window.resumeRefresh=report(64).catch(()=>null)}')
    page.wait_for_function('calls.length===2')
    page.evaluate("()=>calls[1].reject(Error('Falhou'))")
    page.evaluate('()=>resumeRefresh')
    button = page.locator('[data-restore-evidence-resume]')
    assert button.is_disabled()
    page.evaluate('(language)=>setLanguage(language)', target)
    assert button.inner_text() == page.evaluate("t('restoreEvidenceResume.action')")
    assert button.get_attribute('data-tooltip-description') == page.evaluate("t('restoreEvidenceResume.inactive')")
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('result', ['resolve','reject'])
def test_resume_has_readable_labels_without_ready_catalogs(shell, result):
    install_metadata(shell, delayed=True)
    page = prepare(shell)
    open_report(page)
    assert page.locator('[data-restore-evidence-resume]').inner_text() == 'Resume restore monitoring'
    page.evaluate("()=>"+('resolveReportCatalog()' if result == 'resolve' else 'rejectReportCatalog()'))
    expected = page.evaluate("t('restoreEvidenceResume.action')") if result == 'resolve' else 'Resume restore monitoring'
    assert page.locator('[data-restore-evidence-resume]').inner_text() == expected
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('role', ['ADMIN','OPERATOR'])
@pytest.mark.parametrize('status', ['RESTORE_REQUEST_FAILED','RESTORING','RESTORE_DRAINING'])
@pytest.mark.parametrize('job_status', ['Complete','Completed'])
def test_supported_roles_and_failed_monitoring_states_keep_the_action(metadata, role, status, job_status):
    page = prepare(metadata, role)
    page.evaluate("""({status,job_status})=>{
      payload.status=status;payload.restore_attempts[0].status=job_status;
    }""", {'status':status,'job_status':job_status})
    open_report(page)
    assert page.locator('[data-restore-evidence-resume]').is_enabled()
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
def test_open_resume_popup_relocalizes_without_another_read(metadata, initial, target):
    page = prepare(metadata)
    page.set_viewport_size({'width':390,'height':900})
    page.evaluate('(language)=>setLanguage(language)', initial)
    open_report(page)
    button = page.locator('[data-restore-evidence-resume]')
    button.focus()
    popup = page.locator('#raijin-button-tooltip')
    popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)', target)
    assert page.evaluate("t('restoreEvidenceResume.confirm',{id:42})") in ' '.join(popup.inner_text().split())
    assert button.evaluate('(node)=>node===document.activeElement')
    assert page.evaluate('calls.length') == 1
    box = popup.bounding_box()
    assert box and box['x'] >= 0 and box['x'] + box['width'] <= 390
