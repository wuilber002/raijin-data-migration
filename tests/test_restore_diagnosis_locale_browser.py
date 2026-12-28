"""Restore diagnosis localizes presentation without inventing acceptance evidence."""
import os
from pathlib import Path

import pytest

from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser
from test_wave_report_metadata_locale_browser import metadata, open_report, install_metadata
from app.restore_diagnostics import diagnosis as server_diagnosis

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_diagnosis(page):
    html = Path('app/static/index.html').read_text()
    start = html.index('function restoreDiagnosisMessage(')
    page.add_script_tag(path='app/static/button-tooltips.js')
    page.add_script_tag(content=html[start:html.index('function waveReportTaskLabel(',start)])
    page.evaluate("""() => {
      payload.objects=5000;payload.object_sample.total=5000;
      payload.restore_attempts[0].expected=3702;
      payload.restore_diagnosis={effective_accepted:1234,unexpected_failed:2468,pending_evidence:0,
        action_required:true,summary:'1234 object(s) reported AccessDenied',
        recommended_action:'Review the AWS reason below, correct the cause, then reprocess only this wave.',
        can_retry_evidence:true,reasons:[
          {code:'AccessDenied',http_status:403,count:1234,message:'Falhou',
            sample_keys:['Salvar','<img id="reason-injection">']},
          {code:'UNKNOWN',http_status:null,count:1234,message:'No detail returned by AWS',sample_keys:[]}]};
      window.recoveries=[];window.retryRestoreEvidence=id=>recoveries.push(id);
      const original=window.report;
      window.report=async id=>{const data=await original(id);if(data)renderRestoreDiagnosis(data);return data};
    }""")
    return page


@pytest.fixture
def diagnosis(metadata):
    return install_diagnosis(metadata)


def panel(page):
    return page.locator('.restore-diagnosis')


@pytest.mark.parametrize('width', [390,1440])
@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_restore_diagnosis_reformats_without_changing_provider_values(diagnosis, width, initial, target):
    page = diagnosis
    page.set_viewport_size({'width':width,'height':900})
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    open_report(page)
    root = panel(page)
    button = root.get_by_role('button')
    button.focus()
    before = page.evaluate('JSON.stringify(payload)')
    export = page.locator('#wave-report-content a[download]').get_attribute('href')
    page.evaluate("""()=>{window.retainedDiagnosis=[
      document.querySelector('.restore-diagnosis'),document.querySelector('.restore-advice'),
      document.querySelector('.restore-diagnosis table'),document.querySelector('.restore-diagnosis button')];
      window.providerText=document.querySelector('.restore-diagnosis tbody tr').cells[3].firstChild}""")
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert page.evaluate("""()=>retainedDiagnosis.every((node,index)=>node===[
      document.querySelector('.restore-diagnosis'),document.querySelector('.restore-advice'),
      document.querySelector('.restore-diagnosis table'),document.querySelector('.restore-diagnosis button')][index])""")
    assert button.evaluate('(node)=>node===document.activeElement')
    assert 'error' in root.get_attribute('class').split()
    assert root.locator('h3').inner_text() == page.evaluate("t('restoreDiagnosisUI.title')")
    assert root.locator('th').all_text_contents() == page.evaluate(
        "()=>['code','http','objects','reason','examples'].map(key=>t('restoreDiagnosisUI.'+key))")
    assert ('1,234 / 3,702' if target=='en' else '1.234 / 3.702') in root.locator('.restore-advice').inner_text()
    assert '5000' not in root.locator('.restore-advice').inner_text()
    rows = root.locator('tbody tr')
    assert rows.first.locator('td').nth(2).inner_text() == ('1,234' if target=='en' else '1.234')
    assert rows.first.locator('td').nth(3).inner_text() == 'Falhou'
    assert rows.first.locator('td').nth(3).evaluate('(node)=>node.firstChild===providerText')
    assert rows.last.locator('td').nth(3).inner_text() == page.evaluate("t('restoreDiagnosisUI.noDetail')")
    assert rows.first.locator('td').last.locator('code').all_text_contents() == ['Salvar','<img id="reason-injection">']
    assert page.locator('#reason-injection').count() == 0
    assert page.evaluate("t('restoreDiagnosisUI.reloadHelp')") in page.locator('.raijin-button-tooltip').inner_text()
    assert page.locator('#wave-report-content a[download]').get_attribute('href') == export
    assert page.evaluate('JSON.stringify(payload)') == before
    assert page.evaluate('[calls.length,recoveries.length]') == [1,0]
    assert root.locator('[title]:not([title=""])').count() == 0
    assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('availability,key', [
    ('AVAILABLE','partialEvidenceVerified'),('IN_PROGRESS','partialEvidenceOngoing'),
    ('ARCHIVED','partialEvidenceArchived'),(None,'partialEvidenceAction'),
])
def test_missing_batch_receipt_remains_warning_regardless_of_locale(diagnosis, initial, target, availability, key):
    page = diagnosis
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    page.evaluate("""availability=>{
      Object.assign(payload.restore_diagnosis,{effective_accepted:2468,unexpected_failed:0,
        pending_evidence:1234,pending_availability:availability,summary:'1234 object(s) reported PENDING_EVIDENCE'});
      payload.restore_diagnosis.reasons=[{code:'PENDING_EVIDENCE',count:1234,http_status:null,
        message:'No detail returned by AWS',sample_keys:['Salvar']}];
    }""",availability)
    open_report(page)
    page.evaluate('(locale)=>setLanguage(locale)',target)
    root = panel(page)
    assert 'warning' in root.get_attribute('class').split()
    assert 'accepted' not in root.get_attribute('class').split()
    assert root.locator('h3').inner_text() == page.evaluate("t('migrationWaveReport.pendingReceipt')")
    assert page.evaluate("(key)=>t('migrationWaveReport.'+key)",key) in root.locator('.restore-advice').inner_text()
    assert root.locator('tbody td').nth(3).inner_text() == page.evaluate("t('migrationWaveReport.pendingReason')")
    assert root.locator('code').last.inner_text() == 'Salvar'
    assert page.evaluate('[calls.length,recoveries.length]') == [1,0]


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
@pytest.mark.parametrize('equivalent', [0,1234])
def test_actual_server_acceptance_templates_use_catalogs(diagnosis, initial, target, equivalent):
    page = diagnosis
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    result = server_diagnosis(dict(raw_succeeded=3702-equivalent,accepted_equivalent=equivalent,
                                  unexpected_failed=0,pending_evidence=0),[])
    page.evaluate('(result)=>payload.restore_diagnosis={...result,can_retry_evidence:false}',result)
    open_report(page)
    page.evaluate('(locale)=>setLanguage(locale)',target)
    root = panel(page)
    assert 'accepted' in root.get_attribute('class').split()
    expected = page.evaluate("([equivalent,count])=>t('restoreDiagnosisUI.'+(equivalent?'already':'acceptedAll'),{count})",
                            [equivalent,'1,234' if target=='en' else '1.234'])
    assert expected in root.locator('.restore-advice').inner_text()
    assert root.locator('button').count() == 0
    assert page.evaluate('[calls.length,recoveries.length]') == [1,0]


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_retry_evidence_is_not_replayed_by_localization(diagnosis, initial, target):
    page = diagnosis
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    open_report(page)
    button = panel(page).locator('button')
    page.evaluate('(locale)=>setLanguage(locale)',target)
    button.click()
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    assert page.evaluate('recoveries') == [64]
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_cached_diagnosis_keeps_localizing_during_failed_refresh(diagnosis, initial, target):
    page = diagnosis
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    open_report(page)
    page.evaluate('()=>{window.refresh=report(64).catch(()=>null)}')
    page.wait_for_function('calls.length===2')
    button = panel(page).locator('button')
    button.focus()
    page.evaluate('(locale)=>setLanguage(locale)',target)
    assert button.evaluate('(node)=>node===document.activeElement')
    assert button.inner_text() == page.evaluate("t('restoreDiagnosisUI.reload')")
    page.evaluate("calls[1].reject(new Error('Private read detail'))")
    page.wait_for_function("document.querySelector('[data-report-status]').classList.contains('warning')")
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    assert button.inner_text() == page.evaluate("t('restoreDiagnosisUI.reload')")
    assert panel(page).locator('tbody tr').first.locator('td').nth(2).inner_text() == ('1,234' if initial=='en' else '1.234')
    assert page.evaluate('[calls.length,recoveries.length]') == [2,0]


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_paged_reason_rows_share_literal_and_numeric_rules(diagnosis, initial, target):
    page = diagnosis
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    page.evaluate("payload.restore_diagnosis.reason_pagination={attempt_id:15,limit:2,next:'cursor-1',complete:false}")
    page.add_script_tag(path='app/static/wave-report-reason-pages.js')
    open_report(page)
    page.get_by_role('button',name='Next reason page' if initial=='en' else 'Próxima página de motivos').click()
    page.wait_for_function('calls.length===2')
    page.evaluate("""()=>calls[1].resolve({items:[
      {code:'OTHER',count:2468,http_status:403,message:'Falhou',sample_keys:['Salvar']},
      {code:'PENDING_EVIDENCE',count:1234,http_status:null,message:'No detail returned by AWS',sample_keys:[]}
    ],next:null})""")
    page.wait_for_function("document.querySelector('.restore-diagnosis tbody td').textContent==='OTHER'")
    page.evaluate('(locale)=>setLanguage(locale)',target)
    rows = panel(page).locator('tbody tr')
    assert rows.first.locator('td').nth(2).inner_text() == ('2,468' if target=='en' else '2.468')
    assert rows.first.locator('td').nth(3).inner_text() == 'Falhou'
    assert rows.first.locator('code').last.inner_text() == 'Salvar'
    assert rows.last.locator('td').nth(3).inner_text() == page.evaluate("t('migrationWaveReport.pendingReason')")
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('locale', ['en','pt'])
def test_reported_summary_formats_large_decimal_counts_without_rounding(diagnosis, locale):
    page = diagnosis
    page.evaluate('(locale)=>setLanguage(locale)',locale)
    actual = page.evaluate("restoreDiagnosisMessage('9007199254740993 object(s) reported ExactCode')")
    count = '9,007,199,254,740,993' if locale=='en' else '9.007.199.254.740.993'
    assert actual == page.evaluate("count=>t('restoreDiagnosisUI.reported',{count,code:'ExactCode'})",count)
    assert page.evaluate('calls.length') == 0


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_actual_server_failure_summary_and_recommendation_use_catalogs(diagnosis, initial, target):
    page = diagnosis
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    result = server_diagnosis(dict(raw_succeeded=1234,accepted_equivalent=0,
                                  unexpected_failed=2468,pending_evidence=0),[
        dict(code='AccessDenied',http_status=403,count=2468,message='Private detail',sample_keys=[])])
    page.evaluate('(result)=>payload.restore_diagnosis=result',result)
    open_report(page)
    page.evaluate('(locale)=>setLanguage(locale)',target)
    expected = page.evaluate("count=>t('restoreDiagnosisUI.reported',{count,code:'AccessDenied'})",
                            '2,468' if target=='en' else '2.468')
    assert expected in panel(page).locator('.restore-advice').inner_text()
    assert page.evaluate("t('restoreDiagnosisUI.review')") in panel(page).locator('.restore-advice').inner_text()
    assert 'error' in panel(page).get_attribute('class').split()
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('initial,target', [('en','pt'), ('pt','en')])
def test_unknown_summary_and_advice_remain_literal(diagnosis, initial, target):
    page = diagnosis
    page.evaluate('(locale)=>setLanguage(locale)',initial)
    page.evaluate("Object.assign(payload.restore_diagnosis,{summary:'Falhou',recommended_action:'Carregando…'})")
    open_report(page)
    page.evaluate('(locale)=>setLanguage(locale)',target)
    advice = panel(page).locator('.restore-advice p')
    assert advice.first.locator('span').inner_text() == 'Falhou'
    assert advice.last.locator('span').inner_text() == 'Carregando…'
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('locale', ['en','pt'])
@pytest.mark.parametrize('outcome', ['resolve','reject'])
def test_diagnosis_handles_catalog_readiness_without_reopening_report(shell, locale, outcome):
    page = shell
    page.evaluate('(locale)=>setLanguage(locale)',locale)
    install_metadata(page,delayed=True)
    install_diagnosis(page)
    open_report(page)
    root = panel(page)
    assert 'restoreDiagnosisUI.' not in root.inner_text()
    assert 'migrationWaveReport.' not in root.inner_text()
    button = root.get_by_role('button')
    button.focus()
    page.evaluate('resolveReportCatalog()' if outcome=='resolve' else 'rejectReportCatalog()')
    expected = page.evaluate("t('restoreDiagnosisUI.title')") if outcome=='resolve' else 'Restore processing'
    assert root.locator('h3').inner_text() == expected
    assert button.evaluate('(node)=>node===document.activeElement')
    assert page.evaluate('[calls.length,recoveries.length]') == [1,0]
