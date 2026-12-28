"""Reason pagination preserves report evidence during language changes."""
import os
import pytest
from test_restore_diagnosis_locale_browser import diagnosis
from test_wave_report_metadata_locale_browser import metadata, open_report
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
@pytest.mark.parametrize('outcome', ['pending','success','invalid','conflict','provider'])
def test_reason_pagination_retains_state_and_export(diagnosis, initial, target, outcome):
    page = diagnosis
    page.evaluate('(language)=>setLanguage(language)', initial)
    page.evaluate("""()=>{
      payload.restore_diagnosis.reason_pagination={attempt_id:15,limit:2,next:'cursor-1',complete:false};
    }""")
    page.add_script_tag(path='app/static/wave-report-reason-pages.js')
    open_report(page)
    toolbar = page.locator('.wave-report-reason-pages')
    next_button = toolbar.locator('button').nth(2)
    page.evaluate("""()=>{
      window.retainedButtons=[...document.querySelectorAll('.wave-report-reason-pages button')];
      window.retainedRows=[...document.querySelectorAll('.restore-diagnosis tbody tr')];
      window.originalExport=document.querySelector('#wave-report-content a[download]').href;
      window.originalPayload=JSON.stringify(payload);
    }""")
    next_button.click()
    page.wait_for_function('calls.length===2')
    if outcome == 'success':
        page.evaluate("""()=>calls[1].resolve({items:[{code:'CUSTOM',http_status:403,count:1234,
          message:'Falhou',sample_keys:['Salvar']}],next:null})""")
    elif outcome == 'invalid':
        page.evaluate('()=>calls[1].resolve({items:[null],next:null})')
    elif outcome in ('conflict','provider'):
        page.evaluate("""kind=>calls[1].reject(Object.assign(Error('Falhou'),
          {status:kind==='conflict'?409:503}))""", outcome)
    if outcome != 'pending':
        page.wait_for_function("!document.querySelector('.wave-report-reason-pages button:last-child').disabled")
    button = toolbar.locator('button').nth(3)
    button.focus()
    page.evaluate('(language)=>setLanguage(language)', target)
    assert button.evaluate('(node)=>node===document.activeElement')
    assert page.evaluate("""()=>retainedButtons.every((node,index)=>node===
      document.querySelectorAll('.wave-report-reason-pages button')[index])""")
    assert page.evaluate('calls.length') == 2
    assert page.evaluate('JSON.stringify(payload)===originalPayload')
    export = page.locator('#wave-report-content a[download]')
    assert export.get_attribute('href') == page.evaluate('originalExport')
    assert export.inner_text() == page.evaluate("t('restoreReasonPages.firstPageDownload')")
    assert export.get_attribute('data-popup-text') == page.evaluate("t('restoreReasonPages.firstPageHelp')")
    assert toolbar.locator('[title]:not([title=""])').count() == 0
    assert button.inner_text() == page.evaluate("t('restoreReasonPages.download')")
    hint = page.locator('.wave-report-reason-page-status').inner_text()
    if outcome == 'pending':
        assert hint == page.evaluate("t('restoreReasonPages.loading')")
        assert next_button.is_disabled()
    elif outcome == 'invalid':
        assert page.evaluate("t('restoreReasonPages.invalid')") in hint
    elif outcome in ('conflict','provider'):
        assert 'Falhou' in hint
        if outcome == 'conflict':
            assert page.evaluate("t('restoreReasonPages.changed')") in hint
            assert next_button.is_disabled()
    else:
        assert page.evaluate("t('restoreReasonPages.last')") in hint
        assert page.locator('.restore-diagnosis tbody td').nth(3).inner_text() == 'Falhou'
        assert page.locator('.restore-diagnosis tbody code').last.inner_text() == 'Salvar'
    if outcome != 'success':
        assert page.evaluate("""()=>retainedRows.every((node,index)=>node===
          document.querySelectorAll('.restore-diagnosis tbody tr')[index])""")


@pytest.mark.parametrize('target', ['en','pt'])
@pytest.mark.parametrize('key,message', [
    ('cursor','Cursor ou evidência de paginação inválida; reabra o relatório.'),
    ('changedRead','A evidência mudou durante a leitura; recarregue seus motivos.'),
    ('changedAttempt','A evidência desta tentativa mudou; recarregue seus motivos antes de continuar.'),
    ('unavailable','Motivos persistidos indisponíveis; nenhum recálculo foi iniciado.'),
    ('tracking','Paginação Batch aguardando rastreamento íntegro das revisões.'),
    ('revision','Revisão da paginação Batch incompatível.'),
    ('signature','Assinatura da paginação indisponível.'),
    ('waveMissing','Wave not found'),
    ('attemptMissing','Restore attempt not found in this wave'),
])
def test_known_reason_page_errors_relocalize_without_retry(diagnosis, target, key, message):
    page = diagnosis
    page.evaluate('(language)=>setLanguage(language)', 'pt' if target == 'en' else 'en')
    page.evaluate("""()=>{
      payload.restore_diagnosis.reason_pagination={attempt_id:15,limit:2,next:'cursor-1',complete:false};
    }""")
    page.add_script_tag(path='app/static/wave-report-reason-pages.js')
    open_report(page)
    page.locator('.wave-report-reason-pages button').nth(2).click()
    page.wait_for_function('calls.length===2')
    page.evaluate('message=>calls[1].reject(Object.assign(Error(message),{status:503}))', message)
    page.wait_for_function("!document.querySelector('.wave-report-reason-pages button:last-child').disabled")
    page.evaluate('(language)=>setLanguage(language)', target)
    assert page.evaluate("key=>t('restoreReasonPages.error'+key)", key) in page.locator(
        '.wave-report-reason-page-status').inner_text()
    assert page.evaluate('calls.length') == 2
