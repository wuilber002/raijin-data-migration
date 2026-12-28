"""Independent S3 observations and approvals survive locale-only updates."""
import os
import json
from pathlib import Path
import pytest
from test_console_locale_audit_browser import shell
from test_restore_statistics_browser import browser
from test_wave_report_metadata_locale_browser import metadata, open_report, install_metadata

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def install_observations(page, role='OPERATOR'):
    html = Path('app/static/index.html').read_text()
    page.add_script_tag(path='app/static/button-tooltips.js')
    for prefix in ['function reportDate(', 'let confirmationResolver=null;']:
        page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith(prefix)))
    start = html.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=html[start:html.index('function openAwsSecretTemplateModal(', start)])
    page.evaluate("""role=>{
      window.raijinConsoleRole=role;window.toastCopies=[];
      window.say=(copy,error)=>toastCopies.push({copy,error});
      payload.restore_observations_truncated=true;
      payload.restore_observations=[
        {attempt_id:42,object_id:7,object_key:'Salvar',state:'ARCHIVED',http_status:200,
          observed_at:'2026-12-25T12:00:00Z',can_recover:true},
        {attempt_id:42,object_id:8,object_key:'Carregando…',state:'AVAILABLE',http_status:200,
          observed_at:'2026-12-25T13:00:00Z',can_recover:false},
        {attempt_id:42,object_id:9,object_key:'<img id="observation-injection">',state:'CUSTOM',
          observed_at:'2026-12-25T14:00:00Z',can_recover:false,recovery_state:'Falhou'}];
    }""", role)
    return page


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
@pytest.mark.parametrize('role', ['ADMIN','OPERATOR','VIEWER'])
def test_observations_keep_literal_data_and_permissions(metadata, initial, target, role):
    page = install_observations(metadata, role)
    page.evaluate('(language)=>setLanguage(language)', initial)
    open_report(page)
    root = page.locator('.restore-object-observations')
    page.evaluate("""()=>{
      window.observationNodes=[document.querySelector('.restore-object-observations'),
        ...document.querySelectorAll('.restore-object-observations *')];
      window.observationPayload=JSON.stringify(payload);
      const node=document.querySelector('.restore-object-observations');node.tabIndex=0;node.focus();
      const range=document.createRange();range.selectNodeContents(node.querySelector('code'));
      const selection=getSelection();selection.removeAllRanges();selection.addRange(range);
    }""")
    page.evaluate('(language)=>setLanguage(language)', target)
    assert page.evaluate('observationNodes.every(node=>node.isConnected)&&observationNodes[0]===document.activeElement')
    assert page.evaluate('getSelection().toString()') == 'Salvar'
    assert root.locator('code').all_text_contents() == ['Salvar','Carregando…','<img id="observation-injection">']
    assert root.locator('li b').all_text_contents() == page.evaluate(
        "()=>[t('restoreObservation.ARCHIVED'),t('restoreObservation.AVAILABLE'),'CUSTOM']")
    assert root.locator('h3').inner_text() == page.evaluate("t('restoreObservation.title')")
    assert page.evaluate("t('restoreObservation.truncated')") in root.inner_text()
    assert 'Falhou' in root.inner_text()
    assert page.evaluate('new Date(payload.restore_observations[0].observed_at).toLocaleString(raijinLocale())') in root.inner_text()
    assert root.get_by_role('button').count() == (0 if role == 'VIEWER' else 1)
    assert root.locator('[title]:not([title=""])').count() == 0
    assert page.locator('#observation-injection').count() == 0
    assert page.evaluate('JSON.stringify(payload)===observationPayload&&calls.length===1')


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
@pytest.mark.parametrize('outcome', ['cancel','success','failure','context-change'])
def test_individual_restore_confirmation_is_live_and_never_replayed(metadata, initial, target, outcome):
    page = install_observations(metadata)
    page.evaluate('(language)=>setLanguage(language)', initial)
    open_report(page)
    root = page.locator('.restore-object-observations')
    button = root.get_by_role('button')
    button.click()
    assert button.is_disabled()
    page.evaluate('(language)=>setLanguage(language)', target)
    assert button.is_disabled()
    assert button.get_attribute('data-tooltip-description') == page.evaluate("t('restoreObservation.busy')")
    assert page.locator('#confirm-modal-message').inner_text() == page.evaluate(
        "t('restoreObservation.confirm',{name:'Salvar'})")
    assert page.locator('#confirm-modal-submit').inner_text() == page.evaluate("t('restoreObservation.recover')")
    assert page.evaluate('calls.length') == 1
    if outcome == 'cancel':
        page.evaluate('finishConfirmation(false)')
        page.wait_for_function("!document.querySelector('.restore-object-observations button').disabled")
        assert page.evaluate('calls.length') == 1
        return
    if outcome == 'context-change':
        page.evaluate('raijinWaveReportRead.controller.abort();finishConfirmation(true)')
        assert page.evaluate('calls.length') == 1
        assert button.is_disabled()
        return
    page.evaluate('finishConfirmation(true)')
    page.wait_for_function('calls.length===2')
    page.evaluate('(language)=>setLanguage(language)', initial)
    assert button.is_disabled()
    assert page.evaluate('calls[1].path') == '/api/waves/64/restore-attempts/42/objects/7/recover'
    assert page.evaluate('calls[1].options.method') == 'POST'
    assert page.evaluate('JSON.parse(calls[1].options.body)') == {'confirmed':True}
    if outcome == 'success':
        page.evaluate("()=>calls[1].resolve({state:'APPROVED'})")
        page.wait_for_function("document.querySelector('.restore-object-observations button').hidden")
        assert root.get_by_role('button').count() == 0
        assert page.evaluate("t('restoreObservation.recovery.APPROVED')") in root.inner_text()
    else:
        page.evaluate("()=>calls[1].reject(Error('provider failure'))")
        page.wait_for_function("!document.querySelector('.restore-object-observations button').disabled")
        page.evaluate('(language)=>setLanguage(language)', target)
        assert page.evaluate('toastCopies[0].copy()') == page.evaluate("t('restoreObservation.approvalFailed')")
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('target', ['en','pt'])
def test_failed_refresh_keeps_observations_read_only_and_localizable(metadata, target):
    page = install_observations(metadata)
    open_report(page)
    page.evaluate('()=>{window.failedObservation=report(64).catch(()=>null)}')
    page.wait_for_function('calls.length===2')
    page.evaluate("()=>calls[1].reject(Error('Falhou'))")
    page.evaluate('()=>failedObservation')
    assert page.locator('.restore-object-observations button').is_disabled()
    assert page.locator('.restore-object-observations button').get_attribute('data-tooltip-description') == page.evaluate(
        "t('restoreObservation.inactive')")
    page.evaluate('(language)=>setLanguage(language)', target)
    root = page.locator('.restore-object-observations')
    assert root.locator('h3').inner_text() == page.evaluate("t('restoreObservation.title')")
    assert root.get_by_role('button').is_disabled()
    assert root.get_by_role('button').get_attribute('data-tooltip-description') == page.evaluate("t('restoreObservation.inactive')")
    assert page.evaluate('calls.length') == 2


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
def test_all_known_observation_and_recovery_labels_are_live(metadata, initial, target):
    page = install_observations(metadata)
    page.evaluate('(language)=>setLanguage(language)', initial)
    catalog = json.loads(Path('app/static/locales/en-US.json').read_text())
    states = [key.removeprefix('restoreObservation.recovery.') for key in catalog
              if key.startswith('restoreObservation.recovery.')]
    page.evaluate("""states=>{
      payload.restore_observations=[
        ...['AVAILABLE','IN_PROGRESS','ARCHIVED','UNVERIFIED','recover'].map((state,index)=>
          ({object_id:index,attempt_id:42,object_key:'Salvar',state,observed_at:null})),
        ...states.map((state,index)=>({object_id:index+10,attempt_id:42,object_key:'Carregando…',
          state:'ARCHIVED',recovery_state:state,observed_at:null,can_recover:true}))];
    }""", states)
    open_report(page)
    page.evaluate('(language)=>setLanguage(language)', target)
    root = page.locator('.restore-object-observations')
    for index, state in enumerate(['AVAILABLE','IN_PROGRESS','ARCHIVED','UNVERIFIED','recover']):
        expected = state if state == 'recover' else page.evaluate("key=>t('restoreObservation.'+key)",state)
        assert root.locator('li b').nth(index).inner_text() == expected
    for index, state in enumerate(states, start=5):
        assert page.evaluate("key=>t('restoreObservation.recovery.'+key)",state) in root.locator('li').nth(index).inner_text()
    assert root.get_by_role('button').count() == 0
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('result', ['resolve','reject'])
def test_observations_remain_readable_before_catalog_readiness(shell, result):
    page = shell
    install_metadata(page, delayed=True)
    install_observations(page)
    open_report(page)
    root = page.locator('.restore-object-observations')
    assert root.locator('h3').inner_text() == 'Independent S3 availability check'
    assert 'restoreObservation.' not in root.inner_text()
    page.evaluate("()=>"+('resolveReportCatalog()' if result == 'resolve' else 'rejectReportCatalog()'))
    expected = page.evaluate("t('restoreObservation.title')") if result == 'resolve' else 'Independent S3 availability check'
    assert root.locator('h3').inner_text() == expected
    assert page.evaluate('calls.length') == 1


@pytest.mark.parametrize('initial,target', [('en','pt'),('pt','en')])
def test_open_approval_popup_follows_language_without_reading_again(metadata, initial, target):
    page = install_observations(metadata)
    page.set_viewport_size({'width':390,'height':900})
    page.evaluate('(language)=>setLanguage(language)', initial)
    open_report(page)
    button = page.locator('.restore-object-observations').get_by_role('button')
    button.focus()
    popup = page.locator('#raijin-button-tooltip')
    popup.wait_for(state='visible')
    page.evaluate('(language)=>setLanguage(language)', target)
    description = page.evaluate("t('restoreObservation.confirm',{name:'Salvar'})")
    assert description in ' '.join(popup.inner_text().split())
    assert button.evaluate('(node)=>node===document.activeElement')
    assert page.evaluate('calls.length') == 1
    box = popup.bounding_box()
    assert box and box['x'] >= 0 and box['x'] + box['width'] <= 390
