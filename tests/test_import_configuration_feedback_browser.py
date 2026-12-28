"""Real form/controller: failures are visible without discarding the draft."""
import os
from pathlib import Path
import pytest

from test_import_missing_reports_browser import screen, install_role_refresh
from test_wave_configuration_draft_browser import page

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


def upload_all_found(p, method='import-pipeline'):
    p.evaluate('''() => {
      sources[0].pipeline_wave_creation_locked=true;
      window.previewResult={objects:1288,bytes:2660000000000,estimated_waves:1,
        storage_classes:[],missing:0,unavailable:0,filtered_out:0};
      syncSourceDependentControls();
    }''')
    p.locator('#wave-creation-method').select_option(method)
    p.locator('#dynamic-wave-size').fill('5')
    p.locator('#dynamic-restore-days').fill('3')
    p.locator('#import-pipeline-file').set_input_files({
        'name':'corrected.txt','mimeType':'text/plain','buffer':b's3://test-source/found\n'})
    p.wait_for_function("document.querySelector('#import-pipeline-wave-preview').textContent.includes('1288')")
    p.wait_for_function("!document.querySelector('#wave-create-submit').disabled")


@pytest.mark.parametrize('status', [409, 422, 500, None])
def test_failed_save_shows_inline_error_and_preserves_file_and_parameters(screen, status):
    p=screen
    upload_all_found(p)
    install_role_refresh(p)
    p.evaluate('''status=>{
      const original=api;
      api=async(path,options={})=>{
        if(path.endsWith('/waves/import-pipeline')&&options.method==='POST'){
          calls.push({path,options});
          throw Object.assign(new Error('Falha controlada de gravação'),{status});
        }
        return original(path,options);
      };
    }''', status)
    p.locator('#wave-create-submit').click()
    message=p.locator('#wave-configuration-creation-message')
    message.get_by_text('Falha controlada de gravação',exact=False).wait_for()
    assert message.is_visible()
    assert 'O formulário foi preservado.' in message.inner_text()
    if status in (None, 500):assert 'Atualize a lista antes de reenviar' in message.inner_text()
    assert p.locator('#wave-configurations-modal').is_visible()
    assert p.locator('#wave-creation-card').is_visible()
    assert p.locator('#import-pipeline-file').evaluate('el=>el.files[0].name')=='corrected.txt'
    assert p.locator('#dynamic-wave-size').input_value()=='5'
    assert p.locator('#dynamic-restore-days').input_value()=='3'
    assert p.evaluate("importPipelineContent==='s3://test-source/found\\n'")
    assert p.locator('#wave-create-submit').is_enabled()
    assert p.evaluate("calls.filter(c=>c.path.endsWith('/waves/import-pipeline')&&c.options.method==='POST').length")==1
    before=p.evaluate('calls.length')
    p.evaluate("fixtureLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'The form was preserved.' in message.inner_text()
    assert 'Falha controlada de gravação' in message.inner_text()
    if status in (None,500):
        assert 'before resubmitting' in message.inner_text()
    p.evaluate("fixtureLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'O formulário foi preservado.' in message.inner_text()
    assert p.evaluate('calls.length')==before


@pytest.mark.parametrize('blocker,key', [('unavailable','unavailable'),('filtered_out','unavailable'),
                                       ('missing','consent'),('objects','empty')])
def test_import_preflight_blockers_translate_without_creating_configuration(screen,blocker,key):
    p=screen
    upload_all_found(p)
    p.evaluate("blocker=>{previewResult[blocker]=blocker==='objects'?0:1}",blocker)
    p.locator('#wave-create-submit').click()
    p.wait_for_function("document.querySelector('#wave-configuration-creation-status').dataset.state==='error'")
    before=p.evaluate('calls.length')
    for locale in ('en-US','pt-BR'):
        p.evaluate("locale=>{fixtureLocale=locale;document.dispatchEvent(new Event('raijin:language-changed'))}",locale)
        expected=p.evaluate("key=>t('migrationImportSubmission.'+key)",key)
        assert p.locator('#wave-configuration-creation-message').inner_text()==expected
    assert p.evaluate('calls.length')==before
    assert not p.evaluate("calls.some(c=>c.options.method==='POST'&&c.path.endsWith('/waves/import-pipeline'))")
    assert p.locator('#import-pipeline-file').evaluate('el=>el.files[0].name')=='corrected.txt'


@pytest.mark.parametrize('pipeline',[False,True])
def test_import_confirmation_and_pending_feedback_keep_locale_and_single_submission(screen,pipeline):
    p=screen
    upload_all_found(p)
    if not pipeline:
        p.evaluate("sources[0].pipeline_wave_creation_locked=false;syncSourceDependentControls()")
        p.select_option('#wave-creation-method','priority-import')
        p.locator('#priority-import-file').set_input_files({
            'name':'priority-private.txt','mimeType':'text/plain','buffer':b's3://test-source/found\n'})
        p.wait_for_function("document.querySelector('#priority-import-wave-preview').textContent.includes('1288')")
    p.evaluate("""pipeline=>{
      window.fmt=value=>new Intl.NumberFormat(fixtureLocale).format(value);
      if(!document.querySelector('#confirm-modal-message'))document.body.insertAdjacentHTML('beforeend',
        '<div id="confirm-modal-message"></div><button id="confirm-modal-submit"></button>');
      window.ask=(message,options={})=>{
        document.querySelector('#confirm-modal-message').textContent=message;
        document.querySelector('#confirm-modal-submit').textContent=options.confirmLabel;
        return new Promise(resolve=>window.answerImport=resolve);
      };
      const original=api,endpoint=pipeline?'import-pipeline':'prioritized-import';
      window.api=async(path,options={})=>{
        if(path.endsWith('/waves/'+endpoint)&&options.method==='POST'){
          calls.push({path,options});
          return new Promise(resolve=>window.finishImport=()=>resolve({status:'QUEUED',pipeline_run_id:99,objects:1288,waves:2,bytes:600}));
        }
        return original(path,options);
      };
    }""",pipeline)
    shell=Path('app/static/index.html').read_text()
    start=shell.index('async function confirmLocalizedAction(')
    p.add_script_tag(content=shell[start:shell.index('function openAwsSecretTemplateModal()',start)])
    p.locator('#wave-create-submit').click()
    p.wait_for_function('!!window.answerImport')
    before=p.evaluate('calls.length')
    p.evaluate("fixtureLocale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert '1,288 object(s)' in p.locator('#confirm-modal-message').inner_text()
    assert p.locator('#confirm-modal-submit').inner_text()=='Confirm registration'
    assert p.evaluate('calls.length')==before
    p.evaluate('answerImport(true)')
    p.wait_for_function('!!window.finishImport')
    message=p.locator('#wave-configuration-creation-message')
    assert ('Saving configuration' if pipeline else 'Saving priority waves') in message.inner_text()
    p.evaluate("fixtureLocale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert ('Salvando configuração' if pipeline else 'Salvando waves prioritárias') in message.inner_text()
    assert p.locator('#wave-create-submit').is_disabled()
    p.evaluate('finishImport()')
    p.wait_for_function('!window.raijinImportSubmissionBusy')
    for locale,text in [('en-US','1,288 object(s)'),('pt-BR','1.288 objeto(s)')]:
        p.evaluate("locale=>{fixtureLocale=locale;document.dispatchEvent(new Event('raijin:language-changed'))}",locale)
        assert text in p.evaluate('notes.at(-1)()')
    endpoint='import-pipeline' if pipeline else 'prioritized-import'
    assert p.evaluate("endpoint=>calls.filter(c=>c.options.method==='POST'&&c.path.endsWith('/waves/'+endpoint)).length",endpoint)==1


def test_pending_submission_cannot_be_reentered_or_unlocked_by_background_refresh(screen):
    p=screen
    upload_all_found(p)
    install_role_refresh(p)
    p.evaluate('window.delayCreate=true')
    p.locator('#wave-create-submit').click()
    p.wait_for_function('Boolean(window.finishCreate)')
    p.evaluate('''async()=>{
      for(let i=0;i<6;i++){
        syncSourceDependentControls();await loadSummary();
        document.querySelector('#source-summary').append(document.createElement('span'));
        await new Promise(requestAnimationFrame);
        if(!document.querySelector('#wave-create-submit').disabled)throw Error('Submission unlocked');
        void submitStorageClassFilteredImport(true);
      }
    }''')
    assert p.evaluate("calls.filter(c=>c.path.endsWith('/waves/import-pipeline')&&c.options.method==='POST').length")==1
    p.evaluate('finishCreate()')
    p.wait_for_function('!window.raijinImportSubmissionBusy')


def test_all_found_preview_stays_ready_during_source_and_role_refresh(screen):
    p=screen
    upload_all_found(p)
    install_role_refresh(p)
    p.evaluate('''async()=>{
      for(let i=0;i<10;i++){
        sources=[{...sources[0]}];syncSourceDependentControls();await loadSummary();
        document.querySelector('#source-summary').append(document.createElement('span'));
        await new Promise(requestAnimationFrame);
        if(document.querySelector('#wave-create-submit').disabled)throw Error('Validated list blocked');
      }
    }''')
    assert p.locator('#wave-create-submit').is_enabled()
    assert p.locator('[data-missing-accept]').count()==0


def test_preview_validation_detail_is_visible_inside_the_form(screen):
    p=screen
    p.evaluate('''()=>{
      const original=api;
      api=async(path,options={})=>{
        if(path.endsWith('/prioritized-import/preview'))throw Object.assign(new Error('Line 15 belongs to another bucket'),{status:422});
        return original(path,options);
      };
    }''')
    p.locator('#wave-creation-method').select_option('import-pipeline')
    p.locator('#import-pipeline-file').set_input_files({
        'name':'invalid.txt','mimeType':'text/plain','buffer':b's3://wrong/found'})
    p.get_by_text('A lista não pôde ser validada: Line 15 belongs to another bucket',exact=True).wait_for()
    assert p.locator('#wave-create-submit').is_disabled()


def test_file_change_while_confirmation_open_cannot_submit_old_list(screen):
    p=screen
    upload_all_found(p)
    p.evaluate('() => {ask=()=>new Promise(resolve=>window.finishAsk=resolve);}')
    p.locator('#wave-create-submit').click()
    p.wait_for_function('Boolean(window.finishAsk)')
    p.locator('#import-pipeline-file').set_input_files({
        'name':'replacement.txt','mimeType':'text/plain','buffer':b's3://test-source/replacement'})
    p.evaluate('finishAsk(true)')
    p.wait_for_function('!window.raijinImportSubmissionBusy')
    assert not p.evaluate("calls.some(c=>c.path.endsWith('/waves/import-pipeline'))")
    assert 'O formulário mudou' in p.locator('#wave-configuration-creation-message').inner_text()


def test_missing_import_is_still_blocked_without_delivery_and_consent(screen):
    p=screen
    p.locator('#wave-creation-method').select_option('import-pipeline')
    p.locator('#import-pipeline-file').set_input_files({
        'name':'missing.txt','mimeType':'text/plain','buffer':b's3://test-source/missing'})
    p.locator('[data-missing-download]').wait_for()
    p.evaluate('submitStorageClassFilteredImport(true)')
    p.get_by_text('Baixe o CSV obrigatório dos ausentes e confirme a exclusão antes de salvar. Nada foi cadastrado.',exact=True).wait_for()
    assert p.locator('#wave-create-submit').is_disabled()
    assert not p.evaluate("calls.some(c=>c.path.endsWith('/waves/import-pipeline'))")
