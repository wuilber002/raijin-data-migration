"""Real Chromium download, consent gate, revocation and abandoned drafts."""
import os
from pathlib import Path

import pytest
from test_wave_configuration_draft_browser import page

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')


@pytest.fixture
def screen(page):
    page.set_default_timeout(7000)
    page.evaluate('''() => {
      const base=api;
      window.previewResult={objects:1284,bytes:12345,estimated_waves:3,storage_classes:[],
        missing:4,missing_examples:['missing-a'],missing_digest:'missing-v1',accepted_digest:'accepted-v1'};
      window.report={report_id:'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee',missing:4,objects:1284,
        filename:'missing.csv',download_url:'/missing.csv'};
      window.api=async(url,options={})=>{
        if(url.endsWith('/missing-report')||url.endsWith('/confirm')||options.method==='DELETE'){
          calls.push({path:url,options});
          if(url.endsWith('/missing-report')&&window.delayReport)return new Promise(resolve=>window.finishReport=()=>resolve(structuredClone(report)));
          if(url.endsWith('/confirm'))return {confirmed:JSON.parse(options.body).accept_missing};
          return report;
        }
        return structuredClone(await base(url,options));
      };
      window.fetch=async()=>window.failDownload?new Response('{}',{status:503}):new Response('s3_uri,motivo\\r\\ns3://test-source/missing-a,ausente\\r\\n');
      for(const name of ['loadInventory','loadWaves','loadTasks','loadHealth','loadEvents','loadPipelineHistory'])window[name]=async()=>{};
    }''')
    shell=Path('app/static/index.html').read_text()
    offset=shell.index('function submitSelectedWaveMethod(')
    page.add_script_tag(content=shell[offset:shell.index('\n',offset)])
    start=shell.index('async function submitStorageClassFilteredImport(')
    end=shell.index('const loadSummaryWithStorageClassOptions=',start)
    page.add_script_tag(content=shell[start:end])
    page.add_script_tag(content=Path('app/static/import-missing-reports.js').read_text())
    return page


def upload(page,method='import-pipeline'):
    page.locator('#wave-creation-method').select_option(method)
    prefix='import-pipeline' if method=='import-pipeline' else 'priority-import'
    page.locator('#'+prefix+'-file').set_input_files({'name':'objects.txt','mimeType':'text/plain','buffer':b's3://test-source/found\ns3://test-source/missing-a'})
    page.locator('[data-missing-download]').wait_for()


def test_switching_locale_preserves_download_and_explicit_consent(screen):
    page=screen
    upload(page)
    download=page.locator('[data-missing-download]')
    assert 'Baixar CSV obrigatório' in download.inner_text()
    with page.expect_download():
        download.click()
    page.locator('[data-missing-accept]').check()
    status=page.locator('#missing-import-import-pipeline [role=status]')
    status.get_by_text('Download e aceite registrados.', exact=False).wait_for()
    before=page.evaluate('calls.length')
    page.evaluate("fixtureLocale='en-US';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
    assert 'Download and consent recorded' in status.inner_text()
    assert page.locator('[data-missing-accept]').is_checked()
    assert page.evaluate('calls.length') == before


@pytest.mark.parametrize('method',['import-pipeline','priority-import'])
def test_failed_revalidation_preserves_only_matching_preview_and_blocks_creation(screen,method):
    p=screen;upload(p,method)
    target='#import-pipeline-wave-preview' if method=='import-pipeline' else '#priority-import-wave-preview'
    function='previewImportPipelineFile' if method=='import-pipeline' else 'previewPrioritizedWaveImport'
    p.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    p.evaluate("()=>{RaijinPanelReads.fetchImportPreview=async()=>{throw Error('offline')}}")
    p.evaluate(f'{function}()')
    assert '1284' in p.locator(target).inner_text()
    assert 'não é válida para criação' in p.locator(target).inner_text()
    assert p.locator('#wave-create-submit').is_disabled()
    size='#dynamic-wave-size' if method=='import-pipeline' else '#priority-import-wave-size'
    p.locator(size).fill('11')
    p.evaluate(f'{function}()')
    assert '1284' not in p.locator(target).inner_text()
    assert p.locator('#wave-create-submit').is_disabled()


def test_preview_waits_for_admission_without_enabling_save_or_repeating_mutations(page):
    page.evaluate('''()=>{window.previewCalls=[];window.pendingTimers=[];window.setInterval=()=>0;Math.random=()=>0;
      const original=setTimeout;window.setTimeout=(fn,ms,...args)=>ms===5000?(pendingTimers.push(fn),original(()=>{},ms)):original(fn,ms,...args);
      window.api=async(path,options={})=>{previewCalls.push({path,method:options.method});
        if(path.includes('/preview'))return previewCalls.filter(c=>c.path.includes('/preview')).length===1
          ?{raijin_async_read:{state:'WAITING',retry_after_seconds:5}}
          :{objects:1,bytes:100,estimated_waves:1,storage_classes:[],missing:0,unavailable:0,filtered_out:0};
        throw Error('Unexpected mutation');};}''')
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.add_script_tag(content=Path('app/static/import-missing-reports.js').read_text())
    page.locator('#wave-creation-method').select_option('import-pipeline')
    page.locator('#import-pipeline-file').set_input_files({'name':'objects.txt','mimeType':'text/plain','buffer':b's3://test-source/found'})
    page.wait_for_function('pendingTimers.length===1')
    assert page.evaluate("raijinMissingImports.status().code")=='PREVIEW_PENDING'
    assert page.locator('#wave-create-submit').is_disabled()
    assert page.evaluate("previewCalls.every(c=>c.path.endsWith('/preview?managed_read=true') && c.method==='POST')")
    page.evaluate('pendingTimers.shift()()')
    page.wait_for_function("raijinMissingImports.status().code==='READY'")
    assert page.evaluate('previewCalls.length')==2


def test_closing_preview_cancels_wait_and_never_retries_a_mutation(page):
    page.evaluate('''()=>{window.previewCalls=[];window.pendingTimers=[];Math.random=()=>0;
      const original=setTimeout;window.setTimeout=(fn,ms,...args)=>ms===5000?(pendingTimers.push(fn),original(()=>{},ms)):original(fn,ms,...args);
      window.api=async(path,options={})=>{previewCalls.push({path,method:options.method});
        return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};};}''')
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.add_script_tag(content=Path('app/static/import-missing-reports.js').read_text())
    assert page.evaluate('''()=>{try{RaijinPanelReads.fetchImportPreview('/api/sources/34/waves/import-pipeline',
      {signal:new AbortController().signal,body:'{}',transport:api});return false}catch(error){return error instanceof TypeError}}''')
    page.locator('#wave-creation-method').select_option('import-pipeline')
    page.locator('#import-pipeline-file').set_input_files({'name':'objects.txt','mimeType':'text/plain','buffer':b's3://test-source/found'})
    page.wait_for_function('pendingTimers.length===1')
    page.get_by_role('button',name='Cancelar',exact=True).click()
    page.evaluate('pendingTimers.shift()()')
    page.wait_for_timeout(150)
    assert page.evaluate('previewCalls.length')==1
    assert page.evaluate('importPipelineContent')==''


def install_role_refresh(page, role='OPERATOR'):
    """The real auth observer was absent from the original import tests."""
    script=Path('app/static/console-auth-ui.js').read_text()
    controls=script[:script.index('  const installAdminSecurityAlerts =')]
    observer=script[script.index('      new MutationObserver(records => {'):script.index('    if (webAuthenticationEnabled) {')]
    page.add_script_tag(content=controls+f'''
      const consoleRole={role!r};
      const migrations=document.querySelector('#source-summary');
      markMigrationMutationControls(document);
      applyRoleControls(consoleRole);
    '''+observer.rsplit('    }',1)[0]+'})();')


@pytest.mark.parametrize('method',['import-pipeline','priority-import'])
@pytest.mark.parametrize('phase',['before-download','receiving','failed','downloaded','confirming','withdrawn'])
def test_role_refresh_never_bypasses_missing_download_and_consent(screen,method,phase):
    p=screen;upload(p,method)
    install_role_refresh(p)
    if phase in ('receiving','failed'):
        p.evaluate('''phase=>{
          if(phase==='failed')window.failDownload=true;
          else window.fetch=async()=>new Response(new ReadableStream({start(c){window.csvStream=c;}}));
        }''',phase)
        p.locator('[data-missing-download]').click()
        p.get_by_text('Download não confirmado:' if phase=='failed' else 'Recebendo o CSV completo…',exact=phase!='failed').wait_for()
    elif phase in ('downloaded','confirming','withdrawn'):
        with p.expect_download():p.locator('[data-missing-download]').click()
        if phase=='confirming':
            p.evaluate('''() => {const base=api;api=(url,opts)=>url.endsWith('/confirm')?new Promise(resolve=>window.completeConsent=()=>resolve({confirmed:true})):base(url,opts);}''')
            p.locator('[data-missing-accept]').click()
        elif phase=='withdrawn':
            p.locator('[data-missing-accept]').check()
            p.wait_for_function("!document.querySelector('#wave-create-submit').disabled")
            p.locator('[data-missing-accept]').uncheck()
    p.evaluate('''async() => {
      window.enabledFrames=[];
      for(let i=0;i<8;i++){
        syncSourceDependentControls();
        document.querySelector('#source-summary').append(document.createElement('span'));
        await new Promise(requestAnimationFrame);
        enabledFrames.push(!document.querySelector('#wave-create-submit').disabled);
      }
    }''')
    assert p.evaluate('enabledFrames')==[False]*8
    p.evaluate('submitSelectedWaveMethod()')
    assert not p.evaluate("calls.some(c=>c.options.method==='POST'&&!c.path.endsWith('/preview')&&!c.path.endsWith('/missing-report')&&!c.path.endsWith('/confirm'))")


@pytest.mark.parametrize('role',['OPERATOR','ADMIN','VIEWER'])
def test_role_refresh_preserves_business_locks_and_denies_viewers(screen,role):
    p=screen;upload(p)
    p.evaluate('''() => {
      const controls=document.createElement('div');controls.id='role-test-controls';
      controls.innerHTML='<button id="business-locked" data-required-role="OPERATOR" disabled>Busy</button><button id="business-ready" data-required-role="OPERATOR">Ready</button>';
      document.body.append(controls);
    }''')
    install_role_refresh(p,role)
    p.evaluate("document.querySelector('#source-summary').append(document.createElement('span'))")
    p.wait_for_function("document.querySelector('#business-ready').getAttribute('aria-disabled')!==null")
    assert p.locator('#business-locked').is_disabled()
    assert p.locator('#business-ready').is_disabled()==(role=='VIEWER')
    assert p.locator('#business-locked').get_attribute('aria-disabled')=='true'


@pytest.mark.parametrize('stage',['headers','body'])
def test_stalled_csv_times_out_and_allows_retry_without_unlocking_save(screen,stage):
    p=screen;upload(p);install_role_refresh(p);p.clock.install()
    p.evaluate('''stage=>{
      window.fetch=()=>stage==='headers'?new Promise(()=>{}):Promise.resolve(new Response(new ReadableStream({
        start(c){c.enqueue(new TextEncoder().encode('s3_uri,motivo\\r\\n'));},
        cancel(){window.readerCancelled=true;}
      })));
    }''',stage)
    p.locator('[data-missing-download]').click()
    p.get_by_text('Recebendo o CSV completo…',exact=True).wait_for()
    p.clock.fast_forward(30001)
    p.get_by_text('Tempo limite ao receber o CSV.',exact=False).wait_for()
    assert p.locator('[data-missing-download]').is_enabled()
    assert p.locator('[data-missing-accept]').is_disabled()
    assert p.locator('#wave-create-submit').is_disabled()
    if stage=='body':assert p.evaluate('readerCancelled')
    p.evaluate("window.fetch=async()=>new Response('s3_uri,motivo\\r\\ns3://test-source/missing-a,ausente\\r\\n')")
    with p.expect_download():p.locator('[data-missing-download]').click()
    assert p.locator('[data-missing-accept]').is_enabled()
    assert p.locator('#wave-create-submit').is_disabled()


@pytest.mark.parametrize('body',['','truncated'])
def test_empty_or_truncated_csv_is_not_a_confirmed_download(screen,body):
    p=screen;upload(p)
    p.evaluate('''body=>{report.csv_size_bytes=200;window.fetch=async()=>new Response(body);}''',body)
    p.locator('[data-missing-download]').click()
    p.get_by_text('CSV incompleto.',exact=False).wait_for()
    assert p.locator('[data-missing-accept]').is_disabled()
    assert p.locator('#wave-create-submit').is_disabled()
    assert not p.evaluate("calls.some(c=>c.path.endsWith('/confirm'))")


def test_cancel_while_receiving_csv_closes_reader_and_does_not_download_or_unlock(screen):
    p=screen;upload(p)
    p.evaluate('''() => {
      window.downloads=0;document.addEventListener('click',e=>{if(e.target.download)downloads++;});
      window.fetch=async()=>new Response(new ReadableStream({cancel(){window.readerCancelled=true;}}));
    }''')
    p.locator('[data-missing-download]').click()
    p.get_by_text('Recebendo o CSV completo…',exact=True).wait_for()
    p.get_by_role('button',name='Cancelar',exact=True).click()
    p.wait_for_function('window.readerCancelled===true')
    assert p.evaluate('downloads')==0
    assert not p.locator('#wave-configurations-modal').is_visible()
    assert p.locator('[data-missing-accept]').count()==0


@pytest.mark.parametrize('method',['import-pipeline','priority-import'])
def test_import_save_stays_locked_until_a_successful_current_preview(screen,method):
    p=screen;p.locator('#wave-creation-method').select_option(method)
    assert p.locator('#wave-create-submit').is_disabled()
    p.evaluate('window.delayPreview=true')
    prefix='import-pipeline' if method=='import-pipeline' else 'priority-import'
    p.locator('#'+prefix+'-file').set_input_files({'name':'objects.txt','mimeType':'text/plain','buffer':b's3://test-source/found'})
    p.wait_for_function('Boolean(window.finishPreview)')
    assert p.locator('#wave-create-submit').is_disabled()
    p.evaluate('finishPreview()')
    p.wait_for_function("!document.querySelector('#wave-create-submit').disabled")


def test_changed_preview_cancels_a_pending_download_and_invalidates_the_report(screen):
    p=screen;upload(p)
    p.evaluate('''() => {
      window.fetch=async()=>new Response(new ReadableStream({cancel(){window.readerCancelled=true;}}));
      window.downloads=0;document.addEventListener('click',e=>{if(e.target.download)downloads++;});
    }''')
    p.locator('[data-missing-download]').click()
    p.get_by_text('Recebendo o CSV completo…',exact=True).wait_for()
    p.evaluate("previewResult.missing_digest='changed';previewImportPipelineFile()")
    p.wait_for_function('window.readerCancelled===true')
    assert p.locator('[data-missing-accept]').is_disabled()
    assert p.locator('#wave-create-submit').is_disabled()
    assert p.locator('[data-missing-download]').is_enabled()
    assert p.evaluate('downloads')==0


def test_confirmed_selection_is_locked_while_preview_is_revalidated(screen):
    p=screen;upload(p)
    with p.expect_download():p.locator('[data-missing-download]').click()
    p.locator('[data-missing-accept]').check()
    p.wait_for_function("!document.querySelector('#wave-create-submit').disabled")
    p.evaluate("() => {window.delayPreview=true;void previewImportPipelineFile();}")
    assert p.locator('#wave-create-submit').is_disabled()
    assert p.locator('[data-missing-accept]').is_disabled()
    assert p.locator('[data-missing-download]').is_disabled()


@pytest.mark.parametrize('method',['import-pipeline','priority-import'])
def test_missing_preview_keeps_mandatory_consent_without_duplicate_key_warning(screen,method):
    p=screen;upload(p,method)
    card=p.locator('#wave-creation-card')
    assert card.locator('.missing-import-consent').count()==1
    assert card.get_by_text('Esta configuração excluirá 4 arquivo(s) ausente(s).',exact=False).is_visible()
    assert 'não foram encontrados no discovery atual' not in card.inner_text()
    assert card.locator('code').filter(has_text='missing-a').count()==0
    assert card.locator('[data-missing-download]').is_visible()
    assert card.locator('[data-missing-accept]').is_disabled()
    assert p.get_by_role('button',name='Salvar nova configuração',exact=True).is_disabled()
@pytest.mark.parametrize('method',['import-pipeline','priority-import'])
def test_actual_download_then_explicit_consent_unlocks_creation(screen,method,tmp_path):
    p=screen;upload(p,method)
    save=p.get_by_role('button',name='Salvar nova configuração',exact=True)
    assert save.is_disabled() and p.locator('[data-missing-accept]').is_disabled()
    p.locator('.missing-import-consent').screenshot(path=str(tmp_path/'mandatory-missing-report.png'))
    with p.expect_download() as received:
        p.locator('[data-missing-download]').click()
    assert received.value.suggested_filename=='missing.csv'
    assert save.is_disabled()
    p.locator('[data-missing-accept]').check()
    p.wait_for_function("!document.querySelector('#wave-create-submit').disabled")
    p.locator('[data-missing-accept]').uncheck()
    p.wait_for_function("document.querySelector('#wave-create-submit').disabled")
    p.locator('[data-missing-accept]').check()
    save.click()
    endpoint='prioritized-import' if method=='priority-import' else method
    p.wait_for_function("endpoint=>calls.some(c=>c.path.endsWith('/waves/'+endpoint)&&c.options.method==='POST')",arg=endpoint,timeout=5000)
    creation=p.evaluate("endpoint=>calls.find(c=>c.path.endsWith('/waves/'+endpoint)&&c.options.method==='POST')",endpoint)
    import json
    body=json.loads(creation['options']['body'])
    assert body['accept_missing'] is True and body['missing_report_id']=='aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
    assert not p.evaluate("calls.some(c=>c.options.method==='DELETE')")


def test_failed_download_does_not_unlock_consent_or_creation(screen):
    p=screen;upload(p);p.evaluate('window.failDownload=true')
    p.locator('[data-missing-download]').click()
    p.get_by_text('Download não confirmado:',exact=False).wait_for()
    assert p.locator('[data-missing-accept]').is_disabled()
    assert p.get_by_role('button',name='Salvar nova configuração',exact=True).is_disabled()
    assert not p.evaluate("calls.some(c=>c.path.endsWith('/confirm'))")


def test_preview_change_and_cancel_invalidate_the_previous_download_and_consent(screen):
    p=screen;upload(p)
    with p.expect_download():p.locator('[data-missing-download]').click()
    p.locator('[data-missing-accept]').check()
    p.wait_for_function("!document.querySelector('#wave-create-submit').disabled")
    p.evaluate("previewResult.accepted_digest='changed';previewImportPipelineFile()")
    p.wait_for_function("document.querySelector('#wave-create-submit').disabled")
    assert p.locator('[data-missing-accept]').is_disabled()
    assert p.evaluate("calls.some(c=>c.options.method==='DELETE')")
    p.get_by_role('button',name='Cancelar',exact=True).click()
    p.locator('#source-action-menu > summary').click()
    p.locator('#wave-configure-open').click()
    p.get_by_role('button',name='Nova configuração',exact=True).click()
    p.locator('#wave-creation-method').select_option('import-pipeline')
    assert p.locator('[data-missing-accept]').count()==0
    assert p.locator('#import-pipeline-file').evaluate('el=>el.files.length')==0


def test_cancel_during_report_preparation_revokes_the_late_report_without_reopening_draft(screen):
    p=screen;upload(p);p.evaluate('window.delayReport=true')
    p.locator('[data-missing-download]').click()
    p.wait_for_function('Boolean(window.finishReport)')
    p.get_by_role('button',name='Cancelar',exact=True).click()
    p.evaluate('finishReport()')
    p.wait_for_function("calls.some(c=>c.options.method==='DELETE')")
    assert p.locator('[data-missing-accept]').count()==0
    assert not p.locator('#wave-configurations-modal').is_visible()
    assert not p.evaluate("calls.some(c=>c.path.endsWith('/confirm'))")
