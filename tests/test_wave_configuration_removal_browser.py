"""Real modal/controller/API helper; all fetches mocked, retry clock controlled."""
from datetime import datetime, timedelta, timezone
import os
import json
from pathlib import Path

import pytest
from test_wave_configurations_browser import production_styles

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


@pytest.fixture
def page():
    pw = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    start = shell.index('  <div id="wave-configuration-entry"')
    markup = shell[start:shell.index('  <section class="card"><div class="row"><h2>Ondas</h2>', start)]
    prerequisites = ''.join(f'<button id="{key}"></button>' for key in (
        'source-validate-destination', 'source-edit-action', 'source-discovery-action', 'waves-queue-all'))
    prerequisites += '<div id="source-summary"><div id="source-summary-actions" class="source-summary-actions"></div></div>'
    with pw.sync_playwright() as p:
        browser = p.chromium.launch(headless=True, args=['--no-sandbox'])
        page = browser.new_page(viewport={'width': 1280, 'height': 900})
        page.route('**/*', lambda route: route.fulfill(content_type='text/html', body=
            f'<style>{production_styles(shell)}</style>{markup}{prerequisites}'))
        page.goto('http://raijin.test/')
        page.evaluate('''() => {
          window.selectedSource=34;window.sources=[{id:34,name:'varstation-static',pipeline_wave_creation_locked:true}];
          window.raijinConsoleRole='OPERATOR';window.calls=[];window.notes=[];window.outcomes=['busy','busy','busy'];
          window.deleteAttempts=0;window.failRefresh=false;
          window.$=s=>document.querySelector(s);window.fmt=String;window.bytes=v=>v+' B';window.raijinLocale=()=> 'pt-BR';
          window.syncSourceDependentControls=()=>{};window.loadSummary=async()=>{};window.showWaveCreationMethod=()=>{};
          window.say=value=>notes.push(value);window.ask=async()=>true;
          window.previewAutomaticWaves=window.previewPrefixWaves=window.previewPrioritizedWaveImport=window.previewImportPipelineFile=window.previewDynamicWaves=()=>{};
          window.escape=value=>String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
          window.openModal=id=>$(id).classList.remove('hidden');window.closeModal=id=>$(id).classList.add('hidden');
          window.items=[{id:21,source_id:34,pipeline_run_id:52,mode:'import-pipeline',revision:1,status:'QUEUED',wave_count:0,
            can_edit:true,can_delete:true,parameters:{max_bytes:10,restore_days:7,restore_tier:'BULK',transfer_strategy:'AS_OBJECTS_AVAILABLE'},
            initial_parameters:{},data_totals:{objects:1284,size_bytes:1234}}];
          window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.API_READ_CACHE_MS=0;window.API_READ_TIMEOUT_MS=30000;
          window.operationalInventoryKnown=new Map();window.operationalDeliveryKnown=new Map();window.sourceCatalogRevision=0;window.projectScopedPath=p=>p;window.consoleAuthenticationRequired=()=>false;
          window.showProjectionReadInfo=()=>{};window.consoleCsrfToken=()=> 'csrf-removal-test';
          window.fetch=async(path,options={})=>{
            const method=options.method||'GET';calls.push({path,method,csrf:options.headers?.get('x-raijin-csrf-token')});
            const reply=(status,detail,headers={})=>new Response(JSON.stringify({detail}),{status,headers});
            if(method==='DELETE'){
              const outcome=outcomes[deleteAttempts++]||'busy';
              if(outcome==='network')throw new TypeError('Failed to fetch');
              if(outcome==='unconfirmed')return new Response(JSON.stringify({removed:false}),{status:200});
              if(outcome==='busy')return reply(409,'Source is materializing or changing a configuration; refresh and try again',{'X-Raijin-Error-Code':'SOURCE_CONFIGURATION_BUSY'});
              if(outcome==='started')return reply(409,'Only queued configurations that have never started can be removed');
              if(outcome==='revision')return reply(409,'Configuration changed; refresh before removing');
              if(typeof outcome==='number')return reply(outcome,'Request rejected');
              items=[];return new Response(JSON.stringify({removed:true,configuration_id:21}),{status:200});
            }
            if(window.stallRefresh&&deleteAttempts)return new Promise(()=>{});
            if(window.waitRefresh&&deleteAttempts)return new Response(JSON.stringify({raijin_async_read:
              {state:'WAITING',retry_after_seconds:1}}),{status:202});
            if(failRefresh&&deleteAttempts)return reply(503,'List temporarily unavailable');
            return new Response(JSON.stringify({items,next_before_id:null}),{status:200});
          };
        }''')
        page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('function apiErrorMessage(')))
        page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/wave-configurations.js').read_text())
        page.evaluate('openWaveConfigurations()')
        page.locator('[data-config-delete="21"]').wait_for()
        page.clock.install()
        page.clock.pause_at(datetime.now(timezone.utc)+timedelta(seconds=1))
        yield page
        browser.close()


def begin(page, outcomes):
    page.evaluate('value=>window.outcomes=value', outcomes)
    page.locator('[data-config-delete="21"]').click()
    page.wait_for_function('deleteAttempts===1')


def advance_retry(page, ms):
    page.clock.run_for(ms)


@pytest.mark.parametrize('outcome,english,portuguese', [
    ('revision', 'Configuration changed; refresh before removing',
     'A configuração mudou. Atualize a lista antes de remover.'),
    ('started', 'Only queued configurations that have never started can be removed',
     'Somente configurações na fila que nunca foram iniciadas podem ser removidas.'),
])
def test_rejection_details_translate_live_without_repeating_delete(page, outcome, english, portuguese):
    page.add_script_tag(content=Path('app/static/vendor/i18next-26.0.0.min.js').read_text())
    resources = {lang: {'translation': json.loads(Path(f'app/static/locales/{lang}.json').read_text())}
                 for lang in ('en-US', 'pt-BR')}
    page.evaluate("""async resources=>{
      await i18next.init({lng:'pt-BR',fallbackLng:'pt-BR',keySeparator:false,nsSeparator:false,resources});
      window.t=(key,values)=>i18next.t(key,values);
    }""", resources)
    begin(page, [outcome])
    status = page.locator('#wave-configuration-removal-status')
    page.wait_for_function("document.querySelector('#wave-configuration-removal-status').dataset.state==='error'")
    assert portuguese in status.inner_text()
    calls = page.evaluate('calls.length')
    for locale, text in [('en-US', english), ('pt-BR', portuguese)]:
        page.evaluate("""async locale=>{
          await i18next.changeLanguage(locale);
          document.dispatchEvent(new Event('raijin:language-changed'));
        }""", locale)
        assert text in status.inner_text()
    assert page.evaluate('deleteAttempts') == 1 and page.evaluate('calls.length') == calls


def test_busy_is_three_attempts_with_increasing_wait_and_persistent_inline_failure(page):
    begin(page, ['busy', 'busy', 'busy'])
    status = page.locator('#wave-configuration-removal-status')
    assert status.is_visible() and 'Nova tentativa em 1 s (2 de 3)' in status.inner_text()
    assert page.locator('[data-config-delete="21"]').is_disabled()
    assert page.locator('#wave-configurations-refresh').is_disabled()
    assert page.locator('#wave-create-submit').is_disabled()
    advance_retry(page, 999); assert page.evaluate('deleteAttempts') == 1
    advance_retry(page, 1); page.wait_for_function('deleteAttempts===2')
    assert 'Nova tentativa em 2 s (3 de 3)' in status.inner_text()
    advance_retry(page, 1999); assert page.evaluate('deleteAttempts') == 2
    advance_retry(page, 1); page.wait_for_function("document.querySelector('#wave-configuration-removal-status').dataset.state==='error'")
    assert page.evaluate('deleteAttempts') == 3
    assert 'Nada foi removido' in status.inner_text() and 'após 3 tentativas' in status.inner_text()
    assert status.get_attribute('role') == 'alert'
    assert page.locator('[data-config-delete="21"]').is_enabled()
    assert not page.locator('#wave-configuration-editor').is_visible()
    calls = page.evaluate("calls.filter(c=>c.method==='DELETE')")
    assert all(c['path']=='/api/sources/34/wave-configurations/21?revision=1' and c['csrf']=='csrf-removal-test' for c in calls)
    advance_retry(page, 5000)
    assert status.is_visible() and page.evaluate('deleteAttempts') == 3


def test_busy_then_success_refreshes_list_and_reports_confirmed_removal(page):
    begin(page, ['busy', 'success'])
    advance_retry(page, 1000)
    page.wait_for_function("document.querySelector('#wave-configuration-removal-status').dataset.state==='success'")
    assert page.evaluate('deleteAttempts') == 2
    assert page.locator('[data-config-delete]').count() == 0
    assert 'Configuração #21 removida da fila.' in page.locator('#wave-configuration-removal-status').inner_text()
    assert page.locator('#wave-configurations-refresh').is_enabled()
    import json
    catalog=json.loads(Path('app/static/locales/en-US.json').read_text())
    page.evaluate(r"""catalog=>{
      window.t=(key,values={})=>(catalog[key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""",catalog)
    assert 'Configuration #21 was removed from the queue.' in page.locator('#wave-configuration-removal-status').inner_text()
    assert page.evaluate('deleteAttempts') == 2


@pytest.mark.parametrize('outcome', ['started', 'revision', 403, 423])
def test_non_busy_conflict_or_admission_failure_after_wait_is_never_retried(page, outcome):
    begin(page, ['busy', outcome, 'success'])
    advance_retry(page, 1000)
    page.wait_for_function("document.querySelector('#wave-configuration-removal-status').dataset.state==='error'")
    advance_retry(page, 3000)
    assert page.evaluate('deleteAttempts') == 2
    assert 'Nada foi removido' in page.locator('#wave-configuration-removal-status').inner_text()
    assert page.locator('[data-config-delete="21"]').count() == 1


@pytest.mark.parametrize('outcome', ['revision', 403, 423])
def test_generic_rejection_without_busy_code_is_not_retried(page, outcome):
    begin(page, [outcome, 'success'])
    page.wait_for_function("document.querySelector('#wave-configuration-removal-status').dataset.state==='error'")
    advance_retry(page, 3000)
    assert page.evaluate('deleteAttempts') == 1


@pytest.mark.parametrize('outcome', ['network', 500, 'unconfirmed'])
def test_ambiguous_failure_is_not_retried_or_falsely_reported_as_not_removed(page, outcome):
    begin(page, [outcome, 'success'])
    page.wait_for_function("document.querySelector('#wave-configuration-removal-status').dataset.state==='error'")
    advance_retry(page, 3000)
    message = page.locator('#wave-configuration-removal-status').inner_text()
    assert 'Não foi possível confirmar' in message and 'Nada foi removido' not in message
    assert page.evaluate('deleteAttempts') == 1


def test_confirmed_delete_with_failed_refresh_is_not_reported_as_failed_deletion(page):
    page.evaluate('window.failRefresh=true')
    begin(page, ['success'])
    page.wait_for_function("document.querySelector('#wave-configuration-removal-status').dataset.state==='error'")
    message = page.locator('#wave-configuration-removal-status').inner_text()
    assert 'Configuração #21 removida, mas' in message and 'Nada foi removido' not in message
    assert page.evaluate('deleteAttempts') == 1


def test_confirmed_delete_with_hanging_refresh_releases_controls_without_retrying_delete(page):
    page.evaluate('window.stallRefresh=true')
    begin(page, ['success'])
    page.wait_for_function("calls.filter(call=>call.method==='GET').length>=2")
    advance_retry(page, 15000)
    page.wait_for_function("document.querySelector('#wave-configuration-removal-status').dataset.state==='error'")
    assert 'Configuração #21 removida, mas' in page.locator('#wave-configuration-removal-status').inner_text()
    assert page.evaluate('deleteAttempts') == 1
    assert page.locator('#wave-configurations-refresh').is_enabled()
    assert page.locator('[data-config-delete="21"]').is_disabled()


def test_confirmed_delete_with_admission_wait_has_a_deadline(page):
    page.evaluate('window.waitRefresh=true')
    begin(page, ['success'])
    page.wait_for_function("calls.filter(call=>call.method==='GET').length>=2")
    advance_retry(page, 15000)
    page.wait_for_function("document.querySelector('#wave-configuration-removal-status').dataset.state==='error'")
    assert 'Configuração #21 removida, mas' in page.locator('#wave-configuration-removal-status').inner_text()
    assert page.evaluate('deleteAttempts') == 1
    assert page.locator('#wave-configurations-refresh').is_enabled()
    assert page.locator('[data-config-delete="21"]').is_disabled()


@pytest.mark.parametrize('leave', ['hidden', 'source'])
def test_leaving_context_stops_scheduled_retries(page, leave):
    begin(page, ['busy', 'success'])
    if leave == 'hidden': page.evaluate("$('#wave-configurations-modal').classList.add('hidden')")
    else: page.evaluate("selectedSource=99;syncSourceDependentControls()")
    advance_retry(page, 3000)
    assert page.evaluate('deleteAttempts') == 1


def test_existing_guard_keeps_modal_open_during_an_active_request(page):
    begin(page, ['busy', 'success'])
    page.evaluate("closeModal('#wave-configurations-modal')")
    assert page.locator('#wave-configurations-modal').is_visible()
    assert page.locator('#wave-configuration-removal-status').is_visible()
    assert 'solicitação já enviada' in page.evaluate('notes.at(-1)')
    advance_retry(page, 1000)
    page.wait_for_function("document.querySelector('#wave-configuration-removal-status').dataset.state==='success'")


def test_duplicate_click_cannot_create_parallel_retry_loops(page):
    begin(page, ['busy', 'busy', 'busy'])
    page.locator('[data-config-delete="21"]').dispatch_event('click')
    assert page.evaluate('deleteAttempts') == 1
    advance_retry(page, 1000)
    assert page.evaluate('deleteAttempts') == 2
