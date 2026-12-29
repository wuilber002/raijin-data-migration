"""Exercise the real shell and translation runtime without loading production data."""
import os
import re
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from test_restore_monitor_browser import install_popup
from test_restore_statistics_browser import browser

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
STATIC = Path('app/static')


@pytest.fixture
def shell(browser):
    page = browser.new_page()
    page.set_default_timeout(5000)
    html = (STATIC / 'index.html').read_text()
    markup = re.sub(r'<script\b[^>]*>.*?</script>', '', html, flags=re.S)
    assets = ('vendor/i18next-26.0.0.min.js', 'vendor/i18next-http-backend-3.0.2.min.js', 'i18n.js')
    scripts = ''.join(f'<script defer src="/static/{name}"></script>' for name in assets)
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))

    def route(request):
        path = urlsplit(request.request.url).path
        if path == '/':
            return request.fulfill(body=markup.replace('</head>', scripts+'</head>'), content_type='text/html')
        if path.startswith('/static/') and Path('app'+path).is_file():
            return request.fulfill(path=Path('app'+path))
        request.abort()

    page.route('**/*', route)
    page.goto('https://console.test/')
    page.evaluate('raijinI18nReady')
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('function escape(')))
    install_popup(page)
    yield page
    page.close()
    assert not errors


def install_locale_refresh(page, html):
    # These isolated modal tests do not mount the source combobox controller.
    # Its rendering and literal source names have separate browser coverage.
    page.evaluate("window.renderSourceCombobox??=()=>{}")
    start=html.index('function refreshLocalizedView()')
    page.add_script_tag(content=html[start:html.index('\n}',start)+2]+
                        "\ndocument.addEventListener('raijin:language-changed',refreshLocalizedView);")


@pytest.fixture
def discovery_form(shell):
    page=shell
    html=(STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.openModal=id=>$(id).classList.remove('hidden');
      window.closeModal=id=>$(id).classList.add('hidden');
      window.selectedSource='17';
      window.sources=[{id:17,discovery_generation:1,last_discovery_mode:'INVENTORY_FILE'}];
      window.notices=[];window.calls=[];window.reads=[];
      window.say=(message,level)=>notices.push({message,level});
      window.notice=()=>notices.at(-1).message();
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      for(const fn of ['loadSources','loadSummary','loadEvents','loadHealth','loadDiscoveryQueue','loadInventory',
                       'resetInventoryCursor','loadWaves','loadTasks','refreshMigration'])window[fn]=()=>reads.push(fn);
      document.querySelectorAll('.view').forEach(node=>node.classList.remove('active'));
      $('#view-migrations').classList.add('active');
    }""")
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const fmt =')))
    page.add_script_tag(content=html[html.index('function selectedSourceHasDiscovery('):html.index('const selectSourceBeforeRediscovery=')]
                        +html[html.index('function openDiscoveryModal('):html.index('let discoveryChangesController=')])
    page.add_script_tag(content=next(line for line in html.splitlines() if
                                    line.startswith("$('#discovery-form').addEventListener('submit'")))
    install_locale_refresh(page,html)
    page.evaluate("openDiscoveryModal()")
    return page


def test_rediscovery_preserves_reason_and_pending_manifest(discovery_form):
    page=discovery_form
    page.evaluate("setLanguage('en')")
    assert page.inner_text('#discovery-modal-title')=='Run rediscovery'
    assert page.inner_text('#source-discovery-action')=='Run rediscovery'
    assert 'previous discovery used an inventory file' in page.inner_text('#rediscovery-method-warning')
    page.click('#discovery-submit')
    assert 'longer than 10' in page.evaluate('notice()')
    page.fill('#rediscovery-justification','Confirm inventory updates')
    page.check('#discovery-mode-file')
    page.fill('#inventory-manifest-uri','s3://test/list/manifest.json')
    page.click('#discovery-submit')
    page.evaluate("setLanguage('pt')")
    assert 'mais de 10' in page.evaluate('notice()')
    assert page.inner_text('#discovery-submit')=='Executar re-discovery'
    assert page.is_disabled('#discovery-submit')
    assert page.input_value('#rediscovery-justification')=='Confirm inventory updates'
    assert page.evaluate('reads')==[]
    assert page.evaluate('calls.map(c=>[c.path,c.options.method,JSON.parse(c.options.body)])')==[
        ['/api/sources/17/rediscovery/inventory/manifest','POST',
         {'manifest_uri':'s3://test/list/manifest.json','justification':'Confirm inventory updates'}]]
    page.evaluate("calls[0].resolve({job_id:137})")
    assert 'job #137 na fila' in page.evaluate('notice()')
    page.evaluate("setLanguage('en')")
    assert 'Rediscovery via S3 Inventory queued as job #137' in page.evaluate('notice()')
    assert page.evaluate('calls.length')==1


def test_inventory_failure_keeps_file_and_localizes_row_numbers(discovery_form):
    page=discovery_form
    page.evaluate('sources[0].discovery_generation=0;openDiscoveryModal()')
    page.check('#discovery-mode-file')
    page.click('#discovery-submit')
    assert 'Selecione o arquivo' in page.evaluate('notice()')
    page.set_input_files('#inventory-file',{'name':'local.csv','mimeType':'text/csv','buffer':b'Key,Size\na,1\n'})
    page.click('#discovery-submit')
    page.evaluate("calls[0].reject(Error('Inventory row 1234 has negative size'))")
    assert '1.234' in page.evaluate('notice()')
    page.evaluate("setLanguage('en')")
    assert 'Negative size on inventory row 1,234' in page.evaluate('notice()')
    assert page.evaluate("$('#inventory-file').files[0].name")=='local.csv'
    assert page.evaluate("calls[0].options.body.get('inventory_file').name")=='local.csv'
    assert page.evaluate('calls.map(c=>c.path)')==['/api/sources/17/inventory/upload']
    assert page.evaluate('reads')==[]
    page.click('#discovery-submit')
    page.evaluate('calls[1].resolve({inserted:1234})')
    assert '1,234' in page.evaluate('notice()')
    page.evaluate("setLanguage('pt')")
    assert '1.234' in page.evaluate('notice()')
    assert page.evaluate('calls.length')==2


def test_discovery_distinguishes_queued_action_from_refresh_failure(discovery_form):
    page=discovery_form
    page.evaluate("()=>{sources[0].discovery_generation=0;openDiscoveryModal();loadSummary=async()=>{throw Error('offline')}}")
    page.click('#discovery-submit')
    page.evaluate('calls[0].resolve({job_id:1234})')
    assert 'sem repetir o envio' in page.evaluate('notice()')
    page.evaluate("setLanguage('en')")
    assert 'Discovery queued as job #1234' in page.evaluate('notices[0].message()')
    assert 'without resubmitting' in page.evaluate('notice()')
    assert page.evaluate('calls.map(c=>c.path)')==['/api/sources/17/discovery']


def test_rediscovery_review_switches_without_query_or_approval_replay(shell):
    page=shell
    html=(STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.openModal=id=>$(id).classList.remove('hidden');
      window.closeModal=id=>$(id).classList.add('hidden');
      window.calls=[];window.selectedSource='17';window.raijinSelectedProjectId='8';
      window.refreshMigration=()=>calls.push('refresh');
      window.loadSummary=async()=>{};window.sourceSummaryPresentation=()=>({
        discovery:{changes:{MODIFIED:1234,UPDATED:1},pending_modified_changes:1},
        destination_validation:{current_for_modified_changes:true}});
      window.RaijinPanelReads={fetchLong:async path=>{
        calls.push(path);
        if(path.includes('summary'))return {source_id:17,destination_validation:{current_for_modified_changes:true}};
        return [{object_key:'Salvar',type:'MODIFIED',previous_size_bytes:0,current_size_bytes:1536,
          detected_at:'2026-12-27T20:15:00Z'},
          {object_key:'<test>',type:'UPDATED',reprocessed_object_id:3456}];
      }};
      window.ask=(message,options)=>new Promise(resolve=>{
        $('#confirm-modal-message').textContent=message;
        $('#confirm-modal-submit').textContent=options.confirmLabel;
        window.answer=resolve;
      });
      document.querySelectorAll('.view').forEach(node=>node.classList.remove('active'));
      $('#view-migrations').classList.add('active');
      document.body.insertAdjacentHTML('beforeend','<div id="source-message-banner"><span id="source-message-content"></span><small id="source-message-count"></small></div>');
    }""")
    for prefix in ('const fmt =','const bytes =','function inventoryText('):
        page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith(prefix)))
    start=html.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=html[start:html.index('\n}',start)+2])
    page.add_script_tag(content=html[html.index('let sourceMessageRotationTimer='):html.index('// The release contract is selected')])
    start=html.index('let discoveryChangesController=')
    page.add_script_tag(content=html[start:html.index('// Contextual help',start)])
    install_locale_refresh(page,html)
    page.evaluate('loadSummary()')
    assert 'Modificado: 1.234' in page.inner_text('#source-message-content')
    page.get_by_role('button',name='Ver alterações').click()
    content=page.locator('#discovery-changes-content')
    action=content.locator('button')
    action.focus()
    page.evaluate("setLanguage('en')")
    assert 'Modified: 1,234' in page.inner_text('#source-message-content')
    assert page.locator('#source-message-content button').inner_text()=='View changes'
    assert content.locator('th').nth(1).inner_text()=='Change type'
    assert content.locator('code').all_inner_texts()==['Salvar','<test>']
    assert content.locator('tr').nth(1).locator('td').all_inner_texts()[1:4]==['Modified','0 B','1.5 KB']
    assert content.locator('tr').nth(2).locator('td').all_inner_texts()[1:]==['Updated','—','—','—','Prepared (#3456)']
    assert content.locator('button:focus').count()==1
    page.evaluate('()=>{window.approval=reprocessModifiedDiscoveryObjects()}')
    assert 'Historical versions' in page.inner_text('#confirm-modal-message')
    page.evaluate("setLanguage('pt')")
    assert '1,5 KB' in content.inner_text()
    assert 'Preparar reprocessamento' in page.inner_text('#confirm-modal-submit')
    page.evaluate('answer(false);approval')
    assert page.evaluate('calls')==['/api/sources/17/discovery-changes?limit=100','/api/sources/17/summary?operational=true']


def test_oci_validation_outcomes_and_stale_counts_switch_in_place(shell):
    page=shell
    html=(STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.selectedSource='17';window.raijinSelectedProjectId='8';
      window.validation={status:'FAILED',missing:1234,size_mismatches:0,metadata_mismatches:null,extras:1};
      window.sources=[{id:17,destination_validation:validation}];
      window.loadSummary=async()=>resetSourceMessages();
      window.calls=[];window.notices=[];window.say=message=>notices.push(message);
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.confirmLocalizedAction=async()=>true;
      document.body.insertAdjacentHTML('beforeend','<div id="source-message-banner"><span id="source-message-content"></span><small id="source-message-count"></small></div>');
    }""")
    for prefix in ('const fmt =','const sourceControlCopy='):
        page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith(prefix)))
    page.add_script_tag(content=html[html.index('let sourceMessageRotationTimer='):html.index('// The release contract is selected')])
    page.add_script_tag(content=html[html.index('function validationCount('):html.index('async function queuePlannedWave(')])
    banner=page.locator('#source-message-content')
    page.evaluate('loadSummary()')
    assert 'validação OCI falhou' in banner.inner_text()
    page.evaluate("setLanguage('en')")
    assert 'Current differences are unknown' in banner.inner_text()
    assert '1,234' not in banner.inner_text()
    page.evaluate("validation.status='STALE';loadSummary()")
    assert 'out of date' in banner.inner_text()
    assert 'mismatch' not in banner.inner_text()
    page.evaluate("validation.status='DIFFERENT';loadSummary()")
    assert '1,234 missing' in banner.inner_text()
    assert '0 size mismatch' in banner.inner_text()
    assert '— Raijin provenance' in banner.inner_text()
    page.evaluate("setLanguage('pt')")
    assert '1.234 ausente' in banner.inner_text()
    assert banner.get_attribute('data-popup-text')==banner.inner_text()
    assert banner.get_attribute('title') is None
    page.evaluate('()=>{window.pending=validateDestination()}')
    page.evaluate("setLanguage('en')")
    assert 'Validating OCI destination' in page.evaluate('notices.at(-1)()')
    page.evaluate("calls[0].reject(Error('OCI destination provenance read failed: ServiceError (403 Denied)'));pending")
    assert 'provenance metadata' in page.evaluate('notices.at(-1)()')
    page.evaluate("setLanguage('pt')")
    assert 'metadados de proveniência' in page.evaluate('notices.at(-1)()')
    assert '403 Denied' in page.evaluate('notices.at(-1)()')
    assert page.evaluate('calls.map(c=>c.path)')==['/api/sources/17/validate-destination']


def test_aws_templates_preserve_clipboard_and_policy_during_switch(shell):
    html=(STATIC/'index.html').read_text()
    shell.evaluate("""()=>{
      window.$=s=>document.querySelector(s);
      window.say=msg=>window.feedback=msg;
      window.copies=[];
      Object.defineProperty(navigator,'clipboard',{value:{writeText:async value=>copies.push(value)}});
    }""")
    shell.add_script_tag(content=html[html.index('async function copyAwsSecretTemplate('):html.index('function updateAwsConnectionRegistrationState(')])
    shell.add_script_tag(content=html[html.index('let awsTemplateSession='):html.index('async function openAwsConnectionPermissionTemplates(')])
    shell.evaluate("""()=>{
      awsTemplateSession={label:'Salvar',role:'MIGRATION',phase:'ready',count:1,warnings:[]};
      $('#aws-connection-permission-template-json').value='{"name":"Salvar"}';
      return copyAwsSecretTemplate();
    }""")
    for lang, message, role in [('en','JSON template copied','Migration role'),('pt','Modelo JSON copiado','Role de migração')]:
        shell.evaluate('lang=>setLanguage(lang)',lang)
        assert message in shell.evaluate('feedback()')
        assert role in shell.text_content('#aws-connection-permission-template-note')
        assert shell.text_content('#aws-connection-permission-template-title').endswith('Salvar')
        assert shell.input_value('#aws-connection-permission-template-json')=='{"name":"Salvar"}'
        assert shell.evaluate('copies')==[shell.text_content('#aws-secret-json-template').strip()]


def test_aws_secret_locale_keeps_selection_rejections_and_cached_data(shell):
    page=shell
    html=(STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.awsConnections=[{secret_ocid:'a',label:'Salvar'},{secret_ocid:'b',label:'Excluir',archived_at:'2026'}];
      window.awsSecrets=[];window.calls=[];window.consoleRoleDenied=()=>false;
      window.say=message=>window.notice=message;
      window.api=async path=>{
        calls.push(path);
        if(calls.length>1)throw Error('failed');
        return {refreshed_at:'2026',secrets:[
          {valid:true,ocid:'a',name:'test1',aws_account_id:'123'},
          {valid:true,ocid:'b',name:'test2',aws_account_id:'456'},
          {valid:false,ocid:'c',name:'Salvar',validation_error:'Expected schema_version 2'},
          {valid:false,ocid:'d',name:'test4',validation_error:'Missing or empty field(s): aws_account_id'},
          {valid:false,ocid:'e',name:'test5',validation_error:'v2 Secret contains unsupported field names'}]};
      };
      document.querySelectorAll('.view').forEach(node=>node.classList.remove('active'));
      $('#view-settings').classList.add('active');
      document.body.append($('#aws-connection-form'),$('#aws-secret-rejections'),$('#aws-secret-cache-status'));
    }""")
    page.add_script_tag(content=html[html.index('const awsSecretText='):html.index('function renderAwsConnectionOptions(')])
    install_locale_refresh(page,html)
    assert page.evaluate('loadAwsSecrets()')
    page.select_option('#aws-connection-secret','b')
    panel=page.locator('#aws-secret-rejections')
    panel.locator('summary').click()
    page.evaluate("setLanguage('en')")
    assert panel.locator('summary:focus').count()==1
    assert 'schema_version 2 is required' in panel.inner_text()
    assert 'Missing or empty required field(s): aws_account_id' in panel.inner_text()
    assert 'unsupported field names' in panel.inner_text()
    assert panel.locator('tbody td').first.inner_text()=='Salvar'
    assert 'previous connection Excluir is archived' in page.locator('#aws-connection-secret').inner_text()
    assert page.locator('#aws-connection-secret option[value=a]').evaluate("option=>option.disabled")
    assert '1 available' in page.inner_text('#aws-secret-cache-status')
    assert page.evaluate('calls.length')==1
    assert not page.evaluate('loadAwsSecrets()')
    assert 'previous data retained' in page.inner_text('#aws-secret-cache-status')
    page.evaluate("setLanguage('pt')")
    assert 'dados anteriores preservados' in page.inner_text('#aws-secret-cache-status')
    assert 'É esperado schema_version 2' in panel.inner_text()
    assert page.locator('#aws-connection-secret').input_value()=='b'
    assert page.locator('#aws-connection-register').is_enabled()
    assert page.evaluate('calls.length')==2
    page.add_script_tag(content=html[html.index("$('#aws-connection-secret').addEventListener('change'"):
                                     html.index("$('#discovery-form').addEventListener('submit'")])
    page.evaluate("""()=>{
      window.api=async (path,opts)=>{
        calls.push([path,JSON.parse(opts.body)]);
        throw Error('This Secret is already registered as an active AWS connection');
      };
      $('#aws-connection-form').requestSubmit();
    }""")
    assert 'já foi cadastrado' in page.evaluate('notice()')
    page.evaluate("setLanguage('en')")
    assert 'already registered' in page.evaluate('notice()')
    assert page.evaluate('calls.slice(2)')==[['/api/aws-connections',{'secret_ocid':'b'}]]
    assert page.locator('#aws-connection-secret').input_value()=='b'


def test_aws_connection_actions_and_confirmations_follow_language_without_replay(shell):
    page=shell
    html=(STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.openModal=selector=>$(selector).classList.remove('hidden');
      window.closeModal=selector=>$(selector).classList.add('hidden');
      window.awsConnections=[];window.calls=[];
      window.renderAwsConnectionOptions=window.renderAwsSecrets=()=>{};
      window.say=message=>window.notice=message;
      window.api=async (path,opts={})=>{
        calls.push([path,opts.method||'GET']);
        if(path.endsWith('precheck'))throw Error('Região do bucket de controle difere do perfil (sa-east-1).');
        if(opts.method==='POST')return {};
        if(opts.method==='DELETE')throw Error('An AWS connection with sources must be archived, not deleted');
        return [{id:7,label:'Salvar',aws_account_id:'00123',sources:1234,regions:[]},
          {id:8,label:'Excluir',aws_account_id:'00124',sources:0,regions:[]}];
      };
      document.body.append($('#aws-connections'));
    }""")
    page.add_script_tag(path=str(STATIC/'button-tooltips.js'))
    for start,end in [('let confirmationResolver=','function openAwsSecretTemplateModal('),
                      ('async function loadAwsConnections(','function awsConnectionConfigurationNotice('),
                      ('async function precheckAwsConnection(','const costRateLabels=')]:
        page.add_script_tag(content=html[html.index(start):html.index(end,html.index(start))])
    start=html.index('async function removeAwsConnection(')
    page.add_script_tag(content=html[start:html.index('\n}',start)+2])
    page.evaluate("setLanguage('pt')")
    page.evaluate('loadAwsConnections()')
    table=page.locator('#aws-connections')
    assert '1.234' in table.inner_text()
    table.get_by_role('button',name='Pré-check').first.focus()
    popup=page.locator('#raijin-button-tooltip')
    popup.wait_for(state='visible')
    assert 'consulta a AWS' in popup.inner_text()
    page.evaluate("setLanguage('en')")
    assert 'contacts AWS' in popup.inner_text()
    assert table.locator('button:focus').get_attribute('aria-label')=='Pre-check'
    assert table.locator('tbody td:first-child').all_inner_texts()==['Salvar','Excluir']
    assert '1,234' in table.inner_text()
    assert page.evaluate('calls.length')==1
    page.evaluate('precheckAwsConnection(7)')
    assert 'differs from the profile (sa-east-1)' in page.evaluate('notice()')
    page.evaluate("setLanguage('pt')")
    assert 'difere do perfil (sa-east-1)' in page.evaluate('notice()')
    page.evaluate('window.archiveRequest=removeAwsConnection(7,1234);void 0')
    message=page.locator('#confirm-modal-message')
    assert 'Arquivar a conexão AWS #7?' in message.inner_text()
    page.evaluate("setLanguage('en')")
    assert 'Archive AWS connection #7?' in message.inner_text()
    assert page.locator('#confirm-modal-submit').inner_text()=='Archive'
    page.evaluate('finishConfirmation(true);archiveRequest')
    assert 'connection #7 archived' in page.evaluate('notice()')
    page.evaluate("window.deleteRequest=removeAwsConnection(8,0);void 0")
    assert 'Delete AWS connection #8?' in message.inner_text()
    page.evaluate("setLanguage('pt')")
    assert 'Excluir a conexão AWS #8?' in message.inner_text()
    page.evaluate('finishConfirmation(true);deleteRequest')
    assert 'Arquive-a' in page.evaluate('notice()')
    page.evaluate("setLanguage('en')")
    assert 'Archive it instead' in page.evaluate('notice()')
    assert page.evaluate('calls.map(c=>c[1])')==['GET','POST','POST','GET','DELETE']


def test_aws_connection_rates_and_limits_keep_drafts_hints_and_failed_saves(shell):
    page=shell
    html=(STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.openModal=selector=>$(selector).classList.remove('hidden');
      window.calls=[];
      window.awsConnections=[{id:7,label:'Salvar'}];
      window.say=message=>window.notice=message;
      window.api=async (path,options={})=>{
        calls.push([path,options.method||'GET',options.body]);
        if(options.method==='PUT')throw Object.assign(Error('internal detail'),{status:422});
        if(path.endsWith('operational-limits'))return {
          discovery_requests_per_second:10,restore_poll_requests_per_second:8,restore_poll_concurrency:4
        };
        return {...Object.fromEntries(Object.keys(costRateLabels).map(k=>[k,null])),
          aws_connection_id:7,currency:'USD',reference:'Salvar',include_oci_costs:true,
          include_aws_transfer_out:true,expected_restore_poll_cycles:24,aws_batch_job_usd:0};
      };
      window.RaijinPanelReads={fetchLong:api,progress:()=>()=>{}};
    }""")
    page.add_script_tag(path=str(STATIC/'button-tooltips.js'))
    page.add_script_tag(content=html[html.index('const costRateLabels='):html.index('let collectedPublicPricing=')])
    start=html.index('async function saveCostPricing(')
    page.add_script_tag(content=html[start:html.index('\n}',start)+2])
    page.add_script_tag(content=html[html.index('function closeAwsConnectionLimitsModal()'):html.index('const loadAwsConnectionsWithLimits=')])
    page.evaluate("setLanguage('pt')")
    page.evaluate("editCostPricing(7)")
    form=page.locator('#cost-pricing-form')
    form.locator('#cost-aws_s3_get_usd_per_1000').fill('2.15')
    form.locator('#cost-include-oci-costs').uncheck()
    form.locator('.help').first.focus()
    popup=page.locator('#raijin-context-tooltip')
    popup.wait_for(state='visible')
    page.evaluate("setLanguage('en')")
    assert 'data transfer costs' in popup.inner_text()
    assert page.locator('#cost-pricing-title').inner_text()=='Cost estimation rates — Salvar'
    assert form.locator('#cost-reference').input_value()=='Salvar'
    assert form.locator('#cost-aws_s3_get_usd_per_1000').input_value()=='2.15'
    assert 'per 1,000 requests' in form.inner_text()
    assert 'valor por' not in form.inner_text()
    assert not form.locator('#cost-include-oci-costs').is_checked()
    form.get_by_role('button',name='Save rates').click()
    assert 'currency code' in page.evaluate('notice()')
    page.evaluate("setLanguage('pt')")
    assert 'código da moeda' in page.evaluate('notice()')
    assert 'valor por 1.000 requests' in form.inner_text()
    assert page.evaluate('JSON.parse(calls[1][2]).aws_batch_job_usd')==0
    assert page.evaluate('JSON.parse(calls[1][2]).aws_s3_put_list_usd_per_1000') is None
    page.evaluate("editAwsConnectionLimits(7)")
    limits=page.locator('#aws-connection-limits-form')
    limit=limits.locator('#aws-limit-poll')
    limit.fill('21')
    page.evaluate("setLanguage('en')")
    assert limit.input_value()=='21' and limit.evaluate("el=>document.activeElement===el")
    assert 'Restore polling (requests/s)' in limits.inner_text()
    submit=limits.get_by_role('button',name='Save')
    assert 'polling limits' in submit.get_attribute('data-tooltip-description')
    submit.click()
    assert 'concurrent requests' in page.evaluate('notice()')
    page.evaluate("setLanguage('pt')")
    assert 'requisições simultâneas' in page.evaluate('notice()')
    assert page.evaluate('calls.map(c=>c[1])')==['GET','PUT','GET','PUT']


def test_aws_price_list_preserves_region_and_reformats_previous_read(shell):
    page=shell
    html=(STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.openModal=selector=>$(selector).classList.remove('hidden');
      window.closeModal=selector=>$(selector).classList.add('hidden');
      window.calls=[];
      window.old=false;
      window.api=async (path,options={})=>{
        calls.push([path,options.method||'GET']);
        if(path==='/api/settings')return {cost_include_aws_transfer_out:true};
        if(options.method==='PUT')throw Error('offline');
        if(old)throw Error('offline');
        return [{aws_region:'us-east-1'},{aws_region:'sa-east-1',rates:{aws_s3_get_usd_per_1000:0},
          display_rates:{aws_s3_get_usd_per_1000:0},rate_units:{aws_s3_get_usd_per_1000:'USD/1,000 requests'},
          fetched_at:'2026-12-17T12:00:00Z',source_url:'https://example.org/pt-BR',currency:'USD'}];
      };
      window.RaijinPanelReads={fetchLong:api,progress:()=>()=>{}};
      $('#global-pricing-settings').classList.remove('hidden');
      $('#settings-topic-modal').append($('#global-pricing-settings'));
      openModal('#settings-topic-modal');
    }""")
    page.add_script_tag(path=str(STATIC/'button-tooltips.js'))
    page.add_script_tag(content=html[html.index('let confirmationResolver='):html.index('function openAwsSecretTemplateModal(')])
    page.add_script_tag(content=html[html.index('const costRateLabels='):html.index('function costInput(')])
    page.add_script_tag(content=html[html.index('let collectedPublicPricing='):html.index('async function saveCostPricing(')])
    page.add_script_tag(content=html[html.index('function formatPricingRefresh('):html.index('function syncAwsPricingActions(')])
    page.evaluate("setLanguage('en')")
    page.evaluate("costEstimationEnabled=true;Promise.all([loadGlobalAwsPricing(),showCollectedPublicPricing()])")
    status=page.locator('#global-pricing-status')
    region=page.locator('#public-pricing-region')
    rates=page.locator('#public-pricing-content')
    assert '1 rate mapped' in status.inner_text()
    assert 'not been collected' in rates.inner_text()
    region.select_option('sa-east-1')
    region.focus()
    assert 'Public rate confirmed as zero' in rates.inner_text()
    assert 'USD/1,000 requests' in rates.inner_text()
    assert 'valor por' not in rates.inner_text()
    page.evaluate("setLanguage('pt')")
    assert '1 tarifa mapeada' in status.inner_text()
    assert region.input_value()=='sa-east-1' and region.evaluate('el=>el===document.activeElement')
    assert 'Tarifa pública confirmada como zero' in rates.inner_text()
    assert 'USD/1.000 requisições' in rates.inner_text()
    assert 'https://example.org/pt-BR' in rates.inner_text()
    assert page.evaluate('calls.length')==2
    page.evaluate("old=true;Promise.all([saveGlobalOutboundCostOption(false),loadGlobalAwsPricing()])")
    page.evaluate("setLanguage('en')")
    assert 'Last read' in status.inner_text() and '1 rate mapped' in status.inner_text()
    assert 'Could not confirm' in page.locator('#public-pricing-outbound-status').inner_text()
    assert page.locator('#public-pricing-include-outbound').is_disabled()
    page.evaluate("void refreshGlobalAwsPricing()")
    confirm=page.locator('#confirm-modal-message')
    assert 'Refresh regional Amazon S3 prices' in confirm.inner_text()
    page.evaluate("setLanguage('pt')")
    assert 'Atualizar agora a lista pública' in confirm.inner_text()
    assert page.locator('#confirm-modal-submit').inner_text()=='Atualizar preços'
    page.evaluate('finishConfirmation(false)')
    assert page.evaluate('calls.map(call=>call[1])')==['GET','GET','PUT','GET']


def test_cost_estimate_feedback_switches_without_discarding_values_or_retrying(shell):
    page = shell
    source = (STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.openModal=selector=>$(selector).classList.remove('hidden');
      window.fmt=value=>Number(value).toLocaleString(raijinLocale());
      window.bytes=window.tierLabelMarkup=String;
      window.calls=[];
      window.api=async path=>{
        calls.push(path);
        return {wave_id:8,totals:{one_time:0,recurring_monthly:null},
          quantities:{objects:2015,bytes:0,archive_objects:0},components:[]};
      };
      window.RaijinPanelReads={fetchLong:(...args)=>api(...args)};
      document.body.insertAdjacentHTML('beforeend','<button id="estimate" class="cost-action">Cost</button>');
    }""")
    for script in ('button-tooltips.js','console-cost-modal.js'):
        page.add_script_tag(path=str(STATIC/script))
    page.add_script_tag(content=source[source.index('function money('):source.index('async function removeAwsConnection(')])
    page.add_script_tag(content=source[source.index('function costTooltip('):source.index('async function loadWaveCostTooltip(')])
    page.evaluate("setLanguage('en')")
    page.evaluate('showWaveCost(8)')
    body=page.locator('#wave-cost-content')
    assert 'Not estimated' in body.inner_text() and '$0.00' in body.inner_text()
    assert '2,015' in body.inner_text()
    page.evaluate("""async()=>{
      await loadCostTooltip($('#estimate'),'/api/waves/8/cost-estimate',()=>true);
      window.api=async path=>{calls.push(path);throw Error('Uma nova versão financeira foi publicada. Atualize o relatório antes de carregar outras waves.')};
      await showWaveCost(8);
    }""")
    panel=page.locator('#cost-read-info')
    assert 'A new estimate was published' in panel.inner_text()
    assert 'Not estimated' in page.locator('#estimate').get_attribute('data-cost-help')
    panel.get_by_role('button',name='Refresh estimate').focus()
    tooltip=page.locator('#raijin-button-tooltip')
    tooltip.wait_for(state='visible')
    assert 'stays visible' in tooltip.inner_text()
    page.evaluate("setLanguage('pt')")
    assert 'continua visível' in tooltip.inner_text()
    assert 'Uma nova estimativa foi publicada' in panel.inner_text()
    assert panel.locator('button:focus').inner_text()=='Atualizar estimativa'
    assert '2.015' in body.inner_text() and 'Não estimado' in body.inner_text()
    assert 'Não estimado' in page.locator('#estimate').get_attribute('data-cost-help')
    page.evaluate("setLanguage('en')")
    assert 'A new estimate was published' in panel.inner_text()
    assert page.evaluate('calls.length')==3


@pytest.fixture
def updates(shell):
    page = shell
    page.evaluate("""()=>{
      window.openModal=id=>document.querySelector(id).classList.remove('hidden');
      window.closeModal=id=>document.querySelector(id).classList.add('hidden');
      window.calls=[];
      window.EventSource=undefined;
      window.update={state:'AVAILABLE',request_id:'old',current_revision:'b'.repeat(40),
        available_revision:'a'.repeat(40),database_schema_revision:null,
        impact:{commits:[{revision:'a'.repeat(40),subject:'Salvar'}],commit_count:1234,
          commits_truncated:true,classification:'FULL_PLATFORM',required_database_schema_revision:null}};
      window.api=async(path,options={})=>{
        calls.push([path,options.method||'GET']);
        if(path==='/api/auth/me')return {enabled:true,user:{id:1,role:'ADMIN',username:'demo'}};
        if(path==='/api/admin/updates')return structuredClone(window.update);
        if(path==='/api/admin/updates/check')return new Promise(resolve=>window.finishCheck=()=>{
          window.update.request_id='new';resolve({request_id:'new'});
        });
        if(path==='/api/admin/updates/release-notes')return new Promise((resolve,reject)=>{
          window.release={resolve,reject};
        });
        return {};
      };
    }""")
    for script in ('console-panel-reads.js','button-tooltips.js','console-auth-ui.js'):
        page.add_script_tag(path=str(STATIC/script))
    page.wait_for_function("!!document.querySelector('#console-update-commits-button')")
    page.evaluate("""()=>{
      const modal=document.querySelector('#settings-topic-modal');
      modal.querySelector('#settings-topic-modal-content').append(document.querySelector('#console-update-section'));
      modal.querySelector('.settings-header-actions').prepend(document.querySelector('#console-installed-notes-template').content);
      modal.classList.remove('hidden');
    }""")
    return page


def test_update_notes_switch_during_read_keep_authored_text_and_partial_history(updates):
    page=updates
    notes=page.locator('#console-installed-notes')
    notes.click()
    content=page.locator('#console-release-notes-content')
    before=page.evaluate('calls.length')
    page.evaluate("setLanguage('en')")
    assert 'Loading release notes' in content.inner_text()
    page.evaluate("""()=>release.resolve({impact:{commits:[
      {revision:'aaa',release_note:{title:'Fechar',description:'Salvar'}},
      {revision:'bbb',subject:'Cancelar'}],commit_count:1234}})""")
    page.wait_for_function("document.querySelector('#console-release-notes-content [data-shown]')")
    close=page.locator('[data-close-release-notes]')
    close.focus()
    for lang,total,partial,label in [('en','2 of 1,234','Partial list','Close'),('pt','2 de 1.234','Lista parcial','Fechar')]:
        page.evaluate('lang=>setLanguage(lang)',lang)
        assert total in content.inner_text() and partial in content.inner_text()
        assert content.locator('strong').all_inner_texts()==['Fechar','Cancelar']
        assert content.locator('li p').inner_text()=='Salvar'
        assert close.inner_text()==label and close.evaluate('node=>node===document.activeElement')
        assert page.evaluate('calls.length')==before
    close.click()
    notes.click()
    page.evaluate("release.reject(Error('raw detail'))")
    assert 'Não foi possível' in content.inner_text()
    page.evaluate("setLanguage('en')")
    assert 'Could not load release notes.' in content.inner_text()
    assert page.evaluate('calls.length')==before+1


def test_update_revision_switch_keeps_authorization_and_pending_check(updates):
    page=updates
    check=page.locator('#console-update-check')
    install=page.locator('#console-update-apply')
    commits=page.locator('#console-update-commits-button')
    commits.focus()
    before=page.evaluate('calls.length')
    page.evaluate("setLanguage('en')")
    assert commits.evaluate('node=>node===document.activeElement')
    assert '1,234' in commits.inner_text()
    assert 'View commits' in commits.get_attribute('aria-label')
    assert 'v0' not in page.locator('#console-update-section').inner_text()
    assert check.is_visible() and install.is_hidden()
    commits.press('Enter')
    page.evaluate("setLanguage('pt')")
    assert '1.234' in page.locator('#console-update-commits-truncated').inner_text()
    page.evaluate("setLanguage('en')")
    assert page.locator('#console-update-commits-list li span').inner_text()=='Salvar'
    assert page.evaluate('calls.length')==before
    page.locator('[data-close-update-commits]').click()
    check.click()
    page.evaluate("setLanguage('pt')")
    assert check.is_disabled() and check.get_attribute('aria-label')=='Verificando'
    assert page.evaluate('calls.length')==before+1
    page.evaluate('finishCheck()')
    install.wait_for(state='visible')
    after=page.evaluate('calls.length')
    page.evaluate("setLanguage('en')")
    assert install.is_enabled() and install.is_visible() and check.is_hidden()
    assert 'maintenance' in install.get_attribute('data-tooltip-description')
    assert page.evaluate('calls.length')==after
    assert page.evaluate("calls.filter(c=>c[1]==='POST')")==[['/api/admin/updates/check','POST']]


def test_update_rejection_keeps_host_checkpoint_details_in_both_dialogs(updates):
    page=updates
    page.evaluate("""()=>{
      window.update={state:'REJECTED',request_id:'failure-1',pending:false,
        message:'A manutenção permanece ativa. Não foi possível comprovar repouso no prazo: Aguardando confirmação de repouso: raiju.'};
      const api=window.api;
      window.api=async path=>{
        if(path!=='/api/maintenance')return api(path);
        calls.push([path,'GET']);
        return {active:true,state:'ERROR_PAUSED',generation:3,execution_id:'exec',update_result:window.update,
          execution:{actor:'admin',reason:window.reason||'Platform update',created_at:'2026-12-27T11:00:00Z'}};
      };
      sessionStorage.setItem('raijin-update-request-id','failure-1');
    }""")
    page.add_script_tag(path=str(STATIC/'maintenance-ui.js'))
    page.evaluate('raijinRefreshAdminSettings()')
    close=page.locator('#console-update-workflow-close')
    close.wait_for()
    close.focus()
    page.wait_for_function("document.querySelector('#console-maintenance-section')?.innerText.includes('REJECTED')")
    before=page.evaluate('calls.length')
    for lang, message in [('en','Waiting for checkpoint confirmation: raiju'),
                          ('pt','Aguardando confirmação de repouso: raiju')]:
        page.evaluate('lang=>setLanguage(lang)',lang)
        for selector in ('#console-update-workflow-content','#console-maintenance-section','#console-update-status'):
            assert message in page.locator(selector).text_content()
        reason='Platform update' if lang=='en' else 'Atualização da plataforma'
        assert reason in page.locator('#console-maintenance-section').text_content()
        assert close.evaluate('node=>node===document.activeElement')
        assert page.evaluate('calls.length')==before
    close.click()
    assert page.locator('#raijin-maintenance-banner').is_visible()
    page.evaluate("window.reason='Salvar';raijinMaintenance.refresh()")
    assert 'Salvar' in page.locator('#console-maintenance-section').text_content()
    page.evaluate("setLanguage('en')")
    assert 'Salvar' in page.locator('#console-maintenance-section').text_content()


def test_update_confirmation_preserves_preview_and_pending_cancellation(updates):
    page=updates
    page.evaluate("""()=>{
      const api=window.api;
      window.ask=async()=>true;
      window.api=async(path,options={})=>{
        if(path==='/api/admin/maintenance/preview') {
          calls.push([path,'GET']);
          return {active:true,capability_ready:true,categories:{
            discovery:{count_lower_bound:1,items:[{id:7,checkpoint_pages_completed:1234,
              checkpoint_objects_observed:5678}]}}};
        }
        if(path==='/api/admin/updates/apply'){
          calls.push([path,'POST']);
          window.update={state:'BACKING_UP',pending:true,request_id:'mock-update'};
          return {request_id:window.update.request_id};
        }
        if(path==='/api/admin/updates/cancel'){
          calls.push([path,'POST']);
          return new Promise(resolve=>window.finishCancel=resolve);
        }
        if(path==='/api/maintenance')return {active:false,state:'NORMAL'};
        return api(path,options);
      };
    }""")
    page.add_script_tag(path=str(STATIC/'maintenance-ui.js'))
    page.locator('#console-update-check').click()
    page.evaluate('finishCheck()')
    page.locator('#console-update-apply').click()
    dialog=page.locator('#console-update-workflow-content')
    dialog.locator('details summary').click()
    before=page.evaluate('calls.length')
    confirm=dialog.locator('#console-update-workflow-confirm')
    confirm.focus()
    page.evaluate("setLanguage('en')")
    assert '1,234' in dialog.locator('details[open]').inner_text()
    assert 'Install update during maintenance' in confirm.inner_text()
    assert 'backup' in confirm.get_attribute('data-tooltip-description')
    assert 'Available revision' in dialog.inner_text()
    assert page.evaluate('calls.length')==before
    confirm.click()
    cancel=dialog.locator('#console-update-request-cancellation')
    cancel.click()
    page.wait_for_function("typeof finishCancel==='function'")
    page.evaluate("setLanguage('pt')")
    assert cancel.is_disabled()
    assert 'Cancelamento solicitado' in cancel.inner_text()
    page.evaluate("finishCancel({});setLanguage('en')")
    assert cancel.is_disabled()
    assert 'Cancellation requested' in cancel.inner_text()
    assert page.evaluate("calls.filter(c=>c[1]==='POST').map(c=>c[0])")==[
        '/api/admin/updates/check','/api/admin/updates/apply','/api/admin/updates/cancel']


def test_backup_dialog_preserves_job_evidence_drafts_and_scheduler_scope(shell):
    page = shell
    page.evaluate("""() => {
      window.openModal = id => document.querySelector(id).classList.remove('hidden');
      window.closeModal = id => document.querySelector(id).classList.add('hidden');
      window.calls = [];
      const job = {kind:'update',state:'FAILED',started_at:'2026-12-23T12:00:00Z',
        error_code:'OCI_UPLOAD_FAILED',provider_request_id:'raw-001',provider_status:403};
      window.api = async path => {
        calls.push(path);
        if(path.endsWith('/status')) return window.reopened ? new Promise(()=>{}) :
          {available:true,services:{postgres_backup_timer:'active'}};
        if(path.endsWith('/buckets')) return {buckets:[{name:'logs',resolvable:true,lifecycle_state:'active'}]};
        if(path.endsWith('/test-access')) return {region:'sa-east-1',namespace:'Fechar'};
        if(path.endsWith('/configuration')) return {configured:true,revision:1,bucket:'logs',
          last_executions:{update:job},recent_executions:window.reopened ? [] : [job]};
        throw Object.assign(new Error('private server detail'), {status:503});
      };
    }""")
    page.add_script_tag(path=str(STATIC/'backup-settings.js'))
    page.add_script_tag(path=str(STATIC/'button-tooltips.js'))
    page.evaluate("setLanguage('en')")
    trigger = page.locator('#settings-menu-options button').last
    trigger.evaluate("el=>el.click()")
    dialog = page.locator('#postgres-backup-modal')
    dialog.locator('summary').click()
    dialog.locator('[name=automatic_prefix]').fill('draft/Fechar')
    dialog.locator('[data-access]').focus()
    count = page.evaluate('calls.length')
    for lang, reason, hint in [('en','Upload to OCI failed','does not test write access'),
                               ('pt','Falha no envio ao OCI','não testa gravação'),
                               ('en','Upload to OCI failed','does not test write access')]:
        page.evaluate('lang=>setLanguage(lang)', lang)
        for selector in ('[data-job]', '[data-history]'):
            assert reason+' (OCI_UPLOAD_FAILED)' in dialog.locator(selector).inner_text()
        assert 'raw-001' in dialog.locator('[data-job]').inner_text()
        assert dialog.locator('[name=automatic_prefix]').input_value() == 'draft/Fechar'
        assert dialog.locator('[name=namespace]').input_value() == 'Fechar'
        assert 'sa-east-1' in dialog.locator('option:checked').text_content()
        assert hint in page.locator('#raijin-button-tooltip').inner_text()
        assert page.evaluate('calls.length') == count
    dialog.locator('[data-run]').click()
    assert 'HTTP 503' in dialog.locator('[data-info]').inner_text()
    assert 'private server detail' not in dialog.inner_text()
    assert 'active' in dialog.locator('[data-scheduler]').inner_text()
    dialog.locator('[data-close]').click()
    page.evaluate('window.reopened=true')
    trigger.evaluate("el=>el.click()")
    assert 'not checked yet' in dialog.locator('[data-scheduler]').inner_text()
    assert 'No recent backup runs.' in dialog.locator('[data-history]').text_content()


def test_transfer_history_keeps_selection_and_does_not_refetch_on_language_change(shell):
    page = shell
    page.evaluate("""() => {
      document.querySelector('#activity').innerHTML =
        '<div data-activity-metric="transfer-live"></div><div data-activity-metric="transfer-files"></div>';
      window.openModal = id => document.querySelector(id).classList.remove('hidden');
      window.calls = [];
      window.RaijinPanelReads = {fetchLong: path => {
        calls.push(path);
        return new Promise((resolve, reject) => {
          window.fail = () => reject(Error('test'));
          window.finish = points => resolve({
            window_start:'2026-12-27T16:32:41Z', window_end:'2026-12-27T22:32:41Z',
            points, total_files:1, truncated:true, invalid_samples:1
          });
        });
      }};
    }""")
    for script in ('button-tooltips.js', 'transfer-history.js'):
        page.add_script_tag(content=(STATIC / script).read_text())
    modal = page.locator('#transfer-history-modal')
    page.locator('[data-history=rate] button').evaluate('el=>el.click()')
    assert 'Carregando' in modal.inner_text()
    page.evaluate("setLanguage('en')")
    assert 'Loading saved samples' in modal.inner_text()
    page.evaluate("finish([{at:'2026-12-27T22:29:50Z',mbps:22553.42},{at:'2026-12-27T22:30:13Z',mbps:0}])")
    chart = modal.locator('svg.transfer-history-chart')
    chart.wait_for()
    chart.press('Home')
    reading = modal.locator('#transfer-history-reading')
    assert '22,553.42 Mbps · sample 1 of 2' in reading.inner_text()
    assert 'Latest sample: 0 Mbps' in modal.inner_text()
    assert 'Invalid samples' in modal.inner_text() and 'Sample limit reached' in modal.inner_text()
    assert 'arrow keys' in modal.inner_text()
    assert 'Observed transfer' in chart.get_attribute('aria-label')
    page.evaluate("setLanguage('pt')")
    assert chart.evaluate('el=>document.activeElement===el')
    assert '22.553,42 Mbps · amostra 1 de 2' in reading.inner_text()
    assert 'Última amostra: 0 Mbps' in modal.inner_text()
    assert 'Taxa de transferência' in chart.get_attribute('aria-label')
    page.click('#transfer-history-refresh')
    page.evaluate("fail()")
    page.evaluate("setLanguage('en')")
    assert 'Previous history retained' in modal.inner_text()
    assert 'sample 1 of 2' in reading.inner_text()
    page.locator('[data-history=files] button').evaluate('el=>el.click()')
    page.evaluate("finish([{at:'2026-12-27T22:32:00Z',files:1,partial:true}])")
    chart.press('Home')
    assert 'Transferred files · last 6 hours' in modal.inner_text()
    assert 'Global count per minute' in modal.inner_text()
    assert '1 file · 1-minute interval 1 of 1 · partial interval' in reading.inner_text()
    page.evaluate("setLanguage('pt')")
    assert '1 arquivo · intervalo de 1 minuto 1 de 1 · intervalo parcial' in reading.inner_text()
    assert 'Total nas últimas 6 horas: 1 arquivo' in modal.inner_text()
    assert page.evaluate("calls") == ['/api/transfer-throughput-history'] * 2 + ['/api/transfer-file-history']


def test_user_menu_profile_and_mfa_preserve_pending_input_and_opaque_values(shell):
    page = shell
    page.evaluate("""()=>{
      window.calls = [];
      window.api = async path => {
        calls.push(path);
        if (path === '/api/auth/me') return {enabled:true,user:{username:'Salvar',role:'VIEWER'}};
        if (path === '/api/auth/profile') return {username:'Salvar',first_name:'Jo',last_name:'Smith',
          mfa_enabled:true, mfa_authenticators:[{id:9,label:'Fechar',last_used_at:'2026-12-24T14:00:00Z'}]};
        if (path === '/api/auth/password') throw Error('Current password is invalid');
        if (path === '/api/auth/mfa/enrollment') return {secret:'FAKE',qr_code_url:'/qr'};
        if (path === '/api/auth/mfa/enrollment/confirm') return {recovery_codes:['FAKE-01','FAKE-02']};
        throw Error(path);
      };
    }""")
    for script in ('button-tooltips.js','console-auth-ui.js'):
        page.add_script_tag(content=(STATIC/script).read_text())
    page.click('.console-user-menu-trigger')
    page.get_by_role('menuitem', name='Meu perfil').click()
    page.locator('[data-remove-mfa]').wait_for()
    page.fill('#console-profile-form [name=first_name]', 'Edited')
    for name,value in [('current_password','dummy'),('new_password','another-test-password'),
                       ('confirmation','another-test-password')]:
        page.fill(f'#console-password-form [name={name}]',value)
    page.click('#console-password-form button')
    assert 'incorreta' in page.inner_text('#console-profile-message')
    page.evaluate("setLanguage('en')")
    page.evaluate("new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(()=>resolve())))")
    assert page.inner_text('.console-user-menu-identity') == 'Salvar'
    assert page.inner_text('#console-mfa-state') == 'Authenticator configured.'
    assert 'incorrect' in page.inner_text('#console-profile-message')
    assert page.input_value('[name=first_name]') == 'Edited'
    row = page.locator('#console-mfa-authenticators tbody tr')
    assert row.locator('td').first.inner_text() == 'Fechar'
    assert '12/24/2026' in row.inner_text() and 'Remove' in row.inner_text()
    page.click('#console-mfa-start')
    page.fill('#console-mfa-code','123')
    page.click('#console-mfa-confirm')
    page.evaluate("setLanguage('pt')")
    assert page.input_value('#console-mfa-code') == '123'
    assert page.input_value('#console-mfa-secret') == 'FAKE'
    assert 'seis dígitos' in page.inner_text('#console-mfa-message')
    assert 'configurar' in page.get_attribute('#console-mfa-qr','alt')
    assert '24/12/2026' in row.inner_text()
    page.fill('#console-mfa-code','123456')
    page.click('#console-mfa-confirm')
    page.evaluate("setLanguage('en')")
    assert 'recovery codes' in page.inner_text('#console-mfa-complete')
    assert 'FAKE-01' in page.inner_text('#console-mfa-complete')
    assert page.evaluate('calls') == ['/api/auth/me','/api/auth/profile','/api/auth/password',
                                      '/api/auth/mfa/enrollment','/api/auth/mfa/enrollment/confirm']


def test_profile_limit_hint_and_required_fields_keep_language_and_focus(shell):
    page = shell
    page.evaluate("""()=>{
      window.api = async path => path === '/api/auth/me'
        ? {enabled:true,user:{username:'demo',role:'VIEWER'}}
        : {username:'demo',mfa_enabled:true,mfa_authenticators:[{id:1,label:'A'},{id:2,label:'B'}]};
    }""")
    for script in ('button-tooltips.js','console-auth-ui.js'):
        page.add_script_tag(content=(STATIC/script).read_text())
    page.click('.console-user-menu-trigger')
    page.get_by_role('menuitem',name='Meu perfil').click()
    page.locator('[data-remove-mfa]').first.wait_for()
    page.click('#console-profile-form button')
    assert page.locator('[name=first_name]').evaluate('field=>field===document.activeElement')
    start = page.locator('#console-mfa-start')
    assert start.is_disabled()
    start.hover(force=True)
    hint = page.locator('#raijin-button-tooltip')
    assert 'dois autenticadores' in hint.inner_text()
    page.evaluate("setLanguage('en')")
    assert 'two authenticators' in hint.inner_text()
    assert 'required fields' in page.inner_text('#console-profile-message')
    page.fill('#console-password-form [name=current_password]','test')
    page.fill('#console-password-form [name=new_password]','short')
    page.click('#console-password-form button')
    assert '14 characters' in page.inner_text('#console-profile-message')
    page.evaluate("setLanguage('pt')")
    assert '14 caracteres' in page.inner_text('#console-profile-message')


@pytest.fixture
def accounts(shell):
    page = shell
    page.evaluate("""()=>{
      document.querySelector('#health').innerHTML='<div data-status-metric="consoles"><div class="platform-health-secondary"></div></div>';
      window.calls=[];
      window.confirm = text => {window.question=text;return false};
      window.api = async (path,options={})=>{
        calls.push([path,options.method || 'GET']);
        if(path==='/api/auth/me') return {enabled:true,user:{id:1,role:'ADMIN',username:'demo'}};
        if(path==='/api/admin/updates') return {state:'CURRENT',pending:false,current_revision:'test'};
        const current={id:7,user_id:1,username:'Salvar',role:'ADMIN',is_current:true,is_current_user:true,
          last_seen_at:'2026-12-24T14:00:00Z',expires_at:'2026-12-25T14:00:00Z'};
        const other={...current,id:8,user_id:2,username:'Fechar',role:'VIEWER',is_current:false,is_current_user:false};
        if(path==='/api/admin/sessions/8/revoke') return new Promise((resolve,reject)=>{
          window.failRevoke=()=>reject(Error('Console session not found'));
        });
        if(path.startsWith('/api/admin/sessions/history')) return {page:1,total_pages:1,total:2,
          items:[{...other,revoked_at:'2026-12-24T16:00:00Z',revoke_reason:'service_restart'},current]};
        if(path.startsWith('/api/admin/active-sessions') || path.startsWith('/api/admin/sessions'))
          return {items:[current,other],total:2,has_more:false};
        if(path==='/api/admin/users' && options.method==='POST'){
          const user = JSON.parse(options.body);
          window.savedRole = user.role;
          if(user.username==='existing') throw Error('Username already exists');
          return {temporary_password:'Salvar'};
        }
        if(path==='/api/admin/users') return [{id:2,role:'VIEWER',username:'Fechar',display_name:'Test User',
          must_change_password:true,enabled:true,last_login_at:'2026-12-24T14:00:00Z'}];
        if(path==='/api/admin/users/2') throw Error('Display name contains invalid characters');
        return {};
      };
    }""")
    for script in ('console-panel-reads.js','action-menu.js','button-tooltips.js','console-auth-ui.js'):
        page.add_script_tag(content=(STATIC/script).read_text())
    page.wait_for_function("Boolean(window.raijinRefreshAdminSettings)")
    page.evaluate("""()=>{
      document.querySelector('#settings-topic-modal-content').append(document.querySelector('#console-users-section'));
      document.querySelector('#settings-topic-modal').classList.remove('hidden');
      return raijinRefreshAdminSettings();
    }""")
    page.locator('#console-users [data-user]').wait_for()
    return page


@pytest.fixture
def application_logs(accounts):
    page = accounts
    page.evaluate("""()=>{
      document.querySelector('#settings-topic-modal-content').replaceChildren(
        document.querySelector('#console-application-logs-section'));
      window.logCalls=[];
      window.logResult={pending:false,available:true,status:'SUCCEEDED',content:'Salvar'};
      window.api=async (path,options={})=>{
        const method=options.method || 'GET';
        logCalls.push([path,method]);
        if(method==='DELETE') return {};
        if(method==='PUT') throw Object.assign(Error('A PAR não está válida para leitura e sobrescrita (HTTP 403)'),{status:422});
        if(method==='POST') throw Object.assign(Error('A log collection is already being processed'),{status:409});
        return logResult;
      };
    }""")
    return page


def test_application_logs_keep_host_content_and_localize_empty_and_error_states(application_logs):
    page = application_logs
    page.evaluate('raijinLoadApplicationLogs()')
    content = page.locator('#console-log-content')
    for lang, title in [('en','Application logs'), ('pt','Logs da aplicação')]:
        page.evaluate('lang=>setLanguage(lang)',lang)
        assert page.inner_text('#settings-topic-modal-title') == title
        assert content.text_content() == 'Salvar'
    page.evaluate("()=>{logResult={pending:false,status:'IDLE'};return raijinLoadApplicationLogs()}")
    page.locator('#console-log-collect').evaluate('el=>el.click()')
    for lang, empty, message in [
        ('en','No logs collected yet.','A log collection is already being processed'),
        ('pt','Nenhum log coletado ainda.','Já existe uma coleta de logs em andamento'),
    ]:
        page.evaluate('lang=>setLanguage(lang)',lang)
        assert content.text_content() == empty
        assert page.inner_text('#console-log-status') == message
    assert page.evaluate("logCalls.filter(([path])=>path==='/api/admin/diagnostic-bundle').map(c=>c[1])") == ['GET','GET']
    assert page.evaluate("logCalls.filter(([path])=>path.startsWith('/api/admin/application-logs')).map(c=>c[1])") == ['GET','GET','POST']
    assert page.evaluate('logCalls.length') == 5


def test_par_replacement_localizes_rejection_without_replaying_or_losing_input(application_logs):
    page = application_logs
    page.locator('#console-diagnostic-par-replace').evaluate('el=>el.click()')
    page.locator('[data-confirm-par-replace]').evaluate('el=>el.click()')
    form = page.locator('#console-diagnostic-par-form')
    form.evaluate("""el=>{
      el.querySelector('#console-diagnostic-par').value='https://example.invalid/test';
      el.querySelector('#console-diagnostic-par-prefix').value='Salvar/';
      el.requestSubmit();
    }""")
    for lang, save, reason in [
        ('en','Save PAR','The PAR does not allow reading and overwriting (HTTP 403)'),
        ('pt','Salvar PAR','A PAR não está válida para leitura e sobrescrita (HTTP 403)'),
    ]:
        page.evaluate('lang=>setLanguage(lang)',lang)
        assert form.locator('button[type=submit]').text_content() == save
        assert page.inner_text('#console-diagnostic-par-reason') == reason
        assert form.locator('#console-diagnostic-par-prefix').input_value() == 'Salvar/'
    assert page.evaluate('logCalls.map(c=>c[1])') == ['DELETE','PUT']


def test_operational_ticker_translates_current_alert_without_replaying_reads(shell):
    page = shell
    html = (STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=s=>document.querySelector(s);
      window.calls=[];
      window.RaijinPanelReads={fetchLong:path=>new Promise((resolve,reject)=>calls.push({path,resolve,reject}))};
      window.openOperationalMessage=(_,view)=>window.opened=view;
    }""")
    page.add_script_tag(path=str(STATIC/'button-tooltips.js'))
    page.add_script_tag(content='\n'.join(line for line in html.splitlines()
        if line.startswith(('const fmt = ', 'const bytes = ', 'function operationalMessageTarget(')))+
        html[html.index('let operationalMessages=[]'):html.index('let activeSettingsTopic=[];')])
    ticker = page.locator('#statusbar-ticker')
    button = ticker.locator('button')
    page.evaluate('void refreshOperationalMessages()')
    assert button.text_content() == 'Consultando estado operacional.'
    page.evaluate("setLanguage('en')")
    assert button.text_content() == 'Operational status is loading.'
    page.evaluate("calls[0].resolve({tasks:{failed:1234},transfers:{stalled:1}})")
    assert button.text_content() == '1,234 failed tasks require operator action.'
    page.evaluate('calls[1].resolve({available:true})')
    button.dispatch_event('animationend')
    button.focus()
    assert button.text_content().startswith('1 transfer has gone')
    assert button.get_attribute('aria-label').endswith('Open Queue.')
    page.evaluate("setLanguage('pt')")
    assert button.text_content().startswith('1 transferência está')
    assert button.get_attribute('aria-label').endswith('Abrir Queue.')
    assert button.evaluate('el=>el===document.activeElement')
    assert page.evaluate('operationalMessages[0]').startswith('1.234 tarefas')
    assert page.evaluate('calls.length') == 2
    button.press('Enter')
    assert page.evaluate('opened') == 'queue'
    page.evaluate('void refreshOperationalMessages()')
    page.evaluate("calls[2].reject(Error('offline'));calls[3].resolve({available:true})")
    assert 'Os alertas anteriores continuam visíveis.' in page.evaluate('operationalMessages.at(-1)')
    page.evaluate("setLanguage('en')")
    assert 'Previous alerts are still shown.' in page.evaluate('operationalMessages.at(-1)')
    assert page.evaluate('calls.length') == 4
    page.evaluate('updateOperationalMessages({disk:{free:0}},null,null)')
    assert button.text_content() == 'Persistent disk space is below 10 GB: 0 B free.'
    page.evaluate('updateOperationalMessages({},null,null)')
    assert ticker.text_content() == 'No active operational alert.'
    page.evaluate("setLanguage('pt')")
    assert ticker.text_content() == 'Nenhum alerta operacional ativo.'


def test_about_translates_all_copy_and_formats_cached_heartbeat_without_a_new_read(shell):
    page = shell
    html = (STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.calls=[];
      window.api=async path=>{calls.push(path);return {active_consoles:1234}};
      document.querySelector('#view-about').classList.add('active');
    }""")
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const fmt = '))+
                        html[html.index('function renderConsolePresence('):html.index('async function loadHealth(')])
    about = page.locator('#view-about')
    count = about.locator('.console-presence-value')
    static_copy = about.locator('.about-eyebrow,.about-version span,.about-raijin-copy > p:not(:has(a)),'
                                '.console-presence-about h2,.console-presence-about p:not(:has(strong)),'
                                '.card:last-child h2,.metric > *')
    portuguese = static_copy.all_text_contents()
    assert len(portuguese) == 17
    page.evaluate("renderConsolePresence({active_consoles:null});setLanguage('en')")
    english = page.evaluate("""keys=>keys.map(key=>i18next.getResource('en-US','translation',key))""", portuguese)
    assert not [source for source, text in zip(portuguese, english) if not text or text == source]
    assert count.text_content() == 'Active consoles: —'
    page.add_script_tag(content=html[html.index('const consolePresenceStorageKey='):html.index('heartbeatConsolePresence();setInterval')])
    page.evaluate('heartbeatConsolePresence()')
    for lang, value, image, title, link in [
        ('pt','Consoles ativas: 1.234','Emblema detalhado do RAIJIN','Princípios da plataforma','Ver projeto no GitHub ↗'),
        ('en','Active consoles: 1,234','Detailed RAIJIN emblem','Platform principles','View project on GitHub ↗'),
    ]:
        page.evaluate('lang=>setLanguage(lang)',lang)
        assert count.text_content() == value
        assert about.locator('img').get_attribute('alt') == image
        assert static_copy.all_text_contents() == (english if lang == 'en' else portuguese)
        assert about.locator('h2').last.text_content() == title
        assert about.locator('a').all_text_contents() == [link,link]
        assert '{{RAIJIN_BUILD_REVISION}}' in about.locator('.about-version').text_content()
        assert page.evaluate('calls') == ['/api/console-presence/heartbeat']
    page.evaluate('renderConsolePresence({active_consoles:1})')
    assert count.text_content() == 'Active console: 1'
    page.evaluate("renderConsolePresence({});setLanguage('pt')")
    assert count.text_content() == 'Console ativa: 1'
    page.evaluate('renderConsolePresence({active_consoles:0})')
    assert count.text_content() == 'Consoles ativas: 0'


@pytest.mark.parametrize('action', ['create', 'rename'])
def test_migration_project_forms_switch_with_pending_write_and_live_notices(shell, action):
    p = shell
    html = (STATIC/'index.html').read_text()
    p.evaluate("""()=>{
      window.$=s=>document.querySelector(s);
      window.raijinSelectedProjectId='7';window.raijinSelectedProjectName='Anterior';
      window.calls=[];window.reads=[];
      window.syncSourceCreationProjectState=()=>{};
      window.refreshMigration=async()=>reads.push('refresh');
      window.loadHealth=()=>reads.push('behind');
      window.renderSourceCombobox=()=>{};
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      document.querySelectorAll('.view').forEach(node=>node.classList.remove('active'));
      $('#view-migrations').classList.add('active');
    }""")
    p.add_script_tag(path=str(STATIC/'button-tooltips.js'))
    p.add_script_tag(content=html[html.index('function dismissNotification('):html.index('const dismissedTopAlerts=')])
    p.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const modalStack=')))
    p.add_script_tag(content=html[html.index('function closeMigrationProjectCreateModal('):html.index('function selectedSourceCreationProject(')])
    start = html.index('function migrationProjectError(')
    p.add_script_tag(content=html[start:html.index('\n',html.index("$('#migration-project-rename-form').addEventListener",start))])
    install_locale_refresh(p, html)
    creating = action == 'create'
    p.evaluate(f'openMigrationProject{action.title()}Modal()')
    modal = p.locator(f'#migration-project-{action}-modal')
    field = modal.locator('input')
    assert field.input_value() == ('' if creating else 'Anterior')
    field.fill('Salvar')
    p.evaluate("setLanguage('en')")
    assert field.evaluate('el=>el===document.activeElement')
    assert modal.locator('h2').inner_text() == ('New migration project' if creating else 'Rename project')
    assert modal.locator('.field span').inner_text() == ('Project name' if creating else 'New project name')
    assert modal.locator('.hint').inner_text().startswith('New sources' if creating else 'The name is displayed')
    if creating:
        assert field.get_attribute('placeholder') == 'E.g. Archive-100TB'
    assert modal.locator('button').all_inner_texts() == ['Close','Cancel','Create project' if creating else 'Rename']
    modal.locator('button[type=submit]').click()
    p.evaluate("setLanguage('pt')")
    assert p.evaluate("calls.map(c=>c.options.method)") == ['POST' if creating else 'PUT']
    p.evaluate("calls[0].reject(Error('Migration project name already exists'))")
    error = p.locator('.notification.error .notification-message')
    assert error.inner_text().endswith('Já existe um projeto com esse nome.')
    p.evaluate("setLanguage('en')")
    assert error.inner_text().endswith('A project with this name already exists.')
    assert field.input_value() == 'Salvar'
    assert p.evaluate('reads') == []
    modal.locator('button[type=submit]').click()
    p.evaluate("calls[1].resolve({id:7,name:'Salvar'})")
    success = p.locator('.notification.ok .notification-message')
    assert success.inner_text() == ('Project “Salvar” created and selected.' if creating else 'Project renamed to “Salvar”.')
    p.evaluate("setLanguage('pt')")
    assert success.inner_text() == ('Projeto “Salvar” criado e selecionado.' if creating else 'Projeto renomeado para “Salvar”.')
    assert p.evaluate('calls.map(c=>JSON.parse(c.options.body).name)') == ['Salvar','Salvar']


@pytest.fixture
def project_catalog(shell):
    p = shell
    html = (STATIC/'index.html').read_text()
    p.evaluate("""()=>{
      window.$=s=>document.querySelector(s);
      window.raijinSelectedProjectId='7';window.projectCatalogRevision=0;
      window.projectListReadController=null;window.calls=[];
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.show=async()=>{};
      window.timers={};const original=setTimeout;
      window.setTimeout=(fn,ms,...args)=>[120000,300000].includes(ms)
        ? (timers[ms]=fn,ms) : original(fn,ms,...args);
      document.querySelectorAll('.view').forEach(node=>node.classList.remove('active'));
      $('#view-migrations').classList.add('active');
    }""")
    for script in ['button-tooltips.js','console-panel-reads.js']:
        p.add_script_tag(path=str(STATIC/script))
    p.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const modalStack=')))
    p.add_script_tag(content=html[html.index('let confirmationResolver=null;'):html.index('\n}',html.index('async function confirmLocalizedAction('))+2])
    p.add_script_tag(content=html[html.index('function dismissNotification('):html.index('const dismissedTopAlerts=')])
    p.add_script_tag(content=html[html.index('function migrationProjectError('):html.index('\n}',html.index('function migrationProjectError('))+2])
    toolbar = html.index("    let projectId=String(window.raijinSelectedProjectId",html.index('// The project is the navigation context'))
    panel = html[toolbar:html.index('    function projectStatusTone(',toolbar)]
    actions = html[html.index('    async function load(metadataOnly=false)'):html.index('    // Selecting a source does not change')]
    p.add_script_tag(content='(()=>{'+panel+actions+'\nwindow.load=load;window.button=button;window.selected=selected;})();')
    return p


def test_project_catalog_waits_keep_selection_names_and_toolbar_hints(project_catalog):
    p = project_catalog
    select = p.locator('#migration-project-select')
    notice = p.locator('#migration-project-panel [role=status]')
    p.evaluate('()=>{window.pending=load(true)}')
    p.wait_for_function('calls.length===1')
    p.evaluate('timers[120000]()')
    assert 'ainda' in notice.inner_text()
    p.evaluate("setLanguage('en')")
    assert notice.inner_text() == 'The project list is still loading.'
    p.evaluate('timers[300000]()')
    p.wait_for_function("document.querySelector('#migration-project-panel [role=status]').innerText.includes('still pending')")
    p.evaluate("calls[0].resolve([{id:7,name:'Salvar',status:'READY'},{id:8,name:'Old',status:'ARCHIVED'}]);pending")
    assert not notice.count()
    refresh = p.locator('#migration-project-refresh')
    refresh.focus()
    for lang, prompt, help_text, label in [
        ('pt','Selecione um projeto','Atualizar a lista de projetos','Atualizar projetos'),
        ('en','Select a project','Reload the project list','Refresh projects'),
    ]:
        p.evaluate('lang=>setLanguage(lang)',lang)
        assert select.locator('option').all_text_contents() == [prompt,'Salvar']
        assert select.input_value() == '7'
        assert refresh.get_attribute('aria-label') == label
        assert refresh.evaluate('el=>el===document.activeElement')
        assert not refresh.get_attribute('title')
        assert help_text in p.locator('.raijin-button-tooltip-body').inner_text()
    assert p.evaluate('calls.length') == 1
    refresh.click()
    p.wait_for_function('calls.length===2')
    p.evaluate("calls[1].reject(new TypeError('Failed to fetch'))")
    error = p.locator('.notification.error .notification-message')
    assert 'Could not load project information' in error.inner_text()
    p.evaluate("setLanguage('pt')")
    assert 'Não foi possível carregar os dados do projeto' in error.inner_text()
    assert select.input_value() == '7'
    assert p.evaluate('calls.length') == 2


def test_project_archive_handles_invalid_preview_and_active_work_in_both_languages(project_catalog):
    p = project_catalog
    p.evaluate("button('archive').disabled=false")
    archive = p.locator('#migration-project-archive')
    archive.click()
    p.wait_for_function('calls.length===1')
    p.evaluate('calls[0].resolve({id:8})')
    errors = p.locator('.notification.error .notification-message')
    assert errors.first.inner_text() == 'Prévia de arquivamento incompatível.'
    p.evaluate("setLanguage('en')")
    assert errors.first.inner_text() == 'Invalid archive preview.'
    archive.click()
    p.wait_for_function('calls.length===2')
    p.evaluate("calls[1].resolve({id:7,name:'Salvar',names:['Excluir'],has_more:false})")
    message = p.locator('#confirm-modal-message')
    assert 'Affected sources: Excluir' in message.inner_text()
    p.evaluate("setLanguage('pt')")
    assert 'Arquivar o projeto Salvar?' in message.inner_text()
    p.locator('#confirm-modal-submit').click()
    p.wait_for_function('calls.length===3')
    p.evaluate("calls[2].reject(Error('Pause or complete all project sources before archiving; archive never abandons active work'))")
    assert 'Pause ou conclua todas as sources' in errors.last.inner_text()
    p.evaluate("setLanguage('en')")
    assert 'Pause or complete all project sources' in errors.last.inner_text()
    assert p.evaluate("calls.filter(c=>c.options.method==='POST').map(c=>c.path)") == ['/api/migration-projects/7/archive']
    assert p.evaluate('selected()') == 7


def test_live_toasts_keep_action_focus_and_timeout_deduplication(shell):
    page = shell
    html = (STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=s=>document.querySelector(s);
      window.calls=[];
      window.showView=view=>calls.push(view);
      window.loadTasks=window.loadEvents=()=>{};
      window.refreshMigration=async()=>calls.push(raijinSelectedProjectId);
    }""")
    page.add_script_tag(path=str(STATIC/'button-tooltips.js'))
    page.add_script_tag(content=html[html.index('function dismissNotification('):html.index('const dismissedTopAlerts=')])
    page.evaluate("""()=>{
      say('Selecione um arquivo de URIs S3.',true,'migrations');
      sayProjectMoveComplete(25,'<b>Salvar</b>');
      say('A API local demorou mais de 30 segundos', 'warning');
    }""")
    error = page.locator('#notification-stack .notification.error')
    move = page.locator('#notification-stack .notification-with-action')
    link = error.locator('.notification-link')
    link.focus()
    for lang,kicker,message,action,close,moved,warning in [
        ('en','Attention','Select a file containing S3 URIs.','Open Migrations','Dismiss notification',
         'Open destination project','The API is responding slowly.'),
        ('pt','Atenção','Selecione um arquivo de URIs S3.','Abrir Migrações','Fechar notificação',
         'Abrir projeto destino','A API está demorando para responder.'),
    ]:
        page.evaluate('lang=>setLanguage(lang)',lang)
        page.evaluate("say('A API local demorou mais de 30 segundos', 'warning')")
        assert page.locator('#notification-stack .notification').count() == 3
        assert error.locator('.notification-kicker').text_content() == kicker
        assert error.locator('.notification-message').text_content() == message
        assert error.locator('.notification-destination').text_content() == action+' →'
        assert error.locator('.notification-dismiss').get_attribute('aria-label') == close
        assert link.evaluate('el=>el===document.activeElement')
        assert action in page.inner_text('#raijin-button-tooltip')
        assert move.locator('.notification-action').text_content() == moved
        assert '<b>Salvar</b>' in move.text_content()
        assert not move.locator('b').count()
        assert warning in page.locator('[data-transient-key="api-read-timeout"]').text_content()
        assert page.evaluate('calls') == []
    link.press('Enter')
    move.locator('.notification-action').press('Enter')
    assert page.evaluate('calls') == ['migrations','25']
    error.locator('.notification-dismiss').press('Enter')
    assert not error.count()


def test_notification_history_retains_evidence_and_localizes_errors_and_open_help(shell):
    page = shell
    page.evaluate("""()=>{
      document.querySelector('#view-dashboard').classList.add('active');
      window.calls=[];
      window.rows=Array.from({length:20},(_,i)=>({
        id:100-i,kind:'Salvar',severity:'WARNING',message:'Fechar',
        source_id:i ? null : 11,source_name:i<2 ? 'Atualizar' : null,
        wave_id:20,wave_name:'Cancelar',created_at:'2026-12-23T18:50:00Z'
      }));
      window.api=async path=>{calls.push(path);return structuredClone(rows)};
    }""")
    for script in ('console-panel-reads.js','notification-center.js','button-tooltips.js'):
        page.add_script_tag(path=str(STATIC/script))
    page.evaluate('raijinRefreshNotificationCenter()')
    center = page.locator('#notification-center')
    first = center.locator('article').first
    wave = first.locator('[data-wave-id]')
    wave.focus()
    tip = page.locator('#raijin-button-tooltip')
    tip.wait_for()
    assert 'Abrir wave #20' in tip.inner_text()
    page.evaluate("rows={};raijinRefreshNotificationCenter()")
    for lang, title, level, platform, help_text, err, more, period in [
        ('en','Persisted notifications','Warning','Platform','Open wave #20',
         'Invalid notification page.','Older notifications','7 days'),
        ('pt','Notificações persistidas','Aviso','Plataforma','Abrir wave #20',
         'Página de notificações inválida.','Mais antigos','7 dias'),
    ]:
        page.evaluate('lang=>setLanguage(lang)',lang)
        assert center.locator('h2').text_content() == title
        assert center.locator('#notification-center-period option:checked').text_content() == period
        assert center.locator('#notification-center-more').text_content() == more
        assert first.locator('.notification-center-level').text_content() == level
        assert first.locator('strong').text_content() == 'Salvar'
        assert first.locator('p').text_content() == 'Fechar'
        assert first.locator('[data-source-id]').text_content() == 'Atualizar'
        assert center.locator('article').nth(1).locator('.notification-center-context span').text_content() == 'Atualizar'
        assert center.locator('[data-notification-platform]').first.text_content() == platform
        assert wave.text_content() == 'Cancelar'
        assert wave.evaluate('el=>el===document.activeElement')
        assert help_text in tip.inner_text()
        assert err in center.locator('[data-notification-read-error]').text_content()
        assert page.evaluate('calls.length') == 2


def test_security_alerts_translate_stale_data_keep_focus_and_open_audit(shell):
    page = shell
    html = (STATIC/'index.html').read_text()
    page.add_script_tag(content=html[html.index("function operationalMessageTarget("):html.index("function operationalTargetLabel(")]
                        + html[html.index("const dismissedTopAlerts="):html.index("function apiErrorMessage(")])
    page.evaluate("""()=>{
      window.$ = selector=>document.querySelector(selector);
      window.openSettingsSection = section=>window.opened=section;
      window.openOperationalMessage = (message,view)=>window.opened=view;
      window.securityCalls=0;
      const original = window.setInterval;
      window.setInterval=(fn,ms)=>ms===60000 && !window.refreshSecurity
        ?(window.refreshSecurity=fn,0):original(fn,ms);
      window.api=async path=>{
        if(path==='/api/auth/me')return {enabled:true,user:{id:1,role:'ADMIN',username:'demo'}};
        if(path==='/api/admin/auth-security-summary'){
          if(++securityCalls>1)throw Error('offline');
          return {bootstrap_required:true,active_lockouts:1,failed_logins:1234,authorization_denied:6,
            window_seconds:300,denied_alert_threshold:5};
        }
        if(path.startsWith('/api/admin/active-sessions'))return {items:[],total:0,has_more:false};
        return {};
      };
    }""")
    for script in ('console-panel-reads.js','button-tooltips.js','console-auth-ui.js'):
        page.add_script_tag(content=(STATIC/script).read_text())
    page.wait_for_function("Boolean(window.raijinRefreshAdminSettings && window.refreshSecurity)")
    page.evaluate("renderTopAlerts([['operational','warning','Queue']])")
    link = page.locator('.alert-link[data-alert-key=auth-login-failures]')
    link.wait_for()
    assert '1.234' in link.inner_text()
    page.evaluate('refreshSecurity()')
    note=page.locator('.alert-link[data-alert-key=auth-summary-unavailable]')
    note.wait_for()
    link.focus()
    page.evaluate("setLanguage('en')")
    assert link.evaluate("node=>node===document.activeElement")
    assert '1,234 denied login' in link.inner_text()
    assert 'last response received' in note.inner_text()
    assert link.get_attribute('data-tooltip-title') == 'Open authentication audit'
    assert page.evaluate('securityCalls') == 2
    page.locator('.alert-link[data-alert-key=auth-bootstrap]').click()
    assert page.evaluate('opened') == 'console-audit-section'
    assert page.input_value('#console-audit-filter [name=result]') == 'SUCCEEDED'
    assert page.input_value('#console-audit-filter [name=event_type]') == 'BOOTSTRAP_ADMIN_CREATED'
    page.locator('.alert-link[data-alert-key=auth-lockout]').click()
    assert page.input_value('#console-audit-filter [name=result]') == 'DENIED'
    assert page.input_value('#console-audit-filter [name=event_type]') == 'LOGIN_RATE_LIMITED'
    page.locator('.alert[data-alert-key=auth-lockout] .alert-dismiss').click()
    page.evaluate("setLanguage('pt')")
    assert 'última resposta recebida' in note.inner_text()
    assert not page.locator('.alert-link[data-alert-key=auth-lockout]').count()
    page.locator('.alert-link[data-alert-key=operational]').click()
    assert page.evaluate('opened') == 'queue'


def test_audit_live_filter_and_event_codes(accounts):
    page = accounts
    page.evaluate("""()=>{
      const previous = window.api;
      window.auditCalls = [];
      window.api = (path,options) => {
        if (!path.startsWith('/api/admin/auth-audit')) return previous(path,options);
        auditCalls.push(path);
        return new Promise(resolve=>window.finishAudit=resolve);
      };
      document.querySelector('#settings-topic-modal-content').replaceChildren(document.querySelector('#console-audit-section'));
      return raijinRefreshAdminSettings();
    }""")
    page.wait_for_function("auditCalls.length===1")
    form = page.locator('#console-audit-filter')
    table = page.locator('#console-auth-audit')
    actor = form.locator('[name=actor]')
    actor.fill('demo+ops@a-b.example')
    form.locator('select').select_option('DENIED')
    page.evaluate("setLanguage('en')")
    page.evaluate("""finishAudit([
      {actor:'Salvar',event_type:'USER_CREATED',target:'<b>Fechar</b>',result:'SUCCEEDED',created_at:'2026-12-24T16:00:00Z'},
      {actor:null,event_type:'EXPRESS_DISPATCH_REVOKED',result:'DENIED',created_at:'2026-12-24T17:00:00Z'},
      {actor:null,event_type:'FUTURE_CODE',result:'FAILED',created_at:'2026-12-24T18:00:00Z'}
    ])""")
    table.locator('table').wait_for()
    for lang, title, created, revoked, denied, date in [
        ('en','Recent authentication audit','User created','P0 transfer authorization revoked','Denied','12/24/2026'),
        ('pt','Auditoria recente de autenticação','Usuário criado','Autorização de transferência P0 revogada','Negado','24/12/2026'),
    ]:
        page.evaluate("lang=>setLanguage(lang)",lang)
        assert page.inner_text('#settings-topic-modal-title') == title
        assert form.locator('select').input_value() == 'DENIED'
        assert form.locator('option:checked').inner_text() == denied
        assert actor.input_value() == 'demo+ops@a-b.example'
        for text in (created, revoked, date, denied, 'Salvar', '<b>Fechar</b>', 'USER_CREATED', 'FUTURE_CODE'):
            assert text in table.inner_text()
        assert not table.locator('b').count()
        assert page.evaluate('auditCalls.length') == 1
    form.locator('button').click()
    page.wait_for_function('auditCalls.length===2')
    assert 'actor=demo%2Bops%40a-b.example&result=DENIED' in page.evaluate('auditCalls[1]')
    assert 'USER_CREATED' not in table.inner_text()
    page.evaluate('finishAudit([])')
    table.get_by_text('Nenhum evento corresponde aos filtros.').wait_for()
    actor.fill('not valid')
    form.locator('button').click()
    page.evaluate("setLanguage('en')")
    assert 'valid username' in form.inner_text()
    assert 'No events match' in table.inner_text()
    assert page.evaluate('auditCalls.length') == 2


@pytest.fixture
def general_settings(accounts):
    page = accounts
    page.evaluate("""()=>{
      const previous=window.api;
      window.generalReads=[];
      window.saves=[];
      window.api=async(path,options={})=>{
        if(options.method==='PUT'){
          saves.push(JSON.parse(options.body));
          if(path==='/api/admin/web-bind')return new Promise((resolve,reject)=>{
            window.finishBind=resolve;
            window.failBind=()=>reject(Error('Trusted upstream addresses apply only to HTTP behind a TLS terminator'));
          });
          return saves.at(-1);
        }
        generalReads.push(path);
        if(path==='/api/admin/auth-settings')return {password_history_count:3};
        if(path==='/api/settings')return {queue_timeline_wave_limit:10};
        if(path==='/api/admin/web-bind/addresses')return {addresses:[
          {value:'127.0.0.1',label:'127.0.0.1 — Loopback only'},
          {value:'0.0.0.0',label:'0.0.0.0 — All IPv4 interfaces'}]};
        if(path==='/api/admin/web-bind')return {host:'127.0.0.1',port:1604,transport:'https',
          locked:false,pending:false,impact:{total:1234,active_transfers:1234}};
        return previous(path,options);
      };
      document.querySelector('#settings-topic-modal-content').replaceChildren(document.querySelector('#console-general-section'));
      return raijinRefreshAdminSettings();
    }""")
    page.wait_for_function("document.querySelector('#console-auth-policy input').value==='3'")
    return page


def test_settings_relocalize_slow_and_failed_read_without_losing_inputs(general_settings):
    page = general_settings
    page.clock.install()
    page.evaluate("""()=>{
      const base=window.api;
      window.api=(path,options)=>{
        if(path!=='/api/admin/auth-settings')return base(path,options);
        generalReads.push(path);
        return new Promise(resolve=>window.answerPolicy=resolve);
      };
      return raijinRefreshAdminSettings();
    }""")
    page.wait_for_function('Boolean(window.answerPolicy)')
    field = page.locator('#console-auth-policy input')
    field.fill('7')
    page.clock.fast_forward(121000)
    notice = page.locator('#console-general-section [role=status]').filter(has_text='A preparação está demorando')
    assert 'Última resposta recebida' in notice.inner_text()
    count = page.evaluate('generalReads.length')
    page.evaluate("setLanguage('en')")
    assert 'Preparation is taking longer' in page.inner_text('#console-general-section')
    page.clock.fast_forward(180000)
    assert 'Preparation is still pending' in page.inner_text('#console-general-section')
    page.evaluate("answerPolicy({password_history_count:42})")
    error = page.locator('[data-panel-read-error="#console-auth-policy"]')
    assert 'previous data retained. Invalid authentication policy response.' in error.inner_text()
    assert 'Last response received:' in error.inner_text()
    page.evaluate("setLanguage('pt')")
    assert 'dados anteriores preservados. Resposta de política de autenticação incompatível.' in error.inner_text()
    assert 'Última resposta recebida' in error.inner_text()
    assert field.input_value() == '7' and field.evaluate('el=>el===document.activeElement')
    assert page.evaluate('generalReads.length') == count
    assert page.evaluate('saves') == []


def test_general_settings_preserve_drafts_and_localize_notices(general_settings):
    page = general_settings
    policy = page.locator('#console-auth-policy')
    timeline = page.locator('#console-queue-timeline')
    network = page.locator('#console-web-bind')
    reads = page.evaluate("generalReads.length")
    policy.locator('input').fill('13')
    policy.locator('button').click()
    timeline.locator('input').fill('17')
    network.locator('[name=port]').fill('8081')
    network.locator('[name=host]').select_option('0.0.0.0')
    assert 'Todas as interfaces' in network.inner_text()
    page.evaluate("setLanguage('en')")
    assert 'from 0 to 12' in policy.inner_text()
    assert page.inner_text('#settings-topic-modal-title') == 'Console access'
    assert 'All IPv4 interfaces' in network.inner_text()
    assert '1,234' in page.inner_text('#console-web-bind-maintenance')
    assert policy.locator('input').input_value() == '13'
    policy.locator('input').fill('0')
    policy.locator('button').click()
    assert 'Policy saved' in policy.inner_text()
    assert timeline.locator('input').input_value() == '17'
    timeline.locator('button').click()
    page.evaluate("setLanguage('pt')")
    assert 'Política salva' in policy.inner_text()
    assert 'Limite salvo' in timeline.inner_text()
    assert '1.234' in page.inner_text('#console-web-bind-maintenance')
    assert network.locator('[name=port]').input_value() == '8081'
    assert network.locator('[name=host]').input_value() == '0.0.0.0'
    assert page.evaluate("generalReads.length") == reads
    assert page.evaluate("saves") == [{'password_history_count':0},{'queue_timeline_wave_limit':17}]


@pytest.mark.parametrize('accepted',[False,True])
def test_endpoint_confirmation_keeps_phrase_and_single_request(general_settings,accepted):
    page = general_settings
    page.click('#console-web-bind button')
    panel = page.locator('#console-web-bind-workflow-modal')
    phrase = panel.locator('input')
    phrase.fill('RECREATE_')
    confirm = panel.locator('#console-web-bind-workflow-confirm')
    confirm.click()
    assert page.evaluate("saves.length") == 0
    page.evaluate("setLanguage('en')")
    assert 'confirmation phrase does not match' in panel.inner_text()
    assert phrase.input_value() == 'RECREATE_'
    assert '1,234 active work' in panel.inner_text()
    phrase.fill('RECREATE_NETWORK')
    confirm.click()
    page.evaluate("setLanguage('pt')")
    assert 'Aplicando configuração' in panel.inner_text()
    page.evaluate("finishBind({accepted:true})" if accepted else "failBind()")
    assert ('Redirecionando' if accepted else 'IPs confiáveis') in panel.inner_text()
    page.evaluate("setLanguage('en')")
    assert ('Redirecting' if accepted else 'Trusted upstream') in panel.inner_text()
    assert page.evaluate("saves.length") == 1
    assert page.evaluate("saves[0].confirmation_phrase") == 'RECREATE_NETWORK'


def test_session_history_localizes_causes_and_expired_sessions_have_no_actions(accounts):
    page = accounts
    page.click('[data-session-tab=history]')
    history = page.locator('#console-session-history')
    history.locator('tbody').wait_for()
    assert not history.locator('button').count()
    requests = page.evaluate("calls.length")
    for lang, tab, reason, expiry in [
        ('en','History','Service restart','Expired'),
        ('pt','Histórico','Reinicialização do serviço','Expirada'),
    ]:
        page.evaluate("lang=>setLanguage(lang)",lang)
        assert page.inner_text('[data-session-tab=history]') == tab
        assert reason in history.inner_text() and expiry in history.inner_text()
        assert history.locator('[data-session-name]').all_inner_texts() == ['Fechar','Salvar']
        assert page.evaluate("calls.length") == requests


@pytest.mark.parametrize('summary',[True,False])
def test_session_language_switch_preserves_pending_action_and_error(accounts,summary):
    page = accounts
    if summary:
        page.evaluate("document.querySelector('.console-active-sessions-link').click()")
        page.locator('#settings-topic-modal').evaluate("el=>el.classList.add('hidden')")
    panel = page.locator('#console-active-sessions-content' if summary else '#console-active-sessions')
    button = panel.locator('[data-revoke-active-session="8"]' if summary else '[data-session="8"]')
    button.click()
    page.wait_for_function("!!window.failRevoke")
    page.evaluate("setLanguage('en')")
    assert button.is_disabled() and button.inner_text() == 'Revoke'
    assert '12/24/2026' in panel.inner_text()
    assert 'cannot revoke' in panel.locator('[data-session-restriction]').first.get_attribute('aria-label')
    if summary:
        assert 'Administrator' in panel.inner_text()
    page.evaluate("failRevoke()")
    assert panel.locator('[data-session-error]').inner_text() == 'Session not found.'
    assert button.is_enabled()
    page.evaluate("setLanguage('pt')")
    assert panel.locator('[data-session-error]').inner_text() == 'Sessão não encontrada.'
    assert page.evaluate("calls.filter(([,method])=>method==='POST').length") == 1


def test_admin_user_actions_preserve_drafts_and_identify_confirmed_user(accounts):
    page=accounts
    row=page.locator('#console-users [data-user]')
    role=row.locator('select')
    role.select_option('OPERATOR')
    page.evaluate("setLanguage('en')")
    assert role.input_value() == 'OPERATOR' and role.locator(':checked').inner_text() == 'Operator'
    assert row.locator('[data-save-user]').is_enabled()
    assert '12/24/2026' in row.inner_text() and 'Fechar' in row.inner_text()
    row.locator('summary').click()
    row.locator('[data-delete-user]').click()
    assert 'Fechar' in page.evaluate('question')
    row.locator('summary').click()
    row.locator('[data-edit-user]').click()
    edit = page.locator('#console-edit-user')
    edit.locator('[name=first_name]').fill('Draft')
    edit.locator('button[type=submit]').click()
    page.get_by_text('The display name contains invalid characters.').wait_for()
    page.evaluate("setLanguage('pt')")
    assert 'inválidos' in page.inner_text('#console-edit-user-status')
    assert edit.locator('[name=first_name]').input_value() == 'Draft'
    page.click('[data-cancel-edit-user]')
    row.locator('summary').click()
    row.locator('[data-reset-user-password]').click()
    reset=page.locator('#console-reset-user-password')
    reset.locator('[name=password]').fill('example-password')
    reset.locator('[name=confirmation]').fill('example-different')
    reset.locator('button[type=submit]').click()
    page.evaluate("setLanguage('en')")
    assert 'do not match' in page.inner_text('#console-reset-user-password-status')
    assert page.inner_text('#console-reset-user-password-user') == 'Username: Fechar'
    assert page.evaluate("calls.filter(([p])=>p==='/api/admin/users').length") == 1
    assert not page.evaluate("calls.some(([,method])=>method==='DELETE')")


def test_create_account_keeps_role_code_and_does_not_translate_temporary_password(accounts):
    page=accounts
    page.click('#console-open-create-user')
    form=page.locator('#console-create-user')
    for name in ('first_name','last_name','username'):
        form.locator(f'[name={name}]').fill('existing')
    form.locator('select').select_option('OPERATOR')
    username = form.locator('[name=username]')
    username.fill('Bad username')
    form.locator('button').click()
    assert 'letras minúsculas' in page.inner_text('#console-create-user-modal')
    page.evaluate("setLanguage('en')")
    assert 'lowercase username' in page.inner_text('#console-create-user-modal')
    assert not page.evaluate("calls.some(([,m])=>m==='POST')")
    page.evaluate("setLanguage('pt')")
    username.fill('first-last+test@a-b.example')
    assert username.evaluate("input => input.validity.valid")
    username.fill('existing')
    form.locator('button').click()
    page.get_by_text('Este nome de usuário já está em uso.').wait_for()
    page.evaluate("setLanguage('en')")
    assert 'already in use' in page.inner_text('#console-create-user-modal')
    form.locator('[name=username]').fill('example')
    form.locator('button').click()
    page.locator('.console-temporary-password').wait_for()
    assert page.evaluate('savedRole') == 'OPERATOR'
    page.evaluate("setLanguage('pt')")
    assert 'Usuário adicionado.' in page.inner_text('#console-create-user-result')
    page.evaluate("setLanguage('en')")
    assert page.inner_text('.console-temporary-password') == 'Salvar'
    assert 'Temporary password' in page.inner_text('#console-create-user-result')
    assert page.evaluate("calls.filter(([,m])=>m==='POST').length") == 2


def test_source_chart_switches_units_and_keeps_points(shell):
    html=(STATIC/'index.html').read_text()
    shell.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend','<div id="source-throughput-chart"></div>');
      window.fmt=String;window.$=s=>document.querySelector(s);
    }""")
    shell.add_script_tag(content=html[html.index('  function sourceChartText('):html.index('  async function loadSourceThroughputChart(')])
    shell.evaluate("""renderSourceThroughputChart($('#source-throughput-chart'),{points:[
      {at:'2026-12-29T01:00:00Z',average_mbps:10,average_active_raijus:2,provenance:'MEASURED'},
      {at:'2026-12-29T02:00:00Z',average_mbps:12,average_active_raijus:3,provenance:'RECONSTRUCTED'}]})""")
    chart=shell.locator('#source-throughput-chart')
    for lang, title, limit, label in [('en','Active Raijus','unlimited','reconstructed'),
                                      ('pt','Raijus ativos','sem limite','reconstruído')]:
        shell.evaluate('lang=>setLanguage(lang)',lang)
        assert title in chart.text_content() and limit in chart.text_content()
        assert chart.locator('circle title').last.text_content().endswith(label)
        assert chart.locator('circle title').count()==2


def test_history_keeps_literal_evidence_and_translates_only_ui(shell):
    html = (STATIC/'index.html').read_text()
    shell.evaluate("""()=>{
      window.$=s=>document.querySelector(s);
      window.selectedSource=1;
      $('#operational-history-modal').classList.remove('hidden');
    }""")
    shell.add_script_tag(content=html[html.index('const eventPanelContext='):html.index('const eventPanelReader=')]+
                         html[html.index("document.addEventListener('raijin:language-changed'",html.index('const eventPanelReader=')):
                              html.index('const loadEventPanel=')])
    shell.evaluate("""renderOperationalHistory([{created_at:'2026-12-29T05:00:00Z',
        source_id:1,wave_id:2,kind:'Salvar',source_name:'Excluir',wave_name:'Editar',message:'Fechar'}])""")
    for lang, heading in [('en','Event'), ('pt','Evento'), ('en','Event')]:
        shell.evaluate('lang=>setLanguage(lang)', lang)
        assert shell.locator('#events th').nth(1).text_content() == heading
        assert [s.strip() for s in shell.locator('#events td').all_text_contents()[1:]] == [
            'Salvar','Excluir #1','Editar #2','Fechar']
    shell.evaluate('renderOperationalHistory([])')
    assert shell.locator('#events td').text_content() == 'No events recorded.'


def test_status_indicator_accessible_actions(shell):
    shell.evaluate("()=>{window.$=s=>document.querySelector(s);window.fmt=String}")
    shell.add_script_tag(content=next(line for line in (STATIC/'index.html').read_text().splitlines()
                                      if line.startswith('function renderObservability(')))
    for lang, action, hint in [('en','Open evidence for','Select the value for details'),
                               ('pt','Abrir evidências de','Selecione o valor para ver detalhes')]:
        shell.evaluate('lang=>setLanguage(lang)', lang)
        shell.evaluate('renderObservability({tasks:{failed:1},transfers:{},events:{}})')
        assert shell.locator(f'#observability button[aria-label^="{action}"]').count() == 6
        assert shell.locator('#observability small').all_text_contents() == [hint]*6
        assert shell.locator('#observability [data-card-status=error]').count() == 1


def test_global_readiness_switch_retains_checks_without_repeating_validation(shell):
    page = shell
    html = (STATIC/'index.html').read_text()
    page.add_script_tag(path=str(STATIC/'console-panel-reads.js'))
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('function readinessHelp(')))
    page.evaluate("""()=>{
      window.$=s=>document.querySelector(s);
      $('#view-dashboard').classList.add('active');
      window.checkClass=()=>'';window.say=()=>{};
      window.projectScopedPath=path=>path;
      window.calls=[];
      window.api=()=>new Promise((resolve,reject)=>calls.push({resolve,reject}));
    }""")
    page.add_script_tag(content=html[html.index('const makeReadinessReader='):html.index('function sourceOperationalInfo(')])
    panel = page.locator('#readiness-dashboard')
    page.evaluate('()=>{window.done=runReadiness()}')
    page.wait_for_function('calls.length===1')
    page.evaluate("setLanguage('en')")
    assert 'Running OCI and AWS' in panel.text_content()
    page.evaluate("""()=>{calls[0].resolve({ready:true,checks:[
      {name:'Bucket OCI Salvar',status:'READY',detail:'leitura autorizada'},
      {name:'AWS connection Excluir',status:'VALIDATED',detail:'account 123; 2 regional control bucket(s) validated'}
    ]});return done}""")
    assert 'OCI bucket Salvar' in panel.text_content()
    assert 'AWS connection Excluir' in panel.text_content()
    assert 'Read access granted' in panel.text_content()
    assert 'regional control buckets validated: 2' in panel.text_content()
    page.evaluate("setLanguage('pt')")
    assert 'Bucket OCI Salvar' in panel.text_content()
    assert 'leitura autorizada' in panel.text_content()
    page.evaluate('()=>{window.done=runReadiness(false)}')
    page.wait_for_function('calls.length===2')
    page.evaluate("()=>{calls[1].reject(Object.assign(Error('failed'),{status:503}));return done}")
    page.evaluate("setLanguage('en')")
    assert 'Pre-check failed. Previous result from' in panel.text_content()
    assert 'Read access granted' in panel.text_content()
    assert page.evaluate('calls.length') == 2


def test_settings_topic_language_and_keyboard_return(shell):
    page = shell
    html = (STATIC / 'index.html').read_text()
    page.evaluate("""()=>{
      window.$=s=>document.querySelector(s);
      window.raijinConsoleRole='ADMIN';
      window.loadSettings=()=>window.reads++;
      $('#settings-menu-trigger').parentElement.classList.remove('hidden');
      window.reads=0;
    }""")
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const modalStack=')))
    page.add_script_tag(content=html[html.index('let activeSettingsTopic=[]'):html.index('function showView(')])
    trigger = page.locator('#settings-menu-trigger')
    page.evaluate("setLanguage('en')")
    trigger.press('Enter')
    option = page.locator('#settings-menu-options [onclick*="settings-operational"]')
    assert option.locator('small').inner_text() == 'Operational configuration'
    option.press('Enter')
    assert page.locator('#settings-topic-modal').is_visible()
    for language, title in [('pt','Configuração operacional'), ('en','Operational configuration')]:
        page.evaluate('lang=>setLanguage(lang)', language)
        assert page.inner_text('#settings-topic-modal-title') == title
        assert page.locator('#settings-topic-modal button:focus').count() == 1
    page.keyboard.press('Enter')
    assert page.locator('#settings-topic-modal').is_hidden()
    assert page.evaluate('reads') == 1
    assert trigger.evaluate('el=>document.activeElement===el')


def test_header_status_and_queue_switch_retains_search_and_open_help(shell):
    page = shell
    page.evaluate("""()=>{
      document.querySelector('#view-queue').classList.add('active');
      document.querySelector('#discovery-queue-job-id').value='104';
    }""")
    help_icon = page.locator('#view-dashboard h2 .help[data-help*="Sinais locais"]')
    help_icon.focus()
    tooltip = page.locator('#raijin-context-tooltip')
    for locale, settings, search, active, help_text, restore in [
        ('en', 'Open settings menu', 'Find job #', 'Active operations', 'Local platform indicators',
         'Restores and transfers run independently'),
        ('pt', 'Abrir menu de configurações', 'Localizar job #', 'Operações em andamento',
         'Sinais locais da plataforma', 'Restore e transferência são operações independentes'),
    ]:
        page.evaluate('locale=>setLanguage(locale)', locale)
        assert page.locator('#settings-menu-trigger').get_attribute('aria-label') == settings
        assert page.locator('label[for=discovery-queue-job-id]').text_content() == search
        assert page.locator('#discovery-queue-job-id').input_value() == '104'
        assert active in page.locator('#view-queue').text_content()
        assert tooltip.is_visible() and help_text in tooltip.inner_text()
        assert page.locator(f'#view-queue [data-help*="{restore}"]').count()==1


def test_operational_fields_hints_and_aws_dialogs(shell):
    page = shell
    page.evaluate("""() => {
        document.querySelector('#settings-topic-modal-content')
            .replaceChildren(document.querySelector('#settings-operational'));
        document.querySelector('#settings-topic-modal').classList.remove('hidden');
    }""")
    field = page.locator('#set-throughput')
    field.evaluate("el => el.value = '777'")
    page.locator('#settings-form .help').first.focus()
    for lang, limit, horizon, heading, cost, secret in [
        ('en', 'no network limit', 'Initial horizon', 'AWS connection API limits',
         'Cost estimation rates', 'Loading compatible secrets'),
        ('pt', 'sem limite de rede', 'Horizonte inicial', 'Limites de API da conexão AWS',
         'Tarifas para estimativa de custo', 'Carregando Secrets compatíveis'),
    ]:
        page.evaluate('lang=>setLanguage(lang)', lang)
        assert field.input_value() == '777'
        assert limit in page.locator('#raijin-context-tooltip').inner_text()
        assert horizon in page.locator('#settings-form').text_content()
        assert page.locator('#aws-connection-limits-title').text_content() == heading
        assert page.locator('#cost-pricing-title').text_content() == cost
        assert secret in page.locator('#aws-secret-cache-status').text_content()
        assert page.locator('#settings-form [data-help]').count() == 19
        if lang == 'en':
            assert page.locator('#settings-form [data-help]').evaluate_all(
                "nodes=>nodes.every(n=>!/[áéíóúçãõ]/i.test(n.dataset.help))")


@pytest.fixture
def durable_queue(shell):
    page=shell
    html=(STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.openModal=id=>$(id).classList.remove('hidden');
      window.closeModal=id=>$(id).classList.add('hidden');
      window.raijinSelectedProjectId='2';
      window.calls=[];window.notes=[];window.say=fn=>notes.push(fn);
      window.loadHealth=async()=>{};
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.tasksData=[{id:1234,state:'RUNNING',kind:'TRANSFER_CONTINUOUS',wave_id:45,
        source_name:'Salvar',wave_name:'Excluir',worker_id:'Fechar',attempts:1234,
        wait_reason:'Lease expirado; recuperação disponível',available_at:'2026-12-25T13:35:00Z',
        lease_expires_at:'2026-12-25T13:45:00Z',error:'Concluída',recoverable:true},
        {id:22,state:'RUNNING',kind:'POLL_RESTORE',wait_reason:'Em execução; lease não informado',
         attempts:0,error:'<test>',recoverable:false}];
    }""")
    for script in ('button-tooltips.js','console-panel-reads.js'):
        page.add_script_tag(path=str(STATIC/script))
    for start,end in [('let confirmationResolver=','function openAwsSecretTemplateModal('),
                      ('function scopedPanelLoader(','function discoveryCheckpoint('),
                      ('function recoverTasks()', "$('#source-form').addEventListener('submit'")]:
        offset=html.index(start)
        page.add_script_tag(content=html[offset:html.index(end,offset)])
    page.evaluate("""()=>{
      $('#task-state').value='RUNNING';
      openModal('#durable-queue-modal');void loadTasks();
    }""")
    page.wait_for_function('calls.length===1')
    return page


def test_durable_queue_translates_pending_ready_and_stale_without_new_read(durable_queue):
    p=durable_queue
    p.evaluate("setLanguage('en')")
    p.evaluate("calls[0].resolve(tasksData)")
    row=p.locator('#tasks tbody tr').first
    row.wait_for()
    assert p.locator('#tasks th').all_text_contents()==[
        'ID','Source / wave','Type','State','Reason / next step','Attempts','Available at',
        'Lease / worker','Last error','Action']
    assert p.locator('#task-state').get_attribute('aria-label')=='Task state'
    assert 'Lease expired; recovery available' in row.inner_text()
    assert 'Running; no lease reported' in p.locator('#tasks').inner_text()
    assert '1,234' in row.inner_text() and '12/25/2026' in row.inner_text()
    for value in ('#1234','Salvar','Excluir','Fechar','Concluída','<test>'):
        assert value in p.locator('#tasks').inner_text()
    assert p.locator('#tasks test').count()==0
    disabled=p.locator('#tasks button').last
    assert disabled.is_disabled() and 'Only RUNNING' in disabled.get_attribute('data-tooltip-description')
    button=row.get_by_role('button',name='Recover task #1234')
    button.focus()
    popup=p.locator('#raijin-button-tooltip')
    popup.wait_for(state='visible')
    assert 'Requeue task #1234' in popup.inner_text()
    p.evaluate("window.original=document.activeElement")
    p.evaluate("setLanguage('pt')")
    assert 'Recoloque a tarefa #1234' in popup.inner_text()
    assert p.evaluate("document.activeElement===original&&calls.length===1")
    assert p.locator('#task-state').input_value()=='RUNNING'
    assert '1.234' in row.inner_text() and '25/12/2026' in row.inner_text()
    assert 'Lease expirado; recuperação disponível' in row.inner_text()
    p.evaluate('void loadTasks()')
    p.wait_for_function('calls.length===2')
    p.evaluate('calls[1].resolve({rows:null})')
    warning=p.locator('[data-panel-read-error="#tasks"]')
    warning.wait_for()
    assert 'dados anteriores preservados' in warning.inner_text()
    p.evaluate("setLanguage('en')")
    assert 'previous data retained' in warning.inner_text()
    assert 'could not be validated' in warning.inner_text()
    assert p.evaluate("document.activeElement===original&&calls.length===2")


@pytest.mark.parametrize('bulk',[True,False])
def test_durable_queue_confirmation_does_not_repeat_recovery(durable_queue,bulk):
    p=durable_queue
    p.evaluate('calls[0].resolve(tasksData)')
    p.wait_for_function("!$('#task-recover-expired').disabled")
    p.evaluate("window.pendingRecovery="+('recoverTasks()' if bulk else 'recoverTask(1234)')+';void 0')
    dialog=p.locator('#confirm-modal-message')
    assert ('todos os projetos' if bulk else 'apenas a tarefa #1234') in dialog.inner_text()
    p.evaluate("setLanguage('en')")
    assert ('across all projects' if bulk else 'only task #1234') in dialog.inner_text()
    assert p.locator('#confirm-modal-submit').inner_text()==('Recover expired leases' if bulk else 'Recover task')
    p.evaluate('finishConfirmation(true)')
    p.wait_for_function('calls.length===2')
    assert p.evaluate("calls[1].path")==('/api/tasks/recover' if bulk else '/api/tasks/1234/recover')
    p.evaluate("setLanguage('pt')")
    assert p.locator('#task-recover-expired').is_disabled()
    assert p.locator('#tasks button').first.is_disabled()
    p.evaluate('value=>calls[1].resolve({recovered:value})',1234 if bulk else True)
    p.wait_for_function('calls.length===3')
    p.evaluate('calls[2].resolve([]);pendingRecovery')
    assert ('1.234 tarefas' if bulk else 'Tarefa #1234') in p.evaluate('notes[0]()')
    p.evaluate("setLanguage('en')")
    assert ('1,234 tasks' if bulk else 'Task #1234') in p.evaluate('notes[0]()')
    assert 'Empty queue.' in p.locator('#tasks').inner_text()
    assert p.evaluate("calls.filter(c=>c.options.method==='POST').length===1&&calls.length===3")


def test_durable_queue_skips_stale_confirmation_and_localizes_uncertain_result(durable_queue):
    p=durable_queue
    p.evaluate('calls[0].resolve(tasksData)')
    p.wait_for_function("!$('#task-recover-expired').disabled")
    p.evaluate("window.pendingRecovery=recoverTask(1234);void 0")
    p.evaluate("$('#task-state').value='FAILED';finishConfirmation(true);pendingRecovery")
    assert p.evaluate('calls.length')==1
    p.evaluate("$('#task-state').value='RUNNING';window.pendingRecovery=recoverTask(1234);finishConfirmation(true)")
    p.wait_for_function('calls.length===2')
    p.evaluate("calls[1].reject(new TypeError('Network error'))")
    p.wait_for_function('calls.length===3')
    p.evaluate('calls[2].resolve(tasksData);pendingRecovery')
    assert 'Não foi possível confirmar' in p.evaluate('notes[0]()')
    p.evaluate("setLanguage('en')")
    assert 'Check the queue before trying again' in p.evaluate('notes[0]()')
    assert p.evaluate("calls.filter(c=>c.options.method==='POST').length===1&&calls.length===3")


@pytest.fixture
def csv_exports(shell):
    page=shell
    html=(STATIC/'index.html').read_text()
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.raijinConsoleRole='OPERATOR';
      window.calls=[];window.noticeCount=0;
      window.loadHealth=()=>noticeCount++;
      window.api=(path,options={})=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.job={job_id:'a'.repeat(32),kind:'source-report',scope_id:'9223372036854775807',
        state:'READY',size_bytes:'9007199254740993',data_version:'9007199254740993',
        data_as_of:'2026-12-15T12:45:00Z',expires_at:'2026-12-25T12:45:00Z',download_url:'ready'};
      window.cap={protocol:1,configured:true,accepting:true,kinds:['source-report','tasks'],
        ownership_mode:'SHARED_LOCAL',native_max_output_bytes:'4294967296'};
    }""")
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const modalStack=')))
    page.add_script_tag(content=html[html.index('let confirmationResolver='):html.index('function openAwsSecretTemplateModal(')])
    install_locale_refresh(page,html)
    page.add_script_tag(path=str(STATIC/'console-exports.js'))
    page.evaluate("void RaijinConsoleExports.open('9223372036854775807')")
    page.wait_for_function('calls.length===1')
    return page


def test_csv_exports_switch_languages_without_restarting_generation_or_read(csv_exports):
    p=csv_exports
    modal=p.locator('#console-exports-modal')
    button=p.locator('#console-exports-prepare')
    p.evaluate("setLanguage('en')")
    assert 'Checking export settings' in modal.inner_text()
    assert 'Generate consolidated report CSV · source #9223372036854775807'==button.inner_text()
    p.evaluate('calls[0].resolve(cap)')
    p.wait_for_function('calls.length===2')
    p.evaluate("""calls[1].resolve({protocol:1,items:[job,{...job,job_id:'b'.repeat(32),
      kind:'tasks',state:'FAILED',error_code:'EXPORT_QUOTA',data_origin:'POSTGRESQL_SNAPSHOT'}]})""")
    modal.locator('tbody').wait_for()
    assert '9,007,199,254,740,993 bytes' in modal.inner_text()
    assert 'version 9007199254740993' in modal.inner_text()
    assert 'Tasks · global scope' in modal.inner_text()
    assert '12/25/2026' in modal.inner_text()
    assert '4,294,967,296 bytes' in modal.inner_text()
    link=modal.get_by_role('link',name='Download CSV')
    link.focus()
    p.evaluate('window.original=document.activeElement')
    p.evaluate("setLanguage('pt')")
    assert p.evaluate("original===document.activeElement&&calls.length===2&&!noticeCount")
    assert '9.007.199.254.740.993 bytes' in modal.inner_text()
    assert 'versão 9007199254740993' in modal.inner_text()
    assert '25/12/2026' in modal.inner_text()
    assert 'EXPORT_QUOTA' in modal.inner_text()
    assert 'Tarefas · escopo global' in modal.inner_text()
    assert 'compartilhados' in modal.inner_text()
    assert 'abrir esta página não gera' in modal.inner_text()
    assert modal.get_by_role('button',name='Atualizar estado').count()==1
    button.click()
    p.wait_for_function('calls.length===3')
    p.evaluate('calls[2].resolve(cap)')
    p.wait_for_function('calls.length===4')
    p.evaluate("setLanguage('en')")
    assert 'Submitting the CSV request' in modal.inner_text()
    assert p.evaluate("calls[3].options.body.includes('9223372036854775807')&&calls.length===4")
    p.evaluate("calls[3].reject(new TypeError('network'))")
    p.wait_for_function('calls.length===5')
    p.evaluate('calls[4].resolve({protocol:1,items:[]})')
    p.wait_for_function("$('#console-exports-modal').textContent.includes('No exports')")
    assert 'retry the same request' in modal.inner_text()
    p.evaluate("setLanguage('pt')")
    assert 'mesmo pedido' in modal.inner_text()
    assert p.evaluate("calls.filter(c=>c.options.method==='POST').length===1&&calls.length===5")


@pytest.mark.parametrize('action',['cancel','remove'])
def test_csv_confirmation_stays_above_list_and_targets_one_job(csv_exports,action):
    p=csv_exports
    p.evaluate('calls[0].resolve(cap)')
    p.wait_for_function('calls.length===2')
    p.evaluate("calls[1].resolve({protocol:1,items:[{...job,state:'BUILDING'}]})")
    p.locator(f'[data-export-action="{action}"]').click()
    submit=p.locator('#confirm-modal-submit')
    assert submit.inner_text()==('Cancelar geração' if action=='cancel' else 'Remover arquivo')
    p.evaluate("setLanguage('en')")
    assert submit.inner_text()==('Cancel generation' if action=='cancel' else 'Remove file')
    assert ('Cancel generation' if action=='cancel' else 'Remove only') in p.locator('#confirm-modal-message').inner_text()
    assert p.evaluate('calls.length===2')
    submit.click()
    p.wait_for_function('calls.length===3')
    assert p.evaluate('calls[2].options.method')==('POST' if action=='cancel' else 'DELETE')
    assert p.evaluate('calls[2].path')=='/api/console-exports/'+'a'*32+('/cancel' if action=='cancel' else '')
    p.evaluate('calls[2].resolve({cancelled:true,retiring:true})')
    p.wait_for_function('calls.length===4')
    p.evaluate("calls[3].resolve({protocol:1,items:[]})")
    p.wait_for_function("$('#console-exports-modal').textContent.includes('No exports')")
    p.evaluate("setLanguage('pt')")
    assert ('Geração cancelada' if action=='cancel' else 'Remoção solicitada') in p.locator('#console-exports-modal').inner_text()
    assert p.evaluate('calls.length===4')
    p.evaluate('RaijinConsoleExports.close()')
    assert not p.evaluate("document.body.classList.contains('modal-open')")


@pytest.fixture
def report_configuration(shell):
    p=shell
    html=(STATIC/'index.html').read_text()
    p.clock.install()
    p.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.raijinConsoleRole='ADMIN';window.calls=[];
      window.ask=(message,options)=>new Promise(resolve=>{
        $('#confirm-modal-message').textContent=message;
        $('#confirm-modal-submit').textContent=options.confirmLabel;
        window.answer=resolve;
      });
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.row={id:'a'.repeat(32),name:'Salvar',filename:'Teste.csv',project_ids:[7],revision:3,
        enabled:true,prefix:'reports',timezone:'UTC',cron:'0,45 * 1 3 1',par_configured:true,
        next_due_at:'2026-03-30T13:00:00Z',file_available:true,file_sequence:1,
        file_generated_at:'2026-03-23T12:30:00Z',file_data_as_of:'2026-03-23T12:00:00Z',
        schedule_description:'Executar nos minutos 00 e 45 de todas as horas; (dia 1 do mês OU dias da semana: segunda-feira); meses: março',
        schedule_fields:{minutes:[0,45],hours:Array.from({length:24},(_,i)=>i),days:[1],
          months:[3],weekdays:[1],interval:null},
        job:{state:'BUILDING',projects_done:1,projects_total:2,error_code:'REPORT_SUMMARY_PENDING',request_id:'Salvar'}};
    }""")
    start=html.index('async function confirmLocalizedAction(')
    p.add_script_tag(content=html[start:html.index('\n}',start)+2])
    install_locale_refresh(p,html)
    for script in ('action-menu','status-led','console-panel-reads','executive-automation','executive-report-configurations'):
        p.add_script_tag(path=str(STATIC/(script+'.js')))
    p.evaluate("()=>{window.opening=RaijinExecutiveReports.open()}")
    p.wait_for_function('calls.length===2')
    modal=p.locator('#executive-reports-modal')
    p.evaluate("setLanguage('en')")
    assert 'Loading configurations' in modal.inner_text() and 'Loading projects' in modal.inner_text()
    p.evaluate("""()=>{
      for(const c of calls)c.resolve(c.path.endsWith('/projects')
        ?{items:[{id:7,name:'Salvar',archived_at:'2025'},{id:8,name:'Cancelar'}]}
        :{items:[row],legacy_enabled:true});
      return opening;
    }""")
    return p,modal


def test_report_configuration_list_localizes_schedule_popup_and_confirmation(report_configuration):
    p,modal=report_configuration
    assert 'Run at minutes 00 and 45 of every hour; (day 1 of the month OR days of the week: Monday); months: March' in modal.inner_text()
    assert 'Projects processed: 1/2' in modal.inner_text()
    assert 'Request ID: Salvar' in modal.inner_text()
    assert '03/23/2026' in modal.inner_text() or '3/23/2026' in modal.inner_text()
    assert 'The previous automation is still enabled' in modal.inner_text()
    led=modal.get_by_role('img',name='Enabled')
    led.focus()
    tip=p.locator('#raijin-context-tooltip')
    assert tip.inner_text()=='Enabled'
    p.evaluate("setLanguage('pt')")
    assert tip.inner_text()=='Ativado'
    assert 'dias da semana: segunda-feira' in modal.inner_text()
    assert 'ID da solicitação: Salvar' in modal.inner_text()
    assert '23/03/2026' in modal.inner_text()
    modal.locator('summary').click()
    modal.get_by_role('button',name='Deletar').focus()
    p.evaluate("setLanguage('en')")
    assert modal.get_by_role('button',name='Delete').evaluate('el=>el===document.activeElement')
    assert modal.locator('summary').get_attribute('aria-label')=='Actions for Salvar'
    modal.get_by_role('button',name='Delete').click()
    assert 'Delete configuration “Salvar”' in p.text_content('#confirm-modal-message')
    p.evaluate("setLanguage('pt')")
    assert 'Deletar a configuração “Salvar”' in p.text_content('#confirm-modal-message')
    assert p.evaluate('calls.length')==2
    p.evaluate('answer(true)')
    p.wait_for_function('calls.length===3')
    p.evaluate("setLanguage('en')")
    assert p.evaluate("calls[2].options.method")=='DELETE'
    p.evaluate("calls[2].reject(Object.assign(Error('internal'),{code:'REPORT_CONFIG_CHANGED'}))")
    assert 'The configuration changed.' in modal.inner_text()
    p.evaluate("setLanguage('pt')")
    assert 'A configuração mudou.' in modal.inner_text()
    assert p.evaluate('calls.length')==3


def test_report_editor_preserves_custom_cron_preview_selection_and_secret(report_configuration):
    p,modal=report_configuration
    modal.locator('summary').click()
    modal.get_by_role('button',name='Edit',exact=True).click()
    editor=p.locator('#executive-report-editor')
    assert editor.get_by_role('button',name='Remove project Salvar (archived)').is_visible()
    assert editor.locator('#executive-report-project').inner_text()=='Cancelar'
    assert editor.locator('[name=minute] option:checked').inner_text()=='0,45 (current schedule)'
    editor.locator('[name=name]').fill('Test draft')
    editor.get_by_role('button',name='Add project').click()
    secret=editor.locator('[name=par_url]')
    secret.fill('TEST_ONLY')
    p.clock.run_for(360)
    p.wait_for_function('calls.length===3')
    p.evaluate("setLanguage('pt')")
    assert 'Validando agenda' in editor.inner_text()
    assert secret.evaluate('el=>el===document.activeElement')
    assert editor.locator('[name=month] option:checked').inner_text()=='03 - Março'
    p.evaluate("calls[2].resolve({timezone:'UTC',next_occurrences:['2026-03-30T13:00:00Z']})")
    assert '30/03/2026' in editor.inner_text()
    p.evaluate("setLanguage('en')")
    assert '3/30/2026' in editor.inner_text()
    assert editor.locator('[name=weekday] option:checked').inner_text()=='Monday'
    assert secret.input_value()=='TEST_ONLY'
    editor.get_by_role('button',name='Save configuration').click()
    p.evaluate("setLanguage('pt')")
    assert 'Substituir a PAR armazenada' in p.text_content('#confirm-modal-message')
    p.evaluate('answer(true)')
    p.wait_for_function('calls.length===4')
    p.evaluate("setLanguage('en')")
    assert 'Saving configuration' in editor.inner_text()
    p.evaluate("calls[3].reject(Object.assign(Error('TEST_ONLY'),{code:'PAR_URL_INVALID'}))")
    assert 'Your edits were preserved.' in editor.inner_text() and 'TEST_ONLY' not in editor.inner_text()
    assert editor.locator('[name=name]').input_value()=='Test draft'
    assert p.evaluate("calls.map(c=>c.options.method||'GET')")==['GET','GET','GET','POST']
    body=p.evaluate('JSON.parse(calls[3].options.body)')
    assert body['cron']=='0,45 * 1 3 1' and body['project_ids']==[7,8] and body['confirm_replace']


def test_automation_switch_keeps_schedule_secrets_and_pending_consent(shell):
    p=shell
    html=(STATIC/'index.html').read_text()
    p.clock.install()
    p.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.raijinConsoleRole='ADMIN';window.calls=[];
      window.ask=(message,options)=>new Promise(resolve=>{
        $('#confirm-modal-message').textContent=message;
        $('#confirm-modal-submit').textContent=options.confirmLabel;
        window.answer=resolve;
      });
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.snapshot={config:{revision:1,par_configured:true,enabled:true,effective_enabled:true,
        cron:'0 * * * *',timezone:'UTC',prefix:'raijin',next_occurrences:['2026-12-25T12:00:00Z']},
        cycle:{state:'COALESCED',enumerated:1234},next_cursor:4,items:[
        {project_id:0,generation_state:'VERIFY_OVERWRITE',state:'PENDING',attempts:1,duration_seconds:1234},
        {project_id:1,project_name:'Projeto removido',state:'WAITING',filename:'Salvar.csv'},
        {project_id:2,project_removed:true,state:'FAILED',error_code:'PAR_INVALID'}]};
    }""")
    start=html.index('async function confirmLocalizedAction(')
    p.add_script_tag(content=html[start:html.index('\n}',start)+2])
    install_locale_refresh(p,html)
    for script in ('console-panel-reads.js','executive-automation.js'):
        p.add_script_tag(path=str(STATIC/script))
    p.evaluate("()=>{window.opening=RaijinExecutiveAutomation.open()}")
    modal=p.locator('#executive-automation-modal')
    p.evaluate("setLanguage('en')")
    assert 'Loading settings and status' in modal.inner_text()
    assert modal.get_by_role('button',name='Close').is_enabled()
    p.evaluate("calls[0].resolve(snapshot);opening")
    assert '1,234 projects processed' in modal.inner_text()
    assert 'Verifying overwrite' in modal.inner_text()
    assert 'Access test' in modal.inner_text() and 'Deleted project' in modal.inner_text()
    assert 'Projeto removido · Salvar.csv' in modal.inner_text()
    assert '12/25/2026' in modal.inner_text()
    cron=modal.locator('[name=cron]')
    cron.fill('0 4 * * *')
    p.clock.run_for(360)
    p.wait_for_function('calls.length===2')
    p.evaluate("calls[1].resolve(snapshot.config)")
    secret=modal.locator('[name=par_url]')
    secret.fill('TEST_ONLY')
    p.evaluate("setLanguage('pt')")
    assert 'ainda não salvo' in modal.inner_text() and '25/12/2026' in modal.inner_text()
    assert '1.234 projetos processados' in modal.inner_text()
    assert cron.input_value()=='0 4 * * *' and secret.input_value()=='TEST_ONLY'
    assert secret.evaluate('node=>node===document.activeElement')
    modal.get_by_role('button',name='Salvar/substituir PAR').click()
    p.evaluate("setLanguage('en')")
    assert 'Replace the local PAR?' in p.text_content('#confirm-modal-message')
    assert p.evaluate('calls.length')==2
    p.evaluate('answer(true)')
    p.wait_for_function('calls.length===3')
    assert not secret.input_value()
    p.evaluate("calls[2].reject(Object.assign(Error('TEST_ONLY'),{code:'PAR_URL_INVALID'}))")
    assert 'Request not confirmed' in modal.inner_text()
    p.evaluate("setLanguage('pt')")
    assert 'Não confirmado' in modal.inner_text() and 'TEST_ONLY' not in modal.inner_text()
    assert p.evaluate("calls.map(c=>c.options.method||'GET')")==['GET','GET','POST']


def test_executive_csv_policy_preserves_edits_and_one_submission(shell):
    p=shell
    p.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.raijinConsoleRole='ADMIN';
      window.calls=[];
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
    }""")
    install_locale_refresh(p,(STATIC/'index.html').read_text())
    p.add_script_tag(path=str(STATIC/'executive-exports.js'))
    p.evaluate('RaijinExecutiveExports.open(7,false)')
    modal=p.locator('#executive-exports-modal')
    p.evaluate("setLanguage('en')")
    assert 'Checking the minimum CSV lifetime' in modal.inner_text()
    p.evaluate("""()=>{
      calls[0].resolve({minimum_age_minutes:1234,automatic_summaries:true});
      calls[1].resolve({items:[{id:'a'.repeat(32),project_id:7,state:'READY',rows:1234,
        size_bytes:2000,data_version:'9007199254740993',data_as_of:'2026-12-25T12:00:00Z',
        generated_at:'2026-12-25T12:01:00Z',reused:true,csv_version:3,download_url:'/ready'},
        {id:'b'.repeat(32),project_id:7,state:'FAILED',error_code:'EXECUTIVE_MODEL_NOT_PROMOTED'}]});
    }""")
    modal.locator('tbody').wait_for()
    assert '1,234 sources · 2,000 bytes' in modal.inner_text()
    assert 'current copy reused' in modal.inner_text()
    assert 'The administrator paused automatic preparation.' in modal.inner_text()
    form=modal.locator('#executive-export-policy')
    age=form.get_by_role('spinbutton')
    auto=form.get_by_role('checkbox')
    auto.uncheck()
    age.fill('60')
    p.evaluate("setLanguage('pt')")
    assert age.evaluate('el=>el===document.activeElement')
    assert age.input_value()=='60' and not auto.is_checked()
    assert '1.234 minutos' in modal.inner_text()
    assert 'versão 9007199254740993' in modal.inner_text()
    assert '25/12/2026' in modal.inner_text()
    assert 'cópia atual reutilizada' in modal.inner_text()
    form.get_by_role('button',name='Salvar política').click()
    p.evaluate("setLanguage('en')")
    assert age.is_disabled() and auto.is_disabled()
    assert p.evaluate("JSON.parse(calls[2].options.body)")=={'minimum_age_minutes':60,'automatic_summaries':False}
    p.evaluate("calls[2].resolve(JSON.parse(calls[2].options.body))")
    assert 'Policy saved.' in modal.inner_text()
    assert 'Automatic preparation: paused.' in modal.inner_text()
    p.evaluate("setLanguage('pt')")
    assert 'Política salva.' in modal.inner_text()
    assert p.evaluate("calls.map(c=>c.options.method||'GET')")==['GET','GET','POST']


def test_migrations_shell_filters_and_reports(shell):
    page = shell
    prefix = page.locator('#inventory-prefix')
    prefix.evaluate("el => el.value = 'Arquivos/2026/'")
    for lang, example, summary, history, queue, drain, hours in [
        ('en', 'E.g. data/2026/', 'Project executive summary', 'Loading dynamic pipeline history',
         'Refresh queue', 'Stop new transfers and drain', 'Transfer history · last 6 hours'),
        ('pt', 'Ex.: dados/2026/', 'Resumo executivo do projeto', 'Carregando histórico do pipeline',
         'Atualizar fila', 'Parar e drenar transfers', 'Histórico de transferência · últimas 6 horas'),
    ]:
        page.evaluate('lang=>setLanguage(lang)', lang)
        assert prefix.get_attribute('placeholder') == example
        assert prefix.input_value() == 'Arquivos/2026/'
        assert page.locator('#project-executive-summary-title').text_content() == summary
        assert history in page.locator('#pipeline-history').text_content()
        assert page.locator('button[onclick="loadTasks()"]').first.text_content() == queue
        assert page.locator('.source-transfer-drain-action').first.text_content() == drain
        assert page.locator('#transfer-history-title').text_content() == hours


@pytest.fixture
def import_preview(shell):
    page=shell
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.selectedSource='17';window.prioritizedWaveImportContent='priority-private';window.importPipelineContent='pipeline-private';
      window.prioritizedWaveImportPayload=()=>({content:prioritizedWaveImportContent,max_bytes:10});
      window.importPipelinePayload=()=>({content:importPipelineContent,max_bytes:10});
      window.fmt=value=>new Intl.NumberFormat(raijinLocale()).format(value);window.bytes=value=>value+' B';
      window.calls=[];window.say=()=>{};
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.result={objects:2345,bytes:1000,estimated_waves:3,filtered_out:1234,
        filtered_out_examples:[{key:'Salvar',storage_class:'DEEP_ARCHIVE',size_bytes:20}],
        storage_classes:[{storage_class:'DEEP_ARCHIVE',objects:2345}],
        express:{restore_objects:2345,restore_bytes:1000,destination_bucket:'private-target',scope:'private-scope',
          examples:[{key:'Salvar',destination:'Fechar',storage_class:'DEEP_ARCHIVE',version:'v-private'}]}};
    }""")
    html=(STATIC/'index.html').read_text()
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('function prioritizedWaveImportPreviewMarkup(')))
    start=html.index('const importPreviewDisplays=new WeakMap();')
    page.add_script_tag(content=html[start:html.index('async function previewPrioritizedWaveImport()',start)])
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const prioritizedWaveImportPreviewMarkupWithoutStorageClass=')))
    return page


@pytest.mark.parametrize('pipeline',[False,True])
@pytest.mark.parametrize('key',['Salvar','Fechar/<private>'])
def test_import_preview_filter_examples_are_literal_and_locale_switch_keeps_open_details(import_preview,pipeline,key):
    page=import_preview
    target_id='import-pipeline-wave-preview' if pipeline else 'priority-import-wave-preview'
    page.evaluate("""({pipeline,key,targetId})=>{
      result.filtered_out_examples[0].key=key;result.express.examples[0].key=key;
      const target=$('#'+targetId);
      for(let node=target;node&&node!==document.body;node=node.parentElement){node.classList.remove('hidden');node.style.display='block'}
      window.drawPreview=()=>showCoordinatedImportPreview(target,{current:()=>true},
        pipeline?importPipelinePayload():prioritizedWaveImportPayload(),'Revalidando lista…',
        pipeline?'migrationImportPreview.continuous':'migrationImportPreview.priority');
      window.pendingPreview=drawPreview();
    }""",{'pipeline':pipeline,'key':key,'targetId':target_id})
    page.wait_for_function('calls.length===1')
    page.evaluate('calls[0].resolve(result);pendingPreview')
    target=page.locator('#'+target_id)
    target.locator('details').evaluate('(node)=>node.open=true')
    target.locator('summary').focus()
    for locale,number in [('en','1,234 object(s)'),('pt','1.234 objeto(s)'),('en','1,234 object(s)')]:
        page.evaluate("locale=>setLanguage(locale)",locale)
        assert number in target.inner_text()
        assert target.locator('code').all_inner_texts()==[key,'Fechar',key]
        assert target.locator('code private').count()==0
        assert target.locator('details').evaluate('(node)=>node.open')
        assert target.locator('summary').evaluate('(node)=>node===document.activeElement')
        assert 'DEEP_ARCHIVE' in target.inner_text()
    assert page.evaluate('calls.length')==1
    page.evaluate('window.pendingPreview=drawPreview();void 0')
    page.wait_for_function('calls.length===2')
    page.evaluate("setLanguage('pt')")
    assert target.locator('details').evaluate('(node)=>node.open')
    assert target.locator('code').all_inner_texts()==[key,'Fechar',key]
    page.evaluate("calls[1].reject(Error('Private diagnostic'));pendingPreview")
    page.evaluate("setLanguage('en')")
    assert 'Could not validate again' in target.inner_text()
    assert target.locator('details').evaluate('(node)=>node.open')
    assert page.evaluate('calls.length')==2


@pytest.fixture
def source_prefix_editor(shell):
    page=shell
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);window.notices=[];window.calls=[];
      window.say=message=>notices.push(message);window.sourceMutationInFlight=false;
      $('#source-modal').classList.remove('hidden');$('#prefix-add').disabled=false;
      $('#source-form').addEventListener('submit',event=>{event.preventDefault();calls.push('unexpected-submit')});
    }""")
    page.add_script_tag(content=(STATIC/'button-tooltips.js').read_text())
    html=(STATIC/'index.html').read_text()
    start=html.index('let sourcePrefixesDraft=[];')
    page.add_script_tag(content=html[start:html.index('let editingSourceProjectMoveEligible=',start)])
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith("$('#prefix-input').addEventListener('keydown'")))
    page.evaluate('setSourcePrefixes([])')
    return page


def test_source_prefix_labels_popups_and_values_stay_literal(source_prefix_editor):
    page=source_prefix_editor
    page.evaluate("setLanguage('en')")
    assert page.locator('#prefix-list').inner_text()=='No prefixes added: the scope will include the entire bucket.'
    page.evaluate("setSourcePrefixes(['Salvar','Fechar/<private>'])")
    assert page.locator('#prefix-list code').all_inner_texts()==['Salvar','Fechar/<private>']
    page.locator('#prefix-list code').first.focus()
    assert page.locator('#raijin-context-tooltip').inner_text()=='Salvar'
    button=page.locator('#prefix-list .prefix-remove').first
    button.focus()
    assert page.locator('#raijin-button-tooltip').inner_text().startswith('Remove prefix Salvar')
    page.evaluate("setLanguage('pt')")
    assert button.evaluate('(node)=>node===document.activeElement')
    assert button.get_attribute('aria-label')=='Excluir prefixo Salvar'
    assert 'Excluir prefixo Salvar' in page.locator('#raijin-button-tooltip').inner_text()
    assert all(not node.get_attribute('title') for node in page.locator('#prefix-list [title]').all())
    code=page.locator('#prefix-list code').nth(1)
    code.focus()
    assert 'Fechar/<private>' in page.locator('#raijin-context-tooltip').inner_text()
    assert page.locator('#raijin-context-tooltip private').count()==0
    page.evaluate("setLanguage('en')")
    assert page.locator('#prefix-list code').all_inner_texts()==['Salvar','Fechar/<private>']
    assert page.locator('#prefix-list code private').count()==0
    page.locator('#prefix-list .prefix-remove').first.click()
    assert page.evaluate('sourcePrefixesDraft')==['Fechar/<private>']
    assert page.evaluate('calls')==[]


def test_source_prefix_keyboard_addition_updates_only_local_draft(source_prefix_editor):
    page=source_prefix_editor
    page.locator('#prefix-input').fill(' /Customer/private/ ')
    page.locator('#prefix-input').press('Enter')
    assert page.evaluate('sourcePrefixesDraft')==['Customer/private/']
    assert page.locator('#prefix-input').input_value()==''
    assert page.locator('#prefix-input').evaluate('(node)=>node===document.activeElement')
    page.evaluate("setLanguage('en')")
    assert page.locator('#prefix-list code').inner_text()=='Customer/private/'
    assert page.evaluate('calls')==[]


@pytest.mark.parametrize('reason', ['required','duplicate','overlap'])
def test_source_prefix_validation_notices_are_live_and_preserve_input(source_prefix_editor, reason):
    page=source_prefix_editor
    page.evaluate("setSourcePrefixes(['Private/'])")
    value={'required':'','duplicate':'Private/','overlap':'Private/child/'}[reason]
    page.locator('#prefix-input').fill(value)
    page.locator('#prefix-input').press('Enter')
    for locale in ('en','pt'):
        page.evaluate("locale=>setLanguage(locale)",locale)
        expected=page.evaluate("reason=>t('migrationSourcePrefixes.'+reason,{prefix:'Private/child/',overlap:'Private/'})",reason)
        assert page.evaluate('notices.at(-1)()')==expected
    assert page.locator('#prefix-input').input_value()==value
    assert page.locator('#prefix-input').evaluate('(node)=>node===document.activeElement')
    assert page.evaluate('sourcePrefixesDraft')==['Private/']
    assert page.evaluate('calls')==[]


def test_source_prefix_locale_change_does_not_unlock_pending_save(source_prefix_editor):
    page=source_prefix_editor
    html=(STATIC/'index.html').read_text()
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('function setSourceMutationControls(')))
    page.evaluate("setSourcePrefixes(['Private/']);setSourceMutationControls(true)")
    button=page.locator('#prefix-list .prefix-remove')
    page.evaluate("setLanguage('en')")
    assert button.is_disabled()
    page.evaluate('setSourceMutationControls(false)')
    assert button.is_enabled()
    assert page.evaluate('sourcePrefixesDraft')==['Private/']


@pytest.fixture
def source_lifecycle(shell):
    page=shell
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.selectedSource='17';window.editingSource='17';window.raijinSelectedProjectId='10';
      window.sources=[{id:17,name:'Salvar <literal>',can_delete:true,deactivated:false}];
      window.calls=[];window.notices=[];window.reads=[];
      window.say=(message,level)=>notices.push({message,level});
      window.ask=(message,options)=>{
        $('#confirm-modal-message').textContent=message;$('#confirm-modal-submit').textContent=options.confirmLabel;
        $('#confirm-modal').classList.remove('hidden');
        return new Promise(resolve=>window.answerLifecycle=resolve);
      };
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      window.refreshAll=async()=>{reads.push('all')};
      window.selectSource=async()=>{reads.push('selection')};
      $('#name').value='Editor draft';
      $('#source-select').innerHTML='<option value="17">Salvar &lt;literal&gt;</option>';
    }""")
    html=(STATIC/'index.html').read_text()
    for prefix in ('const sourceControlCopy=', 'const waveControlCopy='):
        page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith(prefix)))
    start=html.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=html[start:html.index('function openAwsSecretTemplateModal()',start)])
    start=html.index('async function removeOrDeactivateSource()')
    page.add_script_tag(content=html[start:html.index('let sourceMessageRotationTimer=',start)])
    return page


@pytest.mark.parametrize('state', ['missing','deactivated'])
def test_source_lifecycle_guards_relocalize_without_opening_confirmation(source_lifecycle, state):
    page=source_lifecycle
    page.evaluate("""state=>{
      if(state==='missing')sources=[];else sources[0].deactivated=true;
      return removeOrDeactivateSource();
    }""",state)
    for locale in ('en','pt'):
        page.evaluate("locale=>setLanguage(locale)",locale)
        expected=page.evaluate("state=>state==='missing'?waveControlCopy('sourceRequired'):sourceControlCopy('alreadyDisabled')",state)
        assert page.evaluate('notices[0].message()')==expected
    assert page.evaluate('calls.length')==0
    assert page.evaluate('typeof window.answerLifecycle')=='undefined'


@pytest.mark.parametrize('detail,key', [
    ('The source could not be deleted because it still has protected operational records. Refresh the source and deactivate it if a wave was executed.','protected'),
    ('Source not found','notFound'),
])
def test_source_delete_refusal_details_keep_current_locale(source_lifecycle, detail, key):
    page=source_lifecycle
    page.evaluate('window.operation=removeOrDeactivateSource();void 0')
    page.wait_for_function('!!window.answerLifecycle')
    page.evaluate('answerLifecycle(true)')
    page.wait_for_function('calls.length===1')
    page.evaluate('detail=>calls[0].reject(Error(detail))',detail)
    page.evaluate('operation')
    for locale in ('en','pt'):
        page.evaluate("locale=>setLanguage(locale)",locale)
        expected=page.evaluate("key=>sourceControlCopy('unconfirmed',{details:sourceControlCopy(key)})",key)
        assert page.evaluate('notices[0].message()')==expected
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('deleting', [False,True])
@pytest.mark.parametrize('outcome', ['success','refused','unknown','refresh-failed'])
def test_source_lifecycle_confirmation_and_result_relocalize_without_replay(source_lifecycle, deleting, outcome):
    page=source_lifecycle
    page.evaluate("deleting=>{sources[0].can_delete=deleting;window.operation=removeOrDeactivateSource()}",deleting)
    page.wait_for_function('!!window.answerLifecycle')
    page.evaluate("setLanguage('en')")
    action='delete' if deleting else 'deactivate'
    assert page.locator('#confirm-modal-message').inner_text()==page.evaluate("action=>t('migrationSourceControl.'+action,{name:'Salvar <literal>'})",action)
    assert page.locator('#confirm-modal-submit').inner_text()==page.evaluate("action=>t('migrationSourceControl.'+action+'Action')",action)
    assert page.evaluate('calls.length')==0
    page.evaluate('answerLifecycle(true)')
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].path')==('/api/sources/17' if deleting else '/api/sources/17/deactivate')
    assert page.evaluate('calls[0].options.method')==('DELETE' if deleting else 'POST')
    page.evaluate("setLanguage('pt')")
    if outcome in ('success','refresh-failed'):
        if outcome=='refresh-failed':
            page.evaluate("()=>{refreshAll=async()=>{reads.push('all');throw Error('Private refresh detail')}}")
        page.evaluate('calls[0].resolve({id:17})')
    else:
        detail=('This source has an executed wave and must be deactivated, not deleted' if deleting else
                'A source without an executed wave must be deleted, not deactivated') if outcome=='refused' else 'Private network detail'
        page.evaluate("detail=>calls[0].reject(Error(detail))",detail)
    page.evaluate('operation')
    count=page.evaluate('calls.length')
    reads=page.evaluate('reads')
    for locale in ('en','pt'):
        page.evaluate("locale=>setLanguage(locale)",locale)
        expected=page.evaluate("""({deleting,outcome})=>{
          const copy=(key,values)=>t('migrationSourceControl.'+key,values);
          if(outcome==='success')return copy(deleting?'deleted':'deactivated');
          if(outcome==='refresh-failed')return copy(deleting?'deletedRefreshFailed':'deactivatedRefreshFailed',{details:'Private refresh detail'});
          return copy('unconfirmed',{details:outcome==='refused'?copy(deleting?'requiresDeactivation':'requiresDeletion'):'Private network detail'});
        }""",{'deleting':deleting,'outcome':outcome})
        assert page.evaluate('notices.at(-1).message()')==expected
    assert page.evaluate('calls.length')==count==1
    assert page.evaluate('reads')==reads
    if outcome not in ('success','refresh-failed'):
        assert page.locator('#name').input_value()=='Editor draft'


@pytest.mark.parametrize('change', ['decline','source','project'])
def test_source_lifecycle_does_not_submit_after_context_change(source_lifecycle, change):
    page=source_lifecycle
    page.evaluate('window.operation=removeOrDeactivateSource();void 0')
    page.wait_for_function('!!window.answerLifecycle')
    if change=='source':
        page.evaluate("selectedSource='18'")
    elif change=='project':
        page.evaluate("raijinSelectedProjectId='20'")
    page.evaluate("approved=>answerLifecycle(approved)",change!='decline')
    page.evaluate('operation')
    assert page.evaluate('calls.length')==0
    assert page.evaluate('notices.length')==0


@pytest.fixture
def source_project_selector(shell):
    page=shell
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.editingSource='17';window.raijinSelectedProjectId='10';window.calls=[];window.waitTimers={};
      $('#source-modal').classList.remove('hidden');
      window.RaijinPanelReads={fetchLong:(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}))};
      const timer=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>[120000,300000].includes(ms)
        ?(waitTimers[ms]=fn,timer(()=>{},3600000)):timer(fn,ms,...args);
    }""")
    html=(STATIC/'index.html').read_text()
    start=html.index('let editingSourceProjectMoveEligible=')
    page.add_script_tag(content=html[start:html.index('async function startEditSource()',start)])
    page.evaluate("window.readProjects=populateSourceMigrationProjectSelector({id:17,migration_project_id:10,migration_project_name:'Salvar'});void 0")
    return page


@pytest.mark.parametrize('reason', [
    'A source sem projeto deve ser associada pelo fluxo de adoção',
    'Há discovery ativo ou aguardando na fila',
    'A source já possui waves; a associação ao projeto é somente leitura',
    'A source já possui itens na fila de transferência',
    'A source já possui execução de pipeline',
    'Discovery preservado; ainda não há waves, transfers ou pipeline',
    'Discovery com falha preservado; ainda não há waves, transfers ou pipeline',
    'Ainda não há waves, transfers ou pipeline; a source pode trocar de projeto',
    'Salvar',
])
def test_source_project_reasons_and_literal_names_switch_without_extra_reads(source_project_selector, reason):
    page=source_project_selector
    keys={"A source sem projeto deve ser associada pelo fluxo de adoção":"adoption","Há discovery ativo ou aguardando na fila":"discovery","A source já possui waves; a associação ao projeto é somente leitura":"waves","A source já possui itens na fila de transferência":"queue","A source já possui execução de pipeline":"pipeline","Discovery preservado; ainda não há waves, transfers ou pipeline":"discovered","Discovery com falha preservado; ainda não há waves, transfers ou pipeline":"discoveryFailed","Ainda não há waves, transfers ou pipeline; a source pode trocar de projeto":"eligible"}
    page.evaluate("reason=>calls[0].resolve({source_id:17,migration_project_id:10,eligible:false,reason})",reason)
    page.evaluate('readProjects')
    before=page.evaluate('calls.length')
    for locale in ('en','pt'):
        page.evaluate("locale=>setLanguage(locale)",locale)
        hint=page.locator('#source-migration-project-help')
        expected=page.evaluate("key=>t('migrationSourceProject.reason.'+key)",keys[reason]) if reason in keys else reason
        assert hint.inner_text()==expected
        assert hint.get_attribute('title') is None
        assert hint.get_attribute('data-popup-text') == page.evaluate("t('migrationSourceProject.readonly')")
        assert page.locator('#source-migration-project option').inner_text()=='Salvar'
        if reason=='Salvar':
            assert hint.inner_text()=='Salvar'
    assert page.evaluate('calls.length')==before==1
    assert page.locator('#source-migration-project').is_disabled()


@pytest.mark.parametrize('failure', ['identity','projects','network'])
def test_source_project_selector_failure_is_localized_without_retry(source_project_selector, failure):
    page=source_project_selector
    if failure=='projects':
        page.evaluate("calls[0].resolve({source_id:17,migration_project_id:10,eligible:true,reason:'ok'})")
        page.wait_for_function('calls.length===2')
        page.evaluate('calls[1].resolve({invalid:true})')
    elif failure=='identity':
        page.evaluate("calls[0].resolve({source_id:18,migration_project_id:10,eligible:true,reason:'wrong'})")
    else:
        page.evaluate("calls[0].reject(Error('Private network detail'))")
    page.evaluate('readProjects')
    for locale in ('en','pt'):
        page.evaluate("locale=>setLanguage(locale)",locale)
        expected=page.evaluate("""failure=>t('migrationSourceProject.failed',
          {details:failure==='network'?'Private network detail':t('migrationSourceProject.'+
            (failure==='identity'?'invalidEligibility':'invalidProjects'))})""",failure)
        assert page.locator('#source-migration-project-help').inner_text()==expected
    assert page.evaluate('calls.length')==(2 if failure=='projects' else 1)
    assert page.locator('#source-migration-project').is_disabled()


def test_source_project_selector_retains_selection_and_names_through_loading(source_project_selector):
    page=source_project_selector
    hint=page.locator('#source-migration-project-help')
    page.evaluate('waitTimers[120000]()')
    page.evaluate("setLanguage('en')")
    assert 'longer than usual' in hint.inner_text()
    page.evaluate('waitTimers[300000]()')
    assert 'still pending' in hint.inner_text()
    page.evaluate("calls[0].resolve({source_id:17,migration_project_id:10,eligible:true,reason:'Discovery preservado; ainda não há waves, transfers ou pipeline'})")
    page.wait_for_function('calls.length===2')
    assert hint.inner_text()=='Loading available projects…'
    page.evaluate("setLanguage('pt')")
    assert hint.inner_text()=='Carregando projetos disponíveis…'
    page.evaluate("""calls[1].resolve([{id:10,name:'Salvar',status:'ARCHIVED'},
      {id:20,name:'Fechar (projeto atual)',status:'ACTIVE'},{id:30,name:'Archived',status:'ARCHIVED'}]);readProjects""")
    select=page.locator('#source-migration-project')
    select.select_option('20')
    for locale,label in [('en','Salvar (current project)'),('pt','Salvar (projeto atual)')]:
        page.evaluate("locale=>setLanguage(locale)",locale)
        assert select.input_value()=='20'
        assert select.locator('option[value="10"]').inner_text()==label
        assert select.locator('option[value="20"]').inner_text()=='Fechar (projeto atual)'
        assert select.locator('option[value="20"]').get_attribute('data-project-name')=='Fechar (projeto atual)'
        assert select.locator('option[value="30"]').count()==0
    assert page.evaluate('calls.length')==2
    assert select.is_enabled()
    page.evaluate("editingSource='18';document.dispatchEvent(new Event('raijin:source-changed'))")
    before=select.inner_text()
    page.evaluate("setLanguage('en')")
    assert select.inner_text()==before


@pytest.fixture
def source_save(shell):
    page=shell
    page.evaluate("""()=>{
      window.$=selector=>document.querySelector(selector);
      window.sourceMutationInFlight=false;window.sourceEditorLoad=null;window.editingSource='';
      window.sourceCreationProjectId='2';window.sourceCreationProjectName='Customer project';
      window.editingSourceProjectId='2';window.editingSourceProjectMoveEligible=false;
      window.sourcePrefixesDraft=['Customer/private/'];window.selectedSource='';window.calls=[];window.notices=[];
      window.say=(message,level)=>notices.push({message,level});
      window.openModal=id=>$(id).classList.remove('hidden');
      window.closeModal=id=>$(id).classList.add('hidden');
      window.closeSourceModal=()=>closeModal('#source-modal');
      window.setSourcePrefixes=()=>{};
      for(const name of ['loadSources','selectSource','loadSummary','loadEvents','loadHealth','loadDiscoveryQueue'])
        window[name]=async()=>{};
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}));
      $('#source-migration-project').innerHTML='<option value="2">Customer project</option>';
      $('#aws-connection').innerHTML='<option value="4">Customer connection</option>';
      $('#dest').innerHTML='<option value="private-target">private-target</option>';
      $('#name').value='Fechar <literal>';$('#bucket').value='private-bucket';$('#region').value='us-east-1';
      $('#source-modal').classList.remove('hidden');
      $('#source-auto-discovery').checked=false;
    }""")
    html=(STATIC/'index.html').read_text()
    for prefix in ('function setSourceMutationControls(', 'async function runSourceMutation(',
                   "$('#source-form').addEventListener('submit'"):
        page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith(prefix)))
    return page


def test_source_move_uses_literal_project_name_without_stripping_customer_suffix(source_save):
    page=source_save
    page.evaluate("""()=>{
      editingSource='17';editingSourceProjectId='10';editingSourceProjectMoveEligible=true;
      $('#source-migration-project').innerHTML='<option value="20" data-project-name="Fechar (projeto atual)">Display label</option>';
      window.movedNames=[];window.sayProjectMoveComplete=(id,name)=>movedNames.push({id,name});
      $('#source-form').dispatchEvent(new Event('submit',{bubbles:true,cancelable:true}));
    }""")
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].path')=='/api/sources/17/move-project'
    page.evaluate('calls[0].resolve({source_id:17,moved:true,migration_project_id:20})')
    page.wait_for_function('movedNames.length===1')
    assert page.evaluate('movedNames')==[{'id':20,'name':'Fechar (projeto atual)'}]
    page.evaluate("setLanguage('en')")
    assert page.evaluate('calls.length')==1


@pytest.mark.parametrize('detail,key', [
    ('Select an AWS connection before creating a source','connectionRequired'),
    ('Select an active migration project before creating a source','projectRequired'),
    ('Create and select the migration project before creating its source','createProjectFirst'),
    ('Choose a destination bucket from the OCI cache; refresh it in Settings first','bucketRequired'),
])
def test_source_creation_backend_validation_uses_current_locale(source_save, detail, key):
    page=source_save
    page.evaluate("$('#source-form').dispatchEvent(new Event('submit',{bubbles:true,cancelable:true}))")
    page.wait_for_function('calls.length===1')
    page.evaluate("detail=>calls[0].reject(Error(detail))",detail)
    page.wait_for_function('notices.length===1')
    for locale in ('en','pt'):
        page.evaluate("locale=>setLanguage(locale)",locale)
        assert page.evaluate('notices[0].message()')==page.evaluate("key=>t('migrationSourceEditor.'+key)",key)
    assert page.evaluate('calls.length')==1
    assert page.locator('#name').input_value()=='Fechar <literal>'


@pytest.mark.parametrize('outcome', ['saved','edit','missing-region','failed-region','unknown-region',
                                    'queued','auto-error','duplicate','unknown','missing-project','wrong-project'])
def test_source_save_feedback_relocalizes_without_replaying_write(source_save, outcome):
    page=source_save
    page.evaluate("""outcome=>{
      if(outcome==='edit'){editingSource='17';sourceCreationProjectId=''}
      if(outcome==='missing-project')sourceCreationProjectId='';
      $('#source-auto-discovery').checked=['queued','auto-error'].includes(outcome);
      $('#source-form').dispatchEvent(new Event('submit',{bubbles:true,cancelable:true}));
    }""",outcome)
    if outcome!='missing-project':
        page.wait_for_function('calls.length===1')
        page.evaluate("setLanguage('en')")
        assert ('Saving changes' if outcome=='edit' else 'Registering the source') in page.locator('#source-mutation-message').inner_text()
        assert page.locator('#name').is_disabled()
        assert page.evaluate('calls.length')==1
        if outcome in ('duplicate','unknown'):
            page.evaluate("message=>calls[0].reject(Error(message))",
                          'Source name already exists' if outcome=='duplicate' else 'Private backend detail')
        else:
            region={'missing-region':'MISSING_REGION_PROFILE','failed-region':'REGION_VALIDATION_FAILED',
                    'unknown-region':'UNKNOWN'}
            page.evaluate("response=>calls[0].resolve(response)",
                          {'id':17,'migration_project_id':3 if outcome=='wrong-project' else 2,
                           'aws_region_configuration':region.get(outcome,'READY')})
        if outcome in ('queued','auto-error'):
            page.wait_for_function('calls.length===2')
            page.evaluate("calls[1].resolve({job_id:12345})" if outcome=='queued' else
                          "calls[1].reject(Error('Private discovery detail'))")
    page.wait_for_function('notices.length===1')
    expected={
        'saved':('Source saved.','Origem salva.'),
        'edit':('Source saved.','Origem salva.'),
        'missing-region':('not configured on the AWS connection','não cadastrada na conexão AWS'),
        'failed-region':('Could not validate bucket access','Não foi possível validar o acesso'),
        'unknown-region':('Could not determine','Não foi possível determinar'),
        'queued':('job #12345','job #12345'),
        'auto-error':('automatic discovery could not start','não foi possível iniciar o discovery'),
        'duplicate':('A source with this name','Já existe uma source'),
        'unknown':('Private backend detail','Private backend detail'),
        'missing-project':('No project is selected','O projeto do cadastro não está definido'),
        'wrong-project':('returned project does not match','projeto retornado não confere'),
    }
    count=page.evaluate('calls.length')
    for locale,index in [('en',0),('pt',1),('en',0)]:
        page.evaluate("locale=>setLanguage(locale)",locale)
        assert expected[outcome][index] in page.evaluate('notices[0].message()')
    assert page.evaluate('calls.length')==count
    if outcome!='missing-project':
        assert page.evaluate("JSON.parse(calls[0].options.body).name")=='Fechar <literal>'
    if outcome in ('duplicate','unknown','wrong-project','missing-project'):
        assert page.locator('#name').input_value()=='Fechar <literal>'
