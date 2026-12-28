"""Source project selection rejects stale and incompatible eligibility."""
import json
import os
from pathlib import Path
import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium UI tests')


def bucket_script(shell):
    return shell[shell.index('async function loadOciBuckets('):shell.index('function ociIamRow(')]


def test_oci_validation_confirmation_stays_localized_and_bound_to_the_source():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
              for locale in ('en-US','pt-BR')}
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<p id="confirm-modal-message"></p><button id="confirm-modal-submit"></button>')
        page.evaluate(r"""catalogs=>{
          window.locale='pt-BR';window.selectedSource='1';window.raijinSelectedProjectId='2';
          window.fmt=String;window.messages=[];window.calls=[];
          window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
          window.$=selector=>document.querySelector(selector);
          window.ask=(message,{confirmLabel})=>new Promise(resolve=>{
            $('#confirm-modal-message').textContent=message;
            $('#confirm-modal-submit').textContent=confirmLabel;
            window.answer=resolve;
          });
          window.say=message=>messages.push(message);
          window.api=async(path,options)=>{
            calls.push({path,method:options.method});
            return {source_id:3,status:'VALID',expected:5,adopted:2};
          };
          window.loadSources=window.loadSummary=window.loadEvents=async()=>{};
        }""",catalogs)
        start=shell.index('async function confirmLocalizedAction(')
        page.add_script_tag(content=shell[start:shell.index('\n}',start)+2])
        page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('const sourceControlCopy=')))
        start=shell.index('function validationCount(')
        page.add_script_tag(content=shell[start:shell.index('const loadSummaryWithCompletion=',start)])
        page.evaluate('window.active=validateDestination();undefined')
        assert 'não acessa a AWS' in page.locator('#confirm-modal-message').inner_text()
        page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'does not access AWS' in page.locator('#confirm-modal-message').inner_text()
        page.evaluate("selectedSource='3';answer(true);active")
        assert page.evaluate('calls.length')==0
        page.evaluate('window.active=validateDestination();undefined')
        page.evaluate('answer(true);active')
        assert page.evaluate('calls')==[{'path':'/api/sources/3/validate-destination','method':'POST'}]
        assert 'including 2 preexisting object(s)' in page.evaluate('messages.at(-1)()')
        page.evaluate("locale='pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'incluindo 2' in page.evaluate('messages.at(-1)()')
        assert page.evaluate('calls.length')==1
        browser.close()


def test_project_selector_waits_and_ignores_stale_source():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    code = shell[shell.index('let editingSourceProjectMoveEligible='):shell.index('async function startEditSource()')]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('''<div id="source-modal"><div id="source-migration-project-field" class="hidden">
          <select id="source-migration-project"></select><span id="source-migration-project-help"></span></div>
          <button id="source-submit"></button></div>''')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.editingSource=1;
          window.escape=v=>{const n=document.createElement('span');n.textContent=String(v??'');return n.innerHTML};
          window.calls=[];window.RaijinPanelReads={fetchLong:(path,opts)=>new Promise((resolve,reject)=>calls.push({path,opts,resolve,reject}))};
        }''')
        page.add_script_tag(content=code)
        page.evaluate("void populateSourceMigrationProjectSelector({id:1,migration_project_id:10,migration_project_name:'Um'})")
        assert page.locator('#source-migration-project').is_disabled()
        assert page.evaluate('editingSourceProjectMoveEligible') is False
        page.evaluate("editingSource=2;void populateSourceMigrationProjectSelector({id:2,migration_project_id:20,migration_project_name:'Dois'})")
        assert page.evaluate('calls[0].opts.signal.aborted') is True
        page.evaluate("calls[0].resolve({source_id:1,migration_project_id:10,eligible:true,reason:'ok'})")
        assert page.locator('#source-migration-project').input_value() == '20'
        assert page.evaluate('editingSourceProjectMoveEligible') is False
        page.evaluate("calls[1].resolve({source_id:2,migration_project_id:20,eligible:false,reason:'waves existentes'})")
        assert page.locator('#source-migration-project-help').inner_text() == 'waves existentes'
        assert page.evaluate('calls.length') == 2  # No project catalogue for an ineligible source.
        page.evaluate("void populateSourceMigrationProjectSelector({id:2,migration_project_id:20,migration_project_name:'Dois'})")
        page.evaluate("calls[2].resolve({source_id:2,migration_project_id:20,eligible:true,reason:'permitido'})")
        page.wait_for_function('calls.length === 4')
        page.evaluate("calls[3].resolve([{id:20,name:'Dois'},{id:30,name:'Três'}])")
        assert page.locator('#source-migration-project').is_enabled()
        assert page.locator('#source-migration-project').input_value() == '20'
        assert page.locator('#source-migration-project-help').inner_text() == 'permitido'
        page.evaluate("void populateSourceMigrationProjectSelector({id:2,migration_project_id:20,migration_project_name:'Dois'})")
        page.evaluate("calls[4].resolve({source_id:1,migration_project_id:20,eligible:true,reason:'errado'})")
        assert 'incompatível' in page.locator('#source-migration-project-help').inner_text()
        assert page.locator('#source-migration-project').is_disabled()
        assert page.evaluate('editingSourceProjectMoveEligible') is False
        browser.close()


def test_source_editor_opens_immediately_and_cancels_old_context():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    code=shell[shell.index('async function startEditSource()'):shell.index('async function removeOrDeactivateSource()')]
    modal=shell[shell.index('  <div id="source-modal"'):shell.index('  <div id="source-mutation-modal"')]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content(modal)
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.selectedSource='1';window.editingSource='';window.raijinConsoleRole='ADMIN';
          window.sourceEditorLoad=null;window.sourceProjectReadController=null;window.editingSourceProjectMoveEligible=false;window.editingSourceProjectId='';
          window.sources=[{id:1,name:'source-one',s3_bucket:'bucket',destination_bucket:'dest',aws_connection_id:4,migration_project_id:2,migration_project_name:'Project'}];
          window.pending=[];window.loadOciBuckets=opts=>new Promise(resolve=>pending.push({opts,resolve}));
          window.loadAwsConnections=opts=>new Promise(resolve=>pending.push({opts,resolve}));
          window.setSourcePrefixes=()=>{};window.sourcePrefixList=()=>[];
          window.resetCount=0;$('#source-form').addEventListener('reset',()=>resetCount++);
          window.setSourceEditConfigurationLocked=locked=>{document.querySelector('#name').disabled=locked};
          window.renderAwsConnectionOptions=()=>$('#aws-connection').innerHTML='<option value="4">AWS</option>';
          window.applyAwsConnectionRegion=()=>{};window.populateSourceMigrationProjectSelector=async()=>{window.eligibilityStarted=true};
          window.openModal=s=>$(s).classList.remove('hidden');
          window.closeSourceModal=()=>{sourceEditorLoad?.controller.abort();sourceEditorLoad=null;$('#source-modal').classList.add('hidden')};
          window.say=()=>{};
          const timer=window.setTimeout;window.waitTimers={};
          window.setTimeout=(fn,ms,...args)=>[120000,300000].includes(ms)?(waitTimers[ms]=fn,ms):timer(fn,ms,...args);
        }''')
        page.add_script_tag(content=code)
        page.evaluate('void startEditSource()')
        assert 'hidden' not in page.locator('#source-modal').get_attribute('class')
        assert page.locator('#source-submit').is_disabled() and page.locator('#name').is_disabled()
        assert page.locator('#name').input_value() == 'source-one'
        assert page.locator('#bucket').input_value() == 'bucket'
        assert page.locator('#dest').input_value() == 'dest'
        assert page.evaluate('resetCount') == 0
        assert 'Carregando configurações' in page.locator('#source-project-context').inner_text()
        page.evaluate('waitTimers[120000]()')
        assert 'demorando' in page.locator('#source-project-context').inner_text()
        page.evaluate('waitTimers[300000]()')
        assert 'continuam pendentes' in page.locator('#source-project-context').inner_text()
        catalog=json.loads(Path('app/static/locales/en-US.json').read_text())
        page.evaluate(r"""catalog=>{
          window.t=(key,values={})=>(catalog[key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
          document.dispatchEvent(new Event('raijin:language-changed'));
        }""",catalog)
        assert 'Settings are still pending' in page.locator('#source-project-context').inner_text()
        assert page.evaluate('pending.length')==2
        page.evaluate("delete window.t;document.dispatchEvent(new Event('raijin:language-changed'))")
        assert page.evaluate('!pending[0].opts.signal.aborted && !pending[1].opts.signal.aborted')
        page.evaluate('pending[0].resolve(true);pending[1].resolve(true)')
        page.wait_for_function('window.eligibilityStarted===true')
        assert page.locator('#name').input_value() == 'source-one'
        assert page.locator('#source-submit').is_enabled()
        page.evaluate("void startEditSource();selectedSource='2';document.dispatchEvent(new Event('raijin:source-changed'))")
        assert page.evaluate('pending[2].opts.signal.aborted && pending[3].opts.signal.aborted') is True
        page.evaluate('pending[2].resolve(true);pending[3].resolve(true)')
        assert 'hidden' in page.locator('#source-modal').get_attribute('class')
        page.evaluate("selectedSource='1';window.eligibilityStarted=false;void startEditSource();pending[4].resolve(false);pending[5].resolve(true)")
        page.wait_for_function("document.querySelector('#source-project-context').textContent.includes('Não foi possível')")
        assert page.locator('#source-submit').is_disabled()
        assert page.evaluate('window.eligibilityStarted') is False
        browser.close()


def test_real_configuration_loaders_discard_response_after_abort():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    oci=bucket_script(shell)
    aws=shell[shell.index('async function loadAwsConnections('):shell.index('function awsConnectionConfigurationNotice(')]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<datalist id="oci-bucket-options"></datalist><span id="oci-bucket-cache-status"></span><div id="aws-connections"></div>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.ociBuckets=[{name:'existing'}];window.awsConnections=[{id:7}];
          window.calls=[];window.api=(path,opts)=>new Promise(resolve=>calls.push({path,opts,resolve}));
          window.escape=String;window.fmt=String;window.raijinLocale=()=> 'pt-BR';window.say=()=>{};
          window.renderAwsConnectionOptions=()=>{};window.renderAwsSecrets=()=>{};window.consoleRoleDenied=()=>false;
          window.control=new AbortController();
        }''')
        page.add_script_tag(content=oci+'\n'+aws)
        page.evaluate('() => {window.results=Promise.all([loadOciBuckets({signal:control.signal,silent:true}),loadAwsConnections({signal:control.signal,silent:true})])}')
        assert page.evaluate('calls.every(call=>call.opts.readTimeoutMs===0)')
        page.evaluate("control.abort();calls[0].resolve({buckets:[{name:'stale'}]});calls[1].resolve([{id:8}])")
        assert page.evaluate('results') == [False,False]
        assert page.evaluate('ociBuckets[0].name') == 'existing'
        assert page.evaluate('awsConnections[0].id') == 7
        browser.close()


def test_source_catalogues_share_the_per_tab_read_limit():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    oci=bucket_script(shell)
    aws=shell[shell.index('async function loadAwsConnections('):shell.index('function awsConnectionConfigurationNotice(')]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<datalist id="oci-bucket-options"></datalist><span id="oci-bucket-cache-status"></span><div id="aws-connections"></div>')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.ociBuckets=[];window.awsConnections=[];window.calls=[];
          window.api=(path,opts)=>new Promise(resolve=>calls.push({path,opts,resolve}));
          window.escape=String;window.fmt=String;window.raijinLocale=()=> 'pt-BR';window.say=()=>{};
          window.renderAwsConnectionOptions=()=>{};window.renderAwsSecrets=()=>{};window.consoleRoleDenied=()=>false;
          window.controls=[new AbortController(),new AbortController(),new AbortController()];
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text());page.add_script_tag(content=oci+'\n'+aws)
        page.evaluate('''()=>{window.first=RaijinPanelReads.fetchLong('/hold/1',{signal:controls[0].signal});
          window.second=RaijinPanelReads.fetchLong('/hold/2',{signal:controls[1].signal});
          window.catalogs=Promise.all([loadOciBuckets({signal:controls[2].signal,silent:true}),loadAwsConnections({signal:controls[2].signal,silent:true})])}''')
        page.wait_for_function('calls.length===2')
        assert page.evaluate('calls.map(call=>call.path)')==['/hold/1','/hold/2']
        page.evaluate("calls[0].resolve({ok:true})")
        page.wait_for_function('calls.length===3')
        assert page.evaluate('calls[2].path')=='/api/oci/buckets'
        page.evaluate('''()=>{controls[2].abort();calls[1].resolve({ok:true});calls[2].resolve({buckets:[]})}''')
        assert page.evaluate('catalogs')==[False,False]
        assert page.evaluate('calls.length')==3
        browser.close()


def test_manual_configuration_loaders_accept_late_response_without_client_deadline():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    oci=bucket_script(shell)
    aws=shell[shell.index('async function loadAwsConnections('):shell.index('function awsConnectionConfigurationNotice(')]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<datalist id="oci-bucket-options"></datalist><span id="oci-bucket-cache-status"></span><div id="aws-connections"></div>')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.ociBuckets=[];window.awsConnections=[];
          window.calls=[];window.api=(path,opts)=>new Promise(resolve=>calls.push({path,opts,resolve}));
          window.escape=String;window.fmt=String;window.raijinLocale=()=> 'pt-BR';window.say=()=>{};
          window.renderAwsConnectionOptions=()=>{};window.renderAwsSecrets=()=>{};window.consoleRoleDenied=()=>false;
        }''')
        page.add_script_tag(content=oci+'\n'+aws)
        page.evaluate('''()=>{window.results=Promise.all([loadOciBuckets(),loadAwsConnections()])}''')
        assert page.evaluate('calls.every(call=>call.opts.readTimeoutMs===0)')
        page.evaluate('''()=>{calls[0].resolve({buckets:[{name:'novo'}]});calls[1].resolve([])}''')
        assert page.evaluate('results')==[True,True]
        assert page.evaluate('ociBuckets[0].name')=='novo'
        browser.close()


def test_manual_catalog_progress_disappears_only_after_response():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    oci=bucket_script(shell)
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<datalist id="oci-bucket-options"></datalist><span id="oci-bucket-cache-status">anterior</span>')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.ociBuckets=[];window.calls=[];window.timers=new Map();let next=10000;
          const realSet=window.setTimeout,realClear=window.clearTimeout;
          window.setTimeout=(fn,ms,...args)=>ms>=120000?(timers.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
          window.clearTimeout=id=>timers.delete(id)||realClear(id);
          window.api=(path,opts)=>new Promise(resolve=>calls.push({path,opts,resolve}));
          window.escape=String;window.raijinLocale=()=> 'pt-BR';window.say=()=>{};window.consoleRoleDenied=()=>false;
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=oci)
        page.evaluate('''()=>{window.result=loadOciBuckets()}''')
        assert page.locator('[data-panel-read-progress]').count()==0
        page.evaluate('''()=>{const [id,item]=[...timers.entries()].find(([,value])=>value.ms===120000);timers.delete(id);item.fn()}''')
        assert page.locator('[data-panel-read-progress]').count()==1
        assert page.locator('#oci-bucket-cache-status').inner_text()=='anterior'
        page.evaluate('''()=>calls[0].resolve({buckets:[{name:'novo'}]})''')
        assert page.evaluate('result') is True
        assert page.locator('[data-panel-read-progress]').count()==0
        assert page.evaluate('timers.size')==0
        browser.close()


def test_manual_oci_catalog_retries_transient_failure_without_repeated_toasts():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    oci=bucket_script(shell)
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="view-settings"></div><div id="settings-topic-modal" class="modal"><section id="settings-oci"><datalist id="oci-bucket-options"></datalist><span id="oci-bucket-cache-status">anterior</span></section></div>')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.ociBuckets=[{name:'anterior'}];window.attempts=0;window.toasts=0;
          window.timers=new Map();let next=10000;const realSet=window.setTimeout,realClear=window.clearTimeout;
          window.setTimeout=(fn,ms,...args)=>ms>=4000?(timers.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
          window.clearTimeout=id=>timers.delete(id)||realClear(id);Math.random=()=>0;
          window.api=async()=>{attempts++;if(attempts===1)throw Object.assign(Error('temporário'),{status:503});return {buckets:[{name:'novo'}]}};
          window.escape=String;window.raijinLocale=()=> 'pt-BR';window.say=()=>toasts++;window.consoleRoleDenied=()=>false;
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=oci)
        assert page.evaluate('loadOciBuckets()') is False
        assert page.evaluate('ociBuckets[0].name')=='anterior'
        assert page.evaluate('toasts')==1
        page.evaluate('''()=>{const [id,item]=[...timers.entries()].find(([,value])=>value.ms>=4000&&value.ms<=5000);timers.delete(id);item.fn()}''')
        page.wait_for_function("ociBuckets[0].name==='novo'")
        assert page.evaluate('attempts')==2
        assert page.evaluate('toasts')==1
        browser.close()


def test_aws_catalog_retries_while_settings_modal_is_open():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    aws=shell[shell.index('async function loadAwsConnections('):shell.index('function awsConnectionConfigurationNotice(')]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="view-settings"></div><div id="settings-topic-modal" class="modal"><section id="settings-aws"><div id="aws-connections"></div></section></div>')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.awsConnections=[];window.attempts=0;window.timers=new Map();let next=10000;
          const realSet=window.setTimeout,realClear=window.clearTimeout;
          window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
          window.clearTimeout=id=>timers.delete(id)||realClear(id);Math.random=()=>0;Date.now=()=>100000;
          window.api=async()=>{attempts++;if(attempts===1)throw Object.assign(Error('temporário'),{status:503});return []};
          window.renderAwsConnectionOptions=()=>{};window.renderAwsSecrets=()=>{};window.say=()=>{};window.consoleRoleDenied=()=>false;
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text());page.add_script_tag(content=aws)
        assert page.evaluate('loadAwsConnections()') is False
        page.evaluate('''()=>{const [id,item]=[...timers.entries()].find(([,value])=>value.ms===5000);timers.delete(id);item.fn()}''')
        page.wait_for_function('attempts===2')
        browser.close()


def test_oci_catalogue_retry_does_not_run_after_settings_modal_closes():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    oci=bucket_script(shell)
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="view-settings"></div><div id="settings-topic-modal" class="modal"><section><datalist id="oci-bucket-options"></datalist><span id="oci-bucket-cache-status"></span></section></div>')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.ociBuckets=[];window.attempts=0;window.timers=new Map();let next=10000;
          const realSet=window.setTimeout,realClear=window.clearTimeout;
          window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
          window.clearTimeout=id=>timers.delete(id)||realClear(id);Math.random=()=>0;Date.now=()=>100000;
          window.api=async()=>{attempts++;if(attempts===1)throw Object.assign(Error('temporário'),{status:503});return {buckets:[{name:'novo'}]}};
          window.escape=String;window.raijinLocale=()=> 'pt-BR';window.say=()=>{};window.consoleRoleDenied=()=>false;
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text());page.add_script_tag(content=oci)
        assert page.evaluate('loadOciBuckets()') is False
        page.evaluate('''()=>{document.querySelector('#settings-topic-modal').classList.add('hidden');
          const [id,item]=[...timers.entries()].find(([,value])=>value.ms===5000);timers.delete(id);item.fn()}''')
        assert page.evaluate('attempts')==1
        page.evaluate("document.querySelector('#settings-topic-modal').classList.remove('hidden')")
        assert page.evaluate('loadOciBuckets()') is True
        assert page.evaluate('attempts')==2
        browser.close()


def test_manual_catalogue_render_error_is_not_retried_as_network_failure():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    oci=bucket_script(shell)
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="view-settings" class="active"><datalist id="oci-bucket-options"></datalist><span id="oci-bucket-cache-status"></span></div>')
        page.evaluate('''()=>{
          window.$=s=>document.querySelector(s);window.ociBuckets=[{name:'anterior'}];window.timers=new Map();let next=10000;
          const realSet=window.setTimeout,realClear=window.clearTimeout;
          window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
          window.clearTimeout=id=>timers.delete(id)||realClear(id);window.api=async()=>({buckets:{invalid:true}});
          window.escape=String;window.raijinLocale=()=> 'pt-BR';window.say=()=>{};window.consoleRoleDenied=()=>false;
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text());page.add_script_tag(content=oci)
        assert page.evaluate('loadOciBuckets()') is False
        assert page.evaluate('timers.size')==0
        assert page.evaluate('ociBuckets[0].name')=='anterior'
        browser.close()


def install_secret_reads(page, shell):
    from console_freshness_browser import install_freshness
    install_freshness(page)
    start=shell.index('async function confirmLocalizedAction(')
    page.add_script_tag(content=shell[start:shell.index('\n}', start)+2])
    page.add_script_tag(content="const awsSecretText=(key,values)=>t('awsSecret.'+key,values);\n"+
                        shell[shell.index('let awsSecretsLoaded='):shell.index('function renderAwsConnectionOptions(')])


def test_secret_catalog_refresh_discards_inflight_old_data_and_preserves_new():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="view-settings" class="active"><span id="aws-secret-cache-status"></span></div>')
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.awsSecrets=[];window.awsConnections=[];
          window.calls=[];window.api=(path,options={})=>{calls.push({path,options});
            if(options.method==='POST')return Promise.resolve({compatible:1});
            return new Promise(resolve=>calls.at(-1).resolve=resolve)};
          window.renderAwsSecrets=()=>{};window.say=()=>{};window.ask=async()=>true;window.consoleRoleDenied=()=>false;}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        install_secret_reads(page, shell)
        page.evaluate('()=>{window.oldRead=loadAwsSecrets()}')
        page.wait_for_function('calls.length===1')
        page.evaluate('()=>{window.refresh=refreshAwsSecrets()}')
        page.wait_for_function('calls.length===3')
        assert page.evaluate('calls[0].options.signal.aborted')
        assert page.evaluate("calls[2].options.managedRead") is True
        page.evaluate('''()=>{calls[2].resolve({secrets:[{ocid:'new',valid:true}],refreshed_at:'2026-12-17T00:00:00Z'});
          calls[0].resolve({secrets:[{ocid:'old',valid:true}],refreshed_at:'2026-12-16T00:00:00Z'})}''')
        page.evaluate('Promise.all([oldRead,refresh])')
        assert page.evaluate('awsSecrets.map(item=>item.ocid)')==['new']
        assert page.evaluate("calls.filter(item=>item.options.method==='POST').length")==1
        browser.close()


def test_invalid_secret_catalog_does_not_erase_known_data():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="view-settings" class="active"><span id="aws-secret-cache-status"></span></div>')
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.awsSecrets=[{ocid:'old',valid:true}];window.awsConnections=[];
          window.api=async()=>({});window.renderAwsSecrets=()=>{};window.say=()=>{};window.consoleRoleDenied=()=>false;}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        install_secret_reads(page, shell)
        page.evaluate('awsSecretsLoaded=true')
        assert page.evaluate('loadAwsSecrets()') is False
        assert page.evaluate('awsSecrets[0].ocid')=='old'
        assert 'dados anteriores preservados' in page.locator('#aws-secret-cache-status').inner_text()
        browser.close()


def test_new_source_form_opens_before_catalogues_and_cancels_on_project_change():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    code=shell[shell.index('async function openNewSourceModal()'):shell.index('function closeAwsConnectionConfigurationModal()')]
    listener=next(line for line in shell.splitlines() if line.startswith("document.addEventListener('raijin:project-changed',event=>{const target=String(event.detail?.projectId"))
    modal=shell[shell.index('  <div id="source-modal"'):shell.index('  <div id="source-mutation-modal"')]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page();page.set_content(modal)
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.projectId='2';window.raijinConsoleRole='ADMIN';
          window.sourceEditorLoad=null;window.sourceProjectReadController=null;window.editingSource='';
          window.selectedSourceCreationProject=()=>({id:projectId,name:'Projeto'});window.pending=[];
          window.loadOciBuckets=opts=>new Promise(resolve=>pending.push({opts,resolve}));
          window.loadAwsConnections=opts=>new Promise(resolve=>pending.push({opts,resolve}));
          window.setSourcePrefixes=()=>{};window.setSourceEditConfigurationLocked=locked=>$('#name').disabled=locked;
          window.syncSourceIdentityCopy=()=>{};window.renderAwsConnectionOptions=()=>{};window.applyAwsConnectionRegion=()=>{};
          window.openModal=s=>$(s).classList.remove('hidden');
          window.closeSourceModal=()=>{sourceEditorLoad?.controller.abort();sourceEditorLoad=null;$('#source-modal').classList.add('hidden')};window.say=()=>{};
          const timer=window.setTimeout;window.waitTimers={};
          window.setTimeout=(fn,ms,...args)=>[120000,300000].includes(ms)?(waitTimers[ms]=fn,ms):timer(fn,ms,...args);
        }''')
        page.add_script_tag(content=code+'\n'+listener)
        page.evaluate('void openNewSourceModal()')
        assert 'hidden' not in page.locator('#source-modal').get_attribute('class')
        assert page.locator('#source-submit').is_disabled() and page.locator('#name').is_disabled()
        assert 'carregando configurações' in page.locator('#source-project-context').inner_text()
        page.evaluate('waitTimers[120000]()')
        assert 'demorando' in page.locator('#source-project-context').inner_text()
        page.evaluate('waitTimers[300000]()')
        assert 'continuam pendentes' in page.locator('#source-project-context').inner_text()
        assert page.evaluate('!pending[0].opts.signal.aborted && !pending[1].opts.signal.aborted')
        page.evaluate('pending[0].resolve(true);pending[1].resolve(true)')
        page.wait_for_function("!document.querySelector('#source-submit').disabled")
        assert page.locator('#source-project-context').inner_text()=='Projeto ativo: Projeto'
        page.evaluate("document.dispatchEvent(new CustomEvent('raijin:project-changed',{detail:{projectId:'3'}}))")
        assert 'hidden' in page.locator('#source-modal').get_attribute('class')
        page.evaluate("void openNewSourceModal();projectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed',{detail:{projectId:'3'}}))")
        assert page.evaluate('pending[2].opts.signal.aborted && pending[3].opts.signal.aborted')
        page.evaluate('pending[2].resolve(true);pending[3].resolve(true)')
        assert 'hidden' in page.locator('#source-modal').get_attribute('class')
        page.evaluate('void openNewSourceModal();pending[4].resolve(false);pending[5].resolve(true)')
        page.wait_for_function("document.querySelector('#source-project-context').textContent.includes('Não foi possível')")
        assert page.locator('#source-submit').is_disabled() and page.locator('#name').is_disabled()
        browser.close()
