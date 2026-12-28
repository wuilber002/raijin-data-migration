"""Real browser coverage for independent reads and publication routing."""

import os
from pathlib import Path

import pytest

from console_freshness_browser import install_freshness

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests")


@pytest.fixture
def page():
    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('''<div class="banner-clocks"></div><div id="source-modal" class="hidden"></div>
          <div id="view-queue" class="view active"><section><div id="test-panel">Initial</div></section></div>''')
        install_freshness(page)
        page.add_script_tag(content=Path('app/static/status-led.js').read_text())
        page.evaluate("""() => {
          window.$=s=>document.querySelector(s);window.selectedSource='64';window.raijinSelectedProjectId='2';
          window.raijinLocale=()=> 'pt-BR';window.apiReadCache=new Map();window.calls=[];window.sourceCatalogRead=null;window.sourceCatalogHintPending=false;
          window.say=()=>{throw Error('Unexpected toast')};
        }""")
        yield page
        browser.close()


def script(page, name):
    page.add_script_tag(content=Path("app/static", name).read_text())


@pytest.mark.parametrize('replace_cache', [False, True])
@pytest.mark.parametrize('family,path,loader,context', [
    ('operations', '/api/operations', 'raijinRefreshOperationsPanel', {'view':'queue','projectId':2}),
    ('observability', '/api/observability', 'raijinRefreshObservabilityPanel', {'view':'queue','projectId':2}),
    ('transfer-queue', '/api/transfer-queue', 'loadTransferQueuePanel', {'view':'queue','projectId':2}),
    ('source-summary', '/api/sources/64/summary', 'loadSummary', {'view':'migrations','sourceId':64}),
    ('waves', '/api/sources/64/waves', 'loadWaves', {'view':'migrations','sourceId':64}),
    ('pipeline-history', '/api/sources/64/pipeline-history', 'raijinRefreshPipelineHistory', {'view':'migrations','sourceId':64}),
    ('project-summary', '/api/migration-projects/2/summary?include_costs=true&operational=true', 'raijinRefreshProjectSummary', {'view':'migrations','projectId':2}),
    ('waves', '/api/migration-projects/2/waves?operational=true', 'raijinRefreshProjectWaves', {'view':'migrations','projectId':2}),
])
def test_publication_does_not_wait_for_unrelated_real_api_cache_flight(page, replace_cache, family, path, loader, context):
    page.route('http://raijin.local/**', lambda route: route.fulfill(status=200, body='<html></html>'))
    page.goto('http://raijin.local/')
    shell = Path('app/static/index.html').read_text()
    page.evaluate('''()=>{
      window.apiReadCache=new Map();window.calls=[];window.selectedSource='64';window.raijinSelectedProjectId='2';
      window.apiConditionalCache=new Map();window.API_READ_TIMEOUT_MS=30000;
      window.API_READ_CACHE_MS=5000;window.projectScopedPath=path=>path;
      window.showProjectionReadInfo=()=>{};window.RaijinWaveReadModes=new Map();
      window.fetch=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
    }''')
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    script(page, 'console-publication-refresh.js')
    page.evaluate('''([family,path,loader,context])=>{
      window.old=api(path,{managedRead:true});
      window[loader]=()=>api(path,{managedRead:true,signal:new AbortController().signal});
      window.refresh=RaijinPublicationRefresh.refresh([{kind:'CONSOLE_PROJECTION_PUBLISHED',
        family,migration_project_id:context.view==='queue'?null:(context.projectId||null),
        source_id:context.sourceId||null}],context);
    }''', [family, path, loader, context])
    page.wait_for_function('calls.length===2', timeout=2000)
    page.evaluate('''()=>calls[1].resolve(new Response('{"version":"new"}',
      {status:200,headers:{'Content-Type':'application/json'}}))''')
    assert page.evaluate('refresh') == 1
    if replace_cache:
        page.evaluate('''()=>{window.replacement={pending:false,promise:Promise.resolve({version:'replacement'})};
          apiReadCache.set(calls[0].path,replacement)}''')
    page.evaluate('''()=>calls[0].resolve(new Response('{"version":"old"}',
      {status:200,headers:{'Content-Type':'application/json'}}))''')
    assert page.evaluate('old') == {'version': 'old'}
    if replace_cache:
        assert page.evaluate('apiReadCache.get(calls[0].path)===replacement')
    else:
        page.wait_for_function('apiReadCache.size===0')


@pytest.mark.parametrize('family', ['project-summary', 'waves'])
def test_project_publication_does_not_start_for_outdated_selection(page, family):
    install_routing(page)
    page.evaluate('''()=>{window.raijinSelectedProjectId='3';
      window.raijinRefreshProjectSummary=async()=>calls.push('summary');
      window.raijinRefreshProjectWaves=async()=>calls.push('waves')}''')
    result = page.evaluate('''family=>RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family,migration_project_id:2}
    ],{view:'migrations',projectId:2})''', family)
    assert result == 0
    assert page.evaluate('calls') == []


def test_source_publication_does_not_start_after_project_change(page):
    install_routing(page)
    page.evaluate('''()=>{window.raijinSelectedProjectId='3';
      window.loadSummary=async()=>calls.push('summary')}''')
    result = page.evaluate('''()=>RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'source-summary',source_id:64}
    ],{view:'migrations',projectId:2,sourceId:64})''')
    assert result == 0
    assert page.evaluate('calls') == []


@pytest.mark.parametrize('scoped',[True,False])
def test_bucket_refresh_cannot_reuse_or_render_pre_mutation_catalogue(page,scoped):
    shell=Path('app/static/index.html').read_text()
    page.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend','<span id="oci-bucket-cache-status"></span><datalist id="oci-bucket-options"></datalist>');
      window.ociBuckets=[];window.ask=async()=>true;window.say=()=>{};window.consoleRoleDenied=()=>false;
      window.api=(path,options)=>new Promise(resolve=>{
        calls.push({path,options,resolve});
        if(options.method==='POST')resolve({buckets:1});
      });
    }""")
    script(page,'console-panel-reads.js')
    page.add_script_tag(content=shell[shell.index('async function loadOciBuckets('):shell.index('function ociIamRow(')])
    page.evaluate("""scoped=>{
      window.oldRead=loadOciBuckets(scoped?{signal:new AbortController().signal}:{});
    }""",scoped)
    page.wait_for_function('calls.length===1')
    page.evaluate('()=>{window.refresh=refreshOciBuckets()}')
    page.wait_for_function('calls.length===3',timeout=2500)
    page.evaluate("calls[2].resolve({buckets:[{name:'new'}]})")
    page.evaluate('refresh')
    page.evaluate("calls[0].resolve({buckets:[{name:'old'}]})")
    page.evaluate('oldRead')
    assert page.evaluate('ociBuckets')==[{'name':'new'}]
    assert page.evaluate("calls.filter(x=>x.options.method==='POST').length")==1


def test_log_monitor_polls_metadata_only_and_closes_without_replaying_collection(page):
    script(page,'console-panel-reads.js')
    auth=Path('app/static/console-auth-ui.js').read_text()
    shell=Path('app/static/index.html').read_text()
    close=next(line for line in shell.splitlines() if line.startswith('function closeSettingsTopicModal('))
    page.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend',`
        <div id="settings-topic-modal"><div id="settings-topic-modal-content"></div></div>
        <input id="console-log-period" value="1"><input id="console-log-component">
        <input id="console-log-level"><button id="console-log-collect"></button>
        <button id="console-log-download"></button><p id="console-log-status"></p>
        <pre id="console-log-content">anterior</pre>`);
      window.api=(path,opts={})=>new Promise(resolve=>calls.push({path,opts,resolve}));
    }""")
    page.add_script_tag(content=close+"\nlet activeSettingsTopic=[];")
    page.add_script_tag(content="""(()=>{
      const apiCall=window.api,query=window.$,queryAll=s=>document.querySelectorAll(s),uiText=t=>t;
      const resetDiagnosticBundleResult=()=>{};
    """+auth[auth.index('    const diagnosticMessages ='):auth.index('    let localizeUploadedBundle,')]
       +auth[auth.index('    let logRead=null;'):auth.index('    const diagnosticStatus =')]+"})();")
    page.evaluate('void raijinLoadApplicationLogs()')
    page.wait_for_function('calls.length===1')
    page.click('#console-log-collect')
    assert page.evaluate('calls[0].opts.signal.aborted')
    page.evaluate("calls[1].resolve({});calls[0].resolve({content:'antigo',pending:false})")
    page.wait_for_function('calls.length===3')
    assert page.evaluate('calls[2].path').endswith('?include_content=false')
    page.evaluate('calls[2].resolve({pending:true})')
    page.wait_for_function('calls.length===4')
    assert page.locator('#console-log-content').inner_text()=='anterior'
    page.evaluate('closeSettingsTopicModal()')
    assert page.evaluate('calls[3].opts.signal.aborted')
    page.evaluate('calls[3].resolve({pending:false});void raijinLoadApplicationLogs()')
    page.wait_for_function('calls.length===5')
    page.evaluate("calls[4].resolve({pending:true})")
    page.wait_for_function('calls.length===6')
    assert page.evaluate('calls[5].path').endswith('?include_content=false')
    page.evaluate("calls[5].resolve({pending:false})")
    page.wait_for_function('calls.length===7')
    assert page.evaluate('calls[6].path')=='/api/admin/application-logs'
    page.evaluate("calls[6].resolve({pending:false,content:'novo',available:true})")
    page.wait_for_function("$('#console-log-content').textContent==='novo'")
    assert page.evaluate("calls.filter(c=>c.opts.method==='POST').length")==1


def test_manual_catalogue_reads_share_one_request_and_cancel_on_close(page):
    page.evaluate('''()=>{window.calls=[];window.api=(path,opts)=>new Promise(resolve=>calls.push({path,opts,resolve}))}''')
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{window.one=RaijinPanelReads.catalogueRead('oci','/api/oci/buckets').catch(error=>error.name);
      window.two=RaijinPanelReads.catalogueRead('oci','/api/oci/buckets').catch(error=>error.name)}''')
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].opts.managedRead') is True
    page.evaluate('RaijinPanelReads.cancelCatalogueReads()')
    assert page.evaluate('Promise.all([one,two])')==['AbortError','AbortError']
    assert page.evaluate('calls[0].opts.signal.aborted') is True
    page.evaluate('''()=>{window.next=RaijinPanelReads.catalogueRead('oci','/api/oci/buckets');}''')
    page.wait_for_function('calls.length===2')
    page.evaluate("calls[1].resolve({buckets:[{name:'novo'}]})")
    assert page.evaluate('next')=={'buckets':[{'name':'novo'}]}


def test_cancel_one_catalogue_preserves_other_inflight_read(page):
    page.evaluate('''()=>{window.calls=[];window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}))}''')
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{window.secrets=RaijinPanelReads.catalogueRead('aws-secrets','/api/aws-secrets').catch(error=>error.name);
      window.buckets=RaijinPanelReads.catalogueRead('oci','/api/oci/buckets')}''')
    page.wait_for_function('calls.length===2')
    page.evaluate("RaijinPanelReads.cancelCatalogueRead('aws-secrets')")
    assert page.evaluate('secrets')=='AbortError'
    assert page.evaluate("calls.find(item=>item.path==='/api/aws-secrets').options.signal.aborted")
    assert not page.evaluate("calls.find(item=>item.path==='/api/oci/buckets').options.signal.aborted")
    page.evaluate("calls.find(item=>item.path==='/api/oci/buckets').resolve({buckets:[]})")
    assert page.evaluate('buckets')=={'buckets':[]}


def test_scoped_retry_cancels_even_when_transport_ignores_abort(page):
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{window.controller=new AbortController();window.started=0;
      window.result=RaijinPanelReads.retryTransient(()=>{started++;return new Promise(()=>{})},controller.signal)
        .catch(error=>error.name)}''')
    page.wait_for_function('started===1')
    page.evaluate('controller.abort()')
    assert page.evaluate('result')=='AbortError'


def test_scoped_retry_stops_on_denial_and_on_cancel_during_backoff(page):
    page.evaluate('''()=>{window.timers=new Map();let next=10000;const set=window.setTimeout,clear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,fn),next):set(fn,ms,...args);
      window.clearTimeout=id=>timers.delete(id)||clear(id);Math.random=()=>0}''')
    script(page,'console-panel-reads.js')
    assert page.evaluate('''()=>{const c=new AbortController();return RaijinPanelReads.retryTransient(
      ()=>Promise.reject(Object.assign(Error('negado'),{status:403})),c.signal).catch(error=>error.status)}''')==403
    assert page.evaluate('timers.size')==0
    page.evaluate('''()=>{window.controller=new AbortController();window.calls=0;
      window.result=RaijinPanelReads.retryTransient(()=>{calls++;return Promise.reject(Object.assign(Error('falha'),{status:503}))},controller.signal)
        .catch(error=>error.name)}''')
    page.wait_for_function('timers.size===1')
    page.evaluate('controller.abort()')
    assert page.evaluate('result')=='AbortError'
    assert page.evaluate('timers.size')==0
    assert page.evaluate('calls')==1


def test_explicit_projection_failure_is_reported_without_retry(page):
    script(page,'console-panel-reads.js')
    result=page.evaluate('''()=>{window.calls=0;const c=new AbortController();
      return RaijinPanelReads.retryTransient(()=>{calls++;return Promise.reject(Object.assign(
        Error('Consolidador indisponível'),{status:503,code:'PROJECTION_PREPARATION_UNAVAILABLE'}))},c.signal)
        .then(()=>null,error=>({message:error.message,calls}));}''')
    assert result=={'message':'Consolidador indisponível','calls':1}


def test_scoped_retry_waits_for_tab_visibility_before_next_request(page):
    page.evaluate('''()=>{window.timers=new Map();let next=10000;const set=window.setTimeout,clear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,fn),next):set(fn,ms,...args);
      window.clearTimeout=id=>timers.delete(id)||clear(id);Math.random=()=>0;window.hiddenState=false;
      Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState})}''')
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{window.controller=new AbortController();window.calls=0;
      window.result=RaijinPanelReads.retryTransient(()=>{calls++;return calls===1
        ?Promise.reject(Object.assign(Error('falha'),{status:503})):Promise.resolve('ok')},controller.signal)}''')
    page.wait_for_function('timers.size===1')
    page.evaluate('''()=>{hiddenState=true;const [id,fn]=[...timers.entries()][0];timers.delete(id);fn()}''')
    assert page.evaluate('calls')==1
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
    assert page.evaluate('result')=='ok'
    assert page.evaluate('calls')==2


@pytest.mark.parametrize('state', ['created', 'attention', 'unknown', 'failed', 'pending', 'queued', 'accepted',
                                  'noticeQueued', 'noticeAccepted'])
def test_pipeline_launch_messages_switch_locale_without_restarting_watch(page, state):
    import json
    script(page,'console-panel-reads.js')
    script(page,'vendor/i18next-26.0.0.min.js')
    resources = {locale: {'translation': json.loads(Path(f'app/static/locales/{locale}.json').read_text())}
                 for locale in ('en-US', 'pt-BR')}
    page.evaluate("""async resources=>{
      await i18next.init({lng:'pt-BR',fallbackLng:'pt-BR',keySeparator:false,nsSeparator:false,resources});
      window.t=(key,values)=>i18next.t(key,values);
      document.body.insertAdjacentHTML('beforeend','<div id="view-migrations" class="active"><div id="continuous-pipeline-launch-status"></div></div>');
      window.updates=0;window.loadWaves=()=>updates++;
      window.api=(path,{signal})=>new Promise((resolve,reject)=>calls.push({path,signal,resolve,reject}));
    }""", resources)
    shell=Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('let dynamicPipelineWatchToken='):shell.index('previewDynamicWaves=async function()')])
    if state in ('created','attention','unknown','failed'):
        page.evaluate("window.done=watchInitialDynamicPipelineWave('64',123,0);void 0")
        page.wait_for_function('calls.length===1')
        page.evaluate("""state=>{
          if(state==='failed')calls[0].reject(Object.assign(Error('Request forbidden'),{status:403}));
          else calls[0].resolve({source_id:64,run_id:123,wave_created:state==='created'?true:state==='attention'?false:null,
            status:state==='attention'?'NEEDS_ATTENTION':'IN_PROGRESS'});
        }""", state)
        page.evaluate('done')
    else:
        page.evaluate("state=>showDynamicPipelineLaunchStatus('64',dynamicLaunchMessage(state,{id:123}))", state)
    for locale in ('en-US', 'pt-BR', 'en-US'):
        page.evaluate("""async locale=>{
          await i18next.changeLanguage(locale);document.dispatchEvent(new Event('raijin:language-changed'));
        }""", locale)
        expected=resources[locale]['translation']['incrementalConfig.launch.'+state].replace('{{id}}','123').replace('{{details}}','Request forbidden')
        assert page.locator('#continuous-pipeline-launch-status').inner_text() == expected
    assert page.evaluate('calls.length') == int(state in ('created','attention','unknown','failed'))
    page.evaluate("document.dispatchEvent(new Event('raijin:source-changed'))")
    page.evaluate("document.dispatchEvent(new Event('raijin:language-changed'))")
    assert not page.locator('#continuous-pipeline-launch-status').inner_text()


@pytest.mark.parametrize('action',['created','unknown','source-changed','project-changed'])
def test_launch_watch_waits_for_view_and_ignores_stale_result(page, action):
    script(page,'console-panel-reads.js')
    shell=Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('let dynamicPipelineWatchToken='):shell.index('previewDynamicWaves=async function()')])
    page.evaluate('''()=>{
      document.body.insertAdjacentHTML('beforeend','<div id="view-migrations"><div id="continuous-pipeline-launch-status"></div></div>');
      window.updates=0;window.loadWaves=()=>updates++;
      window.api=(path,{signal})=>new Promise(resolve=>calls.push({path,signal,resolve}));
      window.done=watchInitialDynamicPipelineWave('64',123,0);
    }''')
    assert page.evaluate('calls.length')==0
    page.evaluate("$('#view-migrations').classList.add('active')")
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].path')=='/api/sources/64/pipeline-runs/123/launch'
    if action.endswith('changed'):
        page.evaluate("name=>document.dispatchEvent(new Event('raijin:'+name))",action)
        assert page.evaluate('calls[0].signal.aborted')
    page.evaluate("created=>calls[0].resolve({source_id:64,run_id:123,wave_created:created})",
                  None if action=='unknown' else True)
    page.evaluate('done')
    assert page.evaluate('updates')==int(action=='created')
    message=page.locator('#continuous-pipeline-launch-status').inner_text()
    if action=='created':
        assert 'primeira wave criada' in message
    elif action=='unknown':
        assert 'indisponível' in message
    else:
        assert not message


def test_default_visibility_pauses_queued_and_pending_reads(page):
    script(page, 'console-panel-reads.js')
    page.evaluate('''()=>{
      window.hiddenState=false;
      Object.defineProperty(document,'hidden',{get:()=>hiddenState});
      window.api=path=>new Promise(resolve=>calls.push({path,resolve}));
      const start=path=>RaijinPanelReads.fetchLong(path,{signal:new AbortController().signal,managedRead:true});
      window.done=Promise.all(['/pending','/busy','/queued'].map(start));
    }''')
    page.wait_for_function('calls.length===2')
    page.evaluate('''()=>{
      hiddenState=true;document.dispatchEvent(new Event('visibilitychange'));
      const realSet=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=1000&&ms<=1200?(window.retry=fn,12345):realSet(fn,ms,...args);
      calls[0].resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:1}});
      calls[1].resolve({});
    }''')
    page.wait_for_function('typeof window.retry==="function"')
    page.evaluate('window.retry()')
    assert page.evaluate('calls.length') == 2
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function('calls.length>=4')
    assert page.evaluate('calls.slice(2).map(c=>c.path).sort()') == ['/pending','/queued']
    page.evaluate('calls.slice(2).forEach(c=>c.resolve({}))')
    page.evaluate('done')


def test_queued_hidden_read_releases_slot_for_other_panel(page):
    page.evaluate('''()=>{window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}))}''')
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{
      window.controllers=Array.from({length:4},()=>new AbortController());
      const view=document.querySelector('#view-queue');
      window.first=RaijinPanelReads.fetchLong('/one',{signal:controllers[0].signal});
      window.second=RaijinPanelReads.fetchLong('/two',{signal:controllers[1].signal});
      window.hiddenRead=RaijinPanelReads.fetchLong('/hidden',{signal:controllers[2].signal,
        visible:()=>view.classList.contains('active'),visibilityTarget:view});
      window.other=RaijinPanelReads.fetchLong('/other',{signal:controllers[3].signal});
    }''')
    page.wait_for_function('calls.length===2')
    page.evaluate("document.querySelector('#view-queue').classList.remove('active');calls[0].resolve({})")
    page.wait_for_function("calls.some(call=>call.path==='/other')")
    assert not page.evaluate("calls.some(call=>call.path==='/hidden')")
    page.evaluate("document.querySelector('#view-queue').classList.add('active');calls.find(call=>call.path==='/other').resolve({})")
    page.wait_for_function("calls.some(call=>call.path==='/hidden')")
    page.evaluate("calls.find(call=>call.path==='/hidden').resolve({});calls.find(call=>call.path==='/two').resolve({})")
    page.evaluate('Promise.all([first,second,hiddenRead,other])')


def test_hidden_read_abort_settles_without_unhandled_rejection(page):
    page.evaluate('''()=>{window.unhandled=[];window.addEventListener('unhandledrejection',event=>unhandled.push(String(event.reason)));
      window.api=()=>{throw Error('unexpected request')};document.querySelector('#view-queue').classList.remove('active')}''')
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{const view=document.querySelector('#view-queue');window.controller=new AbortController();
      window.result=RaijinPanelReads.fetchLong('/hidden',{signal:controller.signal,
        visible:()=>view.classList.contains('active'),visibilityTarget:view}).catch(error=>error.name)}''')
    page.evaluate('controller.abort()')
    assert page.evaluate('result')=='AbortError'
    page.wait_for_timeout(50)
    assert page.evaluate('unhandled')==[]


def test_catalogue_retry_is_deduplicated_and_waits_for_visible_tab(page):
    page.evaluate('''()=>{
      window.timers=new Map();let next=10000;const realSet=window.setTimeout,realClear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>timers.delete(id)||realClear(id);Math.random=()=>0;window.runs=0;window.clock=100000;Date.now=()=>clock;
      window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
    }''')
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{window.visible=()=>true;window.run=()=>runs++;
      RaijinPanelReads.retryCatalogue('oci',{status:503},visible,run);
      RaijinPanelReads.retryCatalogue('oci',{status:503},visible,run)}''')
    assert page.evaluate('[...timers.values()].filter(item=>item.ms===5000).length')==1
    page.evaluate('''()=>{hiddenState=true;clock+=5000;const [id,item]=[...timers.entries()].find(([,item])=>item.ms===5000);
      timers.delete(id);item.fn()}''')
    assert page.evaluate('runs')==0
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function('runs===1')
    page.evaluate("RaijinPanelReads.retryCatalogue('oci',{status:403},visible,run)")
    assert page.evaluate('timers.size')==0


def test_catalogue_retry_uses_increasing_backoff_and_success_cancels(page):
    page.evaluate('''()=>{
      window.timers=new Map();let next=10000;const realSet=window.setTimeout,realClear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>timers.delete(id)||realClear(id);Math.random=()=>0;window.clock=100000;Date.now=()=>clock;
    }''')
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{window.visible=()=>true;window.run=()=>{};
      RaijinPanelReads.retryCatalogue('aws',{status:503},visible,run)}''')
    assert page.evaluate('[...timers.values()].map(item=>item.ms)')==[5000]
    page.evaluate('''()=>{clock+=5000;const [id,item]=[...timers.entries()][0];timers.delete(id);item.fn();
      RaijinPanelReads.retryCatalogue('aws',{status:503},visible,run)}''')
    assert page.evaluate('[...timers.values()].map(item=>item.ms)')==[10000]
    page.evaluate("RaijinPanelReads.clearCatalogueRetry('aws')")
    assert page.evaluate('timers.size')==0


def test_shared_progress_waits_two_minutes_and_survives_one_cancel(page):
    page.evaluate('''()=>{
      window.scheduled=new Map();let next=20000;
      const realSet=window.setTimeout,realClear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=120000?(scheduled.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>scheduled.delete(id)||realClear(id);
    }''')
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{window.c1=new AbortController();window.c2=new AbortController();
      window.done1=RaijinPanelReads.progress($('#test-panel'),c1.signal);
      window.done2=RaijinPanelReads.progress($('#test-panel'),c2.signal)}''')
    assert page.locator('[data-panel-read-progress]').count()==0
    page.evaluate('''()=>{const [id,item]=[...scheduled.entries()].find(([,item])=>item.ms===120000);
      scheduled.delete(id);item.fn()}''')
    assert page.locator('[data-panel-read-progress]').count()==1
    page.evaluate('c1.abort();done1()')
    assert page.locator('[data-panel-read-progress]').count()==1
    page.evaluate('''()=>{const [id,item]=[...scheduled.entries()].find(([,item])=>item.ms===300000);
      scheduled.delete(id);item.fn()}''')
    assert 'continua pendente' in page.locator('[data-panel-read-progress]').inner_text()
    page.evaluate("""() => {
      window.raijinLocale=()=> 'en-US';
      const note=$('[data-panel-read-progress]');note.dataset.keep='yes';
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""")
    assert 'still pending' in page.locator('[data-panel-read-progress][data-keep=yes]').inner_text()
    assert page.evaluate('scheduled.size===0 && calls.length===0')
    page.evaluate('c2.abort();done2()')
    assert page.locator('[data-panel-read-progress]').count()==0
    assert page.evaluate('scheduled.size')==0


@pytest.mark.parametrize('change', ['visible=false', 'scope="other"'])
@pytest.mark.parametrize('stage', ['queue', 'waiting'])
def test_panel_revalidates_scope_before_each_transport(page, change, stage):
    script(page, 'console-panel-reads.js')
    page.evaluate("""stage=>{
      window.visible=true;window.scope='initial';window.timers=[];
      const later=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000&&ms<6100?timers.push(fn):later(fn,ms,...args);
      window.api=path=>{
        calls.push(path);
        if(path==='/hold')return new Promise(resolve=>window.release=resolve);
        if(stage==='waiting'&&calls.length===1)return {raijin_async_read:{state:'WAITING',retry_after_seconds:5}};
        return {value:'fresh'};
      };
      if(stage==='queue')for(let i=0;i<2;i++)RaijinPanelReads.fetchLong('/hold',{signal:new AbortController().signal});
      window.panel=RaijinPanelReads.create({target:'#test-panel',path:()=>'/'+scope,
        visible:()=>visible,contextKey:()=>scope,asyncPreparation:true,managedRead:true,
        render:data=>$('#test-panel').textContent=data.value});
      window.result=panel.load();
    }""", stage)
    page.wait_for_function('calls.length===2' if stage=='queue' else 'timers.length===1')
    page.evaluate(change)
    page.evaluate('release()' if stage=='queue' else 'timers.shift()()')
    assert page.evaluate('result') is False
    assert page.evaluate('calls') == (['/hold','/hold'] if stage=='queue' else ['/initial'])
    assert page.locator('#test-panel').inner_text() == 'Initial'
    assert page.locator('[data-panel-read-error]').count() == 0
    assert page.evaluate('()=>{visible=true;return panel.load()}')
    assert page.locator('#test-panel').inner_text() == 'fresh'


def test_cancellation_at_transport_completion_does_not_deliver_or_lose_slots(page):
    script(page, 'console-panel-reads.js')
    page.evaluate("""()=>{
      window.api=path=>new Promise(resolve=>calls.push({path,resolve}));
      const read=(path,c=new AbortController())=>RaijinPanelReads.fetchLong(path,
        {signal:c.signal,managedRead:true}).catch(error=>error.name);
      window.c=new AbortController();
      window.done=Promise.all([read('/first',c),read('/second'),read('/third'),read('/fourth')]);
    }""")
    page.wait_for_function('calls.length===2')
    page.evaluate("calls[0].resolve('obsolete');c.abort();calls[1].resolve('second')")
    page.wait_for_function('calls.length===4')
    page.evaluate("calls[2].resolve('third');calls[3].resolve('fourth')")
    assert page.evaluate('done') == ['AbortError', 'second', 'third', 'fourth']


def test_prolonged_wait_keeps_jitter_and_releases_old_abort_handlers(page):
    script(page, 'console-panel-reads.js')
    result = page.evaluate("""async()=>{
      const controller=new AbortController(), signal=controller.signal;
      const add=signal.addEventListener.bind(signal),remove=signal.removeEventListener.bind(signal);
      const listeners=new Set(),delays=[];
      let removed=0;
      signal.addEventListener=(type,fn,options)=>{listeners.add(fn);add(type,fn,options)};
      signal.removeEventListener=(type,fn)=>{if(listeners.delete(fn))removed++;remove(type,fn)};
      const timer=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>{
        if(ms<5000)return timer(fn,ms,...args);
        delays.push(ms);
        if(delays.length===100)queueMicrotask(()=>controller.abort());
        else queueMicrotask(fn);
        return 0;
      };
      Math.random=()=>delays.length%2?.5:0;
      window.api=async()=>({raijin_async_read:{state:'WAITING',retry_after_seconds:delays.length===98?60:5}});
      const outcome=await RaijinPanelReads.fetchLong('/api/test',{signal,managedRead:true}).catch(e=>e.name);
      return {outcome,delays,removed,active:listeners.size};
    }""")
    assert result['outcome'] == 'AbortError'
    assert result['active'] == 0
    assert result['removed'] >= 200  # admission and per-attempt cancellation
    assert len(result['delays']) == 100
    assert result['delays'][:4] == [5000, 11000, 20000, 44000]
    assert result['delays'][-2] == 60000  # respect explicit server minimum
    assert 50000 <= result['delays'][96] < result['delays'][97] <= 60000


def test_waiting_preparations_release_slots_for_other_panels(page):
    page.evaluate('''()=>{
      window.pendingCalls=[];window.timers=new Map();let next=10000;
      const realSet=window.setTimeout,realClear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>timers.delete(id)||realClear(id);Math.random=()=>0;
      window.api=path=>new Promise(resolve=>pendingCalls.push({path,resolve}));
    }''')
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{
      window.controllers=[new AbortController(),new AbortController(),new AbortController()];
      window.reads=controllers.map((controller,index)=>RaijinPanelReads.fetchLong('/panel/'+index,
        {signal:controller.signal,managedRead:true}).catch(error=>error.name));
    }''')
    page.wait_for_function('pendingCalls.length===2')
    page.evaluate('''()=>{pendingCalls[0].resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:5}});
      pendingCalls[1].resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:5}})}''')
    page.wait_for_function("pendingCalls.length===3 && pendingCalls[2].path==='/panel/2' && timers.size===2")
    page.evaluate("pendingCalls[2].resolve({value:'pronto'})")
    assert page.evaluate('reads[2]')=={'value':'pronto'}
    page.evaluate('controllers.forEach(controller=>controller.abort())')
    assert page.evaluate('Promise.all(reads.slice(0,2))')==['AbortError','AbortError']


def test_managed_panel_retries_transient_failure_without_losing_previous_data(page):
    page.evaluate('''()=>{
      window.clock=100000;Date.now=()=>clock;Math.random=()=>0;window.scheduled=new Map();let next=1000;
      const realSet=window.setTimeout,realClear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(scheduled.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>scheduled.delete(id)||realClear(id);
      window.mode='ok';window.api=async()=>{calls.push(mode);if(mode==='fail')throw Object.assign(Error('indisponível'),{status:503});return {value:mode}};
    }''')
    script(page, 'console-panel-reads.js')
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
      asyncPreparation:true,managedRead:true,render:data=>$('#test-panel').textContent=data.value});return reader.load()}''')
    page.evaluate("mode='fail';reader.load()")
    assert page.locator('#test-panel').inner_text()=='ok'
    assert page.locator('[data-panel-read-error]').count()==1
    assert page.evaluate('[...scheduled.values()].some(item=>item.ms===5000)')
    page.evaluate('''()=>{mode='recovered';clock+=5000;const entry=[...scheduled.entries()].find(([,item])=>item.ms===5000);
      scheduled.delete(entry[0]);entry[1].fn()}''')
    page.wait_for_function("document.querySelector('#test-panel').textContent==='recovered'")
    assert page.locator('[data-panel-read-error]').count()==0


def test_managed_panel_does_not_retry_permission_failure(page):
    page.evaluate('''()=>{
      window.scheduled=[];const original=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>{scheduled.push(ms);return original(fn,ms,...args)};
      window.api=async()=>{throw Object.assign(Error('sem permissão'),{status:403})};
    }''')
    script(page, 'console-panel-reads.js')
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
      asyncPreparation:true,managedRead:true,render:()=>{}});return reader.load()}''')
    assert page.locator('[data-panel-read-error]').count()==1
    assert 5000 not in page.evaluate('scheduled')


def test_projection_failure_preserves_previous_panel_and_allows_manual_recovery(page):
    page.evaluate('''()=>{window.scheduled=[];window.mode='ok';const original=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>{scheduled.push(ms);return original(fn,ms,...args)};
      window.api=async()=>{calls.push(mode);if(mode==='fail')throw Object.assign(Error('Consolidador indisponível'),
        {status:503,code:'PROJECTION_PREPARATION_UNAVAILABLE'});return {value:mode}};}''')
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
      asyncPreparation:true,managedRead:true,render:data=>$('#test-panel').textContent=data.value});return reader.load()}''')
    page.evaluate("mode='fail';reader.load()")
    assert page.locator('#test-panel').inner_text()=='ok'
    assert 'Consolidador indisponível' in page.locator('[data-panel-read-error]').inner_text()
    assert 5000 not in page.evaluate('scheduled')
    page.evaluate("mode='recovered';reader.load()")
    assert page.locator('#test-panel').inner_text()=='recovered'
    assert page.locator('[data-panel-read-error]').count()==0


def test_panel_with_own_retry_policy_does_not_schedule_another(page):
    page.evaluate('''()=>{
      window.scheduled=[];const original=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>{scheduled.push(ms);return original(fn,ms,...args)};
      window.api=async()=>{throw Object.assign(Error('indisponível'),{status:503})};
    }''')
    script(page, 'console-panel-reads.js')
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
      asyncPreparation:true,managedRead:true,autoRetry:false,render:()=>{}});return reader.load()}''')
    assert page.locator('[data-panel-read-error]').count()==1
    assert 5000 not in page.evaluate('scheduled')


def test_invalid_preparation_does_not_start_transient_retry(page):
    page.evaluate('''()=>{
      window.scheduled=[];const original=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>{scheduled.push(ms);return original(fn,ms,...args)};
      window.api=async()=>({value:'malformed'});
    }''')
    script(page, 'console-panel-reads.js')
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
      asyncPreparation:true,managedRead:true,prepare:()=>{throw TypeError('resposta incompatível')},render:()=>{}});return reader.load()}''')
    assert page.locator('[data-panel-read-error]').count()==1
    assert 5000 not in page.evaluate('scheduled')


@pytest.mark.parametrize('phase',['prepare','render'])
def test_status_bearing_presentation_error_does_not_retry_read(page,phase):
    page.evaluate('''()=>{
      window.scheduled=[];Math.random=()=>0;const original=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>{scheduled.push(ms);return original(fn,ms,...args)};
      window.api=async()=>({value:'ok'});
    }''')
    script(page,'console-panel-reads.js')
    page.evaluate('''phase=>{
      const fail=()=>{throw Object.assign(Error('erro de apresentação'),{status:503})};
      window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',asyncPreparation:true,
        prepare:phase==='prepare'?fail:data=>data,render:phase==='render'?fail:()=>{}});
      return reader.load();
    }''',phase)
    assert page.locator('[data-panel-read-error]').count()==1
    assert 5000 not in page.evaluate('scheduled')


def test_network_type_error_schedules_transient_retry(page):
    page.evaluate('''()=>{
      window.scheduled=[];Math.random=()=>0;const original=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>{scheduled.push(ms);return original(fn,ms,...args)};
      window.api=async()=>{throw TypeError('network failure')};
    }''')
    script(page, 'console-panel-reads.js')
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
      asyncPreparation:true,managedRead:true,render:()=>{}});return reader.load()}''')
    assert page.locator('[data-panel-read-error]').count()==1
    assert any(4900 <= delay <= 5000 for delay in page.evaluate('scheduled'))
    page.evaluate('reader.reset()')


def test_managed_panel_defers_retry_until_tab_visible(page):
    page.evaluate('''()=>{
      window.clock=100000;Date.now=()=>clock;Math.random=()=>0;window.scheduled=new Map();let next=1000;
      const realSet=window.setTimeout,realClear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(scheduled.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>scheduled.delete(id)||realClear(id);
      window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      window.api=async()=>{calls.push(1);if(calls.length===1)throw Object.assign(Error('indisponível'),{status:503});return {value:'recuperado'}};
    }''')
    script(page, 'console-panel-reads.js')
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
      asyncPreparation:true,managedRead:true,render:data=>$('#test-panel').textContent=data.value});return reader.load()}''')
    page.evaluate("hiddenState=true;document.dispatchEvent(new Event('visibilitychange'));clock+=5000")
    assert page.evaluate('calls.length')==1
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function("document.querySelector('#test-panel').textContent==='recuperado'")
    assert page.evaluate('calls.length')==2


def test_explicit_reset_discards_hidden_tab_resume(page):
    page.evaluate('''()=>{
      window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      window.api=()=>{calls.push(1);return new Promise(()=>{})};
    }''')
    script(page, 'console-panel-reads.js')
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
      asyncPreparation:true,managedRead:true,render:()=>{}});reader.load()}''')
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{hiddenState=true;document.dispatchEvent(new Event('visibilitychange'));reader.reset();
      hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))}''')
    assert page.evaluate('calls.length')==1


def test_managed_panel_retry_backs_off_and_cancels_on_project_change(page):
    page.evaluate('''()=>{
      window.clock=100000;Date.now=()=>clock;Math.random=()=>0;window.scheduled=new Map();let next=1000;
      const realSet=window.setTimeout,realClear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(scheduled.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>scheduled.delete(id)||realClear(id);
      window.api=async()=>{calls.push(1);throw Object.assign(Error('indisponível'),{status:503})};
    }''')
    script(page, 'console-panel-reads.js')
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
      asyncPreparation:true,managedRead:true,render:()=>{}});return reader.load()}''')
    page.evaluate('''()=>{clock+=5000;const entry=[...scheduled.entries()].find(([,item])=>item.ms===5000);
      scheduled.delete(entry[0]);entry[1].fn()}''')
    page.wait_for_function('calls.length===2 && [...scheduled.values()].some(item=>item.ms===10000)')
    page.evaluate("raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'))")
    assert not page.evaluate('[...scheduled.values()].some(item=>item.ms===10000)')
    assert page.evaluate('calls.length')==2


def test_new_refresh_cancels_pending_transient_retry(page):
    page.evaluate('''()=>{
      window.clock=100000;Date.now=()=>clock;Math.random=()=>0;window.scheduled=new Map();let next=1000;
      const realSet=window.setTimeout,realClear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(scheduled.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>scheduled.delete(id)||realClear(id);
      window.api=async()=>{calls.push(1);if(calls.length===1)throw Object.assign(Error('indisponível'),{status:503});return {value:'novo'}};
    }''')
    script(page, 'console-panel-reads.js')
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
      asyncPreparation:true,managedRead:true,render:data=>$('#test-panel').textContent=data.value});return reader.load()}''')
    assert page.evaluate('[...scheduled.values()].some(item=>item.ms===5000)')
    page.evaluate('reader.load()')
    page.wait_for_function("document.querySelector('#test-panel').textContent==='novo'")
    assert not page.evaluate('[...scheduled.values()].some(item=>item.ms===5000)')
    assert page.evaluate('calls.length')==2


def test_managed_panel_does_not_retry_when_panel_is_hidden(page):
    page.evaluate('''()=>{
      window.clock=100000;Date.now=()=>clock;Math.random=()=>0;window.scheduled=new Map();let next=1000;
      const realSet=window.setTimeout,realClear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(scheduled.set(++next,{fn,ms}),next):realSet(fn,ms,...args);
      window.clearTimeout=id=>scheduled.delete(id)||realClear(id);
      window.panelVisible=true;
      window.api=async()=>{calls.push(1);if(calls.length===1)throw Object.assign(Error('indisponível'),{status:503});return {value:'recuperado'}};
    }''')
    script(page, 'console-panel-reads.js')
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
      asyncPreparation:true,managedRead:true,visible:()=>panelVisible,render:data=>$('#test-panel').textContent=data.value});return reader.load()}''')
    page.evaluate('''()=>{panelVisible=false;clock+=5000;const entry=[...scheduled.entries()].find(([,item])=>item.ms===5000);
      scheduled.delete(entry[0]);entry[1].fn()}''')
    assert page.evaluate('calls.length')==1
    page.evaluate('panelVisible=true;reader.load()')
    page.wait_for_function("document.querySelector('#test-panel').textContent==='recuperado'")
    page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
    assert page.evaluate('calls.length')==2


def test_panel_serializes_reads_and_preserves_dom_details_and_data_on_error(page):
    script(page, "console-panel-reads.js")
    page.evaluate("""() => {
      window.value={objects:5};window.api=async()=>{calls.push(1);return value};
      window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',render:data=>{
        $('#test-panel').innerHTML=`<details data-task-id="42"><summary>Task</summary><button>${data.objects}</button></details>`;
      }});
      return reader.load();
    }""")
    page.evaluate("""() => {
      $('#test-panel button').dataset.sentinel='keep';$('#test-panel details').open=true;
      $('#test-panel button').focus();return reader.load();
    }""")
    assert page.locator("button[data-sentinel=keep]").count() == 1
    assert page.locator("button:focus").count() == 1
    page.evaluate("value={objects:6};reader.load()")
    assert page.locator("details").evaluate("node=>node.open")
    page.evaluate("api=async()=>{calls.push(1);throw Error('timeout')};reader.load()")
    page.evaluate("reader.load({background:true})")
    page.evaluate("reader.load({background:true})")
    assert page.locator("[data-panel-read-error]").count() == 1
    assert page.locator("#test-panel button").inner_text() == "6"
    assert page.evaluate("calls.length") == 4
    page.evaluate("() => {const age=document.createElement('p');age.textContent='Persisted version';$('#test-panel').before(age)}")
    page.evaluate("() => {api=()=>new Promise(resolve=>window.finish=resolve);window.first=reader.load();window.second=reader.load()}")
    assert page.evaluate("first===second")
    page.evaluate("finish({objects:7});first")
    assert page.locator("[data-panel-read-error]").count() == 0
    assert page.locator("#test-panel button").inner_text() == "7"


def test_panel_aborts_previous_project_and_does_not_present_it_as_the_new_one(page):
    script(page, "console-panel-reads.js")
    page.evaluate("""() => {
      window.api=async()=>({project:'two'});
      window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',render:data=>$('#test-panel').textContent=data.project});
      return reader.load();
    }""")
    page.evaluate("""() => {
      window.resolves=[];window.signals=[];window.api=(_path,options)=>new Promise(resolve=>{resolves.push(resolve);signals.push(options.signal)});
      window.oldRead=reader.load();raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'));
      window.newRead=reader.load();
    }""")
    assert page.locator("#test-panel").inner_text() == "Preparando informações…"
    assert page.evaluate("signals[0].aborted")
    page.evaluate("resolves[1]({project:'three'});newRead")
    page.evaluate("resolves[0]({project:'late two'});oldRead")
    assert page.locator("#test-panel").inner_text() == "three"


def test_hidden_tab_cancels_read_and_visible_reload_ignores_late_response(page):
    script(page, 'console-panel-reads.js')
    page.evaluate('''() => {
      window.hiddenState=false;
      Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      window.pendingCalls=[];
      window.api=(_path,options)=>new Promise(resolve=>pendingCalls.push({resolve,signal:options.signal}));
      window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',asyncPreparation:true,
        render:data=>$('#test-panel').textContent=data.value});
      window.oldRead=reader.load();
    }''')
    page.wait_for_function('pendingCalls.length===1')
    page.evaluate("hiddenState=true;document.dispatchEvent(new Event('visibilitychange'))")
    assert page.evaluate('pendingCalls[0].signal.aborted')
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function('pendingCalls.length===2')
    page.evaluate("() => {reader.load();reader.load({background:true})}")
    assert page.evaluate('pendingCalls.length') == 2
    page.evaluate("pendingCalls[1].resolve({value:'novo'})")
    page.wait_for_function("document.querySelector('#test-panel').textContent==='novo'")
    page.evaluate("pendingCalls[0].resolve({value:'antigo'});oldRead")
    assert page.locator('#test-panel').inner_text() == 'novo'


def test_hidden_tab_does_not_resume_closed_panel_or_previous_context(page):
    script(page, 'console-panel-reads.js')
    page.evaluate('''() => {
      window.hiddenState=false;window.panelVisible=true;window.pendingCalls=[];
      Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      window.api=(_path,options)=>new Promise(resolve=>pendingCalls.push({resolve,signal:options.signal}));
      window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',asyncPreparation:true,
        visible:()=>panelVisible,render:data=>$('#test-panel').textContent=data.value});
      reader.load();
    }''')
    page.wait_for_function('pendingCalls.length===1')
    page.evaluate('''() => {hiddenState=true;document.dispatchEvent(new Event('visibilitychange'));
      panelVisible=false;raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'));
      hiddenState=false;document.dispatchEvent(new Event('visibilitychange'));}''')
    page.evaluate("pendingCalls[0].resolve({value:'projeto antigo'})")
    assert page.evaluate('pendingCalls.length') == 1
    assert page.locator('#test-panel').inner_text() != 'projeto antigo'
    page.evaluate('''() => {panelVisible=true;window.nextRead=reader.load()}''')
    page.wait_for_function('pendingCalls.length===2')
    page.evaluate("pendingCalls[1].resolve({value:'projeto novo'});nextRead")
    assert page.locator('#test-panel').inner_text() == 'projeto novo'


def test_source_change_clears_previous_failure_without_project_event(page):
    script(page, 'console-panel-reads.js')
    page.evaluate('''() => {
      window.api=async()=>{throw Error('Falha da source 64')};
      window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
        contextKey:()=>String(selectedSource),asyncPreparation:true,
        render:data=>$('#test-panel').textContent=data.value});
      return reader.load();
    }''')
    assert 'source 64' in page.locator('[data-panel-read-error]').inner_text()
    page.evaluate('''() => {selectedSource='65';api=()=>new Promise(resolve=>window.finish=resolve);
      window.pending=reader.load();}''')
    assert page.locator('[data-panel-read-error]').count() == 0
    page.evaluate("finish({value:'source 65'});pending")
    assert page.locator('#test-panel').inner_text() == 'source 65'


def test_navigation_settles_even_if_preparation_ignores_abort(page):
    script(page, 'console-panel-reads.js')
    page.evaluate('''() => {
      window.api=async()=>({value:'old'});
      window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
        prepare:data=>new Promise(resolve=>window.finishPreparation=()=>resolve(data)),
        render:data=>$('#test-panel').textContent=data.value});
      window.oldRead=reader.load();
    }''')
    page.wait_for_function('window.finishPreparation !== undefined')
    page.evaluate('''() => {raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'))}''')
    assert page.evaluate('''() => Promise.race([oldRead, new Promise(resolve=>setTimeout(()=>resolve('pending'),1000))])''') is False
    page.evaluate('finishPreparation()')
    assert page.locator('#test-panel').inner_text() != 'old'


def test_navigation_settles_if_post_render_callback_never_finishes(page):
    script(page, 'console-panel-reads.js')
    page.evaluate('''() => {
      window.api=async()=>({value:'old'});
      window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',
        render:data=>$('#test-panel').textContent=data.value,
        after:()=>{window.afterStarted=true;return new Promise(()=>{})}});
      window.oldRead=reader.load();
    }''')
    page.wait_for_function('window.afterStarted === true')
    page.evaluate('''() => {raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'))}''')
    assert page.evaluate('''() => Promise.race([oldRead, new Promise(resolve=>setTimeout(()=>resolve('pending'),1000))])''') is False
    assert page.locator('#test-panel').inner_text() == 'Preparando informações…'


def install_routing(page):
    page.evaluate("""() => {
      window.fmt = value => Number(value).toLocaleString(raijinLocale());
      for(const name of ['loadTransferQueuePanel','loadDeepAuditPanel','refreshActiveOperations','loadDiscoveryQueue',
        'loadSources','raijinRefreshObservabilityPanel','raijinRefreshProjectCatalog','raijinRefreshQueueProjectCatalog','raijinRefreshProjectSummary','raijinRefreshNotificationCenter',
        'raijinRefreshProjectWaves','loadSummary','loadWaves','loadHealth','loadCoreHealth','loadDaily','loadTasks','loadEvents','loadFlightBoardAvailability','refreshOperationalMessages','raijinRefreshOperationsPanel'])
        window[name]=async()=>calls.push(name);
      window.invalidateCompletedApiReads=()=>calls.push('invalidate-all');
      window.EventSource=class {constructor(){window.stream=this;this.listeners={}}addEventListener(type,fn){this.listeners[type]=fn}close(){}emit(data){this.listeners.change({data:JSON.stringify(data)})}};
    }""")
    script(page, "console-publication-refresh.js")


@pytest.mark.parametrize('family,path', [('operations','operations'), ('deep-audits','deep-audits'),
                                          ('active-operations','active-operations'), ('discovery-queue','discovery-queue')])
def test_queue_publication_invalidates_only_completed_global_cache(page, family, path):
    install_routing(page)
    page.evaluate('''(path) => {
      for (const key of [`/api/${path}?project_id=2`, `/api/${path}?project_id=3`,
                         `/api/${path}`, `/api/${path}?project_id=2&page=2`])
        apiReadCache.set(key,{pending:false});
      apiReadCache.set(`/api/${path}?project_id=2&page=3`,{pending:true});
    }''', path)
    page.evaluate('''family => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family,migration_project_id:null}
    ],{view:'queue',projectId:'2',sourceId:''})''', family)
    assert page.evaluate('[...apiReadCache.keys()]') == [
        f'/api/{path}?project_id=2', f'/api/{path}?project_id=3',
        f'/api/{path}?project_id=2&page=2', f'/api/{path}?project_id=2&page=3']


@pytest.mark.parametrize('view', ['queue','dashboard'])
def test_global_scoped_publication_preserves_project_cache(page, view):
    install_routing(page)
    page.evaluate('''() => {
      for (const key of ['/api/operations', '/api/operations?project_id=2'])
        apiReadCache.set(key,{pending:false});
    }''')
    page.evaluate('''view => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',migration_project_id:null}
    ],{view,projectId:'2',sourceId:'64'})''', view)
    assert page.evaluate('[...apiReadCache.keys()]') == ['/api/operations?project_id=2']


def test_project_catalog_publication_updates_global_project_count(page):
    install_routing(page)
    page.evaluate("""() => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'projects',migration_project_id:null}
    ],{view:'dashboard',projectId:'2',sourceId:'64'})""")
    assert page.evaluate('calls') == ['raijinRefreshOperationsPanel']


def test_publication_during_existing_read_refreshes_after_that_read(page):
    page.evaluate('''()=>{window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}))}''')
    script(page, 'console-panel-reads.js')
    install_routing(page)
    page.evaluate('''()=>{
      window.reader=RaijinPanelReads.create({path:'/api/operations',target:'#test-panel',
        asyncPreparation:true,managedRead:true,render:data=>$('#test-panel').textContent=data.value});
      window.raijinRefreshOperationsPanel=options=>reader.load(options);
      window.first=reader.load();
    }''')
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{window.publication=RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',migration_project_id:null}
    ],{view:'dashboard',projectId:'2',sourceId:''});
      window.publication2=RaijinPublicationRefresh.refresh([
        {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',migration_project_id:null}
      ],{view:'dashboard',projectId:'2',sourceId:''});
      apiReadCache.set('/api/operations',{pending:true});}''')
    page.evaluate("apiReadCache.get('/api/operations').pending=false;calls[0].resolve({value:'old'})")
    page.wait_for_function('calls.length===2',timeout=3000)
    assert page.evaluate("apiReadCache.has('/api/operations')") is False
    page.evaluate("calls[1].resolve({value:'new'})")
    page.evaluate('Promise.all([first,publication,publication2])')
    assert page.evaluate('calls.length')==2
    assert page.locator('#test-panel').inner_text()=='new'
















@pytest.mark.parametrize('switch_project', [False, True])
def test_global_queue_publication_completion_is_not_invalidated_by_project_change(page, switch_project):
    install_routing(page)
    page.evaluate('''()=>{window.raijinRefreshOperationsPanel=()=>new Promise(resolve=>window.finishRead=resolve)}''')
    shell=Path('app/static/index.html').read_text()
    block=shell.split('/* Server-Sent Events carry only small invalidation hints.',1)[1].split('</script>',1)[0]
    page.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
    indicator=page.locator('#console-sync-indicator')
    assert 'ainda não sincronizado' in indicator.inner_text()
    page.evaluate('''()=>stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',
      version:1,migration_project_id:null,topics:['queue']})''')
    page.wait_for_function('typeof finishRead === "function"')
    if switch_project:
        page.evaluate("window.raijinSelectedProjectId='3'")
    page.evaluate('finishRead({})')
    page.wait_for_function("document.querySelector('#console-sync-indicator').textContent.includes('atualizado há')")










def test_publication_during_failed_read_retries_after_backoff(page):
    page.evaluate('''()=>{window.now=Date.now();Date.now=()=>now;window.timers=new Map();let id=10000;
      const nativeSet=window.setTimeout,nativeClear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++id,fn),id):nativeSet(fn,ms,...args);
      window.clearTimeout=key=>timers.delete(key)||nativeClear(key);Math.random=()=>0;
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject,
        cached:apiReadCache.has('/api/operations?project_id=2')}))}''')
    script(page, 'console-panel-reads.js')
    install_routing(page)
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/operations',target:'#test-panel',
      asyncPreparation:true,managedRead:true,autoRetry:false,render:data=>$('#test-panel').textContent=data.value});
      window.raijinRefreshOperationsPanel=options=>reader.load(options);window.first=reader.load()}''')
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{window.publication=RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',migration_project_id:2}
    ],{view:'dashboard',projectId:'2',sourceId:''})}''')
    page.wait_for_timeout(25)
    page.evaluate("calls[0].reject(Object.assign(Error('indisponível'),{status:503}))")
    page.evaluate('Promise.all([first,publication])')
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('timers.size') == 1
    page.evaluate("apiReadCache.set('/api/operations?project_id=2',{pending:false})")
    page.evaluate('''()=>{now+=5001;const callback=[...timers.values()][0];timers.clear();callback()}''')
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[1].cached') is False
    page.evaluate("calls[1].resolve({value:'novo'})")
    page.wait_for_function("document.querySelector('#test-panel').textContent==='novo'")


def test_publication_during_backoff_is_not_lost_and_resets_cancel_it(page):
    page.evaluate('''()=>{window.now=Date.now();Date.now=()=>now;window.timers=new Map();let id=10000;
      const nativeSet=window.setTimeout,nativeClear=window.clearTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++id,fn),id):nativeSet(fn,ms,...args);
      window.clearTimeout=key=>timers.delete(key)||nativeClear(key);Math.random=()=>0;
      window.api=(path,options)=>new Promise((resolve,reject)=>calls.push({path,options,resolve,reject}))}''')
    script(page, 'console-panel-reads.js')
    install_routing(page)
    page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/operations',target:'#test-panel',
      asyncPreparation:true,managedRead:true,autoRetry:false,render:data=>$('#test-panel').textContent=data.value});
      window.raijinRefreshOperationsPanel=options=>reader.load(options);window.first=reader.load()}''')
    page.wait_for_function('calls.length===1')
    page.evaluate("calls[0].reject(Object.assign(Error('indisponível'),{status:503}))")
    assert page.evaluate('first') is False
    page.evaluate('''()=>RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',migration_project_id:2}
    ],{view:'dashboard',projectId:'2',sourceId:''})''')
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('timers.size') == 1
    first_timer = page.evaluate('[...timers.keys()][0]')
    page.evaluate('''()=>RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',migration_project_id:2}
    ],{view:'dashboard',projectId:'2',sourceId:''})''')
    assert page.evaluate('[...timers.keys()]') == [first_timer]
    page.evaluate('reader.reset()')
    assert page.evaluate('timers.size') == 0
    page.evaluate('''()=>{window.again=RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',migration_project_id:2}
    ],{view:'dashboard',projectId:'2',sourceId:''})}''')
    page.wait_for_function('calls.length===2')
    page.evaluate("calls[1].resolve({value:'novo'})")
    page.wait_for_function("document.querySelector('#test-panel').textContent==='novo'")


def test_publication_follow_up_is_cancelled_when_reader_is_reset(page):
    page.evaluate('''()=>{window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}))}''')
    script(page, 'console-panel-reads.js')
    install_routing(page)
    page.evaluate('''()=>{
      window.reader=RaijinPanelReads.create({path:'/api/operations',target:'#test-panel',
        asyncPreparation:true,managedRead:true,render:data=>$('#test-panel').textContent=data.value});
      window.raijinRefreshOperationsPanel=options=>{window.refreshEntered=true;return reader.load(options)};
      window.first=reader.load();
    }''')
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{window.publication=RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',migration_project_id:2}
    ],{view:'dashboard',projectId:'2',sourceId:''})}''')
    page.wait_for_function('window.refreshEntered === true')
    page.evaluate('reader.reset()')
    page.evaluate('Promise.all([first,publication])')
    page.evaluate("calls[0].resolve({value:'old'})")
    page.wait_for_timeout(50)
    assert page.evaluate('calls.length')==1
    assert page.locator('#test-panel').inner_text()=='Initial'


def test_light_source_publication_refreshes_only_its_selected_source(page):
    install_routing(page)
    page.evaluate('''() => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED', family:'source-summary-light', migration_project_id:2, source_id:65}
    ], {view:'migrations', projectId:'2', sourceId:'64'})''')
    assert page.evaluate('calls') == []
    page.evaluate('''() => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED', family:'source-summary-light', migration_project_id:2, source_id:64}
    ], {view:'migrations', projectId:'2', sourceId:'64'})''')
    assert page.evaluate('calls') == ['loadSummary']


def test_pipeline_publication_refreshes_only_selected_history_and_its_cached_pages(page):
    install_routing(page)
    page.evaluate('''() => {
      window.raijinRefreshPipelineHistory=async options=>{calls.push('history');window.historyOptions=options};
      for(const path of ['/api/sources/64/pipeline-history?limit=20',
        '/api/sources/64/pipeline-history?limit=20&after=next',
        '/api/sources/65/pipeline-history?limit=20','/api/sources/64/waves'])
        apiReadCache.set(path,{pending:false});
      const pub=(project,source)=>({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'pipeline-history',
        migration_project_id:project,source_id:source});
      return RaijinPublicationRefresh.refresh([pub(3,64),pub(2,65)],
        {view:'migrations',projectId:'2',sourceId:'64'});
    }''')
    assert page.evaluate('calls')==[]
    page.evaluate('''()=>RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'pipeline-history',migration_project_id:2,source_id:64},
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'pipeline-history',migration_project_id:2,source_id:64}
    ],{view:'migrations',projectId:'2',sourceId:'64'})''')
    assert page.evaluate('calls')==['history']
    assert page.evaluate('historyOptions.background') is True
    assert page.evaluate('[...apiReadCache.keys()]')==['/api/sources/65/pipeline-history?limit=20','/api/sources/64/waves']
    assert page.evaluate("RaijinPublicationRefresh.published('pipeline-history',{sourceId:'64'})")
    page.evaluate('''()=>RaijinPublicationRefresh.observe('/api/sources/64/pipeline-history?limit=20',
      {ok:true,headers:new Headers()})''')
    assert not page.evaluate("RaijinPublicationRefresh.published('pipeline-history',{sourceId:'64'})")


def test_project_cost_publication_refreshes_only_its_project_summary(page):
    install_routing(page)
    page.evaluate("""() => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'project-cost',migration_project_id:3,version:2},
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'project-cost',migration_project_id:2,version:1}
    ],{view:'migrations',projectId:'2',sourceId:'64'})""")
    assert page.evaluate('calls') == ['raijinRefreshProjectSummary']


def test_project_navigation_preserves_include_costs_and_requests_only_lightweight_fallback(page):
    page.route('http://raijin.test/', lambda route: route.fulfill(content_type='text/html', body='<div></div>'))
    page.goto('http://raijin.test/')
    page.evaluate("""() => {
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.operationalInventoryKnown=new Map();window.operationalDeliveryKnown=new Map();
      window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;
      window.projectScopedPath=p=>p;window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
      window.requests=[];window.fetch=async path=>{requests.push(path);return {ok:true,status:200,headers:new Headers(),
        json:async()=>({inventory:{objects:8,bytes:1024},cost:{one_time:2,currency:'BRL'}})}};
    }""")
    shell = Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    page.evaluate("api('/api/migration-projects/1/summary?include_costs=true')")
    assert page.evaluate("new URL(requests[0],location.origin).searchParams.get('include_costs')") == 'true'
    assert page.evaluate("new URL(requests[0],location.origin).searchParams.get('operational')") == 'true'


@pytest.mark.parametrize('code',['DATABASE_READ_TIMEOUT','DATABASE_READ_CANCELED'])
def test_database_failure_retains_data_without_replaying_statement(page,code):
    page.route('http://raijin.test/',lambda route:route.fulfill(content_type='text/html',body='<section><div id="panel"></div></section>'))
    page.goto('http://raijin.test/')
    page.clock.install()
    page.evaluate("""code=>{
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();
      window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;window.projectScopedPath=p=>p;
      window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
      window.apiErrorMessage=String;window.calls=0;window.selectedSource='';window.raijinSelectedProjectId='';
      window.fetch=async()=>++calls===2?new Response(JSON.stringify({code,detail:'Falha no banco'}),
          {status:503}):new Response(JSON.stringify({value:calls}));
    }""",code)
    shell=Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    script(page,'console-panel-reads.js')
    page.evaluate("""async()=>{
      window.reader=RaijinPanelReads.create({path:'/api/operations',target:'#panel',managedRead:true,
        asyncPreparation:true,render:data=>document.querySelector('#panel').textContent=data.value});
      await reader.load();await reader.load();
    }""")
    page.clock.fast_forward(310000)
    assert page.evaluate('calls')==2
    assert page.locator('#panel').inner_text()=='1'
    assert 'Falha no banco' in page.locator('[data-panel-read-error]').inner_text()
    assert page.evaluate('reader.load()')
    assert page.locator('#panel').inner_text()=='3'
    assert not page.locator('[data-panel-read-error]').count()


def test_bad_wave_page_does_not_replace_conditional_payload_or_stamp(page):
    page.route('http://raijin.test/',lambda route:route.fulfill(content_type='text/html',body='<div></div>'))
    page.goto('http://raijin.test/')
    shell=Path('app/static/index.html').read_text()
    script(page,'console-panel-reads.js')
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    result=page.evaluate("""async()=>{
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();
      window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;window.projectScopedPath=p=>p;
      const stamps=[],sent=[];
      window.showProjectionReadInfo=(path,r)=>stamps.push(r.status);
      window.fetch=async(path,options)=>{
        sent.push(options.headers.get('If-None-Match'));
        if(sent.length===3)return new Response(null,{status:304});
        const good=sent.length===1;
        return new Response(JSON.stringify([{id:good?11:9}]),{headers:{ETag:good?'good':'invalid'}});
      };
      const read=()=>api('/api/sources/24/waves?published_only=true&limit=1&after_id=10',
        {signal:new AbortController().signal,managedRead:true});
      await read();
      const failure=await read().catch(error=>error.retryable);
      const rows=await read();
      return [failure,rows,stamps,sent];
    }""")
    assert result==[False,[{'id':11}],[200,304],[None,'good','good']]


@pytest.mark.parametrize('phase',['headers','body'])
def test_canceled_wave_response_cannot_replace_mode_or_cache(page, phase):
    page.route('http://raijin.test/',lambda route:route.fulfill(content_type='text/html',body='<div></div>'))
    page.goto('http://raijin.test/')
    shell=Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    result=page.evaluate("""async phase=>{
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();
      window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;window.projectScopedPath=p=>p;
      window.RaijinWaveReadModes=new Map([['24',true]]);
      let notices=0;window.showProjectionReadInfo=()=>notices++;
      const c=new AbortController();
      window.fetch=async()=>{
        if(phase==='headers')c.abort();
        return {ok:true,status:200,headers:new Headers({'ETag':'old','X-Raijin-Waves-Read-Mode':'legacy'}),
          json:async()=>{c.abort();return []}};
      };
      const path='/api/sources/24/waves'+(phase==='headers'?'/heads':'?published_only=true');
      const error=await api(path,{signal:c.signal}).catch(e=>e.name);
      return [error,RaijinWaveReadModes.get('24'),apiConditionalCache.size,notices];
    }""",phase)
    assert result==['AbortError',True,0,0]


def test_api_preserves_projection_error_code_for_retry_policy(page):
    page.route('http://raijin.test/', lambda route: route.fulfill(content_type='text/html', body='<div></div>'))
    page.goto('http://raijin.test/')
    page.evaluate('''()=>{window.apiReadCache=new Map();window.apiConditionalCache=new Map();
      window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;window.projectScopedPath=p=>p;
      window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
      window.apiErrorMessage=value=>String(value);window.calls=0;
      window.fetch=async()=>{calls++;return new Response(JSON.stringify({detail:'Consolidador indisponível'}),
        {status:503,headers:{'X-Raijin-Error-Code':'PROJECTION_PREPARATION_UNAVAILABLE'}})};}''')
    shell=Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    script(page,'console-panel-reads.js')
    result=page.evaluate('''()=>{const c=new AbortController();return RaijinPanelReads.retryTransient(
      ()=>api('/api/operations',{signal:c.signal,managedRead:true}),c.signal)
      .catch(error=>({code:error.code,message:error.message,calls}));}''')
    assert result=={'code':'PROJECTION_PREPARATION_UNAVAILABLE','message':'Consolidador indisponível','calls':1}


def test_project_waiting_does_not_forget_known_delivery(page):
    page.route('http://raijin.test/', lambda route: route.fulfill(content_type='text/html', body='<div></div>'))
    page.goto('http://raijin.test/')
    page.evaluate('''() => {
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();
      window.operationalInventoryKnown=new Map([['project:1',true]]);window.operationalDeliveryKnown=new Map([['project:1',true]]);
      window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;window.projectScopedPath=p=>p;
      window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
      window.fetch=async()=>new Response(JSON.stringify({raijin_async_read:{state:'WAITING',retry_after_seconds:5}}),
        {status:202,headers:{'X-Raijin-Async-State':'WAITING'}});
    }''')
    shell = Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    page.evaluate("api('/api/migration-projects/1/summary?include_costs=true',{managedRead:true})")
    assert page.evaluate("operationalInventoryKnown.get('project:1')") is True
    assert page.evaluate("operationalDeliveryKnown.get('project:1')") is True


def test_source_catalog_revision_changes_only_after_relevant_successful_mutations(page):
    page.route('http://raijin.test/', lambda route: route.fulfill(content_type='text/html', body='<div></div>'))
    page.goto('http://raijin.test/')
    page.evaluate('''() => {
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.operationalInventoryKnown=new Map();
      window.operationalDeliveryKnown=new Map();window.sourceCatalogRevision=0;
      window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;window.projectScopedPath=p=>p;
      window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;window.consoleCsrfToken=()=>'';
      window.fetch=async()=>new Response('{}',{status:200,headers:{'Content-Type':'application/json'}});
    }''')
    shell=Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    page.evaluate("api('/api/sources/1',{method:'PUT'})")
    assert page.evaluate('sourceCatalogRevision') == 1
    page.evaluate("api('/api/console-presence/heartbeat',{method:'POST'})")
    assert page.evaluate('sourceCatalogRevision') == 1
    page.evaluate("fetch=async()=>new Response('erro',{status:500});api('/api/sources/1',{method:'DELETE'}).catch(()=>{})")
    assert page.evaluate('sourceCatalogRevision') == 1


def test_api_explicit_long_read_does_not_disable_default_deadline(page):
    page.route('http://raijin.test/', lambda route: route.fulfill(content_type='text/html', body='<div></div>'))
    page.goto('http://raijin.test/')
    page.evaluate("""() => {
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.operationalInventoryKnown=new Map();window.operationalDeliveryKnown=new Map();
      window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;
      window.projectScopedPath=p=>p;window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
      window.delays=[];const original=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>{delays.push(ms);return original(fn,ms,...args)};
      window.requests=[];window.fetch=async(path,options)=>{requests.push({path,options});return {ok:true,status:200,headers:new Headers(),json:async()=>({items:[]})}};
    }""")
    shell = Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    page.evaluate("api('/api/test/long',{readTimeoutMs:0})")
    assert 30000 not in page.evaluate('delays')
    page.evaluate("api('/api/test/default')")
    assert 30000 in page.evaluate('delays')
    page.evaluate("delays.length=0;api('/api/migration-projects/1/waves',{signal:new AbortController().signal})")
    assert 30000 not in page.evaluate('delays')
    assert page.evaluate("new URL(requests.at(-1).path,location.origin).searchParams.get('operational')") == 'true'
    page.evaluate("delays.length=0;api('/api/migration-projects/1/waves')")
    assert 30000 in page.evaluate('delays')  # Only the cancellable UI reader opts in.
    page.evaluate("api('/api/operations',{managedRead:true})")
    assert page.evaluate("new URL(requests.at(-1).path,location.origin).searchParams.get('managed_read')") == 'true'
    assert not page.evaluate("Object.hasOwn(requests.at(-1).options,'managedRead')")
    page.evaluate("api('/api/sources/7/summary?operational=true',{managedRead:true})")
    assert page.evaluate("new URL(requests.at(-1).path,location.origin).searchParams.get('managed_read')") == 'true'


def test_source_summary_cancels_old_context_and_caches_only_completed_response(page):
    shell=Path('app/static/index.html').read_text()
    start=shell.index('let sourceSummaryController=null;')
    page.evaluate('''() => {
      window.API_READ_CACHE_MS=5000;window.projectScopedPath=p=>p;window.reads=[];
      window.api=(path,options)=>{reads.push({path,options});return new Promise(resolve=>window['finish'+reads.length]=resolve)};
    }''')
    script(page,'console-panel-reads.js')
    page.add_script_tag(content=shell[start:shell.index('async function loadSummary(){',start)])
    page.evaluate("() => {window.old=readOperationalSourceSummary('64').catch(error=>error.name)}")
    page.wait_for_function('reads.length===1')
    page.evaluate("() => {selectedSource='65';document.dispatchEvent(new Event('raijin:source-changed'));window.current=readOperationalSourceSummary('65')}")
    page.wait_for_function('reads.length===2')
    assert page.evaluate('reads[0].options.signal.aborted')
    assert page.evaluate('old') == 'AbortError'
    page.evaluate("finish2({inventory_cached:true});current")
    assert page.evaluate("apiReadCache.has('/api/sources/65/summary?operational=true')")
    assert page.evaluate("sourceSummaryPresentation('65','2').inventory_cached")
    page.evaluate("document.dispatchEvent(new Event('raijin:project-changed'))")
    assert page.evaluate("(()=>{try{sourceSummaryPresentation('65','2');return false}catch(e){return e.name==='AbortError'}})()")
    page.evaluate('finish1({inventory_cached:false})')
    assert not page.evaluate("apiReadCache.has('/api/sources/64/summary?operational=true')")


def test_source_summary_does_not_cache_waiting_response(page):
    page.route('http://raijin.test/',lambda route:route.fulfill(content_type='text/html',body='<div></div>'))
    page.goto('http://raijin.test/')
    page.evaluate('''() => {
      window.selectedSource='64';window.raijinSelectedProjectId='2';
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.operationalInventoryKnown=new Map([['64',true]]);window.operationalDeliveryKnown=new Map();
      window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;
      window.projectScopedPath=p=>p;window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
      window.timers=new Map();let next=1000000;const original=setTimeout,clear=clearTimeout;Math.random=()=>0;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,{fn,ms}),next):original(fn,ms,...args);
      window.clearTimeout=id=>timers.has(id)?timers.delete(id):clear(id);
      window.fetches=0;window.fetch=async()=>++fetches===1
        ?new Response(JSON.stringify({raijin_async_read:{state:'WAITING',retry_after_seconds:5}}),{status:202,headers:{'X-Raijin-Async-State':'WAITING'}})
        :new Response(JSON.stringify({inventory_cached:true,objects:5}),{status:200,headers:{'Content-Type':'application/json'}});
    }''')
    shell=Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    script(page,'console-panel-reads.js')
    start=shell.index('let sourceSummaryController=null;')
    page.add_script_tag(content=shell[start:shell.index('async function loadSummary(){',start)])
    page.evaluate("() => {window.result=readOperationalSourceSummary('64')}")
    page.wait_for_function('fetches===1 && [...timers.values()].some(t=>t.ms===5000)')
    assert not page.evaluate("apiReadCache.has('/api/sources/64/summary?operational=true')")
    page.evaluate('''() => {const [id,item]=[...timers.entries()].find(([_id,t])=>t.ms===5000);timers.delete(id);item.fn()}''')
    assert page.evaluate('result') == {'inventory_cached':True,'objects':5}
    assert page.evaluate("apiReadCache.has('/api/sources/64/summary?operational=true')")


def test_source_summary_marks_only_read_failures_for_retry(page):
    shell=Path('app/static/index.html').read_text()
    page.evaluate('''()=>{
      window.selectedSource='64';window.raijinSelectedProjectId='2';
      window.error=Object.assign(Error('indisponível'),{status:503});
      window.RaijinPanelReads={fetchLong:async()=>{throw error}};
    }''')
    start=shell.index('let sourceSummaryController=null;')
    page.add_script_tag(content=shell[start:shell.index('async function loadSummary(){',start)])
    assert page.evaluate("readOperationalSourceSummary('64').catch(e=>sourceSummaryReadFailures.has(e))") is True


@pytest.mark.parametrize('stage',['queued','reading','waiting'])
def test_source_summary_leaving_migrations_releases_capacity_and_fences_reentry(page, stage):
    shell=Path('app/static/index.html').read_text()
    script(page,'console-panel-reads.js')
    page.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend','<section id="view-migrations" class="active"><div id="source-summary">Anterior</div></section>');
      window.api=(path,{signal})=>new Promise(resolve=>calls.push({path,signal,resolve}));
      window.projectScopedPath=p=>p;window.API_READ_CACHE_MS=5000;
      window.start=path=>RaijinPanelReads.fetchLong(path,{signal:new AbortController().signal});
      window.switchView=active=>{
        $('#view-migrations').classList.toggle('active',active);
        document.dispatchEvent(new Event('raijin:view-changed'));
      };
      window.loadSummary=async()=>{
        const data=await readOperationalSourceSummary('64');
        $('#source-summary').textContent=data.name;
      };
    }""")
    start=shell.index('let sourceSummaryController=null;')
    page.add_script_tag(content=shell[start:shell.index('async function loadSummary(){',start)])
    start=shell.index('  const loadSummaryUncoalesced=loadSummary;')
    page.add_script_tag(content=shell[start:shell.index('  /* Keep every wave action',start)])
    page.evaluate("""stage=>{
      window.busy=start('/shared');
      if(stage==='queued')window.other=start('/other');
      window.old=loadSummary();loadSummary();
    }""",stage)
    page.wait_for_function('calls.length===2')
    if stage=='waiting':
        page.evaluate("calls[1].resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:60}})")
    page.evaluate("""stage=>{
      switchView(false);
      if(stage==='queued')calls[1].resolve({});
      window.queue=start('/queue');
    }""",stage)
    page.wait_for_function("calls.length===3 && calls[2].path==='/queue'")
    assert page.evaluate('old') is False
    assert page.evaluate('loadSummary()') is False
    assert page.evaluate('calls[0].signal.aborted') is False
    page.evaluate("""()=>{calls[2].resolve({});switchView(true);window.fresh=loadSummary()}""")
    page.wait_for_function('calls.length===4')
    page.evaluate("""async()=>{
      calls[3].resolve({name:'Atual'});await fresh;
      calls[1].resolve({name:'Atrasada'});calls[0].resolve({});await busy;
    }""")
    assert page.locator('#source-summary').inner_text()=='Atual'
    assert page.evaluate('calls.length')==4


def test_source_summary_coalesces_same_context_and_warns_only_after_two_minutes(page):
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  const loadSummaryUncoalesced=loadSummary;')
    page.evaluate('''() => {
      document.body.insertAdjacentHTML('beforeend','<section id="view-migrations" class="active"><div id="source-summary">Anterior</div></section>');
      window.timers=new Map();let next=0;
      window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);
      window.reads=0;window.finishes=[];window.sourceSummaryController=null;
      window.loadSummary=()=>{reads++;sourceSummaryController=new AbortController();return new Promise(resolve=>finishes.push(resolve))};
      document.addEventListener('raijin:source-changed',()=>sourceSummaryController?.abort());
    }''')
    page.add_script_tag(content=shell[start:shell.index('  /* Keep every wave action',start)])
    page.evaluate('() => {loadSummary();loadSummary();loadSummary()}')
    assert page.evaluate('reads') == 1
    assert page.locator('.source-summary-read-progress').count() == 0
    page.evaluate('[...timers.values()].find(t=>t.ms===120000).fn()')
    assert 'ainda está sendo carregado' in page.locator('.source-summary-read-progress').inner_text()
    page.evaluate("window.raijinLocale=()=> 'en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'still loading' in page.locator('.source-summary-read-progress').inner_text()
    page.evaluate('[...timers.values()].find(t=>t.ms===300000).fn()')
    assert 'still pending' in page.locator('.source-summary-read-progress').inner_text()
    assert page.evaluate('reads') == 1
    assert page.locator('#source-summary').inner_text() == 'Anterior'
    page.evaluate('finishes.shift()()')
    page.wait_for_function('reads===2')
    page.evaluate('finishes.shift()()')


def test_source_summary_recovers_after_transient_error_without_sse(page):
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  const loadSummaryUncoalesced=loadSummary;')
    page.evaluate('''()=>{
      document.body.insertAdjacentHTML('beforeend','<section id="view-migrations" class="active"><div id="source-summary">Anterior</div></section>');
      window.timers=new Map();let next=0;Math.random=()=>0;
      window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);
      window.reads=0;window.sourceSummaryController=null;window.sourceSummaryReadFailures=new WeakSet();
      window.loadSummary=async()=>{reads++;sourceSummaryController=new AbortController();
        if(reads===1){const error=Object.assign(Error('temporário'),{status:503});sourceSummaryReadFailures.add(error);throw error}$('#source-summary').textContent='Atualizado'};
    }''')
    page.add_script_tag(content=shell[start:shell.index('  /* Keep every wave action',start)])
    page.evaluate('loadSummary().catch(()=>{})')
    assert page.locator('#source-summary').inner_text()=='Anterior'
    assert page.evaluate('[...timers.values()].some(t=>t.ms===5000)')
    page.evaluate('''()=>{const [id,item]=[...timers.entries()].find(([,t])=>t.ms===5000);timers.delete(id);item.fn()}''')
    page.wait_for_function("document.querySelector('#source-summary').textContent==='Atualizado'")
    assert page.evaluate('reads')==2


def test_source_summary_explicit_failure_cancels_retry_and_preserves_data(page):
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  const loadSummaryUncoalesced=loadSummary;')
    page.evaluate('''()=>{document.body.insertAdjacentHTML('beforeend',
        '<section id="view-migrations" class="active"><div id="source-summary">Anterior</div></section>');
      window.timers=new Map();let next=0;Math.random=()=>0;
      window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);
      window.reads=0;window.mode='transient';window.sourceSummaryController=null;window.sourceSummaryReadFailures=new WeakSet();
      window.loadSummary=async()=>{reads++;sourceSummaryController=new AbortController();
        const error=Object.assign(Error('indisponível'),{status:503,
          code:mode==='fatal'?'PROJECTION_PREPARATION_UNAVAILABLE':''});sourceSummaryReadFailures.add(error);throw error};}''')
    page.add_script_tag(content=shell[start:shell.index('  /* Keep every wave action',start)])
    page.evaluate('loadSummary().catch(()=>{})')
    assert page.evaluate('[...timers.values()].some(t=>t.ms===5000)')
    page.evaluate("mode='fatal';loadSummary().catch(()=>{})")
    assert not page.evaluate('[...timers.values()].some(t=>t.ms===5000)')
    assert page.locator('#source-summary').inner_text()=='Anterior'
    assert page.evaluate('reads')==2


def test_source_summary_retry_is_cancelled_on_source_change(page):
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  const loadSummaryUncoalesced=loadSummary;')
    page.evaluate('''()=>{
      document.body.insertAdjacentHTML('beforeend','<section id="view-migrations" class="active"><div id="source-summary">Anterior</div></section>');
      window.timers=new Map();let next=0;Math.random=()=>0;
      window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);
      window.reads=0;window.sourceSummaryController=null;window.sourceSummaryReadFailures=new WeakSet();
      window.loadSummary=async()=>{reads++;sourceSummaryController=new AbortController();const error=Object.assign(Error('temporário'),{status:503});sourceSummaryReadFailures.add(error);throw error};
    }''')
    page.add_script_tag(content=shell[start:shell.index('  /* Keep every wave action',start)])
    page.evaluate('loadSummary().catch(()=>{})')
    assert page.evaluate('[...timers.values()].some(t=>t.ms===5000)')
    page.evaluate("selectedSource='65';document.dispatchEvent(new CustomEvent('raijin:source-changed'))")
    assert not page.evaluate('[...timers.values()].some(t=>t.ms===5000)')
    assert page.evaluate('reads')==1


def test_source_summary_failure_coalesces_pending_refresh_with_backoff(page):
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  const loadSummaryUncoalesced=loadSummary;')
    page.evaluate('''()=>{
      document.body.insertAdjacentHTML('beforeend','<section id="view-migrations" class="active"><div id="source-summary">Anterior</div></section>');
      window.timers=new Map();let next=0;Math.random=()=>0;
      window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);
      window.reads=0;window.sourceSummaryController=null;window.sourceSummaryReadFailures=new WeakSet();
      window.loadSummary=()=>{reads++;sourceSummaryController=new AbortController();return new Promise((_,reject)=>window.failRead=()=>{
        const error=Object.assign(Error('temporário'),{status:503});sourceSummaryReadFailures.add(error);reject(error)})};
    }''')
    page.add_script_tag(content=shell[start:shell.index('  /* Keep every wave action',start)])
    page.evaluate('''()=>{window.first=loadSummary().catch(()=>{});loadSummary().catch(()=>{});failRead();return first}''')
    assert page.evaluate('reads')==1
    assert page.evaluate('[...timers.values()].filter(t=>t.ms===5000).length')==1


def test_old_source_summary_completion_does_not_clear_new_retry(page):
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  const loadSummaryUncoalesced=loadSummary;')
    page.evaluate('''()=>{
      document.body.insertAdjacentHTML('beforeend','<section id="view-migrations" class="active"><div id="source-summary">Anterior</div></section>');
      window.timers=new Map();let next=0;Math.random=()=>0;
      window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);
      window.reads=0;window.sourceSummaryController=null;window.sourceSummaryReadFailures=new WeakSet();
      window.loadSummary=()=>{reads++;sourceSummaryController=new AbortController();
        if(reads===1)return new Promise(resolve=>window.finishOld=resolve);
        const error=Object.assign(Error('temporário'),{status:503});sourceSummaryReadFailures.add(error);return Promise.reject(error)};
    }''')
    page.add_script_tag(content=shell[start:shell.index('  /* Keep every wave action',start)])
    page.evaluate('''()=>{window.old=loadSummary();selectedSource='65';document.dispatchEvent(new CustomEvent('raijin:source-changed'));
      return loadSummary().catch(()=>{})}''')
    assert page.evaluate('[...timers.values()].some(t=>t.ms===5000)')
    page.evaluate('finishOld();old')
    assert page.evaluate('[...timers.values()].some(t=>t.ms===5000)')
    assert page.evaluate('reads')==2


def test_source_summary_render_error_is_not_retried_as_network_failure(page):
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  const loadSummaryUncoalesced=loadSummary;')
    page.evaluate('''()=>{
      document.body.insertAdjacentHTML('beforeend','<section id="view-migrations" class="active"><div id="source-summary">Anterior</div></section>');
      window.timers=new Map();let next=0;Math.random=()=>0;
      window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);
      window.sourceSummaryController=null;window.sourceSummaryReadFailures=new WeakSet();
      window.loadSummary=async()=>{sourceSummaryController=new AbortController();throw TypeError('renderização inválida')};
    }''')
    page.add_script_tag(content=shell[start:shell.index('  /* Keep every wave action',start)])
    page.evaluate('loadSummary().catch(()=>{})')
    assert not page.evaluate('[...timers.values()].some(t=>t.ms===5000)')


def test_source_summary_retry_waits_for_tab_visibility(page):
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  const loadSummaryUncoalesced=loadSummary;')
    page.evaluate('''()=>{
      document.body.insertAdjacentHTML('beforeend','<section id="view-migrations" class="active"><div id="source-summary">Anterior</div></section>');
      window.timers=new Map();let next=0;Math.random=()=>0;
      window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);
      window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      window.reads=0;window.sourceSummaryController=null;window.sourceSummaryReadFailures=new WeakSet();
      window.loadSummary=async()=>{reads++;sourceSummaryController=new AbortController();
        if(reads===1){const error=Object.assign(Error('temporário'),{status:503});sourceSummaryReadFailures.add(error);throw error}
        $('#source-summary').textContent='Atualizado'};
    }''')
    page.add_script_tag(content=shell[start:shell.index('  /* Keep every wave action',start)])
    page.evaluate('loadSummary().catch(()=>{})')
    page.evaluate('''()=>{hiddenState=true;const [id,item]=[...timers.entries()].find(([,t])=>t.ms===5000);
      timers.delete(id);item.fn()}''')
    assert page.evaluate('reads')==1
    assert page.locator('#source-summary').inner_text()=='Anterior'
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_function("document.querySelector('#source-summary').textContent==='Atualizado'")
    assert page.evaluate('reads')==2


def test_source_summary_retry_does_not_query_hidden_migration_view(page):
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  const loadSummaryUncoalesced=loadSummary;')
    page.evaluate('''()=>{
      document.body.insertAdjacentHTML('beforeend','<section id="view-migrations" class="active"><div id="source-summary">Anterior</div></section>');
      window.timers=new Map();let next=0;Math.random=()=>0;
      window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);
      window.reads=0;window.sourceSummaryController=null;window.sourceSummaryReadFailures=new WeakSet();
      window.loadSummary=async()=>{reads++;sourceSummaryController=new AbortController();
        if(reads===1){const error=Object.assign(Error('temporário'),{status:503});sourceSummaryReadFailures.add(error);throw error}
        $('#source-summary').textContent='Atualizado'};
    }''')
    page.add_script_tag(content=shell[start:shell.index('  /* Keep every wave action',start)])
    page.evaluate('loadSummary().catch(()=>{})')
    page.evaluate('''()=>{document.querySelector('#view-migrations').classList.remove('active');
      const [id,item]=[...timers.entries()].find(([,t])=>t.ms===5000);timers.delete(id);item.fn()}''')
    assert page.evaluate('reads')==1
    page.evaluate("document.querySelector('#view-migrations').classList.add('active');loadSummary()")
    page.wait_for_function("document.querySelector('#source-summary').textContent==='Atualizado'")
    assert page.evaluate('reads')==2


def test_managed_http_pending_is_retried_without_false_error_or_losing_data(page):
    page.route('http://raijin.test/', lambda route: route.fulfill(content_type='text/html', body='<div id="panel">anterior</div>'))
    page.goto('http://raijin.test/')
    page.evaluate('''() => {
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.operationalInventoryKnown=new Map();window.operationalDeliveryKnown=new Map();
      window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;
      window.projectScopedPath=p=>p;window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
      window.requests=[];window.timers=new Map();let timerId=1000000;const original=setTimeout,clear=clearTimeout;Math.random=()=>0;
      window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++timerId,{fn,ms}),timerId):original(fn,ms,...args);
      window.clearTimeout=id=>timers.has(id)?timers.delete(id):clear(id);
      window.fetch=async path=>{requests.push(path);return requests.length===1
        ? new Response(JSON.stringify({raijin_async_read:{state:'WAITING',retry_after_seconds:5}}),{status:202,headers:{'X-Raijin-Async-State':'WAITING'}})
        : new Response(JSON.stringify({value:'atualizado'}),{status:200,headers:{'Content-Type':'application/json'}})};
    }''')
    shell=Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    script(page,'console-panel-reads.js')
    page.evaluate('''() => {window.reader=RaijinPanelReads.create({path:'/api/operations',target:'#panel',
      asyncPreparation:true,managedRead:true,render:data=>document.querySelector('#panel').textContent=data.value});reader.load()}''')
    page.wait_for_function('requests.length===1 && [...timers.values()].some(t=>t.ms===5000)')
    assert page.locator('#panel').inner_text()=='anterior'
    assert page.locator('[data-panel-read-error]').count()==0
    page.evaluate('''() => {const [id,item]=[...timers.entries()].find(([_id,t])=>t.ms===5000);timers.delete(id);item.fn()}''')
    page.wait_for_function("document.querySelector('#panel').textContent==='atualizado'")
    assert page.evaluate('requests.length')==2
    assert page.evaluate("new URL(requests[0],location.origin).searchParams.get('managed_read')")=='true'


@pytest.mark.parametrize('state,label', [('PREPARING', 'custos em preparação'), ('UNAVAILABLE', 'custos indisponíveis'), ('DISABLED', 'custos desabilitados'),
    ('STALE', 'estimativa anterior preservada'), ('AVAILABLE', 'acumulado do projeto')])
def test_project_cost_card_keeps_currency_and_explicit_availability(page, state, label):
    shell = Path('app/static/index.html').read_text()
    start = shell.index('    async function show(){projectSummaryReadController')
    function = shell[start:shell.index('\n', start)]
    retainer = shell[shell.index('    let projectSummaryCache=null;'):shell.index('    function projectStatusTooltip(')]
    page.set_content('<div id="project-summary"></div>')
    page.evaluate("""state => {
      window.summary=document.querySelector('#project-summary');window.projectSummaryReadController=null;window.selected=()=> '1';
      window.button=()=>({disabled:false});window.syncSourceCreationProjectState=()=>{};
      window.fmt=String;window.duration=String;window.escape=String;window.money=(value,currency)=>`${value} ${currency}`;
      window.projectStatusTone=()=> 'neutral';window.projectStatusTooltip=()=>'';window.raijinLocale=()=> 'pt-BR';
      window.projectSizePair=()=>({done:1,total:2,unit:'GB'});
      window.projectCostData={id:1,name:'Project A',status:'READY',source_count:1,waves:{total:3},
        inventory:{objects:8,bytes:1024},cost:{one_time:12,currency:'BRL',complete:true},cost_read_model:{availability:state}};
      window.api=async(path,options)=>{window.projectSummaryRequest={path,options};return structuredClone(projectCostData)};
    }""", state)
    script(page,'console-panel-reads.js')
    page.add_script_tag(content=retainer+'\n'+function)
    page.evaluate('show()')
    assert 'operational=true' in page.evaluate('projectSummaryRequest.path')
    assert page.evaluate('projectSummaryRequest.options.managedRead')
    assert page.locator('.migration-project-cost-value').inner_text() == '12 BRL'
    assert label in page.locator('.migration-project-cost-value').locator('..').inner_text()
    if state == 'UNAVAILABLE':
        page.evaluate("projectCostData.cost_read_model.reason_codes=['PROJECT_COST_READ_FAILED'];show()")
        assert 'falha na leitura de custos' in page.locator('.migration-project-cost-value').locator('..').inner_text()
        page.evaluate('delete projectCostData.cost_read_model.reason_codes;show()')
    page.evaluate("""() => {
      const help=summary.querySelector('.migration-project-state-help');help.dataset.sentinel='keep';help.focus();
      projectCostData.read_model={version:20,computed_at:'2026-12-03T11:00:00Z'};
      projectCostData.cost_read_model.version=21;return show();
    }""")
    assert page.locator('.migration-project-state-help[data-sentinel=keep]:focus').count() == 1
    page.evaluate("projectCostData.cost={one_time:13,currency:'GBP'};show()")
    assert page.locator('.migration-project-cost-value').inner_text() == '13 GBP'
    assert page.locator('.migration-project-state-help[data-sentinel=keep]').count() == 0
    page.evaluate("api=async()=>{throw Error('Temporary read failure')};show().catch(()=>{})")
    assert page.locator('.migration-project-cost-value').inner_text() == '13 GBP'


def test_publications_filter_individual_scopes_and_only_invalidate_their_own_api_cache(page):
    install_routing(page)
    page.evaluate("""() => {
      apiReadCache.set('/api/transfer-queue',{pending:false});
      apiReadCache.set('/api/deep-audits?project_id=2',{pending:false});
      apiReadCache.set('/api/transfer-queue?project_id=3',{pending:true});
      const publication=(family,project,source)=>({kind:'CONSOLE_PROJECTION_PUBLISHED',family,migration_project_id:project,source_id:source});
      return RaijinPublicationRefresh.refresh([
        publication('transfer-queue',null),publication('transfer-queue',null),publication('transfer-queue',2),publication('deep-audits',3),
        publication('executive',2),publication('source-report',2,64),publication('active-operations',null)
      ],{view:'queue',projectId:'2',sourceId:'64'});
    }""")
    assert page.evaluate("calls") == ["loadTransferQueuePanel", "refreshActiveOperations"]
    assert page.evaluate("[...apiReadCache.keys()]") == ["/api/deep-audits?project_id=2", "/api/transfer-queue?project_id=3"]
    page.evaluate("""() => {
      calls.length=0;
      const hints=[{kind:'CONSOLE_PROJECTION_PUBLISHED',family:'source-summary',migration_project_id:2,source_id:65},
        {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'source-summary',migration_project_id:3,source_id:64}];
      return RaijinPublicationRefresh.refresh(hints,{view:'migrations',projectId:'2',sourceId:'64'});
    }""")
    assert page.evaluate("calls") == []  # do not combine project from one hint with source from another
    page.evaluate("""() => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'waves',migration_project_id:2,source_id:65}
    ],{view:'migrations',projectId:'2',sourceId:'64'})""")
    assert page.evaluate("calls") == ["raijinRefreshProjectWaves"]


def test_published_mode_is_scoped_and_only_a_successful_legacy_read_reverts_it(page):
    install_routing(page)
    page.evaluate("""() => {
      const read=state=>({ok:true,headers:new Headers(state?{'X-Raijin-Read-State':state}:{})});
      const mode=RaijinPublicationRefresh;
      mode.observe('/api/transfer-queue',read('STALE'));
      window.projectTwo=mode.published('transfer-queue',{projectId:'2'});
      window.projectThree=mode.published('transfer-queue',{projectId:'3'});
      mode.observe('/api/transfer-queue',{ok:false,headers:new Headers()});
      window.afterFailure=mode.published('transfer-queue',{projectId:'2'});
      mode.observe('/api/transfer-queue',read(null));
      window.afterRollback=mode.published('transfer-queue',{projectId:'2'});
      mode.observe('/api/sources/64/waves',read('AVAILABLE'));
      mode.observe('/api/sources/64/waves/heads',read(null));
      window.headDoesNotDemote=mode.published('waves',{sourceId:'64'});
    }""")
    assert page.evaluate("[projectTwo,projectThree,afterFailure,afterRollback,headDoesNotDemote]") == [True,True,True,False,True]


def test_global_alert_publication_refreshes_the_ticker_without_fallback_poll_throttling(page):
    install_routing(page)
    page.evaluate("""() => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operational-alerts',version:7,migration_project_id:null}
    ],{view:'migrations',projectId:'2',sourceId:'64'})""")
    assert page.evaluate("calls") == ["refreshOperationalMessages"]


def test_operations_publication_refreshes_global_queue_cards_and_domain_hints_wait(page):
    install_routing(page)
    page.evaluate("""() => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',version:7,migration_project_id:2},
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',version:8,migration_project_id:3},
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',version:9,migration_project_id:null}
    ],{view:'queue',projectId:'2',sourceId:'64'})""")
    assert page.evaluate("calls") == ["raijinRefreshOperationsPanel"]
    assert page.evaluate("RaijinPublicationRefresh.published('operations',{projectId:2})")
    assert page.evaluate("RaijinPublicationRefresh.published('operations',{projectId:null})")
    shell = Path("app/static/index.html").read_text()
    block = shell.split("/* Server-Sent Events carry only small invalidation hints.", 1)[1].split("</script>", 1)[0]
    page.add_script_tag(content="/* Server-Sent Events carry only small invalidation hints."+block)
    page.evaluate("calls.length=0;stream.emit({kind:'OBJECT_UPDATED',topics:['operations'],migration_project_id:2})")
    page.wait_for_timeout(450)
    assert "loadCoreHealth" not in page.evaluate("calls")
    # Reconnect is a resync, not a domain hint: it still refreshes all visible
    # core data in case a publication was missed while the stream was down.
    page.evaluate("calls.length=0;stream.emit({kind:'READY_SYNC',topics:['operations']})")
    page.wait_for_timeout(450)
    assert "loadCoreHealth" in page.evaluate("calls")


def test_stream_ready_after_disconnect_recovers_panels_and_evidence_modals(page):
    install_routing(page)
    page.evaluate('''() => {
      for(const [name,label] of [['RaijinCostModal','cost'],['RaijinWaveReportPublication','wave'],
        ['RaijinSourceCompletionPublication','completion']])
        window[name]={publication:change=>calls.push(label+':'+change.kind)};
    }''')
    shell = Path('app/static/index.html').read_text()
    block = shell.split('/* Server-Sent Events carry only small invalidation hints.', 1)[1].split('</script>', 1)[0]
    page.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
    page.evaluate('stream.listeners.ready();stream.onerror();calls.length=0;stream.listeners.ready()')
    page.wait_for_function("calls.includes('loadCoreHealth')")
    assert page.evaluate('raijinOperationalStream') == 'connected'
    assert page.evaluate("calls.filter(value=>value==='cost:RESYNC').length") == 1
    assert page.evaluate("calls.filter(value=>value==='wave:RESYNC').length") == 1
    assert page.evaluate("calls.filter(value=>value==='completion:RESYNC').length") == 1
    assert 'invalidate-all' in page.evaluate('calls')


@pytest.mark.parametrize('selected', ['64', ''])
def test_stream_reconnect_refreshes_only_selected_pipeline_history(page, selected):
    install_routing(page)
    page.evaluate('''()=>{
      document.querySelector('#view-queue').classList.remove('active');
      document.body.insertAdjacentHTML('beforeend','<div id="view-migrations" class="view active"></div>');
      window.raijinRefreshPipelineHistory=async options=>calls.push(['history',selectedSource,options.background]);
    }''')
    shell=Path('app/static/index.html').read_text()
    block=shell.split('/* Server-Sent Events carry only small invalidation hints.',1)[1].split('</script>',1)[0]
    page.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
    page.evaluate('(selected)=>{selectedSource=selected}', selected)
    page.evaluate('stream.onerror();stream.listeners.ready()')
    page.wait_for_function("calls.includes('invalidate-all')")
    if selected:
        page.wait_for_function("calls.some(item=>Array.isArray(item)&&item[0]==='history')")
    assert page.evaluate("calls.filter(item=>Array.isArray(item)&&item[0]==='history')") == (
        [['history','64',True]] if selected else [])


@pytest.mark.parametrize('reconnect,publication',[(False,False),(True,False),(False,True),(True,True),(False,'overflow'),(True,'fallback')])
def test_history_only_rechecks_pending_read_after_stream_gap_or_publication(page,reconnect,publication):
    install_routing(page)
    script(page,'console-panel-reads.js')
    page.evaluate('''()=>{
      $('#view-queue').classList.remove('active');
      document.body.insertAdjacentHTML('beforeend','<div id="view-migrations" class="view active"></div>');
      window.reads=[];
      window.api=()=>new Promise(resolve=>reads.push(resolve));
      const reader=RaijinPanelReads.create({path:'/api/sources/64/pipeline-history',
        target:'#test-panel',asyncPreparation:true,render:data=>$('#test-panel').textContent=data.value});
      window.raijinRefreshPipelineHistory=options=>{calls.push('history');return reader.load(options)};
      reader.load();
    }''')
    page.wait_for_function('reads.length===1')
    shell=Path('app/static/index.html').read_text()
    block=shell.split('/* Server-Sent Events carry only small invalidation hints.',1)[1].split('</script>',1)[0]
    page.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
    if publication=='fallback':
        page.evaluate("stream.onerror();stream.emit({kind:'RESYNC',topics:['waves']})")
        page.wait_for_function("calls.includes('history')",timeout=3000)
        page.evaluate("calls.length=0")
    page.evaluate('reconnect=>{if(reconnect)stream.onerror();stream.listeners.ready()}',reconnect)
    if publication=='overflow':
        page.evaluate("""()=>{for(let id=1;id<=257;id++)stream.emit({
          kind:'CONSOLE_PROJECTION_PUBLISHED',family:'pipeline-history',source_id:id,migration_project_id:2})}""")
    elif publication is True:
        page.evaluate("stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'pipeline-history',source_id:64,migration_project_id:2})")
    page.wait_for_function("calls.includes('history')",timeout=3000)
    assert page.evaluate('reads.length')==1
    page.evaluate("reads[0]({value:'original'})")
    page.wait_for_function("$('#test-panel').textContent==='original'")
    if reconnect or publication:
        page.wait_for_function('reads.length===2',timeout=2000)
        page.evaluate("reads[1]({value:'novo'})")
        page.wait_for_function("$('#test-panel').textContent==='novo'")
    assert page.evaluate('reads.length')==1+int(bool(reconnect or publication))
    assert page.evaluate("calls.filter(item=>item==='history').length")==1


def test_history_gap_survives_ordinary_ready_during_spacing(page):
    install_routing(page)
    page.clock.install()
    page.evaluate("""()=>{
      $('#view-queue').classList.remove('active');
      document.body.insertAdjacentHTML('beforeend','<div id="view-migrations" class="view active"></div>');
      window.historyGaps=[];
      window.raijinRefreshPipelineHistory=async opts=>historyGaps.push(typeof opts.afterCurrent==='function');
    }""")
    shell=Path('app/static/index.html').read_text()
    block=shell.split('/* Server-Sent Events carry only small invalidation hints.',1)[1].split('</script>',1)[0]
    page.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
    page.evaluate('stream.listeners.ready()')
    page.clock.fast_forward(400)
    page.evaluate("stream.emit({kind:'RESYNC',topics:['waves']})")
    page.clock.fast_forward(400)
    page.evaluate("stream.listeners.ready()")
    page.clock.fast_forward(400)
    assert page.evaluate('historyGaps')==[False]
    page.clock.fast_forward(5000)
    assert page.evaluate('historyGaps')==[False,True]


def test_closed_stream_cannot_signal_for_replacement(page):
    install_routing(page)
    page.clock.install()
    shell=Path('app/static/index.html').read_text()
    block=shell.split('/* Server-Sent Events carry only small invalidation hints.',1)[1].split('</script>',1)[0]
    page.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
    page.evaluate("""()=>{
      window.oldStream=stream;window.hiddenState=true;
      Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      document.dispatchEvent(new Event('visibilitychange'));
      hiddenState=false;document.dispatchEvent(new Event('visibilitychange'));
      window.staleHints=0;
      document.addEventListener('raijin:operation-change',()=>staleHints++);
      oldStream.listeners.ready();
    }""")
    assert page.evaluate('raijinOperationalStream')=='connecting'
    page.evaluate("stream.listeners.ready();oldStream.onerror();oldStream.emit({kind:'RESYNC'})")
    assert page.evaluate('[raijinOperationalStream,staleHints]')==['connected',0]


def test_visibility_resync_and_reader_resume_share_one_pending_read(page):
    install_routing(page)
    script(page, 'console-panel-reads.js')
    page.evaluate('''() => {
      window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
      window.pendingReads=[];window.api=(_path,options)=>new Promise(resolve=>pendingReads.push({resolve,signal:options.signal}));
      window.reader=RaijinPanelReads.create({path:'/api/test',target:'#test-panel',asyncPreparation:true,
        render:data=>$('#test-panel').textContent=data.value});
      window.resyncLoads=0;window.loadCoreHealth=()=>{resyncLoads++;return reader.load({background:true})};reader.load();
    }''')
    page.wait_for_function('pendingReads.length===1')
    shell=Path('app/static/index.html').read_text()
    block=shell.split('/* Server-Sent Events carry only small invalidation hints.',1)[1].split('</script>',1)[0]
    page.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
    page.evaluate("hiddenState=true;document.dispatchEvent(new Event('visibilitychange'))")
    assert page.evaluate('pendingReads[0].signal.aborted')
    page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'));stream.listeners.ready()")
    page.wait_for_function('pendingReads.length===2')
    page.wait_for_timeout(500)
    assert page.evaluate('resyncLoads') >= 1
    assert page.evaluate('pendingReads.length') == 2
    page.evaluate("pendingReads[1].resolve({value:'atual'});pendingReads[0].resolve({value:'antigo'})")
    page.wait_for_function("document.querySelector('#test-panel').textContent==='atual'")


def test_database_listener_resync_refreshes_open_stream_without_reconnect(page):
    install_routing(page)
    page.evaluate('''() => {
      window.RaijinCostModal={publication:change=>calls.push('cost:'+change.kind)};
      window.RaijinWaveReportPublication={publication:change=>calls.push('wave:'+change.kind)};
      window.RaijinSourceCompletionPublication={publication:change=>calls.push('completion:'+change.kind)};
    }''')
    shell=Path('app/static/index.html').read_text()
    block=shell.split('/* Server-Sent Events carry only small invalidation hints.',1)[1].split('</script>',1)[0]
    page.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
    page.evaluate("calls.length=0;stream.emit({kind:'RESYNC',topics:['operations','sources','waves','queue','tasks','events','discovery']})")
    page.wait_for_function("calls.includes('loadCoreHealth')")
    assert page.evaluate("calls.filter(value=>value==='cost:RESYNC').length") == 1
    assert page.evaluate("calls.filter(value=>value==='wave:RESYNC').length") == 1
    assert page.evaluate("calls.filter(value=>value==='completion:RESYNC').length") == 1
    assert 'invalidate-all' in page.evaluate('calls')


def test_dashboard_notifications_receive_event_hints_and_reconnect_resync(page):
    install_routing(page)
    page.evaluate("document.querySelector('#view-queue').id='view-dashboard'")
    shell = Path('app/static/index.html').read_text()
    block = shell.split('/* Server-Sent Events carry only small invalidation hints.', 1)[1].split('</script>', 1)[0]
    page.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
    page.evaluate("stream.emit({kind:'EVENT_CREATED',topics:['events'],migration_project_id:2})")
    page.wait_for_function("calls.includes('raijinRefreshNotificationCenter')")
    page.evaluate("calls.length=0;stream.onerror();stream.listeners.ready()")
    page.wait_for_function("calls.includes('raijinRefreshNotificationCenter')")


@pytest.mark.parametrize(('target','script_name','refresh'), [
    ('health','console-operations-panel.js','raijinRefreshOperationsPanel'),
    ('observability','console-observability-panel.js','raijinRefreshObservabilityPanel'),
])
def test_operational_panels_deduplicate_long_reads_without_client_deadline(page,target,script_name,refresh):
    page.locator('#test-panel').evaluate('(node,id)=>node.id=id',target)
    if target == 'health':
        page.locator('#view-queue').evaluate("node=>node.id='view-dashboard'")
    page.evaluate('''() => {
      window.calls=[];window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
      window.RaijinHealthPanels={acceptOperations(){},acceptObservation(){},recovered(){},failed(){}};
    }''')
    script(page, 'console-panel-reads.js')
    script(page, script_name)
    page.evaluate('refresh => {window[refresh]();window[refresh]();}',refresh)
    assert page.evaluate('calls.length') == 1
    assert page.evaluate('calls[0].options.readTimeoutMs') == 0
    assert not page.evaluate('calls[0].options.signal.aborted')


def install_readiness(page):
    script(page,'console-panel-reads.js')
    page.evaluate("""()=>{
      document.body.innerHTML='<div id="readiness">inicial</div><div id="readiness-dashboard">inicial</div>';
      window.escape=String;window.checkClass=()=>'';window.readinessHelp=()=>'';window.say=()=>{};
      window.answer=name=>({ready:true,checks:[{name,status:'READY',detail:'test'}]});
      window.api=(path,opts)=>new Promise((resolve,reject)=>calls.push({path,opts,resolve,reject}));
    }""")
    shell=Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('const projectScopedReadPaths='):shell.index('if(requestedProjectId&&!window')])
    page.add_script_tag(content=shell[shell.index('const makeReadinessReader='):shell.index('function sourceOperationalInfo(')])


def test_readiness_history_does_not_start_a_new_probe(page):
    install_readiness(page)
    page.evaluate("()=>{window.historyResult=runReadiness(false)}")
    page.wait_for_function('calls.length===1')
    assert page.evaluate("calls[0].path")=="/api/readiness?project_id=2"
    assert page.evaluate("calls[0].opts.method||'GET'")=="GET"
    page.evaluate("calls[0].resolve({ready:false,checks:[],evidence:{state:'NOT_COLLECTED'}});historyResult")
    assert 'acesso atual não verificado' in page.locator('#readiness [data-validation-evidence]').inner_text()
    assert page.evaluate('calls.length')==1


def test_readiness_waits_once_and_preserves_confirmed_checks(page):
    install_readiness(page)
    page.clock.install()
    page.evaluate("()=>{window.first=Promise.all([runReadiness(),runReadiness()])}")
    page.wait_for_function('calls.length===1')
    assert page.evaluate("calls[0].opts.readTimeoutMs")==0
    assert page.evaluate("calls[0].opts.method")=='POST'
    assert page.evaluate("/^[0-9a-f]{32}$/.test(JSON.parse(calls[0].opts.body).request_key)")
    page.clock.fast_forward(120001)
    assert page.locator('[data-panel-read-progress]').count()==1
    page.clock.fast_forward(180001)
    assert 'pendente' in page.locator('[data-panel-read-progress]').first.inner_text()
    page.evaluate("calls[0].resolve(answer('OCI'));first")
    assert page.locator('[data-panel-read-progress]').count()==0
    page.evaluate("()=>{window.row=$('#readiness .service');window.second=runReadiness()}")
    page.wait_for_function('calls.length===2')
    page.evaluate("calls[1].resolve(answer('OCI'));second")
    assert page.evaluate("row===$('#readiness .service')")
    page.evaluate("()=>{window.third=runReadiness()}")
    page.wait_for_function('calls.length===3')
    page.evaluate("calls[2].reject(Object.assign(Error('failure'),{status:503}));third")
    page.clock.fast_forward(300000)
    assert page.evaluate('calls.length')==3
    for selector in ('#readiness',):
        assert 'Resultado anterior de' in page.locator(selector).inner_text()
        assert 'OCI' in page.locator(selector+' .service').inner_text()
    assert page.locator('#readiness-dashboard').inner_text() == 'inicial'


def test_status_readiness_is_global_and_keeps_project_results_separate(page):
    install_readiness(page)
    page.evaluate("""() => {
      document.body.insertAdjacentHTML('beforeend','<main id="view-dashboard" class="active"></main>');
      window.result=runReadiness(false);
    }""")
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].path') == '/api/readiness'
    page.evaluate("raijinSelectedProjectId='3';document.dispatchEvent(new Event('raijin:project-changed'));calls[0].resolve(answer('Global'));result")
    assert 'Global' in page.locator('#readiness-dashboard').inner_text()
    assert page.locator('#readiness').inner_text() == 'inicial'


def test_queued_readiness_is_cancelled_before_api_on_project_change(page):
    install_readiness(page)
    page.evaluate("""()=>{
      const hold=id=>RaijinPanelReads.fetchLong('/api/hold/'+id,{signal:new AbortController().signal});
      window.holders=Promise.all([hold(1),hold(2)]);
    }""")
    page.wait_for_function('calls.length===2')
    page.evaluate("""async()=>{
      const queued=runReadiness();
      await new Promise(resolve=>requestAnimationFrame(resolve));
      if(calls.length!==2)throw Error('Readiness bypassed tab admission');
      raijinSelectedProjectId='4';document.dispatchEvent(new Event('raijin:project-changed'));
      calls.forEach(c=>c.resolve({}));
      await Promise.all([queued,holders]);
    }""")
    assert page.evaluate('calls.length')==2
    assert page.locator('[aria-busy=true]').count()==0
    assert page.locator('#readiness').inner_text()=='inicial'


def test_readiness_project_change_discards_late_response(page):
    install_readiness(page)
    page.evaluate("()=>{window.old=runReadiness()}")
    page.wait_for_function("calls.length===1")
    page.evaluate("""()=>{
      raijinSelectedProjectId='3';document.dispatchEvent(new Event('raijin:project-changed'));
      window.latest=runReadiness();
    }""")
    page.wait_for_function("calls.length===2")
    assert page.evaluate('calls[0].opts.signal.aborted')
    assert page.evaluate('calls.map(c=>c.path)')==['/api/readiness/validate?project_id=2','/api/readiness/validate?project_id=3']
    page.evaluate("calls[1].resolve(answer('current'));latest")
    page.evaluate("calls[0].resolve(answer('obsolete'));old")
    assert page.locator('#readiness .service').count()==1
    assert page.locator('#readiness-dashboard .service').count()==0
    assert 'obsolete' not in page.locator('body').inner_text()
    page.evaluate("raijinSelectedProjectId='';document.dispatchEvent(new Event('raijin:project-changed'))")
    assert page.locator('.service').count()==0


def test_source_timings_count_only_presented_panels_in_same_capture(page):
    script(page,'console-panel-reads.js')
    page.evaluate("""()=>{
      window.t=0;performance.now=()=>t;
      window.api=async()=>{t+=10;return {value:'private'}};
      window.reader=RaijinPanelReads.create({path:'/api/sources/24/pipeline-history',
        asyncPreparation:true,target:'#test-panel',
        prepare:data=>new Promise(resolve=>window.show=()=>{t+=15;resolve(data)}),
        render:data=>{t+=2;$('#test-panel').textContent=data.value}});
      RaijinPanelReads.sourceTimings.start(24);
      window.first=reader.load();
    }""")
    page.wait_for_function('!!window.show')
    page.evaluate('show();first')
    page.evaluate('window.show=null;window.second=reader.load();void 0')
    page.wait_for_function('!!window.show')
    page.evaluate("""()=>{
      window.report=RaijinPanelReads.sourceTimings.stop();
      RaijinPanelReads.sourceTimings.start(24);
      show();
    }""")
    page.evaluate('second')
    first,second=page.evaluate('report.samples')
    assert (first['totalMs'],first['displayMs'])==(10,27)
    assert 'displayMs' not in second
    assert page.evaluate('RaijinPanelReads.sourceTimings.stop().samples')==[]


def test_source_timings_mode_is_allowlisted_and_bound_to_current_response(page):
    page.route('http://raijin.test/',lambda route:route.fulfill(content_type='text/html',body='<div></div>'))
    page.goto('http://raijin.test/')
    page.evaluate("""()=>{
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.projectScopedPath=p=>p;
      window.API_READ_CACHE_MS=5000;window.showProjectionReadInfo=()=>{};window.calls=[];
      window.fetch=async(path,opts)=>{
        calls.push('observeReaderMode' in opts);
        const headers=new Headers({'ETag':'private'});
        if(window.mode)headers.set('X-Raijin-Reader-Mode',mode);
        return opts.headers.has('If-None-Match')?new Response(null,{status:304,headers})
          :new Response('[]',{headers});
      };
    }""")
    shell=Path('app/static/index.html').read_text()
    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
    script(page,'console-panel-reads.js')
    result=page.evaluate("""async()=>{
      RaijinPanelReads.sourceTimings.start(24);
      for(const mode of ['PERSISTED','LEGACY',null,'private-source']){
        window.mode=mode;
        await RaijinPanelReads.fetchLong('/api/sources/24/waves',{managedRead:true,signal:new AbortController().signal});
      }
      return RaijinPanelReads.sourceTimings.stop();
    }""")
    assert [s.get('mode') for s in result['samples']]==['PERSISTED','LEGACY',None,None]
    assert [s['status'] for s in result['samples']]==[200,304,304,304]
    assert all(s['totalMs'] <= s['endMs'] <= result['durationMs'] for s in result['samples'])
    assert 'private' not in str(result)
    assert page.evaluate('calls')==[False]*4


def test_source_timings_measure_only_exact_timeline_scope(page):
    script(page,'console-panel-reads.js')
    result=page.evaluate("""async()=>{
      const capture=RaijinPanelReads.sourceTimings;
      window.api=async(path,options)=>{
        options.observeReaderMode?.(path.includes('published_only')?'PERSISTED':'LEGACY');
        return {private:'not retained'};
      };
      capture.start(24);
      for(const suffix of ['', '?project_id=24', '?run_id=24', '?source_id=240',
          '?source_id=24&run_id=1', '?source_id=24&source_id=25',
          '?source_id=24', '?source_id=24&published_only=true']){
        await RaijinPanelReads.fetchLong('/api/flight-board'+suffix,
          {signal:new AbortController().signal,managedRead:true});
      }
      return capture.stop();
    }""")
    assert [(s['panel'],s['mode']) for s in result['samples']]==[
        ('flight-board','LEGACY'),('flight-board','PERSISTED')]
    assert all(set(s)=={'panel','mode','outcome','attempts','waits','queueMs',
        'requestMs','backoffMs','totalMs'} for s in result['samples'])


def test_source_timings_separate_tab_queue_request_and_retry(page):
    script(page,'console-panel-reads.js')
    page.evaluate("""()=>{
      window.t=0;performance.now=()=>t;
      window.capture=RaijinPanelReads.sourceTimings;
      window.api=(path,options)=>new Promise(resolve=>calls.push(resolve));
      window.read=path=>RaijinPanelReads.fetchLong(path,{managedRead:true,signal:new AbortController().signal});
      const timer=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000&&ms<=6000?(window.retry=fn,0):timer(fn,ms,...args);
      capture.start(24);
      window.pending=Promise.all([read('/api/sources/240/waves'),read('/api/operations'),
        read('/api/sources/24/pipeline-history?after=private-cursor')]);
    }""")
    page.wait_for_function('calls.length===2')
    page.evaluate("t=250;calls[0]({})")
    page.wait_for_function('calls.length===3')
    page.evaluate("t=400;calls[2]({raijin_async_read:{state:'WAITING',retry_after_seconds:5}})")
    page.wait_for_function('typeof retry==="function"')
    page.evaluate('t=5400;retry()')
    page.wait_for_function('calls.length===4')
    page.evaluate("t=5500;calls[1]({});calls[3]({secret:'private'});pending")
    from scripts.summarize_source_timings import summarize
    capture=page.evaluate('capture.stop()')
    panel=summarize(capture)['panels']['pipeline-history']
    assert (panel['attempts'],panel['waits'],panel['outcomes']['ok'])==(2,1,1)
    assert capture == {'discarded':0,'started':1,
        'pending':{},'durationMs':5500,'samples':[dict(
        panel='pipeline-history',outcome='ok',attempts=2,waits=1,queueMs=250,
        requestMs=250,backoffMs=5000,totalMs=5500)]}


def test_source_timings_report_unfinished_reads_without_cancelling_them(page):
    script(page,'console-panel-reads.js')
    page.evaluate("""()=>{
      window.t=10;performance.now=()=>t;
      window.capture=RaijinPanelReads.sourceTimings;
      window.api=()=>new Promise(resolve=>calls.push(resolve));
      capture.start(24);
      window.pending=Promise.all(['waves','waves','pipeline-history'].map(panel=>
        RaijinPanelReads.fetchLong('/api/sources/24/'+panel+'?after=private',
          {signal:new AbortController().signal})));
    }""")
    page.wait_for_function('calls.length===2')
    page.evaluate('t=610;window.snapshot=capture.stop();capture.start(24);calls[0]({});calls[1]({})')
    page.wait_for_function('calls.length===3')
    page.evaluate('calls[2]({});pending')
    from scripts.summarize_source_timings import summarize
    snapshot=page.evaluate('snapshot')
    assert summarize(snapshot)['panels']['waves']['pending']==2
    assert snapshot==dict(started=3,pending={'waves':2,'pipeline-history':1},
        durationMs=600,discarded=0,samples=[])
    assert page.evaluate('capture.stop()')==dict(started=0,pending={},durationMs=0,discarded=0,samples=[])


def test_source_timings_opt_in_is_bounded_and_excludes_late_results(page):
    script(page,'console-panel-reads.js')
    page.evaluate("""async()=>{
      window.capture=RaijinPanelReads.sourceTimings;
      window.read=(path='waves',signal=new AbortController().signal)=>
        RaijinPanelReads.fetchLong('/api/sources/24/'+path,{signal});
      window.api=async()=>({});
      await read();
    }""")
    assert page.evaluate('capture.stop()') is None
    page.evaluate("""()=>{
      capture.start(24);
      window.api=()=>new Promise(resolve=>window.finish=resolve);
      window.late=read();
    }""")
    page.wait_for_function('typeof finish==="function"')
    page.evaluate("""async()=>{
      capture.start(24);finish({});await late;
      await Promise.all([read('waves/heads',AbortSignal.abort()).catch(()=>{}),
        (async()=>{window.api=async()=>{throw Error('private-error')};await read().catch(()=>{})})()]);
    }""")
    samples=page.evaluate('capture.stop().samples')
    assert sorted((r['panel'],r['outcome'],r['attempts']) for r in samples)==[
        ('waves','error',1),('waves/heads','cancelled',0)]
    assert 'private' not in str(samples)
    page.evaluate("""async()=>{
      capture.start(24);window.api=async()=>({});
      for(let i=0;i<203;i++)await read('waves?after_id='+i)
    }""")
    result=page.evaluate('capture.stop()')
    assert len(result['samples'])==200 and result['discarded']==3
    assert result['started']==203 and result['pending']=={}


def test_navigation_stops_hidden_queue_retries_and_waiters_but_keeps_shared_read(page):
    page.clock.install()
    script(page, 'console-panel-reads.js')
    html = Path('app/static/index.html').read_text()
    page.add_script_tag(content=html[html.index('function showView(view,'):].splitlines()[0])
    page.evaluate("""()=>{
      window.raijinConsoleRole='OPERATOR';window.syncStatusbarContext=()=>{};
      document.body.insertAdjacentHTML('beforeend','<main id="view-dashboard" class="view"></main>');
      window.switchTo=view=>showView(view,{persist:false,scroll:false,load:false});
      window.api=(path,{signal})=>new Promise(resolve=>calls.push({path,signal,resolve}));
      window.panel=(path,shared=false)=>RaijinPanelReads.create({
        path,target:'#test-panel',managedRead:true,asyncPreparation:true,
        visible:()=>!!$('#view-queue.active')||(shared&&!!$('#view-dashboard.active')),
        render:data=>{if(!shared)$('#test-panel').textContent=data.value}
      });
      window.lane=panel('/api/transfer-queue');
      window.shared=panel('/api/observability',true);
      window.ops=panel('/api/operations');
      window.waiter=panel('/api/discovery-queue');
      window.initial=lane.load();
    }""")
    page.wait_for_function('calls.length===1')
    page.evaluate("calls[0].resolve({value:'previous'});initial")
    page.evaluate("()=>{window.pending=lane.load();window.host=shared.load()}")
    page.wait_for_function('calls.length===3')
    page.evaluate("""()=>{
      calls[1].resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:5}});
      window.started=ops.load();window.queued=waiter.load();
    }""")
    page.wait_for_function('calls.length===4')
    page.evaluate("switchTo('dashboard')")
    assert page.evaluate('Promise.all([pending,started,queued])') == [False]*3
    assert page.evaluate('calls.slice(1).map(c=>c.signal.aborted)') == [True,False,True]
    page.evaluate("calls[2].resolve({});calls[3].resolve({value:'late'});host")
    page.clock.fast_forward(60000)
    page.evaluate("switchTo('queue')")
    assert page.evaluate('calls.length') == 4
    assert page.locator('#test-panel').inner_text() == 'previous'
    page.evaluate('()=>{window.back=lane.load()}')
    page.wait_for_function('calls.length===5')
    page.evaluate("calls[4].resolve({value:'current'});back")
    assert page.locator('#test-panel').inner_text() == 'current'


def test_reader_timeout_changes_language_without_repeating_request(page):
    page.clock.install()
    script(page, 'console-panel-reads.js')
    page.evaluate("""()=>{
      window.api=()=>new Promise(()=>calls.push(1));
      window.reader=RaijinPanelReads.create({target:'#test-panel',path:'/test',
        contextKey:()=>'fixed',timeoutMs:500,render:()=>{}});
      window.pending=reader.load();
    }""")
    page.wait_for_function('calls.length===1')
    page.clock.fast_forward(1000)
    page.evaluate('pending')
    note=page.locator('[data-panel-read-error]')
    assert 'A consulta excedeu o prazo' in note.inner_text()
    page.evaluate("raijinLocale=()=> 'en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert note.inner_text() == 'Information unavailable. The request timed out. Try again.'
    assert page.evaluate('calls.length') == 1


def test_retained_read_dates_follow_receipt_not_failure_or_render(page):
    page.clock.install()
    page.clock.pause_at('2035-01-01T12:00:00Z')
    script(page,'console-panel-reads.js')
    page.evaluate("""()=>{
      window.key='A';window.renders=0;window.api=async()=>({value:1});
      window.reader=RaijinPanelReads.create({target:'#test-panel',path:'/test',contextKey:()=>key,
        asyncPreparation:true,render:()=>{renders++;$('#test-panel').innerHTML='<button>confirmed</button>'}});
      return reader.load();
    }""")
    page.locator('#test-panel button').focus()
    page.clock.fast_forward(60000)
    page.evaluate('reader.load()')
    received=page.evaluate("new Date().toLocaleString('pt-BR')")
    page.evaluate("""()=>{window.api=()=>new Promise((_,reject)=>calls.push(reject));window.pending=reader.load()}""")
    page.wait_for_function('calls.length===1')
    page.clock.fast_forward(301000)
    assert received in page.locator('[role=status]').inner_text()
    page.evaluate("calls[0](Error('offline'));pending")
    assert received in page.locator('[data-panel-read-error]').inner_text()
    assert page.evaluate('renders')==1 and page.locator('#test-panel button:focus').count()==1
    page.evaluate("key='B';reader.scopeChanged()")
    assert page.locator('[role=status]').count()==0
    assert 'confirmed' not in page.locator('#test-panel').inner_text()


@pytest.mark.parametrize('elapsed',[1000,31000])
def test_domain_hint_during_definitive_error_does_not_schedule_retry(page,elapsed):
    page.clock.install()
    script(page,'console-panel-reads.js')
    page.evaluate("""()=>{
      window.api=()=>new Promise((_,reject)=>calls.push(reject));
      window.reader=RaijinPanelReads.create({path:'/test',target:'#test-panel',
        hintIntervalMs:30000,asyncPreparation:true,render:()=>{}});
      window.first=reader.load();
    }""")
    page.wait_for_function('calls.length===1')
    page.clock.fast_forward(elapsed)
    page.evaluate("""()=>{
      const hint=reader.load({domainHint:true,background:true});
      calls[0](Object.assign(Error('SQL cancelado'),{status:503,retryable:false}));
      return Promise.all([first,hint]);
    }""")
    page.clock.fast_forward(61000)
    assert page.evaluate('calls.length')==1
    assert 'SQL cancelado' in page.locator('[data-panel-read-error]').inner_text()


def test_publication_keeps_invalidation_when_joining_slow_domain_read(page):
    page.clock.install()
    script(page,'console-panel-reads.js')
    page.evaluate("""()=>{
      window.invalidations=0;
      window.api=()=>new Promise(resolve=>calls.push(resolve));
      window.reader=RaijinPanelReads.create({path:'/test',target:'#test-panel',
        hintIntervalMs:30000,asyncPreparation:true,render:()=>{}});
      window.first=reader.load();
    }""")
    page.wait_for_function('calls.length===1')
    page.clock.fast_forward(31000)
    page.evaluate("""()=>{
      window.hint=reader.load({domainHint:true,background:true});
      window.published=reader.load({background:true,afterCurrent:()=>invalidations++});
      calls[0]({});
    }""")
    page.wait_for_function('calls.length===2')
    assert page.evaluate('invalidations')==1
    page.evaluate('calls[1]({})')
    page.evaluate('Promise.all([first,hint,published])')
    page.clock.fast_forward(31000)
    assert page.evaluate('calls.length')==2


def test_real_queue_event_burst_uses_one_trailing_read_per_legacy_panel(page):
    page.clock.install()
    install_routing(page)
    shell=Path('app/static/index.html').read_text()
    page.evaluate("""()=>{
      $('#test-panel').id='activity';
      $('#activity').insertAdjacentHTML('afterend','<div id="transfer-queue"></div>');
      window.requests=[];
      window.api=async path=>{requests.push(path);return {waves:[]}};
      window.renderTransferQueue=window.addRestoreAvailabilityIndicators=()=>{};
      window.RaijinHealthPanels={acceptOperations:()=>{},recovered:()=>{},failed:()=>{}};
    }""")
    script(page,'console-panel-reads.js')
    script(page,'console-operations-panel.js')
    page.add_script_tag(content=shell[shell.index('const transferQueuePanelReader='):shell.index('async function loadCoreHealth(options)')])
    page.evaluate("()=>{window.loadCoreHealth=options=>raijinRefreshOperationsPanel(options)}")
    block=shell.split('/* Server-Sent Events carry only small invalidation hints.',1)[1].split('</script>',1)[0]
    page.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
    for _ in range(5):
        page.evaluate("stream.emit({kind:'OBJECT_UPDATED',topics:['queue','operations']})")
        page.clock.fast_forward(2000)
    expected=['/api/operations','/api/transfer-queue']
    assert page.evaluate('requests.sort()')==expected
    page.clock.fast_forward(23000)
    assert page.evaluate('requests.sort()')==sorted(expected*2)
    page.evaluate("stream.emit({kind:'READY_SYNC',topics:['queue','operations']})")
    page.clock.fast_forward(1000)
    assert page.evaluate('requests.sort()')==sorted(expected*3)


def test_queue_domain_hints_coalesce_but_publications_and_manual_reads_bypass(page):
    page.clock.install()
    page.evaluate("""()=>{
      $('#test-panel').id='activity';
      window.api=async path=>{calls.push(path);return {objects:calls.length}};
      window.RaijinHealthPanels={acceptOperations:()=>{},recovered:()=>{},failed:()=>{}};
      window.hint=()=>raijinRefreshOperationsPanel({background:true,domainHint:true});
    }""")
    script(page,'console-panel-reads.js')
    script(page,'console-operations-panel.js')
    page.evaluate('raijinRefreshOperationsPanel()')
    for _ in range(9):
        page.clock.fast_forward(3000)
        page.evaluate('hint()')
    assert page.evaluate('calls.length')==1
    page.clock.fast_forward(3100)
    page.wait_for_function('calls.length===2')
    page.evaluate('hint()')
    page.evaluate('raijinRefreshOperationsPanel({background:true,afterCurrent:()=>{}})')
    page.evaluate('hint()')
    page.evaluate('raijinRefreshOperationsPanel()')
    page.clock.fast_forward(31000)
    assert page.evaluate('calls.length')==4


def test_operations_reader_is_independent_from_host_and_skips_time_only_dom_churn(page):
    page.locator('#view-queue').evaluate("node=>node.id='view-dashboard'")
    page.evaluate("""() => {
      $('#test-panel').id='health';
      window.host={generated_at:'2026-12-02T12:00:00Z',age_seconds:1,resources:{cpu_percent:20}};
      window.ops={objects:5,console_presence:{active_consoles:1},activity:{}};
      window.api=async path=>{calls.push(path);return path==='/api/operations'?ops:host};
      window.renderConsolePresence=()=>{};window.renderActivity=()=>{};window.renderCompactWorkerStatus=()=>{};
      window.renderPlatformHealthMetrics=data=>{$('#health').innerHTML=`<button>${data.objects}</button>`};
      window.RaijinHealthPanels={acceptOperations:data=>renderPlatformHealthMetrics(data),recovered:()=>{},failed:()=>{}};
    }""")
    script(page, "console-panel-reads.js")
    script(page, "console-operations-panel.js")
    page.evaluate("raijinRefreshOperationsPanel()")
    page.evaluate("$('#health button').dataset.keep='yes';$('#health button').focus();host.age_seconds=2;raijinRefreshOperationsPanel()")
    assert page.locator("#health button[data-keep=yes]:focus").count() == 1
    assert page.evaluate("calls") == ["/api/operations"]*2
    page.evaluate("api=async()=>{throw Error('timeout')};raijinRefreshOperationsPanel()")
    assert page.locator("#health button").inner_text() == "5"
    assert page.locator("[data-panel-read-error]").count() == 1


def test_global_operations_freshness_changes_without_rerender(page):
    page.locator('#view-queue').evaluate("node=>node.id='view-dashboard'")
    page.evaluate("""() => {
      $('#test-panel').id='health';
      window.ops={objects:5,read_model:{availability:'AVAILABLE',computed_at:null}};
      window.api=async()=>ops;
      window.RaijinHealthPanels={acceptOperations:data=>$('#health').innerHTML=`<button>${data.objects}</button>`,
        recovered:()=>{},failed:()=>{}};
    }""")
    script(page, "console-panel-reads.js")
    script(page, "console-operations-panel.js")
    page.evaluate("raijinRefreshOperationsPanel()")
    freshness = page.locator("[data-operations-freshness]")
    assert freshness.inner_text() == "Operações: Horário do cálculo indisponível"
    page.evaluate("$('#health button').dataset.keep='yes';ops.read_model={availability:'STALE',computed_at:'2026-12-11T07:00:00Z'};raijinRefreshOperationsPanel()")
    assert "Dados desatualizados" in freshness.inner_text()
    assert page.locator("#health button[data-keep=yes]").count() == 1
    page.evaluate("ops.read_model.availability='AVAILABLE';raijinRefreshOperationsPanel()")
    assert freshness.inner_text() == "i"
    assert "Consolidado em" in freshness.get_attribute('data-popup-text')
    page.evaluate("raijinLocale=()=> 'en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert "Operations: Consolidated at" in freshness.get_attribute('aria-label')
    assert freshness.inner_text() == 'i'
    for state, expected in [('PREPARING', 'Data is being prepared'), ('UNAVAILABLE', 'Update unavailable'),
                            ('STALE', 'Outdated data')]:
        page.evaluate("state=>{ops.read_model.availability=state;return raijinRefreshOperationsPanel()}", state)
        assert expected in freshness.inner_text()
        assert freshness.get_attribute('data-popup-text') is None
    page.evaluate("ops.read_model={availability:'AVAILABLE',reason_codes:['PANEL_BUILD_ERROR']};raijinRefreshOperationsPanel()")
    assert 'Update failed' in freshness.inner_text()
    page.evaluate("raijinLocale=()=> 'pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Falha na atualização' in freshness.inner_text()
    page.evaluate("raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'))")
    assert freshness.count() == 1
    page.evaluate("delete ops.read_model;raijinRefreshOperationsPanel()")
    assert freshness.count() == 0


def test_observability_is_global_and_publication_does_not_invalidate_health(page):
    install_routing(page)
    page.evaluate("""() => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'observability',version:3,migration_project_id:null}
    ],{view:'queue',projectId:'2',sourceId:'64'})""")
    assert page.evaluate("calls") == ["raijinRefreshObservabilityPanel"]
    assert page.evaluate("RaijinPublicationRefresh.published('observability',{projectId:'999'})")
    page.evaluate("""() => {
      RaijinPublicationRefresh.observe('/api/observability',{ok:true,headers:new Headers()});
    }""")
    assert not page.evaluate("RaijinPublicationRefresh.published('observability',{projectId:'999'})")


def test_observability_reader_preserves_focus_details_and_global_read_across_project_change(page):
    page.evaluate("""() => {
      $('#test-panel').id='observability';
      const details=document.createElement('div');details.id='observability-details';details.textContent='Open evidence';
      $('#view-queue').append(details);
      window.value={generated_at:'first',tasks:{failed:1,retrying:0,repeated_failures:0},
        transfers:{active_multipart_checkpoints:0,stalled:0},events:{failures_last_24h:0},
        planning:{restore_submission_deadline_missed:0},restore_expiry:{at_risk:0,waves:[]},disk:{free_bytes:100,used_percent:25}};
      window.bytes=value=>`${value} B`;
      window.api=async()=>value;
      window.renderObservability=data=>$('#observability').innerHTML=`<button onclick="showObservabilityDetails('failed_tasks')">${data.tasks.failed}</button>`;
      window.RaijinHealthPanels={acceptObservation:()=>{},recovered:()=>{},failed:()=>{}};
    }""")
    script(page, "console-panel-reads.js")
    script(page, "console-observability-panel.js")
    page.evaluate("raijinRefreshObservabilityPanel()")
    page.evaluate("$('#observability button').focus();$('#observability button').dataset.keep='yes';value.generated_at='second';raijinRefreshObservabilityPanel()")
    assert page.locator("#observability button[data-keep=yes]:focus").count() == 1
    page.evaluate("value.tasks.failed=2;raijinRefreshObservabilityPanel()")
    assert page.locator("#observability button:focus").inner_text() == "2"
    assert page.locator("#observability-details").inner_text() == "Open evidence"
    page.evaluate("""() => {
      window.api=(_path,options)=>new Promise(resolve=>{window.finish=resolve;window.signal=options.signal});
      window.pending=raijinRefreshObservabilityPanel();raijinSelectedProjectId='3';
      document.dispatchEvent(new CustomEvent('raijin:project-changed'));
    }""")
    assert not page.evaluate("signal.aborted")
    assert page.locator("#observability button").inner_text() == "2"
    page.evaluate("finish({...value,tasks:{...value.tasks,failed:3}});pending")
    assert page.locator("#observability button").inner_text() == "3"
    page.evaluate("api=async()=>{throw Error('timeout')};raijinRefreshObservabilityPanel()")
    page.evaluate("raijinSelectedProjectId='4';document.dispatchEvent(new CustomEvent('raijin:project-changed'))")
    assert page.locator("[data-panel-read-error]").count() == 1
    assert page.locator("#observability button").inner_text() == "3"


def test_operations_reader_aborts_and_rejects_previous_project_response(page):
    page.evaluate("""() => {
      $('#test-panel').id='health';
      for(const id of ['activity','workers-status']){const node=document.createElement('div');node.id=id;$('#view-queue').append(node)}
      window.finishes=[];window.signals=[];window.api=async()=>({objects:raijinSelectedProjectId});
      window.renderConsolePresence=()=>{};window.renderCompactWorkerStatus=()=>{};
      window.renderPlatformHealthMetrics=data=>$('#health').textContent=data.objects;
      window.renderActivity=data=>$('#activity').textContent='current';
      window.RaijinHealthPanels={acceptOperations:data=>renderPlatformHealthMetrics(data),recovered:()=>{},failed:()=>{}};
    }""")
    page.locator('#view-queue').evaluate("node=>node.id='view-dashboard'")
    script(page, "console-panel-reads.js")
    script(page, "console-operations-panel.js")
    page.evaluate("raijinRefreshOperationsPanel()")
    page.evaluate("() => {api=(_path,options)=>new Promise(resolve=>{finishes.push(resolve);signals.push(options.signal)})}")
    page.evaluate("() => {window.oldRead=raijinRefreshOperationsPanel()}")
    page.wait_for_function("finishes.length===1")
    page.evaluate("() => {raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'));window.newRead=raijinRefreshOperationsPanel()}")
    page.wait_for_function("finishes.length===2")
    assert page.evaluate("signals[0].aborted")
    assert page.locator("#health").inner_text() == "Preparando informações…"
    page.evaluate("finishes[1]({objects:3});newRead")
    assert page.locator("#health").inner_text() == "3"
    page.evaluate("finishes[0]({objects:2});oldRead")
    assert page.locator("#health").inner_text() == "3"


def test_actual_sse_coalesces_publications_without_refreshing_the_health_chain(page):
    install_routing(page)
    shell = Path("app/static/index.html").read_text()
    start = shell.index("  /* Server-Sent Events carry only small invalidation hints.")
    page.add_script_tag(content=shell[start:shell.index("</script>", start)])
    page.evaluate("""() => {
      for(let version=1;version<=40;version++)stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'transfer-queue',
        version,migration_project_id:null,topics:['queue']});
      stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'deep-audits',version:5,migration_project_id:3,topics:['queue']});
    }""")
    page.wait_for_timeout(500)
    assert page.evaluate("calls") == ["loadTransferQueuePanel"]
    page.evaluate("""() => stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'deep-audits',version:6,
      migration_project_id:null,topics:['queue']})""")
    page.wait_for_timeout(500)
    assert page.evaluate("calls") == ["loadTransferQueuePanel", "loadDeepAuditPanel"]
    # Domain hints retain their legacy fallback until each remaining family is migrated.
    page.evaluate("stream.emit({kind:'TASK_CHANGED',migration_project_id:2,topics:['tasks']})")
    page.wait_for_timeout(500)
    assert page.evaluate("calls.slice(2)") == ["invalidate-all", "loadCoreHealth", "loadDaily", "refreshActiveOperations"]
    # Promoted transfer/audit panels wait for their publication, not raw events.
    page.evaluate("calls.length=0;stream.emit({kind:'TRANSFER_PROGRESS',migration_project_id:2,topics:['queue']})")
    page.wait_for_timeout(500)
    assert page.evaluate("calls") == ["invalidate-all", "loadCoreHealth", "loadDaily", "refreshActiveOperations"]
    page.evaluate("calls.length=0;stream.listeners.ready()")
    page.wait_for_timeout(500)
    assert page.evaluate("calls.includes('loadTransferQueuePanel')&&calls.includes('loadDeepAuditPanel')&&calls.includes('loadDiscoveryQueue')")
    assert page.evaluate("calls.includes('loadHealth')") is False


def test_sse_source_hint_marks_inflight_catalog_for_deferred_refresh(page):
    install_routing(page)
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate("sourceCatalogRead={};stream.emit({kind:'SOURCE_CHANGED',topics:['sources']})")
    assert page.evaluate('sourceCatalogHintPending') is True


def test_deferred_catalog_hint_refreshes_even_when_sources_are_published(page):
    install_routing(page)
    page.evaluate('''() => {
      document.querySelector('#view-queue').classList.remove('active');
      const view=document.createElement('div');view.id='view-migrations';view.className='view active';document.body.append(view);
      RaijinPublicationRefresh.observe('/api/sources',{ok:true,headers:new Headers({'X-Raijin-Read-State':'AVAILABLE'})});
    }''')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate("document.dispatchEvent(new Event('raijin:source-catalog-stale'))")
    page.wait_for_function("calls.includes('loadSources')")
    assert page.evaluate("RaijinPublicationRefresh.published('sources')") is True


@pytest.mark.parametrize('project,source', [(None,None),(2,None),(2,64)])
def test_burst_keeps_scope_per_topic_and_preserves_global_hints(page,project,source):
    install_routing(page)
    page.evaluate("""()=>{
      $('#view-queue').classList.remove('active');
      document.body.insertAdjacentHTML('beforeend','<div id="view-migrations" class="view active"></div>');
    }""")
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate("""([project,source])=>{
      stream.emit({kind:'TASK_CHANGED',topics:['tasks'],migration_project_id:project,source_id:source});
      stream.emit({kind:'WAVE_CHANGED',topics:['waves'],migration_project_id:3,source_id:91});
      stream.emit({kind:'WAVE_CHANGED',topics:['waves'],migration_project_id:2,source_id:92});
    }""",[project,source])
    page.wait_for_timeout(600)
    assert page.evaluate('calls') == ['invalidate-all','loadTasks']

    # A catalog change for a sibling source must not refresh this source.
    page.evaluate("""()=>{
      calls.length=0;
      stream.emit({kind:'SOURCE_CHANGED',topics:['sources'],migration_project_id:2,source_id:92});
    }""")
    page.wait_for_function("calls.includes('loadSources')")
    assert page.evaluate('calls') == ['invalidate-all','loadSources']

    # Overflow falls back to one refresh in the current context.
    page.evaluate("""()=>{
      calls.length=0;
      for(let i=0;i<257;i++)
        stream.emit({kind:'WAVE_CHANGED',topics:['waves'],migration_project_id:3,source_id:i});
    }""")
    page.wait_for_function("calls.includes('loadWaves')")
    assert page.evaluate("calls.filter(x=>x==='loadWaves').length") == 1


def test_slow_migration_wave_read_does_not_hold_back_task_events(page):
    install_routing(page)
    page.evaluate('''() => {
      document.querySelector('#view-queue').classList.remove('active');
      const view=document.createElement('div');view.id='view-migrations';view.className='view active';document.body.append(view);
      window.finishWaves=[];window.waveReadTimes=[];window.loadWaves=()=>{calls.push('waves');waveReadTimes.push(Date.now());return new Promise(resolve=>finishWaves.push(resolve))};
    }''')
    shell = Path('app/static/index.html').read_text()
    start = shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    page.evaluate("stream.emit({kind:'WAVE_CHANGED',migration_project_id:2,source_id:64,topics:['waves']})")
    page.wait_for_function("calls.includes('waves')")
    page.evaluate("stream.emit({kind:'TASK_CHANGED',migration_project_id:2,source_id:64,topics:['tasks']})")
    page.wait_for_function("calls.includes('loadTasks')")
    assert page.evaluate("calls.filter(item=>item==='waves').length") == 1
    page.evaluate("stream.emit({kind:'WAVE_CHANGED',migration_project_id:2,source_id:64,topics:['waves']})")
    page.wait_for_timeout(450)
    assert page.evaluate("calls.filter(item=>item==='waves').length") == 1
    page.evaluate('finishWaves.shift()()')
    page.wait_for_function("calls.filter(item=>item==='waves').length===2")
    assert page.evaluate('waveReadTimes[1]-waveReadTimes[0]') >= 4900
    page.evaluate("stream.emit({kind:'WAVE_CHANGED',migration_project_id:2,source_id:64,topics:['waves']})")
    page.wait_for_timeout(450)
    page.evaluate("selectedSource='65';finishWaves.shift()()")
    page.wait_for_timeout(100)
    assert page.evaluate("calls.filter(item=>item==='waves').length") == 2


@pytest.mark.parametrize('change_source',[False,True])
def test_slow_source_catalog_does_not_block_current_source_summary(page,change_source):
    install_routing(page)
    page.evaluate('''() => {
      document.querySelector('#view-queue').classList.remove('active');
      const view=document.createElement('div');view.id='view-migrations';view.className='view active';document.body.append(view);
      window.loadSources=()=>{calls.push('catalog');return new Promise(resolve=>window.finishCatalog=resolve)};
    }''')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate("stream.emit({kind:'SOURCE_CHANGED',migration_project_id:2,source_id:64,topics:['sources']})")
    page.wait_for_function("calls.includes('catalog')&&calls.includes('loadSummary')")
    assert page.evaluate("calls.filter(item=>item==='catalog').length") == 1
    if change_source:
        # A response for the previous source must not refresh the new source.
        page.evaluate("selectedSource='65';finishCatalog()")
        page.wait_for_timeout(400)
        assert page.evaluate("calls.filter(item=>item==='loadSummary').length") == 1
    else:
        page.evaluate('finishCatalog()')
        page.wait_for_function("calls.filter(item=>item==='loadSummary').length===2",timeout=8000)


def test_wave_burst_shares_project_refresh_and_reconnect(page):
    install_routing(page)
    page.evaluate("""() => {
      document.querySelector('#view-queue').id='view-migrations';
      window.burst=version=>{
        for(let i=60;i<72;i++)stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'waves',
            migration_project_id:2,source_id:i,version});
      };
      window.countWaves=()=>['raijinRefreshProjectWaves','loadWaves'].map(name=>calls.filter(x=>x===name).length);
    }""")
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate('burst(1)')
    page.wait_for_function("countWaves()[1]>0")
    page.wait_for_timeout(800)
    assert page.evaluate('countWaves()') == [1, 1]
    assert page.evaluate("RaijinPublicationRefresh.published('waves',{sourceId:71})")
    page.evaluate('stream.listeners.ready();burst(2)')
    page.wait_for_function("countWaves()[1]>1")
    page.wait_for_timeout(800)
    assert page.evaluate('countWaves()') == [2, 2]
    page.evaluate('burst(3)')
    page.wait_for_function("countWaves()[1]>2")
    assert page.evaluate('countWaves()') == [3, 3]


def test_wave_burst_keeps_newer_hints_while_project_is_busy(page):
    install_routing(page)
    page.evaluate("""() => {
      document.querySelector('#view-queue').id='view-migrations';
      window.finish=[];
      window.raijinRefreshProjectWaves=()=>new Promise(resolve=>finish.push(resolve));
      window.wave=(source,version)=>stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',
        migration_project_id:2,family:'waves',source_id:source,version});
    }""")
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate('wave(61,1)')
    page.wait_for_function('finish.length===1')
    page.evaluate("""() => {
        wave(61,2);wave(62,2);wave(63,2);wave(63,3);
        stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'source-summary',
                     migration_project_id:2,source_id:64,version:1});
    }""")
    page.wait_for_function("calls.includes('loadSummary')")
    assert page.evaluate('finish.length') == 1
    page.evaluate('finish.shift()()')
    page.wait_for_function('finish.length===1')
    page.evaluate('finish.shift()()')
    page.wait_for_timeout(500)
    assert page.evaluate('finish.length') == 0
    assert page.evaluate("calls.includes('loadWaves')") is False


def test_source_switch_does_not_duplicate_inflight_project_reads(page):
    install_routing(page)
    page.evaluate('''() => {
      document.querySelector('#view-queue').classList.remove('active');
      const view=document.createElement('div');view.id='view-migrations';view.className='view active';document.body.append(view);
      window.finishProject=[];
      window.raijinRefreshProjectSummary=()=>{calls.push('project-summary');return new Promise(resolve=>finishProject.push(resolve))};
      window.raijinRefreshProjectWaves=()=>{calls.push('project-waves');return new Promise(resolve=>finishProject.push(resolve))};
    }''')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate("stream.listeners.ready()")
    page.wait_for_function("calls.includes('project-summary')&&calls.includes('project-waves')")
    page.evaluate("selectedSource='65';stream.listeners.ready()")
    page.wait_for_timeout(500)
    assert page.evaluate("calls.filter(item=>item==='project-summary').length") == 1
    assert page.evaluate("calls.filter(item=>item==='project-waves').length") == 1
    page.evaluate('finishProject.splice(0).forEach(finish=>finish())')
    page.wait_for_function("calls.filter(item=>item==='project-summary').length===2&&calls.filter(item=>item==='project-waves').length===2",timeout=8000)


def test_project_switch_does_not_coalesce_different_projects(page):
    install_routing(page)
    page.evaluate('''() => {
      document.querySelector('#view-queue').classList.remove('active');
      const view=document.createElement('div');view.id='view-migrations';view.className='view active';document.body.append(view);
      window.projectCalls=[];window.finishProject=[];
      window.raijinRefreshProjectSummary=()=>{projectCalls.push(String(raijinSelectedProjectId));return new Promise(resolve=>finishProject.push(resolve))};
    }''')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate('stream.listeners.ready()')
    page.wait_for_function("projectCalls.length===1")
    page.evaluate("raijinSelectedProjectId='3';stream.listeners.ready()")
    page.wait_for_function("projectCalls.length===2")
    assert page.evaluate('projectCalls')==['2','3']
    page.evaluate('finishProject.splice(0).forEach(finish=>finish())')


def test_scoped_project_reader_coalesces_publications_without_parallel_reads(page):
    shell=Path('app/static/index.html').read_text()
    page.evaluate('''()=>{window.projectCalls=[];window.finishProject=[];
      window.testReader={load:()=>{projectCalls.push(raijinSelectedProjectId);
        return new Promise(resolve=>finishProject.push(resolve))}}}''')
    start=shell.index('function scopedPanelLoader(')
    page.add_script_tag(content=shell[start:shell.index('const taskPanelContext=',start)])
    page.evaluate('''()=>{window.refresh=scopedPanelLoader(testReader,()=>String(raijinSelectedProjectId));
      window.first=refresh();refresh();refresh()}''')
    assert page.evaluate('projectCalls')==['2']
    page.evaluate('finishProject.shift()()')
    page.wait_for_function('projectCalls.length===2')
    assert page.evaluate('projectCalls')==['2','2']
    page.evaluate('finishProject.shift()()')
    page.wait_for_timeout(50)
    assert page.evaluate('projectCalls.length')==2


def test_scoped_project_reader_does_not_replay_old_context_after_switch(page):
    shell=Path('app/static/index.html').read_text()
    page.evaluate('''()=>{window.projectCalls=[];window.finishProject=[];
      window.testReader={load:()=>{projectCalls.push(raijinSelectedProjectId);
        return new Promise(resolve=>finishProject.push(resolve))}}}''')
    start=shell.index('function scopedPanelLoader(')
    page.add_script_tag(content=shell[start:shell.index('const taskPanelContext=',start)])
    page.evaluate('''()=>{window.refresh=scopedPanelLoader(testReader,()=>String(raijinSelectedProjectId));
      refresh();refresh();raijinSelectedProjectId='3';refresh()}''')
    assert page.evaluate('projectCalls')==['2','3']
    page.evaluate('finishProject.shift()()')
    page.wait_for_timeout(50)
    assert page.evaluate('projectCalls')==['2','3']
    page.evaluate('finishProject.shift()()')


def test_scoped_project_reader_does_not_replay_after_unobserved_context_change(page):
    shell=Path('app/static/index.html').read_text()
    page.evaluate('''()=>{window.projectCalls=[];window.finishProject=[];
      window.testReader={load:()=>{projectCalls.push(raijinSelectedProjectId);
        return new Promise(resolve=>finishProject.push(resolve))}}}''')
    start=shell.index('function scopedPanelLoader(')
    page.add_script_tag(content=shell[start:shell.index('const taskPanelContext=',start)])
    page.evaluate('''()=>{window.refresh=scopedPanelLoader(testReader,()=>String(raijinSelectedProjectId));
      refresh();refresh();raijinSelectedProjectId='3'}''')
    page.evaluate('finishProject.shift()()')
    page.wait_for_timeout(50)
    assert page.evaluate('projectCalls')==['2']


@pytest.mark.parametrize('kind', ['task', 'event'])
def test_scoped_operational_reader_discards_replay_after_filter_change(page, kind):
    shell=Path('app/static/index.html').read_text()
    page.evaluate('''()=>{document.body.insertAdjacentHTML('beforeend','<input id="task-state" value="RUNNING">');
      window.readCalls=[];window.finishRead=[];
      window.testReader={load:()=>{readCalls.push({project:raijinSelectedProjectId,source:selectedSource,
        state:document.querySelector('#task-state').value});return new Promise(resolve=>finishRead.push(resolve))}}}''')
    start=shell.index('function scopedPanelLoader(')
    page.add_script_tag(content=shell[start:shell.index('const taskPanelContext=',start)])
    name='taskPanelContext' if kind=='task' else 'eventPanelContext'
    marker='let displayedTaskContext=' if kind=='task' else 'const eventPanelReader='
    start=shell.index('const '+name+'=')
    page.add_script_tag(content=shell[start:shell.index(marker,start)])
    page.evaluate(f'''()=>{{window.refresh=scopedPanelLoader(testReader,{name});refresh();refresh()}}''')
    if kind=='task': page.evaluate("document.querySelector('#task-state').value='FAILED'")
    else: page.evaluate("selectedSource='65'")
    page.evaluate('finishRead.shift()()')
    page.wait_for_timeout(50)
    assert page.evaluate('readCalls.length')==1


def test_slow_publication_read_does_not_hold_back_domain_events(page):
    install_routing(page)
    page.evaluate('''() => {
      document.querySelector('#view-queue').classList.remove('active');
      const view=document.createElement('div');view.id='view-migrations';view.className='view active';document.body.append(view);
      RaijinPublicationRefresh.refresh=()=>new Promise(resolve=>window.finishPublication=resolve);
    }''')
    shell = Path('app/static/index.html').read_text()
    start = shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>', start)])
    page.evaluate("stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'waves',version:1,migration_project_id:2,source_id:64})")
    page.wait_for_function("typeof finishPublication==='function'")
    page.evaluate("stream.emit({kind:'TASK_CHANGED',migration_project_id:2,source_id:64,topics:['tasks']})")
    page.wait_for_function("calls.includes('loadTasks')")
    page.evaluate('finishPublication(1)')


def test_slow_publication_does_not_block_other_families_and_merges_versions(page):
    install_routing(page)
    page.evaluate('''() => {
      document.querySelector('#view-queue').classList.remove('active');
      const view=document.createElement('div');view.id='view-migrations';view.className='view active';document.body.append(view);
      window.publicationCalls=[];
      RaijinPublicationRefresh.refresh=([change])=>{publicationCalls.push([change.family,change.version]);
        return change.family==='pipeline-history'&&change.version===1
          ?new Promise(resolve=>window.finishPublication=resolve):Promise.resolve(1)};
    }''')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate("stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'pipeline-history',version:1,migration_project_id:2,source_id:64})")
    page.wait_for_function("publicationCalls.length===1")
    page.evaluate('''() => {
      stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'pipeline-history',version:2,migration_project_id:2,source_id:64});
      stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'pipeline-history',version:3,migration_project_id:2,source_id:64});
      stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'source-summary',version:8,migration_project_id:2,source_id:64});
    }''')
    page.wait_for_function("publicationCalls.some(item=>item[0]==='source-summary')")
    assert page.evaluate("publicationCalls.filter(item=>item[0]==='pipeline-history')") == [['pipeline-history', 1]]
    page.evaluate('finishPublication(1)')
    page.wait_for_function("publicationCalls.some(item=>item[0]==='pipeline-history'&&item[1]===3)")
    assert page.evaluate("publicationCalls.filter(item=>item[0]==='pipeline-history')") == [['pipeline-history',1],['pipeline-history',3]]


def test_report_notices_bypass_saturated_publication_reads(page):
    install_routing(page)
    page.evaluate("""()=>{
      window.notices=[];window.held=[];
      for(const name of ['RaijinCostModal','RaijinSourceCompletionPublication','RaijinWaveReportPublication'])
        window[name]={publication:change=>notices.push([change.family,change.version])};
      const refresh=RaijinPublicationRefresh.refresh;
      RaijinPublicationRefresh.refresh=(changes,context)=>changes[0].family.startsWith('slow-')
        ?new Promise(resolve=>held.push(resolve)):refresh(changes,context);
    }""")
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate("""()=>{
      for(let i=0;i<5;i++)stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'slow-'+i,version:1});
      for(const family of ['wave-report','wave-cost','source-cost','source-completion','source-throughput'])
        for(const version of [1,3,2])stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family,version,source_id:64});
    }""")
    page.wait_for_function('held.length===4')
    assert page.evaluate('notices') == [[family,3] for family in (
        'wave-report','wave-cost','source-cost','source-completion','source-throughput')]
    assert page.evaluate('calls') == []
    page.evaluate('held[0](1)')
    page.wait_for_function('held.length===5')
    assert page.evaluate('notices.length') == 5
    page.evaluate('held.forEach(resolve=>resolve(1))')


def test_publication_overflow_warns_evidence_modals_once(page):
    install_routing(page)
    page.evaluate("""()=>{
      window.notices=[];
      for(const name of ['RaijinCostModal','RaijinSourceCompletionPublication','RaijinWaveReportPublication'])
        window[name]={publication:change=>notices.push([name,change.kind])};
    }""")
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate("""()=>{
      for(let i=0;i<514;i++)stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'waves',source_id:i+1,version:1});
    }""")
    page.wait_for_function("calls.includes('invalidate-all')")
    assert page.evaluate('notices') == [[name,'RESYNC'] for name in (
        'RaijinCostModal','RaijinWaveReportPublication','RaijinSourceCompletionPublication')]


def test_publication_dispatch_bounds_concurrency_and_drains_pending(page):
    install_routing(page)
    page.evaluate('''() => {
      window.publicationCalls=[];window.finishPublications=[];
      RaijinPublicationRefresh.refresh=([change])=>{publicationCalls.push(change.family);
        return new Promise(resolve=>finishPublications.push(resolve))};
    }''')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate('''() => {for(let i=0;i<6;i++)stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',
      family:'test-'+i,version:1,migration_project_id:2})}''')
    page.wait_for_function('publicationCalls.length===4')
    page.wait_for_timeout(450)
    assert page.evaluate('publicationCalls.length') == 4
    page.evaluate('finishPublications.shift()(1)')
    page.wait_for_function('publicationCalls.length===5')
    page.evaluate('''() => {for(const resolve of finishPublications)resolve(1)}''')
    page.wait_for_function('publicationCalls.length===6')
    page.evaluate('finishPublications.at(-1)(1)')


def test_publication_received_before_router_load_is_not_lost(page):
    install_routing(page)
    page.evaluate('window.savedRouter=RaijinPublicationRefresh;delete window.RaijinPublicationRefresh')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('  /* Server-Sent Events carry only small invalidation hints.')
    page.add_script_tag(content=shell[start:shell.index('</script>',start)])
    page.evaluate("stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'transfer-queue',version:1,migration_project_id:2})")
    page.wait_for_timeout(500)
    assert page.evaluate('calls') == []
    page.evaluate("RaijinPublicationRefresh=savedRouter;document.dispatchEvent(new Event('raijin:publication-router-ready'))")
    page.wait_for_function("calls.includes('loadTransferQueuePanel')")


def test_steady_publications_do_not_postpone_the_refresh_indefinitely(page):
    install_routing(page)
    shell = Path("app/static/index.html").read_text()
    start = shell.index("  /* Server-Sent Events carry only small invalidation hints.")
    page.add_script_tag(content=shell[start:shell.index("</script>", start)])
    page.evaluate("""() => {
      let version=0;window.burst=setInterval(()=>stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',
        family:'transfer-queue',version:++version,migration_project_id:null,topics:['queue']}),30);
    }""")
    page.wait_for_timeout(550)
    assert page.evaluate("calls") == ["loadTransferQueuePanel"]
    page.evaluate("clearInterval(burst)")
    page.wait_for_timeout(500)
    assert page.evaluate("calls") == ["loadTransferQueuePanel", "loadTransferQueuePanel"]


def test_active_operation_timer_runs_locally_without_destroying_an_open_task_detail(page):
    page.evaluate("""() => {
      $('#test-panel').id='active-operations';window.testNow=Date.now();Date.now=()=>testNow;
      window.duration=n=>`${n}s`;window.fmt=n=>String(n);window.escape=n=>String(n??'');
      window.loadHealth=async()=>{};
      const started=new Date(testNow-60000).toISOString();
      window.data={items:[{id:407,kind:'TASK',stage:'Restore',owner:'Raikou',source_name:'source',
        wave_id:64,wave_name:'wave',elapsed_seconds:60,started_at:started,next_action:'Poll'}]};
      window.api=async path=>{calls.push(path);return path==='/api/active-operations'?data:
        {id:407,state:'READY',kind:'POLL_RESTORE',source_name:'source',wave_name:'wave',wave_id:64}};
    }""")
    script(page, "console-panel-reads.js")
    script(page, "active-operations.js")
    page.evaluate("refreshActiveOperations()")
    page.locator("[data-active-task]").click()
    page.wait_for_function("document.querySelector('#active-operation-detail').textContent.includes('POLL_RESTORE')")
    page.evaluate("refreshActiveOperations()")
    assert "POLL_RESTORE" in page.locator("#active-operation-detail").inner_text()
    page.evaluate("testNow+=10000")
    page.wait_for_timeout(1150)
    assert page.locator("[data-active-clock-start]").inner_text() == "70s"
    assert page.evaluate("calls") == ["/api/active-operations", "/api/task-details/407", "/api/active-operations"]


def test_active_task_truncated_error_keeps_access_to_complete_evidence(page):
    page.evaluate('''()=>{
      $('#test-panel').id='active-operations';window.duration=String;window.fmt=String;window.escape=String;
      window.openTaskEvidence=(id,indicator)=>window.opened=[id,indicator];
      window.api=async path=>path==='/api/active-operations'?{items:[{id:407,kind:'TASK',stage:'Restore',
        source_name:'source',wave_name:'wave',wave_id:64}]}:{id:407,state:'RUNNING',kind:'POLL_RESTORE',
        source_name:'source',wave_name:'wave',wave_id:64,error:'preview',error_truncated:true};
    }''')
    script(page,'console-panel-reads.js');script(page,'active-operations.js')
    page.evaluate('refreshActiveOperations()');page.locator('[data-active-task]').click()
    page.get_by_role('button',name='Abrir evidência completa',exact=True).click()
    assert page.evaluate('opened')==[407,'failed_tasks']


def test_active_task_detail_discards_old_response_after_new_selection(page):
    page.evaluate('''()=>{$('#test-panel').id='active-operations';window.duration=String;window.fmt=String;window.escape=String;
      window.requests=[];window.api=(path,options)=>{if(path==='/api/active-operations')return Promise.resolve({items:
        [407,408].map(id=>({id,kind:'TASK',stage:'Restore',source_name:'source',wave_name:'wave',wave_id:64}))});
        return new Promise(resolve=>requests.push({path,options,resolve}))};}''')
    script(page,'console-panel-reads.js');script(page,'active-operations.js')
    page.evaluate('refreshActiveOperations()')
    page.locator('[data-active-task="407"]').click()
    page.wait_for_function('requests.length===1')
    page.locator('[data-active-task="408"]').click()
    page.wait_for_function('requests.length===2')
    assert page.evaluate('requests[0].options.signal.aborted') is True
    assert page.evaluate('requests[1].options.managedRead') is True
    page.evaluate("requests[1].resolve({id:408,state:'READY',kind:'NEW',source_name:'source',wave_name:'wave',wave_id:64})")
    page.wait_for_function("document.querySelector('#active-operation-detail').textContent.includes('NEW')")
    page.evaluate("requests[0].resolve({id:407,state:'READY',kind:'OLD',source_name:'source',wave_name:'wave',wave_id:64})")
    assert 'OLD' not in page.locator('#active-operation-detail').inner_text()


def test_active_task_detail_survives_changed_list_and_marks_old_result(page):
    page.evaluate('''()=>{$('#test-panel').id='active-operations';window.duration=String;window.fmt=String;window.escape=String;
      window.version=1;window.detailCalls=0;window.api=async path=>path==='/api/active-operations'?{items:[
        {id:407,kind:'TASK',stage:'Restore',source_name:'source',next_action:'Etapa '+version}]}:
        (detailCalls++,{id:407,state:'READY',kind:'POLL_RESTORE',source_name:'source',wave_name:'wave',wave_id:64,error:'preview',error_truncated:true});}''')
    script(page,'console-panel-reads.js');script(page,'active-operations.js')
    page.evaluate('refreshActiveOperations()');page.locator('[data-active-task="407"]').click()
    page.wait_for_function("document.querySelector('#active-operation-detail').textContent.includes('POLL_RESTORE')")
    page.get_by_role('button',name='Abrir evidência completa',exact=True).focus()
    page.evaluate('version=2;refreshActiveOperations()')
    page.get_by_text('Etapa 2',exact=True).wait_for()
    assert 'POLL_RESTORE' in page.locator('#active-operation-detail').inner_text()
    assert 'pode estar desatualizado' in page.locator('#active-operation-detail').inner_text()
    assert page.get_by_role('button',name='Abrir evidência completa',exact=True).evaluate('(el)=>document.activeElement===el')
    assert page.evaluate('detailCalls') == 1
    page.locator('[data-active-task="407"]').click()
    page.wait_for_function('detailCalls === 2')
    page.wait_for_function("!document.querySelector('[data-active-detail-stale-note]')")


def test_pending_active_task_detail_survives_changed_list_but_not_removal(page):
    page.evaluate('''()=>{$('#test-panel').id='active-operations';window.duration=String;window.fmt=String;window.escape=String;
      window.version=1;window.requests=[];window.api=(path,options)=>path==='/api/active-operations'?Promise.resolve({items:
        version===3?[]:[{id:407,kind:'TASK',stage:'Restore',source_name:'source',next_action:'Etapa '+version}]}):
        new Promise(resolve=>requests.push({options,resolve}));}''')
    script(page,'console-panel-reads.js');script(page,'active-operations.js')
    page.evaluate('refreshActiveOperations()');page.locator('[data-active-task="407"]').click()
    page.wait_for_function('requests.length===1')
    page.evaluate('version=2;refreshActiveOperations()');page.get_by_text('Etapa 2',exact=True).wait_for()
    assert not page.evaluate('requests[0].options.signal.aborted')
    page.evaluate("requests[0].resolve({id:407,state:'READY',kind:'POLL_RESTORE',source_name:'source',wave_name:'wave',wave_id:64})")
    page.wait_for_function("document.querySelector('#active-operation-detail').textContent.includes('POLL_RESTORE')")
    assert 'pode estar desatualizado' in page.locator('#active-operation-detail').inner_text()
    page.locator('[data-active-task="407"]').click();page.wait_for_function('requests.length===2')
    page.evaluate('version=3;refreshActiveOperations()')
    page.get_by_text('Nenhuma tarefa ou pesquisa em execução agora.',exact=False).wait_for()
    assert page.evaluate('requests[1].options.signal.aborted')


def test_global_active_task_pending_detail_survives_project_change(page):
    page.evaluate('''()=>{$('#test-panel').id='active-operations';window.duration=String;window.fmt=String;window.escape=String;
      window.requests=[];window.listReads=0;window.api=(path,options)=>path==='/api/active-operations'?
        (++listReads===1?Promise.resolve({items:[{id:407,kind:'TASK',stage:'Restore',source_name:'source'}]}):new Promise(()=>{})):
        new Promise(resolve=>requests.push({options,resolve}));}''')
    script(page,'console-panel-reads.js');script(page,'active-operations.js')
    page.evaluate('refreshActiveOperations()');page.locator('[data-active-task="407"]').click()
    page.wait_for_function('requests.length===1')
    page.evaluate("raijinSelectedProjectId='3';document.dispatchEvent(new Event('raijin:project-changed'))")
    assert not page.evaluate('requests[0].options.signal.aborted')
    page.evaluate("requests[0].resolve({id:407,state:'READY',kind:'POLL_RESTORE',source_name:'source',wave_name:'wave',wave_id:64})")
    page.wait_for_function("document.querySelector('#active-operation-detail').textContent.includes('POLL_RESTORE')")


def test_active_task_detail_waits_for_admission_and_shows_late_response(page):
    page.evaluate('''()=>{$('#test-panel').id='active-operations';window.duration=String;window.fmt=String;window.escape=String;
      window.attempts=0;window.timers={};const set=window.setTimeout;Math.random=()=>0;
      window.setTimeout=(fn,ms,...args)=>[5000,120000,300000].includes(ms)?(timers[ms]=fn,set(()=>{},ms)):set(fn,ms,...args);
      window.api=(path,options)=>{if(path==='/api/active-operations')return Promise.resolve({items:
        [{id:407,kind:'TASK',stage:'Restore',source_name:'source',wave_name:'wave',wave_id:64}]});
        attempts++;return attempts===1?Promise.resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:5}})
          :new Promise(resolve=>window.finish=resolve)};}''')
    script(page,'console-panel-reads.js');script(page,'active-operations.js')
    page.evaluate('refreshActiveOperations()')
    page.locator('[data-active-task="407"]').click()
    page.wait_for_function('typeof timers[5000] === "function"')
    assert 'Carregando tarefa #407' in page.locator('#active-operation-detail').inner_text()
    page.evaluate('timers[120000]()')
    assert 'demorando' in page.locator('[data-panel-read-progress]').inner_text()
    page.evaluate("document.querySelector('#view-queue').classList.remove('active');timers[5000]()")
    assert page.evaluate('attempts')==1
    page.evaluate("document.querySelector('#view-queue').classList.add('active')")
    page.wait_for_function('typeof finish === "function"')
    page.evaluate("finish({id:407,state:'READY',kind:'POLL_RESTORE',source_name:'source',wave_name:'wave',wave_id:64})")
    page.wait_for_function("document.querySelector('#active-operation-detail').textContent.includes('POLL_RESTORE')")
    assert page.locator('[data-panel-read-progress]').count()==0
