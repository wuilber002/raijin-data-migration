"""Real browser coverage for independent reads and publication routing."""

import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests")


@pytest.fixture
def page():
    playwright = pytest.importorskip("playwright.sync_api")
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('''<div class="banner-clocks"></div><div id="source-modal" class="hidden"></div>
          <div id="view-queue" class="view active"><section><div id="test-panel">Initial</div></section></div>''')
        page.evaluate("""() => {
          window.$=s=>document.querySelector(s);window.selectedSource='64';window.raijinSelectedProjectId='2';
          window.raijinLocale=()=> 'pt-BR';window.apiReadCache=new Map();window.calls=[];
          window.say=()=>{throw Error('Unexpected toast')};
        }""")
        yield page
        browser.close()


def script(page, name):
    page.add_script_tag(content=Path("app/static", name).read_text())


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


def install_routing(page):
    page.evaluate("""() => {
      for(const name of ['loadTransferQueuePanel','loadDeepAuditPanel','refreshActiveOperations','loadDiscoveryQueue',
        'loadSources','raijinRefreshObservabilityPanel','raijinRefreshProjectCatalog','raijinRefreshQueueProjectCatalog','raijinRefreshProjectSummary',
        'raijinRefreshProjectWaves','loadSummary','loadWaves','loadHealth','loadCoreHealth','loadDaily','loadTasks','loadEvents','loadFlightBoardAvailability','refreshOperationalMessages','raijinRefreshOperationsPanel'])
        window[name]=async()=>calls.push(name);
      window.invalidateCompletedApiReads=()=>calls.push('invalidate-all');
      window.EventSource=class {constructor(){window.stream=this;this.listeners={}}addEventListener(type,fn){this.listeners[type]=fn}close(){}emit(data){this.listeners.change({data:JSON.stringify(data)})}};
    }""")
    script(page, "console-publication-refresh.js")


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
      window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.operationalInventoryKnown=new Map();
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
    assert page.evaluate("operationalInventoryKnown.get('project:1')")


@pytest.mark.parametrize('state,label', [('PREPARING', 'custos em preparação'), ('DISABLED', 'custos desabilitados'),
    ('STALE', 'estimativa anterior preservada'), ('AVAILABLE', 'acumulado do projeto')])
def test_project_cost_card_keeps_currency_and_explicit_availability(page, state, label):
    shell = Path('app/static/index.html').read_text()
    start = shell.index('    async function show(){projectSummaryReadController')
    function = shell[start:shell.index('\n', start)]
    page.set_content('<div id="project-summary"></div>')
    page.evaluate("""state => {
      window.summary=document.querySelector('#project-summary');window.projectSummaryReadController=null;window.selected=()=> '1';
      window.button=()=>({disabled:false});window.syncSourceCreationProjectState=()=>{};
      window.fmt=String;window.duration=String;window.escape=String;window.money=(value,currency)=>`${value} ${currency}`;
      window.projectStatusTone=()=> 'neutral';window.projectStatusTooltip=()=>'';window.raijinLocale=()=> 'pt-BR';
      window.projectSizePair=()=>({done:1,total:2,unit:'GB'});
      window.projectCostData={id:1,name:'Project A',status:'READY',source_count:1,waves:{total:3},
        inventory:{objects:8,bytes:1024},cost:{one_time:12,currency:'BRL',complete:true},cost_read_model:{availability:state}};
      window.api=async()=>structuredClone(projectCostData);
    }""", state)
    page.add_script_tag(content=function)
    page.evaluate('show()')
    assert page.locator('.migration-project-cost-value').inner_text() == '12 BRL'
    assert label in page.locator('.migration-project-cost-value').locator('..').inner_text()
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
      apiReadCache.set('/api/transfer-queue?project_id=2',{pending:false});
      apiReadCache.set('/api/deep-audits?project_id=2',{pending:false});
      apiReadCache.set('/api/transfer-queue?project_id=3',{pending:true});
      const publication=(family,project,source)=>({kind:'CONSOLE_PROJECTION_PUBLISHED',family,migration_project_id:project,source_id:source});
      return RaijinPublicationRefresh.refresh([
        publication('transfer-queue',2),publication('transfer-queue',2),publication('deep-audits',3),
        publication('executive',2),publication('source-report',2,64),publication('active-operations',null)
      ],{view:'queue',projectId:'2',sourceId:'64'});
    }""")
    assert page.evaluate("calls") == ["loadTransferQueuePanel"]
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
      mode.observe('/api/transfer-queue?project_id=2',read('STALE'));
      window.projectTwo=mode.published('transfer-queue',{projectId:'2'});
      window.projectThree=mode.published('transfer-queue',{projectId:'3'});
      mode.observe('/api/transfer-queue?project_id=2',{ok:false,headers:new Headers()});
      window.afterFailure=mode.published('transfer-queue',{projectId:'2'});
      mode.observe('/api/transfer-queue?project_id=2',read(null));
      window.afterRollback=mode.published('transfer-queue',{projectId:'2'});
      mode.observe('/api/sources/64/waves',read('AVAILABLE'));
      mode.observe('/api/sources/64/waves/heads',read(null));
      window.headDoesNotDemote=mode.published('waves',{sourceId:'64'});
    }""")
    assert page.evaluate("[projectTwo,projectThree,afterFailure,afterRollback,headDoesNotDemote]") == [True,False,True,False,True]


def test_global_alert_publication_refreshes_the_ticker_without_fallback_poll_throttling(page):
    install_routing(page)
    page.evaluate("""() => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operational-alerts',version:7,migration_project_id:null}
    ],{view:'migrations',projectId:'2',sourceId:'64'})""")
    assert page.evaluate("calls") == ["refreshOperationalMessages"]


def test_operations_publication_refreshes_only_selected_project_cards_and_domain_hints_wait(page):
    install_routing(page)
    page.evaluate("""() => RaijinPublicationRefresh.refresh([
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',version:7,migration_project_id:2},
      {kind:'CONSOLE_PROJECTION_PUBLISHED',family:'operations',version:8,migration_project_id:3}
    ],{view:'queue',projectId:'2',sourceId:'64'})""")
    assert page.evaluate("calls") == ["raijinRefreshOperationsPanel"]
    assert page.evaluate("RaijinPublicationRefresh.published('operations',{projectId:2})")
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


def test_operations_reader_is_independent_from_host_and_skips_time_only_dom_churn(page):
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


def test_operations_freshness_changes_without_rerender_and_is_scoped_to_project(page):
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
    assert freshness.inner_text() == "Operações consolidadas"
    page.evaluate("$('#health button').dataset.keep='yes';ops.read_model={availability:'STALE',computed_at:'2026-12-11T07:00:00Z'};raijinRefreshOperationsPanel()")
    assert "Dados de operações desatualizados" in freshness.inner_text()
    assert page.locator("#health button[data-keep=yes]").count() == 1
    page.evaluate("ops.read_model.availability='AVAILABLE';raijinRefreshOperationsPanel()")
    assert "Operações consolidadas" in freshness.inner_text()
    page.evaluate("raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'))")
    assert freshness.count() == 0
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
        version,migration_project_id:2,topics:['queue']});
      stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'deep-audits',version:5,migration_project_id:3,topics:['queue']});
    }""")
    page.wait_for_timeout(500)
    assert page.evaluate("calls") == ["loadTransferQueuePanel"]
    page.evaluate("""() => stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'deep-audits',version:6,
      migration_project_id:2,topics:['queue']})""")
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


def test_steady_publications_do_not_postpone_the_refresh_indefinitely(page):
    install_routing(page)
    shell = Path("app/static/index.html").read_text()
    start = shell.index("  /* Server-Sent Events carry only small invalidation hints.")
    page.add_script_tag(content=shell[start:shell.index("</script>", start)])
    page.evaluate("""() => {
      let version=0;window.burst=setInterval(()=>stream.emit({kind:'CONSOLE_PROJECTION_PUBLISHED',
        family:'transfer-queue',version:++version,migration_project_id:2,topics:['queue']}),30);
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
