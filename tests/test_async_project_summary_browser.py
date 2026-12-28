"""Project summary keeps its previous cards while a scoped read is slow."""
import os
from pathlib import Path

import pytest
from console_freshness_browser import install_freshness

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def test_project_summary_accepts_late_response_and_cancels_old_project():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    loader = html[html.index('function scopedPanelLoader('):html.index('const taskPanelContext=')]
    show = next(line for line in html.splitlines() if line.startswith('    async function show()'))
    retainer = html[html.index('    let projectSummaryCache=null;'):html.index('    function projectStatusTooltip(')]
    start = html.index('    const originalProjectSummary=show;')
    end = html.index('    window.raijinRefreshProjectSummary=', start)
    wrap = html[start:end]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        install_freshness(page)
        page.set_content('<div id="summary"><div class="migration-project-summary">dados anteriores</div></div><div id="buttons"></div>')
        page.evaluate('''() => {
          window.summary=document.querySelector('#summary');window.projectSummaryReadController=null;
          window.projectId=1;window.selected=()=>projectId;window.raijinLocale=()=> 'pt-BR';window.calls=[];
          window.api=(path,options)=>new Promise((resolve,reject)=>{calls.push({path,options,resolve});
            options.signal.addEventListener('abort',()=>reject(new DOMException('cancelled','AbortError')))});
          window.projectSizePair=()=>({done:'0',total:'0',unit:'bytes'});window.projectStatusTone=()=> 'neutral';
          window.projectStatusTooltip=()=>'';window.fmt=String;window.escape=String;window.duration=String;
          window.money=String;window.syncSourceCreationProjectState=()=>{};window.loadProjectWaves=async()=>{};
          window.button=name=>{let b=document.getElementById(name);if(!b){b=document.createElement('button');b.id=name;document.querySelector('#buttons').append(b)}return b};
          window.timers={};const original=setTimeout;window.setTimeout=(fn,ms,...args)=>[120000,300000].includes(ms)
            ? (timers[ms]=fn,ms) : original(fn,ms,...args);
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=loader+'\n'+retainer+'\n'+show+'\n'+wrap)
        page.evaluate('() => {show()}')
        page.wait_for_function('calls.length===1')
        assert page.evaluate('calls[0].options.readTimeoutMs') == 0
        assert page.evaluate('calls[0].options.managedRead')
        page.evaluate('timers[120000]()')
        assert 'ainda' in page.locator('[role=status]').inner_text()
        assert page.locator('#summary').inner_text() == 'dados anteriores'
        page.evaluate("() => {projectId=2;show()}")
        page.wait_for_function('calls.length===2')
        assert page.evaluate('calls[0].options.signal.aborted')
        assert 'Preparando' in page.locator('#summary').inner_text()
        assert page.locator('#archive').is_disabled()
        page.evaluate("calls[1].resolve({name:'Novo projeto',status:'READY',source_count:1,inventory:{},waves:{},completion:{},cost:{}})")
        page.wait_for_function("document.querySelector('#summary').textContent.includes('READY')")
        assert page.locator('[role=status]').count() == 0
        browser.close()


def test_project_summary_recovers_from_read_failure_without_duplicate_refresh():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    loader=html[html.index('function scopedPanelLoader('):html.index('const taskPanelContext=')]
    show=next(line for line in html.splitlines() if line.startswith('    async function show()'))
    retainer=html[html.index('    let projectSummaryCache=null;'):html.index('    function projectStatusTooltip(')]
    start=html.index('    const originalProjectSummary=show;')
    wrap=html[start:html.index('    window.raijinRefreshProjectSummary=',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        install_freshness(page)
        page.set_content('<div id="summary"><div class="migration-project-summary">anterior</div></div><div id="buttons"></div>')
        page.evaluate('''()=>{
          window.summary=document.querySelector('#summary');window.projectSummaryReadController=null;
          window.projectId=1;window.selected=()=>projectId;window.raijinLocale=()=> 'pt-BR';window.calls=0;
          window.RaijinPanelReads={fetchLong:()=>{calls++;if(calls===1)return Promise.reject(Object.assign(Error('indisponível'),{status:503}));
            return Promise.resolve({name:'Projeto',status:'READY',source_count:1,inventory:{},waves:{},completion:{},cost:{}})}};
          window.projectSizePair=()=>({done:'0',total:'0',unit:'bytes'});window.projectStatusTone=()=> 'neutral';
          window.projectStatusTooltip=()=>'';window.fmt=String;window.escape=String;window.duration=String;window.money=String;
          window.syncSourceCreationProjectState=()=>{};window.loadProjectWaves=async()=>{};
          window.button=name=>{let b=document.getElementById(name);if(!b){b=document.createElement('button');b.id=name;document.querySelector('#buttons').append(b)}return b};
          window.timers=new Map();let next=0;Math.random=()=>0;
          window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);
        }''')
        page.add_script_tag(content=loader+'\n'+retainer+'\n'+show+'\n'+wrap)
        page.evaluate('''()=>{window.first=show().catch(()=>{});show().catch(()=>{});return first}''')
        assert page.locator('#summary').inner_text()=='anterior'
        assert page.evaluate('calls')==1
        assert page.evaluate('[...timers.values()].filter(t=>t.ms===5000).length')==1
        page.evaluate('''()=>{const [id,item]=[...timers.entries()].find(([,t])=>t.ms===5000);timers.delete(id);item.fn()}''')
        page.wait_for_function("document.querySelector('#summary').textContent.includes('READY')")
        assert page.evaluate('calls')==2
        browser.close()


def test_project_summary_explicit_failure_cancels_retry_and_preserves_data():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    loader=html[html.index('function scopedPanelLoader('):html.index('const taskPanelContext=')]
    show=next(line for line in html.splitlines() if line.startswith('    async function show()'))
    retainer=html[html.index('    let projectSummaryCache=null;'):html.index('    function projectStatusTooltip(')]
    start=html.index('    const originalProjectSummary=show;')
    wrap=html[start:html.index('    window.raijinRefreshProjectSummary=',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        install_freshness(page)
        page.set_content('<div id="summary"><div class="migration-project-summary">anterior</div></div><div id="buttons"></div>')
        page.evaluate('''()=>{window.summary=document.querySelector('#summary');window.projectSummaryReadController=null;
          window.projectId=1;window.selected=()=>projectId;window.raijinLocale=()=> 'pt-BR';window.calls=0;window.mode='transient';
          window.RaijinPanelReads={fetchLong:()=>{calls++;return Promise.reject(Object.assign(Error('indisponível'),
            {status:503,code:mode==='fatal'?'PROJECTION_PREPARATION_UNAVAILABLE':''}))}};
          window.button=name=>{let b=document.getElementById(name);if(!b){b=document.createElement('button');b.id=name;
            document.querySelector('#buttons').append(b)}return b};
          window.timers=new Map();let next=0;Math.random=()=>0;
          window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);}''')
        page.add_script_tag(content=loader+'\n'+retainer+'\n'+show+'\n'+wrap)
        page.evaluate('show().catch(()=>{})')
        assert page.evaluate('[...timers.values()].filter(t=>t.ms===5000).length')==1
        page.evaluate("mode='fatal';show().catch(()=>{})")
        assert page.evaluate('[...timers.values()].filter(t=>t.ms===5000).length')==0
        assert page.locator('#summary').inner_text()=='anterior'
        assert page.evaluate('calls')==2
        browser.close()


def test_project_summary_retry_stays_in_context_and_waits_for_visibility():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    loader=html[html.index('function scopedPanelLoader('):html.index('const taskPanelContext=')]
    show=next(line for line in html.splitlines() if line.startswith('    async function show()'))
    retainer=html[html.index('    let projectSummaryCache=null;'):html.index('    function projectStatusTooltip(')]
    start=html.index('    const originalProjectSummary=show;')
    wrap=html[start:html.index('    window.raijinRefreshProjectSummary=',start)]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        install_freshness(page)
        page.set_content('<div id="view-migrations" class="active"><div id="summary">anterior</div></div><div id="buttons"></div>')
        page.evaluate('''()=>{
          window.summary=document.querySelector('#summary');window.projectSummaryReadController=null;window.projectId=1;window.selected=()=>projectId;
          window.raijinLocale=()=> 'pt-BR';window.calls=0;window.hiddenState=false;
          Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
          window.RaijinPanelReads={fetchLong:()=>{calls++;return Promise.reject(Object.assign(Error('indisponível'),{status:503}))}};
          window.projectSizePair=()=>({done:'0',total:'0',unit:'bytes'});window.projectStatusTone=()=> 'neutral';window.projectStatusTooltip=()=>'';
          window.fmt=String;window.escape=String;window.duration=String;window.money=String;window.syncSourceCreationProjectState=()=>{};window.loadProjectWaves=async()=>{};
          window.button=name=>{let b=document.getElementById(name);if(!b){b=document.createElement('button');b.id=name;document.querySelector('#buttons').append(b)}return b};
          window.timers=new Map();let next=0;Math.random=()=>0;window.setTimeout=(fn,ms)=>{timers.set(++next,{fn,ms});return next};window.clearTimeout=id=>timers.delete(id);
        }''')
        page.add_script_tag(content=loader+'\n'+retainer+'\n'+show+'\n'+wrap)
        page.evaluate('show().catch(()=>{})')
        page.evaluate('''()=>{hiddenState=true;const [id,item]=[...timers.entries()].find(([,t])=>t.ms===5000);timers.delete(id);item.fn()}''')
        assert page.evaluate('calls')==1
        page.evaluate("projectId=2;document.dispatchEvent(new CustomEvent('raijin:project-changed'));hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
        assert page.evaluate('calls')==1
        browser.close()


def test_project_summary_distinguishes_unknown_from_real_zero():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    show = next(line for line in html.splitlines() if line.startswith('    async function show()'))
    size = next(line for line in html.splitlines() if line.startswith('    function projectSizePair('))
    retainer = html[html.index('    let projectSummaryCache=null;'):html.index('    function projectStatusTooltip(')]
    enhance = next(line for line in html.splitlines() if line.startswith('    function enhanceProjectDelivery('))
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        install_freshness(page)
        page.set_content('<div id="summary"></div><div id="buttons"></div>')
        page.evaluate('''() => {
          window.summary=document.querySelector('#summary');window.projectSummaryReadController=null;
          window.testProject=1;window.selected=()=>testProject;window.raijinLocale=()=> 'pt-BR';window.payload={name:'A',status:'READY',
            source_count:0,inventory:{objects:null,bytes:null,transferred_objects:null,transferred_bytes:null},
            waves:{total:null},completion:{},cost:{}};
          window.RaijinPanelReads={fetchLong:async()=>payload};window.projectStatusTone=()=> 'neutral';
          window.projectStatusTooltip=()=>'';window.fmt=String;window.escape=String;window.duration=String;
          window.money=String;window.syncSourceCreationProjectState=()=>{};
          window.button=name=>{let b=document.getElementById(name);if(!b){b=document.createElement('button');b.id=name;document.querySelector('#buttons').append(b)}return b};
        }''')
        page.add_script_tag(content=size+'\n'+retainer+'\n'+show+'\n'+enhance)
        page.evaluate('() => new MutationObserver(enhanceProjectDelivery).observe(summary,{childList:true,subtree:true})')
        page.evaluate('async () => {await show();enhanceProjectDelivery()}')
        metrics=page.locator('#summary .metric')
        assert '—' in page.locator('.migration-project-inventory-footer').inner_text()
        assert metrics.nth(1).locator('b').inner_text() == '0'
        assert metrics.nth(2).locator('b').inner_text() == '—'
        assert metrics.nth(3).locator('b').all_inner_texts() == ['—', '—']
        assert metrics.nth(4).locator('b').all_inner_texts() == ['—', '—']
        assert metrics.nth(4).locator('.migration-project-delivery-percent').all_inner_texts() == ['—', '—']
        assert 'Total de waves indisponível' in page.locator('#summary').inner_text()
        page.evaluate("async () => {payload.incomplete_reason='SOURCE_SCOPE_LIMIT';await show()}")
        assert 'totais completos do projeto estão indisponíveis' in page.locator('.project-summary-scope-limit').inner_text()
        page.evaluate('async () => {delete payload.incomplete_reason;await show()}')
        assert page.locator('.project-summary-scope-limit').count()==0
        page.evaluate('''async () => {payload.read_model={computed_at:'2024-06-01T12:00:00Z'};payload.waves.total=0;Object.assign(payload.inventory,
          {objects:0,bytes:0,transferred_objects:0,transferred_bytes:0});await show();enhanceProjectDelivery()}''')
        assert metrics.nth(2).locator('b').inner_text() == '0'
        assert 'Total de waves indisponível' not in page.locator('#summary').inner_text()
        assert metrics.nth(3).locator('b').all_inner_texts() == ['0', '0']
        assert metrics.nth(4).locator('b').all_inner_texts() == ['0', '0']
        assert metrics.nth(4).locator('.migration-project-delivery-percent').all_inner_texts() == ['0,00%', '0,00%']
        page.evaluate("""async () => {payload.status='UNKNOWN';payload.waves.total=null;Object.assign(payload.inventory,
          {objects:null,bytes:null,transferred_objects:null,transferred_bytes:null});await show()}""")
        assert metrics.nth(0).locator('strong').inner_text() == 'INDETERMINADO'
        assert metrics.nth(2).locator('b').inner_text() == '0'
        assert metrics.nth(3).locator('b').all_inner_texts() == ['0', '0']
        assert metrics.nth(4).locator('b').all_inner_texts() == ['0', '0']
        assert 'valores anteriores foram preservados' in page.locator('#summary').inner_text()
        assert '2024' in page.locator('#summary').inner_text()
        assert page.locator('#archive').is_disabled()
        page.evaluate("""async () => {payload.read_model.computed_at='2025-06-01T12:00:00Z';
          payload.inventory.objects=100;payload.inventory.bytes=2048;await show();enhanceProjectDelivery()}""")
        assert metrics.nth(4).locator('b').all_inner_texts() == ['0', '0,00']
        assert metrics.nth(4).locator('.migration-project-delivery-percent').all_inner_texts() == ['—', '—']
        page.evaluate("async () => {payload.read_model.computed_at='2024-06-01T12:00:00Z';await show();enhanceProjectDelivery()}")
        assert metrics.nth(4).locator('.migration-project-delivery-percent').all_inner_texts() == ['—', '—']
        page.evaluate("async () => {payload.inventory.objects=null;payload.inventory.bytes=null;testProject=2;await show()}")
        assert metrics.nth(2).locator('b').inner_text() == '—'
        assert metrics.nth(3).locator('b').all_inner_texts() == ['—', '—']
        assert 'Total de waves indisponível' in page.locator('#summary').inner_text()
        browser.close()
