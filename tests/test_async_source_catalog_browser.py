"""Source selection survives a slow, shared initial catalog request."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def test_explicit_projection_failure_cancels_older_catalog_retry():
    playwright=pytest.importorskip('playwright.sync_api')
    html=Path('app/static/index.html').read_text()
    start=html.index("let sourceListState='loading'")
    end=html.index('async function selectSource()',start)
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<button id="source-select-trigger">Selecione</button>')
        page.evaluate('''()=>{window.$=s=>document.querySelector(s);window.sources=[];window.sourceCatalogRevision=0;
          window.renderSourceCombobox=()=>{};window.renderS3BucketOptions=()=>{};window.say=()=>{};
          window.mode='transient';window.calls=0;window.timers=new Map();const set=window.setTimeout,clear=window.clearTimeout;
          window.setTimeout=(fn,ms,...args)=>ms===30000?(timers.set(991,fn),991):set(fn,ms,...args);
          window.clearTimeout=id=>timers.delete(id)||clear(id);
          window.api=async()=>{calls++;throw Object.assign(Error('indisponível'),{status:503,
            code:mode==='fatal'?'PROJECTION_PREPARATION_UNAVAILABLE':''})};}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=html[start:end])
        page.evaluate('loadSources().catch(()=>{})')
        assert page.evaluate('timers.size')==1
        page.evaluate("mode='fatal';loadSources().catch(()=>{})")
        assert page.evaluate('timers.size')==0
        assert page.evaluate('sourceListState')=='error'
        assert page.evaluate('calls')==2
        browser.close()


def test_source_catalog_waits_for_late_response_and_shares_one_read():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    start = html.index("let sourceListState='loading'")
    end = html.index('async function selectSource()', start)
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<button id="source-select-trigger">Selecione</button>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.sources=[];window.sourceCatalogRevision=0;window.raijinLocale=()=> 'pt-BR';
          window.raijinSelectedProjectId='1';window.calls=[];window.applied=[];
          window.renderSourceCombobox=()=>{};window.renderS3BucketOptions=()=>{};
          window.applyProjectSourceContext=async()=>{applied.push(raijinSelectedProjectId)};
          window.say=()=>{};window.timers={};const original=setTimeout;
          window.setTimeout=(fn,ms,...args)=>[120000,300000].includes(ms)?(timers[ms]=fn,ms):original(fn,ms,...args);
          window.api=(path,options)=>new Promise(resolve=>{calls.push({path,options,resolve})});
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=html[start:end])
        page.evaluate('''() => {loadSources({waitForSource:false});loadSources({waitForSource:false})}''')
        page.wait_for_function('calls.length===1')
        assert page.evaluate('calls[0].options.readTimeoutMs') == 0
        assert page.evaluate('calls[0].options.managedRead') is True
        page.evaluate('timers[120000]()')
        assert 'ainda' in page.locator('#source-list-progress').inner_text()
        page.evaluate('timers[300000]()')
        assert 'pendente' in page.locator('#source-list-progress').inner_text()
        assert not page.evaluate('calls[0].options.signal.aborted')
        page.evaluate("raijinSelectedProjectId='2';calls[0].resolve([{id:42,name:'source'}])")
        page.wait_for_function('sources.length===1 && applied.length===2')
        assert page.evaluate('applied') == ['2','2']
        assert page.locator('#source-list-progress').count() == 0
        browser.close()


def test_source_catalog_rechecks_if_a_mutation_completes_during_the_read():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    start = html.index("let sourceListState='loading'")
    end = html.index('async function selectSource()', start)
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<button id="source-select-trigger">Selecione</button>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.sources=[];window.sourceCatalogRevision=0;
          window.renderSourceCombobox=()=>{};window.renderS3BucketOptions=()=>{};
          window.applyProjectSourceContext=async()=>{};window.say=()=>{};window.calls=[];
          window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=html[start:end])
        page.evaluate('() => {loadSources({waitForSource:false})}')
        page.wait_for_function('calls.length===1')
        page.evaluate("sourceCatalogHintPending=true;sourceCatalogRevision++;calls[0].resolve([{id:1,name:'antiga'}])")
        page.wait_for_function('calls.length===2')
        assert page.evaluate('sources.length') == 0
        assert not page.evaluate('sourceCatalogHintPending')
        page.evaluate("calls[1].resolve([{id:1,name:'nova'}])")
        page.wait_for_function("sources.length===1 && sources[0].name==='nova'")
        browser.close()


def test_source_hint_during_read_schedules_one_deferred_refresh():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    start = html.index("let sourceListState='loading'")
    end = html.index('async function selectSource()', start)
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<button id="source-select-trigger">Selecione</button>')
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.sources=[];window.sourceCatalogRevision=0;window.calls=[];
          window.renderSourceCombobox=()=>{};window.renderS3BucketOptions=()=>{};window.applyProjectSourceContext=async()=>{};
          window.say=()=>{};window.hints=0;document.addEventListener('raijin:source-catalog-stale',()=>hints++);
          window.timers={};const original=setTimeout;window.setTimeout=(fn,ms,...args)=>ms===5000
            ?(timers[ms]=fn,ms):original(fn,ms,...args);
          window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=html[start:end])
        page.evaluate('() => {loadSources({waitForSource:false})}')
        page.wait_for_function('calls.length===1')
        page.evaluate("sourceCatalogHintPending=true;calls[0].resolve([{id:1,name:'primeira'}])")
        page.wait_for_function("sources.length===1 && typeof timers[5000]==='function'")
        assert page.evaluate('hints') == 0
        page.evaluate('timers[5000]()')
        assert page.evaluate('hints') == 1
        browser.close()
