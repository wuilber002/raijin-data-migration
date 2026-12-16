"""The project selector retains its options during slow metadata reads."""
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


def test_project_catalog_retains_options_and_accepts_late_result():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    function = next(line for line in shell.splitlines() if line.startswith('    async function load(metadataOnly=false)'))
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<select id="projects"><option value="1" selected>Projeto anterior</option></select>')
        page.evaluate('''() => {
          window.select=document.querySelector('#projects');window.projectId='1';window.projectListReadController=null;window.projectCatalogRevision=0;
          window.raijinSelectedProjectId='1';window.persistProjectSelection=()=>{};window.escape=String;window.calls=[];
          window.api=(path,options)=>new Promise((resolve,reject)=>{calls.push({path,options,resolve});
            options.signal.addEventListener('abort',()=>reject(new DOMException('cancelled','AbortError')))});
          window.timers={};const original=setTimeout;window.setTimeout=(fn,ms,...args)=>[120000,300000].includes(ms)
            ? (timers[ms]=fn,ms) : original(fn,ms,...args);
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=function)
        page.evaluate('() => {load(true)}')
        page.wait_for_function('calls.length===1')
        assert page.evaluate('calls[0].options.readTimeoutMs') == 0
        assert page.evaluate('calls[0].options.managedRead')
        page.evaluate('timers[120000]()')
        assert 'ainda' in page.locator('[role=status]').inner_text()
        assert page.locator('#projects option').inner_text() == 'Projeto anterior'
        page.evaluate("calls[0].resolve([{id:1,name:'Projeto atualizado',status:'READY'}])")
        page.wait_for_function("document.querySelector('#projects').textContent.includes('Projeto atualizado')")
        assert page.locator('[role=status]').count() == 0
        assert page.locator('#projects').input_value() == '1'
        browser.close()


def test_queue_project_catalog_coalesces_refreshes_and_renders_late_data():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    helper = shell[shell.index('function scopedPanelLoader('):shell.index('const taskPanelContext=')]
    start = shell.index('    const options=scopedPanelLoader(')
    options = shell[start:shell.index('    window.raijinRefreshQueueProjectCatalog=options;', start)]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<select id="projects"><option value="1" selected>Anterior</option></select>')
        page.evaluate('''() => {
          window.select=document.querySelector('#projects');window.selected=()=> '1';window.escape=String;window.calls=[];
          window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=helper+'\n'+options)
        page.evaluate('() => {options();options();options()}')
        page.wait_for_function('calls.length===1')
        assert page.evaluate('calls[0].options.readTimeoutMs') == 0
        assert page.evaluate('calls[0].options.managedRead')
        assert page.locator('#projects option').inner_text() == 'Anterior'
        page.evaluate("calls[0].resolve([{id:1,name:'Atual',status:'READY'}])")
        page.wait_for_function('calls.length===2')
        assert 'Atual' in page.locator('#projects').inner_text()
        page.evaluate("calls[1].resolve([{id:1,name:'Atual',status:'READY'}])")
        page.wait_for_function("document.querySelector('#projects').value==='1'")
        assert page.evaluate('calls.length') == 2
        browser.close()


def test_project_catalog_coalesces_and_rechecks_after_project_creation():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    function = next(line for line in shell.splitlines() if line.startswith('    async function load(metadataOnly=false)'))
    start = shell.index('    const loadProjectCatalogUncoalesced=load;')
    wrapper = shell[start:shell.index('    window.raijinRefreshProjectCatalog=', start)]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<select id="projects"><option value="1" selected>Anterior</option></select>')
        page.evaluate('''() => {
          window.select=document.querySelector('#projects');window.projectId='1';window.projectListReadController=null;
          window.projectCatalogRevision=0;window.raijinSelectedProjectId='1';window.persistProjectSelection=()=>{};
          window.escape=String;window.calls=[];
          window.api=(path,options)=>new Promise((resolve,reject)=>{calls.push({path,options,resolve});
            options.signal.addEventListener('abort',()=>reject(new DOMException('cancelled','AbortError')))});
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=function+'\n'+wrapper)
        page.evaluate('() => {load(true);load(true)}')
        page.wait_for_function('calls.length===1')
        page.evaluate("() => {projectId='2';projectCatalogRevision++;load(true)}")
        assert not page.evaluate('calls[0].options.signal.aborted')
        page.evaluate("calls[0].resolve([{id:1,name:'Antigo',status:'READY'}])")
        page.wait_for_function('calls.length===2')
        assert page.evaluate('projectId') == '2'
        assert page.locator('#projects option').inner_text() == 'Anterior'
        page.evaluate("calls[1].resolve([{id:1,name:'Antigo',status:'READY'},{id:2,name:'Novo',status:'READY'}])")
        page.wait_for_function("document.querySelector('#projects').value==='2'")
        assert page.evaluate('calls.length') == 2
        browser.close()


def test_catalog_finishes_without_waiting_for_project_summary():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    function = next(line for line in shell.splitlines() if line.startswith('    async function load(metadataOnly=false)'))
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<select id="projects"><option value="1">Anterior</option></select>')
        page.evaluate('''() => {
          window.select=document.querySelector('#projects');window.projectId='1';window.projectListReadController=null;
          window.projectCatalogRevision=0;window.raijinSelectedProjectId='1';window.persistProjectSelection=()=>{};
          window.escape=String;window.selected=()=>1;window.say=()=>{};window.summary=document.createElement('div');
          window.show=()=>new Promise(resolve=>window.finishSummary=resolve);
          window.api=async()=>[{id:1,name:'Projeto',status:'READY'}];
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=function)
        page.evaluate('''() => {window.finished=false;load().then(()=>finished=true)}''')
        page.wait_for_function('finished && typeof finishSummary === "function"')
        assert page.locator('#projects').input_value() == '1'
        browser.close()


def test_catalog_retains_selection_when_a_newer_hint_is_pending():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    function = next(line for line in shell.splitlines() if line.startswith('    async function load(metadataOnly=false)'))
    start = shell.index('    const loadProjectCatalogUncoalesced=load;')
    wrapper = shell[start:shell.index('    window.raijinRefreshProjectCatalog=', start)]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<select id="projects"><option value="2" selected>Projeto</option></select>')
        page.evaluate('''() => {
          window.select=document.querySelector('#projects');window.projectId='2';window.projectListReadController=null;
          window.projectCatalogRevision=0;window.raijinSelectedProjectId='2';window.persistProjectSelection=()=>{};
          window.escape=String;window.calls=[];
          window.api=(path,options)=>new Promise(resolve=>calls.push({path,options,resolve}));
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=function+'\n'+wrapper)
        page.evaluate('() => {load(true);load(true)}')
        page.wait_for_function('calls.length===1')
        page.evaluate("calls[0].resolve([{id:1,name:'Antigo',status:'READY'}])")
        page.wait_for_function('calls.length===2')
        assert page.evaluate('projectId') == '2'
        assert page.locator('#projects').input_value() == '2'
        assert 'Carregando projeto' in page.locator('#projects').inner_text()
        page.evaluate("calls[1].resolve([{id:2,name:'Atual',status:'READY'}])")
        page.wait_for_function("document.querySelector('#projects').textContent.includes('Atual')")
        assert page.evaluate('projectId') == '2'
        browser.close()


def test_project_creation_updates_summary_context_before_catalog_finishes():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    handler = next(line for line in shell.splitlines() if "document.addEventListener('raijin:project-created',event=>" in line)
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div></div>')
        page.evaluate('''() => {window.projectCatalogRevision=0;window.projectId='1';window.calls=[];
          window.show=async()=>calls.push(['summary',projectId]);
          window.load=metadata=>{calls.push(['catalog',metadata]);return new Promise(()=>{})};window.say=()=>{}}''')
        page.add_script_tag(content=handler)
        page.evaluate("document.dispatchEvent(new CustomEvent('raijin:project-created',{detail:{projectId:'2'}}))")
        assert page.evaluate('calls') == [['summary','2'],['catalog',True]]
        assert page.evaluate('projectCatalogRevision') == 1
        browser.close()


def test_archiving_clears_summary_context_before_catalog_finishes():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    handler = next(line for line in shell.splitlines() if "button('archive').onclick=async" in line)
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div></div>')
        page.evaluate('''() => {window.projectCatalogRevision=0;window.projectId='1';window.raijinSelectedProjectId='1';window.calls=[];
          window.archiveButton={};window.button=()=>archiveButton;window.selected=()=>1;window.say=()=>{};
          window.ask=async()=>true;window.api=async path=>path.endsWith('/summary')?{name:'P',sources:[]}:{ok:true};
          window.show=async()=>calls.push(['summary',projectId]);
          window.load=metadata=>{calls.push(['catalog',metadata]);return new Promise(resolve=>window.finishCatalog=resolve)};
          window.refreshMigration=async()=>calls.push(['migration']);
        }''')
        page.add_script_tag(content=handler)
        page.evaluate('() => {window.pendingArchive=archiveButton.onclick()}')
        page.wait_for_function('calls.length===2')
        assert page.evaluate('calls') == [['summary',''],['catalog',True]]
        assert page.evaluate('projectCatalogRevision') == 1
        page.evaluate('finishCatalog();pendingArchive')
        assert page.evaluate('calls')[-1] == ['migration']
        browser.close()


def test_removed_selected_project_clears_context_even_on_metadata_refresh():
    playwright = pytest.importorskip('playwright.sync_api')
    shell = Path('app/static/index.html').read_text()
    function = next(line for line in shell.splitlines() if line.startswith('    async function load(metadataOnly=false)'))
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<select id="projects"><option value="1" selected>Antigo</option></select>')
        page.evaluate('''() => {
          window.select=document.querySelector('#projects');window.projectId='1';window.projectListReadController=null;
          window.projectCatalogRevision=0;window.raijinSelectedProjectId='1';window.persistProjectSelection=()=>{};
          window.escape=String;window.calls=[];window.api=async()=>[];window.say=()=>{};
          window.show=async()=>calls.push(['summary',projectId]);
          document.addEventListener('raijin:project-changed',event=>calls.push(['change',event.detail.projectId]));
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=function)
        page.evaluate('load(true)')
        assert page.evaluate('calls') == [['change',''],['summary','']]
        assert page.evaluate('raijinSelectedProjectId') == ''
        browser.close()
