"""The project selector retains its options during slow metadata reads."""
import json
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


def test_global_queue_ignores_project_catalog_notices_until_migrations():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.add_script_tag(content=Path('app/static/console-publication-refresh.js').read_text())
        result=page.evaluate("""async()=>{
          const path='/api/migration-projects?selector=true';
          window.apiReadCache=new Map([[path,{pending:false}]]);
          const calls=[];
          window.raijinRefreshProjectCatalog=async()=>calls.push('migrations');
          const changes=Array(3).fill({kind:'CONSOLE_PROJECTION_PUBLISHED',family:'projects'});
          const count=await RaijinPublicationRefresh.refresh(changes,{view:'queue'});
          const retained=apiReadCache.has(path);
          await RaijinPublicationRefresh.refresh(changes,{view:'migrations'});
          return [count,retained,calls,apiReadCache.has(path)];
        }""")
        assert result==[0,True,['migrations'],False]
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


def archive_handler():
    shell = Path('app/static/index.html').read_text()
    catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
              for locale in ('pt-BR','en-US')}
    init="window.locale='pt-BR';window.$=s=>document.querySelector(s);window.catalogs="+json.dumps(catalogs)
    init+=r";window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');"
    start=shell.index('async function confirmLocalizedAction(')
    helper=shell[start:shell.index('\n}',start)+2]
    return init+'\n'+helper+'\n'+shell[shell.index('    let archiveFlight='):shell.index('    // Selecting a source does not change')]


@pytest.mark.parametrize('stage',['preview','confirm','post'])
def test_archive_never_targets_replacement_project(stage):
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<button></button>')
        page.evaluate('''stage=>{
          window.button=()=>document.querySelector('button');window.projectId='1';window.selected=()=>Number(projectId);
          window.projectCatalogRevision=0;window.posts=[];window.previews=[];window.messages=[];
          window.say=message=>messages.push(message);window.load=async()=>{};
          const wait=async step=>{if(stage===step)await new Promise(resolve=>window.finish=resolve)};
          window.ask=async message=>{messages.push(message);await wait('confirm');return true};
          window.api=async(path,opts)=>{
            if(opts.method==='POST'){posts.push(path);await wait('post');return {}}
            previews.push([path,opts.managedRead]);await wait('preview');
            return {id:1,name:'A',names:['origem'],has_more:true}
          };
        }''',stage)
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=archive_handler())
        page.evaluate('()=>{window.pending=button().onclick();button().onclick()}')
        page.wait_for_function("typeof finish==='function'")
        page.evaluate("()=>{projectId='2';document.dispatchEvent(new Event('raijin:project-changed'));finish();return pending}")
        assert page.evaluate('previews')==[['/api/migration-projects/1/archive-preview',True]]
        assert page.evaluate('posts')==(['/api/migration-projects/1/archive'] if stage=='post' else [])
        assert page.evaluate('projectId')=='2'
        assert page.evaluate('messages.length')==(0 if stage=='preview' else 1)
        if stage!='preview':
            assert 'primeiras 100' in page.evaluate('messages[0]')
        browser.close()


def test_archiving_clears_summary_context_before_catalog_finishes():
    playwright = pytest.importorskip('playwright.sync_api')
    handler = archive_handler()
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div></div>')
        page.evaluate('''() => {window.projectCatalogRevision=0;window.projectId='1';window.raijinSelectedProjectId='1';window.calls=[];
          window.archiveButton=document.createElement('button');window.button=()=>archiveButton;window.selected=()=>Number(projectId);window.say=()=>{};
          window.ask=async()=>true;window.api=async path=>path.endsWith('/archive-preview')?{id:1,name:'P',names:[],has_more:false}:{ok:true};
          window.show=async()=>calls.push(['summary',projectId]);
          window.load=metadata=>{calls.push(['catalog',metadata]);return new Promise(resolve=>window.finishCatalog=resolve)};
          window.refreshMigration=async()=>calls.push(['migration']);
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=handler)
        page.evaluate('() => {window.pendingArchive=archiveButton.onclick()}')
        page.wait_for_function('calls.length===2')
        assert page.evaluate('calls') == [['summary',''],['catalog',True]]
        assert page.evaluate('projectCatalogRevision') == 1
        page.evaluate('finishCatalog();pendingArchive')
        assert page.evaluate('calls')[-1] == ['migration']
        browser.close()


def test_archive_confirmation_relocalizes_without_submitting():
    playwright=pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        page.set_content('<button id="archive"></button><p id="confirm-modal-message"></p><button id="confirm-modal-submit"></button>')
        page.evaluate("""()=>{
          window.button=()=>document.querySelector('#archive');window.selected=()=>1;window.posts=[];
          window.api=async(path,opts)=>{if(opts.method==='POST')posts.push(path);
            return {id:1,name:'Project A',names:['source-a'],has_more:true}};
          window.ask=(message,{confirmLabel})=>new Promise(resolve=>{
            document.querySelector('#confirm-modal-message').textContent=message;
            document.querySelector('#confirm-modal-submit').textContent=confirmLabel;window.answer=resolve;
          });
        }""")
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=archive_handler())
        page.evaluate('window.pending=button().onclick();undefined')
        page.wait_for_function('typeof answer==="function"')
        assert 'primeiras 100' in page.locator('#confirm-modal-message').inner_text()
        page.evaluate("locale='en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
        assert 'first 100 shown' in page.locator('#confirm-modal-message').inner_text()
        assert page.locator('#confirm-modal-submit').inner_text()=='Archive project'
        page.evaluate('answer(false);pending')
        assert page.evaluate('posts')==[]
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
