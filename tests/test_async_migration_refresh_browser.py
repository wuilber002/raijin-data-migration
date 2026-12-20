"""Restoring the migrations view does not serialize independent panels."""
import os
from pathlib import Path
import pytest

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium UI tests')


@pytest.mark.parametrize('role,navigate,resumed',[
    ('VIEWER',False,False),('OPERATOR',False,True),('ADMIN',False,True),('ADMIN',True,False)])
def test_initial_migration_resumes_only_after_authorization_and_without_new_navigation(role,navigate,resumed):
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    start=shell.index('const requestedInitialView=')
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        page.route('http://raijin.test/**',lambda route:route.fulfill(content_type='text/html',
            body='<main id="view-dashboard" class="active"></main>'))
        page.goto('http://raijin.test/?view=migrations')
        page.evaluate("""()=>{window.$=s=>document.querySelector(s);window.calls=[];
          window.showView=(view,opts)=>{if(opts.load!==false)calls.push(view)}}""")
        page.add_script_tag(content=shell[start:shell.index('renderOperationalTicker();',start)])
        assert page.evaluate('calls')==[]
        if navigate:
            page.evaluate("document.dispatchEvent(new Event('raijin:view-changed'))")
        page.evaluate("""role=>{window.raijinConsoleRole=role;
          document.dispatchEvent(new Event('raijin:auth-ready'));
          document.dispatchEvent(new Event('raijin:auth-ready'))}""",role)
        assert page.evaluate('calls')==(['migrations'] if resumed else [])
        browser.close()


def test_refresh_starts_activity_while_source_catalog_waits():
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    code=shell[shell.index('async function refreshMigration()'):shell.index("document.addEventListener('visibilitychange',()=>{if(!document.hidden&&$('#view-migrations')")]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page()
        page.evaluate('''() => {
          window.calls=[];window.loadSources=options=>{calls.push(['sources',options]);return new Promise(resolve=>window.finishCatalog=resolve)};
          window.loadTasks=async()=>calls.push(['tasks']);window.loadEvents=async()=>calls.push(['events']);
        }''')
        page.add_script_tag(content=code)
        page.evaluate('window.done=false;void refreshMigration().then(()=>done=true)')
        assert page.evaluate('calls') == [['sources',{'waitForSource':False,'loadSelected':True}],['tasks'],['events']]
        assert page.evaluate('done') is False
        page.evaluate('finishCatalog()')
        page.wait_for_function('done')
        browser.close()


@pytest.mark.parametrize('selected',['','64'])
def test_initial_refresh_starts_activity_without_waiting_for_catalog(selected):
    playwright=pytest.importorskip('playwright.sync_api')
    shell=Path('app/static/index.html').read_text()
    code=shell[shell.index('async function refreshAll(){'):shell.index('let activityRefreshTimer=',shell.index('async function refreshAll(){'))]
    # Extract only the function, not later bootstrap side effects.
    code=code[:code.index('\n}')+2]
    with playwright.sync_playwright() as p:
        browser=p.chromium.launch(headless=True);page=browser.new_page()
        page.set_content('<div id="view-migrations" class="view active"></div>')
        page.evaluate('''selected=>{
          window.$=s=>document.querySelector(s);window.selectedSource=selected;window.calls=[];
          for(const name of ['loadSettings','loadOciBuckets','loadAwsConnections','loadTasks','loadEvents','loadRuntime'])
            window[name]=async()=>{calls.push(name)};
          window.loadSources=options=>{calls.push('loadSources');return new Promise(resolve=>window.finishCatalog=resolve)};
        }''',selected)
        page.add_script_tag(content=code)
        page.evaluate('window.done=false;void refreshAll().then(()=>done=true)')
        page.wait_for_function("calls.includes('loadSources')")
        assert page.evaluate("calls.includes('loadTasks')")
        assert page.evaluate("calls.filter(item=>item==='loadEvents').length")==1
        assert not page.evaluate('done')
        page.evaluate('finishCatalog()');page.wait_for_function('done')
        browser.close()
