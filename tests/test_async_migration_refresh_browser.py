"""Restoring the migrations view does not serialize independent panels."""
import os
from pathlib import Path
import pytest

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium UI tests')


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
