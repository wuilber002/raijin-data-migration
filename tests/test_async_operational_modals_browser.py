"""The actual task and event modal loaders use coordinated scoped reads."""
import json
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')


@pytest.fixture
def page():
    playwright = pytest.importorskip('playwright.sync_api')
    html = Path('app/static/index.html').read_text()
    tasks = html[html.index('function scopedPanelLoader('):html.index('function discoveryCheckpoint(')]
    start = html.index('const eventPanelContext=')
    end = html.index('function loadEvents(){return loadEventPanel()}', start)
    events = html[start:end + len('function loadEvents(){return loadEventPanel()}')]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('''<div id="durable-queue-modal" class="hidden"><select id="task-state"><option value="">Todos</option><option>RUNNING</option></select>
          <button id="task-recover-expired"></button><div id="tasks">tarefas anteriores</div></div>
          <div id="operational-history-modal" class="hidden"><div id="events">eventos anteriores</div></div>''')
        catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                  for locale in ('en-US','pt-BR')}
        page.evaluate(r"""catalogs=>{
          window.locale='pt-BR';
          window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
        }""", catalogs)
        page.evaluate('''() => {
          window.$=selector=>document.querySelector(selector);window.raijinLocale=()=>locale;
          window.raijinSelectedProjectId='1';window.selectedSource='10';window.calls=[];
          window.escape=value=>String(value);window.api=(path,options)=>new Promise((resolve,reject)=>{
            calls.push({path,options,resolve});options.signal.addEventListener('abort',()=>reject(new DOMException('cancelled','AbortError')));
          });
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=tasks+'\n'+events)
        yield page
        browser.close()


def test_events_keep_result_and_coalesce_refresh_without_timeout(page):
    page.evaluate('loadEvents()')
    assert page.evaluate('calls.length') == 0
    page.evaluate("() => {document.querySelector('#operational-history-modal').classList.remove('hidden'); loadEvents();loadEvents();loadEvents()}")
    page.wait_for_function('calls.length===1')
    assert page.evaluate('calls[0].options.readTimeoutMs') == 0
    assert page.evaluate('calls[0].options.managedRead') is True
    assert page.locator('#events').inner_text() == 'eventos anteriores'
    page.evaluate("calls[0].resolve([{kind:'PRIMEIRO',message:'ok'}])")
    page.wait_for_function("document.querySelector('#events').textContent.includes('PRIMEIRO')")
    page.wait_for_function('calls.length===2')
    page.evaluate("calls[1].resolve([{kind:'SEGUNDO',message:'ok'}])")
    page.wait_for_function("document.querySelector('#events').textContent.includes('SEGUNDO')")
    assert page.evaluate('calls.length') == 2


def test_events_cancel_old_source_and_tasks_cancel_old_filter(page):
    page.evaluate("() => {document.querySelector('#operational-history-modal').classList.remove('hidden');loadEvents()}")
    page.wait_for_function('calls.length===1')
    page.evaluate("() => {selectedSource='11';document.dispatchEvent(new Event('raijin:source-changed'));loadEvents()}")
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[0].options.signal.aborted')
    assert 'source_id=11' in page.evaluate('calls[1].path')
    page.evaluate("calls[1].resolve([{kind:'NOVA',message:'ok'}])")
    page.wait_for_function("document.querySelector('#events').textContent.includes('NOVA')")
    page.evaluate("() => {document.querySelector('#durable-queue-modal').classList.remove('hidden');loadTasks()}")
    page.wait_for_function('calls.length===3')
    page.evaluate("() => {document.querySelector('#task-state').value='RUNNING';loadTasks()}")
    page.wait_for_function('calls.length===4')
    assert page.evaluate('calls[2].options.signal.aborted')
    assert 'state=RUNNING' in page.evaluate('calls[3].path')
    page.evaluate('calls[3].resolve([])')
    page.wait_for_function("document.querySelector('#tasks').textContent.includes('Fila vazia')")


def test_event_history_switches_language_without_replacing_rows_or_reading(page):
    page.evaluate("$('#operational-history-modal').classList.remove('hidden');void loadEvents()")
    page.wait_for_function('calls.length===1')
    page.evaluate("calls[0].resolve([{created_at:'2026-12-23T11:00:00Z',kind:'DISCOVERY_JOB_CANCELLED',message:'Evidência original'}])")
    page.wait_for_function("$('#events th')?.textContent==='Quando'")
    page.evaluate("""() => {
      window.originalRow=$('#events tbody tr');locale='en-US';
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""")
    assert page.locator('#events th').all_text_contents()==['When','Event','Source','Wave','Detail']
    assert 'Evidência original' in page.locator('#events tbody').inner_text()
    assert page.evaluate("originalRow===$('#events tbody tr')&&calls.length===1")


def test_recovery_action_is_disabled_until_new_project_or_filter_is_loaded(page):
    page.evaluate("() => {document.querySelector('#durable-queue-modal').classList.remove('hidden');loadTasks()}")
    page.wait_for_function('calls.length===1')
    page.evaluate("calls[0].resolve([{id:1,kind:'TEST',state:'RUNNING',recoverable:true}])")
    page.wait_for_function("!document.querySelector('#task-recover-expired').disabled")
    page.evaluate("() => {document.querySelector('#task-state').value='RUNNING';loadTasks()}")
    page.wait_for_function('calls.length===2')
    assert page.locator('#task-recover-expired').is_disabled()
    page.evaluate('calls[1].resolve([])')
    page.wait_for_function("document.querySelector('#tasks').textContent.includes('Fila vazia')")
    assert page.locator('#task-recover-expired').is_disabled()
