"""The current permission report shares managed, cancellable reads."""
import os
from pathlib import Path
import pytest

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


@pytest.fixture
def page():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<main></main><div id="project-aws-permissions-modal"><button class="modal-close">Fechar</button></div>')
        page.evaluate('''()=>{window.project='1';window.calls=[];window.selected=()=>project;
          window.api=(path,options)=>new Promise((resolve,reject)=>{
            calls.push({path,options,resolve,reject});
            options.signal.addEventListener('abort',()=>reject(new DOMException('cancelled','AbortError')));
          });}''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        html = Path('app/static/index.html').read_text()
        section = html.split('    let permissionReportFlight=null;',1)[1].split("    document.addEventListener('click',async event=>{const button=event.target.closest?.('[data-connection-restore-test]')",1)[0]
        page.add_script_tag(content='let permissionReportFlight=null;'+section)
        yield page
        browser.close()


def test_same_project_coalesces_and_falls_back_to_managed_preview(page):
    page.evaluate('''()=>{window.result=null;window.a=loadCurrentAwsPermissionReport(1);window.b=loadCurrentAwsPermissionReport(1);
      a.then(value=>result=value)}''')
    page.wait_for_function('calls.length===1')
    assert page.evaluate('a===b && calls[0].options.managedRead') is True
    page.evaluate("calls[0].reject({status:404})")
    page.wait_for_function('calls.length===2')
    assert page.evaluate("calls[1].path.endsWith('/aws-permissions-preview') && calls[1].options.managedRead") is True
    page.evaluate('calls[1].resolve({preview:true})')
    page.wait_for_function('result!==null')
    assert page.evaluate('result.preview') is True


def test_project_change_cancels_old_read_and_never_returns_old_report(page):
    page.evaluate('''()=>{window.oldResult='pending';loadCurrentAwsPermissionReport(1).then(
      ()=>oldResult='wrong',error=>oldResult=error.name)}''')
    page.wait_for_function('calls.length===1')
    page.evaluate('''()=>{project='2';document.dispatchEvent(new Event('raijin:project-changed'));
      window.newResult=null;loadCurrentAwsPermissionReport(2).then(value=>newResult=value)}''')
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[0].options.signal.aborted') is True
    page.evaluate('calls[1].resolve({scope_changed_since_validation:false, project_id:2})')
    page.wait_for_function('newResult!==null && oldResult!=="pending"')
    assert page.evaluate('oldResult') == 'AbortError'
    assert page.evaluate('newResult.project_id') == 2


def test_closing_report_cancels_waiting_read(page):
    page.evaluate('''()=>{window.outcome='pending';loadCurrentAwsPermissionReport(1).then(
      ()=>outcome='wrong',error=>outcome=error.name)}''')
    page.wait_for_function('calls.length===1')
    page.locator('.modal-close').click()
    page.wait_for_function('outcome!=="pending"')
    assert page.evaluate('calls[0].options.signal.aborted') is True
    assert page.evaluate('outcome') == 'AbortError'


def test_report_waits_and_retries_after_admission(page):
    page.evaluate('''()=>{const timer=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>ms>=5000&&ms<7000?(window.retryReport=fn,timer(()=>{},ms)):timer(fn,ms,...args);
      window.result=null;loadCurrentAwsPermissionReport(1).then(value=>result=value)}''')
    page.wait_for_function('calls.length===1')
    page.evaluate("calls[0].resolve({raijin_async_read:{state:'WAITING',retry_after_seconds:5}})")
    page.wait_for_function('typeof retryReport==="function"')
    page.evaluate('retryReport()')
    page.wait_for_function('calls.length===2')
    page.evaluate('calls[1].resolve({scope_changed_since_validation:false,project_id:1})')
    page.wait_for_function('result!==null')
    assert page.evaluate('result.project_id') == 1


def test_refresh_after_mutation_does_not_share_older_inflight_read(page):
    page.evaluate('''()=>{window.first='pending';window.second=null;
      loadCurrentAwsPermissionReport(1).then(()=>first='wrong',error=>first=error.name)}''')
    page.wait_for_function('calls.length===1')
    page.evaluate('()=>{void loadCurrentAwsPermissionReport(1,{refresh:true}).then(value=>second=value)}')
    page.wait_for_function('calls.length===2')
    assert page.evaluate('calls[0].options.signal.aborted') is True
    page.evaluate('calls[1].resolve({scope_changed_since_validation:false,version:2})')
    page.wait_for_function('second!==null && first!=="pending"')
    assert page.evaluate('first') == 'AbortError'
    assert page.evaluate('second.version') == 2


def open_history(page):
    html = Path('app/static/index.html').read_text()
    page.evaluate("""()=>{
      window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';
      window.messages=[];window.say=m=>messages.push(m);window.opened=[];
      window.openAwsPermissionReport=report=>{
        opened.push(report);
        $('#project-aws-permissions-modal').innerHTML='<div id="project-aws-permissions-content"></div>';
      };
    }""")
    page.add_script_tag(content=html[html.index('const modalStack=[];'):].splitlines()[0])
    page.add_script_tag(content=html[html.index('    let permissionReportHistoryRender='):
                                     html.index('    const openAwsPermissionReportWithBatchDetails=')])
    page.evaluate("openAwsPermissionReport({project_id:1})")
    page.wait_for_function('calls.length===1')


@pytest.mark.parametrize('action', ["closeModal('#project-aws-permissions-modal')",
                                    "project='2';document.dispatchEvent(new Event('raijin:project-changed'))"])
def test_history_cancels_on_exit(page, action):
    open_history(page)
    page.evaluate(action)
    assert page.evaluate('calls[0].options.signal.aborted')
    assert page.evaluate('messages') == []


def test_history_pagination_and_snapshot_have_independent_slots(page):
    open_history(page)
    page.evaluate('calls[0].resolve({items:[{id:12}],next_before_id:12})')
    page.locator('#permission-report-history-more').click()
    page.evaluate("$('#permission-report-history-more').onclick()")
    page.select_option('#permission-report-history', '12')
    page.wait_for_function('calls.length===3')
    assert page.evaluate('calls.map(c=>c.path.split("/runs")[1])') == [
        '?limit=100', '?limit=100&before_id=12', '/12']
    page.evaluate('calls[1].resolve({items:[{id:11}]})')
    page.wait_for_function("$('#permission-report-history').options.length===3")
    assert page.locator('#permission-report-history').input_value() == '12'
    page.evaluate('calls[2].resolve({project_id:2,report_run_id:12,historical:true})')
    page.wait_for_function('messages.length===1')
    assert page.locator('#permission-report-history').input_value() == ''
    assert page.evaluate('opened.length') == 1
    page.select_option('#permission-report-history', '11')
    page.wait_for_function('calls.length===4')
    page.evaluate('calls[3].resolve({project_id:1,report_run_id:11,historical:true})')
    page.wait_for_function('opened.length===2')
    assert page.locator('#permission-report-history').input_value() == '11'


def test_scheduled_certification_refresh_cannot_replace_manual_history(page):
    open_history(page)
    html = Path('app/static/index.html').read_text()
    start = html.index("    document.addEventListener('raijin:operation-change',event=>{", html.index('    let activePermissionModalReport='))
    page.add_script_tag(content=html[start:html.index('    new MutationObserver(()=>{awsPermissionsButton', start)])
    page.evaluate("""()=>{
      calls[0].resolve({items:[{id:12}]});
      activePermissionModalReport={project_id:1,connections:[{restore_test:{existing_wave_id:123}}]};
      const timer=window.setTimeout;
      window.setTimeout=(fn,ms,...args)=>ms===1200?(window.refreshReport=fn,0):timer(fn,ms,...args);
      document.dispatchEvent(new CustomEvent('raijin:operation-change',{detail:{topics:['waves']}}));
    }""")
    page.evaluate('()=>{void refreshReport()}')
    page.wait_for_function('calls.length===2')
    page.select_option('#permission-report-history', '12')
    page.wait_for_function('calls.length===3')
    page.evaluate('calls[1].resolve({project_id:1,scope_changed_since_validation:false})')
    page.wait_for_function('permissionReportFlight===null')
    page.evaluate('calls[2].resolve({project_id:1,report_run_id:12,historical:true})')
    page.wait_for_function('opened.length>=2')
    assert page.evaluate('opened.map(r=>r.report_run_id)') == [None, 12]
