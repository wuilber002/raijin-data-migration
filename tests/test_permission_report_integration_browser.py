"""Browser, authenticated HTTP and PostgreSQL admission for permission report."""
import json
import os
import socket
import time
from datetime import timedelta
from pathlib import Path
from threading import Thread

import pytest
from sqlalchemy.orm import Session, sessionmaker

from test_maintenance_http import http_runtime
from test_cost_pricing_reads_postgres import pricing_postgres
from app import console_read_admission as admission, main
from app.web_auth import load_web_auth_settings

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium test')


def check_history(page, context, html, factory, project_id, origin):
    """Read persisted history even when both aggregate slots are occupied."""
    import httpx
    with factory.begin() as session:
        other = main.MigrationProject(name='unrelated-project')
        session.add(other)
        session.flush()
        session.add_all([
            main.ProjectAwsPermissionReportRun(
                id=i, project_id=project_id,
                report_json=json.dumps(dict(project_id=project_id, project_name='browser-report-project',
                                            marker=f'run-{i}', sources=[], connections=[])))
            for i in range(1, 103)])
        session.add(main.ProjectAwsPermissionReportRun(
            id=103, project_id=other.id, report_json=json.dumps(dict(project_id=other.id))))
    base = f'{origin}/api/migration-projects/{project_id}/aws-permissions-report/runs'
    with httpx.Client(timeout=5) as anonymous:
        for path in (base, base+'/1'):
            assert anonymous.get(path).status_code == 401
    assert context.request.get(base+'/103').status == 404
    assert context.request.get(base+'?limit=101').status == 422
    page.evaluate("""()=>{
      window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';
      window.messages=[];window.say=m=>messages.push(m);window.opened=[];
      document.body.innerHTML='<section id="project-aws-permissions-modal"></section>';
      window.openAwsPermissionReport=report=>{
        opened.push(report);
        $('#project-aws-permissions-modal').innerHTML='<div id="project-aws-permissions-content"></div>';
      };
    }""")
    page.add_script_tag(content=html[html.index('    let permissionReportHistoryRender='):
                                     html.index('    const openAwsPermissionReportWithBatchDetails=')])
    with page.expect_response(base+'?limit=100') as response:
        page.evaluate("openAwsPermissionReport(result)")
    data = response.value.json()
    assert data['next_before_id'] == 3
    assert [row['id'] for row in data['items']] == list(range(102, 2, -1))
    assert all(set(row) == {'id', 'generated_at'} for row in data['items'])
    with page.expect_response(base+'?limit=100&before_id=3'):
        page.locator('#permission-report-history-more').click()
    page.wait_for_function("$('#permission-report-history').options.length===103")
    assert page.locator('#permission-report-history-more').is_hidden()
    with page.expect_response(base+'/1'):
        page.select_option('#permission-report-history', '1')
    page.wait_for_function("opened.length===2 && statuses.length===7")
    assert page.evaluate("opened[1].historical && opened[1].marker==='run-1'")
    assert page.locator('#permission-report-history').input_value() == '1'
    assert page.evaluate('messages') == []
    assert page.evaluate('statuses.slice(3)') == [200]*4
    # Concurrent HTTP requests sharing one browser session, outside the tab queue.
    # Include both pages and detail with a nontrivial persisted payload. Only the
    # detail endpoint should fetch the full text column from PostgreSQL.
    from sqlalchemy import event
    with factory.begin() as session:
        run = session.get(main.ProjectAwsPermissionReportRun, 2)
        run.report_json = json.dumps(dict(project_id=project_id, marker='x'*262144))
    queries = []
    def capture(_conn, _cursor, statement, _params, _ctx, _many):
        if 'FROM project_aws_permission_report_runs' in statement:
            queries.append(statement)
    engine = factory.kw['bind']
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        results = page.evaluate("""async base=>Promise.all(Array.from({length:6}, async (_,index)=>{
          const start=performance.now();
          const response=await fetch(base+['?limit=100','?limit=100&before_id=3','/2'][index%3],
            {cache:'no-store'});
          const body=await response.json();
          return [response.status,body.items?.length??body.marker?.length,performance.now()-start];
        }))""", base)
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert [(status, size) for status, size, _ in results] == [(200,100),(200,2),(200,262144)]*2
    assert len(queries) == 6
    assert sum('report_json' in sql for sql in queries) == 2
    print('History concurrent HTTP durations (ms):', [round(row[2]) for row in results])


def test_viewer_waits_for_slot_then_gets_unvalidated_preview(pricing_postgres, monkeypatch):
    import uvicorn
    sync_playwright = pytest.importorskip('playwright.sync_api').sync_playwright
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE':'local', 'RAIJIN_WEB_BIND_HOST':'127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    with factory.begin() as session:
        session.add(main.RuntimeSettings(id=1))
        user = main.ConsoleUser(username='permission-browser', role='VIEWER', password_hash='unused', must_change_password=False)
        session.add(user); session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('browser-token'),
            csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
        project = main.MigrationProject(name='browser-report-project')
        session.add(project); session.flush(); project_id=project.id
        session.add(main.Source(name='report-source', s3_bucket='report-source', aws_region='us-east-1',
                                destination_bucket='target', migration_project_id=project_id))
    sock = socket.socket(); sock.bind(('127.0.0.1',0)); sock.listen(128)
    origin = f'http://127.0.0.1:{sock.getsockname()[1]}'
    server = uvicorn.Server(uvicorn.Config(main.app, log_level='error', lifespan='off', timeout_graceful_shutdown=3))
    thread = Thread(target=server.run, kwargs={'sockets':[sock]}, daemon=True); thread.start()
    try:
        deadline = time.monotonic()+10
        while not server.started and time.monotonic()<deadline: time.sleep(.05)
        assert server.started
        html = Path('app/static/index.html').read_text()
        section = html.split('    let permissionReportFlight=null;',1)[1].split("    document.addEventListener('click',async event=>{const button=event.target.closest?.('[data-connection-restore-test]')",1)[0]
        with Session(engine) as first, Session(engine) as second, sync_playwright() as runner:
            assert admission.try_admit(first,'operations',1)
            assert admission.try_admit(second,'operations',2)
            browser = runner.chromium.launch(headless=True)
            try:
                context = browser.new_context(bypass_csp=True)
                context.add_cookies([{'name':main.CONSOLE_SESSION_COOKIE,'value':'browser-token','url':origin}])
                page=context.new_page();page.goto(origin+f'/api/migration-projects/{project_id}/aws-permissions-preview?managed_read=true')
                page.set_content('<main></main>')
                page.evaluate('''projectId=>{window.selected=()=>String(projectId);window.statuses=[];window.result=null;
                  Math.random=()=>0;const timer=window.setTimeout;
                  window.setTimeout=(fn,ms,...args)=>ms===5000?(window.retryReport=fn,timer(()=>{},ms)):timer(fn,ms,...args);
                  window.api=async(path,options)=>{const response=await fetch(path+(options.managedRead?(path.includes('?')?'&':'?')+'managed_read=true':''),{signal:options.signal});
                    statuses.push(response.status);const body=await response.json();if(!response.ok){const error=new Error('HTTP '+response.status);error.status=response.status;throw error}return body};}''', project_id)
                page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
                page.add_script_tag(content='let permissionReportFlight=null;'+section)
                page.evaluate('''id=>{void loadCurrentAwsPermissionReport(id).then(value=>result=value)}''',project_id)
                page.wait_for_function('typeof retryReport === "function"')
                assert page.evaluate('statuses') == [202]
                first.rollback();page.evaluate('retryReport()')
                page.wait_for_function('result!==null')
                assert page.evaluate('statuses') == [202,404,200]
                assert page.evaluate('result.preview && !result.ready && result.sources[0].checks[0].status==="UNKNOWN"')
                assert admission.try_admit(first,'operations',1)
                check_history(page, context, html, factory, project_id, origin)
            finally:
                browser.close()
    finally:
        server.should_exit=True;thread.join(timeout=10);sock.close()
        assert not thread.is_alive()
