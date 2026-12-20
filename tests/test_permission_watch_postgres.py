"""Real viewer, permission SSE and PostgreSQL, without a provider worker."""
import os
import socket
import time
from datetime import timedelta
from pathlib import Path
from threading import Thread

import pytest

import test_maintenance_http
from sqlalchemy.orm import sessionmaker
from test_cost_pricing_reads_postgres import pricing_postgres
from app import main, aws_permission_jobs as jobs
from app.web_auth import load_web_auth_settings


@pytest.fixture
def batch(pricing_postgres):
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    project = source = 1
    with engine.begin() as conn:
        jobs.install(conn)
    with factory.begin() as session:
        session.add(main.MigrationProject(id=project, name='watch-project'))
        session.flush()
        session.add(main.Source(id=source, name='watch-source', s3_bucket='dummy', aws_region='us-east-1',
            destination_bucket='dummy', migration_project_id=project, status='DISCOVERED'))
        session.flush()
        fingerprint = main.aws_permission_probe_fingerprint(session.get(main.Source, source))
        for i in range(40):
            session.add(main.Source(id=i+2, name=f'other-{i}', s3_bucket=f'other-{i}', aws_region='us-east-1',
                destination_bucket='dummy', migration_project_id=project, status='DISCOVERED'))
        specs = [dict(source_id=source, permission='s3:ListBucket', prefix=p, context_fingerprint=fingerprint)
                 for p in ('one/', 'two/')]
        identity, ids = jobs.create_batch(session.connection(), project_id=project, specs=specs)
        for job in ids:
            assert jobs.claim(session.connection(), job, 'local')
    return factory, project, source, identity, ids


def test_batch_reads_each_participating_source_once(batch, monkeypatch):
    factory, project, source, identity, ids = batch
    calls = []
    original = main.aws_permission_probe_fingerprint

    def measured(row):
        calls.append(row.id)
        return original(row)

    monkeypatch.setattr(main, 'aws_permission_probe_fingerprint', measured)
    with factory.begin() as session:
        items = main.get_aws_permission_batch(project, identity, session)['items']
        assert [item['id'] for item in items] == ids
        assert all(item['context_current'] for item in items)
        assert calls == [source]
        session.get(main.Source, source).s3_bucket = 'changed'
        session.flush()
        assert not any(item['context_current'] for item in main.get_aws_permission_batch(project, identity, session)['items'])
        session.get(main.Source, source).archived_at = main.utcnow()
        session.flush()
        items = main.get_aws_permission_batch(project, identity, session)['items']
        assert len(items) == 2 and not any(item['context_current'] for item in items)
        assert calls == [source, source]


@pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium')
def test_authenticated_batch_recovers_completion_after_hidden_tab(batch, monkeypatch):
    import httpx
    import uvicorn
    playwright = pytest.importorskip('playwright.sync_api')
    factory, project, source, identity, ids = batch
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE':'local', 'RAIJIN_WEB_BIND_HOST':'127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    with factory.begin() as session:
        user = main.ConsoleUser(username='probe-viewer', role='VIEWER', password_hash='unused', must_change_password=False)
        session.add(user)
        session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('probe-token'),
            csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
    sock = socket.socket()
    sock.bind(('127.0.0.1', 0))
    sock.listen(128)
    origin = f'http://127.0.0.1:{sock.getsockname()[1]}'
    path = f'/api/migration-projects/{project}/aws-permission-batches/{identity}'
    server = uvicorn.Server(uvicorn.Config(main.app, log_level='error', lifespan='off', timeout_graceful_shutdown=3))
    thread = Thread(target=server.run, kwargs={'sockets':[sock]}, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic()+10
        while not server.started and time.monotonic()<deadline:
            time.sleep(.05)
        assert server.started
        assert httpx.get(origin+path+'/stream', timeout=5).status_code == 401
        with playwright.sync_playwright() as runner:
            browser = runner.chromium.launch(headless=True)
            context = browser.new_context(bypass_csp=True)
            context.add_cookies([{'name':main.CONSOLE_SESSION_COOKIE, 'value':'probe-token', 'url':origin}])
            page = context.new_page()
            assert page.goto(origin+path).status == 200
            page.set_content('<div id="project-aws-permissions-modal"><button>Watch</button>'
                '<div id="project-aws-permissions-content"><table>' + ''.join(
                    f'<tr><td class="evidence"></td><td><button data-permission-retry data-retry-scope="SOURCE" '
                    f'data-retry-id="{source}" data-permission="s3:ListBucket" '
                    f'data-capability="Discovery (prefixo {prefix})">Testar</button></td><td></td></tr>'
                    for prefix in ('one/', 'two/')) + '</table></div></div>')
            requests = []
            page.on('request', lambda r: requests.append((r.method, r.url)))
            for name in ('console-panel-reads.js', 'permission-watch.js'):
                page.add_script_tag(content=Path('app/static', name).read_text())
            shell = Path('app/static/index.html').read_text()
            page.add_script_tag(content=shell[shell.index('    function permissionProbeReason(reason)'):
                                              shell.index('    function openAwsPermissionReport(report)')])
            page.evaluate("""path=>{
              window.$=selector=>document.querySelector(selector);window.raijinLocale=()=> 'pt-BR';
              window.events=[]; window.api=(url,options)=>fetch(url,options).then(r=>r.json());
              window.hide=hidden=>{Object.defineProperty(document,'hidden',{configurable:true,value:hidden});
                document.dispatchEvent(new Event('visibilitychange'))};
              watchPermissionRead({owner:document.querySelector('button'),path,current:()=>true,
                receive:(item,sse)=>{reflectPermissionProbe(item);events.push([item.id,item.state,item.context_current,sse]);
                  return events.filter(e=>e[1]==='COMPLETED').length===2},unavailable:()=>events.push([])});
            }""", path)
            page.wait_for_function('events.length>=2', timeout=10000)
            assert page.evaluate('events') == [[job,'RUNNING',True,True] for job in ids]
            page.evaluate('hide(true)')
            with factory.begin() as session:
                for job in ids:
                    assert jobs.finish(session.connection(), job, 'local',
                        {'checks':[{'permission':'s3:ListBucket', 'status':'PASSED'}]})
                session.get(main.Source, source).s3_bucket = 'new-context'
            page.evaluate('hide(false)')
            page.wait_for_function('events.length>=4', timeout=10000)
            assert page.evaluate('events.slice(2)') == [[job,'COMPLETED',False,True] for job in ids]
            assert page.locator('.evidence').all_text_contents() == ['Configuração alterada: evidência desatualizada.']*2
            assert requests == [('GET', origin+path+'/stream')]*2
            browser.close()
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        sock.close()
