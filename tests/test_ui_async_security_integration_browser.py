"""Real authenticated browser reads share the PostgreSQL admission fence."""
import os
import socket
import time
from datetime import timedelta
from pathlib import Path
from threading import Thread

import pytest
from sqlalchemy.orm import Session, sessionmaker

from test_maintenance_http import http_runtime  # Configure isolated application imports.
from test_cost_pricing_reads_postgres import pricing_postgres
from app import console_read_admission as admission, console_read_panels, main
from app.web_auth import load_web_auth_settings

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium test')


@pytest.fixture
def authenticated_admin_server(pricing_postgres, monkeypatch):
    import uvicorn
    engine = pricing_postgres
    main.Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE':'local', 'RAIJIN_WEB_BIND_HOST':'127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    with factory.begin() as session:
        user = main.ConsoleUser(username='browser-admin', role='ADMIN', password_hash='unused', must_change_password=False)
        session.add(user); session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('browser-token'),
            csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
        session.add_all(main.ConsoleAuthAuditEvent(event_type='LOGIN_FAILED', result='DENIED', created_at=main.utcnow())
            for _ in range(5))
    sock = socket.socket(); sock.bind(('127.0.0.1', 0)); sock.listen(128)
    origin = f'http://127.0.0.1:{sock.getsockname()[1]}'
    server = uvicorn.Server(uvicorn.Config(main.app, log_level='error', lifespan='off', timeout_graceful_shutdown=3))
    thread = Thread(target=server.run, kwargs={'sockets':[sock]}, daemon=True); thread.start()
    try:
        deadline = time.monotonic()+10
        while not server.started and time.monotonic()<deadline: time.sleep(.05)
        assert server.started
        yield engine, origin
    finally:
        server.should_exit = True; thread.join(timeout=10); sock.close()
        assert not thread.is_alive()


def test_two_authenticated_tabs_wait_then_recover_security_summary(authenticated_admin_server, monkeypatch):
    engine, origin = authenticated_admin_server
    sync_playwright = pytest.importorskip('playwright.sync_api').sync_playwright
    with monkeypatch.context() as patch:
        patch.setattr(console_read_panels, 'read', lambda *_args: None)
        patch.setattr(console_read_panels, 'current', lambda *_args: None)
        source = Path('app/static/console-auth-ui.js').read_text()
        start = source.index('  const installAdminSecurityAlerts =')
        end = source.index('  const installAdminActiveSessionSummary =', start)
        with Session(engine) as first, Session(engine) as second, sync_playwright() as runner:
            assert admission.try_admit(first, 'operations', 1)
            assert admission.try_admit(second, 'operations', 2)
            browser = runner.chromium.launch(headless=True, args=['--no-sandbox'])
            try:
                # Only the synthetic harness injects scripts; API auth and
                # real HTTP transport remain unchanged.
                context = browser.new_context(bypass_csp=True)
                context.add_cookies([{'name': main.CONSOLE_SESSION_COOKIE, 'value':'browser-token', 'url':origin}])
                tabs = [context.new_page(), context.new_page()]
                for page in tabs:
                    page.goto(origin+'/api/admin/auth-security-summary?managed_read=true')
                    page.set_content('<div></div>')
                    page.evaluate('''()=>{window.calls=[];window.rendered=[];window.setInterval=()=>0;
                      window.renderTopAlerts=rows=>rendered.push(rows);Math.random=()=>0;
                      const set=window.setTimeout;window.setTimeout=(fn,ms,...args)=>ms===5000
                        ?(window.retrySecurity=fn,set(()=>{},ms)):set(fn,ms,...args);
                      window.api=async(path,options)=>{const response=await fetch(path+'?managed_read=true',
                        {signal:options.signal});calls.push(response.status);if(!response.ok)throw Error('HTTP '+response.status);
                        return response.json()}}''')
                    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
                    page.add_script_tag(content='''(()=>{const localTime=String,uiText=(text,values={})=>text.replace(/\\{\\{(\\w+)\\}\\}/g,(_,key)=>values[key]??key);
                      '''+source[start:end]+'''window.installSecurity=installAdminSecurityAlerts;})();''')
                    page.evaluate('installSecurity();renderTopAlerts([["existing","warning","preserved"]])')
                    page.wait_for_function('typeof retrySecurity === "function"')
                    assert page.evaluate('calls') == [202]
                    assert page.evaluate('rendered.at(-1)[0][0]') == 'existing'
                first.rollback()
                for page in tabs:
                    page.evaluate('retrySecurity()')
                    page.wait_for_function("rendered.at(-1).some(row=>row[0]==='auth-login-failures')")
                    assert page.evaluate('calls') == [202, 200]
                    assert page.evaluate('rendered.at(-1)[0][0]') == 'existing'
            finally:
                browser.close()


def test_backup_waits_for_shared_slots_then_reads_history_without_actions(authenticated_admin_server):
    from app import backup_config
    engine, origin = authenticated_admin_server
    with engine.begin() as connection:
        connection.execute(backup_config.executions.insert().values(
            id='a'*32, kind='update', state='SUCCEEDED', started_at=main.utcnow(),
            configuration_revision=1, object_name='synthetic.dump'))
    sync_playwright = pytest.importorskip('playwright.sync_api').sync_playwright
    with Session(engine) as first, Session(engine) as second, sync_playwright() as runner:
        assert admission.try_admit(first, 'operations', 1)
        assert admission.try_admit(second, 'operations', 2)
        browser = runner.chromium.launch(headless=True, args=['--no-sandbox'])
        try:
            context = browser.new_context(bypass_csp=True)
            context.add_cookies([{'name': main.CONSOLE_SESSION_COOKIE, 'value':'browser-token', 'url':origin}])
            page = context.new_page()
            page.goto(origin+'/api/platform/status')
            page.set_content('<div id="settings-menu-options"></div>')
            page.evaluate('''()=>{
              window.calls=[];window.openModal=id=>document.querySelector(id).classList.remove('hidden');
              window.closeModal=id=>document.querySelector(id).classList.add('hidden');
              window.api=async(path,opts={})=>{
                if(opts.method) {calls.push(['action',opts.method]);throw Error('Unexpected action')}
                const response=await fetch(path+(opts.managedRead?'?managed_read=true':''),{signal:opts.signal});
                calls.push([path.split('/').pop(),response.status]);
                if(!response.ok)throw Error('HTTP '+response.status);
                return response.json()
              }
            }''')
            for script in ('console-panel-reads.js','backup-settings.js'):
                page.add_script_tag(content=Path('app/static',script).read_text())
            page.locator('#settings-menu-options button').click()
            page.wait_for_function('calls.length>=3', timeout=4000)
            assert sorted(page.evaluate('calls')) == [['buckets',202],['configuration',202],['status',200]]
            assert page.locator('[name=bucket]').is_disabled()
            assert page.locator('[data-job]').inner_text() == ''
            first.rollback()
            second.rollback()
            page.wait_for_function("document.querySelector('[data-job]').textContent.includes('synthetic.dump')"
                                   " && !document.querySelector('[name=bucket]').disabled", timeout=12000)
            assert sorted(page.evaluate('calls')) == [
                ['buckets',200],['buckets',202],['configuration',200],['configuration',202],['status',200]]
            assert page.locator('[data-job-time]').inner_text()
            assert 'synthetic.dump' in page.locator('[data-history]').text_content()
            page.locator('[data-close]').click()
        finally:
            browser.close()
