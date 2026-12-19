"""Real authenticated monitor HTTP/SSE on isolated PostgreSQL."""
import os
import socket
import time
from datetime import timedelta
from pathlib import Path
from threading import Event, Thread
from uuid import uuid4
import pytest
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
import test_maintenance_http
from app import main, console_read_models as rm, console_read_panels as panels
from app.web_auth import load_web_auth_settings
from test_console_pipeline_statistics import pipeline_postgres, pricing_postgres
from test_console_read_models import settle
from test_console_restore_monitor import seed as monitor_seed
from test_restore_statistics_browser import render
from app import console_restore_monitor as monitor, maintenance

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium test')

def test_monitor_sse(pipeline_postgres,monkeypatch):
    import uvicorn
    from playwright.sync_api import sync_playwright
    engine,factory,project,source=pipeline_postgres
    waves=monitor_seed(factory,source)
    with engine.begin() as c:maintenance.locked_control(c)
    with factory.begin() as s:
        user=main.ConsoleUser(username='monitor-viewer',role='VIEWER',password_hash='unused',must_change_password=False)
        s.add(user);s.flush()
        s.add(main.ConsoleSession(user_id=user.id,token_hash=main.hash_opaque_token('monitor-token'),
            csrf_hash=main.hash_opaque_token('csrf'),idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
        object_id=s.scalar(select(main.ObjectRecord.id).where(main.ObjectRecord.wave_id==waves[-1],main.ObjectRecord.state=='RESTORED'))
    settle(engine)
    assert panels.configure_reader(engine,monitor.READER,0,promote=True)['matches']
    application='monitor-sse-'+uuid4().hex[:12]
    url=make_url(os.environ['RAIJIN_TEST_POSTGRES_URL']).set(drivername='postgresql').update_query_dict({'application_name':application})
    monkeypatch.setattr(main,'SessionLocal',factory)
    monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE':'local','RAIJIN_WEB_BIND_HOST':'127.0.0.1','RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    monkeypatch.setattr(main,'parsed_database_url',url)
    monkeypatch.setattr(main,'_console_listener_dsn',lambda:url.render_as_string(hide_password=False))
    monkeypatch.setattr(main,'_console_change_listener_stop',Event())
    monkeypatch.setattr(main,'_console_change_listener_thread',None)
    monkeypatch.setattr(main,'_console_change_listener_connection',None)
    monkeypatch.setattr(main,'console_change_broadcaster',main.ConsoleChangeBroadcaster())
    monkeypatch.setattr(main,'CONSOLE_SSE_HEARTBEAT_SECONDS',1)
    sock=socket.socket();sock.bind(('127.0.0.1',0));sock.listen(128)
    origin=f'http://127.0.0.1:{sock.getsockname()[1]}'
    server=uvicorn.Server(uvicorn.Config(main.app,log_level='error',lifespan='off',timeout_graceful_shutdown=3))
    thread=Thread(target=server.run,kwargs={'sockets':[sock]},daemon=True)
    main.start_console_change_listener();thread.start()
    try:
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            with engine.connect() as c:
                listening=c.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=:name AND query LIKE 'LISTEN raijin_console_change%')"),{'name':application})
            if server.started and listening:break
            time.sleep(.05)
        else:raise AssertionError('Server/listener not ready')
        with sync_playwright() as runner:
            browser=runner.chromium.launch(headless=True,args=['--no-sandbox'])
            try:
                context=browser.new_context(bypass_csp=True)
                context.add_cookies([{'name':main.CONSOLE_SESSION_COOKIE,'value':'monitor-token','url':origin}])
                page=context.new_page();page.goto(origin+'/api/settings')
                render(browser,page=page,block_network=False)
                errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
                page.evaluate("""()=>{
                  window.raijinConsoleRole='VIEWER';window.apiReadCache=new Map();window.seen=[];window.reads=[];
                  window.api=async(path,options={})=>{
                    reads.push(path);const url=new URL(path,location.origin);
                    if(options.managedRead)url.searchParams.set('managed_read','true');
                    const response=await fetch(url,{signal:options.signal});
                    if(!response.ok)throw Object.assign(Error('HTTP '+response.status),{status:response.status});
                    return response.json();
                  };
                }""")
                for name in ('console-panel-reads.js','restore-monitor.js','console-publication-refresh.js'):
                    page.add_script_tag(content=Path('app/static',name).read_text())
                page.evaluate("""()=>{
                  window.stream=new EventSource('/api/stream/operations');
                  stream.addEventListener('ready',()=>window.ready=true);
                  stream.addEventListener('change',event=>{
                    const change=JSON.parse(event.data);seen.push(change);
                    if(change.family==='restore-monitor')RaijinPublicationRefresh.refresh([change],{view:'queue',projectId:999});
                  });
                  renderTransferQueue({project_id:null,waves:[],continuous_lane:{}});
                }""")
                page.wait_for_function('window.ready===true')
                page.wait_for_function("document.querySelectorAll('.restore-operation .queue-wave-link').length===4")
                with factory.begin() as s:
                    obj=s.get(main.ObjectRecord,object_id);obj.state=main.ObjectState.TRANSFERRED;obj.transferred_at=main.utcnow()
                settle(engine)
                page.wait_for_function("seen.some(e=>e.family==='restore-monitor')",timeout=15000)
                page.wait_for_function("document.querySelector('.queue-file-delta')?.textContent==='+1'",timeout=15000)
                assert page.evaluate("reads.length>1&&reads.every(p=>p.startsWith('/api/restore-monitor?')&&!p.includes('project_id='))")
                assert not errors
                page.evaluate('stream.close()')
            finally:browser.close()
    finally:
        server.should_exit=True;thread.join(timeout=10);sock.close();main.stop_console_change_listener()
        if main._console_change_listener_thread:main._console_change_listener_thread.join(timeout=5)
        assert not thread.is_alive()
