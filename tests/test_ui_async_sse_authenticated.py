"""Authenticated app SSE, real PostgreSQL listener and pipeline reader."""
from contextlib import contextmanager
import os
import socket
import time
from datetime import timedelta
from pathlib import Path
from threading import Event, Thread
from uuid import uuid4

import pytest
from sqlalchemy import delete, select, text
from sqlalchemy.engine import make_url

import test_maintenance_http  # Configure isolated app imports.
from test_console_pipeline_statistics import pipeline_postgres, pricing_postgres, seed
from test_console_read_models import settle
from app import main, console_read_models as rm, console_read_panels as panels
from app.web_auth import load_web_auth_settings

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium test')


@pytest.mark.parametrize('first_fails,shared_flight', [(False,False), (True,False), (False,True)],
                         ids=['normal', 'transient-failure', 'shared-flight'])
def test_authenticated_operations_refresh_after_inflight_sse(pipeline_postgres, monkeypatch, first_fails, shared_flight):
    """Real authenticated API, persisted snapshot lookup and SSE."""
    import httpx
    import uvicorn
    sync_playwright = pytest.importorskip('playwright.sync_api').sync_playwright
    engine, factory, _project, source = pipeline_postgres
    seed(factory, source); settle(engine)
    with factory.begin() as session:
        user = main.ConsoleUser(username='operations-viewer', role='VIEWER', password_hash='unused', must_change_password=False)
        session.add(user); session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('operations-viewer-token'),
            csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
    with engine.begin() as connection:
        current = rm.state(connection)
        rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='operations', scope_id=0,
            enabled=True, verified_version=current['version'], verified_at=rm.now()),
            ('tenant_id','route','scope_id'), ('enabled','verified_version','verified_at'))
        rm._store(connection, current, 'ui/operations', 0, current['version'], {'value':'old'})
    application = 'ui-async-ops-auth-' + uuid4().hex[:12]
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL']).set(drivername='postgresql').update_query_dict({'application_name':application})
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE':'local',
        'RAIJIN_WEB_BIND_HOST':'127.0.0.1', 'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    monkeypatch.setattr(main, 'parsed_database_url', url)
    monkeypatch.setattr(main, '_console_listener_dsn', lambda:url.render_as_string(hide_password=False))
    monkeypatch.setattr(main, '_console_change_listener_stop', Event())
    monkeypatch.setattr(main, '_console_change_listener_thread', None)
    monkeypatch.setattr(main, '_console_change_listener_connection', None)
    monkeypatch.setattr(main, 'console_change_broadcaster', main.ConsoleChangeBroadcaster())
    monkeypatch.setattr(main, 'CONSOLE_SSE_HEARTBEAT_SECONDS', 1)
    sock=socket.socket(); sock.bind(('127.0.0.1',0)); sock.listen(128)
    origin=f'http://127.0.0.1:{sock.getsockname()[1]}'
    server=uvicorn.Server(uvicorn.Config(main.app,log_level='error',lifespan='off',timeout_graceful_shutdown=3))
    thread=Thread(target=server.run,kwargs={'sockets':[sock]},daemon=True)
    main.start_console_change_listener(); thread.start()
    try:
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            with engine.connect() as connection:
                listening=connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=:name "
                    "AND state='idle' AND query LIKE 'LISTEN raijin_console_change%')"),{'name':application})
            if server.started and listening: break
            time.sleep(.05)
        else: raise AssertionError('Local server or PostgreSQL listener did not become ready')
        assert httpx.get(origin+'/api/operations',timeout=5).status_code==401
        with sync_playwright() as runner:
            browser=runner.chromium.launch(headless=True,args=['--no-sandbox'])
            try:
                context=browser.new_context(bypass_csp=True)
                context.add_cookies([{'name':main.CONSOLE_SESSION_COOKIE,'value':'operations-viewer-token','url':origin}])
                page=context.new_page(); errors=[]; page.on('pageerror',lambda error:errors.append(str(error)))
                page.goto(origin+'/api/settings')
                page.set_content('<section><div id="panel">initial</div></section>')
                page.evaluate('''()=>{window.apiReadCache=new Map();window.seen=[];window.ready=false;window.count=0;
                  window.raijinSelectedProjectId='';window.raijinLocale=()=> 'pt-BR';
                  window.api=async(path,options)=>{const response=await fetch(path+'?managed_read=true',{signal:options.signal});
                    if(!response.ok)throw Error('HTTP '+response.status);const data=await response.json();count++;
                    if(count===1){window.firstFetched=true;await new Promise(resolve=>window.release=resolve);
                      if(window.firstFails)throw Object.assign(Error('falha controlada'),{status:503})}return data}}''')
                page.evaluate('(value)=>window.firstFails=value', first_fails)
                if shared_flight:
                    shell=Path('app/static/index.html').read_text()
                    page.evaluate('''()=>{window.apiConditionalCache=new Map();window.API_READ_TIMEOUT_MS=30000;
                      window.API_READ_CACHE_MS=5000;window.projectScopedPath=path=>path;
                      window.showProjectionReadInfo=()=>{};window.RaijinWaveReadModes=new Map();
                      const transport=window.fetch;
                      window.fetch=async(...args)=>{const response=await transport(...args);count++;
                        if(count===1){window.firstFetched=true;await new Promise(resolve=>window.release=resolve)}
                        return response}}''')
                    page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
                for name in ('console-panel-reads.js','console-publication-refresh.js'):
                    page.add_script_tag(content=Path('app/static',name).read_text())
                page.evaluate('''()=>{window.reader=RaijinPanelReads.create({path:'/api/operations',target:'#panel',
                  asyncPreparation:true,managedRead:true,render:data=>document.querySelector('#panel').textContent=data.value});
                  window.raijinRefreshOperationsPanel=options=>reader.load(options);window.stream=new EventSource('/api/stream/operations');
                  stream.addEventListener('ready',()=>ready=true);stream.addEventListener('change',event=>{
                    const change=JSON.parse(event.data);seen.push(change);
                    RaijinPublicationRefresh.refresh([change],{view:'queue',sourceId:'',projectId:''})})}''')
                page.wait_for_function('ready===true',timeout=10000)
                if shared_flight:
                    page.evaluate("()=>{window.initial=api('/api/operations',{managedRead:true})}")
                else:
                    page.evaluate('()=>{window.initial=reader.load()}')
                page.wait_for_function('window.firstFetched===true',timeout=10000)
                with engine.begin() as connection:
                    current=rm.state(connection)
                    rm._store(connection,current,'ui/operations',0,current['version'],{'value':'new'})
                page.wait_for_function("seen.some(item=>item.family==='operations')",timeout=10000)
                if shared_flight:
                    # The independently owned read is still held, but a panel
                    # reader with its own signal bypasses that cache entry.
                    page.wait_for_function("count===2 && document.querySelector('#panel').textContent==='new'",timeout=20000)
                    page.evaluate('release()')
                    page.evaluate('initial')
                    assert page.locator('#panel').inner_text()=='new'
                    page.wait_for_function('apiReadCache.size===0')
                else:
                    assert page.evaluate('count')==1
                    page.evaluate('release()')
                    page.wait_for_function("document.querySelector('#panel').textContent==='new'",timeout=20000)
                assert page.evaluate('count')==2 and not errors
                page.evaluate('stream.close()')
            finally: browser.close()
    finally:
        server.should_exit=True; thread.join(timeout=10); sock.close(); main.stop_console_change_listener()
        if main._console_change_listener_thread: main._console_change_listener_thread.join(timeout=5)
        assert not thread.is_alive()


def open_authenticated_timeline(page, shell, *, version=None):
    """Use the production modal, transport and reader on the authenticated origin."""
    modal = next(line for line in shell.splitlines() if '<div id="flight-board-modal"' in line)
    page.evaluate("""markup=>{
      document.body.insertAdjacentHTML('beforeend',markup);
      window.openModal=s=>$(s).classList.remove('hidden');
      window.closeModal=s=>$(s).classList.add('hidden');
      window.closeFlightBoardModal=()=>closeModal('#flight-board-modal');
      window.apiConditionalCache=new Map();window.API_READ_TIMEOUT_MS=30000;
      window.API_READ_CACHE_MS=5000;window.projectScopedPath=p=>p;
      window.showProjectionReadInfo=()=>{};window.apiErrorMessage=String;
      window.consoleAuthenticationRequired=()=>false;
      window.boardRequests=[];const send=window.fetch;
      window.fetch=(url,options)=>{
        if(String(url).startsWith('/api/flight-board?'))boardRequests.push(url);
        return send(url,options);
      };
    }""", modal)
    for start, end in [('async function api(', 'const consolePresenceStorageKey='),
                       ('function flightBoardDate(', 'function pipelineHistoryStatus('),
                       ('  function flightBoardTransferSchedule(', '  async function showPipelineHistoryFlightBoard(')]:
        offset = shell.index(start)
        page.add_script_tag(content=shell[offset:shell.index(end,offset)])
    page.add_script_tag(content=Path('app/static/console-flight-board.js').read_text())
    page.evaluate('showFlightBoard()')
    assert page.evaluate('boardRequests') == ['/api/flight-board?managed_read=true']
    if version is None:
        assert 'pipeline-input-a' in page.locator('#flight-board-content').inner_text()
        assert 'Gerada em' in page.locator('[data-flight-board-stamp]').inner_text()
    else:
        assert f'Versão {version} ·' in page.locator('[data-flight-board-stamp]').inner_text()
        assert 'board-first' in page.locator('#flight-board-content').inner_text()


def check_executive_publication(page, shell, engine, factory, project):
    page.evaluate("""()=>{
      document.body.insertAdjacentHTML('beforeend',`
        <section id="project-executive-summary-modal" class="hidden">
          <h2 id="project-executive-summary-title"></h2>
          <button id="project-executive-summary-export"></button>
          <div id="project-executive-summary-content"></div>
        </section>`);
      window.openModal=s=>$(s).classList.remove('hidden');
      window.closeModal=s=>$(s).classList.add('hidden');
      window.executiveHints=[];
      document.addEventListener('raijin:operation-change',({detail})=>{
        if(detail.family==='executive')executiveHints.push(detail.migration_project_id);
      });
    }""")
    page.add_script_tag(content=shell[shell.index('  const executiveSummaryView='):
                                      shell.index('  function closeProjectClosureModal()')])
    page.evaluate('openProjectExecutiveSummaryModal()')
    cached='executiveSummaryView.cache.get(Number(raijinSelectedProjectId))'
    assert page.evaluate(cached+'?.project_name')=='pipeline-postgres', page.locator('#project-executive-summary-content').text_content()
    with factory.begin() as session:
        session.get(main.MigrationProject,project).name='project-after-publication'
    settle(engine)
    page.wait_for_function('executiveHints.includes(Number(raijinSelectedProjectId))', timeout=10000)
    page.wait_for_function(cached+".project_name==='project-after-publication'", timeout=10000)
    assert 'project-after-publication' in page.locator('#project-executive-summary-title').inner_text()


def check_manual_report_notifications(page, engine, source, wave):
    """Real NOTIFY -> authenticated SSE -> production scheduler and report notices."""
    with engine.begin() as connection:
        current = rm.state(connection)
        scopes = [('wave-report', wave), ('source-completion', source), ('source-throughput', source)]
        for family, identity in scopes:
            connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),
                route=family, scope_id=identity, enabled=True,
                verified_version=current['version'], verified_at=rm.now()))
    for name in ('source-completion-publication.js', 'wave-report-publication.js'):
        page.add_script_tag(content=Path('app/static', name).read_text())
    page.evaluate("""({wave,source,generation,version})=>{
      document.body.insertAdjacentHTML('beforeend',`
        <section id="wave-report-modal"><div id="wave-report-content"></div></section>
        <section id="source-completion-modal"><div id="source-completion-content">
          <aside class="source-throughput-publication-note"></aside>
          <details open><summary id="opened-evidence">Evidence</summary></details>
        </div></section>`);
      const health={availability:'AVAILABLE',generation,version};
      const stamp=new Date().toISOString();
      RaijinWaveReportPublication.attach({wave_id:wave,read_model:health,report_publication:{
        protocol:1,wave_id:wave,kind:'CURRENT',sampled_at:stamp,source_version:version}});
      Object.assign($('.source-throughput-publication-note').dataset,{sourceId:source,generation,version});
      RaijinSourceCompletionPublication.attach({read_model:health,completion_publication:{
        protocol:1,source_id:source,sampled_at:stamp,computed_at:stamp}},RaijinSourceCompletionPublication.begin(source));
      $('#opened-evidence').focus();
      window.reportHints=[];
      document.addEventListener('raijin:operation-change',({detail})=>{
        if(['wave-report','source-completion','source-throughput'].includes(detail.family))reportHints.push(detail);
      });
    }""", dict(source=source, wave=wave, generation=current['generation'], version=current['version']))
    reads = []
    def capture(request):
        if any(path in request.url for path in ('/completion-statistics', '/throughput-samples', '/report')):
            reads.append(request.url)
    page.on('request', capture)
    try:
        with engine.begin() as connection:
            savepoint = connection.begin_nested()
            for family, identity in scopes:
                rm._notify_publication(connection, 'ui/'+family, identity, current['version']+2)
            savepoint.rollback()
            for family, identity in scopes:
                rm._notify_publication(connection, 'ui/'+family, identity, current['version']+1)
        page.wait_for_function("""()=>['.wave-report-publication-note','.source-completion-publication-note',
          '.source-throughput-publication-note'].every(selector=>$(selector).textContent.includes('mais nova'))""", timeout=10000)
        hints = page.evaluate('reportHints')
        assert sorted(h['family'] for h in hints) == sorted(f for f, _ in scopes)
        assert all(h['version'] == current['version']+1 and h['generation'] == current['generation']
                   and h['source_id'] == source for h in hints)
        assert page.locator('details[open] #opened-evidence:focus').count() == 1
        assert not reads
    finally:
        page.remove_listener('request', capture)
        page.evaluate("""()=>{RaijinSourceCompletionPublication.cancel();
          $('#source-completion-modal').remove();$('#wave-report-modal').remove()}""")


@contextmanager
def authenticated_server(engine, monkeypatch):
    import httpx
    import uvicorn
    application='ui-async-auth-sse-'+uuid4().hex[:12]
    url=make_url(os.environ['RAIJIN_TEST_POSTGRES_URL']).set(drivername='postgresql').update_query_dict({'application_name':application})
    monkeypatch.setattr(main,'parsed_database_url',url)
    monkeypatch.setattr(main,'_console_listener_dsn',lambda:url.render_as_string(hide_password=False))
    monkeypatch.setattr(main,'_console_change_listener_stop',Event())
    monkeypatch.setattr(main,'_console_change_listener_thread',None)
    monkeypatch.setattr(main,'_console_change_listener_connection',None)
    monkeypatch.setattr(main,'console_change_broadcaster',main.ConsoleChangeBroadcaster())
    monkeypatch.setattr(main,'CONSOLE_SSE_HEARTBEAT_SECONDS',1)
    monkeypatch.setattr(main,'CONSOLE_SSE_AUTH_RECHECK_SECONDS',.5)
    sock=socket.socket();sock.bind(('127.0.0.1',0));sock.listen(128)
    origin=f'http://127.0.0.1:{sock.getsockname()[1]}'
    server=uvicorn.Server(uvicorn.Config(main.app,log_level='error',lifespan='off',timeout_graceful_shutdown=3))
    thread=Thread(target=server.run,kwargs={'sockets':[sock]},daemon=True)
    main.start_console_change_listener();thread.start()
    try:
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            with engine.connect() as connection:
                listening=connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=:name "
                    "AND state='idle' AND query LIKE 'LISTEN raijin_console_change%')"),{'name':application})
            if server.started and listening:break
            time.sleep(.05)
        else:raise AssertionError('Local server or PostgreSQL listener did not become ready')
        assert httpx.get(origin+'/api/stream/operations',timeout=5).status_code==401
        yield origin, server
    finally:
        server.should_exit=True;thread.join(timeout=10);sock.close();main.stop_console_change_listener()
        if main._console_change_listener_thread:main._console_change_listener_thread.join(timeout=5)
        assert not thread.is_alive()


@contextmanager
def promoted_timeline(engine, monkeypatch, version, wave_ids):
    """Exercise the real protected publication, HTTP headers and SSE listener."""
    from playwright.sync_api import sync_playwright
    shell = Path('app/static/index.html').read_text()
    with authenticated_server(engine, monkeypatch) as (origin, _server), sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True, args=['--no-sandbox'])
        try:
            context = browser.new_context(bypass_csp=True)
            context.add_cookies([{'name':main.CONSOLE_SESSION_COOKIE,'value':'timeline-viewer','url':origin}])
            page = context.new_page()
            errors = []
            page.on('pageerror', lambda error:errors.append(str(error)))
            page.goto(origin+'/api/settings')
            page.set_content('<div class="view active" id="view-settings"></div>')
            page.evaluate("""()=>{
              window.selectedSource=null;window.sourceCatalogRead=null;
              window.$=s=>document.querySelector(s);window.raijinLocale=()=> 'pt-BR';
              window.apiReadCache=new Map();window.invalidateCompletedApiReads=()=>{};
              window.escape=String;window.fmt=String;window.bytes=String;window.duration=String;
            }""")
            for name in ('status-led.js','console-panel-reads.js'):
                page.add_script_tag(content=Path('app/static',name).read_text())
            start=shell.index('/* Server-Sent Events carry only small invalidation hints.')
            page.add_script_tag(content=shell[start:shell.index('</script>',start)])
            page.wait_for_function("window.raijinOperationalStream==='connected'",timeout=10000)
            open_authenticated_timeline(page, shell, version=version)
            assert page.locator('.flight-board-table tbody tr').count()==len(wave_ids)
            with engine.begin() as writer:
                writer.execute(text("SELECT pg_notify('raijin_console_change', :payload)"),
                               {'payload':rm.dumps({'kind':'RESYNC','topics':['waves']})})
            page.wait_for_function("""boardRequests.length===2 &&
              $('#flight-board-content').getAttribute('aria-busy')==='false' &&
              !$('[data-flight-board-stale]')""", timeout=10000)
            assert page.evaluate('boardRequests[1]')=='/api/flight-board?published_only=true&managed_read=true'
            assert f'Versão {version} ·' in page.locator('[data-flight-board-stamp]').inner_text()
            assert not errors
            print('Authenticated published timeline and PostgreSQL RESYNC passed', flush=True)
            page.focus('#flight-board-content')
            def check_replacement(new_version, expected):
                page.wait_for_function("""version=>document.querySelector('[data-flight-board-stamp]')
                    ?.textContent.includes('Versão '+version+' ·') &&
                    $('#flight-board-content').getAttribute('aria-busy')==='false' &&
                    !$('[data-flight-board-stale]')""", arg=str(new_version), timeout=15000)
                assert page.evaluate('boardRequests.slice(2)') == [
                    '/api/flight-board?published_only=true&managed_read=true']
                assert page.evaluate('document.activeElement.id') == 'flight-board-content'
                rows = page.locator('.flight-board-table tbody tr')
                assert rows.count() == len(expected['waves'])
                for wave in expected['waves']:
                    row = rows.filter(has_text=f"#{wave['wave_id']}:")
                    count = row.locator('.flight-board-totals > span:first-child > span')
                    assert count.inner_text() == str(wave['total_files'])
                assert not errors
                print(f'Authenticated timeline advanced {version} -> {new_version}', flush=True)
            yield check_replacement
        finally:
            browser.close()


def test_authenticated_viewer_receives_pipeline_publication_and_can_reload(pipeline_postgres,monkeypatch):
    import httpx
    from app import console_pipeline_history as history
    sync_playwright=pytest.importorskip('playwright.sync_api').sync_playwright
    engine,factory,project,source=pipeline_postgres
    first,_second,wave_id,*_=seed(factory,source)
    with factory.begin() as session:
        session.get(main.Wave,wave_id).planner_mode='DYNAMIC'
    settle(engine)
    with factory.begin() as session:
        user=main.ConsoleUser(username='sse-viewer',role='VIEWER',password_hash='unused',must_change_password=False)
        session.add(user);session.flush()
        session.add(main.ConsoleSession(user_id=user.id,token_hash=main.hash_opaque_token('sse-viewer-token'),
            csrf_hash=main.hash_opaque_token('csrf'),idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
    with engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),route=history.FAMILY,
            scope_id=source,enabled=True,verified_version=current['version'],verified_at=rm.now()))
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),route='executive',
            scope_id=project,enabled=True,verified_version=current['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==current['tenant_id'],
            rm.snapshots.c.scope_type==history.SCOPE,rm.snapshots.c.scope_id==first))
    monkeypatch.setattr(main,'SessionLocal',factory)
    monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE':'local',
        'RAIJIN_WEB_BIND_HOST':'127.0.0.1','RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    with authenticated_server(engine, monkeypatch) as (origin, server):
        assert httpx.get(f'{origin}/api/migration-projects/{project}/executive-summary',timeout=5).status_code==401
        with sync_playwright() as runner:
            browser=runner.chromium.launch(headless=True,args=['--no-sandbox'])
            try:
                context=browser.new_context(bypass_csp=True)
                context.add_cookies([{'name':main.CONSOLE_SESSION_COOKIE,'value':'sse-viewer-token','url':origin}])
                page=context.new_page();errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
                page.goto(origin+'/api/settings')
                page.set_content('<section id="pipeline-history-card"><div id="pipeline-history"></div></section>')
                page.evaluate('''data=>{
                  window.selectedSource=String(data.source);window.raijinSelectedProjectId=String(data.project);window.raijinLocale=()=> 'pt-BR';
                  window.apiReadCache=new Map();window.seen=[];window.ready=false;
                  window.escape=v=>String(v??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
                  window.fmt=String;window.bytes=v=>String(v)+' B';window.duration=v=>String(v)+'s';window.flightBoardDate=v=>v??'—';window.pipelineHistoryStatus=escape;
                  window.showPipelineHistoryFlightBoard=()=>{};window.releasePipelineRestoreValidation=()=>{};window.recoverImportPipeline=()=>{};
                  window.apiConditionalCache=new Map();window.API_READ_TIMEOUT_MS=30000;
                  window.API_READ_CACHE_MS=5000;window.projectScopedPath=p=>p;
                  window.showProjectionReadInfo=()=>{};window.apiErrorMessage=String;
                  window.consoleAuthenticationRequired=()=>false;
                }''',{'source':source,'project':project})
                shell=Path('app/static/index.html').read_text()
                page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
                for name in ('console-panel-reads.js','console-pipeline-history.js','console-publication-refresh.js'):
                    page.add_script_tag(content=Path('app/static',name).read_text())
                page.evaluate('''()=>{window.stream=new EventSource('/api/stream/operations');
                  stream.addEventListener('ready',()=>ready=true);
                  stream.addEventListener('change',event=>{const change=JSON.parse(event.data);seen.push(change);
                    RaijinPublicationRefresh.refresh([change],{view:'migrations',sourceId:selectedSource,projectId:raijinSelectedProjectId})})}''')
                page.wait_for_function('ready===true',timeout=10000)
                page.evaluate('RaijinPanelReads.sourceTimings.start(Number(selectedSource))')
                page.evaluate('raijinRefreshPipelineHistory()')
                assert 'Contagens de waves obtidas na consulta atual' in page.locator('#pipeline-history').inner_text()
                with panels._repair_lock:
                    panels._repair_deadlines.pop(engine,None);panels._repair_cursors.pop(engine,None);panels._global_repair_cursors.pop(engine,None)
                with engine.begin() as connection:
                    current=rm.state(connection);assert panels._idle_repair(connection,current,current['version']+1)==1
                settle(engine)
                page.wait_for_function("seen.some(item=>item.family==='pipeline-history')",timeout=10000)
                page.wait_for_function("!document.querySelector('#pipeline-history').textContent.includes('Contagens de waves obtidas na consulta atual')",timeout=10000)
                assert page.locator('#pipeline-history tbody tr').count()==2 and not errors
                samples=page.evaluate('RaijinPanelReads.sourceTimings.stop().samples')
                assert [(s['panel'],s['outcome'],s.get('mode')) for s in samples]==[
                    ('pipeline-history','ok','OPERATIONAL'),('pipeline-history','ok','PERSISTED')]
                page.evaluate('stream.close()')
                # Use the production resync loop: hiding closes its EventSource,
                # and a publication committed while hidden must be recovered by
                # the ready/visibility resync rather than event replay.
                page.evaluate('''()=>{
                  document.body.insertAdjacentHTML('beforeend','<div class="banner-clocks"></div><div id="source-modal" class="hidden"></div><div id="view-migrations" class="view active"></div>');
                  window.$=selector=>document.querySelector(selector);window.sourceCatalogRead=null;window.sourceCatalogHintPending=false;
                  window.hiddenState=false;Object.defineProperty(document,'hidden',{configurable:true,get:()=>hiddenState});
                  Object.defineProperty(document,'visibilityState',{configurable:true,get:()=>hiddenState?'hidden':'visible'});
                  window.invalidateCompletedApiReads=()=>{};
                  for(const name of ['loadSources','loadSummary','loadWaves','loadEvents','loadTasks',
                    'raijinRefreshProjectCatalog','raijinRefreshProjectSummary'])window[name]=async()=>{};
                  window.historyFinished=0;const read=window.raijinRefreshPipelineHistory;
                  window.raijinRefreshPipelineHistory=(...args)=>{
                    if(window.releaseHistory&&args[0]?.afterCurrent&&window.raijinOperationalStream==='connected')
                      window.gapReadJoined=true;
                    return Promise.resolve(read(...args)).finally(()=>historyFinished++);
                  };
                }''')
                page.add_script_tag(content=Path('app/static/status-led.js').read_text())
                start=shell.index('async function loadProjectWaves(){')
                page.add_script_tag(content="""(()=>{
                  const projectWaves=document.createElement('section'),selected=()=>Number(raijinSelectedProjectId);
                  projectWaves.id='migration-project-waves';
                  document.querySelector('#view-migrations').append(projectWaves);
                """+shell[start:shell.index('    const originalProjectSummary=show;',start)]+"""
                  window.raijinRefreshProjectWaves=loadProjectWaves;
                })()""")
                block=shell.split('/* Server-Sent Events carry only small invalidation hints.',1)[1].split('</script>',1)[0]
                page.add_script_tag(content='/* Server-Sent Events carry only small invalidation hints.'+block)
                page.wait_for_function("raijinOperationalStream==='connected' && historyFinished>0",timeout=15000)
                page.wait_for_function("$('#migration-project-waves tbody')?.textContent.includes('pipeline-input-a')",timeout=15000)
                assert 'IN_PROGRESS' in page.locator('#pipeline-history').inner_text()
                check_executive_publication(page,shell,engine,factory,project)
                page.evaluate("hiddenState=true;document.dispatchEvent(new Event('visibilitychange'))")
                assert page.evaluate('raijinOperationalStream')=='paused'
                with factory.begin() as session:
                    session.get(main.DynamicPipelineRun,first).status='COMPLETED'
                    session.get(main.MigrationProject,project).name='project-while-hidden'
                settle(engine)
                assert 'project-after-publication' in page.locator('#project-executive-summary-title').inner_text()
                assert 'IN_PROGRESS' in page.locator('#pipeline-history').inner_text()
                page.evaluate("hiddenState=false;document.dispatchEvent(new Event('visibilitychange'))")
                page.wait_for_function("raijinOperationalStream==='connected' && document.querySelector('#pipeline-history').textContent.includes('COMPLETED')",timeout=20000)
                page.wait_for_function("$('#project-executive-summary-title').textContent.includes('project-while-hidden')",timeout=10000)
                page.evaluate('closeProjectExecutiveSummaryModal()')
                assert not errors
                # Interrupt the actual browser network with the tab visible;
                # a missed publication must be recovered after reconnection.
                open_authenticated_timeline(page, shell)
                # Hold only delivery to the renderer, after the authenticated
                # response has been read. The offline interval must not let
                # this old response consume the resync for the selected source.
                page.evaluate("""()=>{
                  const request=window.api;
                  window.historyRequests=[];
                  window.api=async(path,options)=>{
                    if(!path.includes('/pipeline-history?'))return request(path,options);
                    historyRequests.push(path);
                    const data=await request(path,options);
                    if(historyRequests.length===1){
                      window.beforeGap=data.items;
                      await new Promise(resolve=>window.releaseHistory=resolve);
                    }
                    return data;
                  };
                  window.heldHistory=raijinRefreshPipelineHistory();
                }""")
                page.wait_for_function("typeof window.releaseHistory==='function'",timeout=10000)
                assert any(row['id']==first and row['status']=='COMPLETED' for row in page.evaluate('beforeGap'))
                context.set_offline(True)
                # Chromium's offline emulation does not close an established
                # SSE socket. Abort isolated test-server transports as well.
                for connection in list(server.server_state.connections):
                    transport=connection.transport
                    connection.loop.call_soon_threadsafe(transport.abort)
                page.wait_for_function("raijinOperationalStream==='reconnecting'",timeout=15000)
                with factory.begin() as session:
                    session.get(main.DynamicPipelineRun,first).status='IN_PROGRESS'
                    session.get(main.Wave,wave_id).name='wave-after-reconnect'
                settle(engine)
                assert 'COMPLETED' in page.locator('#pipeline-history').inner_text()
                context.set_offline(False)
                page.wait_for_function("raijinOperationalStream==='connected'",timeout=30000)
                page.wait_for_function("window.gapReadJoined===true",timeout=15000)
                assert page.evaluate('historyRequests.length')==1
                page.evaluate('releaseHistory()')
                page.wait_for_function("raijinOperationalStream==='connected' && document.querySelector('#pipeline-history').textContent.includes('IN_PROGRESS')",timeout=30000)
                assert page.evaluate('historyRequests')==[f'/api/sources/{source}/pipeline-history?limit=20&operational=true']*2
                page.wait_for_function("$('#migration-project-waves tbody')?.textContent.includes('wave-after-reconnect')",timeout=20000)
                assert not page.locator('#migration-project-waves .project-waves-read-error').count()
                # A board is a costly manual read. Resync marks the retained
                # chart instead of triggering another full legacy calculation.
                assert page.locator('[data-flight-board-stale]').count()==1
                assert 'pipeline-input-a' in page.locator('#flight-board-content').inner_text()
                assert page.evaluate('boardRequests.length')==1
                assert page.evaluate('Promise.all([refreshFlightBoard(),refreshFlightBoard()])')==[True,True]
                assert page.evaluate('boardRequests.length')==2
                assert 'wave-after-reconnect' in page.locator('#flight-board-content').inner_text()
                assert page.locator('[data-flight-board-stale]').count()==0
                # Exercise transactional delivery independently of the private
                # equivalence gate, which has its own populated Postgres test.
                from app import console_flight_private_reader as board
                page.evaluate("""()=>{window.boardHints=[];
                  document.addEventListener('raijin:operation-change',({detail})=>{
                    if(detail.kind==='FLIGHT_BOARD_PUBLISHED')boardHints.push(detail)
                  })}""")
                with engine.begin() as connection:
                    current=rm.state(connection)
                    board.notify_publication(connection,current,'GLOBAL',0)
                    for kind, identity in [('SOURCE',source),('GLOBAL',0)]:
                        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),
                            route=board.FAMILIES[kind],scope_id=identity,enabled=True,
                            verified_version=current['version'],verified_at=rm.now()))
                    savepoint=connection.begin_nested()
                    board.notify_publication(connection,current,'GLOBAL',0)
                    savepoint.rollback()
                    board.notify_publication(connection,current,'SOURCE',source)
                page.wait_for_function("boardHints.some(h=>h.family==='flight-source')",timeout=10000)
                assert page.evaluate('boardHints.length')==1
                assert page.locator('[data-flight-board-stale]').count()==0
                with engine.begin() as connection:
                    board.notify_publication(connection,current,'GLOBAL',0)
                page.wait_for_function('boardHints.length===2',timeout=10000)
                assert page.evaluate('boardHints[1]')==dict(kind='FLIGHT_BOARD_PUBLISHED',
                    family='flight-global',scope_id='0',version=str(current['version']))
                assert page.locator('[data-flight-board-stale]').count()==1
                assert page.evaluate('boardRequests.length')==2
                page.evaluate('closeFlightBoardModal()')
                check_manual_report_notifications(page, engine, source, wave_id)
                assert not errors
                # Keep the tab and authenticated connection open during
                # revocation: a rejected *new* connection alone does not
                # prove the existing stream stopped sending notifications.
                assert main.console_change_broadcaster.snapshot()['subscribers']>=1
                with factory.begin() as session:
                    row=session.scalar(select(main.ConsoleSession).where(main.ConsoleSession.token_hash==main.hash_opaque_token('sse-viewer-token')))
                    row.revoked_at=main.utcnow()
                page.wait_for_function("raijinOperationalStream==='reconnecting'",timeout=10000)
                deadline=time.monotonic()+5
                while main.console_change_broadcaster.snapshot()['subscribers'] and time.monotonic()<deadline:
                    time.sleep(.05)
                assert main.console_change_broadcaster.snapshot()['subscribers']==0
                response=httpx.get(origin+'/api/stream/operations',cookies={main.CONSOLE_SESSION_COOKIE:'sse-viewer-token'},timeout=5)
                assert response.status_code==401
                assert httpx.get(origin+'/api/flight-board?managed_read=true',
                    cookies={main.CONSOLE_SESSION_COOKIE:'sse-viewer-token'},timeout=5).status_code==401
            finally:browser.close()
