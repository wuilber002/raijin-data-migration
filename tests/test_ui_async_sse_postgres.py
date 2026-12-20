"""Committed light publications traverse PostgreSQL LISTEN and real SSE framing."""
import asyncio
import json
import os
from pathlib import Path
import socket
import time
from threading import Event, Thread
from uuid import uuid4

from sqlalchemy import delete, text
from sqlalchemy.engine import make_url

import test_maintenance_http  # Initialise isolated application settings.
from app import main, console_read_models as rm
from test_console_read_models_postgres import postgres
from test_console_pipeline_statistics import pipeline_postgres, pricing_postgres, seed
from test_console_read_models import settle


def test_browser_managed_source_summary_waits_for_real_postgres_slots(pricing_postgres, monkeypatch):
    """Real admission and source handler; minimal HTTP harness has no authentication."""
    import pytest
    from fastapi import FastAPI
    from fastapi.encoders import jsonable_encoder
    from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
    from sqlalchemy.orm import Session
    import uvicorn
    if os.getenv('RAIJIN_TEST_BROWSER')!='1':pytest.skip('Opt-in Chromium test')
    sync_playwright=pytest.importorskip('playwright.sync_api').sync_playwright
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    rm.control.create(engine,checkfirst=True)
    with Session(engine) as session:
        session.add(main.Source(id=7171,name='source-test',s3_bucket='source-test',
            aws_region='us-east-1',destination_bucket='destination',status='DISCOVERED',
            discovery_inventory_objects=7,discovery_size_bytes=42))
        session.commit()
    monkeypatch.setattr(main.console_read_admission,'read_projection',lambda *_a,**_k:None)
    monkeypatch.setattr(main.console_read_panels,'current',lambda *_a,**_k:None)
    holders=[Session(engine),Session(engine)]
    assert main.console_read_admission.try_admit(holders[0],'operations',1)
    assert main.console_read_admission.try_admit(holders[1],'operations',2)
    app=FastAPI()
    @app.get('/')
    def root():
        return HTMLResponse('''<div id="panel">anterior</div><script src="/reads.js"></script><script>
          window.states=[];window.api=async(path,options)=>{const response=await fetch(path+'?managed_read=true',{signal:options.signal});
            states.push(response.status);if(!response.ok)throw Error('HTTP '+response.status);return response.json()};
          window.run=async()=>{const controller=new AbortController();const data=await RaijinPanelReads.fetchLong('/summary',{signal:controller.signal,managedRead:true});
            document.querySelector('#panel').textContent=String(data.objects)};
        </script>''')
    @app.get('/reads.js')
    def reads():return PlainTextResponse(Path('app/static/console-panel-reads.js').read_text(),media_type='application/javascript')
    @app.get('/summary')
    def summary():
        with Session(engine) as session:
            result=main.source_summary(7171,session=session,operational=True,managed_read=True)
            return result if hasattr(result,'status_code') else JSONResponse(jsonable_encoder(result))
    sock=socket.socket();sock.bind(('127.0.0.1',0));sock.listen(128);port=sock.getsockname()[1]
    server=uvicorn.Server(uvicorn.Config(app,log_level='error',lifespan='off',timeout_graceful_shutdown=3))
    thread=Thread(target=server.run,kwargs={'sockets':[sock]},daemon=True);thread.start()
    try:
        deadline=time.monotonic()+10
        while not server.started and time.monotonic()<deadline:time.sleep(.05)
        assert server.started
        with sync_playwright() as runner:
            browser=runner.chromium.launch(headless=True,args=['--no-sandbox'])
            try:
                page=browser.new_page();page.goto(f'http://127.0.0.1:{port}/');page.evaluate('()=>{window.pending=run()}')
                page.wait_for_function('states.length===1');assert page.evaluate('states')==[202]
                assert page.locator('#panel').inner_text()=='anterior'
                holders[0].rollback()
                page.wait_for_function("document.querySelector('#panel').textContent==='7'",timeout=20000)
                assert page.evaluate('states')==[202,200]
            finally:browser.close()
    finally:
        for holder in holders:holder.close()
        server.should_exit=True;thread.join(timeout=10);sock.close()


def test_browser_catalogues_wait_for_real_postgres_slots_then_load(pricing_postgres):
    """Real handlers and locks; minimal HTTP harness does not authenticate."""
    import pytest
    from fastapi import FastAPI
    from fastapi.encoders import jsonable_encoder
    from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
    from sqlalchemy.orm import Session
    import uvicorn
    from app import aws_auth_blocker
    if os.getenv('RAIJIN_TEST_BROWSER')!='1':pytest.skip('Opt-in Chromium test')
    sync_playwright=pytest.importorskip('playwright.sync_api').sync_playwright
    engine=pricing_postgres
    main.Base.metadata.create_all(engine);aws_auth_blocker.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(main.OciBucketCache(id=1,bucket_ocid='ocid-test',name='backup-test'))
        session.commit()
    holders=[Session(engine),Session(engine)]
    assert main.console_read_admission.try_admit(holders[0],'operations',1)
    assert main.console_read_admission.try_admit(holders[1],'operations',2)
    app=FastAPI()
    @app.get('/')
    def root():
        return HTMLResponse('''<div id="oci">anterior</div><div id="aws">anterior</div><script src="/reads.js"></script><script>
          Math.random=()=>0;window.states=[];window.api=async(path,options)=>{
            const response=await fetch(path+'?managed_read=true',{signal:options.signal});states.push([path,response.status]);
            if(!response.ok)throw Error('HTTP '+response.status);return response.json()};
          window.run=()=>Promise.all([
            RaijinPanelReads.catalogueRead('oci','/oci').then(d=>document.querySelector('#oci').textContent=d.buckets[0].name),
            RaijinPanelReads.catalogueRead('aws','/aws').then(d=>document.querySelector('#aws').textContent=d[0].label)]);
        </script>''')
    @app.get('/reads.js')
    def reads():return PlainTextResponse(Path('app/static/console-panel-reads.js').read_text(),media_type='application/javascript')
    @app.get('/oci')
    def oci():
        with Session(engine) as session:
            result=main.list_oci_bucket_cache(session=session,managed_read=True)
            return result if hasattr(result,'status_code') else JSONResponse(jsonable_encoder(result))
    @app.get('/aws')
    def aws():
        with Session(engine) as session:
            result=main.list_aws_connections(session=session,managed_read=True)
            return result if hasattr(result,'status_code') else JSONResponse(jsonable_encoder(result))
    sock=socket.socket();sock.bind(('127.0.0.1',0));sock.listen(128);port=sock.getsockname()[1]
    server=uvicorn.Server(uvicorn.Config(app,log_level='error',lifespan='off',timeout_graceful_shutdown=3))
    thread=Thread(target=server.run,kwargs={'sockets':[sock]},daemon=True);thread.start()
    try:
        deadline=time.monotonic()+10
        while not server.started and time.monotonic()<deadline:time.sleep(.05)
        assert server.started
        with sync_playwright() as runner:
            browser=runner.chromium.launch(headless=True,args=['--no-sandbox'])
            try:
                page=browser.new_page();page.goto(f'http://127.0.0.1:{port}/');page.evaluate('()=>{window.pending=run()}')
                page.wait_for_function('states.length===2')
                assert sorted(page.evaluate('states.map(state=>state[1])'))==[202,202]
                assert page.locator('#oci').inner_text()=='anterior' and page.locator('#aws').inner_text()=='anterior'
                holders[0].rollback();holders[1].rollback()
                page.wait_for_function("document.querySelector('#oci').textContent==='backup-test' && document.querySelector('#aws').textContent==='local-pricing'",timeout=20000)
                assert sorted(page.evaluate('states.map(state=>state[1])'))==[200,200,202,202]
            finally:browser.close()
    finally:
        for holder in holders:holder.close()
        server.should_exit=True;thread.join(timeout=10);sock.close()


def test_backup_modal_waits_for_real_postgres_admission(pricing_postgres,monkeypatch):
    """Real backup handlers/locks; minimal HTTP harness has no authentication."""
    import pytest
    from fastapi import FastAPI
    from fastapi.encoders import jsonable_encoder
    from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
    from sqlalchemy.orm import Session
    import uvicorn
    from app import backup_config, backup_config_http
    if os.getenv('RAIJIN_TEST_BROWSER')!='1':pytest.skip('Opt-in Chromium test')
    sync_playwright=pytest.importorskip('playwright.sync_api').sync_playwright
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    with engine.begin() as connection:backup_config.install(connection)
    with Session(engine) as session:
        session.add(main.OciBucketCache(id=1,bucket_ocid='ocid1.bucket.oc1.vcp.example',name='backup-test',lifecycle_state='active'))
        session.commit()
    monkeypatch.setattr(backup_config_http.shared,'engine',lambda:engine)
    holders=[Session(engine),Session(engine)]
    assert main.console_read_admission.try_admit(holders[0],'operations',1)
    assert main.console_read_admission.try_admit(holders[1],'operations',2)
    app=FastAPI()
    @app.get('/')
    def root():
        return HTMLResponse('''<button id="settings-menu-trigger"></button><div id="settings-menu-options"></div>
          <script src="/reads.js"></script><script>Math.random=()=>0;window.states=[];
          window.openModal=s=>document.querySelector(s).classList.remove('hidden');window.closeModal=s=>document.querySelector(s).classList.add('hidden');
          window.api=async(path,opts={})=>{const response=await fetch(path+(opts.managedRead?'?managed_read=true':''),{signal:opts.signal});
            if(path!=='/api/platform/status')states.push([path,response.status]);if(!response.ok)throw Error('HTTP '+response.status);return response.json()};</script>
          <script src="/backup.js"></script>''')
    @app.get('/reads.js')
    def reads():return PlainTextResponse(Path('app/static/console-panel-reads.js').read_text(),media_type='application/javascript')
    @app.get('/backup.js')
    def backup_js():return PlainTextResponse(Path('app/static/backup-settings.js').read_text(),media_type='application/javascript')
    @app.get('/api/platform/status')
    def platform():return {'available':False}
    def response(result):return result if hasattr(result,'status_code') else JSONResponse(jsonable_encoder(result))
    @app.get('/api/admin/postgres-backup/configuration')
    def config():return response(backup_config_http.configuration(managed_read=True))
    @app.get('/api/admin/postgres-backup/buckets')
    def buckets():return response(backup_config_http.buckets(managed_read=True))
    sock=socket.socket();sock.bind(('127.0.0.1',0));sock.listen(128);port=sock.getsockname()[1]
    server=uvicorn.Server(uvicorn.Config(app,log_level='error',lifespan='off',timeout_graceful_shutdown=3))
    thread=Thread(target=server.run,kwargs={'sockets':[sock]},daemon=True);thread.start()
    try:
        deadline=time.monotonic()+10
        while not server.started and time.monotonic()<deadline:time.sleep(.05)
        assert server.started
        with sync_playwright() as runner:
            browser=runner.chromium.launch(headless=True,args=['--no-sandbox'])
            try:
                page=browser.new_page();page.goto(f'http://127.0.0.1:{port}/');page.locator('#settings-menu-options button').click()
                page.wait_for_function('states.length===2')
                assert all(status==202 for _path,status in page.evaluate('states'))
                assert page.locator('#postgres-backup-modal').get_attribute('class')=='modal'
                assert page.locator('[name=bucket]').is_disabled()
                assert page.locator('[data-form] button[type=submit]').is_disabled()
                holders[0].rollback();holders[1].rollback()
                page.wait_for_function("!document.querySelector('[name=bucket]').disabled && document.querySelector('[name=bucket] option[value=backup-test]')",timeout=20000)
                assert len({path for path,status in page.evaluate('states') if status==200})==2
                assert page.locator('[data-form] button[type=submit]').is_disabled()  # No selected bucket.
            finally:browser.close()
    finally:
        for holder in holders:holder.close()
        server.should_exit=True;thread.join(timeout=10);sock.close()


def test_regional_modal_recovers_after_real_postgres_admission_wait(pricing_postgres):
    """Real regional handlers and locks; minimal harness does not authenticate."""
    import pytest
    from fastapi import FastAPI
    from fastapi.encoders import jsonable_encoder
    from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
    from sqlalchemy.orm import Session
    import uvicorn
    from app import aws_region_catalog_store
    if os.getenv('RAIJIN_TEST_BROWSER')!='1':pytest.skip('Opt-in Chromium test')
    sync_playwright=pytest.importorskip('playwright.sync_api').sync_playwright
    engine=pricing_postgres;main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        aws_region_catalog_store.install(connection)
        connection.execute(aws_region_catalog_store.catalog.update().where(aws_region_catalog_store.catalog.c.id==1)
            .values(regions_json='[{"code":"sa-east-1","name":"São Paulo"}]'))
    with Session(engine) as session:
        connection=session.get(main.AwsConnection,1);connection.migration_role_arn='role-test'
        session.add(main.AwsConnectionRegion(id=7,aws_connection_id=1,aws_region='sa-east-1',control_bucket='control',active=True))
        session.commit()
    holders=[Session(engine),Session(engine)]
    assert main.console_read_admission.try_admit(holders[0],'operations',1)
    assert main.console_read_admission.try_admit(holders[1],'operations',2)
    source=Path('app/static/index.html').read_text();start=source.index('let awsConnectionProfileId=0;')
    profile_script=source[start:source.index('</script>',start)]
    app=FastAPI()
    @app.get('/')
    def root():
        return HTMLResponse('''<div id="aws-connections"></div><div id="aws-connection-profile-modal" class="hidden">
          <h2 id="aws-connection-profile-title"></h2><button form="aws-connection-roles-form">Salvar</button>
          <form id="aws-connection-roles-form"></form><div id="aws-connection-regions"></div>
          <form id="aws-connection-region-form"></form></div><script src="/reads.js"></script><script src="/catalog.js"></script>
          <script>Math.random=()=>0;window.$=s=>document.querySelector(s);window.escape=String;window.raijinLocale=()=> 'pt-BR';
          window.awsConnections=[{id:1,label:'Teste'}];window.openModal=s=>$(s).classList.remove('hidden');window.say=()=>{};
          window.states=[];window.api=async(path,opts={})=>{const response=await fetch(path+(opts.managedRead?'?managed_read=true':''),{signal:opts.signal});
            states.push([path,response.status]);if(!response.ok)throw Error('HTTP '+response.status);return response.json()};</script><script src="/profile.js"></script>''')
    @app.get('/reads.js')
    def reads():return PlainTextResponse(Path('app/static/console-panel-reads.js').read_text(),media_type='application/javascript')
    @app.get('/catalog.js')
    def catalog_js():return PlainTextResponse(Path('app/static/aws-region-catalog.js').read_text(),media_type='application/javascript')
    @app.get('/profile.js')
    def profile_js():return PlainTextResponse(profile_script,media_type='application/javascript')
    def response(result):return result if hasattr(result,'status_code') else JSONResponse(jsonable_encoder(result))
    @app.get('/api/aws-connections/{identity}/roles')
    def roles(identity:int):
        with Session(engine) as session:return response(main.get_aws_connection_roles(identity,session=session,managed_read=True))
    @app.get('/api/aws-connections/{identity}/regions')
    def regions(identity:int):
        with Session(engine) as session:return response(main.list_aws_connection_regions(identity,session=session,managed_read=True))
    @app.get('/api/aws-connections/region-catalog')
    def catalog():
        with Session(engine) as session:return response(main.get_aws_region_catalog(session=session,managed_read=True))
    sock=socket.socket();sock.bind(('127.0.0.1',0));sock.listen(128);port=sock.getsockname()[1]
    server=uvicorn.Server(uvicorn.Config(app,log_level='error',lifespan='off',timeout_graceful_shutdown=3))
    thread=Thread(target=server.run,kwargs={'sockets':[sock]},daemon=True);thread.start()
    try:
        deadline=time.monotonic()+10
        while not server.started and time.monotonic()<deadline:time.sleep(.05)
        assert server.started
        with sync_playwright() as runner:
            browser=runner.chromium.launch(headless=True,args=['--no-sandbox'])
            try:
                page=browser.new_page();page.goto(f'http://127.0.0.1:{port}/');page.evaluate('void openAwsConnectionProfiles(1)')
                assert page.locator('#aws-connection-profile-modal').get_attribute('class')==''
                page.wait_for_function('states.length>=3')
                assert all(status==202 for _path,status in page.evaluate('states'))
                assert page.get_by_role('button',name='Salvar').is_disabled()
                holders[0].rollback();holders[1].rollback()
                page.wait_for_function("document.querySelector('#aws-role-migration')?.value==='role-test' && document.querySelector('#aws-connection-regions').textContent.includes('sa-east-1') && document.querySelector('#aws-profile-region option[value=\"sa-east-1\"]')",timeout=25000)
                assert page.get_by_role('button',name='Salvar').is_enabled()
                assert len({path for path,status in page.evaluate('states') if status==200})==3
            finally:browser.close()
    finally:
        for holder in holders:holder.close()
        server.should_exit=True;thread.join(timeout=10);sock.close()


def test_committed_light_publication_reaches_sse_and_rollback_does_not(postgres, monkeypatch):
    application='ui-async-sse-'+uuid4().hex[:12]
    url=make_url(os.environ['RAIJIN_TEST_POSTGRES_URL']).set(drivername='postgresql')
    url=url.update_query_dict({'application_name':application})
    resume=Event(); attempts={'count':0}
    def listener_dsn():
        attempts['count']+=1
        if attempts['count']>1 and not resume.wait(timeout=10):
            raise TimeoutError('Test did not release the listener')
        return url.render_as_string(hide_password=False)
    monkeypatch.setattr(main,'parsed_database_url',url)
    monkeypatch.setattr(main,'_console_listener_dsn',listener_dsn)
    monkeypatch.setattr(main,'_console_change_listener_stop',Event())
    monkeypatch.setattr(main,'_console_change_listener_thread',None)
    monkeypatch.setattr(main,'_console_change_listener_connection',None)
    monkeypatch.setattr(main,'console_change_broadcaster',main.ConsoleChangeBroadcaster())
    monkeypatch.setattr(main,'console_principal',lambda _request:object())
    main.start_console_change_listener()
    try:
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            with postgres.connect() as connection:
                listening=connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
                    "WHERE application_name=:name AND state='idle' AND query LIKE 'LISTEN raijin_console_change%')"),
                    {'name':application})
            if listening:break
            time.sleep(.05)
        else:raise AssertionError('PostgreSQL listener did not become ready')

        class Request:
            async def is_disconnected(self):return False

        async def check_stream():
            response=await main.stream_operational_changes(Request())
            stream=response.body_iterator
            try:
                assert (await anext(stream)).startswith('event: ready\n')
                with postgres.connect() as connection:
                    tx=connection.begin()
                    rm._store(connection,rm.state(connection),'ui/source-summary-light',1,1,{'objects':5})
                    await asyncio.sleep(.1)
                    assert all(queue.empty() for queue in main.console_change_broadcaster._subscribers.values())
                    tx.rollback()
                await asyncio.sleep(.1)
                assert all(queue.empty() for queue in main.console_change_broadcaster._subscribers.values())
                with postgres.begin() as connection:
                    rm._store(connection,rm.state(connection),'ui/source-summary-light',1,2,{'objects':7})
                frame=await asyncio.wait_for(anext(stream),timeout=5)
                assert frame.startswith('event: change\n')
                payload=json.loads(next(line[6:] for line in frame.splitlines() if line.startswith('data: ')))
                assert payload['kind']=='CONSOLE_PROJECTION_PUBLISHED'
                assert payload['family']=='source-summary-light' and payload['source_id']==1
                assert payload['version']==2 and 'objects' not in payload
                listener_pid=main._console_change_listener_connection.info.backend_pid
                with postgres.begin() as connection:
                    assert connection.scalar(text('SELECT pg_terminate_backend(:pid)'),{'pid':listener_pid})
                deadline=time.monotonic()+5
                while main._console_change_listener_connection is not None and time.monotonic()<deadline:
                    await asyncio.sleep(.05)
                assert main._console_change_listener_connection is None
                # This committed publication occurs while the database listener
                # is down; the open SSE stream cannot receive it individually.
                with postgres.begin() as connection:
                    rm._store(connection,rm.state(connection),'ui/source-summary-light',1,3,{'objects':8})
                resume.set()
                frame=await asyncio.wait_for(anext(stream),timeout=10)
                resync=json.loads(next(line[6:] for line in frame.splitlines() if line.startswith('data: ')))
                assert resync['kind']=='RESYNC' and resync['topics']==main.CONSOLE_FULL_REFRESH_TOPICS
                assert main._console_change_listener_connection.info.backend_pid!=listener_pid
                with postgres.begin() as connection:
                    rm._store(connection,rm.state(connection),'ui/source-summary-light',1,4,{'objects':9})
                frame=await asyncio.wait_for(anext(stream),timeout=5)
                resumed=json.loads(next(line[6:] for line in frame.splitlines() if line.startswith('data: ')))
                assert resumed['kind']=='CONSOLE_PROJECTION_PUBLISHED' and resumed['version']==4
            finally:
                await stream.aclose()
        asyncio.run(check_stream())
        assert main.console_change_broadcaster.snapshot()['subscribers']==0
    finally:
        resume.set()
        main.stop_console_change_listener()
        if main._console_change_listener_thread:
            main._console_change_listener_thread.join(timeout=5)


def test_sse_publication_during_operations_read_triggers_one_follow_up(postgres, monkeypatch):
    """Real notification and HTTP; the small local harness bypasses authentication."""
    import pytest
    from fastapi import FastAPI
    from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
    import uvicorn

    if os.getenv('RAIJIN_TEST_BROWSER') != '1': pytest.skip('Opt-in Chromium test')
    sync_playwright = pytest.importorskip('playwright.sync_api').sync_playwright
    application = 'ui-async-inflight-' + uuid4().hex[:12]
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL']).set(drivername='postgresql').update_query_dict({'application_name': application})
    monkeypatch.setattr(main, 'parsed_database_url', url)
    monkeypatch.setattr(main, '_console_listener_dsn', lambda: url.render_as_string(hide_password=False))
    monkeypatch.setattr(main, '_console_change_listener_stop', Event())
    monkeypatch.setattr(main, '_console_change_listener_thread', None)
    monkeypatch.setattr(main, '_console_change_listener_connection', None)
    monkeypatch.setattr(main, 'console_change_broadcaster', main.ConsoleChangeBroadcaster())
    monkeypatch.setattr(main, 'console_principal', lambda _request: object())
    monkeypatch.setattr(main, 'CONSOLE_SSE_HEARTBEAT_SECONDS', 1)
    with postgres.begin() as connection:
        current = rm.state(connection)
        rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='operations',
            scope_id=0, enabled=True, verified_version=current['version'], verified_at=rm.now()),
            ('tenant_id', 'route', 'scope_id'), ('enabled', 'verified_version', 'verified_at'))
        rm._store(connection, current, 'ui/operations', 0, 1, {'value': 'old'})

    app = FastAPI()
    @app.get('/')
    def root():
        return HTMLResponse('''<section><div id="panel">initial</div></section><script src="/reads.js"></script><script src="/router.js"></script><script>
          window.apiReadCache=new Map();window.seen=[];window.ready=false;window.count=0;
          window.raijinSelectedProjectId='';window.raijinLocale=()=> 'pt-BR';
          window.api=async(path,options)=>{const response=await fetch('/snapshot',{signal:options.signal});
            const data=await response.json();count++;if(count===1){window.firstFetched=true;await new Promise(resolve=>window.release=resolve)}return data};
          window.reader=RaijinPanelReads.create({path:'/api/operations',target:'#panel',asyncPreparation:true,
            managedRead:true,render:data=>document.querySelector('#panel').textContent=data.value});
          window.raijinRefreshOperationsPanel=options=>reader.load(options);
          window.stream=new EventSource('/api/stream/operations');
          stream.addEventListener('ready',()=>ready=true);
          stream.addEventListener('change',event=>{const change=JSON.parse(event.data);seen.push(change);
            RaijinPublicationRefresh.refresh([change],{view:'queue',sourceId:'',projectId:''})});
        </script>''')
    @app.get('/reads.js')
    def reads(): return PlainTextResponse(Path('app/static/console-panel-reads.js').read_text(), media_type='application/javascript')
    @app.get('/router.js')
    def router(): return PlainTextResponse(Path('app/static/console-publication-refresh.js').read_text(), media_type='application/javascript')
    @app.get('/snapshot')
    def snapshot():
        with postgres.connect() as connection:
            raw = connection.scalar(rm.snapshots.select().with_only_columns(rm.snapshots.c.payload_json).where(
                rm.snapshots.c.scope_type == 'ui/operations', rm.snapshots.c.scope_id == 0))
        return JSONResponse(json.loads(raw))
    app.add_api_route('/api/stream/operations', main.stream_operational_changes, methods=['GET'])
    sock = socket.socket(); sock.bind(('127.0.0.1', 0)); sock.listen(128)
    server = uvicorn.Server(uvicorn.Config(app, log_level='error', lifespan='off', timeout_graceful_shutdown=3))
    thread = Thread(target=server.run, kwargs={'sockets': [sock]}, daemon=True)
    main.start_console_change_listener(); thread.start()
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            with postgres.connect() as connection:
                listening = connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=:name "
                    "AND state='idle' AND query LIKE 'LISTEN raijin_console_change%')"), {'name': application})
            if server.started and listening: break
            time.sleep(.05)
        else: raise AssertionError('Local server or PostgreSQL listener did not become ready')
        with sync_playwright() as runner:
            browser = runner.chromium.launch(headless=True, args=['--no-sandbox'])
            try:
                page = browser.new_page(); errors = []
                page.on('pageerror', lambda error: errors.append(str(error)))
                page.goto(f'http://127.0.0.1:{sock.getsockname()[1]}/')
                page.wait_for_function('ready===true')
                page.evaluate('()=>{window.initial=reader.load()}')
                page.wait_for_function('window.firstFetched===true')
                with postgres.begin() as connection:
                    rm._store(connection, rm.state(connection), 'ui/operations', 0, 2, {'value': 'new'})
                page.wait_for_function("seen.some(item=>item.family==='operations'&&item.version===2)", timeout=10000)
                assert page.evaluate('count') == 1
                page.evaluate('release()')
                page.wait_for_function("document.querySelector('#panel').textContent==='new'", timeout=10000)
                assert page.evaluate('count') == 2 and not errors
                page.evaluate('stream.close()')
            finally: browser.close()
    finally:
        server.should_exit = True; thread.join(timeout=10); sock.close()
        main.stop_console_change_listener()
        if main._console_change_listener_thread: main._console_change_listener_thread.join(timeout=5)
        assert not thread.is_alive()


def test_real_browser_http_sse_routes_committed_publication(postgres, monkeypatch):
    """Actual HTTP/SSE and router; this isolated harness bypasses authentication."""
    import pytest
    from fastapi import FastAPI
    from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
    import uvicorn

    if os.getenv('RAIJIN_TEST_BROWSER')!='1':pytest.skip('Opt-in Chromium test')
    sync_playwright=pytest.importorskip('playwright.sync_api').sync_playwright
    application='ui-async-http-'+uuid4().hex[:12]
    url=make_url(os.environ['RAIJIN_TEST_POSTGRES_URL']).set(drivername='postgresql').update_query_dict({'application_name':application})
    monkeypatch.setattr(main,'parsed_database_url',url)
    monkeypatch.setattr(main,'_console_listener_dsn',lambda:url.render_as_string(hide_password=False))
    monkeypatch.setattr(main,'_console_change_listener_stop',Event())
    monkeypatch.setattr(main,'_console_change_listener_thread',None)
    monkeypatch.setattr(main,'_console_change_listener_connection',None)
    monkeypatch.setattr(main,'console_change_broadcaster',main.ConsoleChangeBroadcaster())
    monkeypatch.setattr(main,'console_principal',lambda _request:object())
    monkeypatch.setattr(main,'CONSOLE_SSE_HEARTBEAT_SECONDS',1)
    with postgres.begin() as connection:
        rm._store(connection,rm.state(connection),'ui/source-summary-light',1,1,{'objects':5})
    router=Path('app/static/console-publication-refresh.js').read_text()
    app=FastAPI()
    @app.get('/')
    def root():
        return HTMLResponse('''<div id="panel">initial</div><script src="/router.js"></script><script>
          window.apiReadCache=new Map();window.seen=[];window.ready=false;
          window.selectedSource='1';window.summaryReads=0;
          window.loadSummary=async()=>{window.summaryReads++;const response=await fetch('/snapshot');
            document.querySelector('#panel').textContent=String((await response.json()).objects)};
          window.stream=new EventSource('/api/stream/operations');
          stream.addEventListener('ready',()=>{window.ready=true});
          stream.addEventListener('change',event=>{const change=JSON.parse(event.data);window.seen.push(change);
            RaijinPublicationRefresh.refresh([change],{view:'migrations',sourceId:'1',projectId:''})});
        </script>''')
    @app.get('/router.js')
    def router_asset():return PlainTextResponse(router,media_type='application/javascript')
    @app.get('/snapshot')
    def snapshot():
        with postgres.connect() as connection:
            payload=connection.scalar(rm.snapshots.select().with_only_columns(rm.snapshots.c.payload_json).where(
                rm.snapshots.c.scope_type=='ui/source-summary-light',rm.snapshots.c.scope_id==1))
        return JSONResponse(json.loads(payload))
    app.add_api_route('/api/stream/operations',main.stream_operational_changes,methods=['GET'])
    sock=socket.socket();sock.bind(('127.0.0.1',0));sock.listen(128)
    port=sock.getsockname()[1]
    server=uvicorn.Server(uvicorn.Config(app,log_level='error',lifespan='off',timeout_graceful_shutdown=3))
    server_thread=Thread(target=server.run,kwargs={'sockets':[sock]},daemon=True)
    main.start_console_change_listener()
    server_thread.start()
    try:
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            with postgres.connect() as connection:
                listening=connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
                    "WHERE application_name=:name AND state='idle' AND query LIKE 'LISTEN raijin_console_change%')"),{'name':application})
            if server.started and listening:break
            time.sleep(.05)
        else:raise AssertionError('Local server or listener did not become ready')
        with sync_playwright() as runner:
            browser=runner.chromium.launch(headless=True,args=['--no-sandbox'])
            try:
                page=browser.new_page();errors=[]
                page.on('pageerror',lambda error:errors.append(str(error)))
                page.goto(f'http://127.0.0.1:{port}/')
                page.wait_for_function('window.ready===true')
                page.evaluate('loadSummary()')
                assert page.locator('#panel').inner_text()=='5'
                with postgres.begin() as connection:
                    rm._store(connection,rm.state(connection),'ui/source-summary-light',1,2,{'objects':7})
                page.wait_for_function("seen.some(item=>item.family==='source-summary-light'&&item.version===2)",timeout=10000)
                page.wait_for_function("document.querySelector('#panel').textContent==='7'",timeout=10000)
                assert page.evaluate('summaryReads') == 2
                assert page.evaluate("""async()=>{
                    window.selectedSource='2';
                    return RaijinPublicationRefresh.refresh([seen.find(item=>item.family==='source-summary-light')],
                        {view:'migrations',sourceId:'1',projectId:''});
                }""") == 0
                assert page.evaluate('summaryReads') == 2
                assert not errors
            finally:
                browser.close()
    finally:
        server.should_exit=True
        server_thread.join(timeout=10)
        sock.close()
        main.stop_console_change_listener()
        if main._console_change_listener_thread:main._console_change_listener_thread.join(timeout=5)
        assert not server_thread.is_alive()


def test_pipeline_recovery_reaches_browser_through_real_postgres_sse(pipeline_postgres,monkeypatch):
    """Real Root, HTTP and SSE; the small local app bypasses authentication."""
    import pytest
    from fastapi import FastAPI
    from fastapi.encoders import jsonable_encoder
    from fastapi.responses import HTMLResponse,JSONResponse,PlainTextResponse
    import uvicorn
    from app import console_pipeline_history as history,console_read_panels as panels

    if os.getenv('RAIJIN_TEST_BROWSER')!='1':pytest.skip('Opt-in Chromium test')
    sync_playwright=pytest.importorskip('playwright.sync_api').sync_playwright
    engine,factory,project,source=pipeline_postgres
    first,_second,*_=seed(factory,source);settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),route=history.FAMILY,
            scope_id=source,enabled=True,verified_version=current['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==current['tenant_id'],
            rm.snapshots.c.scope_type==history.SCOPE,rm.snapshots.c.scope_id==first))
    application='ui-async-pipeline-'+uuid4().hex[:12]
    url=make_url(os.environ['RAIJIN_TEST_POSTGRES_URL']).set(drivername='postgresql').update_query_dict({'application_name':application})
    monkeypatch.setattr(main,'parsed_database_url',url)
    monkeypatch.setattr(main,'_console_listener_dsn',lambda:url.render_as_string(hide_password=False))
    monkeypatch.setattr(main,'_console_change_listener_stop',Event())
    monkeypatch.setattr(main,'_console_change_listener_thread',None)
    monkeypatch.setattr(main,'_console_change_listener_connection',None)
    monkeypatch.setattr(main,'console_change_broadcaster',main.ConsoleChangeBroadcaster())
    monkeypatch.setattr(main,'console_principal',lambda _request:object())
    monkeypatch.setattr(main,'CONSOLE_SSE_HEARTBEAT_SECONDS',1)
    scripts={name:Path('app/static',name).read_text() for name in
        ('console-panel-reads.js','console-pipeline-history.js','console-publication-refresh.js')}
    app=FastAPI()
    @app.get('/')
    def root():
        return HTMLResponse('''<section id="pipeline-history-card"><div id="pipeline-history"></div></section>
          <script>window.selectedSource=SOURCE;window.raijinSelectedProjectId=PROJECT;window.raijinLocale=()=> 'pt-BR';
          window.apiReadCache=new Map();window.seen=[];window.ready=false;
          window.escape=v=>String(v??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
          window.fmt=String;window.bytes=v=>String(v)+' B';window.duration=v=>String(v)+'s';window.flightBoardDate=v=>v??'—';window.pipelineHistoryStatus=escape;
          window.showPipelineHistoryFlightBoard=()=>{};window.releasePipelineRestoreValidation=()=>{};window.recoverImportPipeline=()=>{};
          window.api=async(path,options)=>{const r=await fetch(path+(options.managedRead?'&managed_read=true':''),{signal:options.signal});if(!r.ok)throw Error('HTTP '+r.status);return r.json()};</script>
          <script src="/console-panel-reads.js"></script><script src="/console-pipeline-history.js"></script><script src="/console-publication-refresh.js"></script>
          <script>window.stream=new EventSource('/api/stream/operations');stream.addEventListener('ready',()=>window.ready=true);
          stream.addEventListener('change',event=>{const change=JSON.parse(event.data);seen.push(change);RaijinPublicationRefresh.refresh([change],{view:'migrations',sourceId:SOURCE,projectId:PROJECT})});</script>'''
          .replace('SOURCE',json.dumps(str(source))).replace('PROJECT',json.dumps(str(project))))
    @app.get('/{asset}.js')
    def asset(asset:str):return PlainTextResponse(scripts[asset+'.js'],media_type='application/javascript')
    @app.get('/api/sources/{source_id}/pipeline-history')
    def pipeline(source_id:int):
        with factory() as session:
            return JSONResponse(jsonable_encoder(main.source_pipeline_history(source_id,session,limit=20,operational=True,managed_read=True)))
    app.add_api_route('/api/stream/operations',main.stream_operational_changes,methods=['GET'])
    sock=socket.socket();sock.bind(('127.0.0.1',0));sock.listen(128);port=sock.getsockname()[1]
    server=uvicorn.Server(uvicorn.Config(app,log_level='error',lifespan='off',timeout_graceful_shutdown=3))
    server_thread=Thread(target=server.run,kwargs={'sockets':[sock]},daemon=True)
    main.start_console_change_listener();server_thread.start()
    try:
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            with engine.connect() as connection:
                listening=connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=:name AND state='idle' AND query LIKE 'LISTEN raijin_console_change%')"),{'name':application})
            if server.started and listening:break
            time.sleep(.05)
        else:raise AssertionError('Local server or listener did not become ready')
        with sync_playwright() as runner:
            browser=runner.chromium.launch(headless=True,args=['--no-sandbox'])
            try:
                page=browser.new_page();errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
                page.goto(f'http://127.0.0.1:{port}/');page.wait_for_function('window.ready===true')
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
            finally:browser.close()
    finally:
        server.should_exit=True;server_thread.join(timeout=10);sock.close();main.stop_console_change_listener()
        if main._console_change_listener_thread:main._console_change_listener_thread.join(timeout=5)
        assert not server_thread.is_alive()
