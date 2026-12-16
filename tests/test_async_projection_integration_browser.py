"""Browser and actual persisted producer cooperate without a long HTTP read."""
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from fastapi.encoders import jsonable_encoder
from sqlalchemy import delete
from starlette.responses import Response

from test_maintenance_http import http_runtime  # Initializes isolated application settings.
from app import main, console_read_models as rm, console_read_panels as panels
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import seed, pipeline_postgres, pricing_postgres

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium test')


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_pipeline_partial_recovers_through_root_and_publication_router(request,backend,monkeypatch):
    from app import console_pipeline_history as history
    playwright=pytest.importorskip('playwright.sync_api')
    engine,factory,_project,source=request.getfixturevalue(backend)
    first,second,*_=seed(factory,source);settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),route=history.FAMILY,
            scope_id=source,enabled=True,verified_version=current['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==current['tenant_id'],
            rm.snapshots.c.scope_type==history.SCOPE,rm.snapshots.c.scope_id==first))
    published=[];notify=rm._notify_publication
    def record(connection,scope,identity,version):
        if scope==history.SCOPE and identity==first:published.append(identity)
        return notify(connection,scope,identity,version)
    monkeypatch.setattr(rm,'_notify_publication',record)
    calls=[]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True);page=browser.new_page()
        def serve(route):
            path=urlsplit(route.request.url).path
            if path=='/':return route.fulfill(content_type='text/html',body='<section id="pipeline-history-card"><div id="pipeline-history"></div></section>')
            assert path==f'/api/sources/{source}/pipeline-history';calls.append(path)
            with factory() as session:
                result=main.source_pipeline_history(source,session,limit=20,operational=True,managed_read=True)
                if isinstance(result,Response):return route.fulfill(status=result.status_code,headers=dict(result.headers),body=result.body)
                return route.fulfill(status=200,json=jsonable_encoder(result))
        page.route('http://raijin.test/**',serve);page.goto('http://raijin.test/')
        page.evaluate('''id => {
          window.$=s=>document.querySelector(s);window.selectedSource=String(id);window.raijinSelectedProjectId='1';window.raijinLocale=()=> 'pt-BR';
          window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;
          window.projectScopedPath=p=>p;window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
          window.escape=v=>String(v??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
          window.fmt=String;window.bytes=v=>String(v)+' B';window.duration=v=>String(v)+'s';window.flightBoardDate=v=>v??'—';
          window.pipelineHistoryStatus=escape;window.showPipelineHistoryFlightBoard=()=>{};window.releasePipelineRestoreValidation=()=>{};window.recoverImportPipeline=()=>{};
        }''',source)
        shell=Path('app/static/index.html').read_text()
        page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/console-pipeline-history.js').read_text())
        page.add_script_tag(content=Path('app/static/console-publication-refresh.js').read_text())
        page.evaluate('raijinRefreshPipelineHistory()')
        assert page.locator('tbody tr').count()==2 and len(calls)==1
        assert 'Contagens de waves obtidas na consulta atual' in page.locator('#pipeline-history').inner_text()
        with panels._repair_lock:
            panels._repair_deadlines.pop(engine,None);panels._repair_cursors.pop(engine,None);panels._global_repair_cursors.pop(engine,None)
        with engine.begin() as connection:
            current=rm.state(connection);assert panels._idle_repair(connection,current,current['version']+1)==1
        settle(engine)
        assert first in published
        page.evaluate('''id => RaijinPublicationRefresh.refresh([{kind:'CONSOLE_PROJECTION_PUBLISHED',family:'pipeline-history',source_id:id}],
          {view:'migrations',sourceId:String(id),projectId:'1'})''',source)
        assert len(calls)==2 and 'Contagens de waves obtidas na consulta atual' not in page.locator('#pipeline-history').inner_text()
        assert page.locator('tbody tr').count()==2 and page.locator('[data-panel-read-error]').count()==0
        browser.close()


def test_browser_recovers_when_existing_durable_publication_finishes(fixture):
    playwright=pytest.importorskip('playwright.sync_api')
    engine,factory,_,source=fixture
    with engine.begin() as connection:
        control=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route='source-summary',
            scope_id=source,enabled=True,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==control['tenant_id'],
            rm.snapshots.c.scope_type=='ui/source-summary',rm.snapshots.c.scope_id==source))
        panels.publish(connection,control,{('source',source)},control['version'],families={'source-summary'})
    calls=[]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        def serve(route):
            path=urlsplit(route.request.url).path
            if path=='/':return route.fulfill(content_type='text/html',body='<section><div id="panel">Anterior</div></section>')
            assert path==f'/api/sources/{source}/summary'
            calls.append(path)
            with factory() as session:
                result=main.source_summary(source,session,operational=True,managed_read=True)
                if isinstance(result,Response):
                    return route.fulfill(status=result.status_code,headers=dict(result.headers),body=result.body)
                return route.fulfill(status=200,json=jsonable_encoder(result))
        page.route('http://raijin.test/**',serve)
        page.goto('http://raijin.test/')
        page.evaluate('''() => {
          window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.operationalInventoryKnown=new Map();window.operationalDeliveryKnown=new Map();
          window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;window.raijinSelectedProjectId='1';
          window.projectScopedPath=p=>p;window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
          window.timers=new Map();let next=1000000;const original=setTimeout,clear=clearTimeout;Math.random=()=>0;
          window.setTimeout=(fn,ms,...args)=>ms>=5000?(timers.set(++next,{fn,ms}),next):original(fn,ms,...args);
          window.clearTimeout=id=>timers.has(id)?timers.delete(id):clear(id);
        }''')
        shell=Path('app/static/index.html').read_text()
        page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.evaluate('''id => {
          window.reader=RaijinPanelReads.create({path:`/api/sources/${id}/summary?operational=true`,target:'#panel',
            asyncPreparation:true,managedRead:true,render:data=>document.querySelector('#panel').textContent=String(data.objects)});
          window.pending=reader.load();
        }''',source)
        page.wait_for_function('[...timers.values()].some(t=>t.ms===5000)')
        assert page.locator('#panel').inner_text()=='Anterior' and len(calls)==1
        assert page.locator('[data-panel-read-error]').count()==0
        settle(engine)  # The already-enqueued worker job publishes independently of the browser.
        page.evaluate('''() => {const [id,item]=[...timers.entries()].find(([_id,t])=>t.ms===5000);timers.delete(id);item.fn()}''')
        page.wait_for_function("document.querySelector('#panel').textContent==='3'")
        assert len(calls)==2 and page.locator('[data-panel-read-error]').count()==0
        browser.close()


def test_light_source_publication_refreshes_only_matching_source(fixture):
    playwright=pytest.importorskip('playwright.sync_api')
    engine,factory,_,source=fixture
    with factory.begin() as session:
        row=session.get(main.Source,source)
        row.discovery_inventory_objects=3
        row.discovery_size_bytes=300
    settle(engine)
    with factory() as session:
        previous=main.source_summary(source,session,operational=True,managed_read=True)
        assert 'read_model' in previous and previous['objects'] is not None
        previous_count=previous['objects']
    calls=[]
    with playwright.sync_playwright() as runner:
        browser=runner.chromium.launch(headless=True)
        page=browser.new_page()
        def serve(route):
            path=urlsplit(route.request.url).path
            if path=='/':return route.fulfill(content_type='text/html',body='<div id="panel"></div>')
            assert path==f'/api/sources/{source}/summary'
            calls.append(path)
            with factory() as session:
                result=main.source_summary(source,session,operational=True,managed_read=True)
                if isinstance(result,Response):
                    return route.fulfill(status=result.status_code,headers=dict(result.headers),body=result.body)
                return route.fulfill(status=200,json=jsonable_encoder(result))
        page.route('http://raijin.test/**',serve)
        page.goto('http://raijin.test/')
        page.evaluate('''id => {
          window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.API_READ_CACHE_MS=5000;
          window.API_READ_TIMEOUT_MS=30000;window.selectedSource=String(id);window.raijinSelectedProjectId='';
          window.projectScopedPath=p=>p;window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
          window.loadSummary=async()=>{const data=await RaijinPanelReads.fetchLong(`/api/sources/${selectedSource}/summary?operational=true`,
            {signal:new AbortController().signal,managedRead:true});document.querySelector('#panel').textContent=String(data.objects)};
        }''',source)
        shell=Path('app/static/index.html').read_text()
        page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        page.add_script_tag(content=Path('app/static/console-publication-refresh.js').read_text())
        page.evaluate('loadSummary()')
        assert page.locator('#panel').inner_text()==str(previous_count)
        with factory.begin() as session:
            session.get(main.Source,source).discovery_inventory_objects=previous_count+50
        settle(engine)  # The actual Root publishes the already-enrolled light snapshot.
        page.evaluate('''id => RaijinPublicationRefresh.refresh([{kind:'CONSOLE_PROJECTION_PUBLISHED',
          family:'source-summary-light',source_id:id}],{view:'migrations',sourceId:String(id),projectId:''})''',source)
        assert page.locator('#panel').inner_text()==str(previous_count+50)
        before=len(calls)
        page.evaluate('''id => RaijinPublicationRefresh.refresh([{kind:'CONSOLE_PROJECTION_PUBLISHED',
          family:'source-summary-light',source_id:id+1}],{view:'migrations',sourceId:String(id),projectId:''})''',source)
        assert len(calls)==before
        browser.close()
