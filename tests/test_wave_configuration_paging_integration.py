"""Authenticated API, real PostgreSQL admission and browser pagination."""
from datetime import timedelta
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from sqlalchemy.orm import Session, sessionmaker

from app import console_read_admission as admission, main
from app import wave_configuration_totals
from test_copy_retry_browser import production_styles
from test_cost_pricing_reads_postgres import pricing_postgres
from test_maintenance_http import client_for

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium test')


def test_authenticated_populated_wave_pages_wait_for_shared_slots(pricing_postgres, monkeypatch):
    from app.web_auth import load_web_auth_settings
    playwright = pytest.importorskip('playwright.sync_api')
    main.Base.metadata.create_all(pricing_postgres)
    factory = sessionmaker(bind=pricing_postgres, expire_on_commit=False)
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    with factory.begin() as session:
        session.add(main.RuntimeSettings(id=1))
        user = main.ConsoleUser(username='viewer', role='VIEWER', password_hash='unused', must_change_password=False)
        session.add(user); session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('VIEWER'),
            csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
        source = main.Source(name='source', s3_bucket='source', aws_region='us-east-1', destination_bucket='target')
        other = main.Source(name='other', s3_bucket='other', aws_region='us-east-1', destination_bucket='target')
        session.add_all([source, other]); session.flush()
        run = main.DynamicPipelineRun(source_id=source.id, scheduled_restores=True, status='COMPLETED')
        session.add(run); session.flush()
        config = main.WaveCreationConfiguration(source_id=source.id, pipeline_run_id=run.id, mode='dynamic',
            parameters_json=json.dumps({wave_configuration_totals.KEY: wave_configuration_totals.snapshot(51, 510)}))
        session.add(config)
        session.add_all([main.Wave(source_id=source.id, pipeline_run_id=run.id, name=f'wave-{i:03}',
            max_bytes=10, restore_days=1, restore_tier='BULK') for i in range(51)])
        session.flush(); source_id, other_id, config_id = source.id, other.id, config.id
    shell = Path('app/static/index.html').read_text()
    start = shell.index('  <div id="wave-configuration-entry"')
    markup = shell[start:shell.index('  <section class="card"><div class="row"><h2>Ondas</h2>', start)]
    prerequisites = ''.join(f'<button id="{key}"></button>' for key in
        ('source-validate-destination', 'source-edit-action', 'source-discovery-action', 'waves-queue-all'))
    prerequisites += '<div id="source-summary"><div id="source-summary-actions" class="source-summary-actions"></div></div>'
    calls = []
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second, playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        try:
            page = browser.new_page(viewport={'width': 1280, 'height': 900})
            client = client_for('VIEWER')
            path = f'/api/sources/{source_id}/wave-configurations/{config_id}/waves'
            assert client_for('VIEWER').get(f'/api/sources/{other_id}/wave-configurations/{config_id}/waves').status_code == 404
            from fastapi.testclient import TestClient
            assert TestClient(main.app).get(path).status_code == 401
            def serve(route):
                url = urlsplit(route.request.url)
                if url.path == '/':
                    return route.fulfill(content_type='text/html', body=f'<html><head><style>{production_styles(shell)}</style></head><body>{markup}{prerequisites}</body></html>')
                request_path = url.path + ('?' + url.query if url.query else '')
                response = client.request(route.request.method, request_path)
                if url.path == path: calls.append((request_path, response.status_code))
                return route.fulfill(status=response.status_code, headers=dict(response.headers), body=response.content)
            page.route('http://raijin.test/**', serve)
            page.goto('http://raijin.test/')
            page.evaluate('''id=>{
              window.selectedSource=id;window.sources=[{id,name:'source'}];window.raijinConsoleRole='VIEWER';
              window.$=s=>document.querySelector(s);window.fmt=String;window.bytes=v=>v+' B';window.raijinLocale=()=> 'pt-BR';
              window.syncSourceDependentControls=()=>{};window.loadSummary=async()=>{};window.showWaveCreationMethod=()=>{};
              window.say=()=>{};window.ask=async()=>true;
              window.previewAutomaticWaves=window.previewPrefixWaves=window.previewPrioritizedWaveImport=window.previewImportPipelineFile=window.previewDynamicWaves=()=>{};
              window.escape=v=>String(v??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');
              window.openModal=id=>document.querySelector(id).classList.remove('hidden');window.closeModal=id=>document.querySelector(id).classList.add('hidden');
              window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.API_READ_CACHE_MS=5000;window.API_READ_TIMEOUT_MS=30000;
              window.sourceCatalogRevision=0;window.projectScopedPath=p=>p;window.showProjectionReadInfo=()=>{};
              window.consoleAuthenticationRequired=()=>false;window.consoleCsrfToken=()=> 'csrf';window.apiErrorMessage=String;
              const set=window.setTimeout;Math.random=()=>0;window.setTimeout=(fn,ms,...args)=>{
                if(ms===5000){window.retryWave=fn;return set(()=>{},ms)}return set(fn,ms,...args)};
            }''', source_id)
            page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
            page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
            page.add_script_tag(content=Path('app/static/wave-configurations.js').read_text())
            page.evaluate('openWaveConfigurations()')
            page.get_by_role('link', name='Visualizar parâmetros', exact=True).click()
            assert admission.try_admit(first, 'operations', 1)
            assert admission.try_admit(second, 'operations', 2)
            page.locator(f'details[data-configuration-waves="{config_id}"] summary').click()
            target = page.locator(f'#configuration-waves-{config_id}')
            page.wait_for_function('typeof retryWave === "function"')
            assert [status for _, status in calls] == [202]
            assert target.get_attribute('aria-busy') == 'true'
            assert 'Carregando' in target.inner_text()
            first.rollback()
            page.evaluate('retryWave()')
            target.get_by_text('wave-000', exact=False).wait_for()
            assert target.get_by_text('wave-050', exact=False).count() == 0
            target.get_by_role('button', name='Mais waves').click()
            target.get_by_text('wave-050', exact=False).wait_for()
            assert [status for _, status in calls] == [202, 200, 200]
            assert all('managed_read=true' in path for path, _ in calls)
            assert target.inner_text().count('wave-000') == 1
            assert target.get_by_role('button', name='Mais waves').count() == 0
            page.locator('#wave-configuration-parameters-modal').get_by_role('button', name='Fechar').click()
            page.get_by_role('link', name='Visualizar parâmetros', exact=True).click()
            assert admission.try_admit(first, 'operations', 1)
            page.evaluate('delete window.retryWave')
            page.locator(f'details[data-configuration-waves="{config_id}"] summary').click()
            page.wait_for_function('document.querySelector("#configuration-waves-" + '+str(config_id)+')?.getAttribute("aria-busy")==="true"')
            for _ in range(100):
                if len(calls) >= 4: break
                page.wait_for_timeout(50)
            assert [status for _, status in calls] == [202, 200, 200, 202]
            page.wait_for_function('typeof retryWave === "function"')
            page.locator('#wave-configuration-parameters-modal').get_by_role('button', name='Fechar').click()
            first.rollback()
            page.evaluate('retryWave()')
            page.wait_for_timeout(150)
            assert [status for _, status in calls] == [202, 200, 200, 202]
            assert page.locator('#wave-configuration-parameters-content').inner_text() == ''
        finally:
            first.rollback(); second.rollback(); browser.close()
