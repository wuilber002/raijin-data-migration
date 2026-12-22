"""Managed totals: real browser, authenticated API and PostgreSQL admission."""
import os
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from sqlalchemy.orm import Session, sessionmaker

from test_maintenance_http import client_for
from test_cost_pricing_reads_postgres import pricing_postgres
from test_copy_retry_browser import production_styles
from app import console_read_admission as admission, main

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium test')


def test_busy_total_resumes_through_real_api(pricing_postgres, monkeypatch):
    from app.web_auth import load_web_auth_settings
    playwright = pytest.importorskip('playwright.sync_api')
    main.Base.metadata.create_all(pricing_postgres)
    factory = sessionmaker(bind=pricing_postgres, expire_on_commit=False)
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE': 'local',
        'RAIJIN_WEB_BIND_HOST': '127.0.0.1', 'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    with factory.begin() as session:
        session.add(main.RuntimeSettings(id=1))
        user = main.ConsoleUser(username='viewer', role='VIEWER', password_hash='unused', must_change_password=False)
        session.add(user); session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('VIEWER'),
            csrf_hash=main.hash_opaque_token('csrf'), idle_expires_at=main.utcnow()+timedelta(hours=1),
            expires_at=main.utcnow()+timedelta(hours=1)))
        source = main.Source(name='browser-source', s3_bucket='source', aws_region='us-east-1', destination_bucket='target')
        session.add(source); session.flush()
        run = main.DynamicPipelineRun(source_id=source.id, scheduled_restores=True, status='PLANNED')
        session.add(run); session.flush()
        config = main.WaveCreationConfiguration(source_id=source.id, pipeline_run_id=run.id,
            mode='dynamic', parameters_json='{}')
        session.add(config)
        session.add(main.ObjectRecord(source_id=source.id, object_key='one', size_bytes=17,
            state=main.ObjectState.DISCOVERED))
        session.flush(); source_id, config_id = source.id, config.id
    shell = Path('app/static/index.html').read_text()
    start = shell.index('  <div id="wave-configuration-entry"')
    markup = shell[start:shell.index('  <section class="card"><div class="row"><h2>Ondas</h2>',start)]
    prerequisites = ''.join(f'<button id="{key}"></button>' for key in
        ('source-validate-destination','source-edit-action','source-discovery-action','waves-queue-all'))
    prerequisites += '<div id="source-summary"><div id="source-summary-actions" class="source-summary-actions"></div></div>'
    calls = []
    with Session(pricing_postgres) as first, Session(pricing_postgres) as second, playwright.sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        try:
            page = browser.new_page(viewport={'width': 1280, 'height': 900})
            client = client_for('VIEWER')
            def serve(route):
                url = urlsplit(route.request.url)
                if url.path == '/':
                    return route.fulfill(content_type='text/html', body=f'<html><head><style>{production_styles(shell)}</style></head><body>{markup}{prerequisites}</body></html>')
                path = url.path + ('?' + url.query if url.query else '')
                if route.request.method == 'POST' and not calls:
                    assert admission.try_admit(first, 'operations', 1)
                    assert admission.try_admit(second, 'operations', 2)
                response = client.request(route.request.method, path)
                if route.request.method == 'POST': calls.append(response.status_code)
                return route.fulfill(status=response.status_code, headers=dict(response.headers), body=response.content)
            page.route('http://raijin.test/**', serve)
            page.goto('http://raijin.test/')
            page.evaluate('''id => {
              window.selectedSource=id;window.sources=[{id,name:'browser-source'}];window.raijinConsoleRole='VIEWER';
              window.$=selector=>document.querySelector(selector);window.fmt=String;window.bytes=value=>value+' B';
              window.raijinLocale=()=> 'pt-BR';window.syncSourceDependentControls=()=>{};window.loadSummary=async()=>{};
              window.showWaveCreationMethod=()=>{};window.say=()=>{};window.ask=async()=>true;
              window.previewAutomaticWaves=window.previewPrefixWaves=window.previewPrioritizedWaveImport=window.previewImportPipelineFile=window.previewDynamicWaves=()=>{};
              window.escape=value=>String(value??'');window.openModal=id=>document.querySelector(id).classList.remove('hidden');
              window.closeModal=id=>document.querySelector(id).classList.add('hidden');
              window.apiReadCache=new Map();window.apiConditionalCache=new Map();window.API_READ_CACHE_MS=5000;
              window.API_READ_TIMEOUT_MS=30000;window.sourceCatalogRevision=0;window.projectScopedPath=p=>p;
              window.showProjectionReadInfo=()=>{};window.consoleAuthenticationRequired=()=>false;
              window.consoleCsrfToken=()=> 'csrf';window.apiErrorMessage=value=>String(value);
            }''', source_id)
            page.add_script_tag(content=shell[shell.index('async function api('):shell.index('const consolePresenceStorageKey=')])
            page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
            page.add_script_tag(content=Path('app/static/wave-configurations.js').read_text())
            page.evaluate('openWaveConfigurations()')
            page.wait_for_function("document.querySelector('[data-config-data]')?.textContent.includes('Aguardando vaga')")
            assert calls == [429]
            first.rollback()
            page.wait_for_function("document.querySelector('[data-config-data]')?.textContent.includes('17 B')", timeout=12000)
            assert calls == [429, 200]
            with factory() as verify:
                assert '"objects": 1' in verify.get(main.WaveCreationConfiguration, config_id).parameters_json
        finally:
            first.rollback(); second.rollback(); browser.close()
