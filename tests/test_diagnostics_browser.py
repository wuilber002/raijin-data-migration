"""Emergency page runs real JS, with no dashboard/worker/provider requests."""
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from test_restore_statistics_browser import browser
from test_console_export_login_browser import enable_login, login

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in local Chromium')


def emergency(browser, *, fail_upload=False, language='pt', catalogs=True, host=None):
    page = browser.new_page()
    calls, interval = [], {}
    record = dict(request_id='a'*32, revision='b'*40, phase='WAITING')
    page.add_init_script('sessionStorage.setItem("raijin-update-session", ' + json.dumps(json.dumps(record)) + ')')
    page.add_init_script('localStorage.setItem("raijin-ui-language", ' + json.dumps(language) + ')')
    page.context.add_cookies([dict(name='raijin_csrf', value='diagnostic-csrf', domain='console.test', path='/')])
    def route(route):
        request = route.request
        path = urlsplit(request.url).path
        if path == '/diagnostics':
            route.fulfill(body=Path('app/static/diagnostics.html').read_text(), content_type='text/html')
        elif path == '/static/diagnostics.js':
            route.fulfill(body=Path('app/static/diagnostics.js').read_text(), content_type='text/javascript')
        elif path == '/static/diagnostic-context.js':
            route.fulfill(body=Path('app/static/diagnostic-context.js').read_text(), content_type='text/javascript')
        elif path in ('/static/i18n.js', '/static/vendor/i18next-26.0.0.min.js',
                      '/static/vendor/i18next-http-backend-3.0.2.min.js'):
            route.fulfill(path=Path('app' + path), content_type='text/javascript')
        elif path in ('/static/locales/en-US.json', '/static/locales/pt-BR.json') and catalogs:
            route.fulfill(path=Path('app' + path), content_type='application/json')
        elif path.startswith('/api/'):
            calls.append(dict(path=path, method=request.method, body=request.post_data_json if request.post_data else None,
                              csrf=request.headers.get('x-raijin-csrf-token')))
            if path == '/api/admin/diagnostic-bundle' and request.method == 'GET':
                route.fulfill(json={'configured':True})
            elif path == '/api/admin/application-logs' and request.method == 'POST':
                interval.update(request.post_data_json)
                route.fulfill(status=202, json={'accepted':True})
            elif path == '/api/admin/application-logs':
                route.fulfill(json=host if host is not None else dict(pending=False, status='SUCCEEDED', available=True,
                    full_export=True, truncated=False, component='all', level='all',
                    **{'from':interval.get('start_at'), 'until':interval.get('end_at')}))
            elif path == '/api/admin/diagnostic-bundle' and request.method == 'POST':
                if fail_upload and sum(c['path'] == path and c['method'] == 'POST' for c in calls) == 1:
                    route.fulfill(status=502, json={'detail':'Upload do bundle recusado pela PAR (HTTP 403)'})
                else:
                    route.fulfill(json=dict(uploaded=True, object_name='bundles/incident.zip', sha256='f'*64,
                        size_bytes=12345, partial=True, unavailable_datasets=['sources.json']))
            elif path == '/api/admin/diagnostic-bundle/par':
                route.fulfill(json={'configured':True})
            else:
                route.fulfill(status=500, json={'detail':'Unexpected operational request'})
        else:
            route.fulfill(status=404, body='Not used')
    page.route('**/*', route)
    page.clock.install()
    page.goto('http://console.test/diagnostics')
    page.set_default_timeout(7000)
    if catalogs:
        page.locator('#language').wait_for()
    ready = 'Diagnostics are ready' if language == 'en' and catalogs else 'pronto para uso'
    page.wait_for_function("ready=>document.querySelector('#status').textContent.includes(ready)", arg=ready)
    return page, calls, record


def generate(page):
    page.locator('#generate').click()
    page.wait_for_function("document.querySelector('#status').textContent.includes('Coletando')")
    page.clock.fast_forward(2100)


@pytest.mark.parametrize('status,action,english,portuguese', [
    ('FAILED', 'generate', 'The host could not collect application logs.', 'O host não conseguiu coletar os logs da aplicação.'),
    ('REJECTED', 'retry', 'Invalid log interval.', 'Período de logs inválido.'),
    ('UNKNOWN', 'refresh', 'The host log result is unreadable.', 'Não foi possível ler o resultado da coleta de logs no host.'),
    ('UNEXPECTED', 'refresh', 'Unexpected application logs response.', 'Resposta de logs da aplicação incompatível.'),
])
def test_diagnostic_host_result_stays_localized_without_repeating_action(browser, status, action, english, portuguese):
    host = dict(pending=False, status=status, message='private host detail')
    page, calls, _ = emergency(browser, host=host)
    if action == 'generate':
        generate(page)
    else:
        page.locator('#' + action).click()
    page.get_by_text(portuguese, exact=True).wait_for()
    before = calls.copy()
    page.locator('#language').select_option('en')
    page.get_by_text(english, exact=True).wait_for()
    page.locator('#language').select_option('pt')
    page.get_by_text(portuguese, exact=True).wait_for()
    assert calls == before
    assert not any(c['method'] == 'POST' and c['path'].endswith('/diagnostic-bundle') for c in calls)
    page.close()


def test_diagnostic_refresh_prefers_pending_to_previous_failure_without_catalogs(browser):
    host = dict(pending=True, status='FAILED')
    page, calls, _ = emergency(browser, catalogs=False, host=host)
    page.locator('#refresh').click()
    page.get_by_text('Coleta em andamento no host. Aguarde para enviar.', exact=True).wait_for()
    host['pending'] = False
    page.locator('#refresh').click()
    page.get_by_text('O host não conseguiu coletar os logs da aplicação.', exact=True).wait_for()
    assert all(c['method'] == 'GET' for c in calls)
    page.close()


def test_emergency_switch_keeps_inputs_and_inflight_collection(browser):
    page, calls, record = emergency(browser, language='en')
    assert page.title() == 'RAIJIN — Diagnostics'
    assert page.get_by_role('heading', name='RAIJIN — Diagnostics and log upload').is_visible()
    assert 'PAR configured' in page.locator('#par-state').inner_text()
    page.get_by_label('Log period').select_option('6')
    page.get_by_label('Folder prefix').fill('projeto/raijin-diagnostics/')
    page.get_by_label('Read/write OCI PAR').fill('https://objectstorage.test/p/private/')
    page.get_by_role('button', name='Generate and upload via PAR').click()
    page.wait_for_function("document.querySelector('#status').textContent.includes('Collecting logs')")
    page.wait_for_function("document.querySelector('#generate').disabled")
    page.get_by_label('Language').select_option('pt')
    page.get_by_text('Coletando logs', exact=False).wait_for()
    assert page.locator('#period').input_value() == '6'
    assert page.locator('#period option:checked').inner_text() == '6 horas'
    assert page.locator('#par-prefix').input_value() == 'projeto/raijin-diagnostics/'
    assert page.locator('#par-url').input_value() == 'https://objectstorage.test/p/private/'
    assert page.locator('#generate').is_disabled()
    page.clock.fast_forward(2100)
    page.get_by_text('Bundle parcial', exact=False).wait_for()
    assert '12.345 bytes' in page.locator('#status').inner_text()
    before = calls.copy()
    page.get_by_label('Idioma').select_option('en')
    page.get_by_text('Partial bundle', exact=False).wait_for()
    receipt = page.locator('#status').inner_text()
    assert 'Bundle uploaded: bundles/incident.zip' in receipt and '12,345 bytes' in receipt
    assert 'sources.json' in receipt and 'f'*64 in receipt and 'private' not in receipt
    assert page.evaluate("JSON.parse(sessionStorage.getItem('raijin-update-session'))") == record
    assert page.evaluate("localStorage.getItem('raijin-ui-language')") == 'en'
    assert calls == before
    assert [c['path'] for c in calls if c['method'] != 'GET'] == [
        '/api/admin/application-logs', '/api/admin/diagnostic-bundle']
    page.close()


def test_emergency_page_still_operates_without_translation_catalogs(browser):
    page, calls, _ = emergency(browser, language='en', catalogs=False)
    page.evaluate('window.raijinI18nReady')
    assert page.locator('html').get_attribute('lang') == 'pt-BR'
    assert page.locator('#language').is_hidden()
    generate(page)
    page.get_by_text('Bundle enviado: bundles/incident.zip', exact=False).wait_for()
    assert len([c for c in calls if c['method'] == 'POST']) == 2
    page.close()


def test_emergency_page_uploads_with_pending_update_without_unlocking_it(browser):
    page, calls, record = emergency(browser)
    generate(page)
    page.wait_for_function("document.querySelector('#status').textContent.includes('Bundle enviado')")
    assert 'Bundle parcial' in page.locator('#status').inner_text()
    assert 'sources.json' in page.locator('#status').inner_text()
    assert page.locator('#generate').is_enabled()
    assert page.evaluate("JSON.parse(sessionStorage.getItem('raijin-update-session'))") == record
    mutations = [call for call in calls if call['method'] != 'GET']
    assert [(call['method'], call['path']) for call in mutations] == [
        ('POST', '/api/admin/application-logs'), ('POST', '/api/admin/diagnostic-bundle')]
    assert all(call['csrf'] == 'diagnostic-csrf' for call in mutations)
    assert not any('maintenance/resume' in call['path'] or '/sources' in call['path'] for call in calls)
    page.close()


def test_par_can_be_renewed_and_same_collection_retried_without_new_collection(browser):
    page, calls, record = emergency(browser, fail_upload=True)
    generate(page)
    page.wait_for_function("document.querySelector('#status').textContent.includes('HTTP 403')")
    assert page.locator('#generate').is_enabled()
    before = calls.copy()
    page.locator('#language').select_option('en')
    page.get_by_text('The PAR rejected the bundle upload (HTTP 403)').wait_for()
    page.locator('#language').select_option('pt')
    page.get_by_text('Upload do bundle recusado pela PAR (HTTP 403)').wait_for()
    assert calls == before
    page.locator('#par-url').fill('https://objectstorage.test/p/secret/n/ns/b/bucket/o/')
    page.locator('#par-prefix').fill('diagnostics/')
    page.locator('#par-form button').click()
    page.wait_for_function("document.querySelector('#status').textContent.includes('PAR salva')")
    assert page.locator('#par-url').input_value() == ''
    page.locator('#retry').click()
    page.wait_for_function("document.querySelector('#status').textContent.includes('Bundle enviado')")
    assert len([c for c in calls if c['path'] == '/api/admin/application-logs' and c['method'] == 'POST']) == 1
    assert len([c for c in calls if c['path'] == '/api/admin/diagnostic-bundle' and c['method'] == 'POST']) == 2
    assert 'secret' not in page.locator('#status').inner_text()
    assert page.evaluate("JSON.parse(sessionStorage.getItem('raijin-update-session'))") == record
    page.close()


@pytest.mark.parametrize('mode', ['password', 'mfa', 'change', 'recommend'])
def test_diagnostic_login_preserves_fixed_destination_through_authentication(browser, mode, enable_login):
    page, calls = login(browser, '?diagnostics=1', mode)
    assert urlsplit(page.url).path == '/diagnostics'
    page.close()


@pytest.mark.parametrize('query,exempt', [
    ('?diagnostics=1', True), ('?diagnostics=0', False),
    ('?diagnostics=1&next=https://bad.test', False), ('?diagnostics=1&diagnostics=1', False),
])
def test_only_fixed_diagnostic_login_can_avoid_update_overlay(browser, query, exempt):
    page = browser.new_page()
    record = dict(request_id='a'*32, revision='b'*40, phase='WAITING')
    page.add_init_script('sessionStorage.setItem("raijin-update-session", ' + json.dumps(json.dumps(record)) + ')')
    def route(route):
        if urlsplit(route.request.url).path.startswith('/api/'):
            route.fulfill(status=503, json={})
        else:
            route.fulfill(body='<html><head></head><body><h1>Login</h1></body></html>', content_type='text/html')
    page.route('**/*', route)
    page.goto('http://console.test/login' + query)
    page.add_script_tag(content=Path('app/static/update-session.js').read_text())
    if exempt:
        assert page.locator('#raijin-update-session').count() == 0
    else:
        page.locator('#raijin-update-session').wait_for(state='visible')
    assert page.evaluate("JSON.parse(sessionStorage.getItem('raijin-update-session'))") == record
    page.close()
