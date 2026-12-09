"""Emergency page runs real JS, with no dashboard/worker/provider requests."""
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from test_restore_statistics_browser import browser
from test_console_export_login_browser import login

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in local Chromium')


def emergency(browser, *, fail_upload=False):
    page = browser.new_page()
    calls, interval = [], {}
    record = dict(request_id='a'*32, revision='b'*40, phase='WAITING')
    page.add_init_script('sessionStorage.setItem("raijin-update-session", ' + json.dumps(json.dumps(record)) + ')')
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
        elif path.startswith('/api/'):
            calls.append(dict(path=path, method=request.method, body=request.post_data_json if request.post_data else None,
                              csrf=request.headers.get('x-raijin-csrf-token')))
            if path == '/api/admin/diagnostic-bundle' and request.method == 'GET':
                route.fulfill(json={'configured':True})
            elif path == '/api/admin/application-logs' and request.method == 'POST':
                interval.update(request.post_data_json)
                route.fulfill(status=202, json={'accepted':True})
            elif path == '/api/admin/application-logs':
                route.fulfill(json=dict(pending=False, status='SUCCEEDED', available=True,
                    full_export=True, truncated=False, component='all', level='all',
                    **{'from':interval.get('start_at'), 'until':interval.get('end_at')}))
            elif path == '/api/admin/diagnostic-bundle' and request.method == 'POST':
                if fail_upload and sum(c['path'] == path and c['method'] == 'POST' for c in calls) == 1:
                    route.fulfill(status=502, json={'detail':'Upload do bundle recusado pela PAR (HTTP 403)'})
                else:
                    route.fulfill(json=dict(uploaded=True, object_name='bundles/incident.zip', sha256='f'*64,
                        size_bytes=100, partial=True, unavailable_datasets=['sources.json']))
            elif path == '/api/admin/diagnostic-bundle/par':
                route.fulfill(json={'configured':True})
            else:
                route.fulfill(status=500, json={'detail':'Unexpected operational request'})
        else:
            route.fulfill(status=404, body='Not used')
    page.route('**/*', route)
    page.clock.install()
    page.goto('http://console.test/diagnostics')
    page.wait_for_function("document.querySelector('#status').textContent.includes('pronto para uso')")
    return page, calls, record


def generate(page):
    page.locator('#generate').click()
    page.wait_for_function("document.querySelector('#status').textContent.includes('Coletando')")
    page.clock.fast_forward(2100)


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
def test_diagnostic_login_preserves_fixed_destination_through_authentication(browser, mode):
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
